mod frame_stream;
pub mod mix_logic;
mod pool;
pub(crate) use pool::BlockyTaskPool;
mod result;
pub mod state;
pub mod track;
mod util;

use result::*;
use state::*;
pub use track::*;

use super::{
    disposal::DisposalThread,
    error::{Error, Result},
    message::*,
};
use crate::{
    constants::*,
    driver::{
        opus::{Application as CodingMode, Bitrate, Encoder as OpusEncoder, SoftClip},
        AudioFilter, CryptoMode, FadeCurve, MixMode,
    },
    events::EventStore,
    input::{Input, Parsed},
    tracks::{
        Action, LoopState, PlayError, PlayMode, ReadyState, TrackCommand, TrackHandle, TrackState,
        View,
    },
    Config,
};
use discortp::{
    discord::MutableKeepalivePacket,
    rtp::{MutableRtpPacket, RtpPacket},
    MutablePacket,
};
use flume::{Receiver, SendError, Sender, TryRecvError};
use rand::random;
use rubato::{FftFixedOut, Resampler};
use std::{
    collections::VecDeque,
    io::Write,
    result::Result as StdResult,
    sync::{atomic::Ordering, Arc},
    time::{Duration, Instant},
};
use uuid::Uuid;

struct ActiveCrossfade {
    out_uuid: Uuid,
    in_uuid: Uuid,
    elapsed: Duration,
    duration: Duration,
    curve: FadeCurve,
    master_volume: f32,
    active_this_tick: bool,
    not_ready_this_tick: bool,
}
use symphonia_core::{
    audio::{AudioBuffer, AudioBufferRef, Layout, SampleBuffer, Signal, SignalSpec},
    codecs::CODEC_TYPE_OPUS,
    conv::IntoSample,
    formats::SeekTo,
    sample::Sample,
    units::Time,
};
use tokio::runtime::Handle;
use tracing::error;

#[cfg(test)]
use crate::driver::test_config::{OutputMessage, OutputMode};
#[cfg(test)]
use discortp::Packet as _;

pub struct Mixer {
    pub bitrate: Bitrate,
    pub config: Arc<Config>,
    pub conn_active: Option<MixerConnection>,
    pub deadline: Instant,
    pub disposer: DisposalThread,
    pub encoder: OpusEncoder,
    pub interconnect: Interconnect,
    pub mix_rx: Receiver<MixerMessage>,
    pub muted: bool,
    // pub packet: [u8; VOICE_PACKET_MAX],
    pub prevent_events: bool,
    pub silence_frames: u8,
    pub soft_clip: SoftClip,
    thread_pool: BlockyTaskPool,
    pub ws: Option<Sender<WsMessage>>,

    pub keepalive_deadline: Instant,
    pub keepalive_packet: [u8; MutableKeepalivePacket::minimum_packet_size()],

    pub tracks: Vec<InternalTrack>,
    track_handles: Vec<TrackHandle>,
    track_actions: Vec<Action>,

    sample_buffer: SampleBuffer<f32>,
    symph_mix: AudioBuffer<f32>,
    resample_scratch: AudioBuffer<f32>,

    filters: Vec<Box<dyn AudioFilter>>,
    filter_scratch_a: Vec<f32>,
    filter_scratch_b: Vec<f32>,
    filter_ring: VecDeque<f32>,
    crossfade: Option<ActiveCrossfade>,
    pub(crate) conn_diag: Option<ConnDiag>,
    empty_buffer_this_tick: bool,

    #[cfg(test)]
    pub remaining_loops: Option<u64>,

    #[cfg(test)]
    raw_msg: Option<OutputMessage>,
}

pub(crate) struct ConnDiag {
    ssrc: u32,
    packets_sent: u64,
    send_failures_would_block: u64,
    send_failures_other: u64,
    late_ticks: u64,
    skipped_ticks: u64,
    empty_buffer_ticks: u64,
    max_send_gap_us: u64,
    last_send_at: Option<Instant>,
    last_summary_at: Instant,
    last_logged_snapshot: (u64, u64, u64, u64, u64, u64),
}

impl ConnDiag {
    fn new(ssrc: u32) -> Self {
        Self {
            ssrc,
            packets_sent: 0,
            send_failures_would_block: 0,
            send_failures_other: 0,
            late_ticks: 0,
            skipped_ticks: 0,
            empty_buffer_ticks: 0,
            max_send_gap_us: 0,
            last_send_at: None,
            last_summary_at: Instant::now(),
            last_logged_snapshot: (0, 0, 0, 0, 0, 0),
        }
    }

    fn snapshot(&self) -> (u64, u64, u64, u64, u64, u64) {
        (
            self.packets_sent,
            self.send_failures_would_block,
            self.send_failures_other,
            self.late_ticks,
            self.skipped_ticks,
            self.empty_buffer_ticks,
        )
    }

    fn has_activity(&self) -> bool {
        self.snapshot() != (0, 0, 0, 0, 0, 0)
    }
}

impl Drop for Mixer {
    fn drop(&mut self) {
        if self.conn_diag.as_ref().is_some_and(ConnDiag::has_activity) {
            self.log_conn_diag("drop", Instant::now());
        }
        self.retire_tracks();
    }
}

fn new_encoder(bitrate: Bitrate, mix_mode: MixMode) -> Result<OpusEncoder> {
    let mut encoder = OpusEncoder::new(SAMPLE_RATE, mix_mode.to_opus(), CodingMode::Audio)?;
    encoder.set_bitrate(bitrate)?;

    Ok(encoder)
}

impl Mixer {
    #[must_use]
    pub fn new(
        mix_rx: Receiver<MixerMessage>,
        async_handle: Handle,
        interconnect: Interconnect,
        config: Config,
    ) -> Self {
        let bitrate = DEFAULT_BITRATE;
        let encoder = new_encoder(bitrate, config.mix_mode)
            .expect("Failed to create encoder in mixing thread with known-good values.");
        let soft_clip = SoftClip::new(config.mix_mode.to_opus());

        let keepalive_packet = [0u8; MutableKeepalivePacket::minimum_packet_size()];

        let tracks = Vec::with_capacity(usize::from(1.max(config.preallocated_tracks)));
        let track_handles = Vec::with_capacity(usize::from(1.max(config.preallocated_tracks)));

        let scheduler = config.get_scheduler();
        let thread_pool = scheduler.decode_pool(async_handle);

        let symph_layout = config.mix_mode.symph_layout();

        let disposer = config
            .disposer
            .clone()
            .unwrap_or_else(|| scheduler.disposer());
        let config = config.into();

        let sample_buffer = SampleBuffer::<f32>::new(
            MONO_FRAME_SIZE as u64,
            symphonia_core::audio::SignalSpec::new_with_layout(
                SAMPLE_RATE_RAW as u32,
                symph_layout,
            ),
        );
        let symph_mix = AudioBuffer::<f32>::new(
            MONO_FRAME_SIZE as u64,
            symphonia_core::audio::SignalSpec::new_with_layout(
                SAMPLE_RATE_RAW as u32,
                symph_layout,
            ),
        );
        let resample_scratch = AudioBuffer::<f32>::new(
            MONO_FRAME_SIZE as u64,
            SignalSpec::new_with_layout(SAMPLE_RATE_RAW as u32, Layout::Stereo),
        );

        let deadline = Instant::now();

        Self {
            bitrate,
            config,
            conn_active: None,
            deadline,
            disposer,
            encoder,
            interconnect,
            mix_rx,
            muted: false,
            prevent_events: false,
            silence_frames: 0,
            soft_clip,
            thread_pool,
            ws: None,

            keepalive_deadline: deadline,
            keepalive_packet,

            tracks,
            track_handles,
            track_actions: Vec::new(),

            sample_buffer,
            symph_mix,
            resample_scratch,

            filters: Vec::new(),
            filter_scratch_a: Vec::with_capacity(STEREO_FRAME_SIZE * 4),
            filter_scratch_b: Vec::with_capacity(STEREO_FRAME_SIZE * 4),
            filter_ring: VecDeque::with_capacity(STEREO_FRAME_SIZE * 8),
            crossfade: None,
            conn_diag: None,
            empty_buffer_this_tick: false,

            #[cfg(test)]
            remaining_loops: None,
            #[cfg(test)]
            raw_msg: None,
        }
    }

    fn set_bitrate(&mut self, bitrate: Bitrate) -> Result<()> {
        self.encoder.set_bitrate(bitrate).map_err(Into::into)
    }

    pub(crate) fn do_rebuilds(
        &mut self,
        event_failure: bool,
        conn_failure: bool,
    ) -> StdResult<(), SendError<CoreMessage>> {
        // event failure? rebuild interconnect.
        // ws or udp failure? full connect
        // (soft reconnect is covered by the ws task.)
        //
        // in both cases, send failure is fatal,
        // but will only occur on disconnect.
        if event_failure {
            self.rebuild_interconnect()?;
        }

        if conn_failure {
            self.full_reconnect_gateway()?;
        }

        Ok(())
    }

    pub(crate) fn rebuild_interconnect(&mut self) -> StdResult<(), SendError<CoreMessage>> {
        self.prevent_events = true;
        self.interconnect
            .core
            .send(CoreMessage::RebuildInterconnect)
    }

    pub(crate) fn full_reconnect_gateway(&mut self) -> StdResult<(), SendError<CoreMessage>> {
        self.conn_active = None;
        self.interconnect.core.send(CoreMessage::FullReconnect)
    }

    #[inline]
    pub(crate) fn handle_message(
        &mut self,
        msg: MixerMessage,
        packet: &mut [u8],
    ) -> (bool, bool, bool) {
        let mut events_failure = false;
        let mut conn_failure = false;
        let mut should_exit = false;

        let error = match msg {
            MixerMessage::AddTrack(t) => self.add_track(*t),
            MixerMessage::SetTrack(t) => {
                if !self.tracks.is_empty() {
                    let reason = if t.is_some() {
                        "track_replaced"
                    } else {
                        "track_end"
                    };
                    self.log_conn_diag(reason, Instant::now());
                }
                if let Some(diag) = &mut self.conn_diag {
                    diag.last_send_at = None;
                }
                self.retire_tracks();
                self.filter_ring.clear();
                self.crossfade = None;
                for filter in &mut self.filters {
                    filter.reset();
                }

                let mut out = self.fire_event(EventMessage::RemoveAllTracks);

                if let Some(t) = t {
                    // Do this unconditionally: this affects local state infallibly,
                    // with the event installation being the remote part.
                    if let Err(e) = self.add_track(*t) {
                        out = Err(e);
                    }
                }

                out
            },
            MixerMessage::Crossfade(mut in_ctx, spec) => {
                let in_uuid = in_ctx.track.uuid;
                in_ctx.track.volume = 0.0;
                self.crossfade = (!spec.duration.is_zero()).then_some(ActiveCrossfade {
                    out_uuid: spec.out_uuid,
                    in_uuid,
                    elapsed: Duration::ZERO,
                    duration: spec.duration,
                    curve: spec.curve,
                    master_volume: spec.master_volume,
                    active_this_tick: false,
                    not_ready_this_tick: false,
                });
                self.add_track(*in_ctx)
            },
            MixerMessage::SetCrossfadeVolume(master_volume) => {
                if let Some(cf) = &mut self.crossfade {
                    cf.master_volume = master_volume;
                }
                Ok(())
            },
            MixerMessage::SetBitrate(b) => {
                self.bitrate = b;
                if let Err(e) = self.set_bitrate(b) {
                    error!("Failed to update bitrate {:?}", e);
                }
                Ok(())
            },
            MixerMessage::SetFilters(filters) => {
                self.filters = filters;
                self.filter_ring.clear();
                let filters_active = self.has_active_filters();
                for track in &mut self.tracks {
                    if track.mix_state.passthrough == Passthrough::Active {
                        track.mix_state.passthrough = Passthrough::Inactive;
                    }
                    if filters_active {
                        track.prepare_opus_fallback(&self.thread_pool);
                    }
                }
                Ok(())
            },
            MixerMessage::SetMute(m) => {
                self.muted = m;
                Ok(())
            },
            MixerMessage::SetConn(conn, ssrc) => {
                if self.conn_diag.as_ref().is_some_and(ConnDiag::has_activity) {
                    self.log_conn_diag("reconnect", Instant::now());
                }
                self.conn_active = Some(conn);
                self.init_conn_diag(ssrc);
                let mut rtp = MutableRtpPacket::new(packet).expect(
                    "Too few bytes in self.packet for RTP header.\
                        (Blame: VOICE_PACKET_MAX?)",
                );
                rtp.set_ssrc(ssrc);
                rtp.set_sequence(random::<u16>().into());
                rtp.set_timestamp(random::<u32>().into());
                self.deadline = Instant::now();

                self.update_keepalive(ssrc);
                Ok(())
            },
            MixerMessage::DropConn => {
                if self.conn_diag.as_ref().is_some_and(ConnDiag::has_activity) {
                    self.log_conn_diag("disconnect", Instant::now());
                }
                self.conn_diag = None;
                self.conn_active = None;
                Ok(())
            },
            MixerMessage::ReplaceInterconnect(i) => {
                self.prevent_events = false;

                if let Some(ws) = &self.ws {
                    conn_failure |= ws.send(WsMessage::ReplaceInterconnect(i.clone())).is_err();
                }

                #[cfg(feature = "receive")]
                if let Some(conn) = &self.conn_active {
                    conn_failure |= conn
                        .udp_rx
                        .send(UdpRxMessage::ReplaceInterconnect(i.clone()))
                        .is_err();
                }

                self.interconnect = i;

                self.rebuild_tracks()
            },
            MixerMessage::SetConfig(new_config) => {
                if new_config.mix_mode != self.config.mix_mode {
                    self.soft_clip = SoftClip::new(new_config.mix_mode.to_opus());
                    if let Ok(enc) = new_encoder(self.bitrate, new_config.mix_mode) {
                        self.encoder = enc;
                    } else {
                        self.bitrate = DEFAULT_BITRATE;
                        self.encoder = new_encoder(self.bitrate, new_config.mix_mode)
                            .expect("Failed fallback rebuild of OpusEncoder with safe inputs.");
                    }

                    let sl = new_config.mix_mode.symph_layout();
                    self.sample_buffer = SampleBuffer::<f32>::new(
                        MONO_FRAME_SIZE as u64,
                        SignalSpec::new_with_layout(SAMPLE_RATE_RAW as u32, sl),
                    );
                    self.symph_mix = AudioBuffer::<f32>::new(
                        MONO_FRAME_SIZE as u64,
                        SignalSpec::new_with_layout(SAMPLE_RATE_RAW as u32, sl),
                    );
                }

                self.config = Arc::new(
                    #[cfg(feature = "receive")]
                    new_config.clone(),
                    #[cfg(not(feature = "receive"))]
                    new_config,
                );

                let preallocated_tracks = usize::from(self.config.preallocated_tracks);
                if self.tracks.capacity() < preallocated_tracks {
                    self.tracks.reserve(preallocated_tracks - self.tracks.len());
                }

                #[cfg(feature = "receive")]
                if let Some(conn) = &self.conn_active {
                    if let crate::driver::DecodeMode::Decode(decode_config) = new_config.decode_mode
                    {
                        let msg = UdpRxMessage::SetConfig(decode_config);
                        conn_failure |= conn.udp_rx.send(msg).is_err();
                    }
                }

                Ok(())
            },
            MixerMessage::RebuildEncoder => match new_encoder(self.bitrate, self.config.mix_mode) {
                Ok(encoder) => {
                    self.encoder = encoder;
                    Ok(())
                },
                Err(e) => {
                    error!("Failed to rebuild encoder. Resetting bitrate. {:?}", e);
                    self.bitrate = DEFAULT_BITRATE;
                    self.encoder = new_encoder(self.bitrate, self.config.mix_mode)
                        .expect("Failed fallback rebuild of OpusEncoder with safe inputs.");
                    Ok(())
                },
            },
            MixerMessage::Ws(new_ws_handle) => {
                self.ws = new_ws_handle;
                if let Err(e) = self.send_gateway_speaking() {
                    conn_failure |= e.should_trigger_connect();
                }
                Ok(())
            },
            MixerMessage::Poison => {
                should_exit = true;
                Ok(())
            },
        };

        if let Err(e) = error {
            events_failure |= e.should_trigger_interconnect_rebuild();
            conn_failure |= e.should_trigger_connect();
        }

        (events_failure, conn_failure, should_exit)
    }

    pub(crate) fn init_conn_diag(&mut self, ssrc: u32) {
        self.conn_diag = Some(ConnDiag::new(ssrc));
    }

    pub(crate) fn has_playing_track(&self) -> bool {
        self.tracks.iter().any(|t| t.playing.is_playing())
    }

    pub(crate) fn record_tick_timing(
        &mut self,
        late_tick: bool,
        skipped_ticks: u64,
        has_activity: bool,
    ) {
        if has_activity {
            if let Some(diag) = &mut self.conn_diag {
                if late_tick {
                    diag.late_ticks += 1;
                }
                diag.skipped_ticks += skipped_ticks;
            }
        }
    }

    pub(crate) fn log_conn_diag(&mut self, reason: &'static str, now: Instant) {
        let Some(diag) = &mut self.conn_diag else {
            return;
        };
        diag.last_summary_at = now;
        diag.last_logged_snapshot = diag.snapshot();
        tracing::info!(
            target: "kairo::voice_diag",
            reason,
            ssrc = diag.ssrc,
            packets_sent = diag.packets_sent,
            send_failures_would_block = diag.send_failures_would_block,
            send_failures_other = diag.send_failures_other,
            late_ticks = diag.late_ticks,
            skipped_ticks = diag.skipped_ticks,
            empty_buffer_ticks = diag.empty_buffer_ticks,
            max_send_gap_ms = format_args!("{:.2}", diag.max_send_gap_us as f64 / 1000.0),
            "voice send diagnostics"
        );
    }

    pub(crate) fn maybe_log_conn_diag(&mut self, now: Option<Instant>) {
        let now = now.unwrap_or_else(Instant::now);
        let should_log = self.conn_diag.as_ref().is_some_and(|diag| {
            now.saturating_duration_since(diag.last_summary_at) >= Duration::from_secs(10)
                && (diag.snapshot() != diag.last_logged_snapshot || !self.tracks.is_empty())
        });
        if should_log {
            self.log_conn_diag("periodic_10s", now);
        }
    }

    pub(crate) fn update_keepalive(&mut self, ssrc: u32) {
        let mut ka = MutableKeepalivePacket::new(&mut self.keepalive_packet[..])
            .expect("FATAL: Insufficient bytes given to keepalive packet.");
        ka.set_ssrc(ssrc);
        self.keepalive_deadline = self.deadline + UDP_KEEPALIVE_GAP;
    }

    #[inline]
    pub(crate) fn fire_event(&self, event: EventMessage) -> Result<()> {
        // As this task is responsible for noticing the potential death of an event context,
        // it's responsible for not forcibly recreating said context repeatedly.
        if !self.prevent_events {
            self.interconnect.events.send(event)?;
        }

        Ok(())
    }

    #[inline]
    pub fn add_track(&mut self, track: TrackContext) -> Result<()> {
        let (track, evts, state, handle) = InternalTrack::decompose_track(track);
        self.tracks.push(track);
        self.track_handles.push(handle.clone());
        self.interconnect
            .events
            .send(EventMessage::AddTrack(evts, state, handle))?;

        Ok(())
    }

    fn retire_track(disposer: &DisposalThread, track: InternalTrack, handle: TrackHandle) {
        if let InputState::Ready(ReadyInput::Async(stream), _) = &track.input {
            stream.cancel();
        }
        disposer.dispose(DisposalMessage::Track(Box::new(track), handle));
    }

    fn retire_tracks(&mut self) {
        for (track, handle) in self.tracks.drain(..).zip(self.track_handles.drain(..)) {
            Self::retire_track(&self.disposer, track, handle);
        }
    }

    // rebuilds the event thread's view of each track, in event of a full rebuild.
    #[inline]
    fn rebuild_tracks(&mut self) -> Result<()> {
        for (track, handle) in self.tracks.iter().zip(self.track_handles.iter()) {
            let evts = EventStore::default();
            let state = track.state();
            let handle = handle.clone();

            self.interconnect
                .events
                .send(EventMessage::AddTrack(evts, state, handle))?;
        }

        Ok(())
    }

    #[inline]
    pub(crate) fn audio_commands_events(&mut self) -> Result<()> {
        // Apply user commands.
        let mixer_has_filters = self.has_active_filters();
        let has_crossfade = self.crossfade.is_some();
        self.track_actions.clear();
        for (i, track) in self.tracks.iter_mut().enumerate() {
            self.track_actions
                .push(track.process_commands(i, &self.interconnect));
        }
        let playing_ct = self
            .tracks
            .iter()
            .filter(|t| t.playing.is_playing())
            .count();
        for (i, (track, action)) in self
            .tracks
            .iter_mut()
            .zip(self.track_actions.drain(..))
            .enumerate()
        {
            let initial_passthrough = !mixer_has_filters
                && !has_crossfade
                && playing_ct <= 1
                && (track.volume - 1.0).abs() < f32::EPSILON;

            if !initial_passthrough && track.playing.is_playing() {
                track.prepare_opus_fallback(&self.thread_pool);
            }

            if let Some(req) = action.seek_point {
                track.seek(
                    i,
                    req,
                    &self.interconnect,
                    &self.thread_pool,
                    &self.config,
                    (self.prevent_events, initial_passthrough),
                );
            }

            if let Some(callback) = action.make_playable {
                if let Err(e) = track.get_or_ready_input(
                    i,
                    &self.interconnect,
                    &self.thread_pool,
                    &self.config,
                    self.prevent_events,
                    initial_passthrough,
                ) {
                    track.callbacks.make_playable = Some(callback);
                    if let Some(fail) = e.as_user() {
                        track.playing = PlayMode::Errored(fail);
                    }
                    if let Some(req) = e.into_seek_request() {
                        track.seek(
                            i,
                            req,
                            &self.interconnect,
                            &self.thread_pool,
                            &self.config,
                            (self.prevent_events, initial_passthrough),
                        );
                    }
                } else {
                    // Track is already ready: don't register callback and just act.
                    drop(callback.send(Ok(())));
                }
            }
        }

        let mut i = 0;
        while i < self.tracks.len() {
            let track = self
                .tracks
                .get_mut(i)
                .expect("Tried to remove an illegal track index.");

            if track.playing.is_done() {
                let p_state = track.playing.clone();
                let track = self.tracks.swap_remove(i);
                let handle = self.track_handles.swap_remove(i);
                Self::retire_track(&self.disposer, track, handle);
                self.log_conn_diag("track_end", Instant::now());
                if !self.has_playing_track() {
                    if let Some(diag) = &mut self.conn_diag {
                        diag.last_send_at = None;
                    }
                }

                self.fire_event(EventMessage::ChangeState(
                    i,
                    TrackStateChange::Mode(p_state),
                ))?;
            } else {
                let expected = usize::from(
                    track.playing.is_playing() && track.input.ready_state() == ReadyState::Playable,
                );
                if track.frames_this_tick != expected && !self.prevent_events {
                    self.interconnect.events.send(EventMessage::ChangeState(
                        i,
                        TrackStateChange::Clock {
                            position: track.position,
                            play_time: track.play_time,
                        },
                    ))?;
                }
                track.frames_this_tick = 0;
                i += 1;
            }
        }

        // Tick -- receive side also handles removals in same manner after it increments
        // times etc.
        self.fire_event(EventMessage::Tick)?;

        Ok(())
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn test_signal_empty_tick(&self) {
        match &self.config.override_connection {
            Some(OutputMode::Raw(tx)) => {
                drop(tx.send(crate::driver::test_config::TickMessage::NoEl));
            },
            Some(OutputMode::Rtp(tx)) => {
                drop(tx.send(crate::driver::test_config::TickMessage::NoEl));
            },
            Some(OutputMode::TimedRtp(tx)) => {
                let _ = tx.send((Instant::now(), None));
            },
            None => {},
        }
    }

    pub fn crypto_mode(&self) -> CryptoMode {
        self.conn_active
            .as_ref()
            .map_or(self.config.crypto_mode, |v| v.crypto_state.kind())
    }

    #[inline]
    pub fn mix_and_build_packet(&mut self, packet: &mut [u8]) -> Result<usize> {
        self.empty_buffer_this_tick = false;
        if let Some(cf) = &mut self.crossfade {
            cf.active_this_tick = false;
            cf.not_ready_this_tick = false;
        }
        self.apply_crossfade_volumes();
        if !self.config.async_frame_buffering {
            self.advance_crossfade_clock();
        }

        // Walk over all the audio files, combining into one audio frame according
        // to volume, play state, etc.
        let mut mix_len = if self.has_active_filters() {
            self.mix_with_filters(packet)
        } else {
            self.symph_mix.clear();
            self.symph_mix.render_reserved(Some(MONO_FRAME_SIZE));
            self.resample_scratch.clear();
            let out = self.mix_tracks(packet);
            if matches!(out, MixType::MixedPcm(n) if n > 0) {
                self.sample_buffer.copy_interleaved_typed(&self.symph_mix);
            }
            out
        };
        if self.config.async_frame_buffering {
            self.advance_crossfade_clock();
        }

        if self.muted {
            mix_len = MixType::MixedPcm(0);
        }

        // Explicit "Silence" frame handling: if there is no mixed data, we must send
        // ~5 frames of silence (unless another good audio frame appears) before we
        // stop sending RTP frames.
        if mix_len == MixType::MixedPcm(0) {
            if self.silence_frames > 0 {
                self.silence_frames -= 1;
                let mut rtp = MutableRtpPacket::new(packet).expect(
                    "FATAL: Too few bytes in self.packet for RTP header.\
                        (Blame: VOICE_PACKET_MAX?)",
                );

                let payload = rtp.payload_mut();
                let pre_len = self.crypto_mode().payload_prefix_len();

                payload[pre_len..pre_len + SILENT_FRAME.len()].copy_from_slice(&SILENT_FRAME[..]);

                mix_len = MixType::Passthrough(SILENT_FRAME.len());
            } else {
                // Per official guidelines, send 5x silence BEFORE we stop speaking.
                if !self.has_playing_track() {
                    if let Some(diag) = &mut self.conn_diag {
                        diag.last_send_at = None;
                    }
                }
                return Ok(0);
            }
        } else {
            self.silence_frames = 5;

            if let MixType::MixedPcm(n) = mix_len {
                if self.config.use_softclip {
                    self.soft_clip.apply(
                        &mut self.sample_buffer.samples_mut()
                            [..n * self.config.mix_mode.channels()],
                    );
                }
            }
        }

        // For the benefit of test cases, send the raw un-RTP'd data.
        #[cfg(test)]
        let out = if let Some(OutputMode::Raw(_)) = &self.config.override_connection {
            // This case has been handled before buffer clearing above.
            let msg = match mix_len {
                MixType::Passthrough(len) if len == SILENT_FRAME.len() => OutputMessage::Silent,
                MixType::Passthrough(len) => {
                    let rtp = RtpPacket::new(packet).expect(
                        "FATAL: Too few bytes in self.packet for RTP header.\
                            (Blame: VOICE_PACKET_MAX?)",
                    );
                    let payload = rtp.payload();
                    let opus_frame =
                        (payload[self.crypto_mode().payload_prefix_len()..][..len]).to_vec();

                    OutputMessage::Passthrough(opus_frame)
                },
                MixType::MixedPcm(_) => OutputMessage::Mixed(
                    self.sample_buffer.samples()[..self.config.mix_mode.sample_count_in_frame()]
                        .to_vec(),
                ),
            };

            self.raw_msg = Some(msg);

            Ok(1)
        } else {
            self.prep_packet(mix_len, packet)
        };

        #[cfg(not(test))]
        let out = self.prep_packet(mix_len, packet);

        // Zero out all planes of the mix buffer if any audio was written.
        if matches!(mix_len, MixType::MixedPcm(a) if a > 0) {
            for plane in self.symph_mix.planes_mut().planes() {
                plane.fill(0.0);
            }
        }

        out
    }

    #[inline]
    fn prep_packet(&mut self, mix_len: MixType, packet: &mut [u8]) -> Result<usize> {
        let send_buffer = self.sample_buffer.samples();

        let Some(conn) = self.conn_active.as_mut() else {
            return Ok(0);
        };

        let mut rtp = MutableRtpPacket::new(packet).expect(
            "FATAL: Too few bytes in self.packet for RTP header.\
                (Blame: VOICE_PACKET_MAX?)",
        );

        let payload = rtp.payload_mut();
        let crypto_mode = conn.crypto_state.kind();
        let first_payload_byte = crypto_mode.payload_prefix_len();
        let total_payload_space = payload.len() - crypto_mode.payload_suffix_len();

        // If passthrough, Opus payload in place already.
        // Else encode into buffer with space for AEAD encryption headers.
        let mut payload_len = match mix_len {
            MixType::Passthrough(opus_len) => opus_len,
            MixType::MixedPcm(_samples) => self.encoder.encode_float(
                &send_buffer[..self.config.mix_mode.sample_count_in_frame()],
                &mut payload[first_payload_byte..total_payload_space],
            )?,
        };

        if conn.dave_protocol_version.load(Ordering::Relaxed) != 0 {
            if let Some(ref mut dave_session) = *conn.dave_session.write().unwrap() {
                if dave_session.is_ready() {
                    if !dave_session.can_encrypt() {
                        return Ok(0);
                    }

                    let encrypted = dave_session
                        .encrypt_opus(
                            &payload[first_payload_byte..first_payload_byte + payload_len],
                        )?
                        .into_owned();
                    payload_len = encrypted.len();

                    payload[first_payload_byte..first_payload_byte + payload_len]
                        .copy_from_slice(&encrypted);
                }
            }
        }

        let final_payload_size = conn
            .crypto_state
            .write_packet_nonce(&mut rtp, first_payload_byte + payload_len);

        // Packet encryption ignored in test modes.
        #[cfg(not(test))]
        let encrypt = true;
        #[cfg(test)]
        let encrypt = self.config.override_connection.is_none();

        if encrypt {
            conn.cipher
                .encrypt_pkt_in_place(&mut rtp, final_payload_size)?;
        }

        Ok(RtpPacket::minimum_packet_size() + final_payload_size)
    }

    #[inline]
    pub(crate) fn send_packet(&mut self, packet: &[u8]) -> Result<()> {
        #[cfg(test)]
        let send_status = if let Some(OutputMode::Raw(tx)) = &self.config.override_connection {
            // This case has been handled before buffer clearing in `mix_and_build_packet`.
            drop(tx.send(self.raw_msg.clone().unwrap().into()));

            Ok(())
        } else {
            self.send_packet_(packet)
        };

        #[cfg(not(test))]
        let send_status = self.send_packet_(packet);

        match &send_status {
            Ok(()) if self.conn_active.is_some() => {
                if let Some(diag) = &mut self.conn_diag {
                    diag.packets_sent += 1;
                    let now = Instant::now();
                    if let Some(prev) = diag.last_send_at {
                        let gap_us =
                            u64::try_from(now.duration_since(prev).as_micros()).unwrap_or(u64::MAX);
                        diag.max_send_gap_us = diag.max_send_gap_us.max(gap_us);
                    }
                    diag.last_send_at = Some(now);
                }
            },
            Ok(()) => {},
            Err(Error::Io(io_err)) if io_err.kind() == std::io::ErrorKind::WouldBlock => {
                if let Some(diag) = &mut self.conn_diag {
                    diag.send_failures_would_block += 1;
                }
            },
            Err(_) => {
                if let Some(diag) = &mut self.conn_diag {
                    diag.send_failures_other += 1;
                }
            },
        }

        send_status.or_else(Error::disarm_would_block)?;

        Ok(())
    }

    #[inline]
    fn send_packet_(&self, packet: &[u8]) -> Result<()> {
        let Some(conn) = self.conn_active.as_ref() else {
            return Ok(());
        };

        #[cfg(test)]
        if let Some(OutputMode::TimedRtp(tx)) = &self.config.override_connection {
            let sequence = u16::from_be_bytes([packet[2], packet[3]]);
            let _ = tx.send((Instant::now(), Some(sequence)));
        } else if let Some(OutputMode::Rtp(tx)) = &self.config.override_connection {
            // Test mode: send unencrypted (compressed) packets to local receiver.
            drop(tx.send(packet.to_vec().into()));
        } else {
            conn.udp_tx.send(packet)?;
        }

        #[cfg(not(test))]
        {
            // Normal operation: send encrypted payload to UDP Tx task.
            conn.udp_tx.send(packet)?;
        }

        Ok(())
    }

    #[inline]
    pub(crate) fn check_and_send_keepalive(&mut self, now: Option<Instant>) -> Result<()> {
        if let Some(conn) = self.conn_active.as_mut() {
            let now = now.unwrap_or_else(Instant::now);
            if now >= self.keepalive_deadline {
                self.keepalive_deadline = now + UDP_KEEPALIVE_GAP;
                conn.udp_tx
                    .send(&self.keepalive_packet)
                    .map(|_| ())
                    .map_err(Error::from)
                    .or_else(Error::disarm_would_block)?;
            }
        }

        Ok(())
    }

    #[inline]
    pub(crate) fn send_gateway_speaking(&self) -> Result<()> {
        if let Some(ws) = &self.ws {
            ws.send(WsMessage::Speaking(true))?;
        }

        Ok(())
    }

    #[inline]
    pub(crate) fn send_gateway_not_speaking(&self) {
        if let Some(ws) = &self.ws {
            // NOTE: this explicit `drop` should prevent a catastrophic thread pileup.
            // A full reconnect might cause an inner closed connection.
            // It's safer to leave the central task to clean this up and
            // pass the mixer a new channel.
            drop(ws.send(WsMessage::Speaking(false)));
        }
    }

    fn apply_crossfade_volumes(&mut self) {
        let Some(mut cf) = self.crossfade.take() else {
            return;
        };
        let out_idx = self
            .track_handles
            .iter()
            .position(|h| h.uuid() == cf.out_uuid);
        let in_idx = self
            .track_handles
            .iter()
            .position(|h| h.uuid() == cf.in_uuid);
        let (Some(oi), Some(ii)) = (out_idx, in_idx) else {
            for idx in out_idx.into_iter().chain(in_idx) {
                self.tracks[idx].volume = cf.master_volume;
                drop(self.fire_event(EventMessage::ChangeState(
                    idx,
                    TrackStateChange::Volume(cf.master_volume),
                )));
            }
            return;
        };
        if self.tracks[oi].playing.is_done() || self.tracks[ii].playing.is_done() {
            let survivor = if self.tracks[oi].playing.is_done() {
                ii
            } else {
                oi
            };
            self.tracks[survivor].volume = cf.master_volume;
            drop(self.fire_event(EventMessage::ChangeState(
                survivor,
                TrackStateChange::Volume(cf.master_volume),
            )));
            return;
        }
        if !self.tracks[oi].playing.is_playing()
            || !self.tracks[ii].playing.is_playing()
            || self.tracks[ii].input.ready_state() != ReadyState::Playable
            || self.tracks[oi].is_opus_fallback_staging(&self.thread_pool)
        {
            self.crossfade = Some(cf);
            return;
        }

        let next_elapsed = cf.elapsed.saturating_add(TIMESTEP_LENGTH);
        let progress = (next_elapsed.as_secs_f64() / cf.duration.as_secs_f64()).min(1.0);
        self.tracks[oi].volume = cf.master_volume * cf.curve.ease_out(progress) as f32;
        self.tracks[ii].volume = cf.master_volume * cf.curve.ease(progress) as f32;
        cf.active_this_tick = true;
        self.crossfade = Some(cf);
    }

    fn advance_crossfade_clock(&mut self) {
        let Some(mut cf) = self.crossfade.take() else {
            return;
        };
        if !cf.active_this_tick || cf.not_ready_this_tick {
            self.crossfade = Some(cf);
            return;
        }
        let out_idx = self
            .track_handles
            .iter()
            .position(|h| h.uuid() == cf.out_uuid);
        let in_idx = self
            .track_handles
            .iter()
            .position(|h| h.uuid() == cf.in_uuid);
        let (Some(oi), Some(ii)) = (out_idx, in_idx) else {
            return;
        };

        cf.elapsed = cf.elapsed.saturating_add(TIMESTEP_LENGTH);
        if cf.elapsed >= cf.duration {
            self.tracks[ii].volume = cf.master_volume;
            self.tracks[oi].playing = PlayMode::Stop;
            drop(self.fire_event(EventMessage::ChangeState(
                ii,
                TrackStateChange::Volume(cf.master_volume),
            )));
        } else {
            self.crossfade = Some(cf);
        }
    }

    #[inline]
    fn mix_tracks(&mut self, packet: &mut [u8]) -> MixType {
        // Get a slice of bytes to write in data for Opus packet passthrough.
        let mut rtp = MutableRtpPacket::new(packet).expect(
            "FATAL: Too few bytes in self.packet for RTP header.\
                (Blame: VOICE_PACKET_MAX?)",
        );
        let payload = rtp.payload_mut();
        let opus_frame = &mut payload[self.crypto_mode().payload_prefix_len()..];

        // Opus frame passthrough.
        // This requires that we have only one PLAYING track, who has volume 1.0, and an
        // Opus codec type (verified later in mix_symph_indiv).
        //
        // We *could* cache the number of live tracks separately, but that makes this
        // quite fragile given all the ways a user can alter the PlayMode.
        let mut num_live = 0;
        let mut last_live_vol = 1.0;
        for track in &self.tracks {
            if track.playing.is_playing() {
                num_live += 1;
                last_live_vol = track.volume;
            }
        }
        let do_passthrough = !self.has_active_filters()
            && num_live == 1
            && (last_live_vol - 1.0).abs() < f32::EPSILON;

        let mut len = 0;
        for (i, track) in self.tracks.iter_mut().enumerate() {
            let vol = track.volume;

            // This specifically tries to get tracks who are "preparing",
            // so that event handlers and the like can all be fired without
            // the track being in a `Play` state.
            if !track.should_check_input() {
                continue;
            }

            let should_play = track.playing.is_playing();

            let initial_passthrough = do_passthrough;
            let input = track.get_or_ready_input(
                i,
                &self.interconnect,
                &self.thread_pool,
                &self.config,
                self.prevent_events,
                initial_passthrough,
            );

            let (input, mix_state) = match input {
                Ok(i) => i,
                Err(InputReadyingError::Waiting) => continue,
                Err(InputReadyingError::NeedsSeek(req)) => {
                    track.seek(
                        i,
                        req,
                        &self.interconnect,
                        &self.thread_pool,
                        &self.config,
                        (self.prevent_events, initial_passthrough),
                    );
                    continue;
                },
                // TODO: allow for retry in given time.
                Err(e) => {
                    if let Some(fail) = e.as_user() {
                        track.playing = PlayMode::Errored(fail);
                    }
                    continue;
                },
            };

            // Now that we have dealt with potential errors in preparing tracks,
            // only do any mixing if the track is to be played!
            if !should_play {
                continue;
            }

            let (mix_type, status) = match input {
                ReadyInput::Sync(parsed) => mix_logic::mix_symph_indiv(
                    &mut self.symph_mix,
                    &mut self.resample_scratch,
                    parsed,
                    mix_state,
                    vol,
                    do_passthrough.then_some(&mut *opus_frame),
                ),
                ReadyInput::Async(stream) => stream.try_pull(
                    &self.thread_pool,
                    do_passthrough,
                    &mut self.symph_mix,
                    vol,
                    do_passthrough.then_some(&mut *opus_frame),
                ),
            };

            let return_here = if let MixType::MixedPcm(pcm_len) = mix_type {
                len = len.max(pcm_len);
                false
            } else {
                if mix_state.passthrough == Passthrough::Inactive {
                    if let ReadyInput::Sync(parsed) = input {
                        parsed.decoder.reset();
                    }
                }
                mix_state.passthrough = Passthrough::Active;
                true
            };

            // FIXME: allow Ended to trigger a seek/loop/revisit in the same mix cycle?
            // Would this be possible with special-casing to mark some inputs as fast
            // to recreate? Probably not doable in the general case.
            match status {
                MixStatus::Live => track.step_frame(),
                MixStatus::NotReady => {
                    if !self.empty_buffer_this_tick {
                        self.empty_buffer_this_tick = true;
                        if let Some(diag) = &mut self.conn_diag {
                            diag.empty_buffer_ticks += 1;
                        }
                    }
                    if let Some(cf) = &mut self.crossfade {
                        let uuid = self.track_handles[i].uuid();
                        if uuid == cf.out_uuid || uuid == cf.in_uuid {
                            cf.not_ready_this_tick = true;
                        }
                    }
                },
                MixStatus::Errored(e) => {
                    track.playing = PlayMode::Errored(PlayError::Decode(e.into()));
                },
                MixStatus::Ended if track.do_loop() => {
                    drop(self.track_handles[i].seek(Duration::default()));
                    if !self.prevent_events {
                        // position update is sent out later, when the seek concludes.
                        drop(self.interconnect.events.send(EventMessage::ChangeState(
                            i,
                            TrackStateChange::Loops(track.loops, false),
                        )));
                    }
                },
                MixStatus::Ended => {
                    track.end();
                },
            }

            // This needs to happen here due to borrow checker shenanigans.
            if return_here {
                return mix_type;
            }
        }

        MixType::MixedPcm(len)
    }

    #[inline]
    fn has_active_filters(&self) -> bool {
        self.filters.iter().any(|filter| !filter.is_idle())
    }

    fn mix_with_filters(&mut self, packet: &mut [u8]) -> MixType {
        const MAX_FILTER_PULLS: usize = 4;

        let channels = self.config.mix_mode.channels();
        let frame_samples = self.config.mix_mode.sample_count_in_frame();

        for _ in 0..MAX_FILTER_PULLS {
            if self.filter_ring.len() >= frame_samples {
                break;
            }
            if self.drain_pending_filters(channels) {
                continue;
            }

            self.symph_mix.clear();
            self.symph_mix.render_reserved(Some(MONO_FRAME_SIZE));
            self.resample_scratch.clear();

            let mixed = self.mix_tracks(packet);
            match mixed {
                MixType::MixedPcm(n) if n > 0 => {
                    self.sample_buffer.copy_interleaved_typed(&self.symph_mix);
                    for plane in self.symph_mix.planes_mut().planes() {
                        plane.fill(0.0);
                    }
                    let used = n * channels;
                    self.filter_scratch_a.clear();
                    self.filter_scratch_a
                        .extend_from_slice(&self.sample_buffer.samples()[..used]);
                    self.apply_filter_chain();
                    self.filter_ring.extend(self.filter_scratch_a.drain(..));
                },
                MixType::MixedPcm(_) => {
                    if !self.drain_pending_filters(channels) {
                        break;
                    }
                },
                MixType::Passthrough(_) => {
                    // Passthrough is disabled when active filters are present.
                    break;
                },
            }
        }

        if self.filter_ring.is_empty() {
            return MixType::MixedPcm(0);
        }

        let dst = self.sample_buffer.samples_mut();
        let take = self.filter_ring.len().min(frame_samples);
        for slot in &mut dst[..take] {
            *slot = self.filter_ring.pop_front().unwrap_or(0.0);
        }
        if take < frame_samples {
            dst[take..frame_samples].fill(0.0);
        }

        MixType::MixedPcm(MONO_FRAME_SIZE)
    }

    fn apply_filter_chain(&mut self) {
        let channels = self.config.mix_mode.channels();
        for filter in &mut self.filters {
            if filter.is_idle() {
                continue;
            }
            self.filter_scratch_b.clear();
            let written_frames =
                filter.process(&self.filter_scratch_a, &mut self.filter_scratch_b, channels);
            self.filter_scratch_b.truncate(written_frames * channels);
            std::mem::swap(&mut self.filter_scratch_a, &mut self.filter_scratch_b);
            if self.filter_scratch_a.is_empty() {
                break;
            }
        }
    }

    fn drain_pending_filters(&mut self, channels: usize) -> bool {
        let mut drained_any = false;
        let len = self.filters.len();
        for idx in 0..len {
            if self.filters[idx].is_idle() || !self.filters[idx].has_pending() {
                continue;
            }
            self.filter_scratch_a.clear();
            let written = self.filters[idx].drain_pending(
                &mut self.filter_scratch_a,
                MONO_FRAME_SIZE,
                channels,
            );
            self.filter_scratch_a.truncate(written * channels);
            if self.filter_scratch_a.is_empty() {
                continue;
            }
            for downstream in &mut self.filters[idx + 1..] {
                if downstream.is_idle() {
                    continue;
                }
                self.filter_scratch_b.clear();
                let next_frames = downstream.process(
                    &self.filter_scratch_a,
                    &mut self.filter_scratch_b,
                    channels,
                );
                self.filter_scratch_b.truncate(next_frames * channels);
                std::mem::swap(&mut self.filter_scratch_a, &mut self.filter_scratch_b);
                if self.filter_scratch_a.is_empty() {
                    break;
                }
            }
            if !self.filter_scratch_a.is_empty() {
                self.filter_ring.extend(self.filter_scratch_a.drain(..));
                drained_any = true;
                break;
            }
        }
        drained_any
    }
}

#[cfg(test)]
mod filter_tests {
    use super::*;
    use crate::constants::test_data::FILE_DCA_TARGET;
    use crate::driver::{CrossfadeSpec, Driver};
    use crate::events::{Event, EventContext, EventHandler, TrackEvent};
    use crate::input::File;
    use async_trait::async_trait;
    use std::sync::atomic::AtomicUsize;

    struct GainFilter {
        gain: f32,
        idle: bool,
    }

    impl AudioFilter for GainFilter {
        fn process(&mut self, input: &[f32], output: &mut Vec<f32>, channels: usize) -> usize {
            output.clear();
            output.extend(input.iter().map(|s| s * self.gain));
            input.len() / channels
        }

        fn reset(&mut self) {}

        fn is_idle(&self) -> bool {
            self.idle
        }
    }

    struct BufferedStretchFilter {
        calls: Arc<AtomicUsize>,
        pending: VecDeque<f32>,
    }

    impl AudioFilter for BufferedStretchFilter {
        fn process(&mut self, input: &[f32], output: &mut Vec<f32>, channels: usize) -> usize {
            self.calls.fetch_add(1, Ordering::AcqRel);
            output.clear();
            // Duplicate every input sample (0.5x stretch rate) to populate pending output.
            self.pending.extend(input.iter().copied());
            self.pending.extend(input.iter().copied());
            self.drain_pending(output, MONO_FRAME_SIZE, channels)
        }

        fn has_pending(&self) -> bool {
            !self.pending.is_empty()
        }

        fn drain_pending(
            &mut self,
            output: &mut Vec<f32>,
            max_frames: usize,
            channels: usize,
        ) -> usize {
            output.clear();
            let frames = (self.pending.len() / channels).min(max_frames);
            output.extend(self.pending.drain(..frames * channels));
            frames
        }

        fn reset(&mut self) {
            self.pending.clear();
        }
    }

    struct CounterHandler(Arc<AtomicUsize>);

    #[async_trait]
    impl EventHandler for CounterHandler {
        async fn act(&self, _ctx: &EventContext<'_>) -> Option<Event> {
            self.0.fetch_add(1, Ordering::AcqRel);
            None
        }
    }

    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn active_filter_bypasses_passthrough_and_idle_filter_preserves_it() {
        let (t_handle, config) = Config::test_cfg(true);
        let mut driver = Driver::new(config);
        driver.set_filters(vec![Box::new(GainFilter {
            gain: 0.5,
            idle: true,
        })]);

        let track = driver.play_input(File::new(FILE_DCA_TARGET).into());
        t_handle.ready_track(&track, None).await;

        t_handle.tick(1);
        let pkt = t_handle.recv_async().await;
        assert!(
            pkt.raw().unwrap().is_passthrough(),
            "idle filter must allow Opus passthrough"
        );

        driver.set_filters(vec![Box::new(GainFilter {
            gain: 0.25,
            idle: false,
        })]);
        // Allow the async driver runner task to forward SetFilters to the mixer thread,
        // then advance one tick to flush the pre-built frame before reading the filtered one.
        tokio::time::sleep(Duration::from_millis(30)).await;
        t_handle.tick(1);
        let _ = t_handle.recv_async().await;
        t_handle.tick(1);
        let pkt = t_handle.recv_async().await;
        assert!(
            pkt.raw().unwrap().is_mixed_with_nonzero_signal(),
            "active filter must produce filtered Mixed PCM"
        );
    }

    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn pending_filter_buffer_drains_before_pulling_next_frame() {
        let calls = Arc::new(AtomicUsize::new(0));
        let (t_handle, config) = Config::test_cfg(true);
        let mut driver = Driver::new(config);
        driver.set_filters(vec![Box::new(BufferedStretchFilter {
            calls: Arc::clone(&calls),
            pending: VecDeque::new(),
        })]);

        let track = driver.play_input(File::new(FILE_DCA_TARGET).into());
        t_handle.ready_track(&track, None).await;
        tokio::time::sleep(Duration::from_millis(30)).await;

        // Tick 4 times (with 1-packet lookahead, up to 5 packets built at 2 output frames
        // per input frame -> at most 3 calls instead of 5).
        for _ in 0..4 {
            t_handle.tick(1);
            let _ = t_handle.recv_async().await;
        }
        assert!(
            calls.load(Ordering::Acquire) <= 3,
            "pending buffered frames must be drained before pulling another track frame"
        );
    }

    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn native_crossfade_mixes_tracks_and_stops_outgoing() {
        let (t_handle, config) = Config::test_cfg(true);
        let mut driver = Driver::new(config);

        let ended = Arc::new(AtomicUsize::new(0));
        let out_handle = driver.play_input(File::new(FILE_DCA_TARGET).into());
        let _ = out_handle.add_event(
            Event::Track(TrackEvent::End),
            CounterHandler(Arc::clone(&ended)),
        );
        t_handle.ready_track(&out_handle, None).await;

        let in_handle = driver.crossfade(
            File::new(FILE_DCA_TARGET).into(),
            CrossfadeSpec {
                out_uuid: out_handle.uuid(),
                duration: Duration::from_millis(60),
                curve: FadeCurve::Linear,
                master_volume: 1.0,
            },
        );
        // Step ticks while the incoming track becomes playable and finishes the 60ms overlap.
        for _ in 0..30 {
            t_handle.tick(1);
            let _ = t_handle.recv_async().await;
            tokio::time::sleep(Duration::from_millis(5)).await;
            if ended.load(Ordering::Acquire) == 1 {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(30)).await;

        assert_eq!(
            ended.load(Ordering::Acquire),
            1,
            "outgoing track must end after crossfade"
        );
        let (info, _) = tokio::join!(in_handle.get_info(), async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            t_handle.tick(1);
            let _ = t_handle.recv_async().await;
        });
        assert_eq!(info.unwrap().volume, 1.0);
    }

    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn crossfade_freezes_clock_during_not_ready_and_resumes() {
        let (mut mixer, _listeners) = Mixer::mock(Handle::current(), false);
        Arc::make_mut(&mut mixer.config).async_frame_buffering = true;
        let pool = mixer.thread_pool.clone();

        // Outgoing ready PCM FrameStream with plenty of buffered frames.
        let mut out_raw = Vec::with_capacity(40 * STEREO_FRAME_SIZE);
        for f in 0..40 {
            out_raw.extend_from_slice(&[0.25f32; STEREO_FRAME_SIZE]);
            let _ = f;
        }
        let out_bytes: Vec<u8> = out_raw.iter().flat_map(|s| s.to_le_bytes()).collect();
        let out_stream = super::frame_stream::FrameStream::preload_from_parsed(
            &pool,
            match crate::input::LiveInput::Raw(crate::input::AudioStream {
                input: Box::new(crate::input::RawAdapter::new(
                    std::io::Cursor::new(out_bytes),
                    SAMPLE_RATE_RAW as u32,
                    2,
                )),
            })
            .promote(
                crate::input::codecs::get_codec_registry(),
                crate::input::codecs::get_probe(),
            )
            .unwrap()
            {
                crate::input::LiveInput::Parsed(p) => p,
                _ => unreachable!(),
            },
            DecodeState::default(),
            Duration::from_secs(2),
            2,
            false,
            || false,
        )
        .unwrap();

        let in_stream = super::frame_stream::FrameStream::test_empty_async(2);
        let in_queue = in_stream.test_shared_queue();

        let out_track = crate::tracks::Track::from(crate::input::Input::from(Vec::<u8>::new()));
        let (out_handle, mut out_ctx) = out_track.into_context();
        let _ = out_handle;

        let in_track = crate::tracks::Track::from(crate::input::Input::from(Vec::<u8>::new()));
        let (in_handle, mut in_ctx) = in_track.into_context();

        out_ctx.track.playing.change_to(PlayMode::Play);
        in_ctx.track.playing.change_to(PlayMode::Play);
        mixer.add_track(out_ctx).unwrap();
        mixer.add_track(in_ctx).unwrap();
        mixer.tracks[0].input = InputState::Ready(ReadyInput::Async(Box::new(out_stream)), None);
        mixer.tracks[1].input = InputState::Ready(ReadyInput::Async(Box::new(in_stream)), None);
        mixer.crossfade = Some(ActiveCrossfade {
            out_uuid: mixer.track_handles[0].uuid(),
            in_uuid: mixer.track_handles[1].uuid(),
            duration: Duration::from_millis(60),
            elapsed: Duration::ZERO,
            curve: FadeCurve::Linear,
            master_volume: 1.0,
            active_this_tick: false,
            not_ready_this_tick: false,
        });

        let mut pkt = [0u8; VOICE_PACKET_MAX];
        // While incoming yields NotReady for 4 ticks, crossfade elapsed MUST stay frozen at ZERO.
        for _ in 0..4 {
            let _ = mixer.mix_and_build_packet(&mut pkt).unwrap();
            assert_eq!(mixer.crossfade.as_ref().unwrap().elapsed, Duration::ZERO);
            assert!(mixer.tracks[0].playing.is_playing());
        }

        // Push 3 Live frames into incoming -> elapsed advances (20ms, 40ms, 60ms) and finishes!
        in_queue.push_pcm_frames(3, 0.5);
        for step in 1..=3 {
            let _ = mixer.mix_and_build_packet(&mut pkt).unwrap();
            if step < 3 {
                assert_eq!(
                    mixer.crossfade.as_ref().unwrap().elapsed,
                    Duration::from_millis(step * 20)
                );
            }
        }
        assert!(mixer.crossfade.is_none());
        assert!(!mixer.tracks[0].playing.is_playing());
        assert_eq!(mixer.tracks[1].volume, 1.0);
        drop(in_handle);
    }

    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn async_preserves_native_opus_passthrough_and_toggles_cleanly() {
        let (t_handle, base_cfg) = Config::test_cfg(true);
        let config = base_cfg.async_frame_buffering(true);
        let mut driver = Driver::new(config);

        let track =
            driver.play_input(File::new(crate::constants::test_data::FILE_WEBM_TARGET).into());
        t_handle.ready_track(&track, None).await;

        // From tick 1 onward, normal Opus track MUST stay in native passthrough (zero re-encode).
        for _ in 0..10 {
            t_handle.tick(1);
            let pkt = t_handle.recv_async().await;
            assert!(
                pkt.raw().unwrap().is_passthrough(),
                "async_frame_buffering must preserve native Opus passthrough from frame 0"
            );
        }

        // Toggle volume != 1.0 -> advance tick to deliver command & trigger async fallback warmup,
        // wait briefly for BlockyTaskPool warmup off the Live thread, then verify Mixed PCM & back!
        track.set_volume(0.5).unwrap();
        t_handle.tick(1);
        let _ = t_handle.recv_async().await;
        let mut switched_mix = false;
        for _ in 0..40 {
            tokio::time::sleep(Duration::from_millis(5)).await;
            t_handle.tick(1);
            let pkt = t_handle.recv_async().await;
            match pkt.raw() {
                Some(raw) if raw.is_mixed_with_nonzero_signal() => {
                    switched_mix = true;
                    break;
                },
                Some(raw) if raw.is_explicit_silence() => {},
                None => {},
                other => panic!("unexpected packet while warming fallback: {other:?}"),
            }
        }
        assert!(
            switched_mix,
            "volume != 1.0 must switch cleanly to Mixed PCM"
        );

        track.set_volume(1.0).unwrap();
        t_handle.tick(1);
        let _ = t_handle.recv_async().await;
        t_handle.tick(1);
        let pkt_back = t_handle.recv_async().await;
        assert!(
            pkt_back.raw().unwrap().is_passthrough(),
            "restoring volume == 1.0 must resume Opus passthrough"
        );

        // Toggle active filter during passthrough -> Mixed PCM, then idle filter -> passthrough returns.
        driver.set_filters(vec![Box::new(GainFilter {
            gain: 0.25,
            idle: false,
        })]);
        tokio::time::sleep(Duration::from_millis(20)).await;
        t_handle.tick(1);
        let _ = t_handle.recv_async().await;
        let mut switched_filt = false;
        for _ in 0..40 {
            tokio::time::sleep(Duration::from_millis(5)).await;
            t_handle.tick(1);
            let pkt = t_handle.recv_async().await;
            match pkt.raw() {
                Some(raw) if raw.is_mixed_with_nonzero_signal() => {
                    switched_filt = true;
                    break;
                },
                Some(raw) if raw.is_explicit_silence() => {},
                None => {},
                other => panic!("unexpected packet while warming filter fallback: {other:?}"),
            }
        }
        assert!(
            switched_filt,
            "active filter on Opus async stream must switch cleanly to Mixed PCM"
        );

        driver.set_filters(vec![Box::new(GainFilter {
            gain: 0.5,
            idle: true,
        })]);
        tokio::time::sleep(Duration::from_millis(20)).await;
        t_handle.tick(1);
        let _ = t_handle.recv_async().await;
        t_handle.tick(1);
        let pkt_idle = t_handle.recv_async().await;
        assert!(
            pkt_idle.raw().unwrap().is_passthrough(),
            "idle filter must restore native Opus passthrough"
        );

        // Crossfade activation while outgoing WebM Opus track is playing in passthrough.
        let ended = Arc::new(AtomicUsize::new(0));
        let _ = track.add_event(
            Event::Track(TrackEvent::End),
            CounterHandler(Arc::clone(&ended)),
        );
        let in_handle = driver.crossfade(
            File::new(crate::constants::test_data::FILE_WEBM_TARGET).into(),
            CrossfadeSpec {
                out_uuid: track.uuid(),
                duration: Duration::from_millis(60),
                curve: FadeCurve::Linear,
                master_volume: 1.0,
            },
        );
        for _ in 0..40 {
            t_handle.tick(1);
            let _ = t_handle.recv_async().await;
            tokio::time::sleep(Duration::from_millis(5)).await;
            if ended.load(Ordering::Acquire) == 1 {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(
            ended.load(Ordering::Acquire),
            1,
            "outgoing track must finish crossfade"
        );
        drop(in_handle);
    }
}
