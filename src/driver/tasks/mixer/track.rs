use crate::tracks::{ReadyState, SeekRequest};
use std::result::Result as StdResult;
use symphonia_core::errors::Error as SymphError;

use super::*;

pub struct InternalTrack {
    pub(crate) playing: PlayMode,
    pub(crate) volume: f32,
    pub(crate) input: InputState,
    pub(crate) mix_state: DecodeState,
    pub(crate) position: Duration,
    pub(crate) play_time: Duration,
    pub(crate) frames_this_tick: usize,
    pub(crate) commands: Receiver<TrackCommand>,
    pub(crate) loops: LoopState,
    pub(crate) callbacks: Callbacks,
}

impl<'a> InternalTrack {
    pub(crate) fn decompose_track(
        val: TrackContext,
    ) -> (Self, EventStore, TrackState, TrackHandle) {
        let TrackContext {
            handle,
            track,
            receiver,
        } = val;
        let out = InternalTrack {
            playing: track.playing,
            volume: track.volume,
            input: InputState::from(track.input),
            mix_state: DecodeState::default(),
            position: Duration::default(),
            play_time: Duration::default(),
            frames_this_tick: 0,
            commands: receiver,
            loops: track.loops,
            callbacks: Callbacks::default(),
        };

        let state = out.state();

        (out, track.events, state, handle)
    }

    pub(crate) fn state(&self) -> TrackState {
        let ready = self.input.ready_state();

        TrackState {
            playing: self.playing.clone(),
            volume: self.volume,
            position: self.position,
            play_time: self.play_time,
            loops: self.loops,
            ready,
        }
    }

    pub(crate) fn view(&'a mut self) -> View<'a> {
        let ready = self.input.ready_state();

        View {
            position: &self.position,
            play_time: &self.play_time,
            volume: &mut self.volume,
            meta: self.input.metadata(),
            ready,
            playing: &mut self.playing,
            loops: &mut self.loops,
        }
    }

    pub(crate) fn process_commands(&mut self, index: usize, ic: &Interconnect) -> Action {
        // Note: disconnection and an empty channel are both valid,
        // and should allow the audio object to keep running as intended.

        // We also need to export a target seek point to the mixer, if known.
        let mut action = Action::default();

        // Note that interconnect failures are not currently errors.
        // In correct operation, the event thread should never panic,
        // but it receiving status updates is secondary do actually
        // doing the work.
        while let Ok(cmd) = self.commands.try_recv() {
            match cmd {
                TrackCommand::Play => {
                    self.playing.change_to(PlayMode::Play);
                    drop(ic.events.send(EventMessage::ChangeState(
                        index,
                        TrackStateChange::Mode(self.playing.clone()),
                    )));
                },
                TrackCommand::Pause => {
                    self.playing.change_to(PlayMode::Pause);
                    drop(ic.events.send(EventMessage::ChangeState(
                        index,
                        TrackStateChange::Mode(self.playing.clone()),
                    )));
                },
                TrackCommand::Stop => {
                    self.playing.change_to(PlayMode::Stop);
                    drop(ic.events.send(EventMessage::ChangeState(
                        index,
                        TrackStateChange::Mode(self.playing.clone()),
                    )));
                },
                TrackCommand::Volume(vol) => {
                    self.volume = vol;
                    drop(ic.events.send(EventMessage::ChangeState(
                        index,
                        TrackStateChange::Volume(self.volume),
                    )));
                },
                TrackCommand::Seek(req) => action.seek_point = Some(req),
                TrackCommand::AddEvent(evt) => {
                    drop(ic.events.send(EventMessage::AddTrackEvent(index, evt)));
                },
                TrackCommand::Do(func) => {
                    if let Some(indiv_action) = func(self.view()) {
                        action.combine(indiv_action);
                    }

                    drop(ic.events.send(EventMessage::ChangeState(
                        index,
                        TrackStateChange::Total(self.state()),
                    )));
                },
                TrackCommand::Request(tx) => {
                    drop(tx.send(self.state()));
                },
                TrackCommand::Loop(loops) => {
                    self.loops = loops;
                    drop(ic.events.send(EventMessage::ChangeState(
                        index,
                        TrackStateChange::Loops(self.loops, true),
                    )));
                },
                TrackCommand::MakePlayable(callback) => action.make_playable = Some(callback),
            }
        }

        action
    }

    pub(crate) fn do_loop(&mut self) -> bool {
        match &mut self.loops {
            LoopState::Infinite => true,
            LoopState::Finite(n) => {
                if let Some(new_n) = nonmax::NonMaxU32::new(n.get().wrapping_sub(1)) {
                    *n = new_n;
                    true
                } else {
                    false
                }
            },
        }
    }

    /// Steps playback location forward by one frame.
    pub(crate) fn step_frame(&mut self) {
        self.position += TIMESTEP_LENGTH;
        self.play_time += TIMESTEP_LENGTH;
        self.frames_this_tick += 1;
    }

    pub(crate) fn should_check_input(&self) -> bool {
        self.playing.is_playing() || matches!(self.input, InputState::Preparing(_))
    }

    pub(crate) fn prepare_opus_fallback(&mut self, pool: &BlockyTaskPool) {
        if let InputState::Ready(super::state::ReadyInput::Async(stream), _) = &mut self.input {
            stream.prepare_fallback(pool);
        }
    }

    pub(crate) fn is_opus_fallback_staging(&mut self, pool: &BlockyTaskPool) -> bool {
        if let InputState::Ready(super::state::ReadyInput::Async(stream), _) = &mut self.input {
            stream.is_fallback_staging(pool)
        } else {
            false
        }
    }

    pub(crate) fn end(&mut self) -> &mut Self {
        self.playing.change_to(PlayMode::End);

        self
    }

    /// Readies the requested input state.
    ///
    /// Returns the usable version of the audio if available, and whether the track should be deleted.
    pub(crate) fn get_or_ready_input(
        &'a mut self,
        id: usize,
        interconnect: &Interconnect,
        pool: &BlockyTaskPool,
        config: &Arc<Config>,
        prevent_events: bool,
        initial_passthrough: bool,
    ) -> StdResult<(&'a mut ReadyInput, &'a mut DecodeState), InputReadyingError> {
        let input = &mut self.input;
        let mix_state = &mut self.mix_state;

        let (out, queued_seek) = match input {
            InputState::NotReady(_) => {
                let (tx, rx) = flume::bounded(1);

                let mut state = InputState::Preparing(PreparingInfo {
                    time: Instant::now(),
                    queued_seek: None,
                    callback: rx,
                });

                std::mem::swap(&mut state, input);

                match state {
                    InputState::NotReady(a @ Input::Lazy(_)) => {
                        pool.create(tx, a, None, config.clone(), initial_passthrough);
                    },
                    InputState::NotReady(Input::Live(audio, rec)) => {
                        pool.parse(config.clone(), tx, audio, rec, None, initial_passthrough);
                    },
                    _ => unreachable!(),
                }

                if !prevent_events {
                    drop(interconnect.events.send(EventMessage::ChangeState(
                        id,
                        TrackStateChange::Ready(ReadyState::Preparing),
                    )));
                }

                (Err(InputReadyingError::Waiting), None)
            },
            InputState::Ready(ReadyInput::Sync(_), _) if config.async_frame_buffering => {
                let (tx, rx) = flume::bounded(1);
                let mut state = InputState::Preparing(PreparingInfo {
                    time: Instant::now(),
                    queued_seek: None,
                    callback: rx,
                });
                std::mem::swap(&mut state, input);
                let InputState::Ready(ReadyInput::Sync(parsed), rec) = state else {
                    unreachable!()
                };
                pool.preload_parsed(config.clone(), tx, *parsed, rec, initial_passthrough);
                if !prevent_events {
                    drop(interconnect.events.send(EventMessage::ChangeState(
                        id,
                        TrackStateChange::Ready(ReadyState::Preparing),
                    )));
                }
                (Err(InputReadyingError::Waiting), None)
            },
            InputState::Preparing(info) => {
                let queued_seek = info.queued_seek.take();

                let orig_out = match info.callback.try_recv() {
                    Ok(MixerInputResultMessage::Built(ready, rec)) => {
                        *input = InputState::Ready(ready, rec);
                        mix_state.reset();

                        if self.callbacks.seek.is_some() {
                            self.position = Duration::ZERO;
                            self.callbacks.seeked(self.position);
                            if !prevent_events {
                                drop(interconnect.events.send(EventMessage::ChangeState(
                                    id,
                                    TrackStateChange::Position(self.position),
                                )));
                            }
                        }

                        if !prevent_events {
                            drop(interconnect.events.send(EventMessage::ChangeState(
                                id,
                                TrackStateChange::Ready(ReadyState::Playable),
                            )));
                        }

                        self.callbacks.playable();

                        if let InputState::Ready(ref mut ready, _) = input {
                            Ok(ready)
                        } else {
                            unreachable!()
                        }
                    },
                    Ok(MixerInputResultMessage::Seek(ready, rec, seek_res)) => {
                        match seek_res {
                            Ok(pos) => {
                                if let Some(time_base) = ready.time_base() {
                                    // Update track's position to match the actual timestamp the
                                    // seek landed at.
                                    let new_time = time_base.calc_time(pos.actual_ts);
                                    let time_in_float = new_time.seconds as f64 + new_time.frac;
                                    self.position =
                                        std::time::Duration::from_secs_f64(time_in_float);

                                    self.callbacks.seeked(self.position);
                                    self.callbacks.playable();

                                    if !prevent_events {
                                        drop(interconnect.events.send(EventMessage::ChangeState(
                                            id,
                                            TrackStateChange::Position(self.position),
                                        )));

                                        drop(interconnect.events.send(EventMessage::ChangeState(
                                            id,
                                            TrackStateChange::Ready(ReadyState::Playable),
                                        )));
                                    }

                                    // Our decoder state etc. must be reset.
                                    // (Symphonia decoder state reset in the thread pool during
                                    // the operation.)
                                    mix_state.reset();
                                    *input = InputState::Ready(ready, rec);

                                    if let InputState::Ready(ref mut ready, _) = input {
                                        Ok(ready)
                                    } else {
                                        unreachable!()
                                    }
                                } else {
                                    Err(InputReadyingError::Seeking(
                                        SymphError::Unsupported("Track had no recorded time base.")
                                            .into(),
                                    ))
                                }
                            },
                            Err(e) => Err(InputReadyingError::Seeking(e)),
                        }
                    },
                    Ok(MixerInputResultMessage::CreateErr(e)) => {
                        Err(InputReadyingError::Creation(e))
                    },
                    Ok(MixerInputResultMessage::ParseErr(e)) => Err(InputReadyingError::Parsing(e)),
                    Err(TryRecvError::Disconnected) => Err(InputReadyingError::Dropped),
                    Err(TryRecvError::Empty) => Err(InputReadyingError::Waiting),
                };

                let orig_out = orig_out.map(|a| (a, mix_state));

                if let Err(ref e) = orig_out {
                    if let Some(e) = e.as_user() {
                        self.callbacks.readying_error(e);
                    }
                }

                (orig_out, queued_seek)
            },
            InputState::Ready(ref mut ready, _) => (Ok((ready, mix_state)), None),
        };

        match (out, queued_seek) {
            (Ok(_), Some(request)) => Err(InputReadyingError::NeedsSeek(request)),
            (a, _) => a,
        }
    }

    pub(crate) fn seek(
        &mut self,
        id: usize,
        request: SeekRequest,
        interconnect: &Interconnect,
        pool: &BlockyTaskPool,
        config: &Arc<Config>,
        (prevent_events, initial_passthrough): (bool, bool),
    ) {
        const TIME_RECREATE_FORWARD_THRESHOLD: Duration = Duration::from_secs(12);
        if let InputState::Preparing(p) = &mut self.input {
            p.queued_seek = Some(request);
            return;
        }

        // might be a little topsy turvy: rethink me.
        let SeekRequest { time, callback } = request;

        self.callbacks.seek = Some(callback);

        let supports_time_recreate = matches!(
            &self.input,
            InputState::Ready(_, Some(rec)) if rec.supports_time_recreate()
        );
        let backseek_needed = time < self.position
            || (supports_time_recreate
                && time
                    > self
                        .position
                        .saturating_add(TIME_RECREATE_FORWARD_THRESHOLD));

        let time = Time::from(time.as_secs_f64());
        let mut ts = SeekTo::Time {
            time,
            track_id: None,
        };
        let (tx, rx) = flume::bounded(1);

        let state = std::mem::replace(
            &mut self.input,
            InputState::Preparing(PreparingInfo {
                time: Instant::now(),
                callback: rx,
                queued_seek: None,
            }),
        );

        let mut entered_preparing = true;
        match state {
            InputState::Ready(ReadyInput::Sync(p), r) => {
                if let SeekTo::Time { time: _, track_id } = &mut ts {
                    *track_id = Some(p.track_id);
                }

                pool.seek(
                    tx,
                    *p,
                    r,
                    super::pool::SeekParams {
                        seek_time: ts,
                        backseek_needed,
                        initial_passthrough,
                    },
                    config.clone(),
                );
            },
            InputState::Ready(ReadyInput::Async(mut stream), r) => {
                match stream.begin_seek(r.is_some()) {
                    super::frame_stream::SeekPrep::IdleWorker(parsed) => {
                        if let SeekTo::Time { time: _, track_id } = &mut ts {
                            *track_id = Some(parsed.track_id);
                        }
                        pool.seek(
                            tx,
                            *parsed,
                            r,
                            super::pool::SeekParams {
                                seek_time: ts,
                                backseek_needed,
                                initial_passthrough,
                            },
                            config.clone(),
                        );
                    },
                    super::frame_stream::SeekPrep::Recreate => {
                        let Some(rec) = r else {
                            unreachable!("Recreate requires Compose")
                        };
                        drop(stream);
                        pool.create(
                            tx,
                            Input::Lazy(rec),
                            Some(ts),
                            config.clone(),
                            initial_passthrough,
                        );
                    },
                    super::frame_stream::SeekPrep::UnseekableBusy => {
                        entered_preparing = false;
                        self.input = InputState::Ready(ReadyInput::Async(stream), None);
                        self.callbacks.readying_error(PlayError::Seek(
                            SymphError::SeekError(
                                symphonia_core::errors::SeekErrorKind::Unseekable,
                            )
                            .into(),
                        ));
                    },
                }
            },
            InputState::NotReady(lazy) => {
                pool.create(tx, lazy, Some(ts), config.clone(), initial_passthrough);
            },
            InputState::Preparing(_) => unreachable!(), // Covered above.
        }

        if entered_preparing && !prevent_events {
            drop(interconnect.events.send(EventMessage::ChangeState(
                id,
                TrackStateChange::Ready(ReadyState::Preparing),
            )));
        }
    }
}

#[derive(Debug, Default)]
pub struct Callbacks {
    pub seek: Option<Sender<StdResult<Duration, PlayError>>>,
    pub make_playable: Option<Sender<StdResult<(), PlayError>>>,
}

impl Callbacks {
    fn readying_error(&mut self, err: PlayError) {
        if let Some(callback) = self.seek.take() {
            drop(callback.send(Err(err.clone())));
        }

        if let Some(callback) = self.make_playable.take() {
            drop(callback.send(Err(err)));
        }
    }

    fn playable(&mut self) {
        if let Some(callback) = self.make_playable.take() {
            drop(callback.send(Ok(())));
        }
    }

    fn seeked(&mut self, time: Duration) {
        if let Some(callback) = self.seek.take() {
            drop(callback.send(Ok(time)));
        }
    }
}
