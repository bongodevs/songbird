use super::{
    mix_logic::mix_symph_indiv,
    pool::BlockyTaskPool,
    result::{MixStatus, MixType},
    state::{DecodeState, Passthrough},
};
#[cfg(test)]
use crate::constants::STEREO_FRAME_SIZE;
use crate::{
    constants::{MONO_FRAME_SIZE, SAMPLE_RATE, SAMPLE_RATE_RAW, TIMESTEP_LENGTH, VOICE_PACKET_MAX},
    driver::opus::{Channels, Decoder as OpusDecoder},
    input::Parsed,
};
use flume::Receiver;
use parking_lot::Mutex;
use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use symphonia_core::{
    audio::{AudioBuffer, Layout, Signal, SignalSpec},
    errors::Error as SymphoniaError,
    formats::Packet,
    units::TimeBase,
};

pub(crate) const MIN_FRAME_SLOTS: usize = 1;
pub(crate) const MAX_FRAME_SLOTS: usize = 1000;
/// Synchronous startup prebuffer depth on the pool worker (`25 * 20ms = 500ms`, clamped by capacity).
pub(crate) const STARTUP_PREBUFFER_CAP: usize = 25;
/// Empirically measured raw Opus history length restoring decoder predictor state (`>= 65.5 dB` SNR).
pub(crate) const OPUS_HISTORY_LEN: usize = 12;
/// Pre-decoded fallback lookahead staged off the Live thread (`8 * 20ms = 160ms`; combined with
/// 12-packet delta catch-up gives `400ms` delay tolerance while finishing in ~3ms in release).
pub(crate) const STAGED_AHEAD_LEN: usize = 8;

/// Computes lookahead queue capacity in 20ms frames using ceiling division so configured durations
/// are never silently under-allocated.
pub(crate) fn frame_slots(dur: Duration) -> usize {
    let slots = dur.as_nanos().div_ceil(TIMESTEP_LENGTH.as_nanos());
    slots.clamp(MIN_FRAME_SLOTS as u128, MAX_FRAME_SLOTS as u128) as usize
}

pub(crate) enum BufferedFrame {
    Pcm(Vec<f32>, usize),
    Opus(Vec<u8>),
    Ended,
    Errored(SymphoniaError),
}

struct StampedFrame {
    generation: u64,
    seq: u64,
    kind: BufferedFrame,
}

struct QueueInner {
    frames: VecDeque<StampedFrame>,
    // An Opus head being mixed may need to be returned while warm-up is pending.
    reserved_opus: bool,
    filling: bool,
    recycle_pcm: VecDeque<Vec<f32>>,
    recycle_opus: VecDeque<Vec<u8>>,
    generation: u64,
    stopped: bool,
}

pub(crate) enum SeekPrep {
    IdleWorker(Box<Parsed>),
    Recreate,
    UnseekableBusy,
}

struct DecodeWorker {
    parsed: Parsed,
    state: DecodeState,
    symph_mix: AudioBuffer<f32>,
    resample_scratch: AudioBuffer<f32>,
    // PR 2: Bounded Opus transition history (<= 12 packets, reused buffers).
    opus_scratch: Vec<u8>,
    raw_opus_history: VecDeque<Vec<u8>>,
    opus_hist_pool: Vec<Vec<u8>>,
    was_passthrough: bool,
    frame_seq: u64,
}

impl DecodeWorker {
    fn new(parsed: Parsed, state: DecodeState, channels: usize) -> Self {
        let layout = if channels == 1 {
            Layout::Mono
        } else {
            Layout::Stereo
        };
        Self {
            parsed,
            state,
            symph_mix: AudioBuffer::new(
                MONO_FRAME_SIZE as u64,
                SignalSpec::new_with_layout(SAMPLE_RATE_RAW as u32, layout),
            ),
            resample_scratch: AudioBuffer::new(
                MONO_FRAME_SIZE as u64,
                SignalSpec::new_with_layout(SAMPLE_RATE_RAW as u32, Layout::Stereo),
            ),
            opus_scratch: vec![0u8; VOICE_PACKET_MAX],
            raw_opus_history: VecDeque::with_capacity(OPUS_HISTORY_LEN),
            opus_hist_pool: Vec::with_capacity(OPUS_HISTORY_LEN),
            was_passthrough: false,
            frame_seq: 0,
        }
    }

    fn push_opus_history(&mut self, pkt: &[u8]) {
        if self.raw_opus_history.len() == OPUS_HISTORY_LEN {
            if let Some(evicted) = self.raw_opus_history.pop_front() {
                if self.opus_hist_pool.len() < OPUS_HISTORY_LEN {
                    self.opus_hist_pool.push(evicted);
                }
            }
        }
        let mut buf = self.opus_hist_pool.pop().unwrap_or_default();
        buf.clear();
        buf.reserve_exact(pkt.len());
        buf.extend_from_slice(pkt);
        self.raw_opus_history.push_back(buf);
    }

    fn clear_opus_history(&mut self) {
        while let Some(buf) = self.raw_opus_history.pop_front() {
            if self.opus_hist_pool.len() < OPUS_HISTORY_LEN {
                self.opus_hist_pool.push(buf);
            }
        }
    }

    /// Replays up to `OPUS_HISTORY_LEN` cached raw Opus packets off the `Live` thread when switching
    /// back from passthrough to Symphonia PCM decode so predictor/postfilter state matches.
    fn warm_symphonia_decoder_from_history(&mut self) {
        self.parsed.decoder.reset();
        for hist_pkt in &self.raw_opus_history {
            let warm = Packet::new_from_slice(self.parsed.track_id, 0, 0, hist_pkt);
            if self.parsed.decoder.decode(&warm).is_err() {
                self.parsed.decoder.reset();
                break;
            }
        }
        self.clear_opus_history();
        self.state.reset();
        self.state.passthrough = Passthrough::Inactive;
        self.was_passthrough = false;
    }
}

struct RefillGuard {
    shared: Arc<SharedFrameState>,
    batch_gen: u64,
    completed: bool,
}

impl Drop for RefillGuard {
    fn drop(&mut self) {
        if !self.completed {
            let mut q = self.shared.queue.lock();
            // Never push an error if a seek superseded this generation or stopped the queue.
            if !q.stopped && q.generation == self.batch_gen {
                q.stopped = true;
                q.frames.push_back(StampedFrame {
                    generation: self.batch_gen,
                    seq: 0,
                    kind: BufferedFrame::Errored(SymphoniaError::DecodeError(
                        "frame refill worker panicked",
                    )),
                });
            }
            self.shared.refilling.store(false, Ordering::Release);
        }
    }
}

struct SharedFrameState {
    queue: Mutex<QueueInner>,
    worker: Mutex<Option<DecodeWorker>>,
    refilling: AtomicBool,
    allow_passthrough: AtomicBool,
    cancelled: AtomicBool,
    capacity: usize,
    low_water: usize,
    channels: usize,
}

impl SharedFrameState {
    fn max_pcm_recycle(&self) -> usize {
        self.capacity + 4
    }

    fn max_opus_recycle(&self) -> usize {
        self.capacity + OPUS_HISTORY_LEN * 2 + 4
    }

    fn return_pcm(&self, q: &mut QueueInner, buf: Vec<f32>) {
        if q.recycle_pcm.len() < self.max_pcm_recycle() {
            q.recycle_pcm.push_back(buf);
        }
    }

    fn return_opus(&self, q: &mut QueueInner, buf: Vec<u8>) {
        if q.recycle_opus.len() < self.max_opus_recycle() {
            q.recycle_opus.push_back(buf);
        }
    }

    fn schedule_refill(self: &Arc<Self>, pool: &BlockyTaskPool) {
        if self
            .refilling
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let deadline = {
            let mut q = self.queue.lock();
            q.filling = true;
            Instant::now() + TIMESTEP_LENGTH * q.frames.len() as u32
        };
        let shared = Arc::clone(self);
        let refill_pool = pool.clone();
        pool.execute_source(deadline, move || {
            let batch_gen = shared.queue.lock().generation;
            let mut guard = RefillGuard {
                shared: Arc::clone(&shared),
                batch_gen,
                completed: false,
            };
            let Some(mut worker) = shared.worker.try_lock().and_then(|mut g| g.take()) else {
                shared.refilling.store(false, Ordering::Release);
                guard.completed = true;
                return;
            };

            let cancelled = Arc::clone(&shared);
            crate::input::with_read_cancellation(
                move || cancelled.cancelled.load(Ordering::Acquire),
                || {
                    let started = Instant::now();
                    loop {
                        let (need_more, mut pcm_buf, mut opus_buf) = {
                            let mut q = shared.queue.lock();
                            if q.stopped
                                || q.generation != batch_gen
                                || q.frames.len() + usize::from(q.reserved_opus) >= shared.capacity
                            {
                                q.filling = false;
                                (false, Vec::new(), Vec::new())
                            } else {
                                let pcm = q.recycle_pcm.pop_front().unwrap_or_default();
                                let opus = q.recycle_opus.pop_front().unwrap_or_default();
                                (true, pcm, opus)
                            }
                        };
                        if !need_more {
                            break;
                        }

                        let passthrough = shared.allow_passthrough.load(Ordering::Relaxed);
                        let (frame, trailing) = decode_one_frame(
                            &mut worker,
                            passthrough,
                            &mut pcm_buf,
                            &mut opus_buf,
                            shared.channels,
                        );
                        let is_terminal_primary =
                            matches!(frame, BufferedFrame::Ended | BufferedFrame::Errored(_));

                        let mut retired_pcm = VecDeque::new();
                        let mut q = shared.queue.lock();
                        if matches!(&frame, BufferedFrame::Opus(_)) {
                            // The passthrough path no longer needs decoded-frame allocations.
                            retired_pcm = std::mem::take(&mut q.recycle_pcm);
                        } else if pcm_buf.capacity() != 0 {
                            shared.return_pcm(&mut q, pcm_buf);
                        }
                        if opus_buf.capacity() != 0 {
                            shared.return_opus(&mut q, opus_buf);
                        }

                        if q.stopped || q.generation != batch_gen {
                            match frame {
                                BufferedFrame::Pcm(b, _) => shared.return_pcm(&mut q, b),
                                BufferedFrame::Opus(b) => shared.return_opus(&mut q, b),
                                BufferedFrame::Ended | BufferedFrame::Errored(_) => {},
                            }
                            break;
                        }

                        let seq = worker.frame_seq;
                        worker.frame_seq = worker.frame_seq.wrapping_add(1);
                        q.frames.push_back(StampedFrame {
                            generation: batch_gen,
                            seq,
                            kind: frame,
                        });

                        if let Some(term) = trailing {
                            q.stopped = true;
                            let kind = match term {
                                MixStatus::Errored(e) => BufferedFrame::Errored(e),
                                _ => BufferedFrame::Ended,
                            };
                            let term_seq = worker.frame_seq;
                            worker.frame_seq = worker.frame_seq.wrapping_add(1);
                            q.frames.push_back(StampedFrame {
                                generation: batch_gen,
                                seq: term_seq,
                                kind,
                            });
                            break;
                        }

                        if is_terminal_primary {
                            q.stopped = true;
                            break;
                        }
                        drop(q);
                        drop(retired_pcm);
                        // Let other streams refill before a single job occupies a worker for a full tick.
                        if started.elapsed() >= TIMESTEP_LENGTH {
                            break;
                        }
                    }
                },
            );
            let (keep_worker, refill) = {
                let mut q = shared.queue.lock();
                let keep = !q.stopped && q.generation == batch_gen;
                q.filling = keep && q.frames.len() + usize::from(q.reserved_opus) < shared.capacity;
                (keep, q.filling)
            };
            if keep_worker {
                *shared.worker.lock() = Some(worker);
            }
            shared.refilling.store(false, Ordering::Release);
            guard.completed = true;
            if refill {
                shared.schedule_refill(&refill_pool);
            }
        });
    }
}

struct StagedPcmFrame {
    seq: u64,
    samples: Vec<f32>,
}

struct FallbackReady {
    dec: Box<OpusDecoder>,
    next_seq: u64,
    staged: VecDeque<StagedPcmFrame>,
}

struct FallbackWarmup {
    generation: u64,
    epoch: u64,
    rx: Receiver<FallbackReady>,
}

struct OpusHistoryEntry {
    seq: u64,
    data: Vec<u8>,
}

type WarmupCatchup = (Box<OpusDecoder>, Vec<(u64, Vec<u8>)>);

pub(crate) struct FrameStream {
    shared: Arc<SharedFrameState>,
    local_generation: u64,
    pending_recycle_pcm: Option<Vec<f32>>,
    pending_recycle_opus: Option<Vec<u8>>,
    // Consumer-side Opus transition history (<= 12 packets, warmed off the Live thread).
    prev_opus_ring: VecDeque<OpusHistoryEntry>,
    consumer_opus_pool: Vec<Vec<u8>>,
    fallback_opus: Option<(Box<OpusDecoder>, u64)>,
    idle_fallback_opus: Option<Box<OpusDecoder>>,
    staged_pcm: VecDeque<StagedPcmFrame>,
    staged_recycle: Vec<Vec<f32>>,
    fallback_warmup: Option<FallbackWarmup>,
    fallback_scratch: Vec<f32>,
    fallback_epoch: u64,
    channels: usize,
    pub(crate) time_base: Option<TimeBase>,
}

impl FrameStream {
    /// Runs ONLY inside `Preparing` / `Seek` on `BlockyTaskPool`, never on the `Live` thread.
    /// Synchronously prebuffers up to `STARTUP_PREBUFFER_CAP` (`min(capacity, 25)` frames = 500ms),
    /// aborting cleanly if `cancelled()` fires, and starts background refill for remaining slots.
    pub(crate) fn preload_from_parsed(
        pool: &BlockyTaskPool,
        parsed: Parsed,
        state: DecodeState,
        buffer_duration: Duration,
        channels: usize,
        initial_allow_passthrough: bool,
        cancelled: impl Fn() -> bool,
    ) -> Option<Self> {
        let capacity = frame_slots(buffer_duration);
        let low_water = (capacity / 2).max(1);
        let prebuffer_target = capacity.min(STARTUP_PREBUFFER_CAP);
        let time_base = parsed.decoder.codec_params().time_base;

        let mut worker = DecodeWorker::new(parsed, state, channels);
        let mut frames = VecDeque::with_capacity(capacity);
        let mut pcm_scratch = Vec::new();
        let mut opus_scratch = Vec::new();
        let mut stopped = false;

        for _ in 0..prebuffer_target {
            if cancelled() {
                return None;
            }
            let (frame, trailing) = decode_one_frame(
                &mut worker,
                initial_allow_passthrough,
                &mut pcm_scratch,
                &mut opus_scratch,
                channels,
            );
            let is_term = matches!(frame, BufferedFrame::Ended | BufferedFrame::Errored(_));
            let seq = worker.frame_seq;
            worker.frame_seq = worker.frame_seq.wrapping_add(1);
            frames.push_back(StampedFrame {
                generation: 1,
                seq,
                kind: frame,
            });
            if let Some(term) = trailing {
                stopped = true;
                let kind = match term {
                    MixStatus::Errored(e) => BufferedFrame::Errored(e),
                    _ => BufferedFrame::Ended,
                };
                let term_seq = worker.frame_seq;
                worker.frame_seq = worker.frame_seq.wrapping_add(1);
                frames.push_back(StampedFrame {
                    generation: 1,
                    seq: term_seq,
                    kind,
                });
                break;
            }
            if is_term {
                stopped = true;
                break;
            }
        }

        if cancelled() {
            return None;
        }

        let shared = Arc::new(SharedFrameState {
            queue: Mutex::new(QueueInner {
                frames,
                reserved_opus: false,
                filling: false,
                recycle_pcm: VecDeque::with_capacity(capacity + 4),
                recycle_opus: VecDeque::with_capacity(capacity + OPUS_HISTORY_LEN * 2 + 4),
                generation: 1,
                stopped,
            }),
            worker: Mutex::new(Some(worker)),
            refilling: AtomicBool::new(false),
            allow_passthrough: AtomicBool::new(initial_allow_passthrough),
            cancelled: AtomicBool::new(false),
            capacity,
            low_water,
            channels,
        });

        if !stopped && prebuffer_target < capacity {
            shared.schedule_refill(pool);
        }

        Some(Self {
            shared,
            local_generation: 1,
            pending_recycle_pcm: None,
            pending_recycle_opus: None,
            prev_opus_ring: VecDeque::with_capacity(OPUS_HISTORY_LEN),
            consumer_opus_pool: Vec::with_capacity(OPUS_HISTORY_LEN),
            fallback_opus: None,
            idle_fallback_opus: None,
            staged_pcm: VecDeque::with_capacity(STAGED_AHEAD_LEN),
            staged_recycle: Vec::with_capacity(STAGED_AHEAD_LEN + 4),
            fallback_warmup: None,
            fallback_scratch: vec![0.0f32; MONO_FRAME_SIZE * channels.max(1)],
            fallback_epoch: 0,
            channels,
            time_base,
        })
    }

    /// Triggers off-thread Opus decoder warm-up + PCM lookahead staging ahead of switching from
    /// passthrough to PCM (e.g. on Volume, SetFilters, or Crossfade). Non-blocking on Live thread.
    pub(crate) fn prepare_fallback(&mut self, pool: &BlockyTaskPool) {
        self.shared
            .allow_passthrough
            .store(false, Ordering::Relaxed);
        let Some(head_seq) = self.peek_front_opus_seq() else {
            return;
        };
        self.consume_ready_warmup(pool, head_seq);
        if self.has_ready_decoder_for(head_seq) {
            return;
        }
        self.spawn_warmup_for(pool, head_seq, None);
    }

    /// Returns true while leading queued frames are `Opus` and an off-thread fallback warmup is
    /// still staging them (so Crossfade can hold outgoing in lossless passthrough until ready).
    pub(crate) fn is_fallback_staging(&mut self, pool: &BlockyTaskPool) -> bool {
        let Some(head_seq) = self.peek_front_opus_seq() else {
            return false;
        };
        self.consume_ready_warmup(pool, head_seq);
        if self.has_ready_decoder_for(head_seq) {
            return false;
        }
        self.spawn_warmup_for(pool, head_seq, None);
        true
    }

    /// Non-blocking pull on the `Live` thread: never blocks on I/O, locks across decode, or runs a
    /// multi-packet Opus decoder warm-up synchronously.
    pub(crate) fn try_pull(
        &mut self,
        pool: &BlockyTaskPool,
        allow_passthrough: bool,
        symph_mix: &mut AudioBuffer<f32>,
        volume: f32,
        opus_slot: Option<&mut [u8]>,
    ) -> (MixType, MixStatus) {
        self.shared
            .allow_passthrough
            .store(allow_passthrough, Ordering::Relaxed);

        let return_pcm = self.pending_recycle_pcm.take();
        let return_opus = self.pending_recycle_opus.take();
        let mut popped_frame: Option<StampedFrame> = None;
        let (pulled, should_refill) = {
            let mut q = self.shared.queue.lock();
            if let Some(buf) = return_pcm {
                self.shared.return_pcm(&mut q, buf);
            }
            if let Some(op) = return_opus {
                self.shared.return_opus(&mut q, op);
            }

            while let Some(front) = q.frames.pop_front() {
                if front.generation == self.local_generation {
                    q.reserved_opus = matches!(&front.kind, BufferedFrame::Opus(pkt)
                        if opus_slot.as_ref().is_none_or(|slot| pkt.len() > slot.len()));
                    popped_frame = Some(front);
                    break;
                }
                match front.kind {
                    BufferedFrame::Pcm(old, _) => self.shared.return_pcm(&mut q, old),
                    BufferedFrame::Opus(old) => self.shared.return_opus(&mut q, old),
                    BufferedFrame::Ended | BufferedFrame::Errored(_) => {},
                }
            }
            let refill = (q.filling
                || q.frames.len() + usize::from(q.reserved_opus) <= self.shared.low_water)
                && !q.stopped;
            (popped_frame, refill)
        };

        if should_refill {
            self.shared.schedule_refill(pool);
        }

        match pulled {
            Some(StampedFrame {
                generation,
                seq,
                kind: BufferedFrame::Opus(pkt),
            }) => {
                let pkt_len = pkt.len();
                if let Some(slot) = opus_slot.filter(|s| pkt_len <= s.len()) {
                    slot[..pkt_len].copy_from_slice(&pkt);
                    if self.fallback_opus.is_some()
                        || !self.staged_pcm.is_empty()
                        || self.fallback_warmup.is_some()
                    {
                        self.park_fallback_for_passthrough();
                    }
                    self.push_consumer_opus_history(seq, &pkt);
                    self.pending_recycle_opus = Some(pkt);
                    return (MixType::Passthrough(pkt_len), MixStatus::Live);
                }

                if let Some(res) =
                    self.try_decode_or_consume_staged_opus(pool, seq, &pkt, symph_mix, volume)
                {
                    self.push_consumer_opus_history(seq, &pkt);
                    self.pending_recycle_opus = Some(pkt);
                    let should_refill = {
                        let mut q = self.shared.queue.lock();
                        q.reserved_opus = false;
                        (q.filling || q.frames.len() <= self.shared.low_water) && !q.stopped
                    };
                    if should_refill {
                        self.shared.schedule_refill(pool);
                    }
                    res
                } else {
                    // Warm-up still in flight off Live thread: re-queue frame at head without
                    // dropping or reordering, and signal NotReady until staged PCM lands.
                    {
                        let mut q = self.shared.queue.lock();
                        q.reserved_opus = false;
                        if q.generation == generation {
                            q.frames.push_front(StampedFrame {
                                generation,
                                seq,
                                kind: BufferedFrame::Opus(pkt),
                            });
                        } else {
                            self.shared.return_opus(&mut q, pkt);
                        }
                    }
                    self.spawn_warmup_for(pool, seq, None);
                    (MixType::MixedPcm(0), MixStatus::NotReady)
                }
            },
            Some(StampedFrame {
                kind: BufferedFrame::Pcm(samples, channels),
                ..
            }) => {
                self.clear_consumer_opus_state();
                let written = samples.len() / channels;
                mix_interleaved_into_symph(symph_mix, &samples, volume, channels);
                self.pending_recycle_pcm = Some(samples);
                (MixType::MixedPcm(written), MixStatus::Live)
            },
            Some(StampedFrame {
                kind: BufferedFrame::Ended,
                ..
            }) => (MixType::MixedPcm(0), MixStatus::Ended),
            Some(StampedFrame {
                kind: BufferedFrame::Errored(e),
                ..
            }) => (MixType::MixedPcm(0), MixStatus::Errored(e)),
            None => (MixType::MixedPcm(0), MixStatus::NotReady),
        }
    }

    pub(crate) fn cancel(&self) {
        self.shared.cancelled.store(true, Ordering::Release);
        self.shared.queue.lock().stopped = true;
    }

    pub(crate) fn begin_seek(&mut self, can_recreate: bool) -> SeekPrep {
        let idle = self.shared.worker.try_lock().and_then(|mut g| g.take());
        match idle {
            Some(mut worker) => {
                worker.clear_opus_history();
                worker.was_passthrough = false;
                worker.state.reset();
                worker.state.passthrough = Passthrough::Inactive;
                self.flush_for_new_generation(false);
                SeekPrep::IdleWorker(Box::new(worker.parsed))
            },
            None if can_recreate => {
                self.flush_for_new_generation(true);
                SeekPrep::Recreate
            },
            None => SeekPrep::UnseekableBusy,
        }
    }

    fn flush_for_new_generation(&mut self, stop_worker: bool) {
        let mut q = self.shared.queue.lock();
        q.generation += 1;
        self.local_generation = q.generation;
        q.reserved_opus = false;
        if stop_worker {
            self.shared.cancelled.store(true, Ordering::Release);
            q.stopped = true;
        }
        while let Some(f) = q.frames.pop_front() {
            match f.kind {
                BufferedFrame::Pcm(buf, _) => self.shared.return_pcm(&mut q, buf),
                BufferedFrame::Opus(op) => self.shared.return_opus(&mut q, op),
                BufferedFrame::Ended | BufferedFrame::Errored(_) => {},
            }
        }
        if let Some(buf) = self.pending_recycle_pcm.take() {
            self.shared.return_pcm(&mut q, buf);
        }
        if let Some(op) = self.pending_recycle_opus.take() {
            self.shared.return_opus(&mut q, op);
        }
        drop(q);
        self.clear_consumer_opus_state();
    }

    fn push_consumer_opus_history(&mut self, seq: u64, pkt: &[u8]) {
        if self.prev_opus_ring.len() == OPUS_HISTORY_LEN {
            if let Some(evicted) = self.prev_opus_ring.pop_front() {
                if self.consumer_opus_pool.len() < OPUS_HISTORY_LEN {
                    self.consumer_opus_pool.push(evicted.data);
                }
            }
        }
        let mut buf = self
            .consumer_opus_pool
            .pop()
            .unwrap_or_else(|| Vec::with_capacity(VOICE_PACKET_MAX));
        buf.clear();
        buf.extend_from_slice(pkt);
        self.prev_opus_ring
            .push_back(OpusHistoryEntry { seq, data: buf });
    }

    fn return_staged_buf(&mut self, buf: Vec<f32>) {
        if self.staged_recycle.len() < STAGED_AHEAD_LEN + 4 {
            self.staged_recycle.push(buf);
        }
    }

    fn park_fallback_for_passthrough(&mut self) {
        if self.idle_fallback_opus.is_none() {
            if let Some((dec, _)) = self.fallback_opus.take() {
                self.idle_fallback_opus = Some(dec);
            }
        } else {
            self.fallback_opus = None;
        }
        while let Some(item) = self.staged_pcm.pop_front() {
            self.return_staged_buf(item.samples);
        }
        self.fallback_warmup = None;
        self.fallback_epoch = self.fallback_epoch.wrapping_add(1);
    }

    fn clear_consumer_opus_state(&mut self) {
        while let Some(buf) = self.prev_opus_ring.pop_front() {
            if self.consumer_opus_pool.len() < OPUS_HISTORY_LEN {
                self.consumer_opus_pool.push(buf.data);
            }
        }
        self.park_fallback_for_passthrough();
    }

    fn peek_front_opus_seq(&self) -> Option<u64> {
        let q = self.shared.queue.lock();
        q.frames
            .iter()
            .find(|f| f.generation == self.local_generation)
            .and_then(|f| match f.kind {
                BufferedFrame::Opus(_) => Some(f.seq),
                _ => None,
            })
    }

    fn has_ready_decoder_for(&mut self, target_seq: u64) -> bool {
        while let Some(front) = self.staged_pcm.front() {
            if front.seq < target_seq {
                if let Some(old) = self.staged_pcm.pop_front() {
                    self.return_staged_buf(old.samples);
                }
            } else {
                break;
            }
        }
        if self.staged_pcm.front().is_some_and(|f| f.seq == target_seq) {
            return true;
        }
        if self
            .fallback_opus
            .as_ref()
            .is_some_and(|(_, next)| *next == target_seq)
        {
            return true;
        }
        target_seq == 0 && self.prev_opus_ring.is_empty()
    }

    fn consume_ready_warmup(&mut self, pool: &BlockyTaskPool, target_seq: u64) {
        let Some(warmup) = self.fallback_warmup.as_ref() else {
            return;
        };
        if warmup.generation != self.local_generation || warmup.epoch != self.fallback_epoch {
            self.fallback_warmup = None;
            return;
        }
        let mut ready = match warmup.rx.try_recv() {
            Ok(r) => r,
            Err(flume::TryRecvError::Empty) => return,
            Err(flume::TryRecvError::Disconnected) => {
                self.fallback_warmup = None;
                return;
            },
        };
        self.fallback_warmup = None;

        while let Some(front) = ready.staged.front() {
            if front.seq < target_seq {
                if let Some(old) = ready.staged.pop_front() {
                    self.return_staged_buf(old.samples);
                }
            } else {
                break;
            }
        }

        if ready.next_seq >= target_seq {
            while let Some(old) = self.staged_pcm.pop_front() {
                self.return_staged_buf(old.samples);
            }
            self.staged_pcm = ready.staged;
            self.fallback_opus = Some((ready.dec, ready.next_seq));
            return;
        }

        // Delayed even past `staged_pcm` horizon: reuse `ready.dec` directly over contiguous
        // delta packets in `prev_opus_ring` (never discard a warmed decoder).
        let delta: Vec<(u64, Vec<u8>)> = self
            .prev_opus_ring
            .iter()
            .filter(|e| e.seq >= ready.next_seq && e.seq < target_seq)
            .map(|e| (e.seq, e.data.clone()))
            .collect();
        let expected_delta = (target_seq - ready.next_seq) as usize;
        if delta.len() == expected_delta {
            self.spawn_warmup_for(pool, target_seq, Some((ready.dec, delta)));
        } else {
            if self.idle_fallback_opus.is_none() {
                self.idle_fallback_opus = Some(ready.dec);
            }
            self.spawn_warmup_for(pool, target_seq, None);
        }
    }

    fn spawn_warmup_for(
        &mut self,
        pool: &BlockyTaskPool,
        target_seq: u64,
        catchup: Option<WarmupCatchup>,
    ) {
        if self.fallback_warmup.is_some() {
            return;
        }

        let upcoming_opus: Vec<(u64, Vec<u8>)> = {
            let q = self.shared.queue.lock();
            q.frames
                .iter()
                .filter(|f| f.generation == self.local_generation && f.seq >= target_seq)
                .take_while(|f| matches!(f.kind, BufferedFrame::Opus(_)))
                .take(STAGED_AHEAD_LEN)
                .filter_map(|f| match &f.kind {
                    BufferedFrame::Opus(pkt) => Some((f.seq, pkt.clone())),
                    _ => None,
                })
                .collect()
        };
        if upcoming_opus.is_empty() {
            return;
        }

        let is_catchup = catchup.is_some();
        let (warm_dec, replay_pkts) = if let Some((dec, delta)) = catchup {
            (Some(dec), delta)
        } else {
            let hist: Vec<(u64, Vec<u8>)> = self
                .prev_opus_ring
                .iter()
                .filter(|e| e.seq < target_seq)
                .map(|e| (e.seq, e.data.clone()))
                .collect();
            if hist.is_empty() && target_seq == 0 {
                return;
            }
            (self.idle_fallback_opus.take(), hist)
        };

        let channels = self.channels;
        let ch_enum = if channels == 1 {
            Channels::Mono
        } else {
            Channels::Stereo
        };
        let mut recycle_in = Vec::with_capacity(STAGED_AHEAD_LEN);
        for _ in 0..upcoming_opus.len() {
            if let Some(b) = self.staged_recycle.pop() {
                recycle_in.push(b);
            }
        }

        let (tx, rx) = flume::bounded(1);
        self.fallback_warmup = Some(FallbackWarmup {
            generation: self.local_generation,
            epoch: self.fallback_epoch,
            rx,
        });

        pool.execute_cpu(move || {
            let mut dec = if let Some(mut existing) = warm_dec {
                if !is_catchup && existing.reset_state().is_err() {
                    return;
                }
                existing
            } else {
                let Ok(fresh) = OpusDecoder::new(SAMPLE_RATE, ch_enum) else {
                    return;
                };
                Box::new(fresh)
            };

            let mut scratch = vec![0.0f32; MONO_FRAME_SIZE * channels.max(1)];
            for (_, pkt) in &replay_pkts {
                if dec.decode_float(pkt, &mut scratch, false).is_err() {
                    return;
                }
            }

            let mut staged = VecDeque::with_capacity(upcoming_opus.len());
            let mut next_seq = target_seq;
            for (seq, pkt) in &upcoming_opus {
                let mut pcm = recycle_in
                    .pop()
                    .unwrap_or_else(|| vec![0.0f32; MONO_FRAME_SIZE * channels.max(1)]);
                if pcm.len() < MONO_FRAME_SIZE * channels.max(1) {
                    pcm.resize(MONO_FRAME_SIZE * channels.max(1), 0.0);
                }
                let Ok(samples_per_ch) = dec.decode_float(pkt, &mut pcm, false) else {
                    return;
                };
                pcm.truncate(samples_per_ch * channels);
                next_seq = seq.wrapping_add(1);
                staged.push_back(StagedPcmFrame {
                    seq: *seq,
                    samples: pcm,
                });
            }

            let _ = tx.send(FallbackReady {
                dec,
                next_seq,
                staged,
            });
        });
    }

    fn try_decode_or_consume_staged_opus(
        &mut self,
        pool: &BlockyTaskPool,
        seq: u64,
        pkt: &[u8],
        symph_mix: &mut AudioBuffer<f32>,
        volume: f32,
    ) -> Option<(MixType, MixStatus)> {
        self.consume_ready_warmup(pool, seq);

        while let Some(front) = self.staged_pcm.front() {
            if front.seq < seq {
                if let Some(old) = self.staged_pcm.pop_front() {
                    self.return_staged_buf(old.samples);
                }
            } else {
                break;
            }
        }

        if self.staged_pcm.front().is_some_and(|f| f.seq == seq) {
            let staged = self.staged_pcm.pop_front().unwrap();
            let samples_per_ch = staged.samples.len() / self.channels;
            mix_interleaved_into_symph(symph_mix, &staged.samples, volume, self.channels);
            self.return_staged_buf(staged.samples);
            return Some((MixType::MixedPcm(samples_per_ch), MixStatus::Live));
        }

        if self.fallback_opus.is_none() && seq == 0 && self.prev_opus_ring.is_empty() {
            let ch_enum = if self.channels == 1 {
                Channels::Mono
            } else {
                Channels::Stereo
            };
            let dec = match self.idle_fallback_opus.take() {
                Some(mut existing) => {
                    if existing.reset_state().is_err() {
                        return Some((
                            MixType::MixedPcm(0),
                            MixStatus::Errored(SymphoniaError::DecodeError("opus fallback reset")),
                        ));
                    }
                    existing
                },
                None => match OpusDecoder::new(SAMPLE_RATE, ch_enum) {
                    Ok(fresh) => Box::new(fresh),
                    Err(_) => {
                        return Some((
                            MixType::MixedPcm(0),
                            MixStatus::Errored(SymphoniaError::DecodeError("opus fallback init")),
                        ));
                    },
                },
            };
            self.fallback_opus = Some((dec, 0));
        }

        let (dec, next_seq) = self.fallback_opus.as_mut()?;
        if *next_seq != seq {
            self.fallback_opus = None;
            return None;
        }

        match dec.decode_float(pkt, &mut self.fallback_scratch, false) {
            Ok(samples_per_ch) => {
                *next_seq = seq.wrapping_add(1);
                let total = samples_per_ch * self.channels;
                mix_interleaved_into_symph(
                    symph_mix,
                    &self.fallback_scratch[..total],
                    volume,
                    self.channels,
                );
                Some((MixType::MixedPcm(samples_per_ch), MixStatus::Live))
            },
            Err(_) => Some((
                MixType::MixedPcm(0),
                MixStatus::Errored(SymphoniaError::DecodeError("opus fallback decode failed")),
            )),
        }
    }
    #[cfg(test)]
    pub(crate) fn test_empty_async(channels: usize) -> Self {
        let shared = Arc::new(SharedFrameState {
            queue: Mutex::new(QueueInner {
                frames: VecDeque::new(),
                reserved_opus: false,
                filling: false,
                recycle_pcm: VecDeque::new(),
                recycle_opus: VecDeque::new(),
                generation: 1,
                stopped: true,
            }),
            worker: Mutex::new(None),
            refilling: AtomicBool::new(false),
            allow_passthrough: AtomicBool::new(false),
            cancelled: AtomicBool::new(false),
            capacity: 16,
            low_water: 8,
            channels,
        });
        Self {
            shared,
            local_generation: 1,
            pending_recycle_pcm: None,
            pending_recycle_opus: None,
            prev_opus_ring: VecDeque::new(),
            consumer_opus_pool: Vec::new(),
            fallback_opus: None,
            idle_fallback_opus: None,
            staged_pcm: VecDeque::new(),
            staged_recycle: Vec::new(),
            fallback_warmup: None,
            fallback_scratch: vec![0.0f32; MONO_FRAME_SIZE * channels.max(1)],
            fallback_epoch: 0,
            channels,
            time_base: None,
        }
    }

    #[cfg(test)]
    fn test_with_shared(
        shared: Arc<SharedFrameState>,
        local_generation: u64,
        channels: usize,
    ) -> Self {
        Self {
            shared,
            local_generation,
            pending_recycle_pcm: None,
            pending_recycle_opus: None,
            prev_opus_ring: VecDeque::new(),
            consumer_opus_pool: Vec::new(),
            fallback_opus: None,
            idle_fallback_opus: None,
            staged_pcm: VecDeque::new(),
            staged_recycle: Vec::new(),
            fallback_warmup: None,
            fallback_scratch: vec![0.0f32; MONO_FRAME_SIZE * channels.max(1)],
            fallback_epoch: 0,
            channels,
            time_base: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn test_shared_queue(&self) -> TestQueueHandle {
        TestQueueHandle(Arc::clone(&self.shared))
    }
}

#[cfg(test)]
pub(crate) struct TestQueueHandle(Arc<SharedFrameState>);

#[cfg(test)]
impl TestQueueHandle {
    pub(crate) fn push_pcm_frames(&self, count: usize, sample_val: f32) {
        let mut q = self.0.queue.lock();
        let gen = q.generation;
        for idx in 0..count {
            q.frames.push_back(StampedFrame {
                generation: gen,
                seq: idx as u64,
                kind: BufferedFrame::Pcm(vec![sample_val; STEREO_FRAME_SIZE], 2),
            });
        }
    }
}

impl Drop for FrameStream {
    fn drop(&mut self) {
        self.shared.cancelled.store(true, Ordering::Release);
        let mut q = self.shared.queue.lock();
        q.stopped = true;
        q.frames.clear();
        q.recycle_pcm.clear();
        q.recycle_opus.clear();
        drop(q);
        self.clear_consumer_opus_state();
    }
}

fn decode_one_frame(
    worker: &mut DecodeWorker,
    allow_passthrough: bool,
    pcm_out: &mut Vec<f32>,
    opus_out: &mut Vec<u8>,
    channels: usize,
) -> (BufferedFrame, Option<MixStatus>) {
    if worker.was_passthrough
        && (!allow_passthrough || worker.state.passthrough == Passthrough::Block)
    {
        worker.warm_symphonia_decoder_from_history();
    }

    worker.symph_mix.clear();
    worker.symph_mix.render_reserved(Some(MONO_FRAME_SIZE));
    for plane in worker.symph_mix.planes_mut().planes() {
        plane.fill(0.0);
    }
    let passthrough_slot = allow_passthrough.then_some(worker.opus_scratch.as_mut_slice());
    let (mix_type, status) = mix_symph_indiv(
        &mut worker.symph_mix,
        &mut worker.resample_scratch,
        &mut worker.parsed,
        &mut worker.state,
        1.0,
        passthrough_slot,
    );

    match (mix_type, status) {
        (MixType::Passthrough(len), MixStatus::Live) => {
            opus_out.clear();
            opus_out.reserve_exact(len);
            opus_out.extend_from_slice(&worker.opus_scratch[..len]);
            worker.was_passthrough = true;
            worker.state.passthrough = Passthrough::Active;
            worker.push_opus_history(opus_out);
            (BufferedFrame::Opus(std::mem::take(opus_out)), None)
        },
        (MixType::Passthrough(len), terminal) => {
            opus_out.clear();
            opus_out.reserve_exact(len);
            opus_out.extend_from_slice(&worker.opus_scratch[..len]);
            worker.was_passthrough = true;
            worker.state.passthrough = Passthrough::Active;
            worker.push_opus_history(opus_out);
            (
                BufferedFrame::Opus(std::mem::take(opus_out)),
                Some(terminal),
            )
        },
        (MixType::MixedPcm(n), MixStatus::Live) => {
            if worker.was_passthrough {
                worker.clear_opus_history();
                worker.was_passthrough = false;
            }
            (pcm_frame(&worker.symph_mix, pcm_out, n, channels), None)
        },
        (MixType::MixedPcm(n), terminal) if n > 0 => {
            if worker.was_passthrough {
                worker.clear_opus_history();
                worker.was_passthrough = false;
            }
            (
                pcm_frame(&worker.symph_mix, pcm_out, n, channels),
                Some(terminal),
            )
        },
        (_, MixStatus::Errored(e)) => (BufferedFrame::Errored(e), None),
        (_, MixStatus::Ended | MixStatus::NotReady) => (BufferedFrame::Ended, None),
    }
}

fn pcm_frame(
    src: &AudioBuffer<f32>,
    dst: &mut Vec<f32>,
    frames: usize,
    channels: usize,
) -> BufferedFrame {
    let frames = frames.min(src.frames());
    let planes = src.planes();
    let planes = planes.planes();
    // A duplicated mono channel is stored once, preserving every sample exactly.
    let stored_channels = if channels == 2
        && planes[0][..frames]
            .iter()
            .zip(&planes[1][..frames])
            .all(|(left, right)| left.to_bits() == right.to_bits())
    {
        1
    } else {
        channels
    };
    copy_symph_to_interleaved(src, dst, frames, stored_channels);
    BufferedFrame::Pcm(std::mem::take(dst), stored_channels)
}

fn copy_symph_to_interleaved(
    src: &AudioBuffer<f32>,
    dst: &mut Vec<f32>,
    frames: usize,
    channels: usize,
) {
    let avail = frames.min(src.frames());
    dst.resize(avail * channels, 0.0);
    let planes = src.planes();
    let plane_slices = planes.planes();
    for ch in 0..channels.min(plane_slices.len()) {
        let src_ch = &plane_slices[ch][..avail];
        for (i, &val) in src_ch.iter().enumerate() {
            dst[i * channels + ch] = val;
        }
    }
}

fn mix_interleaved_into_symph(
    target: &mut AudioBuffer<f32>,
    samples: &[f32],
    volume: f32,
    channels: usize,
) {
    let frames = (samples.len() / channels).min(target.frames());
    let mut planes = target.planes_mut();
    let plane_slices = planes.planes();
    for (ch, plane) in plane_slices.iter_mut().enumerate() {
        let source_ch = ch.min(channels - 1);
        let dst = &mut plane[..frames];
        for (i, slot) in dst.iter_mut().enumerate() {
            *slot += samples[i * channels + source_ch] * volume;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        constants::test_data::FILE_WEBM_TARGET,
        driver::opus::{Application, Bitrate, Encoder as OpusEncoder},
        input::{
            codecs::{get_codec_registry, get_probe},
            LiveInput, RawAdapter,
        },
        test_utils,
    };
    use std::io::{Cursor, Read, Seek, SeekFrom};
    use std::sync::Barrier;
    use symphonia_core::io::{MediaSource, ReadOnlySource};
    use tokio::runtime::Runtime;

    fn make_raw_parsed(frames: usize, channels: u32) -> Parsed {
        let stereo = channels == 2;
        let pcm_bytes = test_utils::make_sine(frames * MONO_FRAME_SIZE, stereo);
        let raw = RawAdapter::new(Cursor::new(pcm_bytes), SAMPLE_RATE_RAW as u32, channels);
        let live = LiveInput::Raw(crate::input::AudioStream {
            input: Box::new(raw) as Box<dyn MediaSource>,
        });
        match live.promote(get_codec_registry(), get_probe()).unwrap() {
            LiveInput::Parsed(p) => p,
            _ => unreachable!(),
        }
    }

    fn make_webm_parsed() -> Parsed {
        let file = std::fs::File::open(FILE_WEBM_TARGET).unwrap();
        let raw = crate::input::AudioStream {
            input: Box::new(ReadOnlySource::new(file)) as Box<dyn MediaSource>,
        };
        match LiveInput::Raw(raw)
            .promote(get_codec_registry(), get_probe())
            .unwrap()
        {
            LiveInput::Parsed(p) => p,
            _ => unreachable!(),
        }
    }

    struct BlockingTailSource {
        data: Vec<u8>,
        pos: usize,
        stall_at: usize,
        enter: Arc<Barrier>,
        release: Arc<Barrier>,
        stalled: bool,
    }

    impl Read for BlockingTailSource {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            if !self.stalled && self.pos >= self.stall_at {
                self.stalled = true;
                self.enter.wait();
                self.release.wait();
            }
            if self.pos >= self.data.len() || buf.is_empty() {
                return Ok(0);
            }
            let max_end = if self.stalled {
                self.data.len()
            } else {
                self.stall_at.min(self.data.len())
            };
            let n = (max_end.saturating_sub(self.pos)).min(buf.len());
            buf[..n].copy_from_slice(&self.data[self.pos..self.pos + n]);
            self.pos += n;
            Ok(n)
        }
    }

    impl Seek for BlockingTailSource {
        fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
            let next = match pos {
                SeekFrom::Start(s) => s as i64,
                SeekFrom::Current(d) => self.pos as i64 + d,
                SeekFrom::End(d) => self.data.len() as i64 + d,
            };
            self.pos = next.max(0) as usize;
            Ok(self.pos as u64)
        }
    }

    impl MediaSource for BlockingTailSource {
        fn is_seekable(&self) -> bool {
            false
        }
        fn byte_len(&self) -> Option<u64> {
            Some(self.data.len() as u64)
        }
    }

    #[test]
    fn duplicated_channels_use_one_pcm_plane_without_audio_loss() {
        let spec = SignalSpec::new_with_layout(SAMPLE_RATE_RAW as u32, Layout::Stereo);
        let mut src = AudioBuffer::<f32>::new(MONO_FRAME_SIZE as u64, spec);
        src.render_reserved(Some(MONO_FRAME_SIZE));
        for plane in src.planes_mut().planes() {
            for (i, sample) in plane.iter_mut().enumerate() {
                *sample = i as f32 / MONO_FRAME_SIZE as f32;
            }
        }
        let BufferedFrame::Pcm(samples, channels) =
            pcm_frame(&src, &mut Vec::new(), MONO_FRAME_SIZE, 2)
        else {
            panic!()
        };
        assert_eq!(channels, 1);
        assert_eq!(samples.len(), MONO_FRAME_SIZE);
        assert_eq!(samples.capacity(), MONO_FRAME_SIZE);
        let mut out = AudioBuffer::<f32>::new(MONO_FRAME_SIZE as u64, spec);
        out.render_reserved(Some(MONO_FRAME_SIZE));
        for plane in out.planes_mut().planes() {
            plane.fill(0.0);
        }
        mix_interleaved_into_symph(&mut out, &samples, 1.0, channels);
        assert_eq!(out.planes().planes(), src.planes().planes());
    }

    #[test]
    fn frame_slots_ceiling_division_and_clamping() {
        assert_eq!(frame_slots(Duration::from_millis(0)), 1);
        assert_eq!(frame_slots(Duration::from_millis(1)), 1);
        assert_eq!(frame_slots(Duration::from_millis(20)), 1);
        assert_eq!(frame_slots(Duration::from_micros(20_001)), 2);
        assert_eq!(frame_slots(Duration::from_millis(21)), 2);
        assert_eq!(frame_slots(Duration::from_millis(25)), 2);
        assert_eq!(frame_slots(Duration::from_millis(99)), 5);
        assert_eq!(frame_slots(Duration::from_millis(5_000)), 250);
        assert_eq!(frame_slots(Duration::from_secs(60)), 1_000);
    }

    #[test]
    fn startup_prebuffering_short_track_and_cancellation() {
        let rt = Runtime::new().unwrap();
        let pool = BlockyTaskPool::new(rt.handle().clone());

        // 1) Genuine startup prebuffer: 60 frames available -> at least 25 frames queued before Built.
        let p_long = make_raw_parsed(60, 2);
        let mut s_long = FrameStream::preload_from_parsed(
            &pool,
            p_long,
            DecodeState::default(),
            Duration::from_secs(5),
            2,
            false,
            || false,
        )
        .expect("preload succeeds");
        let pre_len = s_long.shared.queue.lock().frames.len();
        assert!(
            pre_len >= STARTUP_PREBUFFER_CAP,
            "expected >=25 prebuffered, got {pre_len}"
        );

        let mut mix = AudioBuffer::new(
            MONO_FRAME_SIZE as u64,
            SignalSpec::new_with_layout(SAMPLE_RATE_RAW as u32, Layout::Stereo),
        );
        for _ in 0..STARTUP_PREBUFFER_CAP {
            let (_, st) = s_long.try_pull(&pool, false, &mut mix, 1.0, None);
            assert!(matches!(st, MixStatus::Live));
        }

        // 2) Short clip (< 25 frames) finishes cleanly with Ended without hanging preload.
        let p_short = make_raw_parsed(6, 2);
        let mut s_short = FrameStream::preload_from_parsed(
            &pool,
            p_short,
            DecodeState::default(),
            Duration::from_secs(5),
            2,
            false,
            || false,
        )
        .expect("short preload succeeds");
        let mut ended = false;
        for _ in 0..20 {
            let (_, st) = s_short.try_pull(&pool, false, &mut mix, 1.0, None);
            if matches!(st, MixStatus::Ended) {
                ended = true;
                break;
            }
        }
        assert!(ended, "short track must emit Ended cleanly");

        // 3) Cancellation during Preparing aborts prebuffer cleanly and returns None.
        let p_cancel = make_raw_parsed(60, 2);
        let cancelled = FrameStream::preload_from_parsed(
            &pool,
            p_cancel,
            DecodeState::default(),
            Duration::from_secs(5),
            2,
            false,
            || true,
        );
        assert!(cancelled.is_none());
    }

    #[test]
    fn panic_strict_generation_never_leaks_stale_errors() {
        let rt = Runtime::new().unwrap();
        let pool = BlockyTaskPool::new(rt.handle().clone());

        // (a) Same-generation panic pushes Errored and delivers cleanly without Ended.
        let shared = Arc::new(SharedFrameState {
            queue: Mutex::new(QueueInner {
                frames: VecDeque::new(),
                reserved_opus: false,
                filling: false,
                recycle_pcm: VecDeque::new(),
                recycle_opus: VecDeque::new(),
                generation: 2,
                stopped: false,
            }),
            worker: Mutex::new(None),
            refilling: AtomicBool::new(true),
            allow_passthrough: AtomicBool::new(false),
            cancelled: AtomicBool::new(false),
            capacity: 16,
            low_water: 8,
            channels: 2,
        });
        let mut stream = FrameStream::test_with_shared(Arc::clone(&shared), 2, 2);
        {
            let _guard = RefillGuard {
                shared: Arc::clone(&shared),
                batch_gen: 2,
                completed: false,
            };
        }
        let mut mix = AudioBuffer::new(
            MONO_FRAME_SIZE as u64,
            SignalSpec::new_with_layout(SAMPLE_RATE_RAW as u32, Layout::Stereo),
        );
        let (_, st) = stream.try_pull(&pool, false, &mut mix, 1.0, None);
        assert!(matches!(st, MixStatus::Errored(_)));
        assert!(!shared.refilling.load(Ordering::Acquire));

        // (b) Stale generation after seek: old batch_gen=1 panic must NOT push error or touch gen=2,
        // AND pre-seek stale Errored frame in queue must NOT leak past local_generation=2.
        let shared_stale = Arc::new(SharedFrameState {
            queue: Mutex::new(QueueInner {
                frames: VecDeque::from([StampedFrame {
                    generation: 1,
                    seq: 0,
                    kind: BufferedFrame::Errored(SymphoniaError::DecodeError("stale gen 1 error")),
                }]),
                reserved_opus: false,
                filling: false,
                recycle_pcm: VecDeque::new(),
                recycle_opus: VecDeque::new(),
                generation: 2,
                stopped: false,
            }),
            worker: Mutex::new(None),
            refilling: AtomicBool::new(true),
            allow_passthrough: AtomicBool::new(false),
            cancelled: AtomicBool::new(false),
            capacity: 16,
            low_water: 8,
            channels: 2,
        });
        {
            let _old_guard = RefillGuard {
                shared: Arc::clone(&shared_stale),
                batch_gen: 1,
                completed: false,
            };
        }
        let mut post_seek = FrameStream::test_with_shared(Arc::clone(&shared_stale), 2, 2);
        let (_, st2) = post_seek.try_pull(&pool, false, &mut mix, 1.0, None);
        assert!(
            matches!(st2, MixStatus::NotReady),
            "stale error must never bypass generation check"
        );
        assert!(!shared_stale.queue.lock().stopped);
    }

    #[test]
    fn seek_races_and_drop_during_active_decode() {
        let rt = Runtime::new().unwrap();
        let pool = BlockyTaskPool::new(rt.handle().clone());

        // Race (a): job flagged `refilling`, seek takes idle worker before refill worker takes it.
        let p_a = make_raw_parsed(40, 2);
        let mut s_a = FrameStream::preload_from_parsed(
            &pool,
            p_a,
            DecodeState::default(),
            Duration::from_millis(600),
            2,
            false,
            || false,
        )
        .unwrap();
        while s_a.shared.refilling.load(Ordering::Acquire) {
            std::thread::yield_now();
        }
        assert!(s_a.shared.worker.lock().is_some());
        s_a.shared.refilling.store(true, Ordering::Release);
        assert!(matches!(s_a.begin_seek(true), SeekPrep::IdleWorker(_)));
        // A late refill job finding `worker == None` clears refilling without corrupting queue.
        assert!(s_a.shared.queue.lock().frames.is_empty());

        // Race (b): worker holds DecodeWorker inside blocking read -> UnseekableBusy leaves active
        // stream unharmed; Recreate returns immediately without waiting, drops stale frame on exit.
        let enter = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let pcm = test_utils::make_sine(40 * MONO_FRAME_SIZE, true);
        let src = BlockingTailSource {
            data: pcm,
            pos: 0,
            stall_at: 8 * STEREO_FRAME_SIZE * 4,
            enter: Arc::clone(&enter),
            release: Arc::clone(&release),
            stalled: false,
        };
        let raw = RawAdapter::new(src, SAMPLE_RATE_RAW as u32, 2);
        let live = LiveInput::Raw(crate::input::AudioStream {
            input: Box::new(raw) as Box<dyn MediaSource>,
        });
        let LiveInput::Parsed(parsed) = live.promote(get_codec_registry(), get_probe()).unwrap()
        else {
            unreachable!()
        };
        let shared_b = Arc::new(SharedFrameState {
            queue: Mutex::new(QueueInner {
                frames: VecDeque::new(),
                reserved_opus: false,
                filling: false,
                recycle_pcm: VecDeque::new(),
                recycle_opus: VecDeque::new(),
                generation: 1,
                stopped: false,
            }),
            worker: Mutex::new(Some(DecodeWorker::new(parsed, DecodeState::default(), 2))),
            refilling: AtomicBool::new(false),
            allow_passthrough: AtomicBool::new(false),
            cancelled: AtomicBool::new(false),
            capacity: 20,
            low_water: 10,
            channels: 2,
        });
        let mut s_b = FrameStream::test_with_shared(Arc::clone(&shared_b), 1, 2);
        shared_b.schedule_refill(&pool);
        enter.wait(); // Refill thread actively blocked inside read/decode.

        assert!(matches!(s_b.begin_seek(false), SeekPrep::UnseekableBusy));
        assert_eq!(s_b.local_generation, 1);

        let t0 = std::time::Instant::now();
        assert!(matches!(s_b.begin_seek(true), SeekPrep::Recreate));
        assert!(
            t0.elapsed() < Duration::from_millis(20),
            "seek must not block on stalled read"
        );
        assert!(shared_b.queue.lock().stopped);
        drop(s_b);

        release.wait();
        while shared_b.refilling.load(Ordering::Acquire) {
            std::thread::yield_now();
        }
        assert!(shared_b.queue.lock().frames.is_empty());
        assert!(
            shared_b.worker.lock().is_none(),
            "old DecodeWorker dropped without leak"
        );
    }

    #[test]
    fn opus_passthrough_transitions_mono_stereo_bitrates_and_recycling_bounds() {
        let rt = Runtime::new().unwrap();
        let pool = BlockyTaskPool::new(rt.handle().clone());

        // 1) WebM Opus track: verify native passthrough preserved from frame 0, then toggle
        // passthrough <-> fallback repeatedly and verify recycling & 12-packet history ring caps.
        let p_opus = make_webm_parsed();
        let mut stream = FrameStream::preload_from_parsed(
            &pool,
            p_opus,
            DecodeState::default(),
            Duration::from_secs(2), // cap = 100
            2,
            true,
            || false,
        )
        .unwrap();
        while stream.shared.refilling.load(Ordering::Acquire) {
            std::thread::yield_now();
        }

        {
            let q = stream.shared.queue.lock();
            let mut bytes = 0;
            let mut slots = 0;
            for frame in &q.frames {
                if let BufferedFrame::Opus(packet) = &frame.kind {
                    bytes += packet.capacity();
                    slots += 1;
                    assert_eq!(packet.capacity(), packet.len());
                }
            }
            assert!(slots > 0);
            assert!(bytes < slots * VOICE_PACKET_MAX);
        }

        let mut mix = AudioBuffer::new(
            MONO_FRAME_SIZE as u64,
            SignalSpec::new_with_layout(SAMPLE_RATE_RAW as u32, Layout::Stereo),
        );
        let mut opus_slot = [0u8; VOICE_PACKET_MAX];

        let mut emitted = 0usize;
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while emitted < 80 {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out at emitted={emitted}"
            );
            mix.clear();
            mix.render_reserved(Some(MONO_FRAME_SIZE));
            for plane in mix.planes_mut().planes() {
                plane.fill(0.0);
            }
            let want_pass = (emitted / 15).is_multiple_of(2);
            let (mtype, status) = stream.try_pull(
                &pool,
                want_pass,
                &mut mix,
                if want_pass { 1.0 } else { 0.5 },
                want_pass.then_some(&mut opus_slot[..]),
            );
            match status {
                MixStatus::Live => {
                    if emitted < 20 && want_pass {
                        assert!(matches!(mtype, MixType::Passthrough(_)));
                    }
                    emitted += 1;
                },
                MixStatus::NotReady if !want_pass => {
                    // Warm-up staged off Live thread; allow worker to finish without losing frame.
                    std::thread::sleep(Duration::from_millis(2));
                },
                _ => panic!("unexpected status during transition test"),
            }
            assert!(stream.prev_opus_ring.len() <= OPUS_HISTORY_LEN);
        }
        assert_eq!(emitted, 80);
        {
            let q = stream.shared.queue.lock();
            assert!(q.frames.len() <= stream.shared.capacity);
            assert!(q.recycle_pcm.len() <= stream.shared.max_pcm_recycle());
            assert!(q.recycle_opus.len() <= stream.shared.max_opus_recycle());
        }

        // 2) Continuous reference vs worker `warm_symphonia_decoder_from_history` PCM fidelity across
        // mono & stereo and 64/128/256 kbps bitrates.
        for &(ch, ch_count, bitrate_bps) in &[
            (Channels::Mono, 1usize, 64_000),
            (Channels::Stereo, 2usize, 128_000),
            (Channels::Stereo, 2usize, 256_000),
        ] {
            let mut enc = OpusEncoder::new(SAMPLE_RATE, ch, Application::Audio).unwrap();
            enc.set_bitrate(Bitrate::Bits(bitrate_bps)).unwrap();
            let mut pkts = Vec::with_capacity(24);
            let mut enc_buf = [0u8; VOICE_PACKET_MAX];
            for f in 0..24 {
                let mut pcm = vec![0.0f32; MONO_FRAME_SIZE * ch_count];
                for i in 0..MONO_FRAME_SIZE {
                    let t = (f * MONO_FRAME_SIZE + i) as f32 / SAMPLE_RATE_RAW as f32;
                    for c in 0..ch_count {
                        pcm[i * ch_count + c] =
                            (std::f32::consts::TAU * (440.0 + c as f32 * 220.0) * t).sin() * 0.45;
                    }
                }
                let n = enc.encode_float(&pcm, &mut enc_buf).unwrap();
                pkts.push(enc_buf[..n].to_vec());
            }

            let mut ref_dec = OpusDecoder::new(SAMPLE_RATE, ch).unwrap();
            let mut ref_16 = vec![0.0f32; MONO_FRAME_SIZE * ch_count];
            for p in &pkts[..=16] {
                let _ = ref_dec.decode_float(p, &mut ref_16, false).unwrap();
            }

            // Simulate Passthrough for frames 0..16 followed by transition warm-up at 16:
            let mut test_dec = OpusDecoder::new(SAMPLE_RATE, ch).unwrap();
            let _ = test_dec.decode_float(
                &pkts[0],
                &mut vec![0.0f32; MONO_FRAME_SIZE * ch_count],
                false,
            );
            let _ = test_dec.reset_state();
            let mut tmp = vec![0.0f32; MONO_FRAME_SIZE * ch_count];
            for p in &pkts[(16 - OPUS_HISTORY_LEN)..16] {
                let _ = test_dec.decode_float(p, &mut tmp, false).unwrap();
            }
            let mut cand_16 = vec![0.0f32; MONO_FRAME_SIZE * ch_count];
            let _ = test_dec
                .decode_float(&pkts[16], &mut cand_16, false)
                .unwrap();

            let mut err_sq = 0.0f64;
            let mut sig_sq = 0.0f64;
            for (&r, &c) in ref_16.iter().zip(cand_16.iter()) {
                err_sq += f64::from(r - c).powi(2);
                sig_sq += f64::from(r).powi(2);
            }
            let snr = 10.0 * (sig_sq / err_sq.max(1e-18)).log10();
            assert!(
                snr >= 60.0,
                "expected >=60 dB SNR for ch={ch_count} bps={bitrate_bps}, got {snr:.2} dB"
            );
        }
    }

    #[test]
    fn blocky_pool_64_cap_saturation_never_blocks_live_pull() {
        let rt = Runtime::new().unwrap();
        let pool = BlockyTaskPool::new(rt.handle().clone());
        let enter = Arc::new(Barrier::new(65));
        let release = Arc::new(Barrier::new(65));
        for _ in 0..64 {
            let e = Arc::clone(&enter);
            let r = Arc::clone(&release);
            pool.execute_job(move || {
                e.wait();
                r.wait();
            });
        }
        enter.wait();

        let shared = Arc::new(SharedFrameState {
            queue: Mutex::new(QueueInner {
                frames: VecDeque::new(),
                reserved_opus: false,
                filling: false,
                recycle_pcm: VecDeque::new(),
                recycle_opus: VecDeque::new(),
                generation: 1,
                stopped: false,
            }),
            worker: Mutex::new(None),
            refilling: AtomicBool::new(false),
            allow_passthrough: AtomicBool::new(false),
            cancelled: AtomicBool::new(false),
            capacity: 16,
            low_water: 8,
            channels: 2,
        });
        let mut s = FrameStream::test_with_shared(shared, 1, 2);
        let mut mix = AudioBuffer::new(
            MONO_FRAME_SIZE as u64,
            SignalSpec::new_with_layout(SAMPLE_RATE_RAW as u32, Layout::Stereo),
        );
        let t0 = std::time::Instant::now();
        let (_, st) = s.try_pull(&pool, false, &mut mix, 1.0, None);
        assert!(matches!(st, MixStatus::NotReady));
        assert!(t0.elapsed() < Duration::from_millis(10));
        release.wait();
    }

    #[test]
    fn worker_12_packet_history_restores_continuous_pcm_across_transitions() {
        // Continuous reference PCM from WebM/Opus track frames 0..=24.
        let mut p_ref = make_webm_parsed();
        let mut ref_state = DecodeState::default();
        let mut ref_mix = AudioBuffer::new(
            MONO_FRAME_SIZE as u64,
            SignalSpec::new_with_layout(SAMPLE_RATE_RAW as u32, Layout::Stereo),
        );
        let mut ref_rs = AudioBuffer::new(
            MONO_FRAME_SIZE as u64,
            SignalSpec::new_with_layout(SAMPLE_RATE_RAW as u32, Layout::Stereo),
        );
        let mut ref_pcm = Vec::with_capacity(48);
        for _ in 0..48 {
            ref_mix.clear();
            ref_mix.render_reserved(Some(MONO_FRAME_SIZE));
            for plane in ref_mix.planes_mut().planes() {
                plane.fill(0.0);
            }
            let (mt, _) = mix_symph_indiv(
                &mut ref_mix,
                &mut ref_rs,
                &mut p_ref,
                &mut ref_state,
                1.0,
                None,
            );
            let MixType::MixedPcm(n) = mt else { panic!() };
            let mut out = Vec::new();
            copy_symph_to_interleaved(&ref_mix, &mut out, n, 2);
            ref_pcm.push(out);
        }

        // Same WebM/Opus track decoded with DecodeWorker: Passthrough for 0..32, then switch to PCM
        // at frame 32 -> DecodeWorker replays 12-packet history off-Live and matches continuous ref_pcm.
        let mut worker = DecodeWorker::new(make_webm_parsed(), DecodeState::default(), 2);
        let mut pcm_buf = Vec::with_capacity(STEREO_FRAME_SIZE);
        let mut opus_buf = Vec::with_capacity(VOICE_PACKET_MAX);
        for (f, ref_frame) in ref_pcm.iter().enumerate() {
            let allow_pass = f < 32;
            let (frame, _) =
                decode_one_frame(&mut worker, allow_pass, &mut pcm_buf, &mut opus_buf, 2);
            if f < 32 {
                assert!(matches!(frame, BufferedFrame::Opus(_)));
                assert!(worker.raw_opus_history.len() <= OPUS_HISTORY_LEN);
            } else {
                let BufferedFrame::Pcm(cand, ch) = frame else {
                    panic!("expected Pcm after transition")
                };
                assert_eq!(ch, 2);
                if f == 32 || f == 47 {
                    let ref_sq: f64 = ref_frame.iter().map(|&r| f64::from(r).powi(2)).sum();
                    let e: f64 = ref_frame
                        .iter()
                        .zip(cand.iter())
                        .map(|(&r, &c)| f64::from(r - c).powi(2))
                        .sum();
                    let snr_f = 10.0 * (ref_sq / e.max(1e-18)).log10();
                    let min_snr = if f == 32 { 25.0 } else { 60.0 };
                    assert!(
                        snr_f >= min_snr,
                        "worker transition SNR too low at f={f}: {snr_f:.2} dB"
                    );
                }
            }
        }
    }

    fn build_encoded_sine_stream(num_frames: usize) -> (Vec<Vec<u8>>, Vec<Vec<f32>>) {
        let mut enc = OpusEncoder::new(SAMPLE_RATE, Channels::Stereo, Application::Audio).unwrap();
        enc.set_bitrate(Bitrate::Bits(128_000)).unwrap();
        let mut enc_buf = [0u8; VOICE_PACKET_MAX];
        let mut pkts = Vec::with_capacity(num_frames);
        for f in 0..num_frames {
            let mut pcm = [0.0f32; STEREO_FRAME_SIZE];
            for i in 0..MONO_FRAME_SIZE {
                let t = (f * MONO_FRAME_SIZE + i) as f32 / SAMPLE_RATE_RAW as f32;
                pcm[i * 2] = (std::f32::consts::TAU * 440.0 * t).sin() * 0.45;
                pcm[i * 2 + 1] = (std::f32::consts::TAU * 660.0 * t).sin() * 0.40;
            }
            let len = enc.encode_float(&pcm, &mut enc_buf).unwrap();
            pkts.push(enc_buf[..len].to_vec());
        }

        let mut ref_dec = OpusDecoder::new(SAMPLE_RATE, Channels::Stereo).unwrap();
        let mut ref_pcm = Vec::with_capacity(num_frames);
        for pkt in &pkts {
            let mut out = vec![0.0f32; STEREO_FRAME_SIZE];
            let n = ref_dec.decode_float(pkt, &mut out, false).unwrap();
            out.truncate(n * 2);
            ref_pcm.push(out);
        }
        (pkts, ref_pcm)
    }

    fn make_opus_frame_stream(pkts: &[Vec<u8>], capacity: usize) -> FrameStream {
        let mut frames = VecDeque::with_capacity(pkts.len());
        for (seq, pkt) in pkts.iter().enumerate() {
            frames.push_back(StampedFrame {
                generation: 1,
                seq: seq as u64,
                kind: BufferedFrame::Opus(pkt.clone()),
            });
        }
        let shared = Arc::new(SharedFrameState {
            queue: Mutex::new(QueueInner {
                frames,
                reserved_opus: false,
                filling: false,
                recycle_pcm: VecDeque::with_capacity(capacity + 4),
                recycle_opus: VecDeque::with_capacity(capacity + OPUS_HISTORY_LEN * 2 + 4),
                generation: 1,
                stopped: true,
            }),
            worker: Mutex::new(None),
            refilling: AtomicBool::new(false),
            allow_passthrough: AtomicBool::new(true),
            cancelled: AtomicBool::new(false),
            capacity,
            low_water: (capacity / 2).max(1),
            channels: 2,
        });
        FrameStream::test_with_shared(shared, 1, 2)
    }

    fn frame_snr_and_max_abs(reference: &[f32], candidate: &[f32]) -> (f64, f32) {
        let mut err_sq = 0.0f64;
        let mut sig_sq = 0.0f64;
        let mut max_abs = 0.0f32;
        for (&r, &c) in reference.iter().zip(candidate.iter()) {
            let d = (r - c).abs();
            max_abs = max_abs.max(d);
            err_sq += f64::from(d) * f64::from(d);
            sig_sq += f64::from(r) * f64::from(r);
        }
        let snr = if err_sq <= 1e-18 {
            180.0
        } else {
            10.0 * (sig_sq / err_sq).log10()
        };
        (snr, max_abs)
    }

    fn extract_interleaved(mix: &AudioBuffer<f32>) -> Vec<f32> {
        let mut out = Vec::new();
        copy_symph_to_interleaved(mix, &mut out, MONO_FRAME_SIZE, 2);
        out
    }

    #[test]
    fn passthrough_to_pcm_transition_no_cold_click_and_exact_continuity() {
        let rt = Runtime::new().unwrap();
        let pool = BlockyTaskPool::new(rt.handle().clone());
        let (pkts, ref_pcm) = build_encoded_sine_stream(60);
        let mut stream = make_opus_frame_stream(&pkts, 128);

        let mut mix = AudioBuffer::new(
            MONO_FRAME_SIZE as u64,
            SignalSpec::new_with_layout(SAMPLE_RATE_RAW as u32, Layout::Stereo),
        );
        let mut slot = [0u8; VOICE_PACKET_MAX];

        // Pull 0..24 in native passthrough; verify byte-exact packets & zero misses.
        for (idx, expected_pkt) in pkts.iter().enumerate().take(24) {
            let (mt, st) = stream.try_pull(&pool, true, &mut mix, 1.0, Some(&mut slot));
            assert!(matches!(st, MixStatus::Live));
            let MixType::Passthrough(n) = mt else {
                panic!("expected passthrough at frame {idx}");
            };
            assert_eq!(&slot[..n], expected_pkt.as_slice());
        }

        // Proactively prepare fallback (matching Mixer Volume/Filters/Crossfade) before switching.
        stream.prepare_fallback(&pool);
        while stream.is_fallback_staging(&pool) {
            std::thread::sleep(Duration::from_millis(1));
        }

        // Verify ALL remaining frames 24..60 emit cleanly in exact 1:1 order with high SNR at boundary 24!
        for (idx, expected_ref) in ref_pcm.iter().enumerate().skip(24) {
            mix.clear();
            mix.render_reserved(Some(MONO_FRAME_SIZE));
            for plane in mix.planes_mut().planes() {
                plane.fill(0.0);
            }
            let (mt, st) = stream.try_pull(&pool, false, &mut mix, 1.0, None);
            assert!(
                matches!(st, MixStatus::Live),
                "missing/NotReady at frame {idx}"
            );
            assert!(matches!(mt, MixType::MixedPcm(MONO_FRAME_SIZE)));
            let cand = extract_interleaved(&mix);
            let (snr, max_abs) = frame_snr_and_max_abs(expected_ref, &cand);
            if idx == 24 {
                println!(
                    "finding1 transition boundary frame[24]: snr={snr:.2} dB max_abs={max_abs:.6}"
                );
                assert!(
                    snr >= 60.0,
                    "cold first-frame discontinuity detected: snr={snr:.2} dB"
                );
                assert!(
                    max_abs < 0.002,
                    "max_abs discontinuity too high: {max_abs:.6}"
                );
            } else {
                assert!(
                    snr >= 65.0,
                    "frame {idx} continuity degraded: snr={snr:.2} dB"
                );
            }
        }
        assert!(stream.shared.queue.lock().frames.is_empty());
    }

    #[test]
    fn delayed_blocky_pool_warmup_preserves_decoder_and_ordering() {
        let rt = Runtime::new().unwrap();
        let pool = BlockyTaskPool::new(rt.handle().clone());
        let (pkts, ref_pcm) = build_encoded_sine_stream(70);
        let mut stream = make_opus_frame_stream(&pkts, 128);

        let mut mix = AudioBuffer::new(
            MONO_FRAME_SIZE as u64,
            SignalSpec::new_with_layout(SAMPLE_RATE_RAW as u32, Layout::Stereo),
        );
        let mut slot = [0u8; VOICE_PACKET_MAX];

        for _idx in 0..20 {
            let (mt, st) = stream.try_pull(&pool, true, &mut mix, 1.0, Some(&mut slot));
            assert!(matches!(st, MixStatus::Live));
            assert!(matches!(mt, MixType::Passthrough(_)));
        }

        // Saturate BlockyTaskPool (all 64 threads blocked behind Barrier) so warmup is delayed > 20ms!
        let enter = Arc::new(Barrier::new(65));
        let release = Arc::new(Barrier::new(65));
        for _ in 0..64 {
            let e = Arc::clone(&enter);
            let r = Arc::clone(&release);
            pool.execute_job(move || {
                e.wait();
                r.wait();
            });
        }
        enter.wait();

        // Trigger fallback warmup while pool is blocked; job queues on pool while Live keeps
        // running passthrough for 3 ticks (60ms -> frames 20, 21, 22)!
        stream.prepare_fallback(&pool);
        for (offset, expected_pkt) in pkts[20..23].iter().enumerate() {
            let (mt, st) = stream.try_pull(&pool, true, &mut mix, 1.0, Some(&mut slot));
            assert!(matches!(st, MixStatus::Live));
            let MixType::Passthrough(n) = mt else {
                panic!("expected passthrough at offset {offset}")
            };
            assert_eq!(&slot[..n], expected_pkt.as_slice());
        }

        // Also pull once with opus_slot=None while pool is still blocked -> must return NotReady
        // WITHOUT corrupting packet 23 order or cold-decoding it.
        mix.clear();
        mix.render_reserved(Some(MONO_FRAME_SIZE));
        let (_, st_wait) = stream.try_pull(&pool, false, &mut mix, 1.0, None);
        assert!(matches!(st_wait, MixStatus::NotReady));

        // Release pool > 40ms later: warmed decoder MUST be accepted (NOT discarded!), aligned to
        // frame 23, and deliver frames 23..70 cleanly with zero duplicates, drops, or reordering.
        release.wait();
        while stream.is_fallback_staging(&pool) {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            stream.fallback_opus.is_some() || !stream.staged_pcm.is_empty(),
            "delayed warmed decoder must NOT be discarded"
        );

        for (idx, expected_ref) in ref_pcm.iter().enumerate().skip(23) {
            mix.clear();
            mix.render_reserved(Some(MONO_FRAME_SIZE));
            for plane in mix.planes_mut().planes() {
                plane.fill(0.0);
            }
            let (mt, st) = stream.try_pull(&pool, false, &mut mix, 1.0, None);
            assert!(
                matches!(st, MixStatus::Live),
                "frame {idx} must be Live after delayed warmup"
            );
            assert!(matches!(mt, MixType::MixedPcm(MONO_FRAME_SIZE)));
            let cand = extract_interleaved(&mix);
            let (snr, max_abs) = frame_snr_and_max_abs(expected_ref, &cand);
            if idx == 23 {
                println!("finding1 delayed-pool frame[23]: snr={snr:.2} dB max_abs={max_abs:.6}");
            }
            assert!(
                snr >= 60.0,
                "delayed handoff frame {idx} SNR too low: {snr:.2} dB"
            );
        }
        assert!(stream.shared.queue.lock().frames.is_empty());
    }

    #[test]
    fn repeated_pcm_opus_pcm_transitions_preserve_sequence_and_reuse_decoder() {
        let rt = Runtime::new().unwrap();
        let pool = BlockyTaskPool::new(rt.handle().clone());
        let (pkts, ref_pcm) = build_encoded_sine_stream(80);
        let mut stream = make_opus_frame_stream(&pkts, 128);

        let mut mix = AudioBuffer::new(
            MONO_FRAME_SIZE as u64,
            SignalSpec::new_with_layout(SAMPLE_RATE_RAW as u32, Layout::Stereo),
        );
        let mut slot = [0u8; VOICE_PACKET_MAX];

        // Segment schedule:
        // [0..16] PCM fallback (stream start) -> [16..32] Passthrough -> [32..48] PCM fallback
        // -> [48..64] Passthrough -> [64..80] PCM fallback.
        let mut idx = 0usize;
        while idx < 80 {
            let want_pass = (16..32).contains(&idx) || (48..64).contains(&idx);
            if !want_pass && (idx == 32 || idx == 64) {
                stream.prepare_fallback(&pool);
                while stream.is_fallback_staging(&pool) {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            mix.clear();
            mix.render_reserved(Some(MONO_FRAME_SIZE));
            for plane in mix.planes_mut().planes() {
                plane.fill(0.0);
            }
            let (mt, st) = stream.try_pull(
                &pool,
                want_pass,
                &mut mix,
                1.0,
                want_pass.then_some(&mut slot[..]),
            );
            assert!(matches!(st, MixStatus::Live));
            if want_pass {
                let MixType::Passthrough(n) = mt else {
                    panic!("expected passthrough at {idx}");
                };
                assert_eq!(&slot[..n], pkts[idx].as_slice(), "opus mismatch at {idx}");
                if idx == 16 || idx == 48 {
                    assert!(
                        stream.idle_fallback_opus.is_some(),
                        "fallback decoder should park cleanly in idle_fallback_opus at {idx}"
                    );
                }
            } else {
                assert!(matches!(mt, MixType::MixedPcm(MONO_FRAME_SIZE)));
                let cand = extract_interleaved(&mix);
                let (snr, max_abs) = frame_snr_and_max_abs(&ref_pcm[idx], &cand);
                if idx == 0 || idx == 32 || idx == 64 {
                    println!(
                        "finding1 repeated boundary frame[{idx}]: snr={snr:.2} dB max_abs={max_abs:.6}"
                    );
                }
                assert!(
                    snr >= 60.0,
                    "repeated transition frame {idx} SNR too low: {snr:.2} dB"
                );
            }
            idx += 1;
        }
        assert!(stream.shared.queue.lock().frames.is_empty());
    }
}
