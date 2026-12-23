use super::{
    frame_stream::FrameStream,
    state::{DecodeState, ReadyInput},
    util::copy_seek_to,
};

use crate::{
    driver::tasks::message::MixerInputResultMessage,
    input::{AudioStream, AudioStreamError, Compose, Input, LiveInput, Parsed},
    Config,
};
use flume::Sender;
use parking_lot::Mutex;
use rusty_pool::ThreadPool;
use std::{
    cmp::Ordering,
    collections::BinaryHeap,
    fmt,
    result::Result as StdResult,
    sync::Arc,
    time::{Duration, Instant},
};
use symphonia_core::{
    errors::{Error as SymphError, Result as SymphResult},
    formats::{SeekMode, SeekTo, SeekedTo},
    io::MediaSource,
};
use tokio::runtime::Handle;

pub struct SeekParams {
    pub seek_time: SeekTo,
    // Not all of symphonia's formats bother to return SeekErrorKind::ForwardOnly.
    // So, we need *this* flag.
    pub backseek_needed: bool,
    pub initial_passthrough: bool,
}

struct SourceJob {
    deadline: Instant,
    run: Box<dyn FnOnce() + Send>,
}

impl PartialEq for SourceJob {
    fn eq(&self, other: &Self) -> bool {
        self.deadline == other.deadline
    }
}
impl Eq for SourceJob {}
impl PartialOrd for SourceJob {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for SourceJob {
    fn cmp(&self, other: &Self) -> Ordering {
        other.deadline.cmp(&self.deadline)
    }
}

#[derive(Clone)]
pub struct BlockyTaskPool {
    pool: ThreadPool,
    cpu_pool: ThreadPool,
    source_jobs: Arc<Mutex<BinaryHeap<SourceJob>>>,
    handle: Handle,
}

impl fmt::Debug for BlockyTaskPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlockyTaskPool").finish_non_exhaustive()
    }
}

impl BlockyTaskPool {
    #[cfg(test)]
    pub fn new(handle: Handle) -> Self {
        let pool = ThreadPool::new(0, 64, Duration::from_secs(5));
        Self {
            cpu_pool: pool.clone(),
            source_jobs: Arc::default(),
            pool,
            handle,
        }
    }

    pub(crate) fn shared(handle: Handle) -> Self {
        let cores = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
        // Keep CPU-heavy source work near hardware concurrency, with a second worker even
        // on a single-core host so a waiting source cannot occupy the only worker.
        Self {
            pool: ThreadPool::new(0, cores.max(2), Duration::from_secs(5)),
            cpu_pool: ThreadPool::new(0, cores, Duration::from_secs(5)),
            source_jobs: Arc::default(),
            handle,
        }
    }

    pub(crate) fn with_handle(mut self, handle: Handle) -> Self {
        self.handle = handle;
        self
    }

    pub(crate) fn execute_cpu(&self, job: impl FnOnce() + Send + 'static) {
        self.cpu_pool.execute(job);
    }

    pub(crate) fn execute_source(&self, deadline: Instant, job: impl FnOnce() + Send + 'static) {
        self.source_jobs.lock().push(SourceJob {
            deadline,
            run: Box::new(job),
        });
        let jobs = Arc::clone(&self.source_jobs);
        self.pool.execute(move || {
            let job = jobs.lock().pop();
            if let Some(job) = job {
                (job.run)();
            }
        });
    }

    fn execute_input(
        &self,
        callback: Sender<MixerInputResultMessage>,
        job: impl FnOnce() + Send + 'static,
    ) {
        self.execute_source(Instant::now(), move || {
            if !callback.is_disconnected() {
                crate::input::with_read_cancellation(move || callback.is_disconnected(), job);
            }
        });
    }

    #[cfg(test)]
    pub fn execute_job<F: FnOnce() + Send + 'static>(&self, job: F) {
        self.pool.execute(job);
    }

    pub fn preload_parsed(
        &self,
        config: Arc<Config>,
        callback: Sender<MixerInputResultMessage>,
        parsed: Parsed,
        rec: Option<Box<dyn Compose>>,
        initial_passthrough: bool,
    ) {
        let pool_clone = self.clone();
        self.execute_input(callback.clone(), move || {
            if let Some(ready) =
                into_ready_input(&pool_clone, parsed, &config, initial_passthrough, &callback)
            {
                drop(callback.send(MixerInputResultMessage::Built(ready, rec)));
            }
        });
    }

    pub fn create(
        &self,
        callback: Sender<MixerInputResultMessage>,
        input: Input,
        seek_time: Option<SeekTo>,
        config: Arc<Config>,
        initial_passthrough: bool,
    ) {
        // Moves an Input from Lazy -> Live.
        // We either do this on this pool, or move it to the tokio executor as the source requires.
        // This takes a seek_time to pass on and execute *after* parsing (i.e., back-seek on
        // read-only stream).
        match input {
            Input::Lazy(mut lazy) => {
                let far_pool = self.clone();
                if lazy.should_create_async() {
                    let target_time = lazy
                        .supports_time_recreate()
                        .then(|| seek_time.as_ref().and_then(seek_to_duration))
                        .flatten();
                    self.handle.spawn(async move {
                        let out = match target_time {
                            Some(offset) => lazy.create_at_async(offset).await,
                            None => lazy.create_async().await,
                        };
                        far_pool.send_to_parse(
                            out,
                            lazy,
                            callback,
                            seek_time,
                            config,
                            initial_passthrough,
                        );
                    });
                } else {
                    self.execute_input(callback.clone(), move || {
                        let out = lazy.create();
                        far_pool.send_to_parse(
                            out,
                            lazy,
                            callback,
                            seek_time,
                            config,
                            initial_passthrough,
                        );
                    });
                }
            },
            Input::Live(live, maybe_create) => self.parse(
                config,
                callback,
                live,
                maybe_create,
                seek_time,
                initial_passthrough,
            ),
        }
    }

    pub fn send_to_parse(
        &self,
        create_res: StdResult<AudioStream<Box<dyn MediaSource>>, AudioStreamError>,
        rec: Box<dyn Compose>,
        callback: Sender<MixerInputResultMessage>,
        seek_time: Option<SeekTo>,
        config: Arc<Config>,
        initial_passthrough: bool,
    ) {
        match create_res {
            Ok(o) => {
                self.parse(
                    config,
                    callback,
                    LiveInput::Raw(o),
                    Some(rec),
                    seek_time,
                    initial_passthrough,
                );
            },
            Err(e) => {
                drop(callback.send(MixerInputResultMessage::CreateErr(e.into())));
            },
        }
    }

    pub fn parse(
        &self,
        config: Arc<Config>,
        callback: Sender<MixerInputResultMessage>,
        input: LiveInput,
        rec: Option<Box<dyn Compose>>,
        seek_time: Option<SeekTo>,
        initial_passthrough: bool,
    ) {
        let pool_clone = self.clone();

        self.execute_input(callback.clone(), move || {
            match input.promote(config.codec_registry, config.format_registry) {
                Ok(LiveInput::Parsed(parsed)) => match seek_time {
                    // If seek time is zero, then wipe it out.
                    // Some formats (MKV) make SeekTo(0) require a backseek to realign with the
                    // current page.
                    Some(seek_time) if !super::util::seek_to_is_zero(&seek_time) => {
                        pool_clone.seek(
                            callback,
                            parsed,
                            rec,
                            SeekParams {
                                seek_time,
                                backseek_needed: false,
                                initial_passthrough,
                            },
                            config,
                        );
                    },
                    _ => {
                        if let Some(ready) = into_ready_input(
                            &pool_clone,
                            parsed,
                            &config,
                            initial_passthrough,
                            &callback,
                        ) {
                            drop(callback.send(MixerInputResultMessage::Built(ready, rec)));
                        }
                    },
                },
                Ok(_) => unreachable!(),
                Err(e) => {
                    drop(callback.send(MixerInputResultMessage::ParseErr(e.into())));
                },
            }
        });
    }

    pub fn seek(
        &self,
        callback: Sender<MixerInputResultMessage>,
        mut input: Parsed,
        rec: Option<Box<dyn Compose>>,
        params: SeekParams,
        config: Arc<Config>,
    ) {
        let SeekParams {
            seek_time,
            backseek_needed,
            initial_passthrough,
        } = params;
        let pool_clone = self.clone();

        self.execute_input(callback.clone(), move || match rec {
            Some(rec) if (!input.supports_backseek) && backseek_needed => {
                pool_clone.create(
                    callback,
                    Input::Lazy(rec),
                    Some(seek_time),
                    config,
                    initial_passthrough,
                );
            },
            _ => {
                let use_packet_seek = !input.supports_backseek
                    && rec.as_ref().is_some_and(|r| r.supports_time_recreate());
                let seek_result = if use_packet_seek {
                    seek_forward_packets(&mut input, &seek_time)
                } else {
                    input
                        .format
                        .seek(SeekMode::Coarse, copy_seek_to(&seek_time))
                };
                input.decoder.reset();
                if let Some(ready) =
                    into_ready_input(&pool_clone, input, &config, initial_passthrough, &callback)
                {
                    drop(callback.send(MixerInputResultMessage::Seek(
                        ready,
                        rec,
                        seek_result.map_err(Arc::new),
                    )));
                }
            },
        });
    }
}

fn into_ready_input(
    pool: &BlockyTaskPool,
    parsed: Parsed,
    config: &Config,
    initial_passthrough: bool,
    callback: &Sender<MixerInputResultMessage>,
) -> Option<ReadyInput> {
    if config.async_frame_buffering {
        FrameStream::preload_from_parsed(
            pool,
            parsed,
            DecodeState::default(),
            config.frame_buffer_duration,
            config.mix_mode.channels(),
            initial_passthrough,
            || callback.is_disconnected(),
        )
        .map(|s| ReadyInput::Async(Box::new(s)))
    } else {
        Some(ReadyInput::Sync(Box::new(parsed)))
    }
}

fn seek_forward_packets(input: &mut Parsed, seek_time: &SeekTo) -> SymphResult<SeekedTo> {
    let track_id = input.track_id;
    let time_base = input
        .decoder
        .codec_params()
        .time_base
        .ok_or(SymphError::SeekError(
            symphonia_core::errors::SeekErrorKind::Unseekable,
        ))?;
    let required_ts = match *seek_time {
        SeekTo::Time { time, .. } => time_base.calc_timestamp(time),
        SeekTo::TimeStamp { ts, .. } => ts,
    };
    loop {
        match input.format.next_packet() {
            Ok(pkt) => {
                if pkt.track_id() == track_id && pkt.ts() >= required_ts {
                    return Ok(SeekedTo {
                        track_id,
                        required_ts,
                        actual_ts: pkt.ts(),
                    });
                }
            },
            Err(SymphError::IoError(err)) if err.kind() == std::io::ErrorKind::UnexpectedEof => {
                return Err(SymphError::SeekError(
                    symphonia_core::errors::SeekErrorKind::OutOfRange,
                ));
            },
            Err(err) => return Err(err),
        }
    }
}

fn seek_to_duration(seek_time: &SeekTo) -> Option<Duration> {
    match seek_time {
        SeekTo::Time { time, .. } if !super::util::seek_to_is_zero(seek_time) => {
            let secs = time.seconds as f64 + time.frac;
            (secs > 0.0 && secs.is_finite()).then(|| Duration::from_secs_f64(secs))
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    #[test]
    fn refills_with_earlier_deadlines_run_first() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let pool = BlockyTaskPool {
            pool: ThreadPool::new(0, 1, Duration::from_secs(5)),
            cpu_pool: ThreadPool::new(0, 1, Duration::from_secs(5)),
            source_jobs: Arc::default(),
            handle: runtime.handle().clone(),
        };
        let gate = Arc::new(Barrier::new(2));
        let worker = Arc::clone(&gate);
        pool.execute_job(move || {
            worker.wait();
        });
        let (tx, rx) = flume::bounded(3);
        let now = Instant::now();
        for n in [3u64, 1, 2] {
            let tx = tx.clone();
            pool.execute_source(now + Duration::from_secs(n), move || {
                tx.send(n).unwrap();
            });
        }
        gate.wait();
        assert_eq!(rx.recv_timeout(Duration::from_secs(1)).unwrap(), 1);
        assert_eq!(rx.recv_timeout(Duration::from_secs(1)).unwrap(), 2);
        assert_eq!(rx.recv_timeout(Duration::from_secs(1)).unwrap(), 3);
    }
}
