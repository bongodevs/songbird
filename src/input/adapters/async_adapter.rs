use crate::input::AudioStreamError;
use async_trait::async_trait;
use flume::{Receiver, RecvError, RecvTimeoutError, Sender, TryRecvError};
use futures::{future::Either, stream::FuturesUnordered, FutureExt, StreamExt};
use parking_lot::Mutex;
use ringbuf::{storage::Heap, traits::*, *};
use std::{
    cell::RefCell,
    io::{
        Error as IoError, ErrorKind as IoErrorKind, Read, Result as IoResult, Seek, SeekFrom, Write,
    },
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

const ADAPTER_WAIT_TIMEOUT: Duration = Duration::from_secs(15);

// Demuxing is synchronous. A worker can cancel its adapter wait without abandoning a partially
// consumed packet and reusing that demuxer afterward.
thread_local! {
    static READ_CANCELLED: RefCell<Option<Box<dyn Fn() -> bool>>> = const { RefCell::new(None) };
}

pub(crate) fn with_read_cancellation<R>(
    cancelled: impl Fn() -> bool + 'static,
    job: impl FnOnce() -> R,
) -> R {
    struct Restore(Option<Box<dyn Fn() -> bool>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            READ_CANCELLED.with(|current| current.replace(self.0.take()));
        }
    }
    let _restore =
        Restore(READ_CANCELLED.with(|current| current.replace(Some(Box::new(cancelled)))));
    job()
}

fn check_read_cancelled() -> IoResult<()> {
    if READ_CANCELLED.with(|cancelled| cancelled.borrow().as_ref().is_some_and(|check| check())) {
        return Err(IoError::new(
            IoErrorKind::ConnectionAborted,
            "audio input cancelled",
        ));
    }
    Ok(())
}

use symphonia_core::io::MediaSource;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncSeek, AsyncSeekExt},
    sync::Notify,
};

struct AsyncAdapterSink {
    bytes_in: HeapProd<u8>,
    req_rx: Receiver<AdapterRequest>,
    resp_tx: Sender<AdapterResponse>,
    stream: Box<dyn AsyncMediaSource>,
    notify_rx: Arc<Notify>,
}

impl AsyncAdapterSink {
    async fn launch(mut self) {
        let mut inner_buf = vec![0u8; 32 * 1024].into_boxed_slice();
        let mut read_region = 0..0;
        let mut hit_end = false;
        let mut blocked = false;
        let mut pause_buf_moves = false;
        let mut seek_res = None;
        let mut seen_bytes = 0;

        loop {
            // if read_region is empty, refill from src.
            //  if that read is zero, tell other half.
            // if WouldBlock, block on msg acquire,
            // else non_block msg acquire.

            let mut pending_msg = None;

            if !pause_buf_moves {
                if !hit_end && read_region.is_empty() {
                    let read_res = tokio::select! {
                        biased;
                        msg = self.req_rx.recv_async() => match msg {
                            Ok(a) => {
                                pending_msg = Some(a);
                                None
                            },
                            Err(_) => break,
                        },
                        res = self.stream.read(&mut inner_buf) => Some(res),
                    };

                    if let Some(res) = read_res {
                        if let Ok(n) = res {
                            read_region = 0..n;
                            if n == 0 {
                                drop(self.resp_tx.send_async(AdapterResponse::ReadZero).await);
                                hit_end = true;
                            }
                            seen_bytes += n as u64;
                        } else {
                            match self.stream.try_resume(seen_bytes).await {
                                Ok(s) => {
                                    self.stream = s;
                                },
                                Err(_e) => break,
                            }
                        }
                    }
                }

                while !read_region.is_empty() && !blocked && pending_msg.is_none() {
                    if let Ok(n_moved) = self
                        .bytes_in
                        .write(&inner_buf[read_region.start..read_region.end])
                    {
                        read_region.start += n_moved;
                        drop(self.resp_tx.send_async(AdapterResponse::ReadOccurred).await);
                    } else {
                        blocked = true;
                    }
                }
            }

            let msg = if let Some(msg) = pending_msg {
                msg
            } else if pause_buf_moves {
                match self.req_rx.recv_async().await {
                    Ok(a) => a,
                    Err(_) => break,
                }
            } else if blocked || hit_end {
                let mut fs = FuturesUnordered::new();
                fs.push(Either::Left(self.req_rx.recv_async()));
                fs.push(Either::Right(self.notify_rx.notified().map(|()| {
                    let o: Result<AdapterRequest, RecvError> = Ok(AdapterRequest::Wake);
                    o
                })));

                match fs.next().await {
                    Some(Ok(a)) => a,
                    _ => break,
                }
            } else {
                match self.req_rx.try_recv() {
                    Ok(a) => a,
                    Err(TryRecvError::Empty) => continue,
                    _ => break,
                }
            };

            match msg {
                AdapterRequest::Wake => blocked = false,
                AdapterRequest::ByteLen => {
                    drop(
                        self.resp_tx
                            .send_async(AdapterResponse::ByteLen(self.stream.byte_len().await))
                            .await,
                    );
                },
                AdapterRequest::Seek(pos) => {
                    pause_buf_moves = true;
                    read_region = 0..0;
                    drop(self.resp_tx.send_async(AdapterResponse::SeekClear).await);
                    let res = self.stream.seek(pos).await;
                    if let Ok(new_pos) = res {
                        hit_end = false;
                        blocked = false;
                        seen_bytes = new_pos;
                    }
                    seek_res = Some(res);
                },
                AdapterRequest::SeekCleared => {
                    if let Some(res) = seek_res.take() {
                        drop(
                            self.resp_tx
                                .send_async(AdapterResponse::SeekResult(res))
                                .await,
                        );
                    }
                    pause_buf_moves = false;
                },
            }
        }
    }
}

/// An adapter for converting an async media source into a synchronous one
/// usable by symphonia.
///
/// This adapter takes a source implementing `AsyncRead`, and allows the receive side to
/// pass along seek requests needed. This allows for passing bytes from exclusively `AsyncRead`
/// streams (e.g., hyper HTTP sessions) to Songbird.
pub struct AsyncAdapterStream {
    // Note: this mutex is here to appease symphonia's Send + Sync bound.
    // Only one thread should own and pull from this stream, so in practice
    // there is no contention.
    bytes_out: Mutex<HeapCons<u8>>,
    can_seek: bool,
    consumer_pos: u64,
    // Note: these are Atomic just to work around the need for
    // check_messages to take &self rather than &mut.
    finalised: AtomicBool,
    bytes_known_present: AtomicBool,
    req_tx: Sender<AdapterRequest>,
    resp_rx: Receiver<AdapterResponse>,
    notify_tx: Arc<Notify>,
}

impl AsyncAdapterStream {
    /// Wrap and pull from an async file stream, with an intermediate ring-buffer of size `buf_len`
    /// between the async and sync halves.
    #[must_use]
    pub fn new(stream: Box<dyn AsyncMediaSource>, buf_len: usize) -> AsyncAdapterStream {
        let (bytes_in, bytes_out) = SharedRb::<Heap<_>>::new(buf_len).split();
        let bytes_out = bytes_out.into();
        let (resp_tx, resp_rx) = flume::unbounded();
        let (req_tx, req_rx) = flume::unbounded();
        let can_seek = stream.is_seekable();
        let notify_rx = Arc::new(Notify::new());
        let notify_tx = notify_rx.clone();

        let sink = AsyncAdapterSink {
            bytes_in,
            req_rx,
            resp_tx,
            stream,
            notify_rx,
        };
        let stream = AsyncAdapterStream {
            bytes_out,
            can_seek,
            consumer_pos: 0,
            finalised: false.into(),
            bytes_known_present: false.into(),
            req_tx,
            resp_rx,
            notify_tx,
        };

        tokio::spawn(async move {
            Box::pin(sink.launch()).await;
        });

        stream
    }

    fn handle_messages(&self, op: Operation) -> IoResult<Option<AdapterResponse>> {
        self.handle_messages_with_timeout(op, ADAPTER_WAIT_TIMEOUT)
    }

    fn handle_messages_with_timeout(
        &self,
        op: Operation,
        timeout: Duration,
    ) -> IoResult<Option<AdapterResponse>> {
        let cancellation_enabled = READ_CANCELLED.with(|cancelled| cancelled.borrow().is_some());
        loop {
            check_read_cancelled()?;
            let msg = if op.will_block() {
                let start = Instant::now();
                loop {
                    let remaining = timeout.saturating_sub(start.elapsed());
                    let wait = if cancellation_enabled {
                        remaining.min(Duration::from_millis(25))
                    } else {
                        remaining
                    };
                    match self.resp_rx.recv_timeout(wait) {
                        Ok(m) => break Some(m),
                        Err(RecvTimeoutError::Disconnected) => break None,
                        Err(RecvTimeoutError::Timeout) => {
                            check_read_cancelled()?;
                            if start.elapsed() >= timeout {
                                return Err(IoError::new(
                                    IoErrorKind::TimedOut,
                                    "async media source timed out waiting for data",
                                ));
                            }
                        },
                    }
                }
            } else {
                self.resp_rx.try_recv().ok()
            };

            let Some(msg) = msg else { break Ok(None) };

            // state changes
            match &msg {
                AdapterResponse::ReadZero => {
                    self.finalised.store(true, Ordering::Relaxed);
                },
                AdapterResponse::ReadOccurred => {
                    self.bytes_known_present.store(true, Ordering::Relaxed);
                },
                _ => {},
            }

            if op.expected_msg(&msg) {
                break Ok(Some(msg));
            }
        }
    }

    fn is_dropped_and_clear(&self) -> bool {
        self.resp_rx.is_empty() && self.resp_rx.is_disconnected()
    }

    fn check_dropped(&self) -> IoResult<()> {
        if self.is_dropped_and_clear() {
            Err(IoError::new(
                IoErrorKind::UnexpectedEof,
                "Async half was dropped.",
            ))
        } else {
            Ok(())
        }
    }
}

impl Read for AsyncAdapterStream {
    fn read(&mut self, buf: &mut [u8]) -> IoResult<usize> {
        loop {
            let block = !(self.bytes_known_present.load(Ordering::Relaxed)
                || self.finalised.load(Ordering::Relaxed));
            self.handle_messages(Operation::Read { block })?;

            let read_result = {
                let mut rb = self.bytes_out.lock();
                rb.read(buf)
            };
            match read_result {
                Ok(n) => {
                    self.consumer_pos += n as u64;
                    self.notify_tx.notify_one();
                    return Ok(n);
                },
                Err(e) if e.kind() == IoErrorKind::WouldBlock => {
                    // receive side must ABSOLUTELY be unblocked here.
                    self.notify_tx.notify_one();
                    if self.finalised.load(Ordering::Relaxed) {
                        return Ok(0);
                    }
                    self.bytes_known_present.store(false, Ordering::Relaxed);
                    self.check_dropped()?;
                },
                a => {
                    println!("Misc err {a:?}");
                    return a;
                },
            }
        }
    }
}

impl Seek for AsyncAdapterStream {
    fn seek(&mut self, pos: SeekFrom) -> IoResult<u64> {
        if !self.can_seek {
            return Err(IoError::new(
                IoErrorKind::Unsupported,
                "Async half does not support seek operations.",
            ));
        }

        self.check_dropped()?;

        let target_pos = match pos {
            SeekFrom::Start(target) => Some(target),
            SeekFrom::Current(delta) => {
                let target = i128::from(self.consumer_pos) + i128::from(delta);
                Some(u64::try_from(target).map_err(|_| {
                    IoError::new(IoErrorKind::InvalidInput, "seek before start of stream")
                })?)
            },
            SeekFrom::End(_) => None,
        };
        if let Some(target) = target_pos {
            if target == self.consumer_pos {
                return Ok(target);
            }
            if target > self.consumer_pos {
                if let Ok(skip_len) = usize::try_from(target - self.consumer_pos) {
                    let mut rb = self.bytes_out.lock();
                    if skip_len <= rb.occupied_len() {
                        rb.skip(skip_len);
                        self.consumer_pos = target;
                        self.notify_tx.notify_one();
                        return Ok(target);
                    }
                }
            }
        }
        let resolved_pos = target_pos.map_or(pos, SeekFrom::Start);

        _ = self.req_tx.send(AdapterRequest::Seek(resolved_pos));

        // wait for async to tell us that it has stopped writing,
        // then clear buf and allow async to write again.
        self.finalised.store(false, Ordering::Relaxed);
        self.bytes_known_present.store(false, Ordering::Relaxed);
        match self.handle_messages(Operation::Seek)? {
            Some(AdapterResponse::SeekClear) => {},
            None => self.check_dropped().map(|()| unreachable!())?,
            _ => unreachable!(),
        }

        let mut rb = self.bytes_out.lock();
        let cap = rb.capacity();
        rb.skip(cap.into());
        self.bytes_known_present.store(false, Ordering::Relaxed);
        self.finalised.store(false, Ordering::Relaxed);

        _ = self.req_tx.send(AdapterRequest::SeekCleared);

        match self.handle_messages(Operation::Seek)? {
            Some(AdapterResponse::SeekResult(a)) => {
                if let Ok(new_pos) = a {
                    self.consumer_pos = new_pos;
                }
                a
            },
            None => self.check_dropped().map(|()| unreachable!()),
            _ => unreachable!(),
        }
    }
}

impl MediaSource for AsyncAdapterStream {
    fn is_seekable(&self) -> bool {
        self.can_seek
    }

    fn byte_len(&self) -> Option<u64> {
        self.check_dropped().ok()?;

        _ = self.req_tx.send(AdapterRequest::ByteLen);

        match self.handle_messages(Operation::Len).ok().flatten() {
            Some(AdapterResponse::ByteLen(a)) => a,
            None => self.check_dropped().ok().map(|()| unreachable!()),
            _ => unreachable!(),
        }
    }
}

enum AdapterRequest {
    Wake,
    Seek(SeekFrom),
    SeekCleared,
    ByteLen,
}

enum AdapterResponse {
    SeekResult(IoResult<u64>),
    SeekClear,
    ByteLen(Option<u64>),
    ReadZero,
    ReadOccurred,
}

#[derive(Copy, Clone)]
enum Operation {
    Read { block: bool },
    Seek,
    Len,
}

impl Operation {
    fn will_block(self) -> bool {
        match self {
            Self::Read { block } => block,
            _ => true,
        }
    }

    fn expected_msg(self, msg: &AdapterResponse) -> bool {
        match self {
            Self::Read { .. } => matches!(
                msg,
                AdapterResponse::ReadOccurred | AdapterResponse::ReadZero
            ),
            Self::Seek => matches!(
                msg,
                AdapterResponse::SeekResult(_) | AdapterResponse::SeekClear
            ),
            Self::Len => matches!(msg, AdapterResponse::ByteLen(_)),
        }
    }
}

/// An async port of symphonia's [`MediaSource`].
///
/// Streams which are not seekable should implement `AsyncSeek` such that all operations
/// fail with `Unsupported`, and implement `fn is_seekable(&self) -> { false }`.
///
/// [`MediaSource`]: MediaSource
#[async_trait]
pub trait AsyncMediaSource: AsyncRead + AsyncSeek + Send + Sync + Unpin {
    /// Returns if the source is seekable. This may be an expensive operation.
    fn is_seekable(&self) -> bool;

    /// Returns the length in bytes, if available. This may be an expensive operation.
    async fn byte_len(&self) -> Option<u64>;

    /// Tries to recreate this stream in event of an error, resuming from the given offset.
    async fn try_resume(
        &mut self,
        _offset: u64,
    ) -> Result<Box<dyn AsyncMediaSource>, AudioStreamError> {
        Err(AudioStreamError::Unsupported)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancellation_interrupts_a_stalled_adapter_wait() {
        let (_bytes_in, bytes_out) = SharedRb::<Heap<u8>>::new(64).split();
        let (req_tx, _req_rx) = flume::unbounded();
        let (_resp_tx, resp_rx) = flume::unbounded();
        let stream = AsyncAdapterStream {
            bytes_out: Mutex::new(bytes_out),
            can_seek: false,
            consumer_pos: 0,
            finalised: AtomicBool::new(false),
            bytes_known_present: AtomicBool::new(false),
            req_tx,
            resp_rx,
            notify_tx: Arc::new(Notify::new()),
        };
        let cancelled = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&cancelled);
        let cancel = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(30));
            flag.store(true, Ordering::Release);
        });
        let start = Instant::now();
        let err = with_read_cancellation(
            move || cancelled.load(Ordering::Acquire),
            || stream.handle_messages(Operation::Read { block: true }),
        )
        .err()
        .unwrap();
        assert_eq!(err.kind(), IoErrorKind::ConnectionAborted);
        assert!(start.elapsed() < Duration::from_secs(1));
        cancel.join().unwrap();
    }

    #[test]
    fn stalled_adapter_wait_times_out_instead_of_hanging() {
        let (_bytes_in, bytes_out) = SharedRb::<Heap<u8>>::new(64).split();
        let (req_tx, _req_rx) = flume::unbounded();
        let (_resp_tx, resp_rx) = flume::unbounded();
        let stream = AsyncAdapterStream {
            bytes_out: Mutex::new(bytes_out),
            can_seek: false,
            consumer_pos: 0,
            finalised: AtomicBool::new(false),
            bytes_known_present: AtomicBool::new(false),
            req_tx,
            resp_rx,
            notify_tx: Arc::new(Notify::new()),
        };

        let err = stream
            .handle_messages_with_timeout(
                Operation::Read { block: true },
                Duration::from_millis(20),
            )
            .err()
            .expect("stalled async source must return TimedOut");
        assert_eq!(err.kind(), IoErrorKind::TimedOut);
    }
}
