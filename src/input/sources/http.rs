mod egress;

use crate::input::{
    AsyncAdapterStream, AsyncMediaSource, AudioStream, AudioStreamError, Compose, Input,
};
use async_trait::async_trait;
pub use egress::HttpEgressPolicy;
use futures::TryStreamExt;
use parking_lot::Mutex;
use pin_project::pin_project;
use reqwest::{
    header::{
        HeaderMap, HeaderName, HeaderValue, ACCEPT_RANGES, CONTENT_LENGTH, CONTENT_RANGE, ETAG,
        IF_RANGE, LAST_MODIFIED, RANGE, RETRY_AFTER,
    },
    Client, StatusCode,
};
use std::{
    future::Future,
    io::{Error as IoError, ErrorKind as IoErrorKind, Result as IoResult, SeekFrom},
    pin::Pin,
    sync::Arc,
    task::{ready, Context, Poll},
    time::Duration,
};
use symphonia_core::io::MediaSource;
use tokio::io::{AsyncRead, AsyncSeek, ReadBuf};
use tokio_util::io::StreamReader;

/// Shared HTTP client wrapper for [`HttpRequest`].
#[derive(Clone, Debug, Default)]
pub struct HttpClient(Client, Option<Arc<egress::Routes>>);

impl HttpClient {
    /// Builds a shared HTTP client using `timeout` for connect and a bounded read idle timeout.
    pub fn with_timeout(timeout: Duration) -> Result<Self, AudioStreamError> {
        Self::builder(timeout)
            .build()
            .map(|client| Self(client, None))
            .map_err(|e| AudioStreamError::Fail(Box::new(e)))
    }

    fn builder(timeout: Duration) -> reqwest::ClientBuilder {
        Client::builder()
            .connect_timeout(timeout)
            .read_timeout(timeout.max(Duration::from_secs(15)))
    }
}

/// A lazily instantiated HTTP request.
#[derive(Clone, Debug)]
pub struct HttpRequest {
    /// A reqwest client instance used to send the HTTP GET request.
    pub client: Client,
    /// The target URL of the required resource.
    pub request: String,
    /// HTTP header fields to add to any created requests.
    pub headers: HeaderMap,
    /// Content length, used as an upper bound in range requests if known.
    ///
    /// This is only needed for certain domains who expect to see a value like
    /// `range: bytes=0-1023` instead of the simpler `range: bytes=0-` (such as
    /// Youtube).
    pub content_length: Option<u64>,
    routes: Option<Arc<egress::Routes>>,
}

impl HttpRequest {
    #[must_use]
    /// Create a lazy HTTP request.
    pub fn new(client: Client, request: String) -> Self {
        Self::new_with_headers(client, request, HeaderMap::default())
    }

    #[must_use]
    /// Create a lazy HTTP request.
    pub fn new_with_headers(client: Client, request: String, headers: HeaderMap) -> Self {
        HttpRequest {
            client,
            request,
            headers,
            content_length: None,
            routes: None,
        }
    }

    #[must_use]
    /// Create a lazy HTTP request from a shared [`HttpClient`] and string header pairs.
    pub fn with_client_headers<I, K, V>(client: &HttpClient, request: String, headers: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: AsRef<str>,
    {
        let mut map = HeaderMap::new();
        for (name, value) in headers {
            if let (Ok(k), Ok(v)) = (
                HeaderName::from_bytes(name.as_ref().as_bytes()),
                HeaderValue::from_str(value.as_ref()),
            ) {
                map.insert(k, v);
            }
        }
        let mut request = Self::new_with_headers(client.0.clone(), request, map);
        request.routes.clone_from(&client.1);
        request
    }

    async fn create_stream(
        &self,
        offset: Option<u64>,
        previous_len: Option<u64>,
    ) -> Result<HttpStream, AudioStreamError> {
        let mut resp = if let Some(routes) = &self.routes {
            let url = reqwest::Url::parse(&self.request)
                .map_err(|err| AudioStreamError::Fail(Box::new(err)))?;
            routes
                .select(&url)
                .map_err(|err| AudioStreamError::Fail(Box::new(err)))?
                .get(url)
        } else {
            self.client.get(&self.request)
        }
        .headers(self.headers.clone());

        match (offset, self.content_length) {
            (Some(offset), None) => {
                resp = resp.header(RANGE, format!("bytes={offset}-"));
            },
            (offset, Some(max)) => {
                resp = resp.header(
                    RANGE,
                    format!("bytes={}-{}", offset.unwrap_or(0), max.saturating_sub(1)),
                );
            },
            _ => {},
        }

        let resp = resp.send().await.map_err(|e| {
            let err = if self.routes.is_some() {
                e.without_url()
            } else {
                e
            };
            AudioStreamError::Fail(Box::new(err))
        })?;

        let status = resp.status();
        if !status.is_success() {
            let msg: Box<dyn std::error::Error + Send + Sync + 'static> =
                format!("failed with http status code: {status}").into();
            return Err(AudioStreamError::Fail(msg));
        }

        let requested_offset = offset.unwrap_or(0);
        let prior = self.headers.get(IF_RANGE);
        if (requested_offset > 0 || (offset.is_some() && prior.is_some()))
            && status != StatusCode::PARTIAL_CONTENT
        {
            tracing::warn!(offset = requested_offset, "HTTP media range ignored");
            let msg: Box<dyn std::error::Error + Send + Sync + 'static> =
                "server ignored byte-range seek request".into();
            return Err(AudioStreamError::Fail(msg));
        }

        if let Some(t) = resp.headers().get(RETRY_AFTER) {
            t.to_str()
                .map_err(|_| {
                    let msg: Box<dyn std::error::Error + Send + Sync + 'static> =
                        "Retry-after field contained non-ASCII data.".into();
                    AudioStreamError::Fail(msg)
                })
                .and_then(|str_text| {
                    str_text.parse().map_err(|_| {
                        let msg: Box<dyn std::error::Error + Send + Sync + 'static> =
                            "Retry-after field was non-numeric.".into();
                        AudioStreamError::Fail(msg)
                    })
                })
                .and_then(|t| Err(AudioStreamError::RetryIn(Duration::from_secs(t))))
        } else {
            let headers = resp.headers();

            let (len, end) = response_bounds(status, headers, requested_offset, previous_len)?;
            let validator = headers
                .get(ETAG)
                .filter(|tag| tag.as_bytes().starts_with(b"\""))
                .or_else(|| headers.get(LAST_MODIFIED));
            if previous_len.zip(len).is_some_and(|(old, new)| old != new)
                || end
                    .zip(previous_len.or(self.content_length))
                    .is_some_and(|(end, max)| end > max)
                || prior.is_some_and(|old| {
                    let name = if old.as_bytes().starts_with(b"\"") {
                        ETAG
                    } else {
                        LAST_MODIFIED
                    };
                    headers.get(name).is_some_and(|new| old != new)
                })
            {
                tracing::warn!(
                    offset = requested_offset,
                    ?previous_len,
                    ?len,
                    "HTTP media representation changed"
                );
                return Err(AudioStreamError::Fail(
                    "HTTP media representation changed".into(),
                ));
            }

            let accepts_ranges = status == StatusCode::PARTIAL_CONTENT
                || headers
                    .get(ACCEPT_RANGES)
                    .and_then(|a| a.to_str().ok())
                    .is_some_and(|a| a.eq_ignore_ascii_case("bytes"));
            let resume = accepts_ranges.then(|| {
                let mut request = self.clone();
                if let Some(value) = validator {
                    request.headers.insert(IF_RANGE, value.clone());
                }
                request
            });

            let stream = Box::new(StreamReader::new(
                resp.bytes_stream()
                    .map_err(|err| IoError::other(err.without_url())),
            ));

            Ok(HttpStream {
                stream,
                len,
                pos: requested_offset,
                end,
                retried_at: None,
                resume,
                seek: Mutex::new(StreamSeekState::Idle),
            })
        }
    }
}

fn response_bounds(
    status: StatusCode,
    headers: &HeaderMap,
    requested_offset: u64,
    previous_len: Option<u64>,
) -> Result<(Option<u64>, Option<u64>), AudioStreamError> {
    let content_length = headers
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok());
    let (len, end) = if status == StatusCode::PARTIAL_CONTENT {
        let (end, total) = headers
            .get(CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .and_then(|header| checked_range(header, requested_offset, content_length))
            .ok_or_else(|| {
                tracing::warn!(
                    offset = requested_offset,
                    ?content_length,
                    "invalid HTTP media range"
                );
                AudioStreamError::Fail("missing or inconsistent HTTP media range".into())
            })?;
        (total.or(previous_len), Some(end))
    } else {
        (content_length, None)
    };
    Ok((len, end))
}

// The end stored by the reader is exclusive.
fn checked_range(
    header: &str,
    offset: u64,
    content_length: Option<u64>,
) -> Option<(u64, Option<u64>)> {
    let (unit, rest) = header.split_once(' ')?;
    let (span, total) = rest.split_once('/')?;
    let (start, end) = span.split_once('-')?;
    let end = end.parse::<u64>().ok()?.checked_add(1)?;
    let total = if total == "*" {
        None
    } else {
        Some(total.parse::<u64>().ok()?)
    };
    if !unit.eq_ignore_ascii_case("bytes")
        || start.parse::<u64>().ok()? != offset
        || end <= offset
        || total.is_some_and(|size| end > size)
        || content_length.is_some_and(|size| size != end - offset)
    {
        return None;
    }
    Some((end, total))
}

/// Small enough to finish well within the adapter's 15 s wait on a slow CDN.
const MAX_SEQUENTIAL_SKIP: u64 = 512 * 1024;
const SKIP_CHUNK: usize = 16 * 1024;

fn ranged_seek(req: HttpRequest, target: u64, len: Option<u64>) -> StreamSeekState {
    StreamSeekState::Pending {
        target,
        fut: Box::pin(async move { req.create_stream(Some(target), len).await }),
    }
}

enum StreamSeekState {
    Idle,
    Ready(IoResult<u64>),
    Eof(u64),
    Skipping {
        target: u64,
        scratch: Box<[u8]>,
    },
    Pending {
        target: u64,
        fut: Pin<Box<dyn Future<Output = Result<HttpStream, AudioStreamError>> + Send>>,
    },
}

#[pin_project]
struct HttpStream {
    #[pin]
    stream: Box<dyn AsyncRead + Send + Sync + Unpin>,
    len: Option<u64>,
    pos: u64,
    end: Option<u64>,
    retried_at: Option<u64>,
    resume: Option<HttpRequest>,
    seek: Mutex<StreamSeekState>,
}

impl AsyncRead for HttpStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<IoResult<()>> {
        let this = self.project();
        let before = buf.filled().len();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        ready!(AsyncRead::poll_read(this.stream, cx, buf))?;
        let n = (buf.filled().len() - before) as u64;
        if let Some(end) = *this.end {
            let remaining = end.saturating_sub(*this.pos);
            if n > remaining || (n == 0 && remaining > 0) {
                buf.set_filled(before);
                tracing::warn!(
                    offset = *this.pos,
                    end,
                    "HTTP media body disagrees with range"
                );
                return Poll::Ready(Err(IoError::new(
                    IoErrorKind::InvalidData,
                    "HTTP media range length mismatch",
                )));
            }
        }
        *this.pos += n;
        Poll::Ready(Ok(()))
    }
}

impl AsyncSeek for HttpStream {
    fn start_seek(self: Pin<&mut Self>, position: SeekFrom) -> IoResult<()> {
        let target: i128 = match position {
            SeekFrom::Start(n) => i128::from(n),
            SeekFrom::Current(d) => i128::from(self.pos) + i128::from(d),
            SeekFrom::End(d) => {
                let Some(total) = self.len else {
                    return Err(IoErrorKind::Unsupported.into());
                };
                i128::from(total) + i128::from(d)
            },
        };
        if target < 0 {
            return Err(IoError::new(
                IoErrorKind::InvalidInput,
                "cannot seek before start of HTTP stream",
            ));
        }
        let target = u64::try_from(target)
            .map_err(|_| IoError::new(IoErrorKind::InvalidInput, "HTTP seek offset overflow"))?;

        if target == self.pos {
            *self.seek.lock() = StreamSeekState::Ready(Ok(target));
            return Ok(());
        }

        if let Some(total) = self.len {
            if target >= total {
                *self.seek.lock() = StreamSeekState::Eof(total);
                return Ok(());
            }
        }

        let Some(req) = self.resume.clone() else {
            return Err(IoErrorKind::Unsupported.into());
        };
        // Demuxers such as MP4 hop forward between chunks. Reading past a short gap is
        // cheaper than a new ranged request, and cannot fail the way a new request can.
        let skip = target > self.pos && target - self.pos <= MAX_SEQUENTIAL_SKIP;
        *self.seek.lock() = if skip {
            StreamSeekState::Skipping {
                target,
                scratch: vec![0; SKIP_CHUNK].into_boxed_slice(),
            }
        } else {
            ranged_seek(req, target, self.len)
        };
        Ok(())
    }

    fn poll_complete(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<IoResult<u64>> {
        let mut state = std::mem::replace(&mut *self.seek.lock(), StreamSeekState::Idle);
        if let StreamSeekState::Skipping { target, scratch } = &mut state {
            let target = *target;
            while self.pos < target {
                let want = usize::try_from(target - self.pos)
                    .map_or(scratch.len(), |n| n.min(scratch.len()));
                let mut buf = ReadBuf::new(&mut scratch[..want]);
                // Through `poll_read`, so that the range length stays checked.
                match self.as_mut().poll_read(cx, &mut buf) {
                    Poll::Pending => {
                        *self.seek.lock() = state;
                        return Poll::Pending;
                    },
                    Poll::Ready(Ok(())) if !buf.filled().is_empty() => {},
                    // The response broke or ended early: ask for the range instead.
                    Poll::Ready(_) => break,
                }
            }
            if self.pos >= target {
                return Poll::Ready(Ok(target));
            }
            let Some(req) = self.resume.clone() else {
                return Poll::Ready(Err(IoErrorKind::UnexpectedEof.into()));
            };
            state = ranged_seek(req, target, self.len);
        }

        match state {
            StreamSeekState::Idle => Poll::Ready(Ok(self.pos)),
            StreamSeekState::Skipping { .. } => unreachable!("handled above"),
            StreamSeekState::Ready(res) => Poll::Ready(res),
            StreamSeekState::Eof(total) => {
                self.stream = Box::new(tokio::io::empty());
                self.end = None;
                self.pos = total;
                Poll::Ready(Ok(total))
            },
            StreamSeekState::Pending { target, mut fut } => match fut.as_mut().poll(cx) {
                Poll::Pending => {
                    *self.seek.lock() = StreamSeekState::Pending { target, fut };
                    Poll::Pending
                },
                Poll::Ready(Ok(next)) => {
                    self.set(next);
                    Poll::Ready(Ok(target))
                },
                Poll::Ready(Err(err)) => Poll::Ready(Err(IoError::other(err))),
            },
        }
    }
}

#[async_trait]
impl AsyncMediaSource for HttpStream {
    fn is_seekable(&self) -> bool {
        self.resume.is_some()
    }

    async fn byte_len(&self) -> Option<u64> {
        self.len
    }

    async fn try_resume(
        &mut self,
        offset: u64,
    ) -> Result<Box<dyn AsyncMediaSource>, AudioStreamError> {
        if self.retried_at == Some(offset) {
            tracing::warn!(offset, "HTTP media resume made no progress");
            return Err(AudioStreamError::Fail(
                "HTTP media resume made no progress".into(),
            ));
        }
        if let Some(resume) = &self.resume {
            let mut next = resume.create_stream(Some(offset), self.len).await?;
            next.retried_at = Some(offset);
            Ok(Box::new(next))
        } else {
            Err(AudioStreamError::Unsupported)
        }
    }
}

#[async_trait]
impl Compose for HttpRequest {
    fn create(&mut self) -> Result<AudioStream<Box<dyn MediaSource>>, AudioStreamError> {
        Err(AudioStreamError::Unsupported)
    }

    async fn create_async(
        &mut self,
    ) -> Result<AudioStream<Box<dyn MediaSource>>, AudioStreamError> {
        self.create_stream(None, None).await.map(|input| {
            let stream = AsyncAdapterStream::new(Box::new(input), 256 * 1024);

            AudioStream {
                input: Box::new(stream) as Box<dyn MediaSource>,
            }
        })
    }

    fn should_create_async(&self) -> bool {
        true
    }
}

impl From<HttpRequest> for Input {
    fn from(val: HttpRequest) -> Self {
        Input::Lazy(Box::new(val))
    }
}

#[cfg(test)]
mod tests;
