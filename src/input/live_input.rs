use std::{
    io::{Error as IoError, ErrorKind as IoErrorKind, Read, Result as IoResult, Seek, SeekFrom},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, PoisonError,
    },
};

use super::{AudioStream, Metadata, MetadataError, Parsed};

use symphonia_core::{
    codecs::{CodecRegistry, DecoderOptions},
    errors::Error as SymphError,
    formats::FormatOptions,
    io::{MediaSource, MediaSourceStream, MediaSourceStreamOptions},
    meta::MetadataOptions,
    probe::{Hint, Probe},
};

/// An initialised audio source.
///
/// This type's variants reflect files at different stages of readiness for use by
/// symphonia. [`Parsed`] file streams are ready for playback.
///
/// [`Parsed`]: Self::Parsed
pub enum LiveInput {
    /// An unread, raw file stream.
    Raw(AudioStream<Box<dyn MediaSource>>),
    /// An unread file which has been wrapped with a large read-ahead buffer.
    Wrapped(AudioStream<MediaSourceStream>),
    /// An audio file which has had its headers parsed and decoder state built.
    Parsed(Parsed),
}

struct SharedProbeInner {
    inner: Mutex<Box<dyn MediaSource>>,
    allow_seek: AtomicBool,
    actual_seekable: bool,
}

/// Temporarily disables `is_seekable()` during MP4 probing so Symphonia 0.5's
/// `IsoMp4Reader::try_new` stops at the first `moof`/`mdat` instead of scanning
/// every fragment to EOF over sequential HTTP Range requests, then re-enables
/// full seeking for playback. Retries with seeking enabled if `moov` is at EOF.
struct ProbeSource {
    shared: Arc<SharedProbeInner>,
    prefix: [u8; 12],
    prefix_len: usize,
    pos: usize,
    inner_advanced: bool,
}

impl ProbeSource {
    fn from_source(mut inner: Box<dyn MediaSource>) -> IoResult<(Self, bool)> {
        let actual_seekable = inner.is_seekable();
        let mut prefix = [0u8; 12];
        let mut prefix_len = 0usize;
        while prefix_len < prefix.len() {
            match inner.read(&mut prefix[prefix_len..]) {
                Ok(0) => break,
                Ok(n) => prefix_len += n,
                Err(e) if e.kind() == IoErrorKind::Interrupted => {},
                Err(e) => return Err(e),
            }
        }
        let is_mp4 = prefix_len >= 8 && &prefix[4..8] == b"ftyp";
        let shared = Arc::new(SharedProbeInner {
            inner: Mutex::new(inner),
            allow_seek: AtomicBool::new(!is_mp4),
            actual_seekable,
        });
        let source = Self {
            shared,
            prefix,
            prefix_len,
            pos: 0,
            inner_advanced: false,
        };
        Ok((source, is_mp4))
    }
}

impl Read for ProbeSource {
    fn read(&mut self, buf: &mut [u8]) -> IoResult<usize> {
        if !self.inner_advanced && self.pos < self.prefix_len {
            let avail = &self.prefix[self.pos..self.prefix_len];
            let n = avail.len().min(buf.len());
            buf[..n].copy_from_slice(&avail[..n]);
            self.pos += n;
            return Ok(n);
        }
        self.inner_advanced = true;
        self.shared
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .read(buf)
    }
}

impl Seek for ProbeSource {
    fn seek(&mut self, pos: SeekFrom) -> IoResult<u64> {
        if !self.inner_advanced {
            let target = match pos {
                SeekFrom::Start(n) => Some(n),
                SeekFrom::Current(d) => Some(
                    u64::try_from(i128::from(self.pos as u64) + i128::from(d)).map_err(|_| {
                        IoError::new(IoErrorKind::InvalidInput, "seek before start")
                    })?,
                ),
                SeekFrom::End(_) => None,
            };
            if let Some(t) = target {
                if t <= self.prefix_len as u64 {
                    self.pos = t as usize;
                    return Ok(t);
                }
                self.inner_advanced = true;
                return self
                    .shared
                    .inner
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .seek(SeekFrom::Start(t));
            }
            self.inner_advanced = true;
        }
        self.shared
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .seek(pos)
    }
}

impl MediaSource for ProbeSource {
    fn is_seekable(&self) -> bool {
        self.shared.actual_seekable && self.shared.allow_seek.load(Ordering::Acquire)
    }

    fn byte_len(&self) -> Option<u64> {
        self.shared
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .byte_len()
    }
}

impl LiveInput {
    /// Converts this audio source into a [`Parsed`] object using the supplied format and codec
    /// registries.
    ///
    /// Where applicable, this will convert [`Raw`] -> [`Wrapped`] -> [`Parsed`], and will
    /// play the default track (or the first encountered track if this is not available) if a
    /// container holds multiple audio streams.
    ///
    /// *This is a blocking operation. Symphonia uses standard library I/O (e.g., [`Read`], [`Seek`]).
    /// If you wish to use this from an async task, you must do so within `spawn_blocking`.*
    ///
    /// [`Parsed`]: Self::Parsed
    /// [`Raw`]: Self::Raw
    /// [`Wrapped`]: Self::Wrapped
    /// [`Read`]: https://doc.rust-lang.org/std/io/trait.Read.html
    /// [`Seek`]: https://doc.rust-lang.org/std/io/trait.Seek.html
    pub fn promote(self, codecs: &CodecRegistry, probe: &Probe) -> Result<Self, SymphError> {
        let mut out = self;
        let mut probe_guard: Option<Arc<SharedProbeInner>> = None;
        let mut fast_mp4_probe = false;

        if let LiveInput::Raw(r) = out {
            let input: Box<dyn MediaSource> = if r.input.is_seekable() {
                let (source, is_mp4) = ProbeSource::from_source(r.input)?;
                probe_guard = Some(Arc::clone(&source.shared));
                fast_mp4_probe = is_mp4;
                Box::new(source)
            } else {
                r.input
            };
            // TODO: allow passing in of MSS options?
            let mss = MediaSourceStream::new(input, MediaSourceStreamOptions::default());
            out = LiveInput::Wrapped(AudioStream { input: mss });
        }

        if let LiveInput::Wrapped(w) = out {
            let input = w.input;
            let supports_backseek = probe_guard
                .as_ref()
                .map_or_else(|| input.is_seekable(), |g| g.actual_seekable);

            let probe_res = probe.format(
                // Hint is ignored
                &Hint::new(),
                input,
                &FormatOptions::default(),
                &MetadataOptions::default(),
            );
            let probe_data = match probe_res {
                Ok(data) => data,
                Err(SymphError::Unsupported(_)) if fast_mp4_probe => {
                    if let Some(ref guard) = probe_guard {
                        guard.allow_seek.store(true, Ordering::Release);
                        guard
                            .inner
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .seek(SeekFrom::Start(0))?;
                        let fallback = ProbeSource {
                            shared: Arc::clone(guard),
                            prefix: [0u8; 12],
                            prefix_len: 0,
                            pos: 0,
                            inner_advanced: true,
                        };
                        let mss = MediaSourceStream::new(
                            Box::new(fallback),
                            MediaSourceStreamOptions::default(),
                        );
                        probe.format(
                            &Hint::new(),
                            mss,
                            &FormatOptions::default(),
                            &MetadataOptions::default(),
                        )?
                    } else {
                        return Err(SymphError::Unsupported("missing probe state"));
                    }
                },
                Err(err) => return Err(err),
            };
            if let Some(guard) = probe_guard {
                guard.allow_seek.store(true, Ordering::Release);
            }
            let format = probe_data.format;
            let meta = probe_data.metadata;

            // if default track exists, try to make a decoder
            // if that fails, linear scan and take first that succeeds
            let decoder = format
                .default_track()
                .and_then(|track| {
                    codecs
                        .make(&track.codec_params, &DecoderOptions::default())
                        .ok()
                        .map(|d| (d, track.id))
                })
                .or_else(|| {
                    format.tracks().iter().find_map(|track| {
                        codecs
                            .make(&track.codec_params, &DecoderOptions::default())
                            .ok()
                            .map(|d| (d, track.id))
                    })
                });

            // No tracks is a playout error, a bad default track is also possible.
            // These are probably malformed? We could go best-effort, and fall back to tracks[0]
            // but drop such tracks for now.
            let (decoder, track_id) =
                decoder.ok_or(SymphError::DecodeError("no compatible track found"))?;

            let p = Parsed {
                format,
                decoder,
                track_id,
                meta,
                supports_backseek,
            };

            out = LiveInput::Parsed(p);
        }

        Ok(out)
    }

    /// Returns a reference to the data parsed from this input stream, if it has
    /// been made available via [`Self::promote`].
    #[must_use]
    pub fn parsed(&self) -> Option<&Parsed> {
        if let Self::Parsed(parsed) = self {
            Some(parsed)
        } else {
            None
        }
    }

    /// Returns a mutable reference to the data parsed from this input stream, if it
    /// has been made available via [`Self::promote`].
    pub fn parsed_mut(&mut self) -> Option<&mut Parsed> {
        if let Self::Parsed(parsed) = self {
            Some(parsed)
        } else {
            None
        }
    }

    /// Returns whether this stream's headers have been fully parsed, and so whether
    /// the track can be played or have its metadata read.
    #[must_use]
    pub fn is_playable(&self) -> bool {
        self.parsed().is_some()
    }

    /// Tries to get any information about this audio stream acquired during parsing.
    ///
    /// Only exists when this input is [`LiveInput::Parsed`].
    pub fn metadata(&mut self) -> Result<Metadata<'_>, MetadataError> {
        if let Some(parsed) = self.parsed_mut() {
            Ok(parsed.into())
        } else {
            Err(MetadataError::NotParsed)
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        constants::test_data::FILE_VID_TARGET,
        input::{codecs::*, File, Input},
    };

    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn promote_finds_valid_audio() {
        // Video files often set their default to... the video stream, unsurprisingly.
        // In these cases we still want to play the attached audio -- this checks that songbird
        // finds the audio on a non-default track via `LiveInput::promote`.
        let input = Input::from(File::new(FILE_VID_TARGET));
        input
            .make_playable_async(get_codec_registry(), get_probe())
            .await
            .unwrap();
    }
}
