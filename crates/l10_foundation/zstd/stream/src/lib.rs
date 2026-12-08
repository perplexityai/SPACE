//! `Write` adapters for zstd streams. [`MaybeZstdDecodingWriter`] looks at
//! the first four bytes written into it and either decodes the stream as a
//! zstd frame or passes it through, and its fallible
//! [`finish`](MaybeZstdDecodingWriter::finish) rejects a truncated frame.
//! [`DecodedOutputCap`] fails once more bytes than a cap would pass through
//! it, and [`is_output_cap_exceeded`] and [`over_cap_or`] recognise that
//! failure after outer writers and decoders have wrapped it.

#![forbid(unsafe_code)]

use std::io::Write;

// zstd frame magic: first 4 bytes of any zstd-compressed stream.
pub const ZSTD_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];

/// Buffered writer size between the (optional) zstd decoder and the
/// destination file when decrypt + decompress run back-to-back. Match the
/// decoder output window to batch file writes and their
/// accounting. Both buffers remain bounded per admitted decoder.
const DECRYPT_PULL_WRITE_BUF_BYTES: usize = 1024 * 1024;

/// A stream destination whose buffered state must be finalized after its
/// upstream decoder reaches end-of-stream.
pub trait CompletingWrite: Write {
    fn complete(self) -> std::io::Result<()>;
}

/// A `&mut W` completes by flushing `W`. It never calls `W`'s own
/// `complete`, so pass a sink that needs more than a flush by value.
impl<W: Write + ?Sized> CompletingWrite for &mut W {
    fn complete(self) -> std::io::Result<()> {
        self.flush()
    }
}

/// Writer adapter that peeks the first four bytes written
/// into it, compares against the zstd magic, and either routes the
/// stream through a zstd decoder (if the magic
/// matches AND `decompress_if_zstd` is true) or passes the bytes
/// through to the inner sink unchanged.
///
/// Lets a decrypting stream feed straight into this writer so an
/// encrypted-and-compressed stream decrypts + decompresses
/// in one streaming pass: no intermediate file, no
/// re-read of the decrypted bytes for the magic sniff. The decision
/// is final after the first four bytes — empty or sub-4-byte writes
/// keep the bytes pending until enough has arrived to decide, and
/// `finish` flushes any still-pending bytes through the passthrough
/// path so a sub-4-byte plaintext (never zstd-magic) still round-trips
/// correctly. Fewer than four bytes pass through unchanged, also when they
/// are the start of the magic.
///
/// Call [`finish`](Self::finish). Dropping the writer instead skips the
/// sink's [`CompletingWrite::complete`] and can lose buffered bytes without
/// an error.
///
/// # Panics
///
/// After a `write` that failed at the four-byte decision (the sink
/// selector, decoder set-up, or the first write through the new decoder
/// or into the new sink), `finish` returns an error and another `write`
/// panics.
pub struct MaybeZstdDecodingWriter<Input, Output, Select>
where
    Input: Write,
    Output: Write,
    Select: FnOnce(Input, bool) -> std::io::Result<Output>,
{
    state: MaybeZstdState<Input, Output>,
    decompress_if_zstd: bool,
    pending: Vec<u8>,
    select_sink: Option<Select>,
}

impl<Input, Output, Select> std::fmt::Debug for MaybeZstdDecodingWriter<Input, Output, Select>
where
    Input: Write,
    Output: Write,
    Select: FnOnce(Input, bool) -> std::io::Result<Output>,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = match &self.state {
            MaybeZstdState::Init(_) => "Init",
            MaybeZstdState::Decoding(_) => "Decoding",
            MaybeZstdState::Passthrough(_) => "Passthrough",
            MaybeZstdState::Transient => "Transient",
        };
        f.debug_struct("MaybeZstdDecodingWriter")
            .field("state", &state)
            .field("decompress_if_zstd", &self.decompress_if_zstd)
            .finish_non_exhaustive()
    }
}

enum MaybeZstdState<Input: Write, Output: Write> {
    /// First four bytes not yet seen; sink is parked here until we can
    /// decide whether to wrap it with a zstd decoder.
    Init(Input),
    /// First four bytes were the zstd magic and the caller wanted
    /// transparent decompress; subsequent writes flow through the
    /// decoder. Built on the raw zio writer (not
    /// `stream::write::Decoder`) because only the zio writer exposes the
    /// fallible end-of-stream `finish` that rejects a truncated frame —
    /// the higher-level decoder can only flush, which silently accepts
    /// incomplete input.
    Decoding(
        zstd::stream::zio::Writer<std::io::BufWriter<Output>, zstd::stream::raw::Decoder<'static>>,
    ),
    /// First four bytes either weren't the zstd magic, or the caller
    /// did not ask for decompression (`decompress_if_zstd = false`);
    /// subsequent writes go straight to
    /// the buffered sink.
    Passthrough(std::io::BufWriter<Output>),
    /// Transition slot: `state` holds this value briefly while we
    /// move the inner writer between variants. Should never be the
    /// observed state at the start or end of a `Write` call.
    Transient,
}

/// A `BufWriter` flush that failed while finishing a
/// [`MaybeZstdDecodingWriter`]. The sink's error stays the source, so a
/// typed sink error such as a decode output-cap overflow survives the wrap.
#[derive(Debug, thiserror::Error)]
#[error("flush BufWriter at {stage}: {source}")]
struct BufferedFlushError {
    stage: &'static str,
    #[source]
    source: std::io::Error,
}

impl BufferedFlushError {
    fn io<W>(stage: &'static str, error: std::io::IntoInnerError<W>) -> std::io::Error {
        std::io::Error::other(Self {
            stage,
            source: error.into_error(),
        })
    }
}

#[cfg(any(test, feature = "test-support"))]
fn identity_decoding_sink<W: Write>(sink: W, _decompressing: bool) -> std::io::Result<W> {
    Ok(sink)
}

#[cfg(any(test, feature = "test-support"))]
impl<W: Write> MaybeZstdDecodingWriter<W, W, fn(W, bool) -> std::io::Result<W>> {
    pub fn new(sink: W, decompress_if_zstd: bool) -> Self {
        Self::with_sink_selector(sink, decompress_if_zstd, identity_decoding_sink::<W>)
    }
}

impl<Input, Output, Select> MaybeZstdDecodingWriter<Input, Output, Select>
where
    Input: Write,
    Output: Write,
    Select: FnOnce(Input, bool) -> std::io::Result<Output>,
{
    /// `select_sink` runs at most once, when the writer decides: at the
    /// fourth byte, or in [`finish`](Self::finish) if fewer arrived. Its
    /// `bool` says whether the stream is decoded. A writer dropped before
    /// its fourth byte never calls it.
    pub fn with_sink_selector(sink: Input, decompress_if_zstd: bool, select_sink: Select) -> Self {
        Self {
            state: MaybeZstdState::Init(sink),
            decompress_if_zstd,
            pending: Vec::with_capacity(ZSTD_MAGIC.len()),
            select_sink: Some(select_sink),
        }
    }

    fn select_sink(&mut self, sink: Input, decompressing: bool) -> std::io::Result<Output> {
        self.select_sink
            .take()
            .ok_or_else(|| std::io::Error::other("zstd sink selector already consumed"))?(
            sink,
            decompressing,
        )
    }

    /// Consume the writer. Returns `true` iff the stream was routed
    /// through a zstd decoder (i.e. transparent decompression actually
    /// happened). Flushes the trailing buffer and finalises the
    /// decoder and destination when applicable.
    ///
    /// If a stream it is decoding ends in a truncated or unterminated zstd
    /// frame, it returns an error without calling the sink's
    /// [`CompletingWrite::complete`]: `UnexpectedEof`, unless writing the
    /// decoder's remaining output into the sink fails first, in which case
    /// it returns that write's error. Output decoded before the cut may
    /// already be in the sink.
    pub fn finish(mut self) -> std::io::Result<bool>
    where
        Output: CompletingWrite,
    {
        // If we never saw 4 bytes of plaintext (sub-magic-length input,
        // or fully empty), flush the pending bytes through the
        // passthrough path so the file at least contains whatever we
        // did receive.
        let pending = std::mem::take(&mut self.pending);
        match std::mem::replace(&mut self.state, MaybeZstdState::Transient) {
            MaybeZstdState::Init(sink) => {
                let mut sink = self.select_sink(sink, false)?;
                sink.write_all(&pending)?;
                sink.complete()?;
                Ok(false)
            }
            MaybeZstdState::Decoding(mut decoder) => {
                // Fallible end-of-stream finalization FIRST: the raw
                // decoder rejects a truncated or unterminated zstd frame
                // with UnexpectedEof ("incomplete frame"). Flushing alone
                // would silently accept partial input and commit corrupt
                // decoded output. Then recover the BufWriter and
                // explicitly flush it through to the destination file —
                // without the explicit BufWriter::into_inner the trailing
                // bytes would only land on disk via Drop, and a Drop
                // error would be silently swallowed instead of surfaced
                // to the caller.
                decoder.finish()?;
                let (buf_writer, _decoder) = decoder.into_inner();
                let sink = buf_writer
                    .into_inner()
                    .map_err(|e| BufferedFlushError::io("decoder finish", e))?;
                sink.complete()?;
                Ok(true)
            }
            MaybeZstdState::Passthrough(buf_writer) => {
                let sink = buf_writer
                    .into_inner()
                    .map_err(|e| BufferedFlushError::io("stream finish", e))?;
                sink.complete()?;
                Ok(false)
            }
            MaybeZstdState::Transient => Err(std::io::Error::other(
                "MaybeZstdDecodingWriter::finish observed transient state",
            )),
        }
    }
}

impl<Input, Output, Select> Write for MaybeZstdDecodingWriter<Input, Output, Select>
where
    Input: Write,
    Output: Write,
    Select: FnOnce(Input, bool) -> std::io::Result<Output>,
{
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        // Decide once: accumulate up to 4 bytes in `pending`, then
        // transition state and dispatch the remaining bytes of this
        // write call into the chosen sink.
        if matches!(self.state, MaybeZstdState::Init(_)) {
            let needed = ZSTD_MAGIC.len() - self.pending.len();
            let take = needed.min(buf.len());
            let (prefix_chunk, suffix) = buf.split_at(take);
            self.pending.extend_from_slice(prefix_chunk);
            if self.pending.len() < ZSTD_MAGIC.len() {
                return Ok(take);
            }
            let is_zstd = self.pending == ZSTD_MAGIC;
            let want_decompress = self.decompress_if_zstd && is_zstd;
            let prefix = std::mem::take(&mut self.pending);
            let sink = match std::mem::replace(&mut self.state, MaybeZstdState::Transient) {
                MaybeZstdState::Init(sink) => sink,
                _ => unreachable!("matches!(.., Init) above"),
            };
            let sink = self.select_sink(sink, want_decompress)?;
            if want_decompress {
                let buf_writer =
                    std::io::BufWriter::with_capacity(DECRYPT_PULL_WRITE_BUF_BYTES, sink);
                let raw_decoder = zstd::stream::raw::Decoder::new()
                    .map_err(|e| std::io::Error::other(format!("zstd decoder init: {e}")))?;
                let mut decoder = zstd::stream::zio::Writer::new_with_capacity(
                    buf_writer,
                    raw_decoder,
                    DECRYPT_PULL_WRITE_BUF_BYTES,
                );
                decoder.write_all(&prefix)?;
                if !suffix.is_empty() {
                    decoder.write_all(suffix)?;
                }
                self.state = MaybeZstdState::Decoding(decoder);
            } else {
                let mut buf_writer =
                    std::io::BufWriter::with_capacity(DECRYPT_PULL_WRITE_BUF_BYTES, sink);
                buf_writer.write_all(&prefix)?;
                if !suffix.is_empty() {
                    buf_writer.write_all(suffix)?;
                }
                self.state = MaybeZstdState::Passthrough(buf_writer);
            }
            return Ok(buf.len());
        }

        match &mut self.state {
            MaybeZstdState::Decoding(decoder) => decoder.write(buf),
            MaybeZstdState::Passthrough(buf_writer) => buf_writer.write(buf),
            MaybeZstdState::Init(_) | MaybeZstdState::Transient => unreachable!(
                "Init handled above; Transient never observed outside the state-swap window"
            ),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match &mut self.state {
            MaybeZstdState::Init(sink) => sink.flush(),
            MaybeZstdState::Decoding(decoder) => decoder.flush(),
            MaybeZstdState::Passthrough(buf_writer) => buf_writer.flush(),
            MaybeZstdState::Transient => Ok(()),
        }
    }
}

/// Outcome of a decode pass that may have run under an output cap.
#[derive(Debug)]
pub enum CappedDecode<T> {
    Complete(T),
    /// The pass hit its cap. The bytes accepted before the refused write are
    /// already in the sink: discarding them is the caller's job, and a
    /// caller that kept its input can restart the pass.
    OverCap,
}

#[cfg(any(test, feature = "test-support"))]
impl<T> CappedDecode<T> {
    #[allow(
        clippy::panic,
        reason = "a test helper: an unexpected overflow fails the test"
    )]
    pub fn expect_complete(self) -> T {
        match self {
            Self::Complete(value) => value,
            Self::OverCap => panic!("decode unexpectedly exceeded its output cap"),
        }
    }
}

/// The payload of the `io::Error` a [`DecodedOutputCap`] raises, so callers
/// can tell an overflow apart from a real I/O or decode failure after it has
/// crossed the zstd and crypto layers.
#[derive(Debug, thiserror::Error)]
#[error("decoded output exceeded the {max_bytes}-byte cap for an unadmitted decode")]
struct DecodedOutputCapExceeded {
    max_bytes: u64,
}

/// Write adapter that fails once more than `max_bytes` would pass through.
/// A `None` cap passes everything.
///
/// The overflow is an `io::Error` of kind `Other` with a private payload.
/// [`is_output_cap_exceeded`] finds it in a nested `io::Error` and down a
/// `source()` chain, and not once a wrapper has formatted it into text.
pub struct DecodedOutputCap<W> {
    inner: W,
    max_bytes: Option<u64>,
    written: u64,
}

impl<W> std::fmt::Debug for DecodedOutputCap<W> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DecodedOutputCap")
            .field("max_bytes", &self.max_bytes)
            .field("written", &self.written)
            .finish_non_exhaustive()
    }
}

impl<W> DecodedOutputCap<W> {
    pub fn new(inner: W, max_bytes: Option<u64>) -> Self {
        Self {
            inner,
            max_bytes,
            written: 0,
        }
    }
}

/// Whether `error`, possibly re-raised or wrapped as a source by an outer
/// writer or decoder, came from a [`DecodedOutputCap`] overflow.
pub fn is_output_cap_exceeded(error: &std::io::Error) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(error) = current {
        if error.is::<DecodedOutputCapExceeded>() {
            return true;
        }
        // `io::Error::source` skips its own payload, so step into it.
        current = match error.downcast_ref::<std::io::Error>() {
            Some(io) => io.get_ref().map(|inner| inner as _),
            None => error.source(),
        };
    }
    false
}

impl<W: Write> Write for DecodedOutputCap<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if let Some(max_bytes) = self.max_bytes {
            // Refuse the whole buffer rather than writing a prefix: the
            // output is discarded on overflow anyway.
            let len = u64::try_from(buf.len()).unwrap_or(u64::MAX);
            if self.written.saturating_add(len) > max_bytes {
                return Err(std::io::Error::other(DecodedOutputCapExceeded {
                    max_bytes,
                }));
            }
        }
        let n = self.inner.write(buf)?;
        self.written = self
            .written
            .saturating_add(u64::try_from(n).unwrap_or(u64::MAX));
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl<W: CompletingWrite> CompletingWrite for DecodedOutputCap<W> {
    fn complete(self) -> std::io::Result<()> {
        self.inner.complete()
    }
}

/// Lift a [`DecodedOutputCap`] overflow out of an I/O result.
pub fn over_cap_or<T>(result: std::io::Result<T>) -> std::io::Result<CappedDecode<T>> {
    match result {
        Ok(value) => Ok(CappedDecode::Complete(value)),
        Err(error) if is_output_cap_exceeded(&error) => Ok(CappedDecode::OverCap),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests;
