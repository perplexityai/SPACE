//! The copy step of a merge of layers.
//!
//! [`copy_pieces`] carries out the copy list of a [`MergePlan`]: it reads each piece from the
//! file of its source layer and writes it to the file of the new layer. It writes the data
//! only. The header block, the index and the trailer of the new file, the sync and the rename
//! are not part of it.
//!
//! This file is new code and not a port. In one point it follows `compact_read_chunk` of the
//! source that `README.md` names (`storage/overlaybd/src/lsmt/file/helper.rs`, lines
//! 1542-1555 at the pin): a read is one call, and a count that is not the count asked for is
//! an error. Item 238 of `README.md` says what
//! the merge does.

use crate::lsmt_file::aligned_buffer::AlignedBuffer;
use crate::lsmt_file::error::FileError;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::merge::MergePlan;
use futures_util::stream::{FuturesOrdered, StreamExt as _};
use std::num::NonZeroUsize;

/// The bytes of a sector, the unit of the offsets and of the length of a copy piece.
pub const SECTOR_BYTES: u64 = 512;

/// The size of the buffer for a caller that has no reason for another one: 1 MiB.
pub const DEFAULT_COPY_BUFFER_BYTES: usize = 1 << 20;

/// What [`copy_pieces_ahead`] calls before it reads a piece: the place of the layer in the list
/// of the sources, the byte offset in the file of that layer and the length in bytes. It is a
/// hint. The caller may start to read the range, or do nothing.
pub type WillRead<'a> = dyn Fn(usize, u64, u64) + Send + Sync + 'a;

/// How [`copy_pieces_in_flight`] reads the sources.
pub struct CopyReads<'a> {
    /// The most reads that are out at once. Each has a buffer of its own.
    pub in_flight: NonZeroUsize,
    /// The window of `will_read`, as in [`copy_pieces_ahead`].
    pub ahead_bytes: u64,
    pub will_read: &'a WillRead<'a>,
}

/// The alignment of the address of the buffer. With it, with offsets in whole sectors and
/// with chunks of whole sectors, a file that is open for direct I/O gets the memory, the
/// offset and the length that it needs, where its logical block is 512 bytes.
const BUFFER_ALIGN: usize = 4096;

/// The file of one layer of the run.
pub struct CopySource<'a> {
    /// The file of the layer.
    pub file: &'a dyn VirtualFile,
    /// The size of the file in bytes, as the caller knows it. Every piece is checked against
    /// it before the copy starts.
    pub size: u64,
}

/// Why [`copy_pieces`] stopped. `piece` is the place of a piece in the copy list of the plan,
/// `layer` is the place of a layer in the list of the sources, where 0 is the oldest, and an
/// `offset` is in bytes from the start of a file.
#[derive(Debug, thiserror::Error)]
pub enum CopyError {
    /// The buffer is empty or does not hold whole sectors. Nothing was read or written.
    #[error("a copy buffer of {bytes} bytes is not a multiple of 512 bytes above 0")]
    BufferSize { bytes: usize },
    /// The memory of the buffer was refused. Nothing was read or written.
    #[error("no copy buffer of {bytes} bytes")]
    Buffer {
        bytes: usize,
        #[source]
        source: std::io::Error,
    },
    /// A piece names a layer that is not in the list of the sources. Nothing was read or
    /// written.
    #[error("piece {piece} is of layer {layer}, and the run has {layers} layers")]
    NoSuchLayer {
        piece: usize,
        layer: usize,
        layers: usize,
    },
    /// A piece ends past the size of the file of its source layer. Nothing was read or
    /// written. `sector` and `length` are those of the piece, in sectors.
    #[error(
        "piece {piece} is {length} sectors at sector {sector} of layer {layer}, whose file has {size} bytes"
    )]
    PiecePastSource {
        piece: usize,
        layer: usize,
        sector: u64,
        length: u32,
        size: u64,
    },
    /// A piece does not start in the new file where the piece before it ends. Nothing was
    /// read or written. `target` and `expected` are in sectors.
    #[error(
        "piece {piece} starts at sector {target} of the new file, and the piece before it ends at sector {expected}"
    )]
    PieceNotPacked {
        piece: usize,
        target: u64,
        expected: u64,
    },
    /// The end of a piece in the new file is not a byte offset that a `u64` holds. Nothing
    /// was read or written. `target` and `length` are in sectors.
    #[error(
        "piece {piece} is {length} sectors at sector {target} of the new file, past the last byte offset"
    )]
    TargetPastMax {
        piece: usize,
        target: u64,
        length: u32,
    },
    /// The file of a source layer failed a read.
    #[error("read of piece {piece} at byte {offset} of layer {layer}")]
    Read {
        piece: usize,
        layer: usize,
        offset: u64,
        #[source]
        source: FileError,
    },
    /// A read gave a count of bytes that is not the count asked for. A lower count is a
    /// source that ends inside the piece. The chunk was not written.
    #[error("read of piece {piece} at byte {offset} of layer {layer} gave {got} of {wanted} bytes")]
    ShortRead {
        piece: usize,
        layer: usize,
        offset: u64,
        wanted: usize,
        got: usize,
    },
    /// The new file failed a write.
    #[error("write of piece {piece} at byte {offset} of the new file")]
    Write {
        piece: usize,
        offset: u64,
        #[source]
        source: FileError,
    },
    /// A write took a count of bytes that is not the count given to it.
    #[error("write of piece {piece} at byte {offset} of the new file took {got} of {wanted} bytes")]
    ShortWrite {
        piece: usize,
        offset: u64,
        wanted: usize,
        got: usize,
    },
}

/// One piece of the copy list after the checks, in bytes.
struct Job<'a> {
    piece: usize,
    layer: usize,
    file: &'a dyn VirtualFile,
    read_at: u64,
    write_at: u64,
    bytes: u64,
}

/// Copies the data of the new layer of a merge from the files of the run.
///
/// `sources_oldest_first` holds the file of each layer of the run in the order of the indexes
/// that `plan_merge` took: a piece with `layer` 0 is read from the first one. `target` is the
/// file of the new layer. `plan` is what `plan_merge` gave for the run. `buffer_bytes` is the
/// size of the one buffer of the copy, a multiple of 512 bytes above 0;
/// [`DEFAULT_COPY_BUFFER_BYTES`] is a size for a caller that has no other. `sink` gets every
/// chunk after it was written.
///
/// The copy goes through the copy list in its order. It reads a piece at `source * 512` of
/// its source file and writes it at `target * 512` of the new file, in chunks of at most
/// `buffer_bytes`. A chunk holds bytes of one piece, so a piece that is shorter than the
/// buffer is one read and one write. The pieces of a plan are packed, so the writes go up the
/// new file without a gap, and `sink` sees the data of the new file byte for byte and in the
/// order of the file. The function returns the count of the bytes that it wrote: the sum of
/// the lengths of the pieces.
///
/// Before the first read the function checks the whole copy list, and it reads and writes
/// nothing when it refuses:
/// - a `buffer_bytes` that is 0 or not a multiple of 512, with [`CopyError::BufferSize`];
/// - a piece of a layer that `sources_oldest_first` does not hold, with
///   [`CopyError::NoSuchLayer`];
/// - a piece that ends past the `size` of its source, with [`CopyError::PiecePastSource`];
/// - a piece that does not start where the piece before it ends, with
///   [`CopyError::PieceNotPacked`], and one whose end is past the last byte offset, with
///   [`CopyError::TargetPastMax`]. A plan of `plan_merge` has neither.
///
/// After the checks a copy stops at the first call that does not do all of its work:
/// - an error of a read or of a write, with [`CopyError::Read`] or [`CopyError::Write`]. The
///   function calls each file once for a chunk and does not call it again after an error,
///   also not after an interrupted call: no I/O helper of this crate does, and a file that
///   wants such a call again does it itself.
/// - a read that gives fewer bytes than the chunk, with [`CopyError::ShortRead`]. The size of
///   each source was checked, so the file is shorter than the caller said or the file object
///   gave a part only; the function does not ask for the rest. `read_exact` of this crate
///   asks again after a part; it is not used here, because its error holds no count.
/// - a write that takes fewer bytes than the chunk, with [`CopyError::ShortWrite`].
///
/// A count above the count asked for is refused as a short count is. When the function
/// returns an error, the new file holds the chunks that were written before it, and `sink`
/// saw those chunks and no other.
///
/// The function does not write the header block, the index or the trailer, and it does not
/// sync or rename the new file. The buffer is an [`AlignedBuffer`]. The future is `Send`.
pub async fn copy_pieces<S>(
    sources_oldest_first: &[CopySource<'_>],
    target: &dyn VirtualFile,
    plan: &MergePlan,
    buffer_bytes: usize,
    sink: S,
) -> Result<u64, CopyError>
where
    S: FnMut(&[u8]) + Send,
{
    let no_hint = |_, _, _| {};
    copy_pieces_ahead(
        sources_oldest_first,
        target,
        plan,
        buffer_bytes,
        0,
        &no_hint,
        sink,
    )
    .await
}

/// [`copy_pieces`], which can also tell `will_read` of each piece before it reads it.
///
/// The pieces of a plan are in the order of the new file, so in the files of the layers they can
/// be far apart. A copy that reads them one call at a time then waits for the disk once for each
/// piece. `ahead_bytes` is the window: before each read this function calls `will_read` for
/// every piece, not yet named, that starts less than `ahead_bytes` after that read in the new
/// file. A caller that starts these reads lets the disk work on many of them at once. Each piece
/// is named once, whole, in the order of the copy list, and before its first read. With a window
/// of 0 the function never calls `will_read`. The reads and the writes are those of
/// [`copy_pieces`] with every window.
///
/// Reads that are started ahead take time of the disk from others who use it, so the window is
/// the choice of the caller, for the disk that it runs on.
pub async fn copy_pieces_ahead<S>(
    sources_oldest_first: &[CopySource<'_>],
    target: &dyn VirtualFile,
    plan: &MergePlan,
    buffer_bytes: usize,
    ahead_bytes: u64,
    will_read: &WillRead<'_>,
    sink: S,
) -> Result<u64, CopyError>
where
    S: FnMut(&[u8]) + Send,
{
    let reads = CopyReads {
        in_flight: NonZeroUsize::MIN,
        ahead_bytes,
        will_read,
    };
    copy_pieces_in_flight(
        sources_oldest_first,
        target,
        plan,
        buffer_bytes,
        &reads,
        sink,
    )
    .await
}

/// [`copy_pieces_ahead`] with up to `reads.in_flight` chunks read at once.
///
/// The chunks, the writes and the calls of `sink` are those of [`copy_pieces`], in the same
/// order: a chunk is written only after all chunks before it. There are `in_flight` buffers of
/// `buffer_bytes` each. Reads gain from this only when a read of the source does not block the
/// thread that polls it.
///
/// An error is reported when the copy reaches its chunk, and nothing of that chunk or of a
/// later one is written. Reads of later chunks can have been made by then; the future drops
/// them, and a file that runs a read on another thread can still finish it.
pub async fn copy_pieces_in_flight<S>(
    sources_oldest_first: &[CopySource<'_>],
    target: &dyn VirtualFile,
    plan: &MergePlan,
    buffer_bytes: usize,
    reads: &CopyReads<'_>,
    mut sink: S,
) -> Result<u64, CopyError>
where
    S: FnMut(&[u8]) + Send,
{
    let whole_sectors = u64::try_from(buffer_bytes)
        .is_ok_and(|bytes| bytes > 0 && bytes.is_multiple_of(SECTOR_BYTES));
    if !whole_sectors {
        return Err(CopyError::BufferSize {
            bytes: buffer_bytes,
        });
    }
    let jobs = check_pieces(sources_oldest_first, plan)?;
    if jobs.is_empty() {
        return Ok(0);
    }
    // Every chunk of every piece, in the order of the new file.
    let mut chunks = jobs.iter().flat_map(|job| {
        (0..job.bytes).step_by(buffer_bytes).map(move |done| {
            // What is left of the piece, or the whole buffer when that is less.
            let wanted = usize::try_from(job.bytes - done)
                .map_or(buffer_bytes, |left| left.min(buffer_bytes));
            (job, done, wanted)
        })
    });
    let mut free = Vec::new();
    for _ in 0..reads.in_flight.get() {
        let buffer =
            AlignedBuffer::new(buffer_bytes, BUFFER_ALIGN).map_err(|source| CopyError::Buffer {
                bytes: buffer_bytes,
                source,
            })?;
        free.push(buffer);
    }

    let mut out = FuturesOrdered::new();
    let mut ahead = jobs.iter().peekable();
    loop {
        while let Some(mut buffer) = free.pop() {
            let Some((job, done, wanted)) = chunks.next() else {
                break;
            };
            // The offsets do not overflow: `check_pieces` saw the end of the piece in both
            // files.
            let horizon = (job.write_at + done).saturating_add(reads.ahead_bytes);
            while let Some(next) =
                ahead.next_if(|next| reads.ahead_bytes > 0 && next.write_at < horizon)
            {
                (reads.will_read)(next.layer, next.read_at, next.bytes);
            }
            out.push_back(async move {
                let (chunk, _) = buffer.as_mut().split_at_mut(wanted);
                let got = job.file.read_at_into(job.read_at + done, chunk).await;
                (job, done, wanted, got, buffer)
            });
        }
        let Some((job, done, wanted, got, mut buffer)) = out.next().await else {
            break;
        };
        let read_at = job.read_at + done;
        let got = got.map_err(|source| CopyError::Read {
            piece: job.piece,
            layer: job.layer,
            offset: read_at,
            source,
        })?;
        if got != wanted {
            return Err(CopyError::ShortRead {
                piece: job.piece,
                layer: job.layer,
                offset: read_at,
                wanted,
                got,
            });
        }

        let (chunk, _) = buffer.as_mut().split_at_mut(wanted);
        let write_at = job.write_at + done;
        let got = target
            .write_at(write_at, chunk)
            .await
            .map_err(|source| CopyError::Write {
                piece: job.piece,
                offset: write_at,
                source,
            })?;
        if got != wanted {
            return Err(CopyError::ShortWrite {
                piece: job.piece,
                offset: write_at,
                wanted,
                got,
            });
        }

        sink(chunk);
        free.push(buffer);
    }
    Ok(jobs.iter().map(|job| job.bytes).sum())
}

/// Checks every piece of the copy list against its source and against the piece before it,
/// and gives the pieces in bytes.
fn check_pieces<'a>(
    sources: &[CopySource<'a>],
    plan: &MergePlan,
) -> Result<Vec<Job<'a>>, CopyError> {
    let mut jobs = Vec::with_capacity(plan.copies.len());
    let mut packed = None;
    for (place, piece) in plan.copies.iter().enumerate() {
        let source = sources.get(piece.layer).ok_or(CopyError::NoSuchLayer {
            piece: place,
            layer: piece.layer,
            layers: sources.len(),
        })?;
        let length = u64::from(piece.length);

        // Compared in sectors, so that no product overflows: the piece is inside the file
        // when it ends at or below the last whole sector of the file.
        let inside = piece
            .source
            .checked_add(length)
            .is_some_and(|end| end <= source.size / SECTOR_BYTES);
        if !inside {
            return Err(CopyError::PiecePastSource {
                piece: place,
                layer: piece.layer,
                sector: piece.source,
                length: piece.length,
                size: source.size,
            });
        }

        if let Some(expected) = packed.filter(|expected| *expected != piece.target) {
            return Err(CopyError::PieceNotPacked {
                piece: place,
                target: piece.target,
                expected,
            });
        }
        let end = piece
            .target
            .checked_add(length)
            .filter(|end| end.checked_mul(SECTOR_BYTES).is_some())
            .ok_or(CopyError::TargetPastMax {
                piece: place,
                target: piece.target,
                length: piece.length,
            })?;
        packed = Some(end);

        // No product overflows: the first is at most `size`, and the end of the piece in the
        // new file is a byte offset.
        jobs.push(Job {
            piece: place,
            layer: piece.layer,
            file: source.file,
            read_at: piece.source * SECTOR_BYTES,
            write_at: piece.target * SECTOR_BYTES,
            bytes: length * SECTOR_BYTES,
        });
    }
    Ok(jobs)
}
