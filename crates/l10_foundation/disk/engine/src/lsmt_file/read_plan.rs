// Ported from AgentENV storage/overlaybd/src/lsmt/file/readonly.rs L196-394 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! How one step of a read takes its bytes from the layers, for the read-only file and for
//! the write file over its lower layers.

use super::types::ALIGNMENT;
use crate::lsmt_file::error::{Context, Result, bail};
use crate::lsmt_file::io::vfile_io::{FileReader, read_exact};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_index::index::SegmentMapping;
use std::cmp::min;
use std::sync::Arc;

/// One read of one layer into a part of the buffer of the step.
struct ReadOp<'a> {
    layer: &'a dyn VirtualFile,
    layer_idx: usize,
    phys_offset: u64,
    buf_offset: usize,
    len: usize,
}

/// Which mappings of a step of a read one pass fills.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Part {
    All,
    /// The bytes of the write file, which is the layer with this tag, and all that reads
    /// as zeros.
    Upper(usize),
    /// The bytes of the layers below the write file, which has this tag.
    Lower(usize),
}

impl Part {
    fn takes(self, m: &SegmentMapping) -> bool {
        match self {
            Self::All => true,
            Self::Upper(tag) => m.zeroed || m.tag as usize == tag,
            Self::Lower(tag) => !m.zeroed && m.tag as usize != tag,
        }
    }

    /// Whether this pass writes the zeros of the holes.
    fn fills_holes(self) -> bool {
        !matches!(self, Self::Lower(_))
    }
}

/// Fills `buf`, whose first byte is at sector `begin_blk` of the image, from `mappings`:
/// those of its sectors, in their order, where a mapping names its layer in `layers`.
/// Holes and zeroed mappings give zeros. Mappings whose bytes touch in one layer and in
/// `buf` are one read. At most `max_reads` reads, which is not 0, are in flight together.
/// Only the bytes of `part` are written.
///
/// It returns only after every read that it started has ended, also when one of them
/// failed, so a caller that holds a range of the file over this call holds it over every
/// read. It spawns no task: dropping the future drops its reads.
pub(super) async fn read_mappings<R: FileReader>(
    reader: &R,
    layers: &[Arc<dyn VirtualFile>],
    mappings: Vec<SegmentMapping>,
    begin_blk: u64,
    max_reads: usize,
    buf: &mut [u8],
    part: Part,
) -> Result<()> {
    let step = buf.len();
    let end_blk = begin_blk + (step as u64).div_ceil(ALIGNMENT);
    let mut current_blk = begin_blk;
    let mut ops: Vec<ReadOp<'_>> = Vec::new();

    for m in mappings {
        if m.offset() > current_blk {
            let hole_bytes = ((m.offset() - current_blk) * ALIGNMENT) as usize;
            let local_rel = ((current_blk - begin_blk) * ALIGNMENT) as usize;
            let fill_len = min(hole_bytes, step.saturating_sub(local_rel));
            if fill_len > 0 && part.fills_holes() {
                buf.get_mut(local_rel..local_rel + fill_len)
                    .context("read range is past the buffer")?
                    .fill(0);
            }
            current_blk = m.offset();
        }

        if current_blk >= end_blk {
            break;
        }

        let local_rel = ((current_blk - begin_blk) * ALIGNMENT) as usize;
        if local_rel >= step {
            break;
        }

        let chunk_bytes = (m.length() as u64 * ALIGNMENT) as usize;
        let len = min(chunk_bytes, step - local_rel);

        if !part.takes(&m) {
            current_blk = m.end();
            continue;
        }

        if m.zeroed {
            buf.get_mut(local_rel..local_rel + len)
                .context("read range is past the buffer")?
                .fill(0);
        } else {
            let phys_offset = m.moffset * ALIGNMENT;
            let layer_idx = m.tag as usize;
            let Some(layer) = layers.get(layer_idx) else {
                bail!("Layer index {} out of range", layer_idx);
            };
            if let Some(prev) = ops.last_mut()
                && prev.layer_idx == layer_idx
                && prev.buf_offset + prev.len == local_rel
                && prev.phys_offset.checked_add(prev.len as u64) == Some(phys_offset)
            {
                prev.len += len;
            } else {
                ops.push(ReadOp {
                    layer: layer.as_ref(),
                    layer_idx,
                    phys_offset,
                    buf_offset: local_rel,
                    len,
                });
            }
        }
        current_blk = m.end();
    }

    if current_blk < end_blk && part.fills_holes() {
        let local_rel = ((current_blk - begin_blk) * ALIGNMENT) as usize;
        if local_rel < step {
            buf.get_mut(local_rel..step)
                .context("read range is past the buffer")?
                .fill(0);
        }
    }

    let mut cursor = 0usize;
    let mut rest = buf;
    // Bound concurrent in-flight reads per step so heavily fragmented requests cannot
    // exhaust the fd or memory budget.
    for batch in ops.chunks(max_reads) {
        let mut reads = Vec::with_capacity(batch.len());
        for op in batch {
            let (_, after_gap) = rest.split_at_mut(op.buf_offset - cursor);
            let (target, tail) = after_gap.split_at_mut(op.len);
            cursor = op.buf_offset + op.len;
            rest = tail;
            reads.push(read_exact(reader, op.layer, op.phys_offset, target));
        }
        // Wait for every in-flight read in this batch before returning an error.
        for result in futures_util::future::join_all(reads).await {
            result?;
        }
    }

    Ok(())
}
