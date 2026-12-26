// Ported from AgentENV storage/overlaybd/src/lsmt/file/readonly.rs L1-66 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readonly.rs L117-188 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readonly.rs L196-394 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readonly.rs L405-438 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readonly.rs L474-474 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use super::helper::*;
use super::types::*;
use crate::lsmt_file::error::{Context, Result, bail, ensure};
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use std::cmp::min;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use uuid::Uuid;

use crate::lsmt_file::io::vfile_io::{DirectRead, FileReader, read_exact};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_index::index::{LogIndex, ReadOnlyIndex, Segment, SegmentMapping};

const MAX_CONCURRENT_SEGMENT_READS: usize = 8;

/// The most bytes of one step of a read: the most whole 4 KiB blocks whose sectors a
/// `u32` counts.
const MAX_READ_STEP: u64 = (u32::MAX as u64 * ALIGNMENT) / 4096 * 4096;

/// The bytes that one step of a read takes, and the count of its sectors.
pub(super) fn read_step(remaining: usize, max_io_size: usize) -> (usize, u32) {
    let step = min(remaining, max_io_size);
    let step = usize::try_from(MAX_READ_STEP).map_or(step, |most| step.min(most));
    (step, (step as u64).div_ceil(ALIGNMENT) as u32)
}

pub struct LSMTReadOnlyFile {
    pub(super) index: Arc<dyn LogIndex>,
    pub(super) index_view: Option<Arc<ReadOnlyIndex>>,
    pub(super) layers: Vec<Arc<dyn VirtualFile>>,
    pub(super) virtual_size: u64,
    max_io_size: AtomicUsize,
    /// Not in the ported source, which has the constant only: the most reads of
    /// layers that one step of a read waits for at the same time.
    max_concurrent_segment_reads: AtomicUsize,
    pub(super) uuids: Vec<Uuid>,
    file_type: LSMTFileType,
}

impl LSMTReadOnlyFile {
    pub async fn open(file: Arc<dyn VirtualFile>) -> Result<Self> {
        let file_size = file.size().await?;

        let header = verify_ht(&file, false, file_size).await?;

        let trailer = verify_ht(&file, true, file_size).await?;
        // A sealed file has its trailer from its own header. A write file has guest data at
        // its end, which can have the form of a trailer.
        ensure!(
            trailer.uuid == header.uuid,
            "the trailer has another id than the header"
        );
        ensure_whole_sectors(trailer.virtual_size.get())?;

        let mappings =
            load_sealed_layer_index(&file, trailer.index_offset.get(), trailer.index_size.get())
                .await?;

        // Not in the ported source, which builds it on the runtime thread.
        let index = tokio::task::spawn_blocking(move || ReadOnlyIndex::new(mappings))
            .await
            .context("build the index")??;
        let index = Arc::new(index.with_size(trailer.virtual_size.get() / ALIGNMENT));
        let uuid = parse_uuid_field(&trailer.uuid).unwrap_or_else(Uuid::nil);

        Ok(Self {
            index: index.clone(),
            index_view: Some(index),
            layers: vec![file],
            virtual_size: trailer.virtual_size.get(),
            max_io_size: AtomicUsize::new(MAX_IO_SIZE),
            max_concurrent_segment_reads: AtomicUsize::new(MAX_CONCURRENT_SEGMENT_READS),
            uuids: vec![uuid],
            file_type: LSMTFileType::ReadOnly,
        })
    }

    pub fn set_max_io_size(&self, size: usize) -> Result<()> {
        ensure!(
            size != 0 && size.is_multiple_of(ALIGNMENT_4K),
            "size {size} must be non-zero and aligned to 4K"
        );
        self.max_io_size.store(size, Ordering::Release);
        Ok(())
    }

    pub fn get_max_io_size(&self) -> usize {
        self.max_io_size.load(Ordering::Acquire)
    }

    /// Not in the ported source: sets how many reads of layers one step of a read
    /// waits for at the same time.
    pub fn set_max_concurrent_segment_reads(&self, count: usize) -> Result<()> {
        ensure!(count != 0, "max concurrent segment reads must be non-zero");
        self.max_concurrent_segment_reads
            .store(count, Ordering::Release);
        Ok(())
    }

    pub fn get_max_concurrent_segment_reads(&self) -> usize {
        self.max_concurrent_segment_reads.load(Ordering::Acquire)
    }

    pub fn file_type(&self) -> LSMTFileType {
        self.file_type
    }

    pub fn index(&self) -> Arc<dyn LogIndex> {
        self.index.clone()
    }

    pub fn index_view(&self) -> Option<Arc<ReadOnlyIndex>> {
        self.index_view.clone()
    }

    pub fn get_uuid(&self, layer_idx: usize) -> Result<Uuid> {
        self.uuids
            .get(layer_idx)
            .copied()
            .context(format!("layer_idx {layer_idx} out of range"))
    }

    pub fn get_lower_files(&self) -> Vec<Arc<dyn VirtualFile>> {
        self.layers.clone()
    }

    /// Not in the ported source, which makes one query and cuts its count of sectors to
    /// 32 bits: one query for each 4,294,967,295 sectors of the range.
    fn lookup_sectors(&self, begin_blk: u64, end_blk: u64) -> Vec<SegmentMapping> {
        let mut mappings = Vec::new();
        let mut blk = begin_blk;
        while blk < end_blk {
            let count = u32::try_from(end_blk - blk).unwrap_or(u32::MAX);
            self.index.lookup(Segment::new(blk, count), &mut mappings);
            blk += u64::from(count);
        }
        mappings
    }

    pub fn data_stat(&self) -> DataStat {
        let mappings = self.lookup_sectors(0, self.virtual_size.div_ceil(ALIGNMENT));
        let valid_blocks: u64 = mappings
            .iter()
            .map(|m| m.length() as u64 * (!m.zeroed as u64))
            .sum();
        let valid = valid_blocks * ALIGNMENT;
        DataStat {
            total_data_size: valid,
            valid_data_size: valid,
        }
    }

    pub fn seek_data(&self, begin: u64, end: u64, segs: &mut Vec<Segment>) -> Result<usize> {
        if end <= begin {
            return Ok(0);
        }
        let begin_blk = begin / ALIGNMENT;
        let end_blk = end.div_ceil(ALIGNMENT);
        if end_blk <= begin_blk {
            return Ok(0);
        }
        let mappings = self.lookup_sectors(begin_blk, end_blk);
        for m in mappings {
            if m.zeroed {
                continue;
            }
            segs.push(Segment::new(m.offset(), m.length()));
        }
        Ok(segs.len())
    }

    pub(super) fn from_merged_layers(
        layers: Vec<Arc<dyn VirtualFile>>,
        merged: Arc<ReadOnlyIndex>,
        virtual_size: u64,
        uuids: Vec<Uuid>,
        file_type: LSMTFileType,
    ) -> Self {
        Self {
            index: merged.clone(),
            index_view: Some(merged),
            layers,
            virtual_size,
            max_io_size: AtomicUsize::new(MAX_IO_SIZE),
            max_concurrent_segment_reads: AtomicUsize::new(MAX_CONCURRENT_SEGMENT_READS),
            uuids,
            file_type,
        }
    }

    /// Core read logic that reads directly into the caller-provided buffer,
    /// avoiding intermediate allocations.
    ///
    /// The per-layer read is provided by `reader`.
    async fn read_internal_into_generic<R: FileReader>(
        &self,
        reader: &R,
        offset: u64,
        dst: &mut [u8],
    ) -> Result<usize> {
        check_alignment(offset, dst.len())?;

        if offset >= self.virtual_size {
            return Ok(0);
        }
        let read_len = std::cmp::min(dst.len() as u64, self.virtual_size - offset) as usize;
        if read_len == 0 {
            return Ok(0);
        }

        let buf = dst
            .get_mut(..read_len)
            .context("read length is past the buffer")?;
        let mut remaining = read_len;
        let mut curr_offset = offset;
        let mut buf_pos = 0;
        let max_io_size = self.max_io_size.load(Ordering::Acquire);
        let max_reads = self.max_concurrent_segment_reads.load(Ordering::Acquire);

        struct ReadOp {
            layer_idx: usize,
            phys_offset: u64,
            buf_offset: usize,
            len: usize,
        }

        while remaining > 0 {
            let (step, sectors) = read_step(remaining, max_io_size);
            let step_buf = buf
                .get_mut(buf_pos..buf_pos + step)
                .context("read step is past the buffer")?;

            let begin_blk = curr_offset / ALIGNMENT;
            let count_blk = u64::from(sectors);
            let query_segment = Segment::new(begin_blk, sectors);

            let mut mappings: Vec<SegmentMapping> = Vec::new();
            self.index.lookup(query_segment, &mut mappings);

            let mut current_blk = begin_blk;
            let end_blk = begin_blk + count_blk;
            let mut ops: Vec<ReadOp> = Vec::new();

            for m in mappings {
                if m.offset() > current_blk {
                    let hole_blks = m.offset() - current_blk;
                    let hole_bytes = (hole_blks * ALIGNMENT) as usize;

                    let local_rel = ((current_blk - begin_blk) * ALIGNMENT) as usize;
                    let fill_len = min(hole_bytes, step.saturating_sub(local_rel));
                    if fill_len > 0 {
                        step_buf
                            .get_mut(local_rel..local_rel + fill_len)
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
                let actual_copy_len = min(chunk_bytes, step - local_rel);

                if m.zeroed {
                    step_buf
                        .get_mut(local_rel..local_rel + actual_copy_len)
                        .context("read range is past the buffer")?
                        .fill(0);
                } else {
                    let phys_offset = m.moffset * ALIGNMENT;
                    let layer_idx = m.tag as usize;
                    if layer_idx >= self.layers.len() {
                        bail!("Layer index {} out of range", layer_idx);
                    }
                    if let Some(prev) = ops.last_mut()
                        && prev.layer_idx == layer_idx
                        && prev.buf_offset + prev.len == local_rel
                        && prev.phys_offset.checked_add(prev.len as u64) == Some(phys_offset)
                    {
                        prev.len += actual_copy_len;
                        current_blk = m.end();
                        continue;
                    }
                    ops.push(ReadOp {
                        layer_idx,
                        phys_offset,
                        buf_offset: local_rel,
                        len: actual_copy_len,
                    });
                }
                current_blk = m.end();
            }

            if current_blk < end_blk {
                let local_rel = ((current_blk - begin_blk) * ALIGNMENT) as usize;
                if local_rel < step {
                    step_buf
                        .get_mut(local_rel..step)
                        .context("read range is past the buffer")?
                        .fill(0);
                }
            }

            if let [op] = ops.as_slice() {
                read_exact(
                    reader,
                    self.layer(op.layer_idx)?,
                    op.phys_offset,
                    step_buf
                        .get_mut(op.buf_offset..op.buf_offset + op.len)
                        .context("read range is past the buffer")?,
                )
                .await?;
            } else if ops.len() >= 2 {
                let mut cursor = 0usize;
                let mut rest = step_buf;
                // Bound concurrent in-flight reads per step so heavily fragmented
                // requests cannot exhaust the fd or memory budget.
                for chunk in ops.chunks(max_reads) {
                    if let [op] = chunk {
                        let (_, after_gap) = rest.split_at_mut(op.buf_offset - cursor);
                        let (target, tail) = after_gap.split_at_mut(op.len);
                        cursor = op.buf_offset + op.len;
                        rest = tail;
                        read_exact(reader, self.layer(op.layer_idx)?, op.phys_offset, target)
                            .await?;
                        continue;
                    }
                    let mut futs = Vec::with_capacity(chunk.len());
                    for op in chunk {
                        let (_, after_gap) = rest.split_at_mut(op.buf_offset - cursor);
                        let (target, tail) = after_gap.split_at_mut(op.len);
                        cursor = op.buf_offset + op.len;
                        rest = tail;
                        futs.push(read_exact(
                            reader,
                            self.layer(op.layer_idx)?,
                            op.phys_offset,
                            target,
                        ));
                    }
                    // Wait for every in-flight read in this batch before returning an
                    // error.
                    let results = futures_util::future::join_all(futs).await;
                    for result in results {
                        result?;
                    }
                }
            }

            remaining -= step;
            curr_offset += step as u64;
            buf_pos += step;
        }

        Ok(read_len)
    }

    /// Not in the ported source, which indexes `layers`.
    fn layer(&self, layer_idx: usize) -> Result<&dyn VirtualFile> {
        self.layers
            .get(layer_idx)
            .map(AsRef::as_ref)
            .with_context(|| format!("Layer index {layer_idx} out of range"))
    }

    async fn read_internal_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.read_internal_into_generic(&DirectRead, offset, dst)
            .await
    }
}

#[async_trait]
impl VirtualFile for LSMTReadOnlyFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        // The length asked for, as `read_at_into` checks it: the cut below can leave
        // whole sectors of a length that has a part of one.
        check_alignment(offset, len)?;
        if offset >= self.virtual_size {
            return Ok(Bytes::new());
        }
        let read_len = std::cmp::min(len as u64, self.virtual_size - offset) as usize;
        // NOTE: zeroed() means hole regions will be zeroed twice (once here, once
        // in read_internal_into). This is acceptable because read_at is not the
        // hot path in ublk — that uses read_at_into which avoids this allocation
        // entirely.
        let mut buffer = BytesMut::zeroed(read_len);
        let n = self.read_internal_into(offset, &mut buffer).await?;
        buffer.truncate(n);
        Ok(buffer.freeze())
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        if dst.is_empty() {
            return Ok(0);
        }
        self.read_internal_into(offset, dst).await
    }

    async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
        bail!("File is read-only")
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.virtual_size)
    }
}
