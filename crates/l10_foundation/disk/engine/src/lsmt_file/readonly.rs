// Ported from AgentENV storage/overlaybd/src/lsmt/file/readonly.rs L1-66 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readonly.rs L117-188 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readonly.rs L196-394 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readonly.rs L405-438 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readonly.rs L474-474 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use super::helper::*;
use super::read_plan::{Part, read_mappings};
use super::stand_ins::StandIns;
use super::types::*;
use crate::lsmt_file::error::{Context, Result, bail, ensure};
use async_trait::async_trait;
use bytes::Bytes;
use std::cmp::min;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use uuid::Uuid;

use crate::lsmt_file::io::vfile_io::{DirectRead, FileReader};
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
    /// For each layer, in the order of `uuids`, the ids that it stands in for.
    pub(super) stand_ins: Vec<Option<StandIns>>,
    /// Not in the ported source: the size that the trailer of each layer gives, in the
    /// order of `uuids`. `None` for a layer whose trailer was not read for this file.
    pub(super) layer_virtual_sizes: Vec<Option<u64>>,
    file_type: LSMTFileType,
}

impl LSMTReadOnlyFile {
    /// Opens one sealed layer. Its header and its trailer must agree, and both must match
    /// the proof: [`SealError`](crate::lsmt_file::error::SealError) says what does not.
    pub async fn open(layer: SealedLayer) -> Result<Self> {
        let metadata = read_sealed_metadata(&layer).await?;
        let file = layer.file;

        let index =
            load_sealed_layer_view(&file, metadata.index_offset, metadata.index_size).await?;
        let index = Arc::new(index.with_size(metadata.virtual_size / ALIGNMENT));

        Ok(Self {
            index: index.clone(),
            index_view: Some(index),
            layers: vec![file],
            virtual_size: metadata.virtual_size,
            max_io_size: AtomicUsize::new(MAX_IO_SIZE),
            max_concurrent_segment_reads: AtomicUsize::new(MAX_CONCURRENT_SEGMENT_READS),
            uuids: vec![metadata.uuid],
            layer_virtual_sizes: vec![Some(metadata.virtual_size)],
            stand_ins: vec![metadata.stand_ins],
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

    /// Not in the ported source: the size of the volume that the layer
    /// `layer_idx` was sealed for, counted as in [`Self::get_uuid`]. An error past the
    /// last layer, and for a lower layer of [`super::LSMTFile::close_seal_onto_lowers`].
    pub fn get_layer_virtual_size(&self, layer_idx: usize) -> Result<u64> {
        self.layer_virtual_sizes
            .get(layer_idx)
            .copied()
            .flatten()
            .context(format!("no size for layer_idx {layer_idx}"))
    }

    /// The ids that the layer at `layer_idx` stands in for, counted as [`Self::get_uuid`]
    /// counts, from the newest at 0: those of the proof that opened it. `None` for a layer
    /// that stands in for none, and past the last layer.
    pub fn stand_ins(&self, layer_idx: usize) -> Option<StandIns> {
        self.stand_ins.get(layer_idx).copied().flatten()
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
        // Not in the ported source, which looks up to `end`: past the virtual size there is
        // nothing to read, and a large `end` takes many queries.
        let end = end.min(self.virtual_size);
        if end <= begin {
            return Ok(segs.len());
        }
        let begin_blk = begin / ALIGNMENT;
        let end_blk = end.div_ceil(ALIGNMENT);
        if end_blk <= begin_blk {
            return Ok(segs.len());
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
        stand_ins: Vec<Option<StandIns>>,
        layer_virtual_sizes: Vec<Option<u64>>,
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
            stand_ins,
            layer_virtual_sizes,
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

        while remaining > 0 {
            let (step, sectors) = read_step(remaining, max_io_size);
            let step_buf = buf
                .get_mut(buf_pos..buf_pos + step)
                .context("read step is past the buffer")?;

            let begin_blk = curr_offset / ALIGNMENT;
            let mut mappings: Vec<SegmentMapping> = Vec::new();
            self.index
                .lookup(Segment::new(begin_blk, sectors), &mut mappings);
            read_mappings(
                reader,
                &self.layers,
                mappings,
                begin_blk,
                max_reads,
                step_buf,
                Part::All,
            )
            .await?;

            remaining -= step;
            curr_offset += step as u64;
            buf_pos += step;
        }

        Ok(read_len)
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
        // NOTE: hole regions are zeroed twice (once here, once in
        // read_internal_into). This is acceptable because read_at is not the hot
        // path in ublk — that uses read_at_into which avoids this allocation
        // entirely.
        let mut buffer = zeroed_buffer(read_len)?;
        let n = self.read_internal_into(offset, &mut buffer).await?;
        buffer.truncate(n);
        Ok(Bytes::from(buffer))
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
