// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L1-26 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L267-562 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L605-638 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L681-691 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L1550-1553 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L1637-1639 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L1809-1809 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use super::helper::*;
use super::types::*;
use crate::lsmt_file::error::{Context, Result, bail, ensure};
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer};
use crate::lsmt_index::index::{ComboIndex, MutableIndex, ReadOnlyIndex, Segment};

/// Not in the ported source: the largest `max_io_size`, in bytes. One piece of a write is
/// one mapping of the index, and a mapping holds at most `Segment::MAX_LENGTH` sectors, so
/// this is the largest multiple of 4096 that is at most that many sectors.
const MAX_IO_SIZE_LIMIT: usize =
    Segment::MAX_LENGTH as usize * ALIGNMENT_USIZE / ALIGNMENT_4K * ALIGNMENT_4K;

// The size that `open` and `create` start with is inside the limit.
const _: () = assert!(MAX_IO_SIZE <= MAX_IO_SIZE_LIMIT);

pub struct LSMTFile {
    pub(super) index: Arc<RwLock<ComboIndex>>,
    /// the layers order is as following:
    /// [top layer, top - 1 layer, ... , bottom layer, rw (i.e., upper) layer].
    /// Top means the newest (the direct parent of upper) and the bottom means the oldest (base layer)
    pub(super) layers: Vec<Arc<dyn VirtualFile>>,
    rw_tag: usize,
    pub(super) max_io_size: AtomicUsize,
    /// The order of uuids is similar to [layers][Self::layers]
    pub(super) uuids: Vec<Uuid>,
    file_type: LSMTFileType,
    pub(super) group_commit_size: AtomicUsize,
    /// Chunk size in bytes for `fallocate` preallocation of `O_DIRECT` hybrid
    /// RW data files (`0` disables preallocation and 4 KiB append alignment).
    prealloc_chunk_size: AtomicU64,
}

impl LSMTFile {
    pub fn index(&self) -> Arc<RwLock<ComboIndex>> {
        self.index.clone()
    }

    fn rw_layout_from_header(header: &HeaderTrailer) -> Result<RwLayout> {
        let is_sparse_rw = header.is_sparse_rw();
        let is_hybrid_rw = header.is_hybrid_rw();
        match (is_sparse_rw, is_hybrid_rw) {
            (false, false) => Ok(RwLayout::LogStructured),
            (true, false) => Ok(RwLayout::Sparse),
            (false, true) => Ok(RwLayout::HybridLogStructured),
            (true, true) => bail!("invalid RW header: sparse and hybrid flags are both set"),
        }
    }

    /// Cuts a partial mapping from the index file of a log-structured upper.
    /// Returns whether anything was cut.
    pub async fn truncate_torn_index_tail(index_file: &Arc<dyn VirtualFile>) -> Result<bool> {
        let size = index_file.size().await?;
        ensure!(
            size >= HEADER_SIZE,
            "index file is smaller than its header: {size} bytes"
        );
        let torn = (size - HEADER_SIZE) % size_of::<DiskSegmentMapping>() as u64;
        if torn == 0 {
            return Ok(false);
        }
        index_file.truncate(size - torn).await?;
        Ok(true)
    }

    // NOTE: the lower_layers order is as following:
    // [top layer, top - 1 layer, ... , bottom layer].
    // Top means the newest (the direct parent of upper) and the bottom means the oldest (base layer).
    pub async fn open(
        rw_data_file: Arc<dyn VirtualFile>,
        rw_index_file: Option<Arc<dyn VirtualFile>>,
        lower_index: Option<Arc<ReadOnlyIndex>>,
        mut lower_layers: Vec<Arc<dyn VirtualFile>>,
    ) -> Result<Self> {
        let data_file_size = rw_data_file.size().await?;

        let header = verify_ht(&rw_data_file, false, data_file_size).await?;
        let rw_layout = Self::rw_layout_from_header(&header)?.ensure_supported()?;

        if data_file_size >= HEADER_SIZE + 4096
            && verify_ht(&rw_data_file, true, data_file_size).await.is_ok()
        {
            bail!("Cannot open a Sealed LSMT file in RW mode.");
        }

        let rw_tag = lower_layers.len();
        lower_layers.push(rw_data_file.clone());
        let mut uuids = vec![Uuid::nil(); rw_tag];
        let rw_uuid = parse_uuid_field(&header.uuid).unwrap_or_else(Uuid::nil);
        uuids.push(rw_uuid);

        let mut mutable_index = MutableIndex::new();

        if rw_layout == RwLayout::Sparse && rw_index_file.is_none() {
            // Redundant with the `ensure_supported` above, and kept anyway: the
            // hazard is not "this layout is Sparse", it is "we are about to let
            // an extent map tell us which blocks this layer owns". Guarding the
            // point where that trust is actually placed keeps the check attached
            // to the reason it exists, so a future refactor of the layout
            // plumbing cannot quietly drop it. See
            // `create_mappings_from_sparse` for why its other caller
            // (raw-image packaging) is deliberately not gated.
            ensure!(
                crate::lsmt_file::sys::sparse_extents_are_reliable(),
                "cannot recover a sparse upper's index on this platform: it does \
                 not guarantee that unwritten regions are reported as holes, so \
                 the extent map cannot tell us which blocks the upper owns, and \
                 over-reported blocks would mask the lower layers with zeros"
            );
            let mappings = create_mappings_from_sparse(&rw_data_file, HEADER_SIZE).await?;
            for m in mappings {
                mutable_index.insert(m)?;
            }
        } else if let Some(ref idx_file) = rw_index_file {
            Self::truncate_torn_index_tail(idx_file).await?;
            let idx_file_size = idx_file.size().await?;
            if idx_file_size > HEADER_SIZE {
                let mapping_area_size = idx_file_size - HEADER_SIZE;
                let stride = size_of::<DiskSegmentMapping>() as u64;
                let count = mapping_area_size / stride;
                let mappings =
                    load_index_and_reset_tags(idx_file, HEADER_SIZE, count as usize).await?;

                for m in mappings {
                    mutable_index.insert(m)?;
                }
            }
        } else {
            bail!("missing index file for non-sparse LSMT open");
        }

        let combo_index = ComboIndex::new(mutable_index, lower_index, rw_tag)?;
        let file_type = rw_layout.file_type();

        Ok(Self {
            index: Arc::new(RwLock::new(combo_index)),
            layers: lower_layers,
            rw_tag,
            max_io_size: AtomicUsize::new(MAX_IO_SIZE),
            uuids,
            file_type,
            group_commit_size: AtomicUsize::new(0),
            prealloc_chunk_size: AtomicU64::new(0),
        })
    }

    pub async fn create(
        rw_data_file: Arc<dyn VirtualFile>,
        rw_index_file: Option<Arc<dyn VirtualFile>>,
        virtual_size: u64,
        sparse_rw: bool,
    ) -> Result<Self> {
        let uuid = Uuid::now_v7();
        // Legacy helper retained for existing tests/callers. Hybrid creation
        // must use create_file_rw/LayerInfo so the full RwLayout is explicit.
        Self::create_with_metadata(
            rw_data_file,
            rw_index_file,
            virtual_size,
            if sparse_rw {
                RwLayout::Sparse
            } else {
                RwLayout::LogStructured
            },
            uuid,
            None,
            None,
        )
        .await
    }

    pub(super) async fn create_with_metadata(
        rw_data_file: Arc<dyn VirtualFile>,
        rw_index_file: Option<Arc<dyn VirtualFile>>,
        virtual_size: u64,
        rw_layout: RwLayout,
        uuid: Uuid,
        parent_uuid: Option<Uuid>,
        user_tag: Option<&[u8]>,
    ) -> Result<Self> {
        let rw_layout = rw_layout.ensure_supported()?;
        // Not in the ported source, whose sum is unchecked: the size of the data file of
        // a sparse upper is refused past `u64::MAX`, before a byte is written.
        let sparse_data_size = if rw_layout == RwLayout::Sparse {
            let size = virtual_size.checked_add(HEADER_SIZE);
            Some(size.context("sparse RW virtual size overflow")?)
        } else {
            None
        };
        let header = rw_header(virtual_size, rw_layout, uuid, parent_uuid, user_tag)?;
        write_header_block(&rw_data_file, &header).await?;

        if let Some(size) = sparse_data_size {
            rw_data_file.truncate(size).await?;
        } else {
            ensure!(
                rw_index_file.is_some(),
                "missing index file for non-sparse LSMT create"
            );
        }
        if let Some(ref idx_file) = rw_index_file {
            let mut idx_header = header;
            idx_header.set_index_file();
            idx_header.set_unsealed_index_offset();
            write_header_block(idx_file, &idx_header).await?;
        }

        let mutable_index = MutableIndex::new();
        let rw_tag = 0;
        let combo_index = ComboIndex::new(mutable_index, None, 0)?;

        let file_type = rw_layout.file_type();

        Ok(Self {
            index: Arc::new(RwLock::new(combo_index)),
            layers: vec![rw_data_file],
            rw_tag,
            max_io_size: AtomicUsize::new(MAX_IO_SIZE),
            uuids: vec![uuid],
            file_type,
            group_commit_size: AtomicUsize::new(0),
            prealloc_chunk_size: AtomicU64::new(0),
        })
    }

    pub fn file_type(&self) -> LSMTFileType {
        self.file_type
    }

    pub fn set_max_io_size(&self, size: usize) -> Result<()> {
        ensure!(
            size != 0 && size.is_multiple_of(ALIGNMENT_4K),
            "size {size} must be non-zero and aligned to 4K"
        );
        // Not in the ported source: a larger piece of a write does not fit one mapping.
        ensure!(
            size <= MAX_IO_SIZE_LIMIT,
            "size {size} is above {MAX_IO_SIZE_LIMIT}, the largest size of one I/O"
        );
        self.max_io_size.store(size, Ordering::Release);
        Ok(())
    }

    pub fn get_max_io_size(&self) -> usize {
        self.max_io_size.load(Ordering::Acquire)
    }

    pub fn set_index_group_commit(&self, buffer_size: usize) -> Result<()> {
        self.group_commit_size.store(buffer_size, Ordering::Release);
        Ok(())
    }

    /// Enable chunked `fallocate` preallocation and 4 KiB append alignment for
    /// `O_DIRECT` `HybridReadWrite` uppers (`0` disables both).
    pub fn set_prealloc_chunk_size(&self, chunk_bytes: u64) {
        self.prealloc_chunk_size
            .store(chunk_bytes, Ordering::Release);
    }

    pub fn get_prealloc_chunk_size(&self) -> u64 {
        self.prealloc_chunk_size.load(Ordering::Acquire)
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

    pub fn lower_count(&self) -> usize {
        self.rw_tag
    }

    pub fn get_index_group_commit_size(&self) -> usize {
        self.group_commit_size.load(Ordering::Acquire)
    }
}
