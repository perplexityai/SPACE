// Ported from AgentENV storage/overlaybd/src/lsmt/file/types.rs L1-22 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/types.rs L108-155 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/types.rs L237-242 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/types.rs L279-306 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use crate::lsmt_file::error::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use uuid::Uuid;

use crate::lsmt_file::io::virtual_file::VirtualFile;

pub(super) const ALIGNMENT: u64 = 512;
pub(super) const ALIGNMENT_USIZE: usize = 512;
pub(super) const HEADER_SIZE: u64 = 4096;
pub(super) const MAX_IO_SIZE: usize = 4 * 1024 * 1024; // 4MB
pub(super) const ALIGNMENT_4K: usize = 4096;

pub const MAX_STACK_LAYERS: usize = 255;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LSMTFileType {
    ReadOnly = 0,
    ReadWrite = 1,
    SparseReadWrite = 2,
    HybridReadWrite = 3,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RwLayout {
    LogStructured,
    Sparse,
    HybridLogStructured,
}

impl RwLayout {
    pub(super) fn file_type(self) -> LSMTFileType {
        match self {
            RwLayout::LogStructured => LSMTFileType::ReadWrite,
            RwLayout::Sparse => LSMTFileType::SparseReadWrite,
            RwLayout::HybridLogStructured => LSMTFileType::HybridReadWrite,
        }
    }

    /// Reject a layout the current platform cannot support.
    ///
    /// `Sparse` pre-sizes the upper to the whole virtual disk and recovers "which
    /// blocks were written" from the filesystem's extent map, so it only works
    /// where unwritten regions are guaranteed to be reportable holes — see
    /// [`crate::lsmt_file::sys::sparse_extents_are_reliable`].
    ///
    /// Called from every entry point that creates *or* opens an upper, not just
    /// from the recovery scan in `create_mappings_from_sparse`. Guarding only the
    /// scan would let an unsupported platform create a sparse upper, write to it
    /// successfully, and then fail to reopen it on the next restart — surfacing
    /// the problem after the data is already there instead of before.
    pub(super) fn ensure_supported(self) -> Result<Self> {
        ensure!(
            self != RwLayout::Sparse || crate::lsmt_file::sys::sparse_extents_are_reliable(),
            "sparse RW layout is not supported on this platform: it does not \
             guarantee that unwritten regions are reported as holes, so the \
             upper's extent map cannot be used to recover which blocks were \
             written"
        );
        Ok(self)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct DataStat {
    pub total_data_size: u64,
    pub valid_data_size: u64,
}

#[derive(Clone)]
pub struct LayerInfo {
    pub fdata: Arc<dyn VirtualFile>,
    pub findex: Option<Arc<dyn VirtualFile>>,
    pub virtual_size: u64,
    pub parent_uuid: Option<Uuid>,
    pub uuid: Uuid,
    pub user_tag: Option<Vec<u8>>,
    pub rw_layout: RwLayout,
}

impl LayerInfo {
    pub fn new(
        fdata: Arc<dyn VirtualFile>,
        findex: Option<Arc<dyn VirtualFile>>,
        virtual_size: u64,
    ) -> Self {
        Self {
            fdata,
            findex,
            virtual_size,
            parent_uuid: None,
            uuid: Uuid::now_v7(),
            user_tag: None,
            rw_layout: RwLayout::LogStructured,
        }
    }
}
