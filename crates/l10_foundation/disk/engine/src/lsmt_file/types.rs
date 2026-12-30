// Ported from AgentENV storage/overlaybd/src/lsmt/file/types.rs L1-22 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/types.rs L77-88 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/types.rs L108-155 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/types.rs L166-242 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/types.rs L279-306 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/util/src/compact_writer.rs L5-10 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use crate::lsmt_file::error::{Context, Result, SealError, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;

use crate::lsmt_file::io::virtual_file::VirtualFile;

pub(super) const ALIGNMENT: u64 = 512;
pub(super) const ALIGNMENT_USIZE: usize = 512;
pub(super) const HEADER_SIZE: u64 = 4096;
pub(super) const MAX_IO_SIZE: usize = 4 * 1024 * 1024; // 4MB
pub(super) const ALIGNMENT_4K: usize = 4096;
pub(super) const PARALLEL_LOAD_INDEX: usize = 32;

pub const MAX_STACK_LAYERS: usize = 255;

/// The most mappings that the index of a sealed layer can have. The load of a sealed layer
/// refuses a count above it, so a seal must never write more. The count is read from the
/// layer file itself. A layer of 1 TiB that was written in pieces of 4 KiB that did not
/// merge has this many mappings: its virtual size / 4096. It bounds one load, not the sum
/// of the loads.
pub(super) const MAX_SEALED_INDEX_MAPPINGS: u64 = 268_435_456;

/// What the parent field of a header says.
#[derive(Debug, Clone, Copy)]
pub(super) enum ParentField {
    /// The field is all zero, or it holds the nil uuid as `create` writes it.
    Absent,
    Named(Uuid),
    /// Any other bytes: a base cannot be told from a layer that lost its parent.
    Malformed,
}

impl ParentField {
    pub(super) fn named(self) -> Option<Uuid> {
        match self {
            Self::Named(uuid) => Some(uuid),
            Self::Absent | Self::Malformed => None,
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct ReadOnlyLayerMetadata {
    pub(super) uuid: Uuid,
    pub(super) parent: ParentField,
    pub(super) virtual_size: u64,
    pub(super) index_offset: u64,
    pub(super) index_size: u64,
}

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

#[derive(Debug)]
pub(super) enum WriteFragment {
    // Hybrid in-place writes intentionally share Sparse durability semantics:
    // they overwrite the only physical upper copy and can expose a torn block
    // after host crash. Snapshot correctness relies on upper-layer quiesce/sync.
    InPlace {
        data_offset: usize,
        len: usize,
        phys_offset: u64,
    },
    // Writing retained space must also publish a non-zero mapping. InPlace
    // alone would leave this range reading as zero, including after reopen.
    ReuseZero {
        logical_offset: u64,
        data_offset: usize,
        len: usize,
        phys_offset: u64,
    },
    Append {
        logical_offset: u64,
        data_offset: usize,
        len: usize,
    },
}

pub(super) struct AppendDigestTracker {
    hasher: Sha256,
    pub(super) offset: u64,
}

impl AppendDigestTracker {
    pub(super) async fn from_header(file: &Arc<dyn VirtualFile>) -> Result<Self> {
        let mut raw = vec![0u8; HEADER_SIZE as usize];
        let read = file.read_at_into(0, &mut raw).await?;
        ensure!(
            read == HEADER_SIZE as usize,
            "short read while initializing append digest tracker: expected {HEADER_SIZE}, got {read}"
        );
        let mut hasher = Sha256::new();
        hasher.update(&raw);
        Ok(Self {
            hasher,
            offset: HEADER_SIZE,
        })
    }

    pub(super) fn absorb(&mut self, offset: u64, data: &[u8]) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        ensure!(
            offset == self.offset,
            "append digest tracker saw out-of-order write at {offset}, expected {}",
            self.offset
        );
        self.hasher.update(data);
        self.offset = self
            .offset
            .checked_add(data.len() as u64)
            .context("append digest size overflow")?;
        Ok(())
    }

    pub(super) fn descriptor(&self) -> LayerDescriptor {
        LayerDescriptor {
            digest: format!("sha256:{}", hex::encode(self.hasher.clone().finalize())),
            size: self.offset,
        }
    }

    /// SHA-256 of all bytes absorbed so far. The call clones the hasher and does not change
    /// the tracker.
    #[cfg(test)]
    pub(super) fn digest(&self) -> [u8; 32] {
        self.hasher.clone().finalize().into()
    }
}

/// What the owner of a layer holds of its seal in a durable record of its own, written
/// after the seal and its sync have ended. A read-only open takes a file only where it
/// matches.
///
/// Take neither value from the layer file, its size or its blocks: a write file that was
/// never sealed holds what its writer put there, and that can look like a sealed layer.
/// The library cannot tell where the values come from.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SealProof {
    uuid: Uuid,
    file_size: u64,
}

impl SealProof {
    /// The uuid of the sealed layer and the size of its file in bytes. Refuses the nil
    /// uuid with [`SealError::NilUuid`].
    pub fn new(uuid: Uuid, file_size: u64) -> Result<Self, SealError> {
        if uuid.is_nil() {
            return Err(SealError::NilUuid);
        }
        Ok(Self { uuid, file_size })
    }

    pub fn uuid(&self) -> Uuid {
        self.uuid
    }

    pub fn file_size(&self) -> u64 {
        self.file_size
    }
}

/// A layer file together with the proof that it was sealed.
#[derive(Clone)]
pub struct SealedLayer {
    pub file: Arc<dyn VirtualFile>,
    pub proof: SealProof,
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

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LayerDescriptor {
    pub digest: String,
    pub size: u64,
}
