//! The read-only opens for the layers that these tests make. Each takes the proof from the
//! file under test. A caller of the library must not do that (see `SealProof`): a test of
//! what the proof refuses, or one that counts the reads of an open, passes its own.

use crate::lsmt_file::error::Result;
use crate::lsmt_file::helper::parse_uuid_field;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{self, LSMTReadOnlyFile, SealProof, SealedLayer};
use crate::lsmt_index::format::HeaderTrailer;
use crate::lsmt_index::index::ReadOnlyIndex;
use std::sync::Arc;
use uuid::Uuid;
use zerocopy::FromBytes;

/// `file` with the proof that its size and its header give. A file that gives neither
/// still gets a proof, so that the open and not this function says what is wrong with it.
pub(in crate::lsmt_file) async fn layer_of(file: Arc<dyn VirtualFile>) -> SealedLayer {
    // A proof names no empty file.
    let file_size = file.size().await.unwrap_or(0).max(1);
    let mut block = vec![0; 4096];
    let read = file.read_at_into(0, &mut block).await.unwrap_or(0);
    let uuid = block
        .get(..read)
        .and_then(|bytes| HeaderTrailer::read_from_prefix(bytes).ok())
        .and_then(|(header, _)| parse_uuid_field(&{ header.uuid }))
        .filter(|uuid| !uuid.is_nil())
        .unwrap_or_else(Uuid::now_v7);
    let proof = SealProof::new(uuid, file_size).unwrap();
    SealedLayer { file, proof }
}

pub(super) async fn layers_of(files: &[Arc<dyn VirtualFile>]) -> Vec<SealedLayer> {
    let mut layers = Vec::with_capacity(files.len());
    for file in files {
        layers.push(layer_of(file.clone()).await);
    }
    layers
}

pub(super) async fn open_file_ro(file: Arc<dyn VirtualFile>) -> Result<LSMTReadOnlyFile> {
    lsmt_file::open_file_ro(layer_of(file).await).await
}

/// The open that compares no parent: most layers of these tests name none. The tests of
/// the parent check call `open_files_ro` of the library.
pub(super) async fn open_files_ro(files: &[Arc<dyn VirtualFile>]) -> Result<LSMTReadOnlyFile> {
    lsmt_file::open_files_ro_unchecked(&layers_of(files).await).await
}

pub(super) async fn open_file_index(file: Arc<dyn VirtualFile>) -> Result<ReadOnlyIndex> {
    lsmt_file::open_file_index(layer_of(file).await).await
}
