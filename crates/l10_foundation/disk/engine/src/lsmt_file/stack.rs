// Ported from AgentENV storage/overlaybd/src/lsmt/file/stack.rs L1-33 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/stack.rs L35-157 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/stack.rs L265-364 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use super::helper::*;
use super::readonly::LSMTReadOnlyFile;
use super::readwrite::LSMTFile;
use super::types::*;
use crate::lsmt_file::error::{Context, FileError, FileErrorKind, ParentError, Result, ensure};
use crate::lsmt_file::types::ALIGNMENT;
use futures_util::stream::{self, StreamExt};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use uuid::Uuid;

use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_index::index::ReadOnlyIndex;

/// The two files must be fresh and held by nobody else: see [`LSMTFile::create`].
pub async fn create_file_rw(args: LayerInfo) -> Result<LSMTFile> {
    LSMTFile::create_with_metadata(
        args.fdata.clone(),
        args.findex.clone(),
        args.virtual_size,
        args.rw_layout,
        args.uuid,
        args.parent_uuid,
        args.user_tag.as_deref(),
    )
    .await
}

/// One open for write at a time; the caller holds the lock. Do not write an older file object
/// of the same two files after this call, and have no write of it waiting: a write that this
/// file has acknowledged could be lost.
pub async fn open_file_rw(
    fdata: Arc<dyn VirtualFile>,
    findex: Option<Arc<dyn VirtualFile>>,
) -> Result<LSMTFile> {
    LSMTFile::open(fdata, findex, None, vec![]).await
}

/// [`LSMTReadOnlyFile::open`].
pub async fn open_file_ro(layer: SealedLayer) -> Result<LSMTReadOnlyFile> {
    LSMTReadOnlyFile::open(layer).await
}

/// Open multiple sealed lower layers provided in bottom-to-top order.
///
/// The input slice must be ordered from the oldest/base layer to the newest
/// lower (the direct parent of the writable upper). The returned
/// [`LSMTReadOnlyFile`] normalizes this into its internal top-to-bottom layer
/// order before merging indexes.
fn validate_open_files_ro_inputs(layers: &[SealedLayer]) -> Result<()> {
    ensure!(!layers.is_empty(), "empty file list");
    ensure!(
        layers.len() <= MAX_STACK_LAYERS,
        "too many layers: {} > {}",
        layers.len(),
        MAX_STACK_LAYERS
    );
    Ok(())
}

async fn merge_readonly_indexes(
    files: &[Arc<dyn VirtualFile>],
    metadata: &[ReadOnlyLayerMetadata],
) -> Result<Arc<ReadOnlyIndex>> {
    ensure!(
        files.len() == metadata.len(),
        "readonly files/metadata length mismatch"
    );

    let s = stream::iter(
        files
            .iter()
            .cloned()
            .zip(metadata.iter().cloned())
            .enumerate(),
    )
    .map(|(layer_index, (file, metadata))| async move {
        let result = load_sealed_layer_index(&file, metadata.index_offset, metadata.index_size)
            .await
            .and_then(|mappings| {
                Ok(ReadOnlyIndex::new(mappings)?.with_size(metadata.virtual_size / ALIGNMENT))
            });
        (layer_index, result)
    })
    .buffer_unordered(files.len().min(PARALLEL_LOAD_INDEX))
    // Boxed: without it the compiler cannot prove that a caller's future is `Send`.
    .boxed()
    .collect::<Vec<_>>();
    let results = s.await;

    let mut ordered: Vec<Option<ReadOnlyIndex>> =
        std::iter::repeat_with(|| None).take(files.len()).collect();
    for (layer_index, result) in results {
        let slot = ordered
            .get_mut(layer_index)
            .context("readonly layer slot out of range")?;
        *slot = Some(result.context(format!("failed to load readonly layer {layer_index} index"))?);
    }

    let mut ro_indexes = Vec::with_capacity(files.len());
    for (layer_index, index) in ordered.into_iter().enumerate() {
        ro_indexes.push(index.context(format!(
            "parallel readonly index load returned missing layer slot {layer_index}"
        ))?);
    }
    ro_indexes.reverse();

    let refs: Vec<&ReadOnlyIndex> = ro_indexes.iter().collect();
    Ok(Arc::new(ReadOnlyIndex::merge(&refs)?))
}

fn build_readonly_stack_from_merged(
    files: &[Arc<dyn VirtualFile>],
    metadata: &[ReadOnlyLayerMetadata],
    merged: Arc<ReadOnlyIndex>,
) -> Result<LSMTReadOnlyFile> {
    ensure!(
        files.len() == metadata.len(),
        "readonly files/metadata length mismatch"
    );

    let mut virtual_size = 0u64;
    for layer in metadata {
        if layer.virtual_size > 0 {
            virtual_size = layer.virtual_size;
        }
    }

    let mut ro_layers: Vec<Arc<dyn VirtualFile>> = files.to_vec();
    let mut uuids: Vec<Uuid> = metadata.iter().map(|layer| layer.uuid).collect();
    // ReadOnlyIndex::merge tags layers top-to-bottom (tag 0 is newest), while
    // open_files_ro receives layers bottom-to-top. Keep the cached artifact hit
    // path on the same tag-to-layer invariant as the merge path.
    ro_layers.reverse();
    uuids.reverse();

    Ok(LSMTReadOnlyFile::from_merged_layers(
        ro_layers,
        merged,
        virtual_size,
        uuids,
        LSMTFileType::ReadOnly,
    ))
}

/// Opens sealed layers, given oldest first. Each is checked against its own proof, as
/// [`LSMTReadOnlyFile::open`] does, and each but the oldest must name the one before it as
/// its parent. The oldest must name none: one that does stands over layers that are not in
/// the list, whose sectors would read as zeros. [`ParentError`] says which rule does not
/// hold. [`open_files_ro_unchecked`] takes layers that do not name each other.
pub async fn open_files_ro(layers: &[SealedLayer]) -> Result<LSMTReadOnlyFile> {
    validate_open_files_ro_inputs(layers)?;
    let metadata = load_readonly_layers_metadata(layers).await?;
    // Not in the ported source, which compares no parent here.
    verify_chain(&metadata)?;
    merge_readonly_layers(layers, &metadata).await
}

/// [`open_files_ro`] without a check of any parent: the caller knows that the layers
/// belong together. A wrong layer gives the reads of another image, and no error.
pub async fn open_files_ro_unchecked(layers: &[SealedLayer]) -> Result<LSMTReadOnlyFile> {
    validate_open_files_ro_inputs(layers)?;
    let metadata = load_readonly_layers_metadata(layers).await?;
    merge_readonly_layers(layers, &metadata).await
}

fn verify_chain(metadata: &[ReadOnlyLayerMetadata]) -> Result<()> {
    for (below, (under, over)) in metadata.iter().zip(metadata.iter().skip(1)).enumerate() {
        let layer = below + 1;
        let declared = over
            .parent
            .named()
            .ok_or(ParentError::LayerNamesNoParent { layer })?;
        if declared != under.uuid {
            return Err(ParentError::LayerMismatch {
                layer,
                declared,
                below: under.uuid,
            }
            .into());
        }
    }
    if let Some(oldest) = metadata.first() {
        verify_base(oldest.parent)?;
    }
    Ok(())
}

/// Not in the ported source: the layers under the oldest one are missing, or its parent
/// field cannot say that there are none.
fn verify_base(parent: ParentField) -> Result<(), ParentError> {
    match parent {
        ParentField::Absent => Ok(()),
        ParentField::Named(declared) => Err(ParentError::BaseNamesParent { declared }),
        ParentField::Malformed => Err(ParentError::BaseParentMalformed),
    }
}

async fn merge_readonly_layers(
    layers: &[SealedLayer],
    metadata: &[ReadOnlyLayerMetadata],
) -> Result<LSMTReadOnlyFile> {
    let files: Vec<Arc<dyn VirtualFile>> = layers.iter().map(|layer| layer.file.clone()).collect();
    let merged = merge_readonly_indexes(&files, metadata).await?;
    build_readonly_stack_from_merged(&files, metadata, merged)
}

pub(super) async fn verify_layer_order(
    layers: &[Arc<dyn VirtualFile>],
    uuids: &[Uuid],
    start_layer: usize,
) -> Result<()> {
    ensure!(
        layers.len() == uuids.len(),
        "layers and uuids size mismatch"
    );
    if start_layer >= layers.len() {
        return Ok(());
    }

    let mut parent_uuid: Option<Uuid> = None;
    for (i, (layer, uuid)) in layers.iter().zip(uuids).enumerate().skip(start_layer) {
        if let Some(expected) = parent_uuid {
            ensure!(
                *uuid == expected,
                "parent uuid mismatch at layer {i}: got {}, expected {}",
                uuid,
                expected
            );
        }

        let size = layer.size().await?;
        // The trailer. An open refuses a layer whose header names another parent.
        let ht = verify_ht(layer, true, size).await?;
        let parent = parse_parent_field(&ht.parent_uuid);
        parent_uuid = parent.named();
        if i + 1 < layers.len() {
            ensure!(
                parent_uuid.is_some(),
                "layer {i} names no parent: its parent uuid field is empty, no uuid or the nil \
                 uuid, and a layer lies under it"
            );
        } else {
            verify_base(parent)?;
        }
    }
    Ok(())
}

/// The write file must name the newest lower layer as its parent. A write file that names
/// none is refused: nothing then says that the two belong together.
async fn verify_upper_parent(upper: &LSMTFile, lower_layers: &LSMTReadOnlyFile) -> Result<()> {
    let data = &upper.rw_data_file;
    let header = verify_ht(data, false, data.size().await?).await?;
    let declared = parse_parent_field(&header.parent_uuid)
        .named()
        .ok_or(ParentError::UpperNamesNoParent)?;
    let newest = lower_layers
        .uuids
        .first()
        .copied()
        .context("missing the uuid of the newest lower layer")?;
    if declared != newest {
        return Err(ParentError::Mismatch { declared, newest }.into());
    }
    Ok(())
}

// NOTE: the lower_layers.layers order is as following:
// [top layer, top - 1 layer, ... , bottom layer].
// Top means the newest (the direct parent of upper) and the bottom means the oldest (base layer).
/// The returned file opens the files of `upper_layer` again, after its write tasks have
/// ended. It takes `upper_layer`, also when it refuses: two objects over the same files
/// would give out the same places of them.
///
/// The parent that each layer names is checked, from the write file down, and the oldest
/// lower layer must name none. [`stack_files_unchecked`] takes layers that do not name each
/// other.
pub async fn stack_files(
    upper_layer: LSMTFile,
    lower_layers: &LSMTReadOnlyFile,
) -> Result<LSMTFile> {
    stack_files_from(&upper_layer, lower_layers, true).await
}

/// [`stack_files`] without a check of any parent: the caller knows that the layers belong
/// together. A wrong layer gives the reads of another image, and no error.
pub async fn stack_files_unchecked(
    upper_layer: LSMTFile,
    lower_layers: &LSMTReadOnlyFile,
) -> Result<LSMTFile> {
    stack_files_from(&upper_layer, lower_layers, false).await
}

/// [`stack_files`] on a write file that the caller keeps. Its tests read the state in
/// which the call leaves the first object.
///
/// The returned file opens the files of `upper_layer` again. The call waits for the writes,
/// seals and syncs of `upper_layer` that are in flight, and for an undo of its files, and
/// holds back the writes, seals and syncs that come while it runs. It also holds back the
/// reads of a hybrid or sparse upper; a read of a log-structured upper does not wait. The
/// call has no time limit: it waits as long as a write, a seal, a sync or an undo that
/// hangs. When it succeeds, every later write, seal and sync of `upper_layer` is an error,
/// also one that was waiting. When it fails or its future is dropped, `upper_layer` goes
/// on as before. The mark is in that object only: it does not stop another open of the
/// same files.
///
/// With `check_parents` it checks the parents as [`stack_files`] does, without it it does
/// what [`stack_files_unchecked`] does.
///
/// Once the call has succeeded, `read_at`, `read_at_into`, `data_stat` and `seek_data` of
/// `upper_layer` are refused too, with the message "moved: use the returned object". That holds
/// for every range, also an empty one or one past the end, and for a read that was waiting.
/// A read of a log-structured upper that began before the switch may still end with the old
/// bytes. `index`, `mapping_count`, `size` and `took_write` still answer from the old
/// object, the first two as it was at the call.
pub(super) async fn stack_files_from(
    upper_layer: &LSMTFile,
    lower_layers: &LSMTReadOnlyFile,
    check_parents: bool,
) -> Result<LSMTFile> {
    if check_parents {
        // From 0, so that every pair is compared. The source passes 1.
        verify_layer_order(&lower_layers.layers, &lower_layers.uuids, 0).await?;
        // Not in the ported source, which does not look at the parent of the write file.
        verify_upper_parent(upper_layer, lower_layers).await?;
    }
    // Not in the ported source, which gives such a write file the size of the lower
    // layers with `update_vsize`: that function is not ported.
    ensure!(
        upper_layer.virtual_size.load(Ordering::Acquire) != 0,
        "stack_files: the virtual size of the write file is 0; create the write file \
         with the virtual size of the volume"
    );
    // Not in the ported source, which opens the write file again without the layers
    // that it has.
    ensure!(
        upper_layer.lower_count() == 0,
        "stack_files: the write file has lower layers already"
    );
    // Not in the ported source: held to the end, so that no call of the first object runs
    // beside the open of the second one.
    let _held = upper_layer.hold_for_stack().await;
    // Not in the ported source: the second object over the files would not know that the
    // first one is sealed.
    upper_layer.ensure_can_be_stacked()?;
    let lower_index = lower_layers
        .index_view
        .clone()
        .ok_or_else(|| FileError::msg("missing lower readonly index"))?;
    let mut stacked = LSMTFile::open(
        upper_layer.rw_data_file.clone(),
        upper_layer.rw_index_file.clone(),
        Some(lower_index),
        lower_layers.layers.clone(),
    )
    .await?;

    stacked.max_io_size.store(
        upper_layer.max_io_size.load(Ordering::Acquire),
        Ordering::Release,
    );
    stacked.group_commit_size.store(
        upper_layer.group_commit_size.load(Ordering::Acquire),
        Ordering::Release,
    );
    stacked.set_prealloc_chunk_size(upper_layer.get_prealloc_chunk_size());
    let mut uuids = lower_layers.uuids.clone();
    uuids.push(upper_layer.uuids.first().copied().unwrap_or_else(Uuid::nil));
    stacked.set_uuids(uuids)?;
    // A write that left nothing in the files is not seen by the open above, nor is it by
    // `stop_writes_if_unwritten`.
    if upper_layer.wrote.load(Ordering::SeqCst) {
        stacked.wrote.store(true, Ordering::SeqCst);
    }
    if upper_layer.took_write() {
        stacked.took_write.store(true, Ordering::SeqCst);
    }
    // After the last call that can fail: a refused or dropped stack changes nothing.
    upper_layer.mark_replaced();
    Ok(stacked)
}

/// The index of one sealed layer, checked against its proof as
/// [`LSMTReadOnlyFile::open`] does.
pub async fn open_file_index(layer: SealedLayer) -> Result<ReadOnlyIndex> {
    let metadata = read_sealed_metadata(&layer).await?;
    let mappings =
        load_sealed_layer_index(&layer.file, metadata.index_offset, metadata.index_size).await?;
    Ok(ReadOnlyIndex::new(mappings)?.with_size(metadata.virtual_size / ALIGNMENT))
}

/// 1 where the first block of the file is a header, the last is a sealed trailer and the
/// two agree, and 0 otherwise. 1 is only the shape of a sealed layer, which the writer of
/// a write file can give it: never use it to allow a read-only open. A read-only open
/// takes a [`SealProof`].
pub async fn is_lsmt(file: Arc<dyn VirtualFile>) -> Result<i32> {
    let file_size = match file.size().await {
        Ok(s) => s,
        Err(_) => return Ok(0),
    };
    // The header and then the trailer. Not in the source: a block of another format version
    // is an error, so that no caller takes such a layer for a file that is none.
    let mut blocks = Vec::with_capacity(2);
    for is_trailer in [false, true] {
        match verify_ht(&file, is_trailer, file_size).await {
            Ok(block) => blocks.push(block),
            Err(error) if error.kind() == FileErrorKind::UnknownVersion => return Err(error),
            Err(_) => return Ok(0),
        }
    }
    match blocks.as_slice() {
        [header, trailer] if differing_field(header, trailer).is_none() => Ok(1),
        _ => Ok(0),
    }
}
