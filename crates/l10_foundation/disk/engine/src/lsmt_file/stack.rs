// Ported from AgentENV storage/overlaybd/src/lsmt/file/stack.rs L1-33 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/stack.rs L35-157 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/stack.rs L265-364 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use super::helper::*;
use super::readonly::LSMTReadOnlyFile;
use super::readwrite::LSMTFile;
use super::types::*;
use crate::lsmt_file::error::{Context, FileError, FileErrorKind, Result, ensure};
use crate::lsmt_file::types::ALIGNMENT;
use futures_util::stream::{self, StreamExt};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use uuid::Uuid;

use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_index::format::DiskSegmentMapping;
use crate::lsmt_index::index::{IndexFold, ReadOnlyIndex, below};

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

pub async fn open_file_ro(file: Arc<dyn VirtualFile>) -> Result<LSMTReadOnlyFile> {
    LSMTReadOnlyFile::open(file).await
}

/// Open multiple sealed lower layers provided in bottom-to-top order.
///
/// The input slice must be ordered from the oldest/base layer to the newest
/// lower (the direct parent of the writable upper). The returned
/// [`LSMTReadOnlyFile`] normalizes this into its internal top-to-bottom layer
/// order before merging indexes.
fn validate_open_files_ro_inputs(files: &[Arc<dyn VirtualFile>]) -> Result<()> {
    ensure!(!files.is_empty(), "empty file list");
    ensure!(
        files.len() <= MAX_STACK_LAYERS,
        "too many layers: {} > {}",
        files.len(),
        MAX_STACK_LAYERS
    );
    Ok(())
}

/// Why [`open_files_ro_within`] did not make the map that the layers ask for.
/// `layer` counts from the oldest, which is 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MappingsRefused {
    /// A layer has more records than the volume has blocks.
    #[error("layer {layer} has {records} index records and the volume has {blocks} blocks")]
    LayerOverVolume {
        layer: usize,
        records: u64,
        blocks: u64,
    },
    /// A layer alone has more records than the top.
    #[error("layer {layer} has {records} index records, over the top of {top} mappings")]
    LayerOverTop {
        layer: usize,
        records: u64,
        top: u64,
    },
    /// The map could pass the top with this layer: `mappings` is what it had
    /// with two added for each record of the layer (one on an empty map), as a
    /// record can cut an older mapping in two, or what it came to.
    #[error("the map would have {mappings} mappings at layer {layer}, over the top of {top}")]
    MapOverTop {
        layer: usize,
        mappings: u64,
        top: u64,
    },
}

/// The error of [`open_files_ro_within`].
#[derive(Debug, thiserror::Error)]
pub enum BoundedOpenError {
    #[error(transparent)]
    Refused(#[from] MappingsRefused),
    #[error(transparent)]
    File(#[from] FileError),
}

/// Index bytes that may be read ahead of the fold however small the volume is.
const READ_AHEAD_FLOOR: u64 = 1 << 20;
/// The bytes of a volume that one record of an index covers at the least.
const VOLUME_BLOCK: u64 = 4096;

/// How many of the indexes of `metadata`, from the first, are read at one time: at
/// least one, at most `PARALLEL_LOAD_INDEX`, and no more than `limit` bytes of them.
fn read_ahead(metadata: &[ReadOnlyLayerMetadata], limit: u64) -> usize {
    let mut bytes = 0u64;
    metadata
        .iter()
        .take(PARALLEL_LOAD_INDEX)
        .take_while(|layer| {
            let record = size_of::<DiskSegmentMapping>() as u64;
            bytes = bytes.saturating_add(layer.index_size.saturating_mul(record));
            bytes <= limit
        })
        .count()
        .max(1)
}

/// The bytes that the records of one layer with every block of the volume take.
fn full_layer_bytes(volume_bytes: u64) -> u64 {
    volume_bytes / VOLUME_BLOCK * size_of::<DiskSegmentMapping>() as u64
}

/// One index for the layers, as [`ReadOnlyIndex::merge`] gives it. They are read and put
/// into it oldest first, and only a few are kept at a time: as many bytes of records as one
/// layer that has every block of the volume would have, or 1 MiB if that is more. One
/// index is always read whole, however large.
async fn merge_readonly_indexes(
    files: &[Arc<dyn VirtualFile>],
    metadata: &[ReadOnlyLayerMetadata],
    volume_bytes: u64,
    top: u64,
) -> Result<Arc<ReadOnlyIndex>, BoundedOpenError> {
    if files.len() != metadata.len() {
        return Err(FileError::msg("readonly files/metadata length mismatch").into());
    }
    let limit = full_layer_bytes(volume_bytes).max(READ_AHEAD_FLOOR);
    let mut fold = IndexFold::new(files.len()).map_err(FileError::from)?;
    let mut next = 0;
    while next < files.len() {
        let count = read_ahead(metadata.get(next..).unwrap_or_default(), limit);
        let group = files
            .iter()
            .zip(metadata)
            .enumerate()
            .skip(next)
            .take(count);
        let loaded = stream::iter(group)
            .map(|(layer_index, (file, metadata))| {
                let (file, metadata) = (file.clone(), metadata.clone());
                async move {
                    let result = load_sealed_layer_records(
                        &file,
                        metadata.index_offset,
                        metadata.index_size,
                    )
                    .await;
                    (layer_index, result)
                }
            })
            .buffered(count)
            // Boxed: without it the compiler cannot prove that a caller's future is `Send`.
            .boxed()
            .collect::<Vec<_>>()
            .await;
        for (layer_index, result) in loaded {
            let records =
                result.context(format!("failed to load readonly layer {layer_index} index"))?;
            let size = metadata
                .get(layer_index)
                .map_or(0, |layer| layer.virtual_size / ALIGNMENT);
            let over = |mappings: usize| MappingsRefused::MapOverTop {
                layer: layer_index,
                mappings: mappings as u64,
                top,
            };
            // Before the mappings go in, and after, as one can cut another in two.
            // The layer shows nothing at or past its size, as `with_size` has it.
            let size = (size > 0).then_some(size);
            let mappings = records.mappings().filter_map(move |m| below(m, size));
            let count = mappings.clone().count();
            // Strict: a record can cut an older mapping in two, so it can add two.
            let most = if fold.is_empty() {
                count
            } else {
                count.saturating_mul(2)
            };
            if let Some(asked) = fold.mappings_above(most, top).map_err(FileError::from)? {
                return Err(over(asked).into());
            }
            fold.push_mappings(mappings, size)
                .map_err(FileError::from)?;
            if let Some(mappings) = fold.mappings_above(0, top).map_err(FileError::from)? {
                return Err(over(mappings).into());
            }
        }
        next += count;
    }
    Ok(Arc::new(fold.finish().map_err(FileError::from)?))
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

pub async fn open_files_ro(files: &[Arc<dyn VirtualFile>]) -> Result<LSMTReadOnlyFile> {
    validate_open_files_ro_inputs(files)?;
    let metadata = load_readonly_layers_metadata(files).await?;
    let size = metadata.iter().map(|layer| layer.virtual_size).max();
    let merged = merge_readonly_indexes(files, &metadata, size.unwrap_or(0), u64::MAX)
        .await
        .map_err(|error| match error {
            BoundedOpenError::File(error) => error,
            BoundedOpenError::Refused(refused) => FileError::msg(refused.to_string()),
        })?;
    build_readonly_stack_from_merged(files, &metadata, merged)
}

/// [`open_files_ro`] for layers whose sizes the caller does not take on trust.
/// No layer may have more index records than a volume of `volume_bytes` has
/// blocks, and the one map of the layers may not pass `top` mappings, neither
/// when it is done nor while it is built. Gives the file and the mappings of
/// its map.
pub async fn open_files_ro_within(
    files: &[Arc<dyn VirtualFile>],
    volume_bytes: u64,
    top: u64,
) -> Result<(LSMTReadOnlyFile, u64), BoundedOpenError> {
    validate_open_files_ro_inputs(files)?;
    let metadata = load_readonly_layers_metadata(files).await?;
    let blocks = volume_bytes / VOLUME_BLOCK;
    // Every count is checked before the first index is read.
    for (layer, records) in metadata.iter().map(|layer| layer.index_size).enumerate() {
        if records > blocks {
            return Err(MappingsRefused::LayerOverVolume {
                layer,
                records,
                blocks,
            }
            .into());
        }
        if records > top {
            return Err(MappingsRefused::LayerOverTop {
                layer,
                records,
                top,
            }
            .into());
        }
    }
    let merged = merge_readonly_indexes(files, &metadata, volume_bytes, top).await?;
    let mappings = merged.mappings().len() as u64;
    let file = build_readonly_stack_from_merged(files, &metadata, merged)?;
    Ok((file, mappings))
}
/// `lower` with the sealed layer `file` on top: the file that [`open_files_ro`]
/// gives for all of the layers. No index of `lower` is read again. While it is
/// built, the two maps are both in memory.
pub async fn stack_on_files_ro(
    lower: &LSMTReadOnlyFile,
    file: Arc<dyn VirtualFile>,
) -> Result<LSMTReadOnlyFile> {
    ensure!(
        lower.layers.len() < MAX_STACK_LAYERS,
        "stack_on_files_ro: no room for one more layer on {} lower layers",
        lower.layers.len()
    );
    let upper = LSMTReadOnlyFile::open(file).await?;
    let (Some(above), Some(below)) = (&upper.index_view, &lower.index_view) else {
        return Err(FileError::msg("missing readonly index"));
    };
    let merged = Arc::new(above.stack_onto(below)?);
    let virtual_size = match upper.virtual_size {
        0 => lower.virtual_size,
        size => size,
    };
    let mut layers = upper.layers.clone();
    layers.extend_from_slice(&lower.layers);
    let mut uuids = upper.uuids.clone();
    uuids.extend_from_slice(&lower.uuids);
    Ok(LSMTReadOnlyFile::from_merged_layers(
        layers,
        merged,
        virtual_size,
        uuids,
        LSMTFileType::ReadOnly,
    ))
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

        if i + 1 < layers.len() {
            let size = layer.size().await?;
            // The trailer, not the header: a seal can write another parent into the
            // trailer only.
            let ht = verify_ht(layer, true, size).await?;
            parent_uuid = parse_uuid_field(&ht.parent_uuid).filter(|u| !u.is_nil());
            ensure!(
                parent_uuid.is_some(),
                "layer {i} names no parent: its parent uuid field is empty, no uuid or the nil \
                 uuid, and a layer lies under it"
            );
        }
    }
    Ok(())
}

// NOTE: the lower_layers.layers order is as following:
// [top layer, top - 1 layer, ... , bottom layer].
// Top means the newest (the direct parent of upper) and the bottom means the oldest (base layer).
/// The returned file opens the files of `upper_layer` again, after its write tasks have
/// ended. It takes `upper_layer`, also when it refuses: two objects over the same files
/// would give out the same places of them.
pub async fn stack_files(
    upper_layer: LSMTFile,
    lower_layers: &LSMTReadOnlyFile,
    check_order: bool,
) -> Result<LSMTFile> {
    stack_files_from(&upper_layer, lower_layers, check_order).await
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
/// Once the call has succeeded, `read_at`, `read_at_into`, `data_stat` and `seek_data` of
/// `upper_layer` are refused too, with the message "moved: use the returned object". That holds
/// for every range, also an empty one or one past the end, and for a read that was waiting.
/// A read of a log-structured upper that began before the switch may still end with the old
/// bytes. `index`, `mapping_count`, `size` and `took_write` still answer from the old
/// object, the first two as it was at the call.
pub(super) async fn stack_files_from(
    upper_layer: &LSMTFile,
    lower_layers: &LSMTReadOnlyFile,
    check_order: bool,
) -> Result<LSMTFile> {
    if check_order {
        // From 0, so that every pair is compared. The source passes 1.
        verify_layer_order(&lower_layers.layers, &lower_layers.uuids, 0).await?;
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

/// [`stack_files`] for a write file that the caller gives up: its loaded index goes
/// into the stacked file, so the index file is read once and no file is opened.
///
/// It waits for no work of `upper_layer`, nor for an open or an undo of its files that
/// another call runs, and marks no file. It is refused while a task
/// of a write, a seal or a sync still holds the object, or while the caller of
/// [`LSMTFile::index`] holds its index. A write file that is refused is dropped.
pub async fn stack_files_owned(
    mut upper_layer: LSMTFile,
    lower_layers: &LSMTReadOnlyFile,
    check_order: bool,
) -> Result<LSMTFile> {
    if check_order {
        verify_layer_order(&lower_layers.layers, &lower_layers.uuids, 0).await?;
    }
    ensure!(
        upper_layer.virtual_size.load(Ordering::Acquire) != 0,
        "stack_files: the virtual size of the write file is 0; create the write file \
         with the virtual size of the volume"
    );
    ensure!(
        upper_layer.lower_count() == 0,
        "stack_files: the write file has lower layers already"
    );
    upper_layer.ensure_can_be_stacked()?;
    let lower_index = lower_layers
        .index_view
        .clone()
        .ok_or_else(|| FileError::msg("missing lower readonly index"))?;
    upper_layer.put_on(lower_index, &lower_layers.layers, &lower_layers.uuids)?;
    Ok(upper_layer)
}

pub async fn open_file_index(file: Arc<dyn VirtualFile>) -> Result<ReadOnlyIndex> {
    let file_size = file.size().await?;
    let trailer = verify_ht(&file, true, file_size).await?;
    ensure_whole_sectors(trailer.virtual_size.get())?;
    let mappings =
        load_sealed_layer_index(&file, trailer.index_offset.get(), trailer.index_size.get())
            .await?;
    Ok(ReadOnlyIndex::new(mappings)?.with_size(trailer.virtual_size.get() / ALIGNMENT))
}

pub async fn is_lsmt(file: Arc<dyn VirtualFile>) -> Result<i32> {
    let file_size = match file.size().await {
        Ok(s) => s,
        Err(_) => return Ok(0),
    };
    // The header and then the trailer. Not in the source: a block of another format version
    // is an error, so that no caller takes such a layer for a file that is none.
    for is_trailer in [false, true] {
        match verify_ht(&file, is_trailer, file_size).await {
            Ok(_) => {}
            Err(error) if error.kind() == FileErrorKind::UnknownVersion => return Err(error),
            Err(_) => return Ok(0),
        }
    }
    Ok(1)
}
