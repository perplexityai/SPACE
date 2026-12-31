// Ported from AgentENV storage/overlaybd/src/lsmt/file/stack.rs L1-33 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/stack.rs L35-157 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/stack.rs L265-364 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use super::helper::*;
use super::readonly::LSMTReadOnlyFile;
use super::readwrite::LSMTFile;
use super::stand_ins::{StandIns, answers_to};
use super::types::*;
use crate::lsmt_file::error::{Context, FileError, FileErrorKind, ParentError, Result, ensure};
use crate::lsmt_file::types::ALIGNMENT;
use futures_util::stream::{self, StreamExt};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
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

/// [`LSMTReadOnlyFile::open`].
pub async fn open_file_ro(layer: SealedLayer) -> Result<LSMTReadOnlyFile> {
    LSMTReadOnlyFile::open(layer).await
}

/// [`open_file_ro`] on the file that the seal call of `sealed` has just sealed.
pub async fn open_file_ro_sealed_now(
    sealed: SealedNow,
    file: Arc<dyn VirtualFile>,
) -> Result<LSMTReadOnlyFile> {
    LSMTReadOnlyFile::open(sealed.layer(file)?).await
}

/// [`stack_on_files_ro`], with its check of the parent, of the file that the seal call of
/// `sealed` has just sealed.
pub async fn stack_on_files_ro_sealed_now(
    lower: &LSMTReadOnlyFile,
    sealed: SealedNow,
    file: Arc<dyn VirtualFile>,
) -> Result<LSMTReadOnlyFile> {
    stack_on_files_ro(lower, sealed.layer(file)?).await
}

/// [`stack_on_files_ro_sealed_now`] that raises `most` to the count of the index
/// entries that the call made beside those of `lower`: the new layer's and the
/// merged ones.
pub async fn stack_on_files_ro_sealed_now_counted(
    lower: &LSMTReadOnlyFile,
    sealed: SealedNow,
    file: Arc<dyn VirtualFile>,
    most: &AtomicU64,
) -> Result<LSMTReadOnlyFile> {
    stack_on_files_ro_counted(lower, sealed.layer(file)?, most).await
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

/// Keeps the largest count of index entries that was held at one time.
fn note_held(most: &AtomicU64, held: usize) {
    most.fetch_max(held as u64, Ordering::Relaxed);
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
    peak: &AtomicU64,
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
        // The records that are read and not yet put into the fold.
        let mut waiting: usize = loaded
            .iter()
            .filter_map(|(_, result)| result.as_ref().ok())
            .map(|records| records.count())
            .sum();
        note_held(peak, fold.held().saturating_add(waiting));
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
            // The layer is in the fold, and its records are still held.
            note_held(peak, fold.held().saturating_add(waiting));
            waiting = waiting.saturating_sub(records.count());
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
    let stand_ins = metadata.iter().rev().map(|layer| layer.stand_ins).collect();
    let sizes = metadata
        .iter()
        .rev()
        .map(|layer| Some(layer.virtual_size))
        .collect();

    Ok(LSMTReadOnlyFile::from_merged_layers(
        ro_layers,
        merged,
        virtual_size,
        uuids,
        stand_ins,
        sizes,
        LSMTFileType::ReadOnly,
    ))
}

/// [`open_files_ro`] for layers whose sizes the caller does not take on trust.
/// No layer may have more index records than a volume of `volume_bytes` has
/// blocks, and the one map of the layers may not pass `top` mappings, neither
/// when it is done nor while it is built. Gives the file and the mappings of
/// its map.
pub async fn open_files_ro_within(
    layers: &[SealedLayer],
    volume_bytes: u64,
    top: u64,
) -> Result<(LSMTReadOnlyFile, u64), BoundedOpenError> {
    open_files_ro_within_counted(layers, volume_bytes, top, &AtomicU64::new(0)).await
}

/// [`open_files_ro_within`] that raises `most` as [`open_files_ro_counted`] does.
pub async fn open_files_ro_within_counted(
    layers: &[SealedLayer],
    volume_bytes: u64,
    top: u64,
    most: &AtomicU64,
) -> Result<(LSMTReadOnlyFile, u64), BoundedOpenError> {
    validate_open_files_ro_inputs(layers)?;
    let metadata = load_readonly_layers_metadata(layers).await?;
    verify_chain(&metadata)?;
    let files: Vec<Arc<dyn VirtualFile>> = layers.iter().map(|layer| layer.file.clone()).collect();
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
    let merged = merge_readonly_indexes(&files, &metadata, volume_bytes, top, most).await?;
    let mappings = merged.len() as u64;
    let file = build_readonly_stack_from_merged(&files, &metadata, merged)?;
    Ok((file, mappings))
}

/// `lower` with the sealed layer `layer` on top: the file that [`open_files_ro`]
/// gives for all of the layers. No index of `lower` is read again. While it is
/// built, the two maps are both in memory. The parents are checked as [`open_files_ro`]
/// checks them: the oldest layer of `lower` names none, each layer above it names the one
/// under it or an id that the one under it stands in for, and `layer` names the newest layer
/// of `lower` or one of its stand-ins.
pub async fn stack_on_files_ro(
    lower: &LSMTReadOnlyFile,
    layer: SealedLayer,
) -> Result<LSMTReadOnlyFile> {
    stack_on_files_ro_counted(lower, layer, &AtomicU64::new(0)).await
}

async fn stack_on_files_ro_counted(
    lower: &LSMTReadOnlyFile,
    layer: SealedLayer,
    most: &AtomicU64,
) -> Result<LSMTReadOnlyFile> {
    ensure_room_on(lower)?;
    // `lower` can come from an open that compares no parent.
    verify_layer_order(&lower.layers, &lower.uuids, &lower.stand_ins, 0).await?;
    // The same words as the check of `open_files_ro` of all of the layers.
    let layer_at = lower.get_lower_files().len();
    let declared = read_sealed_metadata(&layer)
        .await?
        .parent
        .named()
        .ok_or(ParentError::LayerNamesNoParent { layer: layer_at })?;
    let below = lower.get_uuid(0)?;
    if !answers_to(
        declared,
        below,
        lower.stand_ins.first().and_then(Option::as_ref),
    ) {
        return Err(ParentError::LayerMismatch {
            layer: layer_at,
            declared,
            below,
        }
        .into());
    }
    stack_counted(lower, layer, most).await
}

fn ensure_room_on(lower: &LSMTReadOnlyFile) -> Result<()> {
    // As `open_files_ro` of all of the layers, before the new file is read.
    let layers = lower.get_lower_files().len() + 1;
    ensure!(
        layers <= MAX_STACK_LAYERS,
        "too many layers: {layers} > {MAX_STACK_LAYERS}"
    );
    Ok(())
}

/// [`stack_on_files_ro`] without a check of the parent: the caller knows that the layer
/// belongs on `lower`.
pub async fn stack_on_files_ro_unchecked(
    lower: &LSMTReadOnlyFile,
    layer: SealedLayer,
) -> Result<LSMTReadOnlyFile> {
    stack_counted(lower, layer, &AtomicU64::new(0)).await
}

async fn stack_counted(
    lower: &LSMTReadOnlyFile,
    layer: SealedLayer,
    most: &AtomicU64,
) -> Result<LSMTReadOnlyFile> {
    ensure_room_on(lower)?;
    let upper = LSMTReadOnlyFile::open(layer).await?;
    let (Some(above), Some(below)) = (&upper.index_view, &lower.index_view) else {
        return Err(FileError::msg("missing readonly index"));
    };
    let merged = Arc::new(above.stack_onto(below)?);
    note_held(most, above.len() + merged.len());
    let virtual_size = match upper.virtual_size {
        0 => lower.virtual_size,
        size => size,
    };
    let mut layers = upper.layers.clone();
    layers.extend_from_slice(&lower.layers);
    let mut uuids = upper.uuids.clone();
    uuids.extend_from_slice(&lower.uuids);
    let mut stand_ins = upper.stand_ins.clone();
    stand_ins.extend_from_slice(&lower.stand_ins);
    let mut sizes = upper.layer_virtual_sizes.clone();
    sizes.extend_from_slice(&lower.layer_virtual_sizes);
    Ok(LSMTReadOnlyFile::from_merged_layers(
        layers,
        merged,
        virtual_size,
        uuids,
        stand_ins,
        sizes,
        LSMTFileType::ReadOnly,
    ))
}

/// Opens sealed layers, given oldest first. Each is checked against its own proof, as
/// [`LSMTReadOnlyFile::open`] does, and each but the oldest must name the one before it as
/// its parent, or an id that the one before it stands in for, as its proof says
/// ([`SealProof::with_stand_ins`]). The oldest must name none: one that does stands over
/// layers that are not in the list, whose sectors would read as zeros. [`ParentError`] says
/// which rule does not hold. [`open_files_ro_unchecked`] takes layers that do not name each other.
pub async fn open_files_ro(layers: &[SealedLayer]) -> Result<LSMTReadOnlyFile> {
    open_files_ro_counted(layers, &AtomicU64::new(0)).await
}

/// [`open_files_ro`] that raises `most` to the largest count of index entries
/// that the open held at one time.
pub async fn open_files_ro_counted(
    layers: &[SealedLayer],
    most: &AtomicU64,
) -> Result<LSMTReadOnlyFile> {
    validate_open_files_ro_inputs(layers)?;
    let metadata = load_readonly_layers_metadata(layers).await?;
    // Not in the ported source, which compares no parent here.
    verify_chain(&metadata)?;
    merge_readonly_layers(layers, &metadata, most).await
}

/// [`open_files_ro`] without a check of any parent: the caller knows that the layers
/// belong together. A wrong layer gives the reads of another image, and no error.
pub async fn open_files_ro_unchecked(layers: &[SealedLayer]) -> Result<LSMTReadOnlyFile> {
    validate_open_files_ro_inputs(layers)?;
    let metadata = load_readonly_layers_metadata(layers).await?;
    merge_readonly_layers(layers, &metadata, &AtomicU64::new(0)).await
}

fn verify_chain(metadata: &[ReadOnlyLayerMetadata]) -> Result<()> {
    for (below, (under, over)) in metadata.iter().zip(metadata.iter().skip(1)).enumerate() {
        let layer = below + 1;
        let declared = over
            .parent
            .named()
            .ok_or(ParentError::LayerNamesNoParent { layer })?;
        if !answers_to(declared, under.uuid, under.stand_ins.as_ref()) {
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
    most: &AtomicU64,
) -> Result<LSMTReadOnlyFile> {
    let files: Vec<Arc<dyn VirtualFile>> = layers.iter().map(|layer| layer.file.clone()).collect();
    let size = metadata.iter().map(|layer| layer.virtual_size).max();
    let merged = merge_readonly_indexes(&files, metadata, size.unwrap_or(0), u64::MAX, most)
        .await
        .map_err(|error| match error {
            BoundedOpenError::File(error) => error,
            BoundedOpenError::Refused(refused) => FileError::msg(refused.to_string()),
        })?;
    build_readonly_stack_from_merged(&files, metadata, merged)
}

pub(super) async fn verify_layer_order(
    layers: &[Arc<dyn VirtualFile>],
    uuids: &[Uuid],
    stand_ins: &[Option<StandIns>],
    start_layer: usize,
) -> Result<()> {
    ensure!(
        layers.len() == uuids.len() && layers.len() == stand_ins.len(),
        "layers and uuids size mismatch"
    );
    if start_layer >= layers.len() {
        return Ok(());
    }

    let mut parent_uuid: Option<Uuid> = None;
    let listed = layers.iter().zip(uuids).zip(stand_ins);
    for (i, ((layer, uuid), stands)) in listed.enumerate().skip(start_layer) {
        if let Some(expected) = parent_uuid {
            ensure!(
                answers_to(expected, *uuid, stands.as_ref()),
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

/// The write file must name the newest lower layer, or an id that it stands in for, as its
/// parent. A write file that names none is refused: nothing then says that the two belong
/// together.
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
    let stands = lower_layers.stand_ins.first().and_then(Option::as_ref);
    if !answers_to(declared, newest, stands) {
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
    stack_files_from(&upper_layer, lower_layers).await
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
pub async fn stack_files_from(
    upper_layer: &LSMTFile,
    lower_layers: &LSMTReadOnlyFile,
) -> Result<LSMTFile> {
    // From 0, so that every pair is compared. The source passes 1.
    verify_layer_order(
        &lower_layers.layers,
        &lower_layers.uuids,
        &lower_layers.stand_ins,
        0,
    )
    .await?;
    // Not in the ported source, which does not look at the parent of the write file. Before
    // anything is held or marked, so that a refusal leaves the write file as it was.
    verify_upper_parent(upper_layer, lower_layers).await?;
    stack_files_from_unchecked(upper_layer, lower_layers).await
}

/// [`stack_files`] without a check of any parent: the caller knows that the layers belong
/// together. A wrong layer gives the reads of another image, and no error.
pub async fn stack_files_unchecked(
    upper_layer: LSMTFile,
    lower_layers: &LSMTReadOnlyFile,
) -> Result<LSMTFile> {
    stack_files_from_unchecked(&upper_layer, lower_layers).await
}

/// [`stack_files_unchecked`] on a write file that the caller keeps.
pub(super) async fn stack_files_from_unchecked(
    upper_layer: &LSMTFile,
    lower_layers: &LSMTReadOnlyFile,
) -> Result<LSMTFile> {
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
    let mut stand_ins = lower_layers.stand_ins.clone();
    stand_ins.push(None);
    stacked.set_ids(uuids, stand_ins)?;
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
///
/// The parents are checked as [`stack_files`] checks them.
/// [`stack_files_owned_unchecked`] takes layers that do not name each other.
pub async fn stack_files_owned(
    upper_layer: LSMTFile,
    lower_layers: &LSMTReadOnlyFile,
) -> Result<LSMTFile> {
    verify_layer_order(
        &lower_layers.layers,
        &lower_layers.uuids,
        &lower_layers.stand_ins,
        0,
    )
    .await?;
    verify_upper_parent(&upper_layer, lower_layers).await?;
    stack_files_owned_unchecked(upper_layer, lower_layers).await
}

/// [`stack_files_owned`] without a check of any parent: the caller knows that the layers
/// belong together. A wrong layer gives the reads of another image, and no error.
pub async fn stack_files_owned_unchecked(
    mut upper_layer: LSMTFile,
    lower_layers: &LSMTReadOnlyFile,
) -> Result<LSMTFile> {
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
    upper_layer.put_on(
        lower_index,
        &lower_layers.layers,
        &lower_layers.uuids,
        &lower_layers.stand_ins,
    )?;
    Ok(upper_layer)
}

/// The index of one sealed layer, checked against its proof as
/// [`LSMTReadOnlyFile::open`] does.
pub async fn open_file_index(layer: SealedLayer) -> Result<ReadOnlyIndex> {
    let metadata = read_sealed_metadata(&layer).await?;
    let index =
        load_sealed_layer_view(&layer.file, metadata.index_offset, metadata.index_size).await?;
    Ok(index.with_size(metadata.virtual_size / ALIGNMENT))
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
