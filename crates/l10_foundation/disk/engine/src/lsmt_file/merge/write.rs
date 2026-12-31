//! The writer of the sealed layer that takes the place of a run of layers.
//!
//! [`write_merged_layer`] makes the whole file: the data of the merge, the header block and
//! the tail. The tail is written by the function that ends a sealed write file, so this
//! module has no writer of records, pads or a trailer of its own.
//!
//! This file is new code and not a port.

use std::num::NonZeroUsize;
use std::sync::Arc;

use uuid::Uuid;
use zerocopy::little_endian::U64;

use crate::lsmt_file::error::{Context, Result, ensure};
use crate::lsmt_file::helper::{parse_uuid_field, rw_header, write_header_block};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::merge::copy::{CopyReads, DEFAULT_COPY_BUFFER_BYTES, WillRead};
use crate::lsmt_file::merge::run::merge_run_data_in_flight;
use crate::lsmt_file::readwrite::{TailRecords, write_layer_tail};
use crate::lsmt_file::stack::open_file_ro;
use crate::lsmt_file::types::{
    ALIGNMENT, HEADER_SIZE, MAX_SEALED_INDEX_MAPPINGS, RwLayout, SealProof, SealedLayer,
};
use crate::lsmt_index::format::HeaderTrailer;
use crate::lsmt_index::index::SegmentMapping;

/// The sector at which the data of the new file starts: the first one after the header block.
pub(super) const DATA_START: u64 = HEADER_SIZE / ALIGNMENT;

/// Writes into `target` the sealed layer that takes the place of a run of sealed layers, and
/// gives the size of that file in bytes.
///
/// `layers_oldest_first` holds each layer of the run with the proof of its seal (see
/// [`SealProof`]): the oldest layer first and the newest last. A read of any block through
/// the new layer gives what a read through the run gave. `target` is a new, empty file. `uuid`, `parent_uuid` and `user_tag` go into the
/// header block and the trailer as they are: the function does not compare them with the ids
/// of the run.
///
/// The function syncs `target`, and it returns `Ok` only after the written file has opened
/// as a sealed layer. It does not sync a directory and it renames nothing.
///
/// Before the first write it refuses a `target` that holds bytes, a `user_tag` that is
/// longer than its field, fewer than 2 layers or more than
/// [`MAX_RUN_LAYERS`](super::run::MAX_RUN_LAYERS), a layer that a read-only open would refuse
/// for its proof, and layers whose virtual sizes are not all equal.
///
/// After an error, or a call that was dropped, `target` is not a layer to use. A write of a
/// dropped call can still run, so the caller removes the file and takes a new one.
pub async fn write_merged_layer(
    layers_oldest_first: &[SealedLayer],
    target: &Arc<dyn VirtualFile>,
    uuid: Uuid,
    parent_uuid: Option<Uuid>,
    user_tag: Option<&[u8]>,
) -> Result<u64> {
    let no_hint = |_, _, _| {};
    write_merged_layer_ahead(
        layers_oldest_first,
        target,
        uuid,
        parent_uuid,
        user_tag,
        0,
        &no_hint,
    )
    .await
}

/// [`write_merged_layer`], which can tell `will_read` what the copy of the data will read, as
/// [`copy_pieces_ahead`](super::copy::copy_pieces_ahead) does with the window `ahead_bytes`; 0
/// tells nothing. The place of a layer is its place in `layers_oldest_first`.
pub async fn write_merged_layer_ahead(
    layers_oldest_first: &[SealedLayer],
    target: &Arc<dyn VirtualFile>,
    uuid: Uuid,
    parent_uuid: Option<Uuid>,
    user_tag: Option<&[u8]>,
    ahead_bytes: u64,
    will_read: &WillRead<'_>,
) -> Result<u64> {
    let reads = CopyReads {
        in_flight: NonZeroUsize::MIN,
        ahead_bytes,
        will_read,
    };
    write_merged_layer_in_flight(
        layers_oldest_first,
        target,
        uuid,
        parent_uuid,
        user_tag,
        &reads,
    )
    .await
}

/// [`write_merged_layer`], whose copy of the data reads as `reads` says: see
/// [`copy_pieces_in_flight`](super::copy::copy_pieces_in_flight). The file is the same with
/// every count of reads.
pub async fn write_merged_layer_in_flight(
    layers_oldest_first: &[SealedLayer],
    target: &Arc<dyn VirtualFile>,
    uuid: Uuid,
    parent_uuid: Option<Uuid>,
    user_tag: Option<&[u8]>,
    reads: &CopyReads<'_>,
) -> Result<u64> {
    let size = target.size().await?;
    ensure!(
        size == 0,
        "the file of the merged layer holds {size} bytes, and it must be empty"
    );
    // Before the data, so that a user tag that is too long leaves the file empty.
    let mut header = rw_header(0, RwLayout::LogStructured, uuid, parent_uuid, user_tag)?;
    let run = merge_run_data_in_flight(
        layers_oldest_first,
        target.as_ref(),
        DATA_START,
        DEFAULT_COPY_BUFFER_BYTES,
        reads,
        |_| {},
    )
    .await?;
    header.virtual_size = U64::new(run.virtual_size);
    end_layer(target, &header, run.data_end, &run.mappings).await
}

/// Ends a file that holds data up to the sector `data_end`: the header block, the records and
/// the trailer, then the sync and a load of the result.
pub(super) async fn end_layer(
    target: &Arc<dyn VirtualFile>,
    header: &HeaderTrailer,
    data_end: u64,
    mappings: &[SegmentMapping],
) -> Result<u64> {
    check_records(mappings, data_end)?;
    let index_offset = data_end
        .checked_mul(ALIGNMENT)
        .context("the data of the merged layer ends past the largest offset of a file")?;
    write_header_block(target, header).await?;
    let size = write_layer_tail(
        target,
        header,
        header.virtual_size.get(),
        index_offset,
        TailRecords::listed(mappings),
        &mut None,
    )
    .await?;
    target.sync().await?;
    let uuid = parse_uuid_field(&header.uuid).context("the merged layer has no uuid")?;
    let proof =
        SealProof::new(uuid, target.size().await?).context("the merged layer cannot be proven")?;
    let layer = SealedLayer {
        file: target.clone(),
        proof,
    };
    open_file_ro(layer)
        .await
        .context("the merged layer does not open")?;
    Ok(size)
}

/// Refuses records that a sealed layer must not have: too many, out of order or overlapping,
/// and data outside the sectors from [`DATA_START`] to `data_end`.
fn check_records(mappings: &[SegmentMapping], data_end: u64) -> Result<()> {
    ensure!(
        u64::try_from(mappings.len()).is_ok_and(|count| count <= MAX_SEALED_INDEX_MAPPINGS),
        "the merged layer has {} records, more than {MAX_SEALED_INDEX_MAPPINGS}",
        mappings.len()
    );
    let mut floor = 0;
    for (position, mapping) in mappings.iter().enumerate() {
        let end = mapping.offset().checked_add(u64::from(mapping.length()));
        let end = end
            .filter(|_| mapping.length() > 0 && mapping.offset() >= floor)
            .with_context(|| {
                format!("record {position} of the merged layer is empty, out of order or overlaps")
            })?;
        floor = end;
        if !mapping.zeroed {
            let data_of_record = mapping.moffset.checked_add(u64::from(mapping.length()));
            ensure!(
                mapping.moffset >= DATA_START && data_of_record.is_some_and(|end| end <= data_end),
                "record {position} of the merged layer points outside the data that was written"
            );
        }
    }
    Ok(())
}
