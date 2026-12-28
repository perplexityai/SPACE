//! The read-back of a seal: every check of `LSMTReadOnlyFile::open` on the file that the
//! seal wrote, with the records read and checked a piece at a time and no index built. It
//! is not in the ported source.

use super::helper::{
    CountedCheck, differing_field, ensure_whole_sectors, mappings_of, parse_uuid_field,
    try_vec_with_capacity, verify_ht,
};
use super::types::{ALIGNMENT, HEADER_SIZE, MAX_SEALED_INDEX_MAPPINGS};
use crate::lsmt_file::error::{Context, Result, SealError, ensure};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_index::format::{DiskSegmentMapping, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::{IndexError, SegmentMapping};
use std::mem::size_of;
use std::sync::Arc;
use uuid::Uuid;

/// The most records that are in memory at a time: 1 MiB of them.
pub(super) const PIECE_RECORDS: usize = (1 << 20) / size_of::<DiskSegmentMapping>();

/// For tests: the threads that have checked a piece of the records.
#[cfg(all(test, target_os = "linux"))]
pub(super) static CHECKED_ON: std::sync::Mutex<Vec<std::thread::ThreadId>> =
    std::sync::Mutex::new(Vec::new());

/// The checks that `ReadOnlyIndex::new` makes of a list, for a list that comes in pieces.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct ListCheck {
    counted: CountedCheck,
    floor: u64,
    position: usize,
}

impl ListCheck {
    /// Takes the mapping that follows those taken before.
    pub(super) fn take(&mut self, mut mapping: SegmentMapping) -> Result<(), IndexError> {
        if mapping.zeroed {
            mapping.moffset = NO_PHYSICAL_OFFSET;
        }
        mapping.check_backing()?;
        match mapping.offset().checked_add(u64::from(mapping.length())) {
            Some(end) if mapping.length() > 0 && mapping.offset() >= self.floor => self.floor = end,
            _ => {
                return Err(IndexError::InvalidMappingList {
                    position: self.position,
                });
            }
        }
        self.position += 1;
        Ok(())
    }
}

/// Refuses a file whose two blocks or index [`super::LSMTReadOnlyFile::open`] refuses, and
/// gives the uuid of the trailer. The open also compares the length and the uuid of the file
/// with its proof: that is for the caller, which knows what its seal wrote.
pub(super) async fn check_sealed_layer(file: &Arc<dyn VirtualFile>) -> Result<Uuid> {
    let file_size = file.size().await?;

    let header = verify_ht(file, false, file_size).await?;

    let trailer = verify_ht(file, true, file_size).await?;
    if let Some(field) = differing_field(&header, &trailer) {
        return Err(SealError::BlocksDiffer { field }.into());
    }
    // A proof cannot name a layer without a uuid.
    let Some(uuid) = parse_uuid_field(&trailer.uuid).filter(|uuid| !uuid.is_nil()) else {
        return Err(SealError::NilUuid.into());
    };
    ensure_whole_sectors(trailer.virtual_size.get())?;
    let (index_offset, index_size) = (trailer.index_offset.get(), trailer.index_size.get());

    // The checks of `load_sealed_layer_index`.
    let file_size = file.size().await?;
    let trailer_offset = file_size
        .checked_sub(HEADER_SIZE)
        .filter(|&offset| offset >= HEADER_SIZE)
        .with_context(|| {
            format!("sealed layer file of {file_size} bytes is shorter than a header and a trailer")
        })?;
    ensure!(
        index_size <= MAX_SEALED_INDEX_MAPPINGS,
        "index size overflow: sealed layer index has {index_size} mappings, more than the \
         limit {MAX_SEALED_INDEX_MAPPINGS}"
    );
    ensure!(
        index_offset >= HEADER_SIZE,
        "sealed layer index starts at {index_offset}, inside the header block"
    );
    let stride = size_of::<DiskSegmentMapping>();
    let index_end = index_size
        .saturating_mul(stride as u64)
        .saturating_add(index_offset);
    ensure!(
        index_end <= trailer_offset,
        "sealed layer index ends at {index_end}, past the start of the trailer block \
         {trailer_offset}"
    );
    let count =
        usize::try_from(index_size).context("readonly layer index size does not fit usize")?;

    let mut list = ListCheck::default();
    let mut taken = 0;
    while taken < count {
        let records = PIECE_RECORDS.min(count - taken);
        let bytes = records * stride;
        let mut raw = try_vec_with_capacity::<u8>(bytes, || {
            format!("cannot take {bytes} bytes of memory for the index")
        })?;
        raw.resize(bytes, 0);
        let offset = index_offset + (taken * stride) as u64;
        let read = file.read_at_into(offset, &mut raw).await?;
        ensure!(read >= bytes, "Index file too short");
        // Parsed and checked off the runtime thread, as an open does.
        list = tokio::task::spawn_blocking(move || check_piece(&raw, records, index_offset, list))
            .await
            .context("parse the index")??;
        taken += records;
    }
    Ok(uuid)
}

/// The checks of the `records` records in `raw`, which follow those that `list` has taken.
fn check_piece(
    raw: &[u8],
    records: usize,
    index_offset: u64,
    mut list: ListCheck,
) -> Result<ListCheck> {
    #[cfg(all(test, target_os = "linux"))]
    if let Ok(mut threads) = CHECKED_ON.lock() {
        threads.push(std::thread::current().id());
    }
    list.counted.take(raw)?;
    let mappings = mappings_of(raw, records, true)?;
    // The bytes of a record lie between the header block and the index.
    for m in mappings.iter().filter(|m| !m.zeroed) {
        let end = m
            .moffset
            .checked_add(u64::from(m.length()))
            .and_then(|sector| sector.checked_mul(ALIGNMENT));
        ensure!(
            m.moffset >= HEADER_SIZE / ALIGNMENT && end.is_some_and(|end| end <= index_offset),
            "sealed layer index has a mapping outside the data of the layer: {} sectors at \
             sector {}",
            m.length(),
            m.moffset
        );
    }
    for m in mappings {
        list.take(m)?;
    }
    Ok(list)
}
