//! The plan of a merge of layers.
//!
//! A merge makes one new sealed layer, M, that holds what a run of two or more neighbor layers
//! of one list holds. When M takes the place of the run, a read of any sector through the list
//! gives the bytes that it gave before. [`plan_merge`] is the part of a merge that needs no
//! file: it takes the indexes of the run, and it gives the index of M and the list of the data
//! that M takes from the layers of the run. [`copy::copy_pieces`] is the part that copies
//! this data from the files of the run to the file of M. [`run`] goes from the files of a run of
//! sealed layers to that data: it loads them, plans and copies. [`write::write_merged_layer`]
//! writes M as a sealed layer file.
//!
//! This file is new code and not a port. It follows the method of `compact_to` in the source
//! that `README.md` names (`storage/overlaybd/src/lsmt/file/helper.rs`, lines 1776, 1799-1865
//! and 2059-2060 at the pin): a zero mapping goes into the new index without data, the data
//! is packed after the header block in the order of the virtual offsets, and the new index is
//! sorted and compressed. Item 238 of `README.md`
//! says what the merge does.

pub mod copy;
pub mod run;
pub mod write;

use crate::lsmt_index::format::{DiskSegmentMapping, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::{
    IndexError, ReadOnlyIndex, Segment, SegmentMapping, compress_raw_index,
};

/// Why [`plan_merge`] refused a run.
#[derive(Debug, Clone, Copy, Eq, PartialEq, thiserror::Error)]
pub enum MergePlanError {
    /// A merge takes the place of two or more layers. One layer, or none, is not a run.
    #[error("{count} layers to merge, and a run has at least 2")]
    TooFewLayers { count: usize },
    /// The index layer refused the run or the result. [`IndexError::TooManyLayers`]: the run
    /// has more than 256 layers. [`IndexError::RecordFieldOverflow`]: a mapping of the result
    /// does not fit a record. [`IndexError::PhysicalRangePastMarker`]: the data of the result
    /// does not end below `NO_PHYSICAL_OFFSET`.
    #[error(transparent)]
    Index(#[from] IndexError),
}

/// One range of data that the new layer takes from a layer of the run. The offsets and the
/// length are in sectors of 512 bytes, as in a mapping.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct CopyPiece {
    /// The place of the source layer in the list given to [`plan_merge`]: 0 is the oldest.
    pub layer: usize,
    /// The physical offset of the range in the file of the source layer.
    pub source: u64,
    /// The physical offset of the range in the file of the new layer.
    pub target: u64,
    /// The length of the range. It can be above [`Segment::MAX_LENGTH`]: a piece is one
    /// mapping of the merged run, and only a record holds no longer mapping.
    pub length: u32,
}

/// What [`plan_merge`] gives: the index and the data of the new layer.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MergePlan {
    /// The index of the new layer: sorted by offset, without overlap, compressed, each mapping
    /// with tag 0 and one that `DiskSegmentMapping::from_memory` takes. A zero mapping has
    /// `NO_PHYSICAL_OFFSET` as its physical offset and no data.
    pub mappings: Vec<SegmentMapping>,
    /// The data of the new layer, in the order of the virtual offsets. Each piece starts where
    /// the piece before it ends, and the first one starts at the `data_start` of the call.
    pub copies: Vec<CopyPiece>,
    /// The sector after the last sector of data: `data_start` plus the lengths of `copies`.
    pub data_end: u64,
}

/// Plans the layer that takes the place of a run of layers.
///
/// `run_oldest_first` holds the index of each layer of the run in the order of a list of
/// layers: the oldest layer first and the newest last. `ReadOnlyIndex::merge` takes the other
/// order; this function turns the list round once for it. `data_start` is the sector at which
/// the data of the new file starts; a file with a header block of 4096 bytes gives 8.
///
/// The rules of the result:
/// - For each sector the mapping of the newest layer of the run that covers it wins.
/// - A sector that this mapping sets to zero keeps a zero mapping in the new index, with no
///   data: the mapping hides the bytes of the layers under the run. It stays also when the
///   run is the bottom of its list, because the plan does not know what a list puts under
///   the new layer.
/// - A sector that no layer of the run covers has no mapping.
/// - The data is packed from `data_start` in the order of the virtual offsets, with no gap.
/// - Every mapping of the new index has tag 0, so two neighbors that come from two layers
///   become one mapping where a record can hold their sum.
///
/// The function refuses, and does not panic:
/// - fewer than two indexes, with [`MergePlanError::TooFewLayers`];
/// - more than 256 indexes, with [`IndexError::TooManyLayers`]; this is the check of
///   `ReadOnlyIndex::merge`;
/// - a result that the format cannot hold. A mapping whose offset needs more than 50 bits
///   gives [`IndexError::RecordFieldOverflow`]; a cut of the merge can leave such a part.
///   Data that does not end at or below `NO_PHYSICAL_OFFSET` gives
///   [`IndexError::PhysicalRangePastMarker`]. A length never fails: a mapping longer than
///   [`Segment::MAX_LENGTH`] sectors goes into the index in parts.
///
/// The function knows no virtual size and no file. The caller checks that the layers of the
/// run have one virtual size. [`copy::copy_pieces`] checks that each copy piece lies inside
/// its source file.
pub fn plan_merge(
    run_oldest_first: &[&ReadOnlyIndex],
    data_start: u64,
) -> Result<MergePlan, MergePlanError> {
    let count = run_oldest_first.len();
    if count < 2 {
        return Err(MergePlanError::TooFewLayers { count });
    }
    // The merge of the crate takes the newest index first. The tag of a mapping that it gives
    // is the place of the mapping's index in that order.
    let newest_first: Vec<&ReadOnlyIndex> = run_oldest_first.iter().rev().copied().collect();
    let merged = ReadOnlyIndex::merge(&newest_first)?;
    let newest = count - 1;

    let mut mappings = Vec::with_capacity(merged.len());
    let mut copies = Vec::new();
    let mut data_end = data_start;
    for m in merged.iter() {
        if m.zeroed {
            let zero = SegmentMapping::new(m.offset(), m.length(), NO_PHYSICAL_OFFSET, true, 0);
            push_in_parts(&mut mappings, zero);
            continue;
        }
        let data = SegmentMapping::new(m.offset(), m.length(), data_end, false, 0);
        // Refuses data at the marker or past it. After this check the sums below are exact.
        data.check_backing()?;
        copies.push(CopyPiece {
            layer: newest.saturating_sub(usize::from(m.tag)),
            source: m.moffset,
            target: data_end,
            length: m.length(),
        });
        data_end = data.mend();
        push_in_parts(&mut mappings, data);
    }

    // The mappings are in the order of their offsets, as the merge gives them.
    compress_raw_index(&mut mappings);
    for m in &mappings {
        DiskSegmentMapping::from_memory(m)?;
    }
    Ok(MergePlan {
        mappings,
        copies,
        data_end,
    })
}

/// Adds `m` to `mappings` in parts of at most [`Segment::MAX_LENGTH`] sectors, the longest
/// mapping that a record holds. A `ReadOnlyIndex` can hold a longer one: `ReadOnlyIndex::new`
/// does not hold a length to the record.
fn push_in_parts(mappings: &mut Vec<SegmentMapping>, mut m: SegmentMapping) {
    while m.length() > Segment::MAX_LENGTH {
        let mut part = m;
        part.segment.length = Segment::MAX_LENGTH;
        mappings.push(part);
        m.forward_offset_to(part.end());
    }
    mappings.push(m);
}

#[cfg(test)]
mod tests;
