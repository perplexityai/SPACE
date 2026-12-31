//! Tests of a cut that leaves a part past the last offset of a record. An older
//! mapping of two sectors starts at `(1 << 50) - 1`, the last offset that fits the
//! 50 bits of a record, and a newer mapping of one sector starts at the same
//! offset. The cut leaves the second sector of the older mapping at offset
//! `1 << 50`. `ReadOnlyIndex::merge`, `ReadOnlyIndex::stack_onto` and
//! `MutableIndex::insert` keep that part, and `DiskSegmentMapping::from_memory`
//! refuses it with `RecordFieldOverflow`.

use super::carried_index_rw::{sm, sm_tag};
use crate::lsmt_index::format::DiskSegmentMapping;
use crate::lsmt_index::index::{
    ComboIndex, IndexError, LogIndex, MutableIndex, ReadOnlyIndex, Segment, SegmentMapping,
};

/// The last offset that fits the 50 bits of a record.
const LAST_OFFSET: u64 = (1 << 50) - 1;

/// The first offset that does not fit them.
const PAST_OFFSET: u64 = 1 << 50;

/// Two sectors from `LAST_OFFSET`: the second one is at `PAST_OFFSET`.
fn older() -> SegmentMapping {
    sm(LAST_OFFSET, 2, 0)
}

/// One sector at `LAST_OFFSET`, over the first sector of `older`.
fn newer() -> SegmentMapping {
    sm(LAST_OFFSET, 1, 2)
}

/// The answer of `from_memory` to the part that the cut leaves.
fn refused() -> IndexError {
    IndexError::RecordFieldOverflow {
        offset: PAST_OFFSET,
        length: 1,
        moffset: 1,
    }
}

/// Each input fits a record on its own: `from_memory` takes the mapping and the
/// record gives it back.
#[track_caller]
fn assert_fits_a_record(m: SegmentMapping) {
    let record = DiskSegmentMapping::from_memory(&m).unwrap();
    assert_eq!(record.to_memory().unwrap(), m);
}

/// `merge` cuts the lower layer under the top one and keeps the part at
/// `PAST_OFFSET`, with the tag of the lower layer.
#[test]
fn merge_keeps_the_part_past_the_last_record_offset_and_from_memory_refuses_it() {
    assert_fits_a_record(older());
    assert_fits_a_record(newer());
    let top = ReadOnlyIndex::new(vec![newer()]).unwrap();
    let lower = ReadOnlyIndex::new(vec![older()]).unwrap();
    let merged = ReadOnlyIndex::merge(&[&top, &lower]).unwrap();
    let part = sm_tag(PAST_OFFSET, 1, 1, 1);
    assert_eq!(merged.mappings(), [sm_tag(LAST_OFFSET, 1, 2, 0), part]);
    let answer = DiskSegmentMapping::from_memory(&merged.mappings()[1]);
    assert_eq!(answer.unwrap_err(), refused());
}

/// `stack_onto` gives what `merge` gives: the part at `PAST_OFFSET` stays, with
/// the tag of the lower index moved up by one.
#[test]
fn stack_onto_keeps_the_part_past_the_last_record_offset_and_from_memory_refuses_it() {
    assert_fits_a_record(older());
    assert_fits_a_record(newer());
    let top = ReadOnlyIndex::new(vec![newer()]).unwrap();
    let lower = ReadOnlyIndex::new(vec![older()]).unwrap();
    let stacked = top.stack_onto(&lower).unwrap();
    let part = sm_tag(PAST_OFFSET, 1, 1, 1);
    assert_eq!(stacked.mappings(), [sm_tag(LAST_OFFSET, 1, 2, 0), part]);
    let answer = DiskSegmentMapping::from_memory(&stacked.mappings()[1]);
    assert_eq!(answer.unwrap_err(), refused());
}

/// `insert` takes both mappings and keeps the part at `PAST_OFFSET`, with the
/// tag it came with.
#[test]
fn insert_keeps_the_part_past_the_last_record_offset_and_from_memory_refuses_it() {
    assert_fits_a_record(older());
    assert_fits_a_record(newer());
    let mut idx = MutableIndex::new();
    idx.insert(older()).unwrap();
    idx.insert(newer()).unwrap();
    let kept = idx.dump();
    assert_eq!(kept, [newer(), sm(PAST_OFFSET, 1, 1)]);
    let answer = DiskSegmentMapping::from_memory(&kept[1]);
    assert_eq!(answer.unwrap_err(), refused());
}

/// The part that no record holds is counted, found, given a new tag and replaced
/// as the others are.
#[test]
fn the_part_past_the_last_record_offset_is_found_retagged_and_replaced() {
    let mut idx = MutableIndex::new();
    idx.insert(older()).unwrap();
    idx.insert(newer()).unwrap();
    assert_eq!(idx.offset_after(0, 1), Some(PAST_OFFSET));
    let mut found = Vec::new();
    idx.lookup(Segment::new(LAST_OFFSET, 2), &mut found);
    assert_eq!(found, [newer(), sm(PAST_OFFSET, 1, 1)]);
    let mut combo = ComboIndex::new(idx, None, 1).unwrap();
    let raised = [sm_tag(LAST_OFFSET, 1, 2, 1), sm_tag(PAST_OFFSET, 1, 1, 1)];
    assert_eq!(combo.upper.dump(), raised);
    combo.insert(sm(LAST_OFFSET, 2, 8)).unwrap();
    assert_eq!(combo.upper.dump(), [sm(LAST_OFFSET, 2, 8)]);
}
