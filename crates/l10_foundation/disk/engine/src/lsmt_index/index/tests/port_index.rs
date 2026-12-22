//! Tests of the ported indexes beyond the carried upstream ones: the kept quirks,
//! and the lookup paths the upstream tests do not reach.

use super::carried_index_rw::{sm, sm_tag};
use crate::lsmt_index::format::{DiskSegmentMapping, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::{
    ComboIndex, IndexError, LogIndex, MutableIndex, ReadOnlyIndex, Segment, SegmentMapping,
};
use std::sync::Arc;

fn bad(position: usize) -> IndexError {
    IndexError::InvalidMappingList { position }
}

/// `new` does not sort: it refuses a list that is out of order.
#[test]
fn read_only_index_new_refuses_a_list_out_of_order() {
    let list = vec![sm(0, 10, 0), sm(100, 10, 0), sm(50, 10, 0)];
    assert_eq!(ReadOnlyIndex::new(list).unwrap_err(), bad(2));
}

/// Known quirk: `merge` tags a mapping with its layer number cut to 8 bits, so
/// layer 256 gets tag 0, the tag of the top layer.
#[test]
fn merge_cuts_the_layer_number_to_8_bits() {
    let layers: Vec<ReadOnlyIndex> = (0..257)
        .map(|i| ReadOnlyIndex::new(vec![sm(i * 8, 8, 0)]).unwrap())
        .collect();
    let refs: Vec<&ReadOnlyIndex> = layers.iter().collect();
    let merged = ReadOnlyIndex::merge(&refs);
    let tags: Vec<u8> = merged.mappings().iter().map(|m| m.tag).collect();
    assert_eq!(tags.len(), 257);
    assert_eq!(tags[255..], [255, 0]);
}

#[test]
fn mutable_lookup_clips_the_mappings_at_both_ends_of_the_query() {
    let mut idx = MutableIndex::new();
    assert!(idx.is_empty());
    for m in [sm(0, 10, 100), sm(10, 10, 200), sm(30, 10, 300)] {
        idx.insert(m).unwrap();
    }
    assert!(!idx.is_empty());

    // The count is of the mappings added; `out` keeps what it held.
    let mut out = vec![sm(999, 1, 0)];
    assert_eq!(idx.lookup(Segment::new(5, 30), &mut out), 3);
    assert_eq!(
        out,
        [
            sm(999, 1, 0),
            sm(5, 5, 105),
            sm(10, 10, 200),
            sm(30, 5, 300)
        ]
    );

    // A mapping that starts before the query and ends after it.
    out.clear();
    assert_eq!(idx.lookup(Segment::new(2, 3), &mut out), 1);
    assert_eq!(out, [sm(2, 3, 102)]);

    // The mapping before the query ends before it; then an empty query.
    out.clear();
    assert_eq!(idx.lookup(Segment::new(22, 5), &mut out), 0);
    assert_eq!(idx.lookup(Segment::new(5, 0), &mut out), 0);
    assert!(out.is_empty());
}

/// `new` refuses a zero-length mapping: first, last, or between two that touch.
#[test]
fn read_only_index_new_refuses_a_zero_length_mapping() {
    for position in 0..3 {
        let mut list = vec![sm(0, 4, 0), sm(4, 4, 4), sm(8, 4, 8)];
        list[position].segment.length = 0;
        assert_eq!(ReadOnlyIndex::new(list).unwrap_err(), bad(position));
    }
}

/// `new` refuses a zero-length mapping that lies inside another: with it in the
/// list, `lookup` would miss the sectors 5 to 9. Without it they are found.
#[test]
fn read_only_index_new_refuses_a_zero_length_mapping_inside_another() {
    let list = vec![sm(0, 10, 0), sm(5, 0, 0), sm(10, 10, 10)];
    assert_eq!(ReadOnlyIndex::new(list).unwrap_err(), bad(1));
    let idx = ReadOnlyIndex::new(vec![sm(0, 10, 0), sm(10, 10, 10)]).unwrap();
    let mut out = Vec::new();
    for sector in 5..10 {
        assert_eq!(idx.lookup(Segment::new(sector, 1), &mut out), 1);
    }
    let found: Vec<SegmentMapping> = (5..10).map(|sector| sm(sector, 1, sector)).collect();
    assert_eq!(out, found);
}

/// A mapping may start where the one before it ends; one sector lower is refused.
#[test]
fn read_only_index_new_refuses_an_overlap_of_one_sector() {
    let list = vec![sm(0, 10, 0), sm(9, 10, 9)];
    assert_eq!(ReadOnlyIndex::new(list).unwrap_err(), bad(1));
}

/// `new` accepts an end at `u64::MAX` and refuses one past it, with overflow checks on or off.
#[test]
fn read_only_index_new_refuses_an_end_past_u64_max() {
    ReadOnlyIndex::new(vec![sm(0, 4, 0), sm(u64::MAX - 2, 2, 4)]).unwrap();
    let list = vec![sm(0, 4, 0), sm(u64::MAX - 1, 2, 4)];
    assert_eq!(ReadOnlyIndex::new(list).unwrap_err(), bad(1));
}

/// The padding record of an index block (every bit of the 50-bit offset set,
/// length 0) is refused where it stands, so a loader must drop it before `new`.
#[test]
fn read_only_index_new_refuses_a_padding_record() {
    let padding = SegmentMapping::new((1 << 50) - 1, 0, 0, false, 0);
    let stored = DiskSegmentMapping::from_memory(&padding).unwrap();
    let list = vec![sm(0, 4, 0), stored.to_memory().unwrap()];
    assert_eq!(ReadOnlyIndex::new(list).unwrap_err(), bad(1));
}

/// `new` accepts every list the indexes of this crate give, as it is and read back
/// from its stored records: 150 rounds from a fixed seed, 10 lists in each.
#[test]
fn read_only_index_new_accepts_the_lists_the_indexes_give() {
    let mut state = 1_u64;
    let mut next = |below: u64| {
        state = state.wrapping_mul(0x5851_F42D_4C95_7F2D).wrapping_add(1);
        (state >> 33) % below
    };
    let disk = |m: &SegmentMapping| {
        let record = DiskSegmentMapping::from_memory(m).unwrap();
        record.to_memory().unwrap()
    };
    let (mut lower, mut lists, mut mappings) = (ReadOnlyIndex::default(), 0, 0);
    for _ in 0..150 {
        let mut mi = MutableIndex::new();
        for _ in 0..next(40) {
            let (offset, length) = (next(500), u32::try_from(next(30)).unwrap());
            let m = SegmentMapping::new(offset, length, next(900), next(4) == 0, 0);
            mi.insert(m).unwrap();
        }
        let top = ReadOnlyIndex::new(mi.dump()).unwrap();
        let (mut hits, mut packed) = (Vec::new(), mi.dump());
        mi.lookup(Segment::new(0, 600), &mut hits);
        crate::lsmt_index::index::compress_raw_index(&mut packed);
        let merged = ReadOnlyIndex::merge(&[&top, &lower]);
        let stack = top.stack_onto(&lower).unwrap().mappings().to_vec();
        for list in [mi.dump(), hits, packed, merged.mappings().to_vec(), stack] {
            (lists, mappings) = (lists + 2, mappings + 2 * list.len());
            ReadOnlyIndex::new(list.iter().map(disk).collect()).unwrap();
            ReadOnlyIndex::new(list).unwrap();
        }
        lower = merged;
    }
    assert_eq!((lists, mappings), (1500, 56226));
}

/// A physical offset this near `u64::MAX` makes `forward_offset_to` overflow, a
/// kept quirk, so the next three tests show where the index never moves a
/// mapping's front: past the end of the query, or onto its own end. With
/// overflow checks on, a call there would panic. `insert` refuses such an
/// offset, so the tests put the mapping in with the private `insert_checked`.
const NEAR_MAX: u64 = u64::MAX - 3;

/// An empty index returns 0 for a query that ends past `u64::MAX`.
#[test]
fn read_only_lookup_of_an_empty_index_returns_first() {
    let idx = ReadOnlyIndex::new(Vec::new()).unwrap();
    let mut out = Vec::new();
    assert_eq!(idx.lookup(Segment::new(u64::MAX, 1), &mut out), 0);
    assert!(out.is_empty());
}

/// A mapping that ends where the new one ends leaves a left part only.
#[test]
fn mutable_insert_over_the_end_of_a_mapping_leaves_no_right_part() {
    let mut idx = MutableIndex::new();
    idx.insert_checked(sm(0, 10, NEAR_MAX));
    idx.insert(sm(5, 5, 0)).unwrap();
    assert_eq!(idx.dump(), [sm(0, 5, NEAR_MAX), sm(5, 5, 0)]);
}

/// A mapping that ends where the query starts is not part of it.
#[test]
fn mutable_lookup_skips_a_mapping_that_ends_at_the_query() {
    let mut idx = MutableIndex::new();
    idx.insert_checked(sm(0, 10, NEAR_MAX));
    let mut out = Vec::new();
    assert_eq!(idx.lookup(Segment::new(10, 5), &mut out), 0);
    assert!(out.is_empty());
}

/// What the lookups `(1, 1)` and `(1, 2)` return, one after the other.
fn tails(idx: &dyn LogIndex) -> Vec<SegmentMapping> {
    let mut out = Vec::new();
    idx.lookup(Segment::new(1, 1), &mut out);
    idx.lookup(Segment::new(1, 2), &mut out);
    out
}

/// Not in the ported source: both indexes refuse a backed mapping whose physical
/// range reaches the marker, so no lookup returns a backed sector as unbacked.
/// The refused mapping has `moffset = marker - 1` and length 2: one step of its
/// front would land on the marker.
/// At `marker - 3` (the control) and at `marker - 2` (`moffset + length ==
/// marker`, the boundary) both accept it, and the sector at offset 1 stays backed.
#[test]
fn indexes_refuse_a_mapping_that_reaches_the_marker() {
    const M: u64 = NO_PHYSICAL_OFFSET;
    for tag in [0, 255] {
        for moffset in [M - 3, M - 2] {
            let tail = sm_tag(1, 1, moffset + 1, tag);
            assert!(tail.has_physical_range());
            let ro = ReadOnlyIndex::new(vec![sm_tag(0, 2, moffset, tag)]).unwrap();
            assert_eq!(tails(&ro), [tail, tail]);
            let mut rw = MutableIndex::new();
            rw.insert(sm_tag(0, 2, moffset, tag)).unwrap();
            assert_eq!(tails(&rw), [tail, tail]);
        }
        let bad = sm_tag(0, 2, M - 1, tag);
        let refused = IndexError::PhysicalRangePastMarker {
            moffset: M - 1,
            length: 2,
        };
        assert_eq!(
            ReadOnlyIndex::new(vec![sm(8, 2, 0), bad]).unwrap_err(),
            refused
        );
        let mut rw = MutableIndex::new();
        assert_eq!(rw.insert(bad), Err(refused));
        assert!(tails(&rw).is_empty());
        // A refused insert leaves the mappings that are there as they were.
        rw.insert(sm(0, 4, 100)).unwrap();
        assert_eq!(rw.insert(bad), Err(refused));
        assert_eq!(rw.dump(), [sm(0, 4, 100)]);
    }
}

/// A zeroed mapping with the refused range: `ReadOnlyIndex::new` drops its
/// physical offset first and so accepts it; `MutableIndex::insert` keeps the
/// offset of a backed zero and so refuses it.
#[test]
fn zeroed_mapping_that_reaches_the_marker_is_normalized_or_refused() {
    const M: u64 = NO_PHYSICAL_OFFSET;
    let zero = SegmentMapping::new(0, 2, M - 1, true, 0);
    let ro = ReadOnlyIndex::new(vec![zero]).unwrap();
    assert_eq!(ro.mappings(), [SegmentMapping::new(0, 2, M, true, 0)]);
    let refused = IndexError::PhysicalRangePastMarker {
        moffset: M - 1,
        length: 2,
    };
    assert_eq!(MutableIndex::new().insert(zero), Err(refused));
}

/// Not in the ported source: `ReadOnlyIndex::new` refuses a data mapping (not zeroed)
/// whose physical offset is the marker itself, at any length and at any place in the
/// list: it would be data without backing. The zeroed twin is an unbacked zero, and
/// `new` takes it.
#[test]
fn read_only_index_new_refuses_a_data_mapping_at_the_marker() {
    const M: u64 = NO_PHYSICAL_OFFSET;
    for length in [12288, 1, 0] {
        let data = SegmentMapping::new(0, length, M, false, 0);
        let refused = IndexError::PhysicalRangePastMarker { moffset: M, length };
        assert_eq!(ReadOnlyIndex::new(vec![data]).unwrap_err(), refused);
        let after_a_good_one = vec![sm(0, 4, 100), SegmentMapping::new(4, length, M, false, 0)];
        assert_eq!(ReadOnlyIndex::new(after_a_good_one).unwrap_err(), refused);
    }
    let zero = SegmentMapping::new(0, 12288, M, true, 0);
    assert_eq!(ReadOnlyIndex::new(vec![zero]).unwrap().mappings(), [zero]);
}

/// Not in the ported source: `MutableIndex::insert` refuses the same data mapping,
/// into an empty index and into one that holds a mapping, and leaves the index as
/// it was. It takes the zeroed twin.
#[test]
fn mutable_insert_refuses_a_data_mapping_at_the_marker() {
    const M: u64 = NO_PHYSICAL_OFFSET;
    for length in [12288, 1, 0] {
        let data = SegmentMapping::new(0, length, M, false, 0);
        let refused = IndexError::PhysicalRangePastMarker { moffset: M, length };
        let mut rw = MutableIndex::new();
        assert_eq!(rw.insert(data), Err(refused));
        assert!(rw.is_empty());
        rw.insert(sm(0, 4, 100)).unwrap();
        let before = rw.dump();
        assert_eq!(rw.insert(data), Err(refused));
        assert_eq!(rw.dump(), before);
        assert_eq!(before, [sm(0, 4, 100)]);
    }
    let zero = SegmentMapping::new(0, 12288, M, true, 0);
    let mut rw = MutableIndex::new();
    rw.insert(zero).unwrap();
    assert_eq!(rw.dump(), [zero]);
}

/// The bound from both sides, in both indexes: a mapping whose end is exactly
/// `u64::MAX` is taken, and the mapping one sector further is refused.
#[test]
fn an_end_of_exactly_u64_max_is_taken_and_one_past_it_is_refused() {
    let at = sm(u64::MAX - 1, 1, 0);
    let past = sm(u64::MAX, 1, 0);
    assert_eq!(ReadOnlyIndex::new(vec![at]).unwrap().mappings(), [at]);
    assert_eq!(ReadOnlyIndex::new(vec![past]).unwrap_err(), bad(0));
    let mut idx = MutableIndex::new();
    idx.insert(at).unwrap();
    assert_eq!(idx.insert(past), Err(bad(0)));
    assert_eq!(idx.dump(), [at]);
}

/// Not in the ported source: `insert` refuses a mapping that ends past `u64::MAX`
/// and leaves the index as it was, so its list stays one that `ReadOnlyIndex::new`
/// takes. A mapping that ends at `u64::MAX` is taken and cuts the one under it.
#[test]
fn mutable_insert_refuses_an_end_past_u64_max_and_keeps_the_index() {
    let mut idx = MutableIndex::new();
    idx.insert(sm(u64::MAX - 4, 4, 0)).unwrap();
    let before = idx.dump();
    for (length, zeroed) in [(2, false), (2, true), (u32::MAX, false)] {
        let past = SegmentMapping::new(u64::MAX - 1, length, 0, zeroed, 0);
        assert_eq!(idx.insert(past), Err(bad(0)));
        assert_eq!(idx.dump(), before);
    }
    assert_eq!(before, [sm(u64::MAX - 4, 4, 0)]);
    ReadOnlyIndex::new(idx.dump()).unwrap();

    idx.insert(sm(u64::MAX - 2, 2, 100)).unwrap();
    let cut = [sm(u64::MAX - 4, 2, 0), sm(u64::MAX - 2, 2, 100)];
    assert_eq!(idx.dump(), cut);
    ReadOnlyIndex::new(idx.dump()).unwrap();
    // A mapping of length 0 is dropped as before, wherever it starts.
    idx.insert(sm(u64::MAX, 0, 0)).unwrap();
    assert_eq!(idx.dump(), cut);
}

/// Not in the ported source: `insert` refuses what `MutableIndex::insert` now
/// refuses too, and keeps its upper index as it was.
#[test]
fn combo_insert_refuses_an_end_past_u64_max_and_a_data_mapping_at_the_marker() {
    let mut ci = ComboIndex::new(upper_of(&[(0, 0)]), None, 0);
    assert_eq!(ci.insert(sm(u64::MAX - 1, 2, 0)), Err(bad(0)));
    let refused = IndexError::PhysicalRangePastMarker {
        moffset: NO_PHYSICAL_OFFSET,
        length: 2,
    };
    assert_eq!(ci.insert(sm(8, 2, NO_PHYSICAL_OFFSET)), Err(refused));
    assert_eq!(ci.upper.dump(), [sm(0, 8, 0)]);
}

/// The queries that end past `u64::MAX`, or at it, and the part of the mapping
/// `sm(u64::MAX - 2, 2, 4)` (the sectors `u64::MAX - 2` and `u64::MAX - 1`) each must
/// return. No mapping holds the sector `u64::MAX`, so a query that starts there finds
/// nothing.
fn queries_at_the_top() -> Vec<(Segment, Vec<SegmentMapping>)> {
    let whole = sm(u64::MAX - 2, 2, 4);
    let last = sm(u64::MAX - 1, 1, 5);
    vec![
        (Segment::new(u64::MAX - 1, 2), vec![last]),
        (Segment::new(u64::MAX - 1, u32::MAX), vec![last]),
        (Segment::new(u64::MAX - 2, 3), vec![whole]),
        (Segment::new(u64::MAX - 5, 100), vec![whole]),
        (Segment::new(u64::MAX, 1), vec![]),
        (Segment::new(u64::MAX, u32::MAX), vec![]),
        // Ends at `u64::MAX`: no overflow, the same answer as before.
        (Segment::new(u64::MAX - 1, 1), vec![last]),
        (Segment::new(u64::MAX - 2, 2), vec![whole]),
    ]
}

fn assert_finds_the_top(idx: &dyn LogIndex) {
    for (query, expected) in queries_at_the_top() {
        let mut out = Vec::new();
        assert_eq!(idx.lookup(query, &mut out), expected.len(), "{query:?}");
        assert_eq!(out, expected, "{query:?}");
    }
}

/// Not in the ported source: a query that ends past `u64::MAX` is cut at `u64::MAX`
/// and returns the mapped sectors below it.
#[test]
fn read_only_lookup_of_a_query_past_u64_max_returns_the_sectors_below_it() {
    let idx = ReadOnlyIndex::new(vec![sm(0, 4, 0), sm(u64::MAX - 2, 2, 4)]).unwrap();
    assert_finds_the_top(&idx);
}

/// As the read-only index: the mutable index cuts the query at `u64::MAX`, for the
/// mapping that starts before the query and for the ones that start inside it.
#[test]
fn mutable_lookup_of_a_query_past_u64_max_returns_the_sectors_below_it() {
    let mut idx = MutableIndex::new();
    idx.insert(sm(0, 4, 0)).unwrap();
    idx.insert(sm(u64::MAX - 2, 2, 4)).unwrap();
    assert_finds_the_top(&idx);
}

/// The combined index cuts the query at `u64::MAX` too: with no lower index, with
/// the mapping in the lower index, and with the query's last gap filled from the
/// lower index up to `u64::MAX`.
#[test]
fn combo_lookup_of_a_query_past_u64_max_returns_the_sectors_below_it() {
    let mut upper = MutableIndex::new();
    upper.insert(sm(u64::MAX - 2, 2, 4)).unwrap();
    assert_finds_the_top(&ComboIndex::new(upper, None, 0));

    let lower = Arc::new(ReadOnlyIndex::new(vec![sm(u64::MAX - 2, 2, 4)]).unwrap());
    assert_finds_the_top(&ComboIndex::new(MutableIndex::new(), Some(lower), 0));

    let lower = Arc::new(ReadOnlyIndex::new(vec![sm(u64::MAX - 8, 8, 100)]).unwrap());
    let mut upper = MutableIndex::new();
    upper.insert(sm(u64::MAX - 4, 2, 4)).unwrap();
    let ci = ComboIndex::new(upper, Some(lower), 0);
    let mut out = Vec::new();
    assert_eq!(ci.lookup(Segment::new(u64::MAX - 6, 100), &mut out), 3);
    assert_eq!(
        out,
        [
            sm(u64::MAX - 6, 2, 102),
            sm(u64::MAX - 4, 2, 4),
            sm(u64::MAX - 2, 2, 106)
        ]
    );
}

fn caught<T>(f: impl FnOnce() -> T + std::panic::UnwindSafe) -> Option<T> {
    std::panic::catch_unwind(f).ok()
}

/// Plain `a + b` under this build's overflow setting: `None` where it panics
/// (overflow checks on), the wrapped sum where they are off.
fn plain_add(a: u8, b: u8) -> Option<u8> {
    caught(|| std::hint::black_box(a) + std::hint::black_box(b))
}

fn upper_of(mappings: &[(u64, u8)]) -> MutableIndex {
    let mut upper = MutableIndex::new();
    for &(offset, tag) in mappings {
        upper.insert(sm_tag(offset, 8, offset, tag)).unwrap();
    }
    upper
}

/// Known quirk: `new` adds the layer count to each upper tag with a plain `+`,
/// so past `u8::MAX` it panics or wraps as `+` does, never saturates.
#[test]
fn combo_new_adds_the_layer_count_as_plain_addition() {
    let upper = upper_of(&[(0, 200)]);
    match std::panic::catch_unwind(move || ComboIndex::new(upper, None, 100)) {
        Ok(index) => {
            assert_eq!(index.upper.dump()[0].tag, 44);
            assert_eq!(plain_add(200, 100), Some(44));
        }
        Err(payload) => {
            // Any other panic is not the quirk and fails the test.
            let message = payload
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| payload.downcast_ref::<String>().map(String::as_str));
            assert_eq!(message, Some("attempt to add with overflow"));
            assert_eq!(plain_add(200, 100), None);
        }
    }
}

/// Known quirk: `insert` stores the tag as given; only `new` adds the layer
/// count.
#[test]
fn combo_insert_keeps_the_tag_as_given() {
    let mut ci = ComboIndex::new(upper_of(&[(0, 0)]), None, 3);
    ci.insert(sm_tag(8, 8, 8, 0)).unwrap();
    assert_eq!(ci.upper_len(), 2);
    assert_eq!(ci.upper.dump(), [sm_tag(0, 8, 0, 3), sm_tag(8, 8, 8, 0)]);
}

/// Not in the ported source: `insert` refuses what `MutableIndex::insert` refuses.
#[test]
fn combo_insert_refuses_a_mapping_that_reaches_the_marker() {
    let mut ci = ComboIndex::new(upper_of(&[(0, 0)]), None, 0);
    let refused = IndexError::PhysicalRangePastMarker {
        moffset: NO_PHYSICAL_OFFSET - 1,
        length: 2,
    };
    assert_eq!(ci.insert(sm(8, 2, NO_PHYSICAL_OFFSET - 1)), Err(refused));
    assert_eq!(ci.upper.dump(), [sm(0, 8, 0)]);
}

/// The count is of the mappings added, with and without a lower index.
#[test]
fn combo_lookup_counts_only_the_mappings_it_adds() {
    let lower = Arc::new(ReadOnlyIndex::new(vec![sm(0, 32, 100)]).unwrap());
    let with_lower = vec![
        sm(2, 2, 102),
        sm(4, 8, 4),
        sm(12, 4, 112),
        sm(16, 8, 16),
        sm(24, 6, 124),
    ];
    for (lower, expected) in [
        (None, vec![sm(4, 8, 4), sm(16, 8, 16)]),
        (Some(lower), with_lower),
    ] {
        let ci = ComboIndex::new(upper_of(&[(4, 0), (16, 0)]), lower, 0);
        let mut out = vec![sm(999, 1, 0)];
        assert_eq!(ci.lookup(Segment::new(2, 28), &mut out), expected.len());
        assert_eq!(out[1..], expected);
        assert_eq!(ci.lookup(Segment::new(2, 0), &mut out), 0);
        // A query that ends inside an upper mapping leaves no gap at the end.
        out.clear();
        assert_eq!(ci.lookup(Segment::new(18, 4), &mut out), 1);
        assert_eq!(out, [sm(18, 4, 18)]);
    }
}
