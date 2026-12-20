//! Tests of the ported indexes beyond the carried upstream ones: the kept quirks,
//! and the lookup paths the upstream tests do not reach.

use super::carried_index_rw::{sm, sm_tag};
use crate::format::NO_PHYSICAL_OFFSET;
use crate::index::{
    ComboIndex, IndexError, LogIndex, MutableIndex, ReadOnlyIndex, Segment, SegmentMapping,
};
use std::sync::Arc;

/// Known quirk: `new` keeps its input order; it does not sort.
#[test]
fn read_only_index_new_keeps_the_input_order() {
    let idx = ReadOnlyIndex::new(vec![sm(100, 10, 0), sm(0, 10, 0)]).unwrap();
    let offsets: Vec<u64> = idx.mappings().iter().map(|m| m.offset()).collect();
    assert_eq!(offsets, [100, 0]);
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

/// `new` does not refuse a zero-length mapping, so one can be in the list. In
/// this list it starts where the mapping before it ends, so the ends stay in
/// order (4, 4, 8) and `lookup` skips it. The count is of the mappings added.
#[test]
fn read_only_lookup_skips_a_zero_length_mapping() {
    let idx = ReadOnlyIndex::new(vec![sm(0, 4, 0), sm(4, 0, 9), sm(4, 4, 4)]).unwrap();
    let mut out = vec![sm(999, 1, 0)];
    assert_eq!(idx.lookup(Segment::new(0, 8), &mut out), 2);
    assert_eq!(out, [sm(999, 1, 0), sm(0, 4, 0), sm(4, 4, 4)]);
}

/// Pins today's behaviour; it changes when `new` refuses or drops such a list.
#[test]
fn read_only_lookup_misses_sectors_under_a_zero_length_mapping_inside_another() {
    let idx = ReadOnlyIndex::new(vec![sm(0, 10, 0), sm(5, 0, 0), sm(10, 10, 10)]).unwrap();
    let mut out = Vec::new();
    for sector in 5..10 {
        assert_eq!(idx.lookup(Segment::new(sector, 1), &mut out), 0);
    }
    assert!(out.is_empty());
    for sector in [4, 10] {
        assert_eq!(idx.lookup(Segment::new(sector, 1), &mut out), 1);
    }
    assert_eq!(out, [sm(4, 1, 4), sm(10, 1, 10)]);
}

/// A physical offset this near `u64::MAX` makes `forward_offset_to` overflow, a
/// kept quirk, so the next three tests show where the index never moves a
/// mapping's front: past the end of the query, or onto its own end. With
/// overflow checks on, a call there would panic. `insert` refuses such an
/// offset, so the tests put the mapping in with the private `insert_checked`.
const NEAR_MAX: u64 = u64::MAX - 3;

/// An empty index returns before it reads `query.end()`, which here is past
/// `u64::MAX`.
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
