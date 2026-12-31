// Ported from AgentENV storage/overlaybd/src/lsmt/index.rs L720-799 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/index.rs L801-807 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/index.rs L940-991 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/index.rs L1168-1263 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! Upstream tests of the mutable and read-only indexes (8 of 18), carried with
//! three edits: the three helpers are `pub(super)` so `carried_combo.rs` can use
//! them; one line, marked `Edit:`, says `x.unwrap_err()` for
//! `assert!(x.is_err())` (clippy `assertions_on_result_states`); and each call of
//! `ReadOnlyIndex::new`, `ReadOnlyIndex::merge` and `MutableIndex::insert` ends in
//! `.unwrap()`, because all three return a `Result` here, and rustfmt lays out
//! one such line anew.

use crate::lsmt_index::format::NO_PHYSICAL_OFFSET;
use crate::lsmt_index::index::{LogIndex, MutableIndex, ReadOnlyIndex, Segment, SegmentMapping};

pub(super) fn assert_mappings_eq(actual: &[SegmentMapping], expected: &[SegmentMapping]) {
    assert_eq!(
        actual.len(),
        expected.len(),
        "Count mismatch.\nActual: {:?}\nExpected: {:?}",
        actual,
        expected
    );
    for (i, (a, e)) in actual.iter().zip(expected.iter()).enumerate() {
        assert_eq!(a, e, "Mismatch at index {}", i);
    }
}

/// TEST(Index, lookup)
#[test]
fn test_readonly_lookup() {
    let mappings = vec![
        SegmentMapping::new(0, 10, 0, false, 0),
        SegmentMapping::new(10, 10, 50, false, 0),
        SegmentMapping::new(100, 10, 20, false, 0),
    ];
    let idx = ReadOnlyIndex::new(mappings).unwrap();

    // Case 1: normal overlap
    let mut out = Vec::new();
    idx.lookup(Segment::new(5, 10), &mut out);
    let expected = vec![
        SegmentMapping::new(5, 5, 5, false, 0),
        SegmentMapping::new(10, 5, 50, false, 0),
    ];
    assert_mappings_eq(&out, &expected);

    // Case 2: partial middle overlap
    out.clear();
    idx.lookup(Segment::new(16, 10), &mut out); // [16, 26) intersects [10, 20) at [16, 20)
    let expected = vec![SegmentMapping::new(16, 4, 56, false, 0)];
    assert_mappings_eq(&out, &expected);

    // Case 3: gap
    out.clear();
    idx.lookup(Segment::new(26, 10), &mut out); // [26, 36) in gap
    assert!(out.is_empty());

    // Case 4: multiple segments
    out.clear();
    idx.lookup(Segment::new(6, 100), &mut out); // [6, 106)
    let expected = vec![
        SegmentMapping::new(6, 4, 6, false, 0),
        SegmentMapping::new(10, 10, 50, false, 0),
        SegmentMapping::new(100, 6, 20, false, 0),
    ];
    assert_mappings_eq(&out, &expected);
}

/// TEST(Index0, insert)
#[test]
fn test_mutable_insert() {
    let mut idx = MutableIndex::new();

    idx.insert(SegmentMapping::new(0, 20, 0, false, 0)).unwrap();
    idx.insert(SegmentMapping::new(10, 15, 50, false, 0))
        .unwrap();
    idx.insert(SegmentMapping::new(30, 100, 20, false, 0))
        .unwrap();
    idx.insert(SegmentMapping::new(5, 10, 3, false, 0)).unwrap();
    idx.insert(SegmentMapping::new(40, 10, 123, false, 0))
        .unwrap();
    idx.insert(SegmentMapping::new(200, 10, 2133, false, 0))
        .unwrap();
    idx.insert(SegmentMapping::new(150, 100, 21, false, 0))
        .unwrap();

    let expected = vec![
        SegmentMapping::new(0, 5, 0, false, 0),
        SegmentMapping::new(5, 10, 3, false, 0),
        SegmentMapping::new(15, 10, 55, false, 0),
        SegmentMapping::new(30, 10, 20, false, 0),
        SegmentMapping::new(40, 10, 123, false, 0),
        SegmentMapping::new(50, 80, 40, false, 0),
        SegmentMapping::new(150, 100, 21, false, 0),
    ];

    let actual = idx.dump();
    assert_mappings_eq(&actual, &expected);
}

pub(super) fn sm(offset: u64, length: u32, moffset: u64) -> SegmentMapping {
    SegmentMapping::new(offset, length, moffset, false, 0)
}

pub(super) fn sm_tag(offset: u64, length: u32, moffset: u64, tag: u8) -> SegmentMapping {
    SegmentMapping::new(offset, length, moffset, false, tag)
}

#[test]
fn test_stack_onto_matches_merge_of_all_layers() {
    // Top to bottom, as merge takes them; idx2 also holds a zeroed extent.
    let layers = [
        ReadOnlyIndex::new(vec![sm(5, 5, 0), sm(10, 10, 50), sm(100, 10, 20)]).unwrap(),
        ReadOnlyIndex::new(vec![
            sm(0, 1, 7),
            sm(2, 4, 5),
            sm(15, 10, 22),
            sm(30, 15, 89),
            sm(87, 50, 32),
            sm(150, 10, 84),
        ])
        .unwrap(),
        ReadOnlyIndex::new(vec![
            sm(1, 3, 134),
            SegmentMapping::new(8, 4, 873, true, 0),
            sm(18, 72, 320),
            sm(100, 100, 4893),
            sm(1000, 1000, 39823),
        ])
        .unwrap(),
        ReadOnlyIndex::new(vec![
            sm(23, 10, 0),
            sm(65, 10, 50),
            sm(89, 10, 20),
            sm(230, 43, 432),
            sm(1999, 31, 2393),
        ])
        .unwrap(),
    ];

    // Restack one layer at a time onto the bottom, as a sequence of
    // snapshots does, and compare each stack with a fresh merge.
    let mut stacked = ReadOnlyIndex::merge(&[&layers[3]]).unwrap();
    for top in (0..3).rev() {
        stacked = layers[top].stack_onto(&stacked).expect("stack layer");
        let refs: Vec<&ReadOnlyIndex> = layers[top..].iter().collect();
        assert_mappings_eq(
            &stacked.mappings(),
            &ReadOnlyIndex::merge(&refs).unwrap().mappings(),
        );
    }
}

#[test]
fn test_stack_onto_rejects_a_lower_tag_without_room() {
    let top = ReadOnlyIndex::new(vec![sm(0, 8, 0)]).unwrap();
    let full = ReadOnlyIndex::new(vec![sm(0, 8, 0), sm_tag(8, 8, 8, u8::MAX)]).unwrap();
    top.stack_onto(&full).unwrap_err(); // Edit: was assert!(…is_err())

    let room = ReadOnlyIndex::new(vec![sm(0, 8, 0), sm_tag(8, 8, 8, u8::MAX - 1)]).unwrap();
    let stacked = top.stack_onto(&room).expect("the last tag still fits");
    assert_mappings_eq(
        &stacked.mappings(),
        &[sm_tag(0, 8, 0, 0), sm_tag(8, 8, 8, u8::MAX)],
    );
}

#[test]
fn test_mutable_index_splits_backed_and_unbacked_zeros() {
    for physical_offset in [100, NO_PHYSICAL_OFFSET] {
        let mut idx = MutableIndex::new();
        idx.insert(SegmentMapping::new(10, 20, physical_offset, true, 0))
            .unwrap();
        idx.insert(sm(15, 5, 500)).unwrap();
        let right_offset = if physical_offset == NO_PHYSICAL_OFFSET {
            NO_PHYSICAL_OFFSET
        } else {
            physical_offset + 10
        };
        assert_eq!(
            idx.dump(),
            vec![
                SegmentMapping::new(10, 5, physical_offset, true, 0),
                sm(15, 5, 500),
                SegmentMapping::new(20, 10, right_offset, true, 0),
            ]
        );
    }
}

#[test]
fn test_readonly_index_normalizes_zeros_before_merge_and_lookup() {
    let old_zero = SegmentMapping::new(10, 20, 100, true, 0);
    let lower = ReadOnlyIndex::new(vec![old_zero]).unwrap();
    let top = ReadOnlyIndex::new(vec![sm(15, 5, 500)]).unwrap();
    let merged = ReadOnlyIndex::merge(&[&top, &lower]).unwrap();
    let mut out = Vec::new();
    merged.lookup(Segment::new(12, 12), &mut out);
    assert_eq!(
        out,
        vec![
            SegmentMapping::new(12, 3, NO_PHYSICAL_OFFSET, true, 1),
            sm(15, 5, 500),
            SegmentMapping::new(20, 4, NO_PHYSICAL_OFFSET, true, 1),
        ]
    );
    assert_eq!(old_zero.moffset, 100);
}

#[test]
fn test_readonly_index_edge_cases() {
    // Empty index
    let idx = ReadOnlyIndex::new(vec![]).unwrap();
    let mut out = Vec::new();
    let n = idx.lookup(Segment::new(0, 10), &mut out);
    assert_eq!(n, 0);
    assert!(out.is_empty());

    // Single mapping
    let idx = ReadOnlyIndex::new(vec![sm(10, 10, 0)]).unwrap();
    out.clear();
    idx.lookup(Segment::new(5, 20), &mut out);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0], sm(10, 10, 0));

    // Zero-length query
    out.clear();
    idx.lookup(Segment::new(10, 0), &mut out);
    assert!(out.is_empty());
}

#[test]
fn test_mutable_index_edge_cases() {
    let mut idx = MutableIndex::new();

    // Insert zero-length segment (should be ignored)
    idx.insert(SegmentMapping::new(10, 0, 100, false, 0))
        .unwrap();
    assert_eq!(idx.len(), 0);

    // Complete overlap
    idx.insert(sm(10, 20, 100)).unwrap();
    idx.insert(sm(10, 20, 200)).unwrap();
    assert_eq!(idx.len(), 1);
    let dump = idx.dump();
    assert_eq!(dump[0], sm(10, 20, 200));

    // Partial overlap - left side
    let mut idx2 = MutableIndex::new();
    idx2.insert(sm(10, 20, 100)).unwrap();
    idx2.insert(sm(5, 10, 200)).unwrap();
    let dump = idx2.dump();
    assert_eq!(dump.len(), 2);
    assert_eq!(dump[0], sm(5, 10, 200));
    assert_eq!(dump[1], sm(15, 15, 105));

    // Partial overlap - right side
    let mut idx3 = MutableIndex::new();
    idx3.insert(sm(10, 20, 100)).unwrap();
    idx3.insert(sm(25, 10, 200)).unwrap();
    let dump = idx3.dump();
    assert_eq!(dump.len(), 2);
    assert_eq!(dump[0], sm(10, 15, 100));
    assert_eq!(dump[1], sm(25, 10, 200));
}
