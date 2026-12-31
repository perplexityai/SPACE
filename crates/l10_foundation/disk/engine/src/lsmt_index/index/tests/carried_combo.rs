// Ported from AgentENV storage/overlaybd/src/lsmt/index.rs L809-938 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/index.rs L1265-1283 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! Upstream tests that need ComboIndex (2 of 18, plus their helper), carried
//! with two edits. Each call of `ReadOnlyIndex::new`, `ReadOnlyIndex::merge`,
//! `ComboIndex::new` and `MutableIndex::insert` ends in `.unwrap()`, because all
//! four return a `Result` here, and rustfmt lays out the lines of those calls
//! anew. The helper passes its count of layers as it is, where the source casts
//! it to a `u8`, because `ComboIndex::new` takes a `usize` here. The helper reads
//! the mappings of an index with `iter`, because the index here does not hold them
//! as a list. The rest is byte-identical (indentation moved out of the inline
//! module).

use super::carried_index_rw::{assert_mappings_eq, sm, sm_tag};
use crate::lsmt_index::index::{
    ComboIndex, LogIndex, MutableIndex, ReadOnlyIndex, Segment, SegmentMapping,
};
use std::sync::Arc;

fn run_merge_combo_test(indexes: &[&ReadOnlyIndex], expected: &[SegmentMapping]) {
    let n = indexes.len();
    if n == 0 {
        return;
    }

    let mut idx0 = MutableIndex::new();
    for m in indexes[0].iter() {
        idx0.insert(m).unwrap();
    }

    let mi = if n > 1 {
        Some(Arc::new(ReadOnlyIndex::merge(&indexes[1..]).unwrap()))
    } else {
        None
    };

    let ro_layers_count = n - 1;
    let ci = ComboIndex::new(idx0, mi, ro_layers_count).unwrap();

    let mut out = Vec::new();
    let count = ci.lookup(Segment::new(0, 10000), &mut out);

    assert_eq!(count, expected.len(), "Result count mismatch");
    assert_mappings_eq(&out, expected);
}

/// TEST(Index, merge)
#[test]
fn test_index_merge() {
    let idx0 = ReadOnlyIndex::new(vec![sm(5, 5, 0), sm(10, 10, 50), sm(100, 10, 20)]).unwrap();

    let idx1 = ReadOnlyIndex::new(vec![
        sm(0, 1, 7),
        sm(2, 4, 5),
        sm(15, 10, 22),
        sm(30, 15, 89),
        sm(87, 50, 32),
        sm(150, 10, 84),
    ])
    .unwrap();

    let idx2 = ReadOnlyIndex::new(vec![
        sm(1, 3, 134),
        sm(8, 4, 873),
        sm(18, 72, 320),
        sm(100, 100, 4893),
        sm(1000, 1000, 39823),
    ])
    .unwrap();

    let idx3 = ReadOnlyIndex::new(vec![
        sm(23, 10, 0),
        sm(65, 10, 50),
        sm(89, 10, 20),
        sm(230, 43, 432),
        sm(1999, 31, 2393),
    ])
    .unwrap();

    let all_indexes = [&idx0, &idx1, &idx2, &idx3];

    // --- Case 1: Merge 2 layers (idx0, idx1) ---
    // idx0 (Upper) -> Tag += 1 => Tag 1
    // idx1 (Lower) -> Tag 0
    run_merge_combo_test(
        &all_indexes[0..2],
        &[
            sm_tag(0, 1, 7, 0),
            sm_tag(2, 3, 5, 0),
            sm_tag(5, 5, 0, 1),
            sm_tag(10, 10, 50, 1),
            sm_tag(20, 5, 27, 0),
            sm_tag(30, 15, 89, 0),
            sm_tag(87, 13, 32, 0),
            sm_tag(100, 10, 20, 1),
            sm_tag(110, 27, 55, 0),
            sm_tag(150, 10, 84, 0),
        ],
    );

    // --- Case 2: Merge 3 layers (idx0, idx1, idx2) ---
    // idx0 (Upper) -> Tag += 2 => Tag 2
    // Lower (idx1, idx2): idx1 -> Tag 0, idx2 -> Tag 1
    run_merge_combo_test(
        &all_indexes[0..3],
        &[
            sm_tag(0, 1, 7, 0),
            sm_tag(1, 1, 134, 1),
            sm_tag(2, 3, 5, 0),
            sm_tag(5, 5, 0, 2),
            sm_tag(10, 10, 50, 2),
            sm_tag(20, 5, 27, 0),
            sm_tag(25, 5, 327, 1),
            sm_tag(30, 15, 89, 0),
            sm_tag(45, 42, 347, 1),
            sm_tag(87, 13, 32, 0),
            sm_tag(100, 10, 20, 2),
            sm_tag(110, 27, 55, 0),
            sm_tag(137, 13, 4930, 1),
            sm_tag(150, 10, 84, 0),
            sm_tag(160, 40, 4953, 1),
            sm_tag(1000, 1000, 39823, 1),
        ],
    );

    // --- Case 3: Merge 4 layers (idx0, idx1, idx2, idx3) ---
    // idx0 (Upper) -> Tag += 3 => Tag 3
    // Lower: idx1 -> 0, idx2 -> 1, idx3 -> 2
    run_merge_combo_test(
        &all_indexes[0..4],
        &[
            sm_tag(0, 1, 7, 0),
            sm_tag(1, 1, 134, 1),
            sm_tag(2, 3, 5, 0),
            sm_tag(5, 5, 0, 3),
            sm_tag(10, 10, 50, 3),
            sm_tag(20, 5, 27, 0),
            sm_tag(25, 5, 327, 1),
            sm_tag(30, 15, 89, 0),
            sm_tag(45, 42, 347, 1),
            sm_tag(87, 13, 32, 0),
            sm_tag(100, 10, 20, 3),
            sm_tag(110, 27, 55, 0),
            sm_tag(137, 13, 4930, 1),
            sm_tag(150, 10, 84, 0),
            sm_tag(160, 40, 4953, 1),
            sm_tag(230, 43, 432, 2),
            sm_tag(1000, 1000, 39823, 1),
            sm_tag(2000, 30, 2394, 2),
        ],
    );
}

#[test]
fn test_combo_index_gaps() {
    let lower =
        Arc::new(ReadOnlyIndex::new(vec![sm(0, 10, 0), sm(20, 10, 100), sm(40, 10, 200)]).unwrap());
    let mut upper = MutableIndex::new();
    upper.insert(sm(5, 5, 500)).unwrap();
    upper.insert(sm(25, 5, 600)).unwrap();

    let ci = ComboIndex::new(upper, Some(lower), 1).unwrap();
    let mut out = Vec::new();
    ci.lookup(Segment::new(0, 50), &mut out);

    // Should have: lower[0,5), upper[5,10), lower[10,20), lower[20,25), upper[25,30), lower[30,40), lower[40,50)
    assert!(!out.is_empty());
    assert_eq!(out[0].offset(), 0);
}
