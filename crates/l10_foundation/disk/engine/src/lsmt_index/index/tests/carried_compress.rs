// Ported from AgentENV storage/overlaybd/src/lsmt/index.rs L720-732 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/index.rs L801-808 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/index.rs L993-1066 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/index.rs L1285-1357 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! Upstream compress tests of index.rs (5 of 18), carried unchanged (bodies byte-identical; indentation moved out of the inline module).

use crate::lsmt_index::format::NO_PHYSICAL_OFFSET;
use crate::lsmt_index::index::{
    Segment, SegmentMapping, compress_raw_index, compress_raw_index_predict,
};

fn assert_mappings_eq(actual: &[SegmentMapping], expected: &[SegmentMapping]) {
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

fn sm(offset: u64, length: u32, moffset: u64) -> SegmentMapping {
    SegmentMapping::new(offset, length, moffset, false, 0)
}

fn sm_tag(offset: u64, length: u32, moffset: u64, tag: u8) -> SegmentMapping {
    SegmentMapping::new(offset, length, moffset, false, tag)
}

fn run_compress_test(src: &[SegmentMapping], expected_rst: &[SegmentMapping]) {
    let n2 = expected_rst.len();

    // 1. Test Predict
    let n1cp = compress_raw_index_predict(src);
    assert_eq!(n1cp, n2, "Predict size mismatch");

    // 2. Test Compress
    let mut src_vec = src.to_vec();
    let n1c = compress_raw_index(&mut src_vec);
    assert_eq!(n1c, n2, "Compress size mismatch");

    // 3. Verify Content
    assert_mappings_eq(&src_vec, expected_rst);
}

/// TEST(Index, compress)
#[test]
fn test_index_compress() {
    // Case 1: Simple merge
    // {{5, 5, 0}, {10, 10, 5}, {100, 10, 20}}
    // -> {{5, 15, 0}, {100, 10, 20}}
    run_compress_test(
        &[sm(5, 5, 0), sm(10, 10, 5), sm(100, 10, 20)],
        &[sm(5, 15, 0), sm(100, 10, 20)],
    );

    // Case 2: Broken by physical offset (moffset)
    // {{5, 5, 0}, {10, 10, 5}, {20, 10, 15}, {100, 10, 20}}
    // -> {{5, 25, 0}, {100, 10, 20}}
    // Note: {10, 10, 5} ends at offset 20, mend 15. {20, 10, 15} starts at offset 20, moffset 15.
    // They are contiguous both logically and physically.
    run_compress_test(
        &[sm(5, 5, 0), sm(10, 10, 5), sm(20, 10, 15), sm(100, 10, 20)],
        &[sm(5, 25, 0), sm(100, 10, 20)],
    );

    // Case 3: Broken by Tag
    // {{5, 5, 0}, {10, 10, 5}, {20, 10, 15, 1}, {100, 10, 20}}
    // -> {{5, 15, 0}, {20, 10, 15, 1}, {100, 10, 20}}
    // The 3rd element has tag 1, so it cannot merge with the 2nd (tag 0).
    run_compress_test(
        &[
            sm(5, 5, 0),
            sm(10, 10, 5),
            sm_tag(20, 10, 15, 1),
            sm(100, 10, 20),
        ],
        &[sm(5, 15, 0), sm_tag(20, 10, 15, 1), sm(100, 10, 20)],
    );

    // Case 4: Broken by Tag (middle element)
    // {{5, 5, 0}, {10, 10, 5, 3}, {20, 10, 15, 3}, {30, 10, 20}}
    // -> {{5, 5, 0}, {10, 20, 5, 3}, {30, 10, 20}}
    // {10, 10, 5, 3} and {20, 10, 15, 3} merge because offsets, moffsets, and tags match.
    run_compress_test(
        &[
            sm(5, 5, 0),
            sm_tag(10, 10, 5, 3),
            sm_tag(20, 10, 15, 3),
            sm(30, 10, 20),
        ],
        &[sm(5, 5, 0), sm_tag(10, 20, 5, 3), sm(30, 10, 20)],
    );

    // Case 5: Broken by physical offset discontinuity (Review Fix Verification)
    // {{0, 10, 100}, {10, 10, 200}} -> No Merge
    // Segment 1 mend = 110, Segment 2 moffset = 200. Not contiguous.
    run_compress_test(
        &[sm(0, 10, 100), sm(10, 10, 200)],
        &[sm(0, 10, 100), sm(10, 10, 200)],
    );
}

#[test]
fn test_compress_with_zeroed_segments() {
    let mut mappings = vec![
        SegmentMapping::new(0, 10, NO_PHYSICAL_OFFSET, true, 0),
        SegmentMapping::new(10, 10, NO_PHYSICAL_OFFSET, true, 0),
    ];
    assert_eq!(compress_raw_index_predict(&mappings), 1);
    let n = compress_raw_index(&mut mappings);
    assert_eq!(n, 1);
    assert_eq!(
        mappings[0],
        SegmentMapping::new(0, 20, NO_PHYSICAL_OFFSET, true, 0)
    );
}

#[test]
fn test_compress_backed_zeros_requires_contiguous_physical_ranges() {
    let first = SegmentMapping::new(0, 10, 100, true, 0);
    let cases = [
        (SegmentMapping::new(10, 10, 110, true, 0), 1),
        (SegmentMapping::new(10, 10, 100, true, 0), 2),
        (SegmentMapping::new(10, 10, 200, true, 0), 2),
        (SegmentMapping::new(10, 10, 110, false, 0), 2),
        (SegmentMapping::new(10, 10, 110, true, 1), 2),
        (SegmentMapping::new(10, 10, NO_PHYSICAL_OFFSET, true, 0), 2),
    ];
    for (second, expected_len) in cases {
        let mut mappings = vec![first, second];
        assert_eq!(compress_raw_index_predict(&mappings), expected_len);
        assert_eq!(compress_raw_index(&mut mappings), expected_len);
    }
    // A physical end equal to the sentinel must not make a backed zero
    // merge with an adjacent unbacked zero.
    let mut mappings = vec![
        SegmentMapping::new(0, 1, NO_PHYSICAL_OFFSET - 1, true, 0),
        SegmentMapping::new(1, 1, NO_PHYSICAL_OFFSET, true, 0),
    ];
    assert_eq!(compress_raw_index_predict(&mappings), 2);
    assert_eq!(compress_raw_index(&mut mappings), 2);
    mappings.reverse();
    mappings[0].segment.offset = 0;
    mappings[1].segment.offset = 1;
    assert_eq!(compress_raw_index(&mut mappings), 2);
}

#[test]
fn test_compress_zero_max_length_boundary() {
    let max_len = Segment::MAX_LENGTH;
    for physical_offset in [100, NO_PHYSICAL_OFFSET] {
        let next_offset = if physical_offset == NO_PHYSICAL_OFFSET {
            NO_PHYSICAL_OFFSET
        } else {
            physical_offset + u64::from(max_len)
        };
        let mut mappings = vec![
            SegmentMapping::new(0, max_len, physical_offset, true, 0),
            SegmentMapping::new(u64::from(max_len), 1, next_offset, true, 0),
        ];
        assert_eq!(compress_raw_index_predict(&mappings), 2);
        assert_eq!(compress_raw_index(&mut mappings), 2);
    }
}

#[test]
fn test_compress_max_length_boundary() {
    let max_len = Segment::MAX_LENGTH;
    let mut mappings = vec![
        SegmentMapping::new(0, max_len, 0, false, 0),
        SegmentMapping::new(max_len as u64, 10, max_len as u64, false, 0),
    ];
    let n = compress_raw_index(&mut mappings);
    assert_eq!(n, 2); // Cannot merge due to MAX_LENGTH constraint
}
