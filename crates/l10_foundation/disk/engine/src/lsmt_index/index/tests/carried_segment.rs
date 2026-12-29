// Ported from AgentENV storage/overlaybd/src/lsmt/index.rs L1102-1167 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! Upstream segment tests of index.rs (2 of 18), carried unchanged (bodies byte-identical;
//! indentation moved out of the inline module).

use crate::lsmt_index::format::NO_PHYSICAL_OFFSET;
use crate::lsmt_index::index::{Segment, SegmentMapping};

#[test]
fn test_segment_boundary_operations() {
    let mut seg = Segment::new(10, 20);
    assert_eq!(seg.end(), 30);

    // forward_offset_to: before offset
    let delta = seg.forward_offset_to(5);
    assert_eq!(delta, 0);
    assert_eq!(seg.offset, 10);
    assert_eq!(seg.length, 20);

    // forward_offset_to: within segment
    let delta = seg.forward_offset_to(15);
    assert_eq!(delta, 5);
    assert_eq!(seg.offset, 15);
    assert_eq!(seg.length, 15);

    // forward_offset_to: beyond end
    let delta = seg.forward_offset_to(50);
    assert_eq!(delta, 35);
    assert_eq!(seg.offset, 50);
    assert_eq!(seg.length, 0);

    // backward_end_to
    let mut seg2 = Segment::new(10, 20);
    seg2.backward_end_to(20);
    assert_eq!(seg2.length, 10);

    seg2.backward_end_to(5);
    assert_eq!(seg2.length, 0);
}

#[test]
fn test_segment_mapping_boundary() {
    let mut m = SegmentMapping::new(10, 20, 100, false, 0);
    assert_eq!(m.end(), 30);
    assert_eq!(m.mend(), 120);

    m.forward_offset_to(15);
    assert_eq!(m.offset(), 15);
    assert_eq!(m.length(), 15);
    assert_eq!(m.moffset, 105);

    // A backed zero clips its physical range just like ordinary data.
    let mut m2 = SegmentMapping::new(10, 20, 100, true, 0);
    assert!(m2.has_physical_range());
    assert_eq!(m2.mend(), 120);
    m2.forward_offset_to(15);
    assert_eq!(m2.moffset, 105);
    m2.backward_end_to(20);
    assert_eq!(m2.length(), 5);
    assert_eq!(m2.mend(), 110);

    // An unbacked zero never does arithmetic on the marker.
    let mut m3 = SegmentMapping::new(10, 20, NO_PHYSICAL_OFFSET, true, 0);
    assert!(!m3.has_physical_range());
    m3.forward_offset_to(15);
    m3.backward_end_to(20);
    assert_eq!(m3.length(), 5);
    assert_eq!(m3.moffset, NO_PHYSICAL_OFFSET);
    assert_eq!(m3.mend(), NO_PHYSICAL_OFFSET);
    m3.forward_offset_to(u64::MAX);
    assert_eq!(m3.length(), 0);
    assert_eq!(m3.moffset, NO_PHYSICAL_OFFSET);
}
