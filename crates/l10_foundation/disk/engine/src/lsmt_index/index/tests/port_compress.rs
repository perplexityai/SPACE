//! New tests that ship with the port. The compress rewrites (`dedup_by` in
//! `compress_raw_index`, `split_first` in `compress_raw_index_predict`) change
//! the loops, so they are checked against the verbatim source loops in
//! `reference.rs`.

use super::reference;
use crate::lsmt_index::format::NO_PHYSICAL_OFFSET;
use crate::lsmt_index::index::{
    Segment, SegmentMapping, compress_raw_index, compress_raw_index_predict,
};

/// The mapping after `p`, by kind. Kind 0 can merge; each other kind breaks
/// or tests the edge of one merge condition.
fn next_after(p: &SegmentMapping, kind: u8) -> SegmentMapping {
    let max = Segment::MAX_LENGTH;
    let (end, mend, z, tag) = (p.end(), p.mend(), p.zeroed, p.tag);
    let m = SegmentMapping::new;
    match kind {
        0 => m(end, 1, mend, z, tag),
        1 => m(end, max.saturating_sub(p.length()), mend, z, tag),
        2 => m(end, max.saturating_sub(p.length()) + 1, mend, z, tag),
        3 => m(end + 1, 1, mend, z, tag),
        4 => m(end, 1, mend, !z, tag),
        5 => m(end, 1, mend, z, tag.wrapping_add(1)),
        6 if p.has_physical_range() => m(end, 1, mend + 1, z, tag),
        6 => m(end, 1, 0, z, tag),
        _ => m(p.offset(), 1, mend, z, tag),
    }
}

/// Every chain of up to 4 mappings after 3 starts (backed, unbacked, and
/// backed ending at `NO_PHYSICAL_OFFSET`), plus the empty input: the port
/// returns the same count and the same vector as the source.
#[test]
fn compress_rewrites_equal_the_source_loops() {
    let starts = [
        SegmentMapping::new(0, 4, 0, false, 0),
        SegmentMapping::new(0, 4, NO_PHYSICAL_OFFSET, true, 7),
        SegmentMapping::new(0, 4, NO_PHYSICAL_OFFSET - 4, false, 0),
    ];
    let mut inputs = vec![Vec::new()];
    let mut frontier: Vec<Vec<SegmentMapping>> = starts.iter().map(|s| vec![*s]).collect();
    for _ in 0..=4 {
        let mut grown = Vec::new();
        for v in &frontier {
            for kind in 0..8 {
                let mut w = v.clone();
                w.push(next_after(v.last().unwrap(), kind));
                grown.push(w);
            }
        }
        inputs.append(&mut frontier);
        frontier = grown;
    }
    for input in &inputs {
        let mut port = input.clone();
        let mut source = input.clone();
        assert_eq!(
            compress_raw_index_predict(input),
            reference::compress_raw_index_predict(input),
            "predict: {input:?}"
        );
        assert_eq!(
            compress_raw_index(&mut port),
            reference::compress_raw_index(&mut source),
            "count: {input:?}"
        );
        assert_eq!(port, source, "output: {input:?}");
    }
}

/// Known quirk: the input is not checked. Two mappings that would merge once
/// sorted, and two that overlap, stay as given, in the order given.
#[test]
fn compress_keeps_unsorted_and_overlapping_input_as_given() {
    let m = |offset, moffset| SegmentMapping::new(offset, 4, moffset, false, 0);
    for input in [vec![m(4, 4), m(0, 0)], vec![m(0, 0), m(2, 4)]] {
        let mut out = input.clone();
        assert_eq!(compress_raw_index_predict(&input), 2, "{input:?}");
        assert_eq!(compress_raw_index(&mut out), 2, "{input:?}");
        assert_eq!(out, input);
    }
}
