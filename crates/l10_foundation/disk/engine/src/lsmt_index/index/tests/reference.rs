// Ported from AgentENV storage/overlaybd/src/lsmt/index.rs L118-125 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/index.rs L140-183 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! The source's compress loops, kept verbatim as a test oracle for the port's
//! rewrites. Changes from the source, and only these: the merge predicate is a
//! trait method named `upstream_can_merge_with`, so it cannot resolve to the
//! port's private method, and the two functions are `pub(super)`.

use crate::lsmt_index::index::{Segment, SegmentMapping};

trait Upstream {
    fn upstream_can_merge_with(&self, next: &Self) -> bool;
}

impl Upstream for SegmentMapping {
    fn upstream_can_merge_with(&self, next: &Self) -> bool {
        self.end() == next.offset()
            && self.zeroed == next.zeroed
            && self.tag == next.tag
            && self.has_physical_range() == next.has_physical_range()
            && self.mend() == next.moffset
            && u64::from(self.length()) + u64::from(next.length()) <= u64::from(Segment::MAX_LENGTH)
    }
}

pub(super) fn compress_raw_index(mapping: &mut Vec<SegmentMapping>) -> usize {
    let n = mapping.len();
    if n < 2 {
        return n;
    }

    let mut i = 0;
    for j in 1..n {
        let m_i = mapping[i];
        let m_j = mapping[j];

        if m_i.upstream_can_merge_with(&m_j) {
            mapping[i].segment.length += m_j.length();
        } else {
            i += 1;
            mapping[i] = m_j;
        }
    }

    let compressed_size = i + 1;
    mapping.truncate(compressed_size);
    compressed_size
}

pub(super) fn compress_raw_index_predict(mapping: &[SegmentMapping]) -> usize {
    let n = mapping.len();
    if n < 2 {
        return n;
    }

    let mut i = 0;
    let mut m = mapping[0];

    for item in mapping.iter().take(n).skip(1) {
        if m.upstream_can_merge_with(item) {
            m.segment.length += item.length();
        } else {
            m = *item;
            i += 1;
        }
    }

    i + 1
}
