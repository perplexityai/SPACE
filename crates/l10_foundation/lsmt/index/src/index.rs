// Ported from AgentENV storage/overlaybd/src/lsmt/index.rs L1-116 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/index.rs L126-138 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
// Differs from the ported source by one check: `SegmentMapping::check_physical_range` and
// `IndexError` are not in it.

use std::cmp::Ordering;

use super::format::NO_PHYSICAL_OFFSET;

/// Represents a range in the virtual file
/// The unit of `offset` and `length` are sector/block (i.e., 512B)
#[derive(Debug, Clone, Copy, Eq, PartialEq, Default)]
pub struct Segment {
    /// in units of ALIGNMENT
    pub offset: u64,
    /// in units of ALIGNMENT
    pub length: u32,
}

impl Segment {
    pub const MAX_LENGTH: u32 = (1 << 14) - 1;

    pub fn new(offset: u64, length: u32) -> Self {
        Self { offset, length }
    }

    /// Known quirk, kept from upstream: the sum is unchecked. Past `u64::MAX` it
    /// panics when overflow checks are on (debug) and wraps when they are off.
    pub fn end(&self) -> u64 {
        self.offset + self.length as u64
    }

    pub fn forward_offset_to(&mut self, x: u64) -> u64 {
        if x <= self.offset {
            return 0;
        }
        let delta = x - self.offset;
        if delta >= self.length as u64 {
            self.length = 0;
            self.offset = x;
            delta
        } else {
            self.length -= delta as u32;
            self.offset = x;
            delta
        }
    }

    /// Known quirk, kept from upstream: the new length `x - offset` is cut to its low
    /// 32 bits and is not held to `MAX_LENGTH`, so a far `x` gives a wrong length.
    pub fn backward_end_to(&mut self, x: u64) {
        if x > self.offset {
            let new_len = x - self.offset;
            self.length = new_len as u32;
        } else {
            self.length = 0;
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Default)]
pub struct SegmentMapping {
    pub segment: Segment,
    /// Physical offset in sectors, or NO_PHYSICAL_OFFSET for an unbacked zero.
    /// A backed zero retains this range but still reads as zero.
    pub moffset: u64,
    pub zeroed: bool,
    pub tag: u8,
}

impl SegmentMapping {
    /// - `offset`: Offset with respect to virtual size, in units of ALIGNMENT
    /// - `length`: The size of this segement, in units of ALIGNMENT
    /// - `moffset`: The physical offset of this segement in corresponding layer file, in units of
    ///   ALIGNMENT
    /// - `tag`: An identifier of the layer that this segment locates at.
    pub fn new(offset: u64, length: u32, moffset: u64, zeroed: bool, tag: u8) -> Self {
        Self {
            segment: Segment::new(offset, length),
            moffset,
            zeroed,
            tag,
        }
    }

    pub fn offset(&self) -> u64 {
        self.segment.offset
    }
    pub fn length(&self) -> u32 {
        self.segment.length
    }
    pub fn end(&self) -> u64 {
        self.segment.end()
    }

    /// Whether this mapping retains a physical range. This does not imply
    /// that the range is readable data: `zeroed` controls read visibility.
    pub fn has_physical_range(&self) -> bool {
        self.moffset != NO_PHYSICAL_OFFSET
    }

    /// Physical end, or NO_PHYSICAL_OFFSET for an unbacked zero.
    /// Known quirk, kept from upstream: the sum is unchecked, as in [`Segment::end`].
    pub fn mend(&self) -> u64 {
        if self.has_physical_range() {
            self.moffset + self.segment.length as u64
        } else {
            NO_PHYSICAL_OFFSET
        }
    }

    /// Not in the ported source. A backed mapping must keep every sector below the
    /// marker: `moffset + length <= NO_PHYSICAL_OFFSET`. Past that, a step of the
    /// front lands on the marker and the rest of the mapping reads as unbacked.
    pub fn check_physical_range(&self) -> Result<(), IndexError> {
        let length = self.segment.length;
        if self.has_physical_range() && self.moffset > NO_PHYSICAL_OFFSET - u64::from(length) {
            return Err(IndexError::PhysicalRangePastMarker {
                moffset: self.moffset,
                length,
            });
        }
        Ok(())
    }

    /// Known quirk, kept from upstream: `moffset += delta` is unchecked, so a
    /// physical offset near `u64::MAX` overflows as in [`Segment::end`]. A mapping
    /// that passes [`Self::check_physical_range`] stays backed for every `x < end()`.
    pub fn forward_offset_to(&mut self, x: u64) {
        let delta = self.segment.forward_offset_to(x);

        if self.has_physical_range() && delta > 0 {
            self.moffset += delta;
        }
    }

    pub fn backward_end_to(&mut self, x: u64) {
        self.segment.backward_end_to(x);
    }
}

/// Known quirk, kept from upstream: the order looks at the offset only, while `==`
/// looks at every field, so two mappings can compare `Equal` and still differ.
impl Ord for SegmentMapping {
    fn cmp(&self, other: &Self) -> Ordering {
        self.segment.offset.cmp(&other.segment.offset)
    }
}

impl PartialOrd for SegmentMapping {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Why a record or an index operation was refused.
#[derive(Debug, Clone, Copy, Eq, PartialEq, thiserror::Error)]
pub enum IndexError {
    /// A backed mapping fails [`SegmentMapping::check_physical_range`].
    #[error("physical range of {length} sectors at {moffset} is not below the no-backing marker")]
    PhysicalRangePastMarker { moffset: u64, length: u32 },
}

#[cfg(test)]
mod tests;
