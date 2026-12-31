// Ported from AgentENV storage/overlaybd/src/lsmt/index.rs L1-291 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/index.rs L526-714 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
// Differs from the ported source in eight ways. `SegmentMapping::check_physical_range` is not in
// it, and `ReadOnlyIndex::new` and `MutableIndex::insert` refuse a mapping that fails it.
// `ReadOnlyIndex::new` also refuses a list of mappings that `lookup` cannot search, and
// `MutableIndex::insert` a mapping that ends past `u64::MAX`. Both refuse a data mapping whose
// physical offset is `NO_PHYSICAL_OFFSET`, as `DiskSegmentMapping::to_memory` does. Each `lookup`
// takes the end of its query as a saturating sum. `ReadOnlyIndex::merge` refuses more than 256
// indexes, and `ComboIndex::new` a count of layers that takes a tag of the upper index past 255.
// `ComboIndex::new` takes that count as a `usize` and refuses one above 255, and a lower index
// with a tag at or above the count. `MutableIndex::insert` refuses a mapping that does not fit
// its record, as `DiskSegmentMapping::from_memory` does.
// `ReadOnlyIndex` holds its mappings as records of 16 bytes where all of them fit one, and
// `MutableIndex` holds as one each mapping that fits.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::ops::Bound;
use std::sync::Arc;

use super::format::{DiskSegmentMapping, NO_PHYSICAL_OFFSET};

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

    /// Not in the ported source: the end of a `lookup` query, `offset + length` held at
    /// `u64::MAX`. Every mapping in an index ends at or below `u64::MAX`, so no index
    /// holds the sector `u64::MAX`, and a query cut there gets every mapping it covers.
    fn saturating_end(&self) -> u64 {
        self.offset.saturating_add(u64::from(self.length))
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

    /// What `ReadOnlyIndex::new` and `MutableIndex::insert` ask of a mapping, and
    /// `DiskSegmentMapping::to_memory` of a data record. Not in the ported source: it
    /// passes [`Self::check_physical_range`], and a data mapping (not zeroed) has a
    /// physical range. A data mapping at the marker would be data without backing; the
    /// decode and the indexes of the source take it.
    pub(crate) fn check_backing(&self) -> Result<(), IndexError> {
        if !self.zeroed && !self.has_physical_range() {
            return Err(IndexError::PhysicalRangePastMarker {
                moffset: self.moffset,
                length: self.segment.length,
            });
        }
        self.check_physical_range()
    }

    /// Known quirk, kept from upstream: `moffset += delta` is unchecked, so a
    /// physical offset near `u64::MAX` overflows as in [`Segment::end`]. A mapping
    /// that passes [`Self::check_physical_range`] stays backed for every `x < end()`.
    /// For `x >= end()` the mapping comes out empty at `x`, and the physical offset of
    /// a backed one has moved by the whole `x - offset()`, to its physical end or past
    /// it, where it can reach the marker. The indexes of this crate call this with
    /// `x < end()` only.
    pub fn forward_offset_to(&mut self, x: u64) {
        let delta = self.segment.forward_offset_to(x);

        if self.has_physical_range() && delta > 0 {
            self.moffset += delta;
        }
    }

    pub fn backward_end_to(&mut self, x: u64) {
        self.segment.backward_end_to(x);
    }

    /// Known quirk, kept from upstream: `end()` and `mend()` are unchecked sums, as
    /// in [`Segment::end`]. For a mapping that ends past `u64::MAX` this panics when
    /// overflow checks are on; when they are off the end wraps, and a mapping near
    /// `u64::MAX` can pass as adjacent to one near 0. A mapping that an index took, or
    /// that was decoded from a record (50 bits of offset), does not end past `u64::MAX`.
    fn can_merge_with(&self, next: &Self) -> bool {
        self.end() == next.offset()
            && self.zeroed == next.zeroed
            && self.tag == next.tag
            && self.has_physical_range() == next.has_physical_range()
            && self.mend() == next.moffset
            && u64::from(self.length()) + u64::from(next.length()) <= u64::from(Segment::MAX_LENGTH)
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

/// Merges each mapping into the one before it when the two are adjacent in the
/// virtual disk and in the layer file, agree on `zeroed` and `tag`, and together
/// are at most [`Segment::MAX_LENGTH`] long. Returns the new length of `mapping`.
///
/// Known quirk, kept from upstream: the input is not checked. Unsorted or
/// overlapping mappings stay as they are, in the order given.
pub fn compress_raw_index(mapping: &mut Vec<SegmentMapping>) -> usize {
    // `Vec::dedup_by` runs the upstream loop without indexing: it hands the closure
    // each element `m_j` with the last kept element `m_i`, and removes `m_j` on `true`.
    mapping.dedup_by(|m_j, m_i| {
        let merge = m_i.can_merge_with(m_j);
        if merge {
            m_i.segment.length += m_j.length();
        }
        merge
    });
    mapping.len()
}

/// Not in the ported source: [`compress_raw_index`] for a list that grows: `next` is
/// merged into the last mapping of `mapping`, or added after it.
pub(crate) fn push_merged(mapping: &mut Vec<SegmentMapping>, next: SegmentMapping) {
    match mapping.last_mut() {
        Some(last) if last.can_merge_with(&next) => last.segment.length += next.length(),
        _ => mapping.push(next),
    }
}

/// The length [`compress_raw_index`] would return for `mapping`, without changing it.
pub fn compress_raw_index_predict(mapping: &[SegmentMapping]) -> usize {
    let Some((first, rest)) = mapping.split_first() else {
        return 0;
    };

    let mut i = 0;
    let mut m = *first;

    for item in rest {
        if m.can_merge_with(item) {
            m.segment.length += item.length();
        } else {
            m = *item;
            i += 1;
        }
    }

    i + 1
}

/// Why a record or an index operation was refused.
#[derive(Debug, Clone, Copy, Eq, PartialEq, thiserror::Error)]
pub enum IndexError {
    #[error("cannot take memory for {mappings} index mappings")]
    NoMemory { mappings: usize },
    /// A backed mapping fails [`SegmentMapping::check_physical_range`], or a data
    /// mapping (not zeroed) has the marker as its physical offset.
    #[error("physical range of {length} sectors at {moffset} is not below the no-backing marker")]
    PhysicalRangePastMarker { moffset: u64, length: u32 },
    /// `DiskSegmentMapping::from_memory` or [`MutableIndex::insert`] got a value that
    /// does not fit its field of the record: offset 50 bits, length 14, physical
    /// offset 55.
    #[error("offset {offset}, length {length} or physical offset {moffset} does not fit its field")]
    RecordFieldOverflow {
        offset: u64,
        length: u32,
        moffset: u64,
    },
    #[error("lower index tag {tag} has no room under a new top layer")]
    LowerTagFull { tag: u8 },
    /// [`ReadOnlyIndex::merge`] got more than 256 indexes: a tag holds the number of a
    /// layer in 8 bits.
    #[error("{count} indexes to merge, and a tag can name 256 layers")]
    TooManyLayers { count: usize },
    /// [`ComboIndex::new`]: the count of read-only layers takes an upper tag past
    /// `u8::MAX`.
    #[error("upper tag {tag} plus {layers} read-only layers is past 255")]
    UpperTagFull { tag: u8, layers: u8 },
    /// [`ComboIndex::new`]: the count of read-only layers is above 255. The count is
    /// the tag of the upper layer, and a tag has 8 bits.
    #[error("{count} read-only layers, and the tag of the upper layer can be at most 255")]
    TooManyReadOnlyLayers { count: usize },
    /// [`ComboIndex::new`]: the lower index holds a tag that is not below the count
    /// of read-only layers, so it is not the tag of one of them.
    #[error("lower index tag {tag} is not below the count of {layers} read-only layers")]
    LowerTagNotBelowLayers { tag: u8, layers: u8 },
    /// The list given to [`ReadOnlyIndex::new`] is not one that `lookup` can search.
    #[error("mapping {position} is empty, starts before the previous ends, or ends past u64::MAX")]
    InvalidMappingList { position: usize },
    /// [`MutableIndex::insert`] got a mapping that ends past `u64::MAX`.
    #[error("mapping of {length} sectors at offset {offset} ends past u64::MAX")]
    MappingEndPastMax { offset: u64, length: u32 },
}

pub trait LogIndex: Send + Sync {
    /// Not in the ported source: the three indexes of this crate take the end of the
    /// query as a saturating sum, `offset + length` held at `u64::MAX`, where the source
    /// takes the plain sum. A query that ends at or below `u64::MAX` gets the same answer.
    fn lookup(&self, segment: Segment, dst: &mut Vec<SegmentMapping>) -> usize;
}

/// Not in the ported source: the mappings of a [`ReadOnlyIndex`], sorted and apart. They
/// are held as records, which take half the memory. A cut can leave a mapping whose offset
/// no record holds, and [`ReadOnlyIndex::new`] takes such mappings: a list with one of them
/// is held as it is.
#[derive(Debug, Clone)]
enum Stored {
    Records(Vec<DiskSegmentMapping>),
    Mappings(Vec<SegmentMapping>),
}

impl Default for Stored {
    fn default() -> Self {
        Self::Records(Vec::new())
    }
}

impl Stored {
    fn of(mut list: Vec<SegmentMapping>) -> Self {
        if list
            .iter()
            .all(|m| DiskSegmentMapping::from_memory(m).is_ok())
        {
            let mut records = Vec::new();
            // Without the memory for the records the list stays as it is.
            if records.try_reserve_exact(list.len()).is_ok() {
                let each = list.iter().map(DiskSegmentMapping::from_memory);
                records.extend(each.filter_map(Result::ok));
                return Self::Records(records);
            }
        }
        list.shrink_to_fit();
        Self::Mappings(list)
    }

    /// [`Self::of`] for the `count` mappings of `list`, without a list of them first.
    fn collect(
        count: usize,
        list: impl Iterator<Item = SegmentMapping> + Clone,
    ) -> Result<Self, IndexError> {
        let no_memory = |_| IndexError::NoMemory { mappings: count };
        if list
            .clone()
            .all(|m| DiskSegmentMapping::from_memory(&m).is_ok())
        {
            let mut records = Vec::new();
            records.try_reserve_exact(count).map_err(no_memory)?;
            records.extend(list.filter_map(|m| DiskSegmentMapping::from_memory(&m).ok()));
            return Ok(Self::Records(records));
        }
        let mut mappings = Vec::new();
        mappings.try_reserve_exact(count).map_err(no_memory)?;
        mappings.extend(list);
        Ok(Self::Mappings(mappings))
    }

    fn len(&self) -> usize {
        match self {
            Self::Records(records) => records.len(),
            Self::Mappings(mappings) => mappings.len(),
        }
    }

    fn iter(&self) -> impl Iterator<Item = SegmentMapping> + Clone + '_ {
        // One of the two lists is empty.
        let (records, mappings): (&[DiskSegmentMapping], &[SegmentMapping]) = match self {
            Self::Records(records) => (records, &[]),
            Self::Mappings(mappings) => (&[], mappings),
        };
        records
            .iter()
            .map(DiskSegmentMapping::fields)
            .chain(mappings.iter().copied())
    }

    /// Adds `mapping` after the last one. A list with a mapping that no record holds is
    /// held as it is.
    fn push(&mut self, mapping: SegmentMapping) {
        match (self, DiskSegmentMapping::from_memory(&mapping)) {
            (Self::Records(records), Ok(record)) => records.push(record),
            (Self::Mappings(mappings), _) => mappings.push(mapping),
            (stored, Err(_)) => {
                let mut mappings: Vec<_> = stored.iter().collect();
                mappings.push(mapping);
                *stored = Self::Mappings(mappings);
            }
        }
    }

    /// Puts `upper`, sorted and apart, on this list, as [`overlay`] does. Records stay
    /// records, unless a mapping of the result fits none.
    fn overlay(
        &mut self,
        upper: impl Iterator<Item = SegmentMapping> + Clone,
    ) -> Result<(), IndexError> {
        match self {
            Self::Records(records) => {
                if !overlay(records, upper.clone())? {
                    let mut mappings = Vec::new();
                    mappings.try_reserve_exact(records.len()).map_err(|_| {
                        IndexError::NoMemory {
                            mappings: records.len(),
                        }
                    })?;
                    mappings.extend(records.iter().map(DiskSegmentMapping::fields));
                    overlay(&mut mappings, upper)?;
                    *self = Self::Mappings(mappings);
                }
            }
            Self::Mappings(mappings) => {
                overlay(mappings, upper)?;
            }
        }
        Ok(())
    }

    /// The list as [`Self::of`] holds it, without room to spare.
    fn settled(self) -> Self {
        match self {
            Self::Records(mut records) => {
                records.shrink_to_fit();
                Self::Records(records)
            }
            Self::Mappings(mappings) => Self::of(mappings),
        }
    }

    /// Drops all that lies at or past the sector `end`.
    fn cut(&mut self, end: u64) {
        // Sorted and apart: only the last one that starts below the end can pass it.
        match self {
            Self::Records(records) => {
                records.truncate(records.partition_point(|r| r.fields().offset() < end));
                if let Some(last) = records.last_mut() {
                    let mut mapping = last.fields();
                    if mapping.end() > end {
                        mapping.backward_end_to(end);
                        last.set_length(mapping.length());
                    }
                }
            }
            Self::Mappings(mappings) => {
                mappings.truncate(mappings.partition_point(|m| m.offset() < end));
                if let Some(last) = mappings.last_mut()
                    && last.end() > end
                {
                    last.segment.backward_end_to(end);
                }
            }
        }
    }
}

/// The lookup of a [`ReadOnlyIndex`] in a list that `read` gives the mappings of.
fn lookup_sorted<T>(
    list: &[T],
    read: impl Fn(&T) -> SegmentMapping,
    query: Segment,
    dst: &mut Vec<SegmentMapping>,
) -> usize {
    if query.length == 0 || list.is_empty() {
        return 0;
    }
    let end_offset = query.saturating_end();

    let idx = list.partition_point(|m| read(m).end() <= query.offset);

    let start_len = dst.len();

    for m in list.iter().skip(idx) {
        let mut mp = read(m);
        if mp.offset() >= end_offset {
            break;
        }

        if mp.offset() < query.offset {
            mp.forward_offset_to(query.offset);
        }
        if mp.end() > end_offset {
            mp.backward_end_to(end_offset);
        }

        if mp.length() > 0 {
            dst.push(mp);
        }
    }

    dst.len() - start_len
}

/// Not in the ported source: makes a [`ReadOnlyIndex`] of a list that is not in memory,
/// one mapping at a time, with the checks of [`ReadOnlyIndex::new`].
pub(crate) struct ViewBuilder {
    stored: Stored,
    floor: u64,
    count: usize,
    /// The first mapping that was refused.
    refused: Option<IndexError>,
}

impl ViewBuilder {
    /// Room for `most` mappings.
    pub(crate) fn with_room(most: usize) -> Result<Self, IndexError> {
        let mut records = Vec::new();
        records
            .try_reserve_exact(most)
            .map_err(|_| IndexError::NoMemory { mappings: most })?;
        Ok(Self {
            stored: Stored::Records(records),
            floor: 0,
            count: 0,
            refused: None,
        })
    }

    pub(crate) fn push(&mut self, mut mapping: SegmentMapping) {
        if self.refused.is_some() {
            return;
        }
        if let Err(refused) = admit(&mut mapping, &mut self.floor, self.count) {
            self.refused = Some(refused);
            return;
        }
        self.count += 1;
        self.stored.push(mapping);
    }

    pub(crate) fn finish(self) -> Result<ReadOnlyIndex, IndexError> {
        match self.refused {
            Some(refused) => Err(refused),
            None => Ok(ReadOnlyIndex {
                stored: self.stored,
                size: None,
            }),
        }
    }
}

#[derive(Debug, Default, Clone)]
pub struct ReadOnlyIndex {
    stored: Stored,
    /// Not in the ported source: the smallest size, in sectors, of the layers that the
    /// index is of, when one of them has a size. No layer under them shows through at or
    /// past it, in a merge or a stack made of this index.
    size: Option<u64>,
}

/// What [`ReadOnlyIndex::new`] does to each mapping of its list: a zeroed one
/// gets no physical place, and it must be one that `lookup` can search after
/// the mappings before it, which end at or before `floor`.
pub(crate) fn admit(
    mapping: &mut SegmentMapping,
    floor: &mut u64,
    position: usize,
) -> Result<(), IndexError> {
    if mapping.zeroed {
        mapping.moffset = NO_PHYSICAL_OFFSET;
    }
    mapping.check_backing()?;
    match mapping.offset().checked_add(u64::from(mapping.length())) {
        Some(end) if mapping.length() > 0 && mapping.offset() >= *floor => *floor = end,
        _ => return Err(IndexError::InvalidMappingList { position }),
    }
    Ok(())
}

/// The part of `mapping` below the sector `end`, if there is one.
pub(crate) fn below(mut mapping: SegmentMapping, end: Option<u64>) -> Option<SegmentMapping> {
    if let Some(end) = end {
        if mapping.offset() >= end {
            return None;
        }
        if mapping.end() > end {
            mapping.segment.backward_end_to(end);
        }
    }
    Some(mapping)
}

impl ReadOnlyIndex {
    /// Not in the ported source: refuses a mapping that fails
    /// [`SegmentMapping::check_physical_range`] once the zeroed ones are normalized,
    /// and a data mapping (not zeroed) whose physical offset is the marker.
    /// It also refuses a list that `lookup` cannot search: every mapping must be at
    /// least one sector long, start at or after the end of the mapping before it,
    /// and end at or below `u64::MAX`. The list is not sorted here.
    ///
    /// `new` takes a mapping that `DiskSegmentMapping::from_memory` later refuses, one
    /// whose offset or length is too large for a record. This crate can build such a
    /// mapping too: a cut in `merge`, `stack_onto` or `MutableIndex::insert` can leave a
    /// part whose offset no longer fits a record. Example: a mapping at offset
    /// `(1 << 50) - 1` with length 2 fits; a newer one at that offset with length 1
    /// leaves a part at offset `1 << 50`, and `from_memory` refuses that part with an
    /// error.
    pub fn new(mut mappings: Vec<SegmentMapping>) -> Result<Self, IndexError> {
        // Lower layers never lend physical space to a writable upper. Legacy
        // zero offsets are arbitrary placeholders; normalize before lookup or
        // merge can interpret them as backed zeros. This constructor is also
        // used when loading a premerged index artifact. RW replay must not do
        // this, since it must preserve backed-zero offsets across reopen.
        let mut floor = 0;
        for (position, mapping) in mappings.iter_mut().enumerate() {
            admit(mapping, &mut floor, position)?;
        }
        Ok(Self {
            stored: Stored::of(mappings),
            size: None,
        })
    }

    /// Not in the ported source: the index of a layer of `sectors` sectors. The layer
    /// shows nothing at or past its size, and hides there all that lies under it. A size
    /// of 0 is no size: it cuts nothing.
    pub(crate) fn with_size(mut self, sectors: u64) -> Self {
        if sectors == 0 {
            return self;
        }
        // The mappings are cut at this size only: those of a merged index that lie past
        // its smallest size are of layers over the one that is that small.
        self.stored.cut(sectors);
        self.size = self.size.into_iter().chain([sectors]).min();
        self
    }

    /// [`ReadOnlyIndex::with_size`] for a shared index, which is copied only when the
    /// size gets smaller or a mapping of it reaches past the size. The smaller size is
    /// kept also where no mapping is cut: it hides what a later stack puts under it.
    pub(crate) fn shared_with_size(self: Arc<Self>, sectors: u64) -> Arc<Self> {
        let smaller = self.size.is_none_or(|size| sectors < size);
        let last = match &self.stored {
            Stored::Records(records) => records.last().map(DiskSegmentMapping::fields),
            Stored::Mappings(mappings) => mappings.last().copied(),
        };
        let past = last.is_some_and(|m| m.end() > sectors);
        if sectors == 0 || !(smaller || past) {
            return self;
        }
        Arc::new(Arc::unwrap_or_clone(self).with_size(sectors))
    }

    /// The tag of a mapping is the position of its index in `indexes`. Not in the
    /// ported source, which cuts the position to its low 8 bits, so that two layers
    /// share a tag: more than 256 indexes are refused with
    /// [`IndexError::TooManyLayers`].
    pub fn merge(indexes: &[&ReadOnlyIndex]) -> Result<Self, IndexError> {
        if indexes.len() > usize::from(u8::MAX) + 1 {
            return Err(IndexError::TooManyLayers {
                count: indexes.len(),
            });
        }
        let mut mi = MutableIndex::new();

        // Not in the ported source: an index is cut at the smallest size of the ones
        // over it, so that what one of them cut off does not come back.
        let mut size: Option<u64> = None;
        let mut ends = Vec::with_capacity(indexes.len());
        for idx in indexes {
            ends.push(size);
            size = size.into_iter().chain(idx.size).min();
        }

        // At most 256 indexes, checked above, so each index gets the tag of its position.
        for ((tag, idx), end) in (0..=u8::MAX).zip(indexes).zip(ends).rev() {
            for mut m_new in idx.iter().filter_map(|m| below(m, end)) {
                // tag = 0 means the newest/top layer
                // The smaller the tag is, the newer the data is
                m_new.tag = tag;
                mi.insert_checked(m_new);
            }
        }

        // Every mapping came out of a `ReadOnlyIndex`: normalized and checked.
        Ok(Self {
            stored: Stored::collect(mi.len(), mi.iter())?,
            size,
        })
    }

    /// Stack `self`, a single layer, as the new top (tag 0) of `lower`, an
    /// index already merged from its layers. This gives the same index as
    /// merging every layer again, without loading the lower indexes: `merge`
    /// inserts the layers from the bottom up, so inserting `lower` with its
    /// tags shifted by one and then `self` repeats its final step.
    ///
    /// Fails when a lower tag has no room to shift, i.e. `lower` already holds
    /// a mapping with tag `u8::MAX`.
    pub fn stack_onto(&self, lower: &ReadOnlyIndex) -> Result<Self, IndexError> {
        let mut records = Vec::new();
        records
            .try_reserve_exact(lower.len())
            .map_err(|_| IndexError::NoMemory {
                mappings: lower.len(),
            })?;
        let mut merged = Stored::Records(records);
        for m in lower.iter() {
            // Before the cut, so that a full tag is refused whatever the sizes are.
            let mut m_new = m;
            let Some(tag) = m.tag.checked_add(1) else {
                return Err(IndexError::LowerTagFull { tag: m.tag });
            };
            m_new.tag = tag;
            if let Some(m_new) = below(m_new, self.size) {
                merged.push(m_new);
            }
        }
        merged.overlay(self.iter().map(|m| tagged(m, 0)))?;
        // As in `merge`: every mapping is normalized and checked.
        Ok(Self {
            stored: merged.settled(),
            size: self.size.into_iter().chain(lower.size).min(),
        })
    }

    /// A copy of the mappings. [`Self::iter`] takes no memory for them.
    pub fn mappings(&self) -> Vec<SegmentMapping> {
        self.iter().collect()
    }

    pub fn iter(&self) -> impl Iterator<Item = SegmentMapping> + Clone + '_ {
        self.stored.iter()
    }

    pub fn len(&self) -> usize {
        self.stored.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Not in the ported source: what [`ReadOnlyIndex::merge`] gives, built one index at a
/// time from the oldest layer to the newest, so that no index has to be kept for it.
///
/// A layer does not go straight into one list of all older ones, which would read that
/// whole list once for every layer. The layers are held as a few lists, and a list is put
/// on the one below it when that one is not more than twice as long. So the work follows
/// the mappings of the layers, not the number of layers times the length of the result.
pub struct IndexFold {
    /// Each sorted and apart, the oldest first. Lists and no tree: a tree takes twice the
    /// memory of the map that it becomes.
    runs: Vec<Stored>,
    /// The indexes that are still to come, which is the tag of the next one plus one.
    left: usize,
    /// As [`ReadOnlyIndex`] has it: the smallest size of the indexes so far.
    size: Option<u64>,
}

impl IndexFold {
    /// A fold of `layers` indexes.
    pub fn new(layers: usize) -> Result<Self, IndexError> {
        if layers > usize::from(u8::MAX) + 1 {
            return Err(IndexError::TooManyLayers { count: layers });
        }
        Ok(Self {
            runs: Vec::new(),
            left: layers,
            size: None,
        })
    }

    /// The mappings that the fold holds now.
    pub(crate) fn held(&self) -> usize {
        self.runs.iter().map(Stored::len).sum()
    }

    /// Puts the next newer index on top.
    pub fn push(&mut self, index: &ReadOnlyIndex) -> Result<(), IndexError> {
        self.push_mappings(index.iter(), index.size)
    }

    /// [`Self::push`] for mappings that are not in a list, of a layer of `size` sectors.
    /// They must be what a [`ReadOnlyIndex`] of that size may hold.
    pub(crate) fn push_mappings(
        &mut self,
        mappings: impl Iterator<Item = SegmentMapping> + Clone,
        size: Option<u64>,
    ) -> Result<(), IndexError> {
        let left = self.left.checked_sub(1);
        let Some(tag) = left.and_then(|left| u8::try_from(left).ok()) else {
            return Err(IndexError::TooManyLayers { count: self.left });
        };
        self.left -= 1;
        // As in `merge`: what lies past the size of a layer is hidden in all under it.
        if let Some(size) = size {
            self.cut(size);
            self.size = self.size.into_iter().chain([size]).min();
        }
        let count = mappings.clone().count();
        if count == 0 {
            return Ok(());
        }
        let mappings = mappings.map(move |m| tagged(m, tag));
        match self.runs.last_mut() {
            Some(top) if top.len() <= count.saturating_mul(2) => top.overlay(mappings)?,
            _ => self.runs.push(Stored::collect(count, mappings)?),
        }
        while let [.., below, top] = self.runs.as_slice()
            && below.len() <= top.len().saturating_mul(2)
        {
            self.merge_top()?;
        }
        Ok(())
    }

    /// Drops all that lies at or past the sector `end`.
    fn cut(&mut self, end: u64) {
        for run in &mut self.runs {
            run.cut(end);
        }
        self.runs.retain(|run| run.len() > 0);
    }

    /// Puts the newest list on the one below it.
    fn merge_top(&mut self) -> Result<(), IndexError> {
        if let Some(top) = self.runs.pop() {
            match self.runs.last_mut() {
                Some(below) => below.overlay(top.iter())?,
                None => self.runs.push(top),
            }
        }
        Ok(())
    }

    /// Whether the map has no mapping yet.
    pub(crate) fn is_empty(&self) -> bool {
        self.runs.is_empty()
    }

    /// The mappings so far and `more`, where that is above `top`. The lists are
    /// put into one only where their lengths do not already show that it is not.
    pub fn mappings_above(&mut self, more: usize, top: u64) -> Result<Option<usize>, IndexError> {
        let above = |mappings: usize| mappings.saturating_add(more) as u64 > top;
        // A mapping that goes on a list adds at most two to it: itself, and the
        // second part of one that it cuts.
        let longest = self
            .runs
            .iter()
            .enumerate()
            .fold(0_usize, |all, (at, run)| {
                let each = if at == 0 { 1 } else { 2 };
                all.saturating_add(run.len().saturating_mul(each))
            });
        if !above(longest) {
            return Ok(None);
        }
        while self.runs.len() > 1 {
            self.merge_top()?;
        }
        let mappings = self.runs.first().map_or(0, Stored::len);
        Ok(above(mappings).then(|| mappings.saturating_add(more)))
    }

    pub fn finish(mut self) -> Result<ReadOnlyIndex, IndexError> {
        while self.runs.len() > 1 {
            self.merge_top()?;
        }
        // All came out of an index: normalized and checked.
        Ok(ReadOnlyIndex {
            stored: self.runs.pop().unwrap_or_default().settled(),
            size: self.size,
        })
    }
}

fn tagged(mut mapping: SegmentMapping, tag: u8) -> SegmentMapping {
    mapping.tag = tag;
    mapping
}

/// An element of a list that [`overlay`] works on.
trait Slot: Copy + Default {
    fn mapping(&self) -> SegmentMapping;
    /// `None` where this element cannot hold `mapping`.
    fn holding(mapping: &SegmentMapping) -> Option<Self>;
}

impl Slot for SegmentMapping {
    fn mapping(&self) -> SegmentMapping {
        *self
    }

    fn holding(mapping: &SegmentMapping) -> Option<Self> {
        Some(*mapping)
    }
}

impl Slot for DiskSegmentMapping {
    fn mapping(&self) -> SegmentMapping {
        self.fields()
    }

    fn holding(mapping: &SegmentMapping) -> Option<Self> {
        Self::from_memory(mapping).ok()
    }
}

/// Puts `upper`, sorted and apart, on `merged`, which is sorted and apart too.
/// Gives what [`MutableIndex::insert`] of each mapping of `upper` gives, in the
/// memory of `merged`. `false`, with `merged` as it was, where an element of it
/// cannot hold a mapping of the result.
fn overlay<T: Slot>(
    merged: &mut Vec<T>,
    upper: impl Iterator<Item = SegmentMapping> + Clone,
) -> Result<bool, IndexError> {
    let below = merged.len();
    // How far the mappings must move up, so that none is written over before it
    // is read. A first walk counts it.
    let (mut room, mut written, mut held) = (0_usize, 0_usize, true);
    walk(merged, 0, upper.clone(), |_, mapping, read| {
        written += 1;
        room = room.max(written.saturating_sub(read));
        held &= T::holding(&mapping).is_some();
    });
    if !held {
        return Ok(false);
    }
    merged
        .try_reserve_exact(room)
        .map_err(|_| IndexError::NoMemory {
            mappings: below.saturating_add(room),
        })?;
    merged.resize(below + room, T::default());
    merged.copy_within(0..below, room);
    let mut at = 0;
    walk(merged, room, upper, |merged, mapping, _| {
        // The first walk has seen that each of them is held.
        if let (Some(place), Some(element)) = (merged.get_mut(at), T::holding(&mapping)) {
            *place = element;
            at += 1;
        }
    });
    merged.truncate(at);
    Ok(true)
}

/// Gives to `emit`, in order, the mappings of `merged` from `from` with `upper`
/// on them. With each it says how many of `merged` have been read, and `emit`
/// may write over those.
fn walk<T: Slot>(
    merged: &mut [T],
    from: usize,
    upper: impl Iterator<Item = SegmentMapping>,
    mut emit: impl FnMut(&mut [T], SegmentMapping, usize),
) {
    let mut next = from;
    // The mapping of `merged` that is read and not yet passed.
    let mut head: Option<SegmentMapping> = None;
    let read_one = |merged: &[T], next: &mut usize| {
        let mapping = merged.get(*next).map(T::mapping);
        *next += usize::from(mapping.is_some());
        mapping
    };
    for new in upper {
        while let Some(old) = head.or_else(|| read_one(merged, &mut next)) {
            head = Some(old);
            if old.end() <= new.offset() {
                head = None;
                emit(merged, old, next - from);
                continue;
            }
            if old.offset() < new.offset() {
                let mut left = old;
                left.backward_end_to(new.offset());
                emit(merged, left, next - from);
            }
            break;
        }
        emit(merged, new, next - from);
        while let Some(mut old) = head.or_else(|| read_one(merged, &mut next)) {
            if old.end() <= new.end() {
                head = None;
                continue;
            }
            if old.offset() < new.end() {
                old.forward_offset_to(new.end());
            }
            head = Some(old);
            break;
        }
    }
    while let Some(old) = head.take().or_else(|| read_one(merged, &mut next)) {
        emit(merged, old, next - from);
    }
}

impl LogIndex for ReadOnlyIndex {
    fn lookup(&self, query: Segment, dst: &mut Vec<SegmentMapping>) -> usize {
        match &self.stored {
            Stored::Records(records) => {
                lookup_sorted(records, DiskSegmentMapping::fields, query, dst)
            }
            Stored::Mappings(mappings) => lookup_sorted(mappings, |m| *m, query, dst),
        }
    }
}

/// Not in the ported source: a record that is ordered by its offset alone, as
/// [`SegmentMapping`] is.
#[derive(Debug, Clone, Copy)]
struct ByOffset(DiskSegmentMapping);

impl ByOffset {
    /// The key of `offset` in the tree of records. `None` past the last offset that a
    /// record holds.
    fn key(offset: u64) -> Option<Self> {
        DiskSegmentMapping::from_memory(&SegmentMapping::new(offset, 0, 0, true, 0))
            .ok()
            .map(Self)
    }

    fn offset(&self) -> u64 {
        self.0.fields().offset()
    }
}

impl PartialEq for ByOffset {
    fn eq(&self, other: &Self) -> bool {
        self.offset() == other.offset()
    }
}

impl Eq for ByOffset {}

impl Ord for ByOffset {
    fn cmp(&self, other: &Self) -> Ordering {
        self.offset().cmp(&other.offset())
    }
}

impl PartialOrd for ByOffset {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// The mappings of two lists, each in the order of the offsets, in that order.
fn in_order(
    first: impl Iterator<Item = SegmentMapping> + Clone,
    second: impl Iterator<Item = SegmentMapping> + Clone,
) -> impl Iterator<Item = SegmentMapping> + Clone {
    let mut first = first.peekable();
    let mut second = second.peekable();
    std::iter::from_fn(move || match (first.peek(), second.peek()) {
        (Some(a), Some(b)) if b < a => second.next(),
        (Some(_), _) => first.next(),
        (None, _) => second.next(),
    })
}

/// The mappings are sorted and apart. Not in the ported source: they are held as records,
/// which take half the memory. A cut can leave a mapping whose offset no record holds, and
/// [`ReadOnlyIndex::merge`] can get a longer mapping than a record holds: those are held
/// as they are.
#[derive(Debug, Default)]
pub struct MutableIndex {
    records: BTreeSet<ByOffset>,
    others: BTreeSet<SegmentMapping>,
}

impl MutableIndex {
    /// Not in the ported source: the offset of the mapping that stands `count` places
    /// after the first one at or after `from`.
    pub(crate) fn offset_after(&self, from: u64, count: usize) -> Option<u64> {
        self.between(from, None).nth(count).map(|m| m.offset())
    }

    pub fn new() -> Self {
        Self::default()
    }

    /// Not in the ported source: refuses a mapping that fails
    /// [`SegmentMapping::check_physical_range`], a data mapping (not zeroed) whose
    /// physical offset is the marker, and a mapping that ends past `u64::MAX`
    /// ([`IndexError::MappingEndPastMax`]; the overlap scan needs that end). After
    /// these it refuses, with [`IndexError::RecordFieldOverflow`], a mapping that does
    /// not fit its record: an offset that needs more than 50 bits or a length that
    /// needs more than 14, also when the length is 0. A physical offset that needs
    /// more than 55 does not come this far: the first check refuses it, with
    /// [`IndexError::PhysicalRangePastMarker`]. The check is
    /// `DiskSegmentMapping::check_fields`, the one that
    /// [`DiskSegmentMapping::from_memory`] makes, so the two cannot differ; the source
    /// takes such a mapping and cuts it when it writes the record. A refused mapping
    /// leaves the index as it was.
    ///
    /// `insert` refuses and never cuts. A file layer that writes through this index
    /// must keep one write at or below [`Segment::MAX_LENGTH`] sectors and check the
    /// offset against the virtual size before the insert. The write function of the
    /// source does not check the offset against the virtual size, and it keeps one
    /// write that short only while the limit of `set_max_io_size` is below 8 MiB.
    pub fn insert(&mut self, m: SegmentMapping) -> Result<(), IndexError> {
        m.check_backing()?;
        if m.offset().checked_add(u64::from(m.length())).is_none() {
            return Err(IndexError::MappingEndPastMax {
                offset: m.offset(),
                length: m.length(),
            });
        }
        DiskSegmentMapping::check_fields(&m)?;
        self.insert_checked(m);
        Ok(())
    }

    /// `insert` without the check, for a mapping that an index has checked before.
    fn insert_checked(&mut self, m: SegmentMapping) {
        if m.length() == 0 {
            return;
        }

        let mut to_remove = Vec::new();

        // Each tree by itself: the mappings are apart, so those that `m` overlaps are
        // the last ones below its end in either.
        let overlaps = |other: &SegmentMapping| other.end() > m.offset();
        let (records, others) = self.parts(0, Some(m.end()));
        to_remove.extend(records.rev().take_while(overlaps));
        to_remove.extend(others.rev().take_while(overlaps));

        for old in to_remove {
            self.remove(&old);

            if old.offset() < m.offset() {
                // old overlay with m like:
                // old: [============
                // m  :      [=============]
                let mut left = old;
                left.backward_end_to(m.offset());
                if left.length() > 0 {
                    self.put(left);
                }
            }

            if old.end() > m.end() {
                // old overlay with m like:
                // old:          ==========]
                // m  :      [=========]
                let mut right = old;
                right.forward_offset_to(m.end());
                if right.length() > 0 {
                    self.put(right);
                }
            }
        }

        self.put(m);
    }

    /// Adds a mapping that overlaps none of the index.
    fn put(&mut self, m: SegmentMapping) {
        match DiskSegmentMapping::from_memory(&m) {
            Ok(record) => {
                self.records.insert(ByOffset(record));
            }
            Err(_) => {
                self.others.insert(m);
            }
        }
    }

    fn remove(&mut self, m: &SegmentMapping) {
        let record = ByOffset::key(m.offset());
        if !record.is_some_and(|key| self.records.remove(&key)) {
            self.others.remove(m);
        }
    }

    /// The mappings of each tree that start at or after `from` and, where there is a
    /// `to`, below it. `from` is not above `to`.
    fn parts(
        &self,
        from: u64,
        to: Option<u64>,
    ) -> (
        impl DoubleEndedIterator<Item = SegmentMapping> + Clone + '_,
        impl DoubleEndedIterator<Item = SegmentMapping> + Clone + '_,
    ) {
        // Past the last offset of a record there is none to start at, and none to end
        // before. `BTreeSet::range` panics on a range of two equal excluded ends.
        let first = match ByOffset::key(from) {
            Some(key) => Bound::Included(key),
            None => ByOffset::key(DiskSegmentMapping::OFFSET_MASK)
                .map_or(Bound::Unbounded, Bound::Excluded),
        };
        let last = to
            .and_then(ByOffset::key)
            .map_or(Bound::Unbounded, Bound::Excluded);
        let key = |offset| SegmentMapping::new(offset, 0, 0, false, 0);
        let records = self.records.range((first, last));
        let others = self.others.range((
            Bound::Included(key(from)),
            to.map_or(Bound::Unbounded, |to| Bound::Excluded(key(to))),
        ));
        (records.map(|r| r.0.fields()), others.copied())
    }

    /// [`Self::parts`] in one list, in the order of the offsets.
    fn between(
        &self,
        from: u64,
        to: Option<u64>,
    ) -> impl Iterator<Item = SegmentMapping> + Clone + '_ {
        let (records, others) = self.parts(from, to);
        in_order(records, others)
    }

    pub fn len(&self) -> usize {
        self.records.len() + self.others.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty() && self.others.is_empty()
    }

    pub fn dump(&self) -> Vec<SegmentMapping> {
        let mut mappings = Vec::with_capacity(self.len());
        mappings.extend(self.iter());
        mappings
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = SegmentMapping> + Clone + '_ {
        self.between(0, None)
    }

    /// Adds `by` to every tag, which the caller has seen to have room for it. The trees
    /// are built again in the order of the offsets, their nodes full and near each other,
    /// which makes `lookup` faster than in a tree made of mappings in no order.
    fn raise_tags(&mut self, by: u8) {
        let records = std::mem::take(&mut self.records);
        self.records = records
            .into_iter()
            .map(|ByOffset(mut record)| {
                record.set_tag(record.fields().tag + by);
                ByOffset(record)
            })
            .collect();
        let others = std::mem::take(&mut self.others);
        self.others = others.into_iter().map(|m| tagged(m, m.tag + by)).collect();
    }
}

impl LogIndex for MutableIndex {
    fn lookup(&self, query: Segment, dst: &mut Vec<SegmentMapping>) -> usize {
        if query.length == 0 {
            return 0;
        }
        let end_offset = query.saturating_end();
        let start_len = dst.len();

        // At most one mapping that starts below the query reaches into it: the last
        // one of its tree.
        let (mut records, mut others) = self.parts(0, Some(query.offset));
        let left = [records.next_back(), others.next_back()]
            .into_iter()
            .flatten()
            .find(|left| left.end() > query.offset);
        if let Some(mut mp) = left {
            if mp.offset() < query.offset {
                mp.forward_offset_to(query.offset);
            }
            if mp.end() > end_offset {
                mp.backward_end_to(end_offset);
            }
            if mp.length() > 0 {
                dst.push(mp);
            }
        }

        for mut mp in self.between(query.offset, Some(end_offset)) {
            // Here mp.offset >= query.offset, so the front needs no clipping.
            if mp.end() > end_offset {
                mp.backward_end_to(end_offset);
            }
            if mp.length() > 0 {
                dst.push(mp);
            }
        }

        dst.len() - start_len
    }
}

pub struct ComboIndex {
    pub upper: MutableIndex,
    pub lower: Option<Arc<ReadOnlyIndex>>,
}

impl ComboIndex {
    /// Not in the ported source, whose `tag += ro_layers_count` is unchecked: an upper
    /// tag that the count takes past `u8::MAX` is refused with
    /// [`IndexError::UpperTagFull`], before a tag of the upper index changes. `upper` is
    /// taken by value and is not handed back with the error.
    ///
    /// Not in the ported source, which takes the count as a `u8`, so that its caller
    /// cuts a larger count to 8 bits: the count is a `usize`, and a count above 255 is
    /// refused with [`IndexError::TooManyReadOnlyLayers`]. The tags below the count
    /// are those of the read-only layers, so a lower index that holds a tag at or
    /// above the count is refused with [`IndexError::LowerTagNotBelowLayers`]: `lookup`
    /// would give that mapping out with the tag of the upper layer or of no layer.
    /// For this `new` reads every mapping of the lower index once.
    pub fn new(
        mut upper: MutableIndex,
        lower: Option<Arc<ReadOnlyIndex>>,
        ro_layers_count: usize,
    ) -> Result<Self, IndexError> {
        let Ok(layers) = u8::try_from(ro_layers_count) else {
            return Err(IndexError::TooManyReadOnlyLayers {
                count: ro_layers_count,
            });
        };
        let outside = lower
            .iter()
            .flat_map(|index| index.iter())
            .find(|m| m.tag >= layers);
        if let Some(m) = outside {
            return Err(IndexError::LowerTagNotBelowLayers { tag: m.tag, layers });
        }
        if layers > 0 {
            // FIXME: why do not alter upper directly?
            let room = u8::MAX - layers;
            if let Some(m) = upper.iter().find(|m| m.tag > room) {
                return Err(IndexError::UpperTagFull { tag: m.tag, layers });
            }
            upper.raise_tags(layers);
        }
        Ok(Self { upper, lower })
    }

    /// Known quirk, kept from upstream: `m.tag` is stored as given. Only `new` adds
    /// `ro_layers_count` to a tag; a mapping inserted later keeps its own.
    ///
    /// Not in the ported source: refuses a mapping as [`MutableIndex::insert`] does.
    pub fn insert(&mut self, m: SegmentMapping) -> Result<(), IndexError> {
        self.upper.insert(m)
    }

    pub fn upper_len(&self) -> usize {
        self.upper.len()
    }
}

impl LogIndex for ComboIndex {
    fn lookup(&self, query: Segment, dst: &mut Vec<SegmentMapping>) -> usize {
        if query.length == 0 {
            return 0;
        }

        let start_len = dst.len();

        let mut upper_results = Vec::new();
        self.upper.lookup(query, &mut upper_results);

        let Some(lower) = self.lower.as_ref() else {
            dst.extend(upper_results);
            return dst.len() - start_len;
        };

        let mut current_pos = query.offset;
        let end_pos = query.saturating_end();

        for m in upper_results {
            if m.offset() > current_pos {
                let gap_len = (m.offset() - current_pos) as u32;
                let gap_segment = Segment::new(current_pos, gap_len);
                lower.lookup(gap_segment, dst);
            }

            dst.push(m);

            current_pos = m.end();
        }

        if current_pos < end_pos {
            let gap_len = (end_pos - current_pos) as u32;
            let gap_segment = Segment::new(current_pos, gap_len);
            lower.lookup(gap_segment, dst);
        }

        dst.len() - start_len
    }
}

#[cfg(test)]
mod tests;
