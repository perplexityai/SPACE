//! Tests of `Segment` and `SegmentMapping` beyond the carried upstream ones:
//! `partial_cmp`, the kept quirks of `backward_end_to`, the plain sums and the
//! order, and `check_physical_range`.

use crate::lsmt_index::format::NO_PHYSICAL_OFFSET;
use crate::lsmt_index::index::{IndexError, Segment, SegmentMapping};
use std::cmp::Ordering;

/// Known quirk: `backward_end_to` cuts the new length to 32 bits and does not
/// hold it to `MAX_LENGTH`.
#[test]
fn backward_end_to_truncates_and_does_not_clamp() {
    let mut s = Segment::new(0, 10);
    s.backward_end_to((1 << 32) + 5);
    assert_eq!(s.length, 5);
    let mut s = Segment::new(100, 10);
    s.backward_end_to(100 + u64::from(Segment::MAX_LENGTH) + 7);
    assert_eq!(s.length, Segment::MAX_LENGTH + 7);
    assert_eq!(Segment::MAX_LENGTH, 16_383);
}

/// `partial_cmp` gives the same order as `cmp`.
#[test]
fn partial_cmp_agrees_with_cmp() {
    let a = SegmentMapping::new(1, 1, 0, false, 0);
    let b = SegmentMapping::new(2, 1, 0, false, 0);
    assert_eq!(a.partial_cmp(&b), Some(Ordering::Less));
    assert_eq!(b.partial_cmp(&a), Some(Ordering::Greater));
}

/// The value `f` returns, or `None` if it panics as an overflowing `+` does.
/// Any other panic is not the quirk and fails the test.
fn caught<T>(f: impl FnOnce() -> T + std::panic::UnwindSafe) -> Option<T> {
    match std::panic::catch_unwind(f) {
        Ok(value) => Some(value),
        Err(payload) => {
            let message = payload
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| payload.downcast_ref::<String>().map(String::as_str));
            assert_eq!(message, Some("attempt to add with overflow"));
            None
        }
    }
}

/// Plain `a + b` under this build's overflow setting: `None` where it panics
/// (overflow checks on), the wrapped sum where they are off.
fn plain_add(a: u64, b: u64) -> Option<u64> {
    caught(|| std::hint::black_box(a) + std::hint::black_box(b))
}

/// Known quirk: `end`, `mend` and the `moffset` step of `forward_offset_to` use a
/// plain sum, so past `u64::MAX` they panic or wrap as `+` does, never saturate.
#[test]
fn sums_past_u64_max_act_as_plain_addition() {
    let s = Segment::new(u64::MAX, 1);
    assert_eq!(caught(|| s.end()), plain_add(u64::MAX, 1));
    let mut m = SegmentMapping::new(0, 2, u64::MAX, false, 0);
    assert_eq!(caught(|| m.mend()), plain_add(u64::MAX, 2));
    let step = caught(move || {
        m.forward_offset_to(1);
        m.moffset
    });
    assert_eq!(step, plain_add(u64::MAX, 1));
}

/// Known quirk: the order looks at the offset only, so `BTreeSet::insert` refuses
/// the second of two mappings that share an offset and differ in every other field.
#[test]
fn order_looks_at_the_offset_only() {
    let a = SegmentMapping::new(5, 1, 0, false, 0);
    let b = SegmentMapping::new(5, 2, 9, true, 3);
    assert_eq!(a.cmp(&b), Ordering::Equal);
    let mut set = std::collections::BTreeSet::from([a]);
    assert!(!set.insert(b), "Ord calls b equal to a");
    assert_eq!(set.first(), Some(&a));
}

/// Not in the ported source: a backed mapping passes the check when
/// `moffset + length <= NO_PHYSICAL_OFFSET`. An unbacked one always passes.
#[test]
fn check_physical_range_holds_a_backed_mapping_below_the_marker() {
    const M: u64 = NO_PHYSICAL_OFFSET;
    let check =
        |moffset, length| SegmentMapping::new(0, length, moffset, false, 0).check_physical_range();
    let refused = |moffset, length| Err(IndexError::PhysicalRangePastMarker { moffset, length });
    assert_eq!(check(M - 3, 2), Ok(()));
    assert_eq!(check(M - 2, 2), Ok(()));
    assert_eq!(check(M - 1, 2), refused(M - 1, 2));
    assert_eq!(check(M, 2), Ok(()));
    assert_eq!(check(M + 1, 0), refused(M + 1, 0));
    assert_eq!(check(u64::MAX, u32::MAX), refused(u64::MAX, u32::MAX));
}

/// Why the check is there: `forward_offset_to` has none. One step moves the
/// refused mapping onto the marker; a mapping at the boundary stays backed up to
/// its last sector.
#[test]
fn forward_offset_to_reaches_the_marker_only_from_a_refused_mapping() {
    const M: u64 = NO_PHYSICAL_OFFSET;
    let step = |moffset, length, x| {
        let mut m = SegmentMapping::new(0, length, moffset, false, 0);
        m.forward_offset_to(x);
        (m.moffset, m.has_physical_range())
    };
    assert_eq!(step(M - 1, 2, 1), (M, false));
    assert_eq!(step(M - 2, 2, 1), (M - 1, true));
    let max = Segment::MAX_LENGTH;
    assert_eq!(
        step(M - u64::from(max), max, u64::from(max) - 1),
        (M - 1, true)
    );
}

/// A front moved to the end of a backed mapping or past it, which no index does:
/// the mapping comes out empty at `x`, and its physical offset has moved by the
/// whole `x - offset`, to the physical end or past it, where it can be the marker.
#[test]
fn forward_offset_to_the_end_or_past_it_empties_the_mapping_and_moves_its_physical_offset() {
    const M: u64 = NO_PHYSICAL_OFFSET;
    let step = |moffset, x| {
        let mut m = SegmentMapping::new(10, 4, moffset, false, 0);
        m.forward_offset_to(x);
        (m.offset(), m.length(), m.moffset, m.has_physical_range())
    };
    assert_eq!(step(100, 14), (14, 0, 104, true));
    assert_eq!(step(100, 20), (20, 0, 110, true));
    assert_eq!(step(M - 4, 14), (14, 0, M, false));
    assert_eq!(step(M - 4, 20), (20, 0, M + 6, true));
}
