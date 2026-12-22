//! Tests of the format records beyond the carried upstream ones: the magic
//! check, the flag setters, the UUID text, the `Debug` output, the kept quirk
//! of `DiskSegmentMapping::from_memory` and the check in `to_memory`.

use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::{IndexError, Segment, SegmentMapping};
use uuid::Uuid;

/// `set_uuid` stores the 36-byte hyphenated text, then a NUL.
#[test]
fn set_uuid_writes_the_hyphenated_text_and_a_nul() {
    let mut t = HeaderTrailer::new();
    t.uuid = [0xff; 37];
    let u = Uuid::from_u128(0x0123_4567_89ab_cdef_fedc_ba98_7654_3210);
    t.set_uuid(&u);
    let uuid = t.uuid;
    assert_eq!(&uuid[..36], u.hyphenated().to_string().as_bytes());
    assert_eq!(uuid[36], 0);
}

/// `verify_magic` needs both magic fields: one wrong field fails it.
#[test]
fn verify_magic_needs_both_fields() {
    assert!(HeaderTrailer::new().verify_magic());
    let mut t = HeaderTrailer::new();
    t.magic0.set(0);
    assert!(!t.verify_magic());
    let mut t = HeaderTrailer::new();
    t.magic1[0] ^= 1;
    assert!(!t.verify_magic());
}

/// Each setter sets its own flag and no other, and the flag stays set when the
/// setter runs twice. `set_trailer` and `set_index_file` clear only theirs.
#[test]
fn header_flags_set_and_clear_one_bit_each() {
    let checks: [fn(&HeaderTrailer) -> bool; 5] = [
        HeaderTrailer::is_header,
        HeaderTrailer::is_data_file,
        HeaderTrailer::is_sealed,
        HeaderTrailer::is_sparse_rw,
        HeaderTrailer::is_hybrid_rw,
    ];
    let setters: [fn(&mut HeaderTrailer); 5] = [
        HeaderTrailer::set_header,
        HeaderTrailer::set_data_file,
        HeaderTrailer::set_sealed,
        HeaderTrailer::set_sparse_rw,
        HeaderTrailer::set_hybrid_rw,
    ];
    let t = HeaderTrailer::new();
    assert_eq!(checks.map(|is_set| is_set(&t)), [false; 5]);
    assert!(t.is_trailer());
    for (i, set) in setters.iter().enumerate() {
        let mut t = HeaderTrailer::new();
        set(&mut t);
        set(&mut t);
        let want: [bool; 5] = std::array::from_fn(|j| j == i);
        assert_eq!(checks.map(|is_set| is_set(&t)), want, "setter {i}");
        assert_eq!(t.is_trailer(), i != 0, "setter {i}");
    }
    let mut t = HeaderTrailer::new();
    setters.iter().for_each(|set| set(&mut t));
    t.set_trailer();
    t.set_index_file();
    assert_eq!(t.flags.get(), 0b11_0100);
    assert!(t.is_trailer());
    t.set_unsealed_index_offset();
    assert_eq!(t.index_offset.get(), 4096);
}

/// The `Debug` text of a header names its fields and flags.
#[test]
fn header_debug_shows_the_fields() {
    let mut t = HeaderTrailer::new();
    t.set_header();
    assert_eq!(
        format!("{t:?}"),
        "HeaderTrailer { magic0: 0x20100544d534c, size: 390, flags: 0b1, index_offset: 0, \
         index_size: 0, virtual_size: 0, is_header: true, is_sealed: false }"
    );
}

/// The `Debug` text of an on-disk record shows the decoded fields.
#[test]
fn disk_record_debug_shows_the_fields() {
    let d = DiskSegmentMapping::from_memory(&SegmentMapping::new(3, 2, 9, true, 5));
    assert_eq!(
        format!("{d:?}"),
        "DiskMapping { offset: 3, len: 2, moffset: 9, zeroed: true, tag: 5 }"
    );
}

/// Known quirk: `from_memory` cuts a value too large for its field to the low
/// bits (offset 50, length 14, physical offset 55) and leaves the others intact.
#[test]
fn from_memory_cuts_out_of_range_values_to_their_fields() {
    let m = SegmentMapping::new((1 << 50) + 5, (1 << 14) + 2, (1 << 55) + 7, false, 0xA5);
    let back = DiskSegmentMapping::from_memory(&m).to_memory();
    assert_eq!(back, Ok(SegmentMapping::new(5, 2, 7, false, 0xA5)));
}

/// What `to_memory` gives for the record of a mapping at virtual offset 0.
fn decode(length: u32, moffset: u64, zeroed: bool) -> Result<SegmentMapping, IndexError> {
    DiskSegmentMapping::from_memory(&SegmentMapping::new(0, length, moffset, zeroed, 0)).to_memory()
}

/// Not in the ported source: `to_memory` refuses a data record whose physical range
/// reaches the marker. In the first case one step, `forward_offset_to(1)`, would
/// move the record onto the marker. `Debug` still prints a refused record.
#[test]
fn to_memory_refuses_a_data_record_that_reaches_the_marker() {
    const M: u64 = NO_PHYSICAL_OFFSET;
    let refused = |moffset, length| Err(IndexError::PhysicalRangePastMarker { moffset, length });
    assert_eq!(decode(2, M - 1, false), refused(M - 1, 2));
    let d = DiskSegmentMapping::from_memory(&SegmentMapping::new(0, 2, M - 1, false, 0));
    assert!(
        format!("{d:?}").ends_with("len: 2, moffset: 36028797018963966, zeroed: false, tag: 0 }")
    );
    // The exact boundary: `moffset + length == marker` is accepted, one more is refused.
    for length in [2, Segment::MAX_LENGTH] {
        let at = M - u64::from(length);
        assert_eq!(
            decode(length, at, false),
            Ok(SegmentMapping::new(0, length, at, false, 0))
        );
        assert_eq!(decode(length, at + 1, false), refused(at + 1, length));
    }
}

/// Not in the ported source: `to_memory` refuses a data record (not zeroed) whose
/// physical offset is the marker itself, at any length: it would be data without
/// backing. The first case is the record with length 1 and all 55 bits of the
/// physical offset set. `Debug` still prints it. The zeroed twin is an unbacked
/// zero and decodes.
#[test]
fn to_memory_refuses_a_data_record_at_the_marker_and_takes_a_zeroed_one() {
    const M: u64 = NO_PHYSICAL_OFFSET;
    assert_eq!(M, (1 << 55) - 1);
    for length in [1, 0, Segment::MAX_LENGTH] {
        let refused = IndexError::PhysicalRangePastMarker { moffset: M, length };
        assert_eq!(decode(length, M, false), Err(refused));
        assert_eq!(
            decode(length, M, true),
            Ok(SegmentMapping::new(0, length, M, true, 0))
        );
    }
    let d = DiskSegmentMapping::from_memory(&SegmentMapping::new(0, 1, M, false, 0));
    assert!(
        format!("{d:?}").ends_with("len: 1, moffset: 36028797018963967, zeroed: false, tag: 0 }")
    );
}

/// The control: at `marker - 3` a record of length 2 decodes and stays backed when
/// its front moves. A zeroed record is not refused, whatever its physical offset.
#[test]
fn to_memory_accepts_a_range_below_the_marker_and_any_zeroed_record() {
    const M: u64 = NO_PHYSICAL_OFFSET;
    let mut m = decode(2, M - 3, false).unwrap();
    m.forward_offset_to(1);
    assert_eq!(m, SegmentMapping::new(1, 1, M - 2, false, 0));
    assert!(m.has_physical_range());
    assert_eq!(
        decode(2, M - 1, true),
        Ok(SegmentMapping::new(0, 2, M - 1, true, 0))
    );
}
