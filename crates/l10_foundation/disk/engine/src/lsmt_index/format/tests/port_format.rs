//! Tests of the format records beyond the carried upstream ones: the magic
//! check, the flag setters, the UUID text, the `Debug` output, the check of
//! `DiskSegmentMapping::from_memory` and the check in `to_memory`.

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

/// On a new header each setter sets its own flag and no other, and the flag stays
/// set when the setter runs twice. `set_trailer` and `set_index_file` clear theirs.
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

/// A setter changes its own bit and keeps the 31 others, whatever they hold: on a
/// word with every bit set but its own the five setters give the full word, and
/// from the full word `set_trailer` and `set_index_file` take one bit each.
#[test]
fn header_flag_setters_keep_the_other_bits() {
    type Set = fn(&mut HeaderTrailer);
    let cases: [(Set, u32, u32); 7] = [
        (HeaderTrailer::set_header, !0b00_0001, u32::MAX),
        (HeaderTrailer::set_data_file, !0b00_0010, u32::MAX),
        (HeaderTrailer::set_sealed, !0b00_0100, u32::MAX),
        (HeaderTrailer::set_sparse_rw, !0b01_0000, u32::MAX),
        (HeaderTrailer::set_hybrid_rw, !0b10_0000, u32::MAX),
        (HeaderTrailer::set_trailer, u32::MAX, !0b00_0001),
        (HeaderTrailer::set_index_file, u32::MAX, !0b00_0010),
    ];
    for (i, (set, before, after)) in cases.into_iter().enumerate() {
        let mut t = HeaderTrailer::new();
        t.flags.set(before);
        set(&mut t);
        assert_eq!(t.flags.get(), after, "case {i}");
    }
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
    let d = DiskSegmentMapping::from_memory(&SegmentMapping::new(3, 2, 9, true, 5)).unwrap();
    assert_eq!(
        format!("{d:?}"),
        "DiskMapping { offset: 3, len: 2, moffset: 9, zeroed: true, tag: 5 }"
    );
}

/// Each field at its limit, zeroed and not: `from_memory` takes the mapping and the
/// record decodes to it. The largest physical offset of a data mapping is the one
/// whose range ends at the marker; a zeroed mapping can hold the marker itself, and
/// then every bit of the record but those of the tag is set.
#[test]
fn from_memory_round_trips_each_field_at_its_limit() {
    const TOP: u64 = (1 << 50) - 1;
    const L: u32 = Segment::MAX_LENGTH;
    const M: u64 = NO_PHYSICAL_OFFSET;
    for (offset, length, tag) in [(0, 0, 0), (TOP, 0, u8::MAX), (0, L, u8::MAX), (TOP, L, 0)] {
        for (zeroed, top) in [(true, M), (false, M - u64::from(length.max(1)))] {
            for moffset in [0, top] {
                let m = SegmentMapping::new(offset, length, moffset, zeroed, tag);
                let record = DiskSegmentMapping::from_memory(&m).unwrap();
                assert_eq!(record.to_memory(), Ok(m));
            }
        }
    }
    let m = SegmentMapping::new(TOP, L, M, true, 0xA5);
    let record = DiskSegmentMapping::from_memory(&m).unwrap();
    assert_eq!(record.data_low.get(), u64::MAX);
    assert_eq!(record.data_high.get(), !(0x5A << 56));
}

/// Not in the ported source, which cuts the value to the low bits of its field:
/// `from_memory` refuses a value one above the largest of its field (offset 50
/// bits, length 14, physical offset 55), and a mapping with all three too large.
#[test]
fn from_memory_refuses_a_value_that_does_not_fit_its_field() {
    const TOP: (u64, u32, u64) = ((1 << 50) - 1, Segment::MAX_LENGTH, NO_PHYSICAL_OFFSET);
    for (offset, length, moffset) in [
        (TOP.0 + 1, TOP.1, TOP.2),
        (TOP.0, TOP.1 + 1, TOP.2),
        (TOP.0, TOP.1, TOP.2 + 1),
        ((1 << 50) + 5, (1 << 14) + 2, (1 << 55) + 7),
    ] {
        let refused = IndexError::RecordFieldOverflow {
            offset,
            length,
            moffset,
        };
        let m = SegmentMapping::new(offset, length, moffset, true, 0xA5);
        assert_eq!(DiskSegmentMapping::from_memory(&m).err(), Some(refused));
    }
}

/// The record of a mapping at virtual offset 0, made without the checks that
/// `from_memory` makes for a data mapping: the zeroed mapping is encoded, and for a
/// data record the zeroed bit is cleared.
fn record(length: u32, moffset: u64, zeroed: bool) -> DiskSegmentMapping {
    let m = SegmentMapping::new(0, length, moffset, true, 0);
    let mut d = DiskSegmentMapping::from_memory(&m).unwrap();
    if !zeroed {
        d.data_high.set(d.data_high.get() & !(1 << 55));
    }
    d
}

/// What `to_memory` gives for that record.
fn decode(length: u32, moffset: u64, zeroed: bool) -> Result<SegmentMapping, IndexError> {
    record(length, moffset, zeroed).to_memory()
}

/// Not in the ported source: `from_memory` refuses each data mapping whose record
/// `to_memory` refuses, with the same error: at the marker, and with a physical
/// range that reaches it by one sector.
#[test]
fn from_memory_refuses_a_data_mapping_that_to_memory_refuses() {
    const L: u32 = Segment::MAX_LENGTH;
    const M: u64 = NO_PHYSICAL_OFFSET;
    for (length, moffset) in [(1, M), (0, M), (2, M - 1), (L, M - u64::from(L) + 1)] {
        let refused = IndexError::PhysicalRangePastMarker { moffset, length };
        let data = SegmentMapping::new(0, length, moffset, false, 0);
        assert_eq!(DiskSegmentMapping::from_memory(&data).err(), Some(refused));
        assert_eq!(decode(length, moffset, false), Err(refused));
    }
}

/// Not in the ported source: `to_memory` refuses a data record whose physical range
/// reaches the marker. In the first case one step, `forward_offset_to(1)`, would
/// move the record onto the marker. `Debug` still prints a refused record.
#[test]
fn to_memory_refuses_a_data_record_that_reaches_the_marker() {
    const M: u64 = NO_PHYSICAL_OFFSET;
    let refused = |moffset, length| Err(IndexError::PhysicalRangePastMarker { moffset, length });
    assert_eq!(decode(2, M - 1, false), refused(M - 1, 2));
    let d = record(2, M - 1, false);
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
    let d = record(1, M, false);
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
