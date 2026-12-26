// Ported from AgentENV storage/overlaybd/src/lsmt/format.rs L258-293 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! Upstream tests of format.rs, carried with two edits: `to_memory` returns a `Result` here, so the
//! roundtrip test compares with `Ok(mapping)`, and `from_memory` returns one too, so its call ends
//! in `.unwrap()`. The other bodies are byte-identical (indentation moved out of the inline module).

use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::SegmentMapping;

#[test]
fn test_mapping_physical_offset_roundtrip() {
    assert_eq!(std::mem::size_of::<DiskSegmentMapping>(), 16);
    for mapping in [
        SegmentMapping::new(2048, 8, 16384, false, 7),
        SegmentMapping::new(2048, 8, 16384, true, 7),
        SegmentMapping::new(2048, 8, NO_PHYSICAL_OFFSET, true, 7),
        SegmentMapping::new(0, 1, NO_PHYSICAL_OFFSET - 1, false, 0),
    ] {
        let disk = DiskSegmentMapping::from_memory(&mapping).unwrap();
        assert_eq!(disk.to_memory(), Ok(mapping));
    }
}

#[test]
fn test_header_layout() {
    assert_eq!(std::mem::size_of::<HeaderTrailer>(), 390);
    assert_eq!(std::mem::align_of::<HeaderTrailer>(), 1);
}

#[test]
fn test_magic() {
    let h = HeaderTrailer::new();

    assert_eq!(h.magic0.get(), 0x00020100544d534c);

    assert_eq!(h.magic1, HeaderTrailer::MAGIC1);
}

#[test]
fn test_header_trailer_default_values() {
    let h = HeaderTrailer::new();
    assert_eq!(h.version, 1);
    assert_eq!(h.index_size.get(), 0);
    assert_eq!(h.virtual_size.get(), 0);
}
