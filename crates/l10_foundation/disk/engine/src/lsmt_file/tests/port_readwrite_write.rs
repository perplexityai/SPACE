//! Tests of the write path and of the read path of the read-write file, beyond the
//! upstream tests of `carried_readwrite.rs`. They look at the two files of an upper with
//! `std::fs` and at the mappings of the index, so a test shows where a write put its
//! bytes and its records, and that a refused write changed nothing.

use super::port_readwrite_open::{
    BLOCK, LARGEST_IO_SIZE, MIB, RECORD, Upper, assert_message, refused, until_waits,
};
use super::sealed::open_file_ro;
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::open_file_rw;
use crate::lsmt_file::{LSMTFile, LSMTFileType, LayerInfo, RwLayout, create_file_rw};
use crate::lsmt_index::format::{DiskSegmentMapping, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::{LogIndex, ReadOnlyIndex, Segment, SegmentMapping};
use async_trait::async_trait;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::fs;
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;
use zerocopy::FromBytes;

pub(super) const LAYOUTS: [RwLayout; 3] = [
    RwLayout::LogStructured,
    RwLayout::HybridLogStructured,
    RwLayout::Sparse,
];

/// `len` bytes that differ from sector to sector and from `seed` to `seed`.
pub(super) fn pattern(len: usize, seed: usize) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from((i / 512 * 31 + i + seed) % 251).unwrap())
        .collect()
}

/// A data mapping of the upper layer of a file without lower layers.
pub(super) fn data_mapping(offset: u64, length: u32, moffset: u64) -> SegmentMapping {
    SegmentMapping::new(offset, length, moffset, false, 0)
}

/// The mappings that the upper index of `file` holds, in the order of their offsets.
pub(super) async fn upper_mappings(file: &LSMTFile) -> Vec<SegmentMapping> {
    let index = file.index();
    let index = index.read().await;
    index.upper.dump()
}

/// The records of the index file of `upper` after the mark that `create` wrote, which
/// has to be its first one, as mappings.
pub(super) fn records_of(upper: &Upper) -> Vec<SegmentMapping> {
    let mut records = stored_records(upper);
    let mark = SegmentMapping::new((1 << 50) - 1, 0, 0, false, 0x53);
    assert_eq!(records.remove(0), mark, "the mark of a new index file");
    records
}

/// Every record of the index file of `upper`, as mappings: for a file whose first record
/// a test has written over.
pub(super) fn stored_records(upper: &Upper) -> Vec<SegmentMapping> {
    let bytes = fs::read(upper.index_path()).unwrap();
    let (_, records) = bytes.split_at(BLOCK as usize);
    assert_eq!(records.len() as u64 % RECORD, 0);
    records
        .chunks(RECORD as usize)
        .map(|record| {
            DiskSegmentMapping::read_from_bytes(record)
                .unwrap()
                .to_memory()
                .unwrap()
        })
        .collect()
}

/// What a refused write must leave as it was: the index and the bytes of both files.
#[derive(PartialEq)]
struct State {
    upper_len: usize,
    mappings: Vec<SegmentMapping>,
    found: Vec<SegmentMapping>,
    data: Vec<u8>,
    index: Vec<u8>,
}

async fn state_of(upper: &Upper, file: &LSMTFile) -> State {
    let index = file.index();
    let index = index.read().await;
    let mut found = Vec::new();
    index.lookup(Segment::new(0, Segment::MAX_LENGTH), &mut found);
    State {
        upper_len: index.upper_len(),
        mappings: index.upper.dump(),
        found,
        data: fs::read(upper.data_path()).unwrap(),
        index: fs::read(upper.index_path()).unwrap(),
    }
}

/// The bytes of the data file of `upper` from `offset`, `len` of them.
pub(super) fn data_at(upper: &Upper, offset: u64, len: usize) -> Vec<u8> {
    let mut bytes = vec![0u8; len];
    let file = fs::File::open(upper.data_path()).unwrap();
    file.read_exact_at(&mut bytes, offset).unwrap();
    bytes
}

pub(super) fn data_len(upper: &Upper) -> u64 {
    fs::metadata(upper.data_path()).unwrap().len()
}

pub(super) fn index_len(upper: &Upper) -> u64 {
    fs::metadata(upper.index_path()).unwrap().len()
}

// ---------------------------------------------------------------------------
// where a write puts its bytes and its records
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_log_write_appends_its_bytes_and_one_record_for_each_piece() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    file.set_max_io_size(4096).unwrap();

    // Three pieces of 4096 bytes; the offset of the write is not that of the data.
    let data = pattern(12288, 1);
    assert_eq!(file.write_at(8192, &data).await.unwrap(), 12288);

    assert_eq!(data_len(&upper), BLOCK + 12288);
    assert_eq!(data_at(&upper, BLOCK, 12288), data);
    let pieces = [
        data_mapping(16, 8, 8),
        data_mapping(24, 8, 16),
        data_mapping(32, 8, 24),
    ];
    assert_eq!(upper_mappings(&file).await, pieces);
    assert_eq!(index_len(&upper), BLOCK + 4 * RECORD);
    assert_eq!(records_of(&upper), pieces);
    assert_eq!(file.read_at(8192, 12288).await.unwrap(), &data[..]);

    // A second write goes after the first in both files, also over the same blocks.
    let again = pattern(512, 2);
    assert_eq!(file.write_at(8192 + 512, &again).await.unwrap(), 512);
    assert_eq!(data_len(&upper), BLOCK + 12288 + 512);
    assert_eq!(data_at(&upper, BLOCK + 12288, 512), again);
    assert_eq!(index_len(&upper), BLOCK + 5 * RECORD);
    assert_eq!(records_of(&upper).last(), Some(&data_mapping(17, 1, 32)));
    assert_eq!(file.read_at(8192 + 512, 512).await.unwrap(), &again[..]);
    assert_eq!(file.read_at(8192, 512).await.unwrap(), &data[..512]);
}

#[tokio::test]
async fn a_write_to_a_new_upper_goes_after_the_header_block_of_each_file() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let upper = Upper::new();
        let file = create_file_rw(upper.info(layout, MIB)).await.unwrap();
        let data_header = data_at(&upper, 0, 4096);
        let index_header = fs::read(upper.index_path()).unwrap();
        assert_eq!(index_header.len(), 4096 + 16);

        let data = pattern(4096, 26);
        assert_eq!(file.write_at(8192, &data).await.unwrap(), 4096);
        assert_eq!(data_len(&upper), BLOCK + 4096, "{layout:?}");
        assert_eq!(data_at(&upper, 0, 4096), data_header, "{layout:?}");
        assert_eq!(data_at(&upper, BLOCK, 4096), data, "{layout:?}");
        assert_eq!(index_len(&upper), BLOCK + 2 * RECORD, "{layout:?}");
        let index = fs::read(upper.index_path()).unwrap();
        assert_eq!(index[..4096 + 16], index_header[..], "{layout:?}");
        assert_eq!(records_of(&upper), [data_mapping(16, 8, 8)], "{layout:?}");
        assert_eq!(upper_mappings(&file).await, [data_mapping(16, 8, 8)]);
    }
}

#[tokio::test]
async fn a_write_after_a_reopen_goes_after_the_bytes_and_the_records_that_are_there() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let upper = Upper::created(layout, MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        let first = pattern(4096, 3);
        file.write_at(0, &first).await.unwrap();
        drop(file);

        let file = upper.open(vec![]).await.unwrap();
        let second = pattern(4096, 4);
        file.write_at(65536, &second).await.unwrap();
        assert_eq!(data_len(&upper), BLOCK + 8192);
        assert_eq!(data_at(&upper, BLOCK, 4096), first);
        assert_eq!(data_at(&upper, BLOCK + 4096, 4096), second);
        let both = [data_mapping(0, 8, 8), data_mapping(128, 8, 16)];
        assert_eq!(records_of(&upper), both);
        assert_eq!(upper_mappings(&file).await, both);
        drop(file);

        let file = upper.open(vec![]).await.unwrap();
        assert_eq!(file.read_at(0, 4096).await.unwrap(), &first[..]);
        assert_eq!(file.read_at(65536, 4096).await.unwrap(), &second[..]);
    }
}

#[tokio::test]
async fn a_sparse_write_puts_its_bytes_at_their_offset_after_the_header() {
    // With an index file the write also adds a record; without one it adds none.
    for with_index in [true, false] {
        let upper = Upper::new();
        let index: Option<Arc<dyn VirtualFile>> = if with_index {
            Some(upper.index.clone())
        } else {
            None
        };
        let mut info = LayerInfo::new(upper.data.clone(), index.clone(), MIB);
        info.rw_layout = RwLayout::Sparse;
        let file = create_file_rw(info).await.unwrap();
        assert_eq!(file.file_type(), LSMTFileType::SparseReadWrite);
        file.set_max_io_size(4096).unwrap();

        let data = pattern(8192, 5);
        assert_eq!(file.write_at(16384, &data).await.unwrap(), 8192);
        assert_eq!(data_len(&upper), BLOCK + MIB);
        assert_eq!(data_at(&upper, BLOCK + 16384, 8192), data);
        let pieces = [data_mapping(32, 8, 40), data_mapping(40, 8, 48)];
        assert_eq!(upper_mappings(&file).await, pieces);
        if with_index {
            assert_eq!(records_of(&upper), pieces);
        } else {
            assert_eq!(index_len(&upper), 0);
        }
        assert_eq!(file.read_at(16384, 8192).await.unwrap(), &data[..]);
        drop(file);

        let file = open_file_rw(upper.data.clone(), index).await.unwrap();
        let mut whole = vec![0u8; 32768];
        whole[16384..24576].copy_from_slice(&data);
        assert_eq!(file.read_at(0, 32768).await.unwrap(), &whole[..]);
    }
}

#[tokio::test]
async fn an_open_of_a_sparse_upper_without_an_index_file_finds_bytes_by_its_extents() {
    let upper = Upper::new();
    let mut info = LayerInfo::new(upper.data.clone(), None, MIB);
    info.rw_layout = RwLayout::Sparse;
    drop(create_file_rw(info).await.unwrap());

    let data = pattern(4096, 6);
    fs::OpenOptions::new()
        .write(true)
        .open(upper.data_path())
        .unwrap()
        .write_all_at(&data, BLOCK + 8192)
        .unwrap();
    assert_eq!(data_at(&upper, BLOCK + 8192, 4096), data);
    assert_eq!(data_len(&upper), BLOCK + MIB);

    // The open of the upper finds the bytes by the extents of the data file.
    let file = open_file_rw(upper.data.clone(), None).await.unwrap();
    assert_eq!(upper_mappings(&file).await, [data_mapping(16, 8, 24)]);
    assert_eq!(file.read_at(8192, 4096).await.unwrap(), &data[..]);
    assert_eq!(file.read_at(4096, 4096).await.unwrap(), &[0u8; 4096][..]);
}

#[tokio::test]
async fn a_hybrid_write_appends_new_blocks_and_writes_old_blocks_in_place() {
    let upper = Upper::created(RwLayout::HybridLogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    let mut shadow = vec![0u8; 65536];

    // New blocks: appended, one record.
    let first = pattern(8192, 7);
    assert_eq!(file.write_at(8192, &first).await.unwrap(), 8192);
    shadow[8192..16384].copy_from_slice(&first);
    assert_eq!(data_len(&upper), BLOCK + 8192);
    assert_eq!(data_at(&upper, BLOCK, 8192), first);
    assert_eq!(records_of(&upper), [data_mapping(16, 16, 8)]);

    // Blocks that the upper has: written where they are, no record, no new mapping.
    let second = pattern(4096, 8);
    assert_eq!(file.write_at(12288, &second).await.unwrap(), 4096);
    shadow[12288..16384].copy_from_slice(&second);
    assert_eq!(data_len(&upper), BLOCK + 8192);
    assert_eq!(data_at(&upper, BLOCK + 4096, 4096), second);
    assert_eq!(index_len(&upper), BLOCK + 2 * RECORD);
    assert_eq!(upper_mappings(&file).await, [data_mapping(16, 16, 8)]);

    // New blocks, old blocks and new blocks in one write: the old ones in place, the new
    // ones appended in the order of their offsets, two records in one write of the index.
    let third = pattern(16384, 9);
    assert_eq!(file.write_at(4096, &third).await.unwrap(), 16384);
    shadow[4096..20480].copy_from_slice(&third);
    assert_eq!(data_len(&upper), BLOCK + 16384);
    assert_eq!(data_at(&upper, BLOCK, 8192), &third[4096..12288]);
    assert_eq!(data_at(&upper, BLOCK + 8192, 4096), &third[..4096]);
    assert_eq!(data_at(&upper, BLOCK + 12288, 4096), &third[12288..]);
    let records = [
        data_mapping(16, 16, 8),
        data_mapping(8, 8, 24),
        data_mapping(32, 8, 32),
    ];
    assert_eq!(records_of(&upper), records);
    assert_eq!(
        upper_mappings(&file).await,
        [
            data_mapping(8, 8, 24),
            data_mapping(16, 16, 8),
            data_mapping(32, 8, 32)
        ]
    );
    assert_eq!(file.read_at(0, 65536).await.unwrap(), &shadow[..]);
    drop(file);

    let file = upper.open(vec![]).await.unwrap();
    assert_eq!(file.read_at(0, 65536).await.unwrap(), &shadow[..]);
}

#[tokio::test]
async fn a_hybrid_write_takes_the_place_of_a_zeroed_mapping_that_has_one() {
    let upper = Upper::created(RwLayout::HybridLogStructured, MIB).await;
    // Sectors 0 to 8 are zeroed and keep the block after the header; sectors 16 to 24
    // are zeroed and keep no place.
    let stale = [0xee_u8; 4096];
    let data_file = fs::OpenOptions::new()
        .write(true)
        .open(upper.data_path())
        .unwrap();
    data_file.write_all_at(&stale, BLOCK).unwrap();
    upper.write_records(&[
        SegmentMapping::new(0, 8, 8, true, 0),
        SegmentMapping::new(16, 8, NO_PHYSICAL_OFFSET, true, 0),
    ]);
    let file = upper.open(vec![]).await.unwrap();
    assert_eq!(file.read_at(0, 12288).await.unwrap(), &[0u8; 12288][..]);

    // Over the mapping with a place: the bytes go to that place and a record makes it data.
    let first = pattern(4096, 10);
    assert_eq!(file.write_at(0, &first).await.unwrap(), 4096);
    assert_eq!(data_len(&upper), BLOCK + 4096);
    assert_eq!(data_at(&upper, BLOCK, 4096), first);
    assert_eq!(stored_records(&upper).get(2), Some(&data_mapping(0, 8, 8)));
    assert_eq!(index_len(&upper), BLOCK + 3 * RECORD);

    // Over the mapping without a place: the bytes are appended.
    let second = pattern(4096, 11);
    assert_eq!(file.write_at(8192, &second).await.unwrap(), 4096);
    assert_eq!(data_len(&upper), BLOCK + 8192);
    assert_eq!(data_at(&upper, BLOCK + 4096, 4096), second);
    assert_eq!(
        stored_records(&upper).get(3),
        Some(&data_mapping(16, 8, 16))
    );

    assert_eq!(
        upper_mappings(&file).await,
        [data_mapping(0, 8, 8), data_mapping(16, 8, 16)]
    );
    assert_eq!(file.read_at(0, 4096).await.unwrap(), &first[..]);
    assert_eq!(file.read_at(4096, 4096).await.unwrap(), &[0u8; 4096][..]);
    assert_eq!(file.read_at(8192, 4096).await.unwrap(), &second[..]);
}

#[tokio::test]
async fn a_hybrid_write_over_a_zeroed_mapping_that_is_not_the_first_keeps_its_offset() {
    let upper = Upper::created(RwLayout::HybridLogStructured, MIB).await;
    let data_file = fs::OpenOptions::new()
        .write(true)
        .open(upper.data_path())
        .unwrap();
    data_file.write_all_at(&[0xee; 4096], BLOCK).unwrap();
    upper.write_records(&[SegmentMapping::new(8, 8, 8, true, 0)]);
    let file = upper.open(vec![]).await.unwrap();

    let data = pattern(4096, 13);
    assert_eq!(file.write_at(4096, &data).await.unwrap(), 4096);
    assert_eq!(upper_mappings(&file).await, [data_mapping(8, 8, 8)]);
    assert_eq!(stored_records(&upper).get(1), Some(&data_mapping(8, 8, 8)));
    assert_eq!(file.read_at(0, 4096).await.unwrap(), &[0u8; 4096][..]);
    assert_eq!(file.read_at(4096, 4096).await.unwrap(), &data[..]);
}

#[tokio::test]
async fn a_write_gives_its_mapping_the_tag_of_the_upper_layer_and_its_record_tag_0() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, MIB).await;
        let lower = tempfile::tempdir().unwrap();
        let lowers: Vec<Arc<dyn VirtualFile>> = vec![
            Arc::new(LocalFile::new(lower.path().join("a")).unwrap()),
            Arc::new(LocalFile::new(lower.path().join("b")).unwrap()),
        ];
        let file = upper.open(lowers).await.unwrap();
        assert_eq!(file.lower_count(), 2);

        let data = pattern(4096, 12);
        file.write_at(4096, &data).await.unwrap();
        let moffset = if layout == RwLayout::Sparse { 16 } else { 8 };
        assert_eq!(
            upper_mappings(&file).await,
            [SegmentMapping::new(8, 8, moffset, false, 2)]
        );
        assert_eq!(records_of(&upper), [data_mapping(8, 8, moffset)]);
        assert_eq!(file.read_at(4096, 4096).await.unwrap(), &data[..]);
    }
}

// ---------------------------------------------------------------------------
// what a write refuses
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_write_above_the_largest_io_size_is_cut_into_mappings_that_fit_a_record() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, 16 * MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        // One block more than the bound is refused, so no piece of a write is above it.
        let err = refused(file.set_max_io_size(LARGEST_IO_SIZE + 4096));
        assert_message(
            &err,
            "size 8388608 is above 8384512, the largest size of one I/O",
        );
        file.set_max_io_size(LARGEST_IO_SIZE).unwrap();

        // The bound and one block: 16384 sectors, one more than a mapping holds.
        let data = pattern(LARGEST_IO_SIZE + 4096, 13);
        assert_eq!(file.write_at(BLOCK, &data).await.unwrap(), data.len());

        let mappings = upper_mappings(&file).await;
        let lengths: Vec<u32> = mappings.iter().map(SegmentMapping::length).collect();
        assert_eq!(lengths, [16376, 8], "{layout:?}");
        assert!(lengths.iter().all(|length| *length <= Segment::MAX_LENGTH));
        assert_eq!(records_of(&upper).len(), 2);
        assert!(file.read_at(BLOCK, data.len()).await.unwrap() == data);
        drop(file);

        let file = upper.open(vec![]).await.unwrap();
        assert_eq!(upper_mappings(&file).await, mappings);
        assert!(file.read_at(BLOCK, data.len()).await.unwrap() == data);
    }
}

#[tokio::test]
async fn a_write_that_starts_or_ends_past_the_virtual_size_is_refused_and_changes_nothing() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        // A write that ends at the virtual size is taken.
        let last = pattern(1024, 14);
        assert_eq!(file.write_at(MIB - 1024, &last).await.unwrap(), 1024);
        let before = state_of(&upper, &file).await;
        assert_eq!(before.upper_len, 1);

        let cases: [(u64, usize); 5] = [
            // Ends one sector past the virtual size.
            (MIB - 512, 1024),
            // Starts at the virtual size.
            (MIB, 512),
            // Starts past the virtual size.
            (MIB + 4096, 4096),
            // Starts at 0 and ends one sector past the virtual size.
            (0, MIB as usize + 512),
            // The sum of the offset and the length is past `u64::MAX`.
            (u64::MAX - 511, 1024),
        ];
        for (offset, len) in cases {
            let err = refused(file.write_at(offset, &vec![0x5a; len]).await);
            assert_message(
                &err,
                &format!(
                    "write of {len} bytes at offset {offset} ends past the virtual size 1048576"
                ),
            );
            assert!(
                state_of(&upper, &file).await == before,
                "{layout:?}: the refused write of {len} bytes at {offset} changed the upper"
            );
        }
        assert_eq!(file.read_at(MIB - 1024, 1024).await.unwrap(), &last[..]);
    }
}

#[tokio::test]
async fn a_write_past_the_largest_offset_of_a_mapping_is_refused_and_changes_nothing() {
    // A record holds an offset below 2^50 sectors. The virtual size is a number in the
    // header: the data file of a log or a hybrid upper holds only what was written.
    const END: u64 = 1 << 59;
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let upper = Upper::created(layout, 1 << 60).await;
        let file = upper.open(vec![]).await.unwrap();
        // The last sector that a record can name is taken.
        let last = pattern(512, 15);
        assert_eq!(file.write_at(END - 512, &last).await.unwrap(), 512);
        let mapping = data_mapping((1 << 50) - 1, 1, 8);
        assert_eq!(upper_mappings(&file).await, [mapping]);
        assert_eq!(records_of(&upper), [mapping]);
        let before = state_of(&upper, &file).await;

        for (offset, len) in [(END, 512_usize), (END - 512, 1024), (END + 8192, 4096)] {
            let err = refused(file.write_at(offset, &vec![0x5a; len]).await);
            assert_message(
                &err,
                &format!(
                    "write of {len} bytes at offset {offset} ends past the largest offset of a mapping"
                ),
            );
            assert!(
                state_of(&upper, &file).await == before,
                "{layout:?}: the refused write of {len} bytes at {offset} changed the upper"
            );
        }
        assert_eq!(file.read_at(END - 512, 512).await.unwrap(), &last[..]);
        drop(file);

        let file = upper.open(vec![]).await.unwrap();
        assert_eq!(file.read_at(END - 512, 512).await.unwrap(), &last[..]);
    }
}

#[tokio::test]
async fn a_write_refuses_an_offset_or_a_length_that_is_not_a_multiple_of_512() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        let before = state_of(&upper, &file).await;

        let err = refused(file.write_at(1, &[0u8; 512]).await);
        assert_message(
            &err,
            "IO must be aligned to 512 bytes (offset: 1, len: 512)",
        );
        let err = refused(file.write_at(512, &[0u8; 513]).await);
        assert_message(
            &err,
            "IO must be aligned to 512 bytes (offset: 512, len: 513)",
        );
        // A write of no bytes is taken before its offset is looked at.
        assert_eq!(file.write_at(1, &[]).await.unwrap(), 0);
        assert_eq!(file.write_at(2 * MIB, &[]).await.unwrap(), 0);
        assert!(state_of(&upper, &file).await == before, "{layout:?}");
    }
}

/// An upper with one written block and `tail` bytes after it, as a write that was cut
/// off leaves them.
async fn torn(tail: usize) -> Upper {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    file.write_at(0, &pattern(4096, 39)).await.unwrap();
    drop(file);
    let mut data = fs::OpenOptions::new()
        .append(true)
        .open(upper.data_path())
        .unwrap();
    data.write_all(&vec![0x77; tail]).unwrap();
    upper
}

#[tokio::test]
async fn a_log_write_takes_a_data_file_whose_length_is_not_a_multiple_of_512() {
    for tail in [1, 511, 513, 4095] {
        let upper = torn(tail).await;
        let before = fs::read(upper.data_path()).unwrap();
        assert_eq!(before.len(), 8192 + tail);
        let file = upper.open(vec![]).await.unwrap();
        // The open cuts nothing and adds nothing.
        assert!(fs::read(upper.data_path()).unwrap() == before, "{tail}");
        file.write_at(4096, &pattern(4096, 40)).await.unwrap();
        drop(file);

        let place = before.len().next_multiple_of(512);
        let data = fs::read(upper.data_path()).unwrap();
        assert!(data.starts_with(&before), "{tail}");
        assert!(data[before.len()..place].iter().all(|byte| *byte == 0));
        assert_eq!(data.len(), place + 4096, "{tail}");
        let last = records_of(&upper).pop().unwrap();
        assert_eq!(last.moffset, place as u64 / 512, "{tail}");

        let file = upper.open(vec![]).await.unwrap();
        let read = file.read_at(0, 8192).await.unwrap();
        assert!(read[..4096] == pattern(4096, 39), "{tail}");
        assert!(read[4096..] == pattern(4096, 40), "{tail}");
    }
}

#[tokio::test]
async fn a_whole_sector_with_no_record_is_never_read_and_the_next_write_goes_after_it() {
    let upper = torn(512).await;
    let before = fs::read(upper.data_path()).unwrap();
    let file = upper.open(vec![]).await.unwrap();
    file.write_at(4096, &pattern(4096, 40)).await.unwrap();
    drop(file);

    let data = fs::read(upper.data_path()).unwrap();
    assert!(data.starts_with(&before));
    assert_eq!(data.len(), before.len() + 4096);
    let last = records_of(&upper).pop().unwrap();
    assert_eq!(last.moffset, before.len() as u64 / 512);
    let file = upper.open(vec![]).await.unwrap();
    let mut image = vec![0; MIB as usize];
    image[..4096].copy_from_slice(&pattern(4096, 39));
    image[4096..8192].copy_from_slice(&pattern(4096, 40));
    assert!(file.read_at(0, image.len()).await.unwrap() == image);
}

#[tokio::test]
async fn a_torn_log_upper_is_sealed_with_every_block_and_no_digest() {
    for tail in [1, 511, 513, 4095] {
        for write in [false, true] {
            let upper = torn(tail).await;
            let file = upper.open(vec![]).await.unwrap();
            let mut image = pattern(4096, 39);
            image.resize(8192, 0);
            if write {
                file.write_at(4096, &pattern(4096, 40)).await.unwrap();
                image[4096..].copy_from_slice(&pattern(4096, 40));
            }
            assert!(file.close_seal().await.unwrap().is_none(), "{tail} {write}");
            drop(file);
            let sealed = open_file_ro(upper.data.clone()).await.unwrap();
            assert!(
                sealed.read_at(0, 8192).await.unwrap() == image,
                "{tail} {write}"
            );
        }
    }
}

#[tokio::test]
async fn open_refuses_a_record_that_ends_in_the_gap_after_a_torn_tail() {
    for tail in [1usize, 511, 513, 4095] {
        let upper = torn(tail).await;
        // The second record ends at the next sector past the end of the file.
        let sectors = u32::try_from(tail.div_ceil(512)).unwrap();
        upper.write_records(&[data_mapping(0, 8, 8), data_mapping(8, sectors, 16)]);
        let size = 8192 + tail;
        assert_message(
            &refused(upper.open(vec![]).await),
            &format!(
                "the index file has a mapping that ends past the data file: {sectors} \
                 sectors at sector 16 of a file of {size} bytes"
            ),
        );
    }
}

/// A file that says it is as large as a size can be.
struct Endless(Arc<LocalFile>);

#[async_trait]
impl VirtualFile for Endless {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        // Past the header the file is a hole: the open reads its last block.
        if offset == 0 {
            self.0.read_at(offset, len).await
        } else {
            Ok(Bytes::from(vec![0u8; len]))
        }
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.0.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        Ok(u64::MAX)
    }
}

#[tokio::test]
async fn open_refuses_a_data_file_size_that_has_no_next_sector() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let data = Arc::new(Endless(upper.data.clone()));
    // A part of a record, which an open that succeeds cuts off.
    upper.index.write_at(4096 + 16, &[0xa5; 9]).await.unwrap();
    let opened = LSMTFile::open(data, Some(upper.index.clone()), None, vec![]).await;
    assert_message(
        &refused(opened),
        "the data file size does not round up to a sector",
    );
    assert_eq!(upper.index.size().await.unwrap(), 4096 + 16 + 9);
}

#[tokio::test]
async fn truncate_and_discard_of_the_file_are_not_supported_yet() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        file.write_at(0, &pattern(4096, 16)).await.unwrap();
        let before = state_of(&upper, &file).await;

        assert_message(
            &refused(file.truncate(MIB).await),
            "truncate is not supported",
        );
        assert_message(
            &refused(file.discard(0, 4096).await),
            "discard is not supported",
        );
        assert!(state_of(&upper, &file).await == before, "{layout:?}");
        assert_eq!(file.size().await.unwrap(), MIB);
    }
}

// ---------------------------------------------------------------------------
// the group-commit buffer of the index
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_group_commit_size_above_0_is_refused() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        for size in [1, RECORD as usize, 3 * RECORD as usize, usize::MAX] {
            let text = format!(
                "index group commit size {size} is not 0: with a size above 0 a write \
                 returns before its record is in the index file"
            );
            assert_message(&refused(file.set_index_group_commit(size)), &text);
            assert_eq!(file.get_index_group_commit_size(), 0, "{layout:?}");
        }
        file.set_index_group_commit(0).unwrap();
        file.write_at(0, &pattern(4096, 17)).await.unwrap();
        assert_eq!(index_len(&upper), BLOCK + 2 * RECORD, "{layout:?}");
    }
}

// ---------------------------------------------------------------------------
// preallocation and writeback of a hybrid upper
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_hybrid_upper_with_a_chunk_size_preallocates_and_appends_at_4096_byte_borders() {
    let upper = Upper::created(RwLayout::HybridLogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    file.set_prealloc_chunk_size(65536);

    // 512 bytes: appended where the data ends, and one chunk is preallocated after it.
    let small = pattern(512, 18);
    file.write_at(0, &small).await.unwrap();
    assert_eq!(data_len(&upper), BLOCK + 65536);
    assert_eq!(data_at(&upper, BLOCK, 512), small);

    // 512 bytes again: appended where the data ends, at byte 4608, which is no border
    // of 4096 bytes.
    let next = pattern(512, 27);
    file.write_at(512, &next).await.unwrap();
    assert_eq!(data_at(&upper, BLOCK + 512, 512), next);
    // 4096 bytes: appended at the next border of 4096 bytes, not at byte 5120.
    let block = pattern(4096, 19);
    file.write_at(4096, &block).await.unwrap();
    assert_eq!(data_at(&upper, 2 * BLOCK, 4096), block);
    // 512 bytes again: appended where the data ends.
    file.write_at(65536, &small).await.unwrap();
    assert_eq!(data_at(&upper, 3 * BLOCK, 512), small);
    let mappings = [
        data_mapping(0, 1, 8),
        data_mapping(1, 1, 9),
        data_mapping(8, 8, 16),
        data_mapping(128, 1, 24),
    ];
    assert_eq!(upper_mappings(&file).await, mappings);
    assert_eq!(records_of(&upper), mappings);
    // All of it was inside the chunk.
    assert_eq!(data_len(&upper), BLOCK + 65536);
    drop(file);

    // After a reopen the data ends at its last mapping, not at the end of the file.
    let file = upper.open(vec![]).await.unwrap();
    file.write_at(131072, &small).await.unwrap();
    assert_eq!(
        upper_mappings(&file).await.last(),
        Some(&data_mapping(256, 1, 25))
    );
    assert_eq!(data_at(&upper, 3 * BLOCK + 512, 512), small);
    assert_eq!(data_len(&upper), BLOCK + 65536);
    assert_eq!(file.read_at(4096, 4096).await.unwrap(), &block[..]);
}

/// What a `Probe` answers to `preallocate` and to `start_writeback`.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Answer {
    Done,
    NotSupported,
    Failed,
}

/// A file in memory that keeps its first block, the first sync mark and its size, not the other bytes that it
/// is given. It lists the calls of `preallocate` and of `start_writeback`.
struct Probe {
    first_block: Mutex<Vec<u8>>,
    size: AtomicU64,
    answer: Answer,
    preallocations: Mutex<Vec<(u64, u64)>>,
    writebacks: Mutex<Vec<(u64, u64)>>,
}

impl Probe {
    fn new(answer: Answer) -> Arc<Self> {
        Arc::new(Self {
            first_block: Mutex::new(Vec::new()),
            size: AtomicU64::new(0),
            answer,
            preallocations: Mutex::new(Vec::new()),
            writebacks: Mutex::new(Vec::new()),
        })
    }

    fn answer(&self) -> Result<bool> {
        match self.answer {
            Answer::Done => Ok(true),
            Answer::NotSupported => Ok(false),
            Answer::Failed => bail!("the probe fails this call"),
        }
    }

    /// A hybrid upper on two probes, and the probe of its data file.
    async fn hybrid(answer: Answer, virtual_size: u64) -> (Arc<Self>, LSMTFile) {
        let data = Self::new(answer);
        let mut info = LayerInfo::new(data.clone(), Some(Self::new(answer)), virtual_size);
        info.rw_layout = RwLayout::HybridLogStructured;
        let file = create_file_rw(info).await.unwrap();
        (data, file)
    }

    /// The same, opened again after `create_file_rw` made it.
    async fn hybrid_opened(answer: Answer, virtual_size: u64) -> (Arc<Self>, LSMTFile) {
        let data = Self::new(answer);
        let index = Self::new(answer);
        let mut info = LayerInfo::new(data.clone(), Some(index.clone()), virtual_size);
        info.rw_layout = RwLayout::HybridLogStructured;
        drop(create_file_rw(info).await.unwrap());
        let file = LSMTFile::open(data.clone(), Some(index), None, vec![])
            .await
            .unwrap();
        assert_eq!(file.file_type(), LSMTFileType::HybridReadWrite);
        (data, file)
    }
}

#[async_trait]
impl VirtualFile for Probe {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let block = self.first_block.lock().unwrap();
        let start = usize::try_from(offset).unwrap().min(block.len());
        let end = start.saturating_add(len).min(block.len());
        Ok(Bytes::copy_from_slice(&block[start..end]))
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        if offset == 0 {
            *self.first_block.lock().unwrap() = data.to_vec();
        }
        // The mark of no record that a create writes to the index, which an open reads.
        if offset == BLOCK && data.len() as u64 == RECORD {
            let mut kept = self.first_block.lock().unwrap();
            kept.resize(BLOCK as usize, 0);
            kept.extend_from_slice(data);
        }
        self.size
            .fetch_max(offset + data.len() as u64, Ordering::AcqRel);
        Ok(data.len())
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.size.load(Ordering::Acquire))
    }

    async fn preallocate(&self, offset: u64, len: u64) -> Result<bool> {
        self.preallocations.lock().unwrap().push((offset, len));
        self.answer()
    }

    async fn start_writeback(&self, offset: u64, len: u64) -> Result<bool> {
        self.writebacks.lock().unwrap().push((offset, len));
        self.answer()
    }
}

#[tokio::test]
async fn a_hybrid_write_keeps_on_after_a_preallocation_that_fails_or_is_not_supported() {
    for answer in [Answer::Done, Answer::NotSupported, Answer::Failed] {
        let (data, file) = Probe::hybrid(answer, MIB).await;
        file.set_prealloc_chunk_size(65536);

        assert_eq!(file.write_at(0, &[1u8; 4096]).await.unwrap(), 4096);
        assert_eq!(*data.preallocations.lock().unwrap(), [(BLOCK, 65536)]);
        assert_eq!(file.write_at(4096, &[2u8; 4096]).await.unwrap(), 4096);
        let calls = data.preallocations.lock().unwrap().clone();
        match answer {
            // The chunk is there: the second write is inside it.
            Answer::Done => {
                assert_eq!(calls, [(BLOCK, 65536)]);
                assert_eq!(file.get_prealloc_chunk_size(), 65536);
            }
            // The file cannot preallocate: the chunk size goes to 0 and no call follows.
            Answer::NotSupported => {
                assert_eq!(calls, [(BLOCK, 65536)]);
                assert_eq!(file.get_prealloc_chunk_size(), 0);
            }
            // The call failed: the write goes on and the next write tries again.
            Answer::Failed => {
                assert_eq!(calls, [(BLOCK, 65536), (BLOCK, 65536)]);
                assert_eq!(file.get_prealloc_chunk_size(), 65536);
            }
        }
        assert_eq!(
            upper_mappings(&file).await,
            [data_mapping(0, 8, 8), data_mapping(8, 8, 16)]
        );
        // With a chunk size no writeback is started.
        assert!(data.writebacks.lock().unwrap().is_empty());
    }
}

/// Lets the task of a writeback run: it is on the runtime of the test, which has one thread.
async fn let_the_writeback_run() {
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn a_hybrid_upper_starts_writeback_16_mib_at_a_time_32_mib_behind_its_end() {
    const PIECE: usize = 4 * 1024 * 1024;
    let piece = vec![0x3c_u8; PIECE];
    for (answer, opened) in [
        (Answer::Done, false),
        (Answer::NotSupported, false),
        (Answer::Failed, false),
        (Answer::Done, true),
    ] {
        let (data, file) = if opened {
            Probe::hybrid_opened(answer, 128 * MIB).await
        } else {
            Probe::hybrid(answer, 128 * MIB).await
        };
        // Eleven pieces: the data ends at 44 MiB after the header, less than 32 MiB and
        // 16 MiB after the start.
        for n in 0..11_u64 {
            file.write_at(n * PIECE as u64, &piece).await.unwrap();
            let_the_writeback_run().await;
        }
        assert!(data.writebacks.lock().unwrap().is_empty(), "{answer:?}");

        // The twelfth piece: 48 MiB of data, so the first 16 MiB after the header go out.
        file.write_at(11 * PIECE as u64, &piece).await.unwrap();
        let_the_writeback_run().await;
        assert_eq!(*data.writebacks.lock().unwrap(), [(BLOCK, 16 * MIB)]);

        // Four more pieces: the next 16 MiB go out if the first call was done; a file
        // that cannot start writeback, or that failed, is not asked again.
        for n in 12..16_u64 {
            file.write_at(n * PIECE as u64, &piece).await.unwrap();
            let_the_writeback_run().await;
        }
        let calls = data.writebacks.lock().unwrap().clone();
        if answer == Answer::Done {
            assert_eq!(calls, [(BLOCK, 16 * MIB), (BLOCK + 16 * MIB, 16 * MIB)]);
        } else {
            assert_eq!(calls, [(BLOCK, 16 * MIB)], "{answer:?}");
        }
        assert!(data.preallocations.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_hybrid_upper_with_a_chunk_size_starts_no_writeback() {
    const PIECE: usize = 4 * 1024 * 1024;
    let piece = vec![0x3c_u8; PIECE];
    let (data, file) = Probe::hybrid(Answer::Done, 128 * MIB).await;
    file.set_prealloc_chunk_size(16 * MIB);
    for n in 0..16_u64 {
        file.write_at(n * PIECE as u64, &piece).await.unwrap();
        let_the_writeback_run().await;
    }
    assert_eq!(data.size.load(Ordering::Acquire), BLOCK + 64 * MIB);
    assert_eq!(data.preallocations.lock().unwrap().len(), 4);
    assert!(data.writebacks.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_log_upper_starts_no_writeback() {
    const PIECE: usize = 4 * 1024 * 1024;
    let piece = vec![0x3c_u8; PIECE];
    let data = Probe::new(Answer::Done);
    let index: Arc<dyn VirtualFile> = Probe::new(Answer::Done);
    let file = LSMTFile::create(data.clone(), Some(index), 128 * MIB, false)
        .await
        .unwrap();
    for n in 0..16_u64 {
        file.write_at(n * PIECE as u64, &piece).await.unwrap();
        let_the_writeback_run().await;
    }
    assert_eq!(data.size.load(Ordering::Acquire), BLOCK + 64 * MIB);
    assert!(data.writebacks.lock().unwrap().is_empty());
}

// ---------------------------------------------------------------------------
// the digest of the bytes of a log upper
// ---------------------------------------------------------------------------

fn sha256_of(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

#[tokio::test]
async fn a_log_upper_feeds_its_digest_with_every_byte_that_it_appends() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    // A log upper that holds only its header starts the digest with the header block.
    let file = upper.open(vec![]).await.unwrap();
    let header = fs::read(upper.data_path()).unwrap();
    assert_eq!(header.len() as u64, BLOCK);
    assert_eq!(
        file.append_digest().await,
        Some((BLOCK, sha256_of(&header)))
    );

    file.set_max_io_size(4096).unwrap();
    file.write_at(8192, &pattern(8192, 20)).await.unwrap();
    file.write_at(0, &pattern(512, 21)).await.unwrap();
    let all = fs::read(upper.data_path()).unwrap();
    assert_eq!(all.len() as u64, BLOCK + 8192 + 512);
    assert_eq!(
        file.append_digest().await,
        Some((BLOCK + 8192 + 512, sha256_of(&all)))
    );
    drop(file);

    // An open of a log upper that holds data starts no digest.
    let file = upper.open(vec![]).await.unwrap();
    assert_eq!(file.append_digest().await, None);
    file.write_at(4096, &pattern(512, 22)).await.unwrap();
    assert_eq!(file.append_digest().await, None);
}

#[tokio::test]
async fn a_new_log_upper_has_a_digest_and_a_hybrid_or_a_sparse_upper_has_none() {
    for layout in LAYOUTS {
        let upper = Upper::new();
        let file = create_file_rw(upper.info(layout, MIB)).await.unwrap();
        let header = fs::read(upper.data_path()).unwrap();
        let header = &header[..BLOCK as usize];
        let digest = file.append_digest().await;
        if layout == RwLayout::LogStructured {
            assert_eq!(digest, Some((BLOCK, sha256_of(header))));
        } else {
            assert_eq!(digest, None, "{layout:?}");
            file.write_at(0, &pattern(4096, 23)).await.unwrap();
            assert_eq!(file.append_digest().await, None, "{layout:?}");
            drop(file);
            let file = upper.open(vec![]).await.unwrap();
            assert_eq!(file.append_digest().await, None, "{layout:?}");
        }
    }
}

// ---------------------------------------------------------------------------
// read
// ---------------------------------------------------------------------------

/// An upper of 64 KiB over one lower layer, and the bytes that a read of it must give.
/// The lower layer has data in sectors 0 to 16 and 64 to 80, and zeroed sectors 32 to 40.
struct Stack {
    upper: Upper,
    _lower_dir: tempfile::TempDir,
    file: LSMTFile,
    shadow: Vec<u8>,
}

impl Stack {
    const SIZE: u64 = 65536;

    async fn new(layout: RwLayout) -> Self {
        let upper = Upper::created(layout, Self::SIZE).await;
        let lower_dir = tempfile::tempdir().unwrap();
        let lower_bytes = pattern(16384, 24);
        fs::write(lower_dir.path().join("lower"), &lower_bytes).unwrap();
        let lower: Arc<dyn VirtualFile> =
            Arc::new(LocalFile::open_ro(lower_dir.path().join("lower")).unwrap());
        let lower_index = ReadOnlyIndex::new(vec![
            data_mapping(0, 16, 16),
            SegmentMapping::new(32, 8, NO_PHYSICAL_OFFSET, true, 0),
            data_mapping(64, 16, 0),
        ])
        .unwrap();
        let file = LSMTFile::open(
            upper.data.clone(),
            Some(upper.index.clone()),
            Some(Arc::new(lower_index)),
            vec![lower],
        )
        .await
        .unwrap();

        let mut shadow = vec![0u8; Self::SIZE as usize];
        let (second_half, first_half) = lower_bytes.split_at(8192);
        shadow[..8192].copy_from_slice(first_half);
        shadow[32768..40960].copy_from_slice(second_half);
        Self {
            upper,
            _lower_dir: lower_dir,
            file,
            shadow,
        }
    }

    async fn write(&mut self, offset: usize, len: usize, seed: usize) {
        let data = pattern(len, seed);
        assert_eq!(self.file.write_at(offset as u64, &data).await.unwrap(), len);
        self.shadow[offset..offset + len].copy_from_slice(&data);
    }

    async fn assert_read(&self, offset: usize, len: usize) {
        let got = self.file.read_at(offset as u64, len).await.unwrap();
        assert!(
            got == self.shadow[offset..offset + len],
            "{:?}: read of {len} bytes at {offset}",
            self.file.file_type()
        );
    }
}

#[tokio::test]
async fn a_read_gives_the_upper_bytes_the_lower_bytes_and_zeros_for_the_rest() {
    for layout in LAYOUTS {
        let mut stack = Stack::new(layout).await;
        // Nothing written: the lower layer and zeros.
        stack.assert_read(0, 65536).await;

        // Over the end of the first lower range and the hole after it.
        stack.write(4096, 8192, 25).await;
        // Inside the zeroed lower range, and inside the second lower range.
        stack.write(17408, 1024, 26).await;
        stack.write(34816, 2048, 27).await;
        // The last sector of the file.
        stack.write(65024, 512, 28).await;

        stack.assert_read(0, 65536).await;
        // A read that starts and ends inside mappings and holes.
        for (offset, len) in [
            (512, 512),
            (3584, 1024),
            (7680, 5120),
            (12288, 8192),
            (16896, 2048),
            (32256, 9216),
            (40960, 24576),
            (64512, 1024),
        ] {
            stack.assert_read(offset, len).await;
        }
        // In steps of 4096 bytes the bytes are the same.
        stack.file.set_max_io_size(4096).unwrap();
        stack.assert_read(0, 65536).await;
        stack.assert_read(2048, 61440).await;
        drop(stack.file);

        let file = LSMTFile::open(
            stack.upper.data.clone(),
            Some(stack.upper.index.clone()),
            None,
            vec![],
        )
        .await
        .unwrap();
        // Without the lower layer the upper bytes are there and the rest is zero.
        let alone = file.read_at(0, 65536).await.unwrap();
        assert_eq!(&alone[4096..12288], &stack.shadow[4096..12288]);
        assert_eq!(&alone[..4096], &[0u8; 4096][..]);
    }
}

#[tokio::test]
async fn a_read_ends_at_the_virtual_size() {
    for layout in LAYOUTS {
        let mut stack = Stack::new(layout).await;
        stack.write(61440, 4096, 29).await;
        let file = &stack.file;
        assert_eq!(file.size().await.unwrap(), 65536);

        // A read over the end gives the bytes before the end.
        let tail = file.read_at(61440, 8192).await.unwrap();
        assert_eq!(tail, &stack.shadow[61440..]);
        let tail = file.read_at(65024, 4096).await.unwrap();
        assert_eq!(tail, &stack.shadow[65024..]);
        // A read of whole sectors at the end or past it, or of no bytes, gives no
        // bytes.
        assert!(file.read_at(65536, 512).await.unwrap().is_empty());
        assert!(file.read_at(1 << 40, 512).await.unwrap().is_empty());
        assert!(file.read_at(u64::MAX - 511, 512).await.unwrap().is_empty());
        assert_message(
            &refused(file.read_at(u64::MAX, 512).await),
            "IO must be aligned to 512 bytes (offset: 18446744073709551615, len: 512)",
        );
        assert!(file.read_at(0, 0).await.unwrap().is_empty());
        assert!(file.read_at(1, 0).await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_read_refuses_an_offset_or_a_length_that_is_not_a_multiple_of_512() {
    for layout in LAYOUTS {
        let stack = Stack::new(layout).await;
        let err = refused(stack.file.read_at(1, 512).await);
        assert_message(
            &err,
            "IO must be aligned to 512 bytes (offset: 1, len: 512)",
        );
        let err = refused(stack.file.read_at(512, 100).await);
        assert_message(
            &err,
            "IO must be aligned to 512 bytes (offset: 512, len: 100)",
        );
    }
}

#[tokio::test]
async fn a_read_refuses_a_layer_that_is_shorter_than_its_mapping() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let lower_dir = tempfile::tempdir().unwrap();
    fs::write(lower_dir.path().join("lower"), pattern(4096, 30)).unwrap();
    let lower: Arc<dyn VirtualFile> =
        Arc::new(LocalFile::open_ro(lower_dir.path().join("lower")).unwrap());
    // Sixteen sectors of the lower layer, which holds eight.
    let lower_index = ReadOnlyIndex::new(vec![data_mapping(0, 16, 0)]).unwrap();
    let file = LSMTFile::open(
        upper.data.clone(),
        Some(upper.index.clone()),
        Some(Arc::new(lower_index)),
        vec![lower],
    )
    .await
    .unwrap();

    assert_eq!(file.read_at(0, 4096).await.unwrap(), &pattern(4096, 30)[..]);
    let err = refused(file.read_at(0, 8192).await);
    assert_message(&err, "unexpected EOF: still need 4096 byte(s)");
    // The sectors after the mapping are a hole.
    assert_eq!(file.read_at(8192, 4096).await.unwrap(), &[0u8; 4096][..]);
}

// ---------------------------------------------------------------------------
// the reads of the data file, and a read and a write of the same blocks
// ---------------------------------------------------------------------------

/// A file that lists its reads and can hold one of them until the test lets it go on.
pub(super) struct ReadWatch {
    inner: Arc<dyn VirtualFile>,
    reads: Mutex<Vec<(u64, usize)>>,
    pub(super) hold_the_next_read: AtomicBool,
    pub(super) held: Notify,
    pub(super) go_on: Notify,
}

impl ReadWatch {
    pub(super) fn new(inner: Arc<dyn VirtualFile>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            reads: Mutex::new(Vec::new()),
            hold_the_next_read: AtomicBool::new(false),
            held: Notify::new(),
            go_on: Notify::new(),
        })
    }

    async fn note(&self, offset: u64, len: usize) {
        self.reads.lock().unwrap().push((offset, len));
        if self.hold_the_next_read.swap(false, Ordering::AcqRel) {
            self.held.notify_one();
            self.go_on.notified().await;
        }
    }

    fn take_reads(&self) -> Vec<(u64, usize)> {
        std::mem::take(&mut *self.reads.lock().unwrap())
    }
}

#[async_trait]
impl VirtualFile for ReadWatch {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.note(offset, len).await;
        self.inner.read_at(offset, len).await
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.note(offset, dst.len()).await;
        self.inner.read_at_into(offset, dst).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }
}

/// An upper of `layout` whose data file is watched.
async fn watched(layout: RwLayout) -> (Upper, Arc<ReadWatch>, Arc<LSMTFile>) {
    let upper = Upper::new();
    let data = ReadWatch::new(upper.data.clone());
    let mut info = LayerInfo::new(data.clone(), Some(upper.index.clone()), MIB);
    info.rw_layout = layout;
    let file = Arc::new(create_file_rw(info).await.unwrap());
    (upper, data, file)
}

#[tokio::test]
async fn a_read_asks_the_data_file_for_at_most_max_io_size_bytes_at_a_time() {
    let (_upper, data, file) = watched(RwLayout::LogStructured).await;
    let bytes = pattern(12288, 31);
    file.write_at(0, &bytes).await.unwrap();
    assert_eq!(upper_mappings(&file).await, [data_mapping(0, 24, 8)]);
    data.take_reads();

    // One mapping and one piece: one read of the data file.
    assert_eq!(file.read_at(0, 12288).await.unwrap(), &bytes[..]);
    assert_eq!(data.take_reads(), [(BLOCK, 12288)]);

    // The same mapping in pieces of 4096 bytes.
    file.set_max_io_size(4096).unwrap();
    assert_eq!(file.read_at(0, 12288).await.unwrap(), &bytes[..]);
    assert_eq!(
        data.take_reads(),
        [(BLOCK, 4096), (BLOCK + 4096, 4096), (BLOCK + 8192, 4096)]
    );
}

#[tokio::test]
async fn an_in_place_write_of_a_hybrid_upper_waits_for_a_read_of_the_same_blocks() {
    let (upper, data, file) = watched(RwLayout::HybridLogStructured).await;
    let old = pattern(4096, 32);
    file.write_at(0, &old).await.unwrap();

    data.hold_the_next_read.store(true, Ordering::Release);
    let reader = file.clone();
    let read = tokio::spawn(async move { reader.read_at(0, 4096).await.unwrap() });
    data.held.notified().await;

    // The read is inside the data file. A write in place of its blocks waits for it.
    let new = pattern(4096, 33);
    let writer = file.clone();
    let bytes = new.clone();
    let waits = file.waits();
    let write = tokio::spawn(async move { writer.write_at(0, &bytes).await.unwrap() });
    until_waits(&file, waits, || write.is_finished()).await;
    assert!(
        !write.is_finished(),
        "the write ended while the read held its blocks"
    );
    assert_eq!(data_at(&upper, BLOCK, 4096), old);

    data.go_on.notify_one();
    assert_eq!(read.await.unwrap(), &old[..]);
    assert_eq!(write.await.unwrap(), 4096);
    assert_eq!(data_len(&upper), BLOCK + 4096);
    assert_eq!(data_at(&upper, BLOCK, 4096), new);
    assert_eq!(file.read_at(0, 4096).await.unwrap(), &new[..]);
}

// ---------------------------------------------------------------------------
// a sparse upper on a file that reports no holes
// ---------------------------------------------------------------------------

/// How a `MemoryFile` answers `seek_data` and `seek_hole`.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Seek {
    /// As a file system that keeps the extents of a file: the ranges that were written
    /// are data, and the rest is a hole.
    Extents,
    /// As a file system that keeps none, by the rule of `generic_file_llseek` of Linux:
    /// data starts at each offset of the file, and the only hole is the end of the file.
    WholeFile,
}

/// A file in memory that knows the ranges that were written to it.
struct MemoryFile {
    bytes: Mutex<Vec<u8>>,
    written: Mutex<Vec<(u64, u64)>>,
    seek: Seek,
}

impl MemoryFile {
    fn new(seek: Seek) -> Arc<Self> {
        Arc::new(Self {
            bytes: Mutex::new(Vec::new()),
            written: Mutex::new(Vec::new()),
            seek,
        })
    }

    fn len(&self) -> u64 {
        self.bytes.lock().unwrap().len() as u64
    }
}

#[async_trait]
impl VirtualFile for MemoryFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let bytes = self.bytes.lock().unwrap();
        let start = usize::try_from(offset).unwrap().min(bytes.len());
        let end = start.saturating_add(len).min(bytes.len());
        Ok(Bytes::copy_from_slice(&bytes[start..end]))
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        let mut bytes = self.bytes.lock().unwrap();
        let start = usize::try_from(offset).unwrap();
        let end = start + data.len();
        if bytes.len() < end {
            bytes.resize(end, 0);
        }
        bytes[start..end].copy_from_slice(data);
        self.written.lock().unwrap().push((offset, end as u64));
        Ok(data.len())
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.len())
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        let size = usize::try_from(size).unwrap();
        self.bytes.lock().unwrap().resize(size, 0);
        Ok(())
    }

    async fn seek_data(&self, offset: u64) -> Result<Option<u64>> {
        if offset >= self.len() {
            return Ok(None);
        }
        Ok(match self.seek {
            Seek::WholeFile => Some(offset),
            Seek::Extents => {
                let written = self.written.lock().unwrap();
                let after = written.iter().filter(|(_, end)| *end > offset);
                after.map(|(start, _)| (*start).max(offset)).min()
            }
        })
    }

    async fn seek_hole(&self, offset: u64) -> Result<Option<u64>> {
        let len = self.len();
        if offset >= len {
            return Ok(None);
        }
        Ok(match self.seek {
            Seek::WholeFile => Some(len),
            Seek::Extents => {
                let written = self.written.lock().unwrap();
                let mut hole = offset;
                while let Some((_, end)) = written
                    .iter()
                    .find(|(start, end)| *start <= hole && hole < *end)
                {
                    hole = *end;
                }
                Some(hole)
            }
        })
    }
}

/// A sparse upper without an index file takes its mappings from the extents of its data
/// file, so over a lower layer a file that reports no holes would hide all of it. Such an
/// upper takes no lower layer, whatever its file reports.
#[tokio::test]
async fn a_sparse_upper_without_an_index_file_refuses_a_lower_layer_on_each_kind_of_file() {
    const SIZE: usize = 65536;
    for seek in [Seek::WholeFile, Seek::Extents] {
        let lower: Arc<dyn VirtualFile> = MemoryFile::new(Seek::Extents);
        let lower_index = Arc::new(ReadOnlyIndex::new(vec![data_mapping(0, 128, 0)]).unwrap());
        let data = MemoryFile::new(seek);
        let mut info = LayerInfo::new(data.clone(), None, SIZE as u64);
        info.rw_layout = RwLayout::Sparse;
        drop(create_file_rw(info).await.unwrap());

        let opened = LSMTFile::open(data.clone(), None, Some(lower_index), vec![lower]).await;
        let err = refused(opened);
        assert!(
            err.to_string().contains("takes no lower layer"),
            "{seek:?}: {err}"
        );
        assert_eq!(data.len(), BLOCK + SIZE as u64);
    }
}

#[tokio::test]
async fn a_length_past_32_bits_of_sectors_needs_new_blocks() {
    let (_data, file) = Probe::hybrid(Answer::Done, 1 << 20).await;
    assert!(file.needs_new_blocks(0, 1 << 41).await.unwrap());
}
