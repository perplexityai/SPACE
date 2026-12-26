//! Tests of the read-write file for a write that comes again: the same write twice,
//! overwrites over a long list, and a write that was cut after its bytes and before its
//! record, and is then sent again. They hold what each layout does now.

use super::port_readwrite_open::{BLOCK, MIB, RECORD, Upper};
use super::port_readwrite_write::{
    LAYOUTS, data_at, data_len, data_mapping, index_len, pattern, records_of, upper_mappings,
};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{LSMTFile, RwLayout, create_file_rw};
use std::fs;

const SECTOR: usize = 512;

/// Takes the last record from the index file of `upper`. After a write of one record,
/// the two files are as they are when the write is cut after its bytes and before its
/// record.
fn cut_last_record(upper: &Upper) {
    let len = index_len(upper);
    let index = fs::OpenOptions::new()
        .write(true)
        .open(upper.index_path())
        .unwrap();
    index.set_len(len - RECORD).unwrap();
}

/// The offset in the data file where the next append of a hybrid upper goes.
async fn append_end(file: &LSMTFile) -> u64 {
    BLOCK + file.data_stat().await.unwrap().total_data_size
}

async fn assert_reads(file: &LSMTFile, offset: u64, expected: &[u8]) {
    let got = file.read_at(offset, expected.len()).await.unwrap();
    assert_eq!(got, expected, "read at {offset}");
}

/// An upper of `layout` that has `kept` at offset 0 and whose write of `cut` at
/// `offset` is cut before its record. The upper is closed.
async fn with_cut_write(layout: RwLayout, kept: &[u8], offset: u64, cut: &[u8]) -> Upper {
    let upper = Upper::created(layout, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    file.write_at(0, kept).await.unwrap();
    file.write_at(offset, cut).await.unwrap();
    drop(file);
    assert_eq!(index_len(&upper), BLOCK + 2 * RECORD);
    cut_last_record(&upper);
    upper
}

// ---------------------------------------------------------------------------
// the same write twice
// ---------------------------------------------------------------------------

/// Writes the same 8192 bytes at offset 8192 twice to a new upper of `layout`.
async fn written_twice(layout: RwLayout) -> (Upper, Vec<u8>) {
    let upper = Upper::created(layout, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    let data = pattern(8192, 40);
    for _ in 0..2 {
        assert_eq!(file.write_at(8192, &data).await.unwrap(), 8192);
        assert_reads(&file, 8192, &data).await;
    }
    (upper, data)
}

#[tokio::test]
async fn the_same_write_twice_appends_its_bytes_and_a_record_twice_in_a_log_upper() {
    let (upper, data) = written_twice(RwLayout::LogStructured).await;
    assert_eq!(data_len(&upper), BLOCK + 2 * 8192);
    assert_eq!(data_at(&upper, BLOCK, 8192), data);
    assert_eq!(data_at(&upper, BLOCK + 8192, 8192), data);
    assert_eq!(
        records_of(&upper),
        [data_mapping(16, 16, 8), data_mapping(16, 16, 24)]
    );
}

#[tokio::test]
async fn the_same_write_twice_goes_in_place_and_adds_no_record_in_a_hybrid_upper() {
    let (upper, data) = written_twice(RwLayout::HybridLogStructured).await;
    assert_eq!(data_len(&upper), BLOCK + 8192);
    assert_eq!(data_at(&upper, BLOCK, 8192), data);
    assert_eq!(records_of(&upper), [data_mapping(16, 16, 8)]);
}

#[tokio::test]
async fn the_same_write_twice_goes_to_the_same_place_and_adds_a_record_in_a_sparse_upper() {
    let (upper, data) = written_twice(RwLayout::Sparse).await;
    assert_eq!(data_len(&upper), BLOCK + MIB);
    assert_eq!(data_at(&upper, BLOCK + 8192, 8192), data);
    let record = data_mapping(16, 16, 24);
    assert_eq!(records_of(&upper), [record, record]);
}

// ---------------------------------------------------------------------------
// where the append end of a hybrid upper gets under overwrites
// ---------------------------------------------------------------------------

#[tokio::test]
async fn with_preallocation_off_overwrites_of_a_hybrid_upper_never_append_past_the_virtual_size() {
    const SECTORS: usize = 512;
    let virtual_size = (SECTORS * SECTOR) as u64;
    let upper = Upper::created(RwLayout::HybridLogStructured, virtual_size).await;
    let file = upper.open(vec![]).await.unwrap();
    assert_eq!(file.get_prealloc_chunk_size(), 0);

    let mut image = vec![0u8; SECTORS * SECTOR];
    let mut written = [false; SECTORS];
    let mut partly_new = 0;
    let mut state = 0x5eed_u64;
    for round in 0..300 {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let start = (state >> 40) as usize % SECTORS;
        let count = (1 + (state >> 20) as usize % 64).min(SECTORS - start);
        let range = start..start + count;
        if written[range.clone()].contains(&true) && written[range.clone()].contains(&false) {
            partly_new += 1;
        }
        written[range].fill(true);

        let data = pattern(count * SECTOR, round);
        file.write_at((start * SECTOR) as u64, &data).await.unwrap();
        image[start * SECTOR..(start + count) * SECTOR].copy_from_slice(&data);

        // Each sector is appended once, when it is first written.
        let new_sectors = written.iter().filter(|sector| **sector).count();
        let end = BLOCK + (new_sectors * SECTOR) as u64;
        assert_eq!(append_end(&file).await, end, "write {round}");
        assert_eq!(data_len(&upper), end, "write {round}");
        assert!(end <= BLOCK + virtual_size, "write {round}");
    }
    // The list has writes that are in place in one part and appended in another.
    assert!(partly_new >= 10, "{partly_new}");
    assert_reads(&file, 0, &image).await;

    // With every sector written the end is at the bound.
    let whole = pattern(SECTORS * SECTOR, 301);
    file.write_at(0, &whole).await.unwrap();
    assert_eq!(append_end(&file).await, BLOCK + virtual_size);
    assert_eq!(data_len(&upper), BLOCK + virtual_size);
    assert_reads(&file, 0, &whole).await;
}

#[tokio::test]
async fn with_preallocation_on_the_append_end_of_a_hybrid_upper_can_pass_the_virtual_size() {
    const VIRTUAL: u64 = 65536;
    const CHUNK: u64 = 65536;
    let upper = Upper::created(RwLayout::HybridLogStructured, VIRTUAL).await;
    let file = upper.open(vec![]).await.unwrap();
    file.set_prealloc_chunk_size(CHUNK);
    let image = pattern(VIRTUAL as usize, 41);
    let write = async |offset: usize, len: usize| {
        file.write_at(offset as u64, &image[offset..offset + len])
            .await
            .unwrap();
    };

    // In each 8192 bytes: 512 bytes, then 4096 bytes. The second starts at the next
    // border of 4096 bytes, so 3584 bytes before it are never used.
    for part in 0..8 {
        write(part * 8192, 512).await;
        write(part * 8192 + 4096, 4096).await;
    }
    let padding = 8 * 3584;
    assert_eq!(append_end(&file).await, BLOCK + 8 * (512 + 4096) + padding);
    // The rest of each part has 3584 bytes, no multiple of 4096: no padding.
    for part in 0..8 {
        write(part * 8192 + 512, 3584).await;
    }
    assert_eq!(padding, 28672);
    assert_eq!(append_end(&file).await, BLOCK + VIRTUAL + padding);
    assert_eq!(append_end(&file).await, 98304);
    // A preallocation that the file system refuses sets the size to 0.
    assert_eq!(file.get_prealloc_chunk_size(), CHUNK);
    assert!(data_len(&upper) >= 98304);
    assert_reads(&file, 0, &image).await;
}

// ---------------------------------------------------------------------------
// a write that was cut before its record, and is sent again
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_write_cut_before_its_record_is_appended_after_the_cut_bytes_in_a_log_upper() {
    let (kept, cut) = (pattern(4096, 42), pattern(4096, 43));
    let upper = with_cut_write(RwLayout::LogStructured, &kept, 8192, &cut).await;
    let file = upper.open(vec![]).await.unwrap();
    assert_reads(&file, 0, &kept).await;
    assert_reads(&file, 8192, &[0; 4096]).await;

    // The bytes of the cut write stay in the data file, and each write goes after them.
    for times in 1..=2 {
        file.write_at(8192, &cut).await.unwrap();
        assert_reads(&file, 8192, &cut).await;
        assert_eq!(data_len(&upper), BLOCK + (2 + times) * 4096);
        assert_eq!(index_len(&upper), BLOCK + (1 + times) * RECORD);
    }
    assert_eq!(records_of(&upper).last(), Some(&data_mapping(16, 8, 32)));
    assert_reads(&file, 0, &kept).await;
}

#[tokio::test]
async fn a_write_cut_before_its_record_is_appended_at_the_last_mapped_end_in_a_hybrid_upper() {
    let (kept, cut) = (pattern(4096, 44), pattern(4096, 45));
    let upper = with_cut_write(RwLayout::HybridLogStructured, &kept, 8192, &cut).await;
    assert_eq!(data_len(&upper), BLOCK + 8192);
    let file = upper.open(vec![]).await.unwrap();
    assert_eq!(append_end(&file).await, BLOCK + 4096);
    assert_reads(&file, 0, &kept).await;
    assert_reads(&file, 8192, &[0; 4096]).await;

    // The first write takes the place of the cut bytes; the second is in place.
    for _ in 0..2 {
        file.write_at(8192, &cut).await.unwrap();
        assert_reads(&file, 8192, &cut).await;
        assert_eq!(append_end(&file).await, BLOCK + 8192);
        assert_eq!(data_len(&upper), BLOCK + 8192);
        assert_eq!(
            records_of(&upper),
            [data_mapping(0, 8, 8), data_mapping(16, 8, 16)]
        );
    }
    assert_reads(&file, 0, &kept).await;
}

#[tokio::test]
async fn a_write_cut_before_its_record_reads_as_zeros_in_a_sparse_upper_until_sent_again() {
    let (kept, cut) = (pattern(4096, 46), pattern(4096, 47));
    let upper = with_cut_write(RwLayout::Sparse, &kept, 8192, &cut).await;
    // The bytes are in the data file, and no record names them.
    assert_eq!(data_at(&upper, BLOCK + 8192, 4096), cut);
    let file = upper.open(vec![]).await.unwrap();
    assert_reads(&file, 0, &kept).await;
    assert_reads(&file, 8192, &[0; 4096]).await;

    for times in 1..=2 {
        file.write_at(8192, &cut).await.unwrap();
        assert_reads(&file, 8192, &cut).await;
        assert_eq!(index_len(&upper), BLOCK + (1 + times) * RECORD);
    }
    assert_eq!(records_of(&upper).last(), Some(&data_mapping(16, 8, 24)));
    assert_reads(&file, 0, &kept).await;
}

#[tokio::test]
async fn a_cut_overwrite_is_not_seen_in_a_log_upper() {
    let (kept, cut) = (pattern(4096, 48), pattern(4096, 49));
    let upper = with_cut_write(RwLayout::LogStructured, &kept, 0, &cut).await;
    let file = upper.open(vec![]).await.unwrap();
    assert_reads(&file, 0, &kept).await;
    for _ in 0..2 {
        file.write_at(0, &cut).await.unwrap();
        assert_reads(&file, 0, &cut).await;
    }
}

#[tokio::test]
async fn a_cut_overwrite_is_seen_in_a_sparse_upper_because_it_went_in_place() {
    let (kept, cut) = (pattern(4096, 50), pattern(4096, 51));
    let upper = with_cut_write(RwLayout::Sparse, &kept, 0, &cut).await;
    let file = upper.open(vec![]).await.unwrap();
    // The record of the first write names the place that the cut write has written.
    assert_reads(&file, 0, &cut).await;
    for _ in 0..2 {
        file.write_at(0, &cut).await.unwrap();
        assert_reads(&file, 0, &cut).await;
    }
}

#[tokio::test]
async fn a_sparse_upper_without_an_index_file_sees_a_write_from_the_extents_of_its_data() {
    let upper = Upper::new();
    let file = LSMTFile::create(upper.data.clone(), None, MIB, true)
        .await
        .unwrap();
    let data = pattern(4096, 52);
    file.write_at(8192, &data).await.unwrap();
    drop(file);

    // There is no record to lose: the open takes the mappings from the data file.
    let file = LSMTFile::open(upper.data.clone(), None, None, vec![])
        .await
        .unwrap();
    assert_eq!(upper_mappings(&file).await, [data_mapping(16, 8, 24)]);
    assert_reads(&file, 8192, &data).await;
    for _ in 0..2 {
        file.write_at(8192, &data).await.unwrap();
        assert_reads(&file, 8192, &data).await;
    }
}

#[tokio::test]
async fn a_hybrid_write_cut_half_in_place_is_whole_when_sent_again() {
    let kept = pattern(4096, 53);
    // Four sectors that the upper has, and four that are new.
    let whole = pattern(4096, 54);
    let upper = with_cut_write(RwLayout::HybridLogStructured, &kept, 2048, &whole).await;
    let file = upper.open(vec![]).await.unwrap();
    // The part that went in place is there; the appended part is not.
    assert_reads(&file, 0, &kept[..2048]).await;
    assert_reads(&file, 2048, &whole[..2048]).await;
    assert_reads(&file, 4096, &[0; 2048]).await;
    assert_eq!(append_end(&file).await, BLOCK + 4096);

    file.write_at(2048, &whole).await.unwrap();
    assert_reads(&file, 2048, &whole).await;
    assert_reads(&file, 0, &kept[..2048]).await;
    assert_eq!(
        records_of(&upper),
        [data_mapping(0, 8, 8), data_mapping(8, 4, 16)]
    );
    assert_eq!(data_len(&upper), BLOCK + 6144);
}

// ---------------------------------------------------------------------------
// the record is in the index file when the write returns
// ---------------------------------------------------------------------------

#[tokio::test]
async fn after_a_write_its_records_are_in_the_index_file_of_a_new_and_of_an_opened_upper() {
    for layout in LAYOUTS {
        // A sparse upper has a byte at its offset after the header block.
        let at = |appended: u64, offset: u64| match layout {
            RwLayout::Sparse => offset + 8,
            _ => appended,
        };
        let upper = Upper::new();
        let file = create_file_rw(upper.info(layout, MIB)).await.unwrap();
        // Two pieces, so two records.
        file.set_max_io_size(4096).unwrap();
        file.write_at(8192, &pattern(8192, 55)).await.unwrap();
        let mut expected = vec![
            data_mapping(16, 8, at(8, 16)),
            data_mapping(24, 8, at(16, 24)),
        ];
        assert_eq!(records_of(&upper), expected, "new {layout:?}");
        drop(file);

        let file = upper.open(vec![]).await.unwrap();
        file.write_at(65536, &pattern(4096, 56)).await.unwrap();
        expected.push(data_mapping(128, 8, at(24, 128)));
        assert_eq!(records_of(&upper), expected, "opened {layout:?}");
    }
}
