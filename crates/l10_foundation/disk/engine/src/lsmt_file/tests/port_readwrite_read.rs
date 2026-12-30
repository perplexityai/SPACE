//! Tests of `data_stat`, `seek_data` and `read_at_into` of the read-write file, beyond the
//! upstream tests of `carried_readwrite.rs`. The files of 4 TiB hold a few blocks of data:
//! their size is a number in the header.

use super::port_readwrite_open::{BLOCK, MIB, Upper, assert_message, refused, until_waits};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::Result;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{DataStat, LSMTFile, RwLayout};
use crate::lsmt_index::format::NO_PHYSICAL_OFFSET;
use crate::lsmt_index::index::{ReadOnlyIndex, Segment, SegmentMapping};
use async_trait::async_trait;
use bytes::Bytes;
use std::fs;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::timeout;

const TIB: u64 = 1 << 40;

/// The first sector that one query of 32 bits does not reach from sector 0.
const QUERY_END: u64 = (1 << 32) - 1;

fn stat(total_data_size: u64, valid_data_size: u64) -> DataStat {
    DataStat {
        total_data_size,
        valid_data_size,
    }
}

// ---------------------------------------------------------------------------
// data_stat
// ---------------------------------------------------------------------------

/// A data file that, once armed, holds the answer of one `size` call after it has it.
struct HeldSize {
    inner: Arc<LocalFile>,
    armed: AtomicBool,
    reached: Notify,
    release: Notify,
}

#[async_trait]
impl VirtualFile for HeldSize {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        let size = self.inner.size().await;
        if self.armed.swap(false, Ordering::SeqCst) {
            self.reached.notify_one();
            self.release.notified().await;
        }
        size
    }
}

#[tokio::test]
async fn data_stat_counts_no_write_that_its_size_does_not_hold() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let data = Arc::new(HeldSize {
        inner: upper.data.clone(),
        armed: AtomicBool::new(false),
        reached: Notify::new(),
        release: Notify::new(),
    });
    let file = LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![])
        .await
        .unwrap();
    let file = Arc::new(file);
    file.write_at(0, &[1; 4096]).await.unwrap();
    // The limit of each step is for a failed test.
    let limit = Duration::from_secs(10);

    data.armed.store(true, Ordering::SeqCst);
    let mut held = pin!(file.data_stat());
    tokio::select! {
        _ = &mut held => panic!("data_stat did not ask for the size"),
        () = data.reached.notified() => {}
        () = tokio::time::sleep(limit) => panic!("data_stat neither ended nor asked for the size"),
    }
    // The write ends before the size is given only if it does not wait for `data_stat`.
    let waits = file.waits();
    let writer = file.clone();
    let write = tokio::spawn(async move { writer.write_at(4096, &[2; 4096]).await });
    until_waits(&file, waits, || write.is_finished()).await;
    data.release.notify_one();

    let held = timeout(limit, held).await.expect("data_stat did not end");
    assert_eq!(held.unwrap(), stat(4096, 4096));
    let written = timeout(limit, write).await.expect("the write did not end");
    written.unwrap().unwrap();
    assert_eq!(file.data_stat().await.unwrap(), stat(8192, 8192));
}

#[tokio::test]
async fn data_stat_of_a_log_upper_counts_each_appended_byte_and_each_mapped_sector_once() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    assert_eq!(file.data_stat().await.unwrap(), stat(0, 0));

    file.write_at(0, &[1; 8192]).await.unwrap();
    assert_eq!(file.data_stat().await.unwrap(), stat(8192, 8192));

    // A write over a block that has data appends again: the old bytes stay in the file
    // and no mapping names them.
    file.write_at(4096, &[2; 4096]).await.unwrap();
    file.write_at(65536, &[3; 512]).await.unwrap();
    assert_eq!(
        file.data_stat().await.unwrap(),
        stat(8192 + 4096 + 512, 8192 + 512)
    );
}

#[tokio::test]
async fn data_stat_of_a_sparse_upper_has_the_virtual_size_as_its_total() {
    let upper = Upper::created(RwLayout::Sparse, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    assert_eq!(file.data_stat().await.unwrap(), stat(MIB, 0));

    file.write_at(8192, &[1; 4096]).await.unwrap();
    file.write_at(8192, &[2; 512]).await.unwrap();
    assert_eq!(file.data_stat().await.unwrap(), stat(MIB, 4096));
}

#[tokio::test]
async fn data_stat_of_a_hybrid_upper_has_the_append_offset_as_its_total() {
    let upper = Upper::created(RwLayout::HybridLogStructured, MIB).await;
    // Two blocks after the header that no record names: `open` appends from the header.
    let data = fs::OpenOptions::new()
        .write(true)
        .open(upper.data_path())
        .unwrap();
    data.set_len(BLOCK + 8192).unwrap();
    let file = upper.open(vec![]).await.unwrap();
    assert_eq!(file.data_stat().await.unwrap(), stat(0, 0));

    file.write_at(0, &[1; 4096]).await.unwrap();
    assert_eq!(file.data_stat().await.unwrap(), stat(4096, 4096));
    // In place: nothing is appended.
    file.write_at(0, &[2; 4096]).await.unwrap();
    assert_eq!(file.data_stat().await.unwrap(), stat(4096, 4096));
    assert_eq!(fs::metadata(upper.data_path()).unwrap().len(), BLOCK + 8192);
}

#[tokio::test]
async fn data_stat_and_seek_data_leave_out_a_zeroed_mapping() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let data = fs::OpenOptions::new()
        .write(true)
        .open(upper.data_path())
        .unwrap();
    data.set_len(BLOCK + 8192).unwrap();
    upper.write_records(&[
        SegmentMapping::new(8, 8, 8, false, 0),
        SegmentMapping::new(32, 16, NO_PHYSICAL_OFFSET, true, 0),
        SegmentMapping::new(64, 1, 16, false, 0),
    ]);
    let file = upper.open(vec![]).await.unwrap();

    assert_eq!(file.data_stat().await.unwrap(), stat(8192, 9 * 512));
    let mut segments = Vec::new();
    assert_eq!(file.seek_data(0, MIB, &mut segments).await.unwrap(), 2);
    assert_eq!(segments, [Segment::new(8, 8), Segment::new(64, 1)]);
}

#[tokio::test]
async fn data_stat_and_seek_data_count_the_data_of_a_lower_layer() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let lower_dir = tempfile::tempdir().unwrap();
    fs::write(lower_dir.path().join("lower"), [5; 8192]).unwrap();
    let lower: Arc<dyn VirtualFile> =
        Arc::new(LocalFile::open_ro(lower_dir.path().join("lower")).unwrap());
    // The lower layer has data in sectors 0 to 16 and zeroed sectors 32 to 40.
    let lower_index = ReadOnlyIndex::new(vec![
        SegmentMapping::new(0, 16, 0, false, 0),
        SegmentMapping::new(32, 8, NO_PHYSICAL_OFFSET, true, 0),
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

    // The data file of the upper holds nothing, and the sectors of the lower layer are
    // valid data: the valid size can be above the total size.
    assert_eq!(file.data_stat().await.unwrap(), stat(0, 8192));
    let mut segments = Vec::new();
    assert_eq!(file.seek_data(0, MIB, &mut segments).await.unwrap(), 1);
    assert_eq!(segments, [Segment::new(0, 16)]);

    // A write over the second half of the lower data: each sector counts once.
    file.write_at(4096, &[6; 8192]).await.unwrap();
    assert_eq!(file.data_stat().await.unwrap(), stat(8192, 4096 + 8192));
    segments.clear();
    assert_eq!(file.seek_data(0, MIB, &mut segments).await.unwrap(), 2);
    assert_eq!(segments, [Segment::new(0, 8), Segment::new(8, 16)]);
}

#[tokio::test]
async fn data_stat_counts_the_data_of_a_file_of_more_than_2_tib() {
    let upper = Upper::created(RwLayout::LogStructured, 4 * TIB).await;
    let file = upper.open(vec![]).await.unwrap();

    // One block far past the sectors that a count of 32 bits holds.
    file.write_at(3 * TIB, &[1; 4096]).await.unwrap();
    assert_eq!(file.data_stat().await.unwrap(), stat(4096, 4096));

    // Two blocks whose mapping lies on both sides of the last sector of the first query.
    file.write_at(2 * TIB - 4096, &[2; 8192]).await.unwrap();
    assert_eq!(file.data_stat().await.unwrap(), stat(12288, 12288));
}

// ---------------------------------------------------------------------------
// seek_data
// ---------------------------------------------------------------------------

#[tokio::test]
async fn seek_data_gives_the_data_of_a_range_as_segments_cut_to_its_sectors() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    file.write_at(4096, &[1; 8192]).await.unwrap();
    file.write_at(65536, &[2; 512]).await.unwrap();

    let mut segments = Vec::new();
    assert_eq!(file.seek_data(0, MIB, &mut segments).await.unwrap(), 2);
    assert_eq!(segments, [Segment::new(8, 16), Segment::new(128, 1)]);

    // A mapping is cut to the range.
    segments.clear();
    assert_eq!(file.seek_data(8192, 16384, &mut segments).await.unwrap(), 1);
    assert_eq!(segments, [Segment::new(16, 8)]);

    // The start goes down and the end goes up to a sector.
    segments.clear();
    assert_eq!(file.seek_data(4097, 4098, &mut segments).await.unwrap(), 1);
    assert_eq!(segments, [Segment::new(8, 1)]);

    // A range without data, and a range that is empty or turned round.
    segments.clear();
    assert_eq!(file.seek_data(0, 4096, &mut segments).await.unwrap(), 0);
    assert_eq!(file.seek_data(4097, 4097, &mut segments).await.unwrap(), 0);
    assert_eq!(file.seek_data(8192, 4096, &mut segments).await.unwrap(), 0);
    assert!(segments.is_empty());
}

#[tokio::test]
async fn seek_data_adds_to_the_list_and_returns_the_length_of_the_whole_list() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    file.write_at(4096, &[1; 8192]).await.unwrap();

    let mut segments = vec![Segment::new(1, 1), Segment::new(2, 2)];
    assert_eq!(file.seek_data(0, MIB, &mut segments).await.unwrap(), 3);
    assert_eq!(
        segments,
        [Segment::new(1, 1), Segment::new(2, 2), Segment::new(8, 16)]
    );
    // A range past the end, and an empty range, add nothing and count the list.
    for (begin, end) in [(MIB, MIB + 4096), (8192, 4096)] {
        assert_eq!(file.seek_data(begin, end, &mut segments).await.unwrap(), 3);
    }
    assert_eq!(segments.len(), 3);
}

#[tokio::test]
async fn seek_data_gives_the_data_of_a_range_of_more_than_2_tib() {
    let upper = Upper::created(RwLayout::LogStructured, 4 * TIB).await;
    let file = upper.open(vec![]).await.unwrap();
    file.write_at(3 * TIB, &[1; 4096]).await.unwrap();
    file.write_at(2 * TIB - 4096, &[2; 8192]).await.unwrap();

    // The range is looked up in queries of at most `u32::MAX` sectors, so the mapping
    // that lies on both sides of the end of the first query comes as two segments.
    let mut segments = Vec::new();
    assert_eq!(file.seek_data(0, 4 * TIB, &mut segments).await.unwrap(), 3);
    assert_eq!(
        segments,
        [
            Segment::new(QUERY_END - 7, 7),
            Segment::new(QUERY_END, 9),
            Segment::new(3 * TIB / 512, 8),
        ]
    );

    // A range of less than 2 TiB that starts past it.
    segments.clear();
    let found = file.seek_data(3 * TIB, 3 * TIB + 512, &mut segments).await;
    assert_eq!(found.unwrap(), 1);
    assert_eq!(segments, [Segment::new(3 * TIB / 512, 1)]);
}

// ---------------------------------------------------------------------------
// read_at_into
// ---------------------------------------------------------------------------

#[tokio::test]
async fn read_at_into_fills_the_buffer_up_to_the_virtual_size_and_leaves_the_rest() {
    for layout in [
        RwLayout::LogStructured,
        RwLayout::HybridLogStructured,
        RwLayout::Sparse,
    ] {
        let upper = Upper::created(layout, 16384).await;
        let file = upper.open(vec![]).await.unwrap();
        file.write_at(8192, &[7; 4096]).await.unwrap();

        // The last block of the file has no data: it reads as zeros. The bytes of the
        // buffer past the virtual size are not written.
        let mut buffer = vec![0xEE; 16384];
        assert_eq!(file.read_at_into(8192, &mut buffer).await.unwrap(), 8192);
        assert_eq!(buffer[..4096], [7; 4096], "{layout:?}");
        assert_eq!(buffer[4096..8192], [0; 4096], "{layout:?}");
        assert_eq!(buffer[8192..], [0xEE; 8192], "{layout:?}");

        // At the virtual size and past it: no byte.
        let mut buffer = vec![0xEE; 512];
        assert_eq!(file.read_at_into(16384, &mut buffer).await.unwrap(), 0);
        assert_eq!(file.read_at_into(32768, &mut buffer).await.unwrap(), 0);
        assert_eq!(buffer, [0xEE; 512], "{layout:?}");
    }
}

/// The three blocks before the data have no mapping, and the read does not start at sector 0.
#[tokio::test]
async fn read_at_into_writes_zeros_over_the_buffer_for_a_hole_before_the_data() {
    for layout in [
        RwLayout::LogStructured,
        RwLayout::HybridLogStructured,
        RwLayout::Sparse,
    ] {
        let upper = Upper::created(layout, MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        file.write_at(16384, &[7; 4096]).await.unwrap();

        let mut buffer = vec![0xEE; 20480];
        assert_eq!(file.read_at_into(4096, &mut buffer).await.unwrap(), 20480);
        assert_eq!(buffer[..12288], [0; 12288], "{layout:?}");
        assert_eq!(buffer[12288..16384], [7; 4096], "{layout:?}");
        assert_eq!(buffer[16384..], [0; 4096], "{layout:?}");
    }
}

#[tokio::test]
async fn read_at_into_takes_an_empty_buffer_at_any_offset_and_refuses_a_read_off_a_sector() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();

    // The empty buffer returns before the check of the alignment.
    assert_eq!(file.read_at_into(1, &mut []).await.unwrap(), 0);

    let mut buffer = vec![0xEE; 512];
    let err = refused(file.read_at_into(1, &mut buffer).await);
    assert_message(
        &err,
        "IO must be aligned to 512 bytes (offset: 1, len: 512)",
    );
    let err = refused(file.read_at_into(512, &mut buffer[..100]).await);
    assert_message(
        &err,
        "IO must be aligned to 512 bytes (offset: 512, len: 100)",
    );
    assert_eq!(buffer, [0xEE; 512]);
}

// ---------------------------------------------------------------------------
// read_at
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_write_file_checks_the_length_asked_for_before_the_cut_to_the_size() {
    let upper = Upper::created(RwLayout::LogStructured, 512).await;
    let file = upper.open(vec![]).await.unwrap();
    file.write_at(0, &[7; 512]).await.unwrap();
    for (offset, len) in [(0, 513), (513, 512)] {
        let text = format!("IO must be aligned to 512 bytes (offset: {offset}, len: {len})");
        assert_message(&refused(file.read_at(offset, len).await), &text);
        let mut dst = vec![0; len];
        assert_message(&refused(file.read_at_into(offset, &mut dst).await), &text);
    }
    assert_eq!(file.read_at(0, 1024).await.unwrap(), &[7; 512][..]);
    let mut dst = [0; 1024];
    assert_eq!(file.read_at_into(0, &mut dst).await.unwrap(), 512);
    assert_eq!(dst[..512], [7; 512]);
    for offset in [0, 1] {
        assert!(file.read_at(offset, 0).await.unwrap().is_empty());
        assert_eq!(file.read_at_into(offset, &mut []).await.unwrap(), 0);
    }
}
