//! The read-only file and the write file over its lower layers plan the reads of a step
//! in one way (`read_plan.rs`): mappings that touch are one read, at most 8 reads are in
//! flight, and a read of the write file holds its blocks until every read has ended.

use super::port_readonly::{
    TrackingFile, file_of, fragmented, fragmented_content, pattern, sealed_bytes,
};
use super::port_readwrite_open::{MIB, Upper, refused, until_waits};
use super::port_readwrite_write::{LAYOUTS, ReadWatch};
use super::sealed::open_file_index;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{LSMTFile, RwLayout};
use crate::lsmt_index::index::{ReadOnlyIndex, SegmentMapping};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tempfile::TempDir;
use uuid::Uuid;

const BLOCK: usize = 4096;
const SECTOR: u64 = 512;

/// A new upper of `layout` and `size` bytes over one lower layer.
async fn over(
    layout: RwLayout,
    size: u64,
    index: ReadOnlyIndex,
    lower: Arc<dyn VirtualFile>,
) -> (Upper, LSMTFile) {
    let upper = Upper::created(layout, size).await;
    let file = LSMTFile::open(
        upper.data.clone(),
        Some(upper.index.clone()),
        Some(Arc::new(index)),
        vec![lower],
    )
    .await
    .unwrap();
    (upper, file)
}

#[tokio::test]
async fn mappings_that_touch_are_one_read_of_a_lower_layer() {
    let dir = TempDir::new().unwrap();
    let data = pattern(4 * 1024 * 1024);
    let size = data.len() as u64;
    let first = BLOCK as u64 / SECTOR;
    let records: Vec<SegmentMapping> = (0..size / SECTOR)
        .map(|sector| SegmentMapping::new(sector, 1, first + sector, false, 0))
        .collect();
    assert_eq!(records.len(), 8192);
    let bytes = sealed_bytes(size, &data, &records, Uuid::now_v7(), None);
    let lower = file_of(&dir, "touching", &bytes);

    for layout in LAYOUTS {
        let tracked = TrackingFile::new(lower.clone());
        let index = ReadOnlyIndex::new(records.clone()).unwrap();
        let (_upper, file) = over(layout, size, index, tracked.clone()).await;
        let mut got = vec![0xFF; data.len()];
        assert_eq!(file.read_at_into(0, &mut got).await.unwrap(), data.len());
        assert_eq!(got, data, "{layout:?}");
        assert_eq!(tracked.done.load(Ordering::SeqCst), 1, "{layout:?}");
    }
}

#[tokio::test]
async fn the_reads_of_a_fragmented_lower_layer_run_eight_at_a_time() {
    const BLOCKS: usize = 20;
    let dir = TempDir::new().unwrap();
    let lower = fragmented(&dir, BLOCKS);

    for layout in LAYOUTS {
        let tracked = TrackingFile::new(lower.clone());
        let index = open_file_index(lower.clone()).await.unwrap();
        let size = (BLOCKS * BLOCK) as u64;
        let (_upper, file) = over(layout, size, index, tracked.clone()).await;
        let got = file.read_at(0, BLOCKS * BLOCK).await.unwrap();
        assert_eq!(got[..], fragmented_content(BLOCKS)[..], "{layout:?}");
        assert_eq!(tracked.done.load(Ordering::SeqCst), BLOCKS, "{layout:?}");
        assert_eq!(tracked.peak.load(Ordering::SeqCst), 8, "{layout:?}");
    }
}

#[tokio::test]
async fn upper_blocks_lower_blocks_zeros_and_holes_read_as_written() {
    let dir = TempDir::new().unwrap();
    // Blocks 0 and 3 of the lower layer hold data, block 1 is zeroed, block 2 and the
    // blocks from 4 on are holes.
    let data = pattern(2 * BLOCK);
    let records = [
        SegmentMapping::new(0, 8, 8, false, 0),
        SegmentMapping::new(8, 8, 0, true, 0),
        SegmentMapping::new(24, 8, 16, false, 0),
    ];
    let size = (8 * BLOCK) as u64;
    let bytes = sealed_bytes(size, &data, &records, Uuid::now_v7(), None);
    let lower = file_of(&dir, "mixed", &bytes);

    for layout in LAYOUTS {
        let index = ReadOnlyIndex::new(records.to_vec()).unwrap();
        let (_upper, file) = over(layout, size, index, lower.clone()).await;
        let mut want = vec![0; 8 * BLOCK];
        want[..BLOCK].copy_from_slice(&data[..BLOCK]);
        want[3 * BLOCK..4 * BLOCK].copy_from_slice(&data[BLOCK..]);
        for (block, byte) in [(2, 0x22), (5, 0x55), (3, 0x33)] {
            file.write_at((block * BLOCK) as u64, &[byte; BLOCK])
                .await
                .unwrap();
            want[block * BLOCK..(block + 1) * BLOCK].fill(byte);
        }
        let mut got = vec![0xFF; 8 * BLOCK];
        assert_eq!(file.read_at_into(0, &mut got).await.unwrap(), got.len());
        assert_eq!(got, want, "{layout:?}");
    }
}

/// A hybrid upper over one lower layer, with blocks 0 and 2 of the image in its data file,
/// in this order, and blocks 1 and 3 in the lower layer. The reads of its data file are
/// watched, and `tracked` can fail one of them.
async fn mixed_hybrid(dir: &TempDir) -> (Upper, Arc<ReadWatch>, Arc<TrackingFile>, Arc<LSMTFile>) {
    let upper = Upper::created(RwLayout::HybridLogStructured, MIB).await;
    let data = pattern(2 * BLOCK);
    let records = [
        SegmentMapping::new(8, 8, 8, false, 0),
        SegmentMapping::new(24, 8, 16, false, 0),
    ];
    let bytes = sealed_bytes(MIB, &data, &records, Uuid::now_v7(), None);
    let lower = file_of(dir, "lower", &bytes);
    let tracked = TrackingFile::new(upper.data.clone());
    let watch = ReadWatch::new(tracked.clone());
    let file = LSMTFile::open(
        watch.clone(),
        Some(upper.index.clone()),
        Some(Arc::new(ReadOnlyIndex::new(records.to_vec()).unwrap())),
        vec![lower],
    )
    .await
    .unwrap();
    file.write_at(0, &[1; BLOCK]).await.unwrap();
    file.write_at(2 * BLOCK as u64, &[3; BLOCK]).await.unwrap();
    (upper, watch, tracked, Arc::new(file))
}

/// Starts a read of the four blocks and holds its first read of the data file, then starts
/// a write of block 2 and checks that it waits.
async fn write_under_a_held_read(
    watch: &ReadWatch,
    file: &Arc<LSMTFile>,
) -> (
    tokio::task::JoinHandle<crate::lsmt_file::error::Result<bytes::Bytes>>,
    tokio::task::JoinHandle<crate::lsmt_file::error::Result<usize>>,
) {
    watch.hold_the_next_read.store(true, Ordering::Release);
    let reader = file.clone();
    let read = tokio::spawn(async move { reader.read_at(0, 4 * BLOCK).await });
    watch.held.notified().await;

    let writer = file.clone();
    let waits = file.waits();
    let write = tokio::spawn(async move { writer.write_at(2 * BLOCK as u64, &[9; BLOCK]).await });
    until_waits(file, waits, || write.is_finished()).await;
    // Turns for the other reads of the batch to end.
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert!(!read.is_finished(), "the read did not wait for its reads");
    assert!(!write.is_finished(), "the write passed the read");
    (read, write)
}

#[tokio::test]
async fn a_write_waits_for_a_hybrid_read_that_has_reads_of_two_layers() {
    let dir = TempDir::new().unwrap();
    let (_upper, watch, _tracked, file) = mixed_hybrid(&dir).await;
    let (read, write) = write_under_a_held_read(&watch, &file).await;
    watch.go_on.notify_one();

    let lower = pattern(2 * BLOCK);
    let want = [
        &[1; BLOCK][..],
        &lower[..BLOCK],
        &[3; BLOCK],
        &lower[BLOCK..],
    ]
    .concat();
    assert_eq!(read.await.unwrap().unwrap()[..], want[..]);
    assert_eq!(write.await.unwrap().unwrap(), BLOCK);
}

#[tokio::test]
async fn a_failed_read_keeps_the_blocks_until_the_other_reads_of_its_batch_end() {
    let dir = TempDir::new().unwrap();
    let (_upper, watch, tracked, file) = mixed_hybrid(&dir).await;
    // The second block of the data file after its header holds block 2 of the image. Its
    // read fails at once, while the read of block 0 is held.
    tracked.fail_at.store(2 * BLOCK, Ordering::SeqCst);
    let (read, write) = write_under_a_held_read(&watch, &file).await;
    watch.go_on.notify_one();

    let err = refused(read.await.unwrap());
    assert_eq!(err.to_string(), "the read at 8192 fails");
    assert_eq!(write.await.unwrap().unwrap(), BLOCK);
}
