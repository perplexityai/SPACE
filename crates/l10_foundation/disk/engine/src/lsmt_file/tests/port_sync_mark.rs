//! Tests of the sync mark and of what an open cuts after a power cut, which are not in the
//! source. The state that a cut leaves is made by hand in the two files, or copied from
//! them while a call of `sync` is held. No test cuts the power.

use super::port_readwrite_open::{BLOCK, MIB, RECORD, Upper, assert_message, refused};
use super::port_readwrite_write::{LAYOUTS, data_mapping, pattern, stored_records};
use super::port_undo::{Call, Gate};
use super::sealed::open_file_ro;
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{FileError, FileErrorKind, Result};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{LSMTFile, RwLayout, stack_files_unchecked, undo_unfinished_seal};
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer};
use crate::lsmt_index::index::SegmentMapping;
use async_trait::async_trait;
use bytes::Bytes;
use std::fs;
use std::io;
use std::mem::size_of;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use zerocopy::{FromBytes, IntoBytes};

/// The layouts whose writes of new blocks are appended to the data file.
const APPENDING: [RwLayout; 2] = [RwLayout::LogStructured, RwLayout::HybridLogStructured];

const EARLIER: &str = "An earlier sync of this file failed.";
const LIMIT: Duration = Duration::from_secs(30);

/// The blocks of the image that the tests write, by the byte where each starts.
const A: u64 = 0;
const B: u64 = 8192;
const C: u64 = 16384;

/// The mark that covers the first `covered` records.
fn mark(covered: u64) -> SegmentMapping {
    SegmentMapping::new((1 << 50) - 1, 0, covered, false, 0x53)
}

/// The record that an open writes over a record that it cuts.
fn padding() -> SegmentMapping {
    SegmentMapping::new((1 << 50) - 1, 0, 0, false, 0)
}

fn block_of(at: u64) -> Vec<u8> {
    pattern(BLOCK as usize, usize::try_from(at / BLOCK).unwrap() + 1)
}

async fn put(file: &LSMTFile, at: u64) {
    file.write_at(at, &block_of(at)).await.unwrap();
}

async fn assert_block(file: &LSMTFile, at: u64, expected: &[u8]) {
    let got = file.read_at(at, expected.len()).await.unwrap();
    assert!(got == expected, "the block at {at}");
}

fn index_len(upper: &Upper) -> u64 {
    fs::metadata(upper.index_path()).unwrap().len()
}

fn files_of(upper: &Upper) -> (Vec<u8>, Vec<u8>) {
    (
        fs::read(upper.data_path()).unwrap(),
        fs::read(upper.index_path()).unwrap(),
    )
}

/// The two files of `upper` as they are now, in another upper: what a crash would leave.
fn image_of(upper: &Upper) -> Upper {
    let (data, index) = files_of(upper);
    let image = Upper::new();
    fs::write(image.data_path(), data).unwrap();
    fs::write(image.index_path(), index).unwrap();
    image
}

fn index_writer(upper: &Upper) -> fs::File {
    fs::OpenOptions::new()
        .write(true)
        .open(upper.index_path())
        .unwrap()
}

/// Writes `bytes` over the record at place `at` of the index file.
fn set_record(upper: &Upper, at: u64, bytes: &[u8]) {
    index_writer(upper)
        .write_all_at(bytes, BLOCK + at * RECORD)
        .unwrap();
}

fn zero_record(upper: &Upper, at: u64) {
    set_record(upper, at, &[0; 16]);
}

/// A closed upper with block A written and synced, then block B written. The records are
/// the mark of `create`, that of A, the mark of the sync, and that of B.
async fn a_synced_b_not(layout: RwLayout) -> Upper {
    let upper = Upper::created(layout, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    put(&file, A).await;
    file.sync().await.unwrap();
    put(&file, B).await;
    upper
}

/// Loses the data of every block that an appending upper took after its first one.
fn lose_after_first_block(upper: &Upper) {
    upper.set_data_len(2 * BLOCK);
}

/// Opens `upper`, which holds A and, lost, B, and asserts that the record of B was cut.
async fn assert_b_is_cut(upper: &Upper) -> LSMTFile {
    let len = index_len(upper);
    let file = upper.open(vec![]).await.unwrap();
    // Written over, not cut off: the file keeps its length.
    assert_eq!(index_len(upper), len);
    assert_block(&file, A, &block_of(A)).await;
    assert_block(&file, B, &[0; 4096]).await;
    file
}

fn assert_has(err: &FileError, part: &str) {
    assert!(err.to_string().contains(part), "{err}");
}

async fn assert_refused_with_no_change(upper: &Upper, part: &str) {
    let before = files_of(upper);
    assert_has(&refused(upper.open(vec![]).await), part);
    assert!(files_of(upper) == before, "a file changed");
}

/// The data file and the index file of `upper` behind gates, and a file over them.
async fn gated(upper: &Upper) -> (Arc<Gate>, Arc<Gate>, Arc<LSMTFile>) {
    let data = Gate::new(upper.data.clone());
    let index = Gate::new(upper.index.clone());
    let file = LSMTFile::open(data.clone(), Some(index.clone()), None, vec![])
        .await
        .unwrap();
    (data, index, Arc::new(file))
}

fn spawn_sync(file: &Arc<LSMTFile>) -> tokio::task::JoinHandle<Result<()>> {
    let file = Arc::clone(file);
    tokio::spawn(async move { file.sync().await })
}

#[tokio::test]
async fn create_writes_a_mark_and_each_sync_with_new_records_adds_one() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, MIB).await;
        assert_eq!(stored_records(&upper), [mark(0)], "{layout:?}");
        let file = upper.open(vec![]).await.unwrap();
        put(&file, A).await;
        file.sync().await.unwrap();
        let records = stored_records(&upper);
        assert_eq!(records.len(), 3, "{layout:?}");
        assert_eq!(records[2], mark(2), "{layout:?}");
    }
}

#[tokio::test]
async fn data_with_no_record_is_taken() {
    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        upper.index.truncate(BLOCK + 3 * RECORD).await.unwrap();
        let before = fs::read(upper.index_path()).unwrap();
        let file = upper.open(vec![]).await.unwrap();
        assert!(
            fs::read(upper.index_path()).unwrap() == before,
            "{layout:?}"
        );
        assert_block(&file, A, &block_of(A)).await;
        assert_block(&file, B, &[0; 4096]).await;
    }
}

#[tokio::test]
async fn a_record_past_the_data_that_no_sync_covers_is_cut() {
    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        lose_after_first_block(&upper);
        drop(assert_b_is_cut(&upper).await);
        let records = stored_records(&upper);
        assert_eq!(records[0], mark(0), "{layout:?}");
        assert_eq!(records[2], mark(2), "{layout:?}");
        assert_eq!(records[3], padding(), "{layout:?}");
    }
}

#[tokio::test]
async fn a_partial_record_is_cut() {
    for layout in LAYOUTS {
        let upper = a_synced_b_not(layout).await;
        upper.index.truncate(BLOCK + 3 * RECORD + 9).await.unwrap();
        let file = upper.open(vec![]).await.unwrap();
        assert_eq!(index_len(&upper), BLOCK + 3 * RECORD, "{layout:?}");
        assert_block(&file, A, &block_of(A)).await;
    }
}

#[tokio::test]
async fn a_zero_record_that_no_sync_covers_is_cut() {
    for layout in LAYOUTS {
        let upper = a_synced_b_not(layout).await;
        zero_record(&upper, 3);
        drop(assert_b_is_cut(&upper).await);
        assert_eq!(stored_records(&upper)[3], padding(), "{layout:?}");
    }
}

#[tokio::test]
async fn a_bad_record_that_a_sync_covers_is_refused() {
    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        upper.set_data_len(BLOCK);
        assert_refused_with_no_change(&upper, "a mapping that ends past the data file").await;

        let upper = a_synced_b_not(layout).await;
        zero_record(&upper, 1);
        assert_refused_with_no_change(&upper, "the index has a record of length 0").await;
    }
}

#[tokio::test]
async fn bad_records_on_both_sides_of_the_mark_are_refused() {
    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        lose_after_first_block(&upper);
        zero_record(&upper, 1);
        assert_refused_with_no_change(&upper, "the index has a record of length 0").await;
    }
}

#[tokio::test]
async fn a_file_without_a_mark_refuses_as_before() {
    for layout in APPENDING {
        let upper = Upper::created(layout, MIB).await;
        // Over the mark of `create`.
        upper.write_records(&[data_mapping(0, 8, 8)]);
        assert_refused_with_no_change(&upper, "a mapping that ends past the data file").await;

        upper.set_data_len(2 * BLOCK);
        set_record(&upper, 1, &[0; 16]);
        assert_refused_with_no_change(&upper, "the index has a record of length 0").await;
    }
}

#[tokio::test]
async fn an_index_file_without_a_sync_mark_opens_and_reads_the_same() {
    for layout in APPENDING {
        let upper = Upper::created(layout, MIB).await;
        let first = vec![1u8; BLOCK as usize];
        let second = vec![2u8; BLOCK as usize];
        let file = upper.open(vec![]).await.unwrap();
        file.write_at(0, &first).await.unwrap();
        file.write_at(2 * BLOCK, &second).await.unwrap();
        drop(file);

        // Take out the mark of `create`, the first record: the two others move up.
        let index = fs::read(upper.index_path()).unwrap();
        let (header, record) = (BLOCK as usize, RECORD as usize);
        assert_eq!(index.len(), header + 3 * record, "{layout:?}");
        let without = [&index[..header], &index[header + record..]].concat();
        fs::write(upper.index_path(), &without).unwrap();

        let file = upper.open(vec![]).await.unwrap();
        for (at, expected) in [(0, &first), (2 * BLOCK, &second)] {
            let got = file.read_at(at, expected.len()).await.unwrap();
            assert!(got[..] == expected[..], "{layout:?}: the block at {at}");
        }
        let hole = file.read_at(BLOCK, first.len()).await.unwrap();
        assert!(hole[..] == vec![0u8; first.len()][..], "{layout:?}");
        drop(file);
        assert_eq!(fs::read(upper.index_path()).unwrap(), without, "{layout:?}");
    }
}

/// The sync is held in the sync of the data file, which it asks for after it has read the
/// count of records. No mark is there, and the old count holds.
#[tokio::test]
async fn a_cut_before_the_data_sync_ends_keeps_the_old_count() {
    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        let (data, _index, file) = gated(&upper).await;
        data.hold(Call::Sync);
        let sync = spawn_sync(&file);
        data.reached().await;
        let image = image_of(&upper);
        data.release();
        sync.await.unwrap().unwrap();

        assert_eq!(stored_records(&image).len(), 4, "{layout:?}");
        lose_after_first_block(&image);
        drop(assert_b_is_cut(&image).await);
    }
}

/// The sync is held in the append of its mark, after the sync of the data file.
#[tokio::test]
async fn a_cut_after_the_data_sync_and_before_the_mark_keeps_the_old_count() {
    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        let (_data, index, file) = gated(&upper).await;
        index.hold(Call::Write);
        let sync = spawn_sync(&file);
        index.reached().await;
        let image = image_of(&upper);
        index.release();
        sync.await.unwrap().unwrap();

        assert_eq!(stored_records(&image).len(), 4, "{layout:?}");
        lose_after_first_block(&image);
        drop(assert_b_is_cut(&image).await);
    }
}

#[tokio::test]
async fn a_partial_mark_is_cut_and_the_old_count_holds() {
    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        upper.open(vec![]).await.unwrap().sync().await.unwrap();
        upper.index.truncate(BLOCK + 4 * RECORD + 9).await.unwrap();
        lose_after_first_block(&upper);
        let file = upper.open(vec![]).await.unwrap();
        assert_eq!(index_len(&upper), BLOCK + 4 * RECORD, "{layout:?}");
        assert_block(&file, A, &block_of(A)).await;
        assert_block(&file, B, &[0; 4096]).await;
    }
}

#[tokio::test]
async fn a_whole_mark_whose_index_sync_did_not_end_is_taken() {
    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        let (_data, index, file) = gated(&upper).await;
        index.hold(Call::Sync);
        let sync = spawn_sync(&file);
        index.reached().await;
        let image = image_of(&upper);
        index.release();
        sync.await.unwrap().unwrap();

        assert_eq!(stored_records(&image)[4], mark(4), "{layout:?}");
        let opened = image.open(vec![]).await.unwrap();
        assert_block(&opened, A, &block_of(A)).await;
        assert_block(&opened, B, &block_of(B)).await;
    }
}

/// The gap that is left: the mark can land while a record of the same sync does not. The
/// open cannot tell this from a real loss.
#[tokio::test]
async fn a_mark_that_landed_without_a_record_it_covers_is_refused() {
    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        upper.open(vec![]).await.unwrap().sync().await.unwrap();
        zero_record(&upper, 3);
        assert_refused_with_no_change(&upper, "the index has a record of length 0").await;
    }
}

#[tokio::test]
async fn a_record_added_during_the_data_sync_is_not_covered() {
    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        let (data, _index, file) = gated(&upper).await;
        data.hold(Call::Sync);
        let sync = spawn_sync(&file);
        data.reached().await;
        put(&file, C).await;
        data.release();
        sync.await.unwrap().unwrap();

        let records = stored_records(&upper);
        assert_eq!(records.len(), 6, "{layout:?}");
        assert_eq!(records[5], mark(4), "{layout:?}");
        // The data of C is lost, that of A and B stays.
        upper.set_data_len(3 * BLOCK);
        let file = upper.open(vec![]).await.unwrap();
        assert_block(&file, B, &block_of(B)).await;
        assert_block(&file, C, &[0; 4096]).await;
    }
}

#[tokio::test]
async fn a_failed_data_sync_adds_no_mark() {
    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        let (data, _index, file) = gated(&upper).await;
        data.fail_syncs();
        let before = fs::read(upper.index_path()).unwrap();
        assert_message(&refused(file.sync().await), "the sync failed");
        assert!(
            fs::read(upper.index_path()).unwrap() == before,
            "{layout:?}"
        );
    }
}

#[tokio::test]
async fn a_failed_append_of_the_mark_fails_the_sync() {
    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        let (_data, index, file) = gated(&upper).await;
        let before = fs::read(upper.index_path()).unwrap();
        index.fail_next_call();
        assert_message(&refused(file.sync().await), "the call failed");
        assert!(
            fs::read(upper.index_path()).unwrap() == before,
            "{layout:?}"
        );
        assert_message(&refused(file.sync().await), EARLIER);
    }
}

/// A recovery that is cut after the first of its two records was written over.
#[tokio::test]
async fn a_recovery_that_stopped_after_one_record_is_finished_by_the_next_open() {
    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        put(&upper.open(vec![]).await.unwrap(), C).await;
        lose_after_first_block(&upper);
        let record = DiskSegmentMapping::from_memory(&padding()).unwrap();
        set_record(&upper, 3, record.as_bytes());

        let file = upper.open(vec![]).await.unwrap();
        assert_block(&file, A, &block_of(A)).await;
        assert_block(&file, C, &[0; 4096]).await;
        let records = stored_records(&upper);
        assert_eq!(&records[3..], [padding(), padding()], "{layout:?}");
    }
}

#[tokio::test]
async fn a_recovery_whose_sync_fails_fails_the_open_and_the_next_one_has_the_same_result() {
    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        lose_after_first_block(&upper);
        let index = Gate::new(upper.index.clone());
        index.fail_syncs();
        let opened = LSMTFile::open(upper.data.clone(), Some(index), None, vec![]).await;
        assert_message(&refused(opened), "the sync failed");

        drop(assert_b_is_cut(&upper).await);
        assert_eq!(stored_records(&upper)[3], padding(), "{layout:?}");
    }
}

#[tokio::test]
async fn an_open_that_cuts_syncs_the_index_file_before_it_returns() {
    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        lose_after_first_block(&upper);
        let index = Gate::new(upper.index.clone());
        index.hold(Call::Sync);
        let (data, gate) = (upper.data.clone(), index.clone());
        let open =
            tokio::spawn(async move { LSMTFile::open(data, Some(gate), None, vec![]).await });
        index.reached().await;
        assert!(!open.is_finished(), "{layout:?}");
        index.release();
        open.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn a_new_write_takes_the_place_of_a_cut_one_and_reads_back() {
    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        lose_after_first_block(&upper);
        let file = assert_b_is_cut(&upper).await;
        put(&file, C).await;
        drop(file);

        assert_eq!(
            stored_records(&upper)[4],
            data_mapping(C / 512, 8, 16),
            "{layout:?}"
        );
        let file = upper.open(vec![]).await.unwrap();
        assert_block(&file, A, &block_of(A)).await;
        assert_block(&file, B, &[0; 4096]).await;
        assert_block(&file, C, &block_of(C)).await;
    }
}

#[tokio::test]
async fn a_new_file_has_no_write_and_an_idle_sync_adds_nothing() {
    for layout in APPENDING {
        let upper = Upper::created(layout, MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        assert!(!file.took_write(), "{layout:?}");
        file.sync().await.unwrap();
        assert_eq!(index_len(&upper), BLOCK + RECORD, "{layout:?}");

        put(&file, A).await;
        file.sync().await.unwrap();
        file.sync().await.unwrap();
        assert_eq!(index_len(&upper), BLOCK + 3 * RECORD, "{layout:?}");

        put(&file, B).await;
        file.close_seal().await.unwrap();
        file.sync().await.unwrap();
        assert_eq!(index_len(&upper), BLOCK + 4 * RECORD, "{layout:?}");
    }
}

#[tokio::test]
async fn a_sync_after_sync_for_undo_leaves_the_lengths_that_undo_takes() {
    for layout in APPENDING {
        let upper = Upper::created(layout, MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        put(&file, A).await;
        let (data_len, len) = file.sync_for_undo(LIMIT).await.unwrap();
        file.sync().await.unwrap();
        assert_eq!(len, Some(index_len(&upper)), "{layout:?}");
        drop(file);
        let index = upper.index.clone();
        let undone = undo_unfinished_seal(upper.data.clone(), Some(index), data_len, len).await;
        assert!(!undone.unwrap(), "{layout:?}");
    }
}

#[tokio::test]
async fn stack_files_cuts_the_same_way_and_a_seal_after_it_has_no_mark() {
    let lower = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = lower.open(vec![]).await.unwrap();
    put(&file, C).await;
    file.close_seal().await.unwrap();
    drop(file);
    let lower = open_file_ro(lower.data.clone()).await.unwrap();

    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        let file = upper.open(vec![]).await.unwrap();
        lose_after_first_block(&upper);
        let stacked = stack_files_unchecked(file, &lower).await.unwrap();
        assert_eq!(stored_records(&upper)[3], padding(), "{layout:?}");
        assert_block(&stacked, A, &block_of(A)).await;
        assert_block(&stacked, B, &[0; 4096]).await;

        stacked.close_seal().await.unwrap();
        let data = fs::read(upper.data_path()).unwrap();
        let trailer = &data[data.len() - BLOCK as usize..];
        let (head, _) = trailer.split_at(size_of::<HeaderTrailer>());
        let trailer = HeaderTrailer::read_from_bytes(head).unwrap();
        // One mapping, that of A, and no record of an unused place before it.
        assert_eq!(trailer.index_size.get(), 1, "{layout:?}");
        let at = usize::try_from(trailer.index_offset.get()).unwrap();
        let record = DiskSegmentMapping::read_from_bytes(&data[at..at + 16]).unwrap();
        assert_eq!(record.to_memory().unwrap().offset(), 0, "{layout:?}");
    }
}

/// The limit that stays: a record whose data was lost inside the size of the data file,
/// as preallocated space leaves it, is taken and reads what is there.
#[tokio::test]
async fn a_lost_block_inside_the_size_of_the_data_file_is_not_seen() {
    let upper = Upper::created(RwLayout::HybridLogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    file.set_prealloc_chunk_size(65536);
    put(&file, A).await;
    file.sync().await.unwrap();
    put(&file, B).await;
    drop(file);
    let data = fs::OpenOptions::new()
        .write(true)
        .open(upper.data_path())
        .unwrap();
    data.write_all_at(&[0; 4096], 2 * BLOCK).unwrap();

    let file = upper.open(vec![]).await.unwrap();
    assert_block(&file, A, &block_of(A)).await;
    assert_block(&file, B, &[0; 4096]).await;
    assert_eq!(stored_records(&upper)[3], data_mapping(B / 512, 8, 16));
}

#[tokio::test]
async fn an_open_writes_again_the_padding_that_no_mark_covers_and_syncs_it() {
    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        lose_after_first_block(&upper);
        let failing = || {
            let index = Gate::new(upper.index.clone());
            index.fail_syncs();
            index
        };
        // The cut is written and its sync fails: the padding can be in the page cache only.
        let opened = LSMTFile::open(upper.data.clone(), Some(failing()), None, vec![]).await;
        assert_message(&refused(opened), "the sync failed");
        assert_eq!(stored_records(&upper)[3], padding(), "{layout:?}");

        // The next open has nothing to cut. It writes the padding again, and syncs.
        let index = Gate::new(upper.index.clone());
        index.fail_next_call();
        let opened = LSMTFile::open(upper.data.clone(), Some(index), None, vec![]).await;
        assert_message(&refused(opened), "the call failed");
        let opened = LSMTFile::open(upper.data.clone(), Some(failing()), None, vec![]).await;
        assert_message(&refused(opened), "the sync failed");

        drop(assert_b_is_cut(&upper).await);
    }
}

#[tokio::test]
async fn an_open_writes_again_the_records_that_a_mark_covers_too() {
    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        lose_after_first_block(&upper);
        let file = assert_b_is_cut(&upper).await;
        put(&file, C).await;
        file.sync().await.unwrap();
        drop(file);
        let before = fs::read(upper.index_path()).unwrap();

        let index = Gate::new(upper.index.clone());
        index.fail_syncs();
        let opened = LSMTFile::open(upper.data.clone(), Some(index), None, vec![]).await;
        assert_message(&refused(opened), "the sync failed");
        assert!(
            fs::read(upper.index_path()).unwrap() == before,
            "{layout:?}"
        );
    }
}

/// An index file behind a page cache: `file` is what a read gives, `disk` what a power cut
/// leaves. A sync that fails drops what it had to write, which stays readable.
struct PageCache {
    file: Arc<LocalFile>,
    disk: parking_lot::Mutex<Vec<u8>>,
    dirty: parking_lot::Mutex<Vec<(usize, usize)>>,
    fail_sync: AtomicBool,
}

#[async_trait]
impl VirtualFile for PageCache {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.file.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        let count = self.file.write_at(offset, data).await?;
        let start = usize::try_from(offset).unwrap();
        self.dirty.lock().push((start, start + count));
        Ok(count)
    }

    async fn size(&self) -> Result<u64> {
        self.file.size().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.file.truncate(size).await?;
        self.disk.lock().resize(usize::try_from(size).unwrap(), 0);
        Ok(())
    }

    async fn sync(&self) -> Result<()> {
        let dirty = std::mem::take(&mut *self.dirty.lock());
        if self.fail_sync.swap(false, Ordering::SeqCst) {
            return Err(FileError::from(io::Error::other("the sync fails")));
        }
        let size = usize::try_from(self.file.size().await?).unwrap();
        let cached = self.file.read_at(0, size).await?;
        let mut disk = self.disk.lock();
        disk.resize(size, 0);
        for (start, end) in dirty {
            let end = end.min(size);
            if start < end {
                disk[start..end].copy_from_slice(&cached[start..end]);
            }
        }
        Ok(())
    }
}

#[tokio::test]
async fn records_that_a_failed_sync_dropped_are_on_the_disk_after_the_next_sync() {
    for layout in APPENDING {
        let upper = Upper::created(layout, MIB).await;
        let index = Arc::new(PageCache {
            file: upper.index.clone(),
            disk: parking_lot::Mutex::new(fs::read(upper.index_path()).unwrap()),
            dirty: parking_lot::Mutex::new(Vec::new()),
            fail_sync: AtomicBool::new(false),
        });
        let open = || LSMTFile::open(upper.data.clone(), Some(index.clone()), None, vec![]);
        let file = open().await.unwrap();
        put(&file, A).await;
        file.sync().await.unwrap();
        put(&file, B).await;
        index.fail_sync.store(true, Ordering::SeqCst);
        file.sync().await.unwrap_err();
        drop(file);

        let file = open().await.unwrap();
        put(&file, C).await;
        file.sync().await.unwrap();
        drop(file);

        // A power cut: the index file has what reached the disk.
        let image = image_of(&upper);
        fs::write(image.index_path(), &*index.disk.lock()).unwrap();
        let file = image.open(vec![]).await.unwrap();
        for at in [A, B, C] {
            assert_block(&file, at, &block_of(at)).await;
        }
    }
}

/// An index file that takes a write of another writer when an open first asks for its
/// size: a block in the data file, and then its record.
struct LateWriter {
    index: Arc<LocalFile>,
    late: parking_lot::Mutex<Option<(Arc<LocalFile>, SegmentMapping)>>,
}

#[async_trait]
impl VirtualFile for LateWriter {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.index.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.index.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        let late = self.late.lock().take();
        if let Some((data, record)) = late {
            data.write_at(record.moffset * 512, &block_of(C)).await?;
            let record = DiskSegmentMapping::from_memory(&record)?;
            let end = self.index.size().await?;
            self.index.write_at(end, record.as_bytes()).await?;
        }
        self.index.size().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.index.truncate(size).await
    }

    async fn sync(&self) -> Result<()> {
        self.index.sync().await
    }
}

#[tokio::test]
async fn a_write_between_the_reads_of_an_open_is_not_cut() {
    for layout in APPENDING {
        let upper = a_synced_b_not(layout).await;
        let end = fs::metadata(upper.data_path()).unwrap().len();
        let record = data_mapping(C / 512, 8, end / 512);
        let index = Arc::new(LateWriter {
            index: upper.index.clone(),
            late: parking_lot::Mutex::new(Some((upper.data.clone(), record))),
        });

        let file = LSMTFile::open(upper.data.clone(), Some(index), None, vec![])
            .await
            .unwrap();

        assert_block(&file, C, &block_of(C)).await;
        assert_eq!(stored_records(&upper)[4], record, "{layout:?}");
    }
}

/// An index file on a full disk: a write or a reservation that ends past what was
/// reserved before fails.
struct FullDisk {
    inner: Arc<LocalFile>,
    full: AtomicBool,
    reserved: AtomicU64,
}

impl FullDisk {
    /// Over `inner`, with no room past its `room` first bytes.
    fn new(inner: Arc<LocalFile>, room: u64) -> Arc<Self> {
        Arc::new(Self {
            inner,
            full: AtomicBool::new(false),
            reserved: AtomicU64::new(room),
        })
    }

    fn fill(&self, full: bool) {
        self.full.store(full, Ordering::SeqCst);
    }

    fn take(&self, end: u64) -> Result<()> {
        if self.full.load(Ordering::SeqCst) && end > self.reserved.load(Ordering::SeqCst) {
            return Err(FileError::from(io::Error::from(io::ErrorKind::StorageFull)));
        }
        Ok(())
    }
}

#[async_trait]
impl VirtualFile for FullDisk {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.take(offset + data.len() as u64)?;
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.inner.truncate(size).await
    }

    async fn sync(&self) -> Result<()> {
        self.inner.sync().await
    }

    async fn reserve(&self, offset: u64, len: u64) -> Result<bool> {
        self.take(offset + len)?;
        self.reserved.fetch_max(offset + len, Ordering::SeqCst);
        Ok(true)
    }
}

async fn open_on_full_disk(upper: &Upper, index: &Arc<FullDisk>) -> LSMTFile {
    LSMTFile::open(upper.data.clone(), Some(index.clone()), None, vec![])
        .await
        .unwrap()
}

#[tokio::test]
async fn a_sync_on_a_full_disk_takes_the_room_that_the_write_reserved() {
    for layout in APPENDING {
        let upper = Upper::created(layout, MIB).await;
        let index = FullDisk::new(upper.index.clone(), index_len(&upper));
        let file = open_on_full_disk(&upper, &index).await;
        put(&file, A).await;
        // No room is left past what the write reserved.
        index.fill(true);

        file.sync().await.unwrap();

        assert_eq!(stored_records(&upper)[2], mark(2), "{layout:?}");
    }
}

#[tokio::test]
async fn a_write_with_no_room_for_its_mark_fails_and_the_file_goes_on() {
    for layout in APPENDING {
        let upper = Upper::created(layout, MIB).await;
        // Room for one record, and none for the mark after it.
        let index = FullDisk::new(upper.index.clone(), BLOCK + 2 * RECORD);
        let file = open_on_full_disk(&upper, &index).await;
        index.fill(true);
        let before = fs::read(upper.index_path()).unwrap();

        let err = file.write_at(A, &block_of(A)).await.unwrap_err();
        assert_eq!(err.kind(), FileErrorKind::Io(io::ErrorKind::StorageFull));
        assert!(
            fs::read(upper.index_path()).unwrap() == before,
            "{layout:?}"
        );
        // What a crash here leaves opens, with the data and no record of it.
        let image = image_of(&upper).open(vec![]).await.unwrap();
        assert_block(&image, A, &[0; 4096]).await;
        file.sync().await.unwrap();

        index.fill(false);
        put(&file, A).await;
        assert_block(&file, A, &block_of(A)).await;
    }
}

#[tokio::test]
async fn a_sync_with_no_room_for_its_mark_leaves_it_out() {
    for layout in APPENDING {
        // A record that no sync covers and for which this open has no room reserved.
        let upper = a_synced_b_not(layout).await;
        let index = FullDisk::new(upper.index.clone(), index_len(&upper));
        let file = open_on_full_disk(&upper, &index).await;
        index.fill(true);
        let before = fs::read(upper.index_path()).unwrap();

        file.sync().await.unwrap();
        assert!(
            fs::read(upper.index_path()).unwrap() == before,
            "{layout:?}"
        );

        index.fill(false);
        file.sync().await.unwrap();
        assert_eq!(stored_records(&upper)[4], mark(4), "{layout:?}");
    }
}
