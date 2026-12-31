//! Tests of `sync` of the read-write file. They look at the calls that reach the files of
//! a layer, through a stand-in that lists them, and at the bytes of the two files of an
//! upper with `std::fs`. None of them shows what is left after a power cut.

use super::port_readwrite_open::{BLOCK, MIB, RECORD, Upper, assert_message, refused};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{LSMTFile, RwLayout, create_file_rw};
use crate::lsmt_index::index::{ReadOnlyIndex, SegmentMapping};
use async_trait::async_trait;
use bytes::Bytes;
use std::fs;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use tokio::sync::Notify;

/// The calls of the stand-ins of one test, in the order in which they came.
#[derive(Clone, Default)]
struct Calls(Arc<Mutex<Vec<&'static str>>>);

impl Calls {
    fn add(&self, call: &'static str) {
        self.0.lock().unwrap().push(call);
    }

    fn take(&self) -> Vec<&'static str> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

/// A file that lists its `sync` calls and its writes, and can fail one `sync`.
struct Listed {
    inner: Arc<LocalFile>,
    sync_name: &'static str,
    write_name: &'static str,
    calls: Calls,
    fail_next_sync: AtomicBool,
    fail_next_write: AtomicBool,
    hold_next_sync: AtomicBool,
    hold_next_write: AtomicBool,
    /// A held call tells `arrived` and waits for `release`.
    arrived: Notify,
    release: Notify,
}

impl Listed {
    fn data(inner: &Arc<LocalFile>, calls: &Calls) -> Arc<Self> {
        Self::new(inner, "sync data", "write data", calls)
    }

    fn index(inner: &Arc<LocalFile>, calls: &Calls) -> Arc<Self> {
        Self::new(inner, "sync index", "write index", calls)
    }

    fn new(
        inner: &Arc<LocalFile>,
        sync_name: &'static str,
        write_name: &'static str,
        calls: &Calls,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner: inner.clone(),
            sync_name,
            write_name,
            calls: calls.clone(),
            fail_next_sync: AtomicBool::new(false),
            fail_next_write: AtomicBool::new(false),
            hold_next_sync: AtomicBool::new(false),
            hold_next_write: AtomicBool::new(false),
            arrived: Notify::new(),
            release: Notify::new(),
        })
    }

    async fn hold_here(&self, hold: &AtomicBool) {
        if hold.swap(false, Ordering::SeqCst) {
            self.arrived.notify_one();
            self.release.notified().await;
        }
    }
}

#[async_trait]
impl VirtualFile for Listed {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.inner.read_at_into(offset, dst).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.calls.add(self.write_name);
        self.hold_here(&self.hold_next_write).await;
        if self.fail_next_write.swap(false, Ordering::SeqCst) {
            bail!("the stand-in fails this write");
        }
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.inner.truncate(size).await
    }

    async fn sync(&self) -> Result<()> {
        self.calls.add(self.sync_name);
        self.hold_here(&self.hold_next_sync).await;
        if self.fail_next_sync.swap(false, Ordering::SeqCst) {
            bail!("the stand-in fails this sync");
        }
        self.inner.sync().await
    }
}

/// Sets the size of the group-commit buffer without the setter, to run the lines of
/// `sync` that write out a buffer that is not full.
pub(super) fn buffer_records(file: &LSMTFile, size: usize) {
    file.group_commit_size.store(size, Ordering::Release);
}

/// An upper whose two files are stand-ins.
struct Watched {
    upper: Upper,
    data: Arc<Listed>,
    index: Arc<Listed>,
    calls: Calls,
    file: LSMTFile,
}

/// An upper of `layout` that `create_file_rw` made, with an empty list of calls.
async fn watched(layout: RwLayout, with_index: bool) -> Watched {
    let upper = Upper::new();
    let calls = Calls::default();
    let data = Listed::data(&upper.data, &calls);
    let index = Listed::index(&upper.index, &calls);
    let mut info = upper.info(layout, MIB);
    info.fdata = data.clone();
    info.findex = None;
    if with_index {
        info.findex = Some(index.clone());
    }
    let file = create_file_rw(info).await.unwrap();
    calls.take();
    Watched {
        upper,
        data,
        index,
        calls,
        file,
    }
}

/// Two writes of one block each, at two places that do not touch.
async fn write_two(file: &LSMTFile) {
    for (block, byte) in [(3u64, 0x5au8), (1, 0xa5)] {
        let data = vec![byte; BLOCK as usize];
        assert_eq!(
            file.write_at(block * BLOCK, &data).await.unwrap(),
            data.len()
        );
    }
}

#[tokio::test]
async fn one_sync_syncs_the_data_file_and_then_the_index_file() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let upper = watched(layout, true).await;
        write_two(&upper.file).await;
        let writes = upper.calls.take();
        assert!(
            writes.iter().all(|call| call.starts_with("write ")),
            "{layout:?}: {writes:?}"
        );

        upper.file.sync().await.unwrap();
        assert_eq!(
            upper.calls.take(),
            ["sync data", "write index", "sync index"],
            "{layout:?}"
        );
    }
}

#[tokio::test]
async fn a_sync_of_a_sparse_upper_without_an_index_file_syncs_the_data_file() {
    let upper = watched(RwLayout::Sparse, false).await;
    write_two(&upper.file).await;
    upper.calls.take();

    upper.file.sync().await.unwrap();
    assert_eq!(upper.calls.take(), ["sync data"]);
}

#[tokio::test]
async fn a_sync_writes_the_records_that_wait_before_it_syncs_the_files() {
    let upper = watched(RwLayout::LogStructured, true).await;
    buffer_records(&upper.file, 3 * RECORD as usize);
    write_two(&upper.file).await;
    assert_eq!(upper.calls.take(), ["write data", "write data"]);

    upper.file.sync().await.unwrap();
    assert_eq!(
        upper.calls.take(),
        ["write index", "sync data", "write index", "sync index"]
    );
    let index = fs::metadata(upper.upper.index_path()).unwrap();
    assert_eq!(index.len(), BLOCK + 4 * RECORD);
}

#[tokio::test]
async fn a_failed_sync_of_the_data_file_comes_back_and_the_index_file_is_not_synced() {
    let upper = watched(RwLayout::LogStructured, true).await;
    write_two(&upper.file).await;
    upper.calls.take();
    upper.data.fail_next_sync.store(true, Ordering::SeqCst);

    assert_message(
        &refused(upper.file.sync().await),
        "the stand-in fails this sync",
    );
    assert_eq!(upper.calls.take(), ["sync data"]);
}

#[tokio::test]
async fn a_failed_sync_of_the_index_file_comes_back() {
    let upper = watched(RwLayout::LogStructured, true).await;
    write_two(&upper.file).await;
    upper.calls.take();
    upper.index.fail_next_sync.store(true, Ordering::SeqCst);

    assert_message(
        &refused(upper.file.sync().await),
        "the stand-in fails this sync",
    );
    assert_eq!(
        upper.calls.take(),
        ["sync data", "write index", "sync index"]
    );
}

/// The job that seals a layer syncs it through the file after the seal.
#[tokio::test]
async fn a_sync_of_a_sealed_file_syncs_both_files() {
    let upper = watched(RwLayout::LogStructured, true).await;
    write_two(&upper.file).await;
    upper.file.close_seal().await.unwrap();
    upper.calls.take();

    upper.file.sync().await.unwrap();
    assert_eq!(upper.calls.take(), ["sync data", "sync index"]);
}

#[tokio::test]
async fn a_sync_of_a_stacked_file_syncs_no_lower_layer() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let calls = Calls::default();
    let lower_path = upper.data_path().with_file_name("lower");
    fs::write(&lower_path, [7u8; 4096]).unwrap();
    let lower = Arc::new(LocalFile::open_ro(&lower_path).unwrap());
    let lower = Listed::new(&lower, "sync lower", "write lower", &calls);
    let lower_index = ReadOnlyIndex::new(vec![SegmentMapping::new(0, 8, 0, false, 0)]).unwrap();
    let file = LSMTFile::open(
        Listed::data(&upper.data, &calls),
        Some(Listed::index(&upper.index, &calls)),
        Some(Arc::new(lower_index)),
        vec![lower],
    )
    .await
    .unwrap();
    file.write_at(BLOCK, &[9u8; 4096]).await.unwrap();
    assert_eq!(file.read_at(0, 4096).await.unwrap(), &[7u8; 4096][..]);
    calls.take();

    file.sync().await.unwrap();
    assert_eq!(calls.take(), ["sync data", "write index", "sync index"]);
}

/// This shows that the call reaches the files and returns `Ok`. It does not show what is
/// left after a power cut.
#[tokio::test]
async fn a_sync_of_a_file_on_disk_returns_ok_and_both_files_have_the_bytes() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let upper = Upper::created(layout, MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        file.write_at(0, &[0x3cu8; 4096]).await.unwrap();

        file.sync().await.unwrap();

        let data = fs::read(upper.data_path()).unwrap();
        assert_eq!(data[BLOCK as usize..], [0x3cu8; 4096], "{layout:?}");
        let index = fs::read(upper.index_path()).unwrap();
        assert_eq!(index.len() as u64, BLOCK + 3 * RECORD, "{layout:?}");
    }
}

const EARLIER: &str = "An earlier sync of this file failed.";
const NO_WRITE: &str = "A sync of this file has failed; it takes no write.";
const NO_SEAL: &str = "A sync of this file has failed; it cannot be sealed.";

/// One poll of `call` with a waker that does nothing.
fn poll_once<F: Future + ?Sized>(call: Pin<&mut F>) -> Poll<F::Output> {
    call.poll(&mut Context::from_waker(Waker::noop()))
}

/// The bytes of the data file and of the index file of `upper`.
fn bytes_of(upper: &Upper) -> (Vec<u8>, Vec<u8>) {
    (
        fs::read(upper.data_path()).unwrap(),
        fs::read(upper.index_path()).unwrap(),
    )
}

/// What a file does after a sync of it has failed: no later sync reaches a file, no write
/// and no seal changes a byte, and a read answers.
async fn assert_stays_failed(watched: &Watched) {
    let before = bytes_of(&watched.upper);
    watched.calls.take();

    assert_message(&refused(watched.file.sync().await), EARLIER);
    for data in [&[1u8; 4096][..], &[]] {
        assert_message(&refused(watched.file.write_at(0, data).await), NO_WRITE);
    }
    assert_message(&refused(watched.file.close_seal().await), NO_SEAL);
    assert_eq!(watched.calls.take(), [""; 0]);
    assert!(bytes_of(&watched.upper) == before, "a file has other bytes");
    assert_eq!(
        watched.file.read_at(3 * BLOCK, 4096).await.unwrap(),
        &[0x5au8; 4096][..]
    );
}

#[tokio::test]
async fn a_file_whose_data_sync_failed_once_stays_failed() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let upper = watched(layout, true).await;
        write_two(&upper.file).await;
        upper.data.fail_next_sync.store(true, Ordering::SeqCst);
        refused(upper.file.sync().await);

        assert_stays_failed(&upper).await;
    }
}

#[tokio::test]
async fn a_file_whose_index_sync_failed_once_stays_failed() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let upper = watched(layout, true).await;
        write_two(&upper.file).await;
        upper.index.fail_next_sync.store(true, Ordering::SeqCst);
        refused(upper.file.sync().await);

        assert_stays_failed(&upper).await;
    }
}

#[tokio::test]
async fn a_file_whose_waiting_records_could_not_be_written_stays_failed() {
    let upper = watched(RwLayout::LogStructured, true).await;
    buffer_records(&upper.file, 3 * RECORD as usize);
    write_two(&upper.file).await;
    upper.index.fail_next_write.store(true, Ordering::SeqCst);
    assert_message(
        &refused(upper.file.sync().await),
        "the stand-in fails this write",
    );

    assert_stays_failed(&upper).await;
}

/// The mark is in the object: a new open of the two files syncs them.
#[tokio::test]
async fn a_file_that_is_opened_again_does_not_know_of_the_failed_sync() {
    let upper = watched(RwLayout::LogStructured, true).await;
    write_two(&upper.file).await;
    upper.data.fail_next_sync.store(true, Ordering::SeqCst);
    refused(upper.file.sync().await);
    drop(upper.file);

    let file = upper.upper.open(vec![]).await.unwrap();
    file.sync().await.unwrap();
}

#[tokio::test]
async fn a_write_that_waits_for_its_range_while_a_sync_fails_is_refused() {
    let upper = watched(RwLayout::HybridLogStructured, true).await;
    write_two(&upper.file).await;
    upper.data.hold_next_write.store(true, Ordering::SeqCst);
    // The first write is held in its write in place, with its range taken.
    let first = [1u8; 4096];
    let mut running = Box::pin(upper.file.write_at(3 * BLOCK, &first));
    assert!(poll_once(running.as_mut()).is_pending());
    // The second passes the check at the entry and waits for that range.
    let second = [2u8; 4096];
    let mut waiting = Box::pin(upper.file.write_at(3 * BLOCK, &second));
    assert!(poll_once(waiting.as_mut()).is_pending());

    upper.data.fail_next_sync.store(true, Ordering::SeqCst);
    refused(upper.file.sync().await);
    upper.data.release.notify_one();

    assert_eq!(running.await.unwrap(), first.len());
    assert_message(&refused(waiting.await), NO_WRITE);
}

#[tokio::test]
async fn a_sync_that_starts_while_a_failing_sync_runs_is_an_error() {
    let upper = watched(RwLayout::LogStructured, true).await;
    write_two(&upper.file).await;
    upper.calls.take();
    upper.data.hold_next_sync.store(true, Ordering::SeqCst);
    upper.data.fail_next_sync.store(true, Ordering::SeqCst);
    let mut failing = Box::pin(upper.file.sync());
    assert!(poll_once(failing.as_mut()).is_pending());

    let mut second = Box::pin(upper.file.sync());
    assert!(poll_once(second.as_mut()).is_pending());
    upper.data.release.notify_one();

    refused(failing.await);
    assert_message(&refused(second.await), EARLIER);
    assert_eq!(upper.calls.take(), ["sync data"]);
}

#[tokio::test]
async fn a_sync_that_starts_while_a_sync_runs_syncs_both_files_again() {
    let upper = watched(RwLayout::LogStructured, true).await;
    write_two(&upper.file).await;
    upper.calls.take();
    upper.data.hold_next_sync.store(true, Ordering::SeqCst);
    let mut first = Box::pin(upper.file.sync());
    assert!(poll_once(first.as_mut()).is_pending());

    let mut second = Box::pin(upper.file.sync());
    assert!(poll_once(second.as_mut()).is_pending());
    upper.data.release.notify_one();

    first.await.unwrap();
    second.await.unwrap();
    assert_eq!(
        upper.calls.take(),
        [
            "sync data",
            "write index",
            "sync index",
            "sync data",
            "sync index"
        ]
    );
}

#[tokio::test]
async fn a_seal_that_starts_while_a_failing_sync_runs_is_refused() {
    let upper = watched(RwLayout::LogStructured, true).await;
    write_two(&upper.file).await;
    upper.data.hold_next_sync.store(true, Ordering::SeqCst);
    upper.data.fail_next_sync.store(true, Ordering::SeqCst);
    let mut failing = Box::pin(upper.file.sync());
    assert!(poll_once(failing.as_mut()).is_pending());
    let before = bytes_of(&upper.upper);

    let mut seal = Box::pin(upper.file.close_seal());
    assert!(poll_once(seal.as_mut()).is_pending());
    upper.data.release.notify_one();

    refused(failing.await);
    assert_message(&refused(seal.await), NO_SEAL);
    assert!(bytes_of(&upper.upper) == before, "a file has other bytes");
}

#[tokio::test]
async fn a_dropped_sync_leaves_the_file_failed() {
    let upper = watched(RwLayout::LogStructured, true).await;
    write_two(&upper.file).await;
    upper.data.hold_next_sync.store(true, Ordering::SeqCst);
    let mut dropped = Box::pin(upper.file.sync());
    assert!(poll_once(dropped.as_mut()).is_pending());
    drop(dropped);

    assert_stays_failed(&upper).await;
}

#[tokio::test]
async fn a_sync_that_is_cut_between_its_two_files_gives_no_ok_and_leaves_the_file_failed() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let upper = watched(layout, true).await;
        write_two(&upper.file).await;
        upper.calls.take();
        upper.data.hold_next_sync.store(true, Ordering::SeqCst);
        upper.index.hold_next_sync.store(true, Ordering::SeqCst);
        let mut cut = Box::pin(upper.file.sync());
        assert!(poll_once(cut.as_mut()).is_pending());
        // The sync of the index file waits for the end of that of the data file.
        assert_eq!(upper.calls.take(), ["sync data"], "{layout:?}");

        upper.data.release.notify_one();
        tokio::select! {
            _ = &mut cut => panic!("{layout:?}: an answer before the index sync ended"),
            () = upper.index.arrived.notified() => {}
        }
        assert_eq!(
            upper.calls.take(),
            ["write index", "sync index"],
            "{layout:?}"
        );
        drop(cut);

        assert_stays_failed(&upper).await;
    }
}

/// After an append to the index file failed, the file is to be opened again: a sync of
/// this object calls no file.
#[tokio::test]
async fn a_sync_after_a_failed_append_is_refused() {
    let upper = watched(RwLayout::LogStructured, true).await;
    write_two(&upper.file).await;
    upper.index.fail_next_write.store(true, Ordering::SeqCst);
    refused(upper.file.write_at(0, &[1; 4096]).await);
    upper.calls.take();

    assert_message(
        &refused(upper.file.sync().await),
        "an earlier append to the index file failed: no write is taken until the file \
         is opened again",
    );
    assert_eq!(upper.calls.take(), [""; 0]);

    upper
        .upper
        .open(vec![])
        .await
        .unwrap()
        .sync()
        .await
        .unwrap();
}
