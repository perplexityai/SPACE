//! Tests of what a seal holds back: the writes, and nothing else. They are not in the
//! ported source.

use super::port_readonly::write_layer;
use super::port_readwrite_open::{BLOCK, MIB, UPPER_UUID, Upper, assert_message, refused};
use super::port_readwrite_write::LAYOUTS;
use super::port_seal_guards::{ends, poll_once, run_a_while};
use super::sealed::{open_file_ro, open_files_ro};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{LSMTFile, RwLayout, create_file_rw};
use crate::lsmt_index::index::SegmentMapping;
use async_trait::async_trait;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use uuid::Uuid;

const LEN: usize = 4096;
const SEALED: &str = "File is sealed.";
const SEALED_ALREADY: &str = "File has already been sealed.";

/// What a `Gate` can hold.
#[derive(Clone, Copy)]
enum Call {
    Read,
    Write,
    Sync,
}

/// A file whose next call of one kind waits until it is let go.
struct Gate {
    inner: Arc<LocalFile>,
    hold: [AtomicBool; 3],
    reached: Notify,
    release: Notify,
    fail_write: AtomicBool,
}

impl Gate {
    fn new(inner: Arc<LocalFile>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            hold: Default::default(),
            reached: Notify::new(),
            release: Notify::new(),
            fail_write: AtomicBool::new(false),
        })
    }

    fn hold_next(&self, call: Call) {
        self.hold[call as usize].store(true, Ordering::SeqCst);
    }

    async fn pass(&self, call: Call) {
        if self.hold[call as usize].swap(false, Ordering::SeqCst) {
            self.reached.notify_one();
            self.release.notified().await;
        }
    }

    async fn reached(&self) {
        ends(self.reached.notified(), "the held call was not made").await;
    }
}

#[async_trait]
impl VirtualFile for Gate {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.pass(Call::Read).await;
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.pass(Call::Write).await;
        if self.fail_write.swap(false, Ordering::SeqCst) {
            bail!("the write failed");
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
        self.pass(Call::Sync).await;
        self.inner.sync().await
    }
}

/// An upper over one layer, open through a gate on its data file. Block 0 is in the upper,
/// block 2 in the layer, and no file holds any other block.
struct Set {
    upper: Upper,
    data: Arc<Gate>,
    file: Arc<LSMTFile>,
}

async fn set(layout: RwLayout) -> Set {
    let upper = Upper::created(layout, MIB).await;
    let dir = tempfile::tempdir().unwrap();
    let lower = write_layer(&dir, "lower", MIB, &[(2 * BLOCK, 2)], Uuid::now_v7(), None);
    let lower = open_files_ro(&[lower]).await.unwrap();
    let data = Gate::new(upper.data.clone());
    let file = LSMTFile::open(
        data.clone(),
        Some(upper.index.clone()),
        lower.index_view(),
        lower.get_lower_files(),
    )
    .await
    .unwrap();
    file.write_at(0, &[1; LEN]).await.unwrap();
    Set {
        upper,
        data,
        file: Arc::new(file),
    }
}

fn put(file: &Arc<LSMTFile>, block: u64, byte: u8) -> JoinHandle<Result<usize>> {
    let file = file.clone();
    tokio::spawn(async move { file.write_at(block * BLOCK, &[byte; LEN]).await })
}

/// A write of block 6 that the data file holds.
async fn held_write(set: &Set) -> JoinHandle<Result<usize>> {
    set.data.hold_next(Call::Write);
    let write = put(&set.file, 6, 6);
    set.data.reached().await;
    write
}

/// Reads a block of the upper, one of the layer, one that no file holds and the last one.
async fn assert_reads_end(file: &LSMTFile, what: &str) {
    for (block, byte) in [(0, 1), (2, 2), (4, 0), (MIB / BLOCK - 1, 0)] {
        let read = file.read_at(block * BLOCK, LEN);
        let read = ends(read, what).await.unwrap();
        assert!(read.iter().all(|&b| b == byte), "{what}: block {block}");
    }
}

fn seal(file: &Arc<LSMTFile>) -> JoinHandle<()> {
    let file = file.clone();
    tokio::spawn(async move { drop(file.close_seal().await) })
}

/// Lets the spawned calls run until they can only wait.
async fn settle() {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}

/// The calls that take every range, and a second seal.
#[derive(Clone, Copy, Debug)]
enum Other {
    Nothing,
    StopWrites,
    Stack,
    SyncForUndo,
    Seal,
}

async fn call(file: Arc<LSMTFile>, other: Other) {
    match other {
        Other::Nothing => {}
        Other::StopWrites => assert!(!file.stop_writes_if_unwritten().await.unwrap()),
        Other::Stack => drop(file.hold_for_stack().await),
        Other::SyncForUndo => drop(file.sync_for_undo(Duration::from_secs(60)).await),
        Other::Seal => drop(file.close_seal().await),
    }
}

/// The first write of the seal is held, so the seal is at its write.
async fn seal_at_its_write(set: &Set) -> JoinHandle<()> {
    set.data.hold_next(Call::Write);
    let seal = seal(&set.file);
    set.data.reached().await;
    seal
}

#[tokio::test]
async fn reads_go_on_while_the_write_of_a_seal_is_held() {
    use Other::{Nothing, Seal, Stack, StopWrites, SyncForUndo};
    for layout in LAYOUTS {
        for other in [Nothing, StopWrites, Stack, SyncForUndo, Seal] {
            let what = format!("{layout:?} {other:?}");
            let set = set(layout).await;
            let seal = seal_at_its_write(&set).await;
            let waiting = tokio::spawn(call(set.file.clone(), other));
            settle().await;
            assert!(!seal.is_finished(), "{what}");

            assert_reads_end(&set.file, &what).await;

            set.data.release.notify_one();
            ends(seal, &what).await.unwrap();
            ends(waiting, &what).await.unwrap();
        }
    }
}

/// A caller that takes every range and waits for a write in flight holds new reads back.
/// A seal that comes then lets them go on. A log upper reads behind the lock of the index,
/// which its write in flight holds, so it is not here.
#[tokio::test]
async fn a_seal_lets_the_reads_behind_a_waiting_caller_go_on() {
    for layout in [RwLayout::HybridLogStructured, RwLayout::Sparse] {
        for other in [Other::StopWrites, Other::Stack] {
            let what = format!("{layout:?} {other:?}");
            let set = set(layout).await;
            let write = held_write(&set).await;
            let waiting = tokio::spawn(call(set.file.clone(), other));
            settle().await;
            let seal = seal(&set.file);
            settle().await;

            assert_reads_end(&set.file, &what).await;

            set.data.release.notify_one();
            ends(write, &what).await.unwrap().unwrap();
            ends(seal, &what).await.unwrap();
            ends(waiting, &what).await.unwrap();
        }
    }
}

#[tokio::test]
async fn a_read_in_flight_does_not_delay_a_seal() {
    for layout in LAYOUTS {
        let set = set(layout).await;
        set.data.hold_next(Call::Read);
        let file = set.file.clone();
        let read = tokio::spawn(async move { file.read_at(0, LEN).await });
        set.data.reached().await;

        ends(set.file.close_seal(), "the seal").await.unwrap();

        set.data.release.notify_one();
        let read = ends(read, "the read").await.unwrap().unwrap();
        assert!(read.iter().all(|&b| b == 1), "{layout:?}");
    }
}

#[tokio::test]
async fn a_write_that_comes_while_a_seal_waits_is_refused_after_it() {
    for layout in LAYOUTS {
        let set = set(layout).await;
        let write = held_write(&set).await;
        let mut seal = Box::pin(set.file.close_seal());
        assert!(poll_once(seal.as_mut()).is_pending());

        let mut queued = put(&set.file, 8, 8);
        assert!(run_a_while(&mut queued).await.is_none(), "{layout:?}");

        set.data.release.notify_one();
        ends(write, "the held write").await.unwrap().unwrap();
        ends(seal, "the seal").await.unwrap();
        let queued = ends(queued, "the queued write").await.unwrap();
        assert_message(&refused(queued), SEALED);
    }
}

/// A log upper takes no second write while one is in flight, so it is not here.
#[tokio::test]
async fn a_seal_dropped_while_it_waits_for_a_write_changes_nothing() {
    for layout in [RwLayout::HybridLogStructured, RwLayout::Sparse] {
        let set = set(layout).await;
        let write = held_write(&set).await;
        let mut seal = Box::pin(set.file.close_seal());
        assert!(poll_once(seal.as_mut()).is_pending());
        let mut queued = put(&set.file, 8, 8);
        assert!(run_a_while(&mut queued).await.is_none(), "{layout:?}");

        drop(seal);

        ends(queued, "the queued write").await.unwrap().unwrap();
        assert_reads_end(&set.file, "after the drop").await;
        set.data.release.notify_one();
        ends(write, "the held write").await.unwrap().unwrap();
        ends(put(&set.file, 10, 10), "a later write")
            .await
            .unwrap()
            .unwrap();
        ends(set.file.close_seal(), "a later seal").await.unwrap();
        let layer = open_file_ro(set.upper.data.clone()).await.unwrap();
        for byte in [1, 6, 8, 10] {
            let block = if byte == 1 { 0 } else { u64::from(byte) };
            let read = layer.read_at(block * BLOCK, LEN).await.unwrap();
            assert!(read.iter().all(|&b| b == byte), "{layout:?} {block}");
        }
    }
}

#[tokio::test]
async fn a_seal_waits_for_a_sync_that_runs() {
    for dropped in [false, true] {
        let set = set(RwLayout::LogStructured).await;
        set.data.hold_next(Call::Sync);
        let file = set.file.clone();
        let sync = tokio::spawn(async move { file.sync().await });
        set.data.reached().await;
        let mut seal = Box::pin(set.file.close_seal());
        assert!(poll_once(seal.as_mut()).is_pending());
        assert!(set.file.writes_are_frozen());

        if dropped {
            drop(seal);
            assert!(!set.file.writes_are_frozen());
            ends(put(&set.file, 8, 8), "a write")
                .await
                .unwrap()
                .unwrap();
            set.data.release.notify_one();
            ends(sync, "the sync").await.unwrap().unwrap();
            ends(set.file.close_seal(), "a later seal").await.unwrap();
        } else {
            set.data.release.notify_one();
            ends(sync, "the sync").await.unwrap().unwrap();
            ends(seal, "the seal").await.unwrap();
        }
        open_file_ro(set.upper.data.clone()).await.unwrap();
    }
}

#[tokio::test]
async fn one_of_two_seals_at_once_seals() {
    for layout in LAYOUTS {
        let set = set(layout).await;
        let write = held_write(&set).await;
        let mut first = Box::pin(set.file.close_seal());
        let mut second = Box::pin(set.file.close_seal());
        assert!(poll_once(first.as_mut()).is_pending());
        assert!(poll_once(second.as_mut()).is_pending());

        set.data.release.notify_one();
        ends(write, "the held write").await.unwrap().unwrap();
        ends(first, "the first seal").await.unwrap();
        let len = set.upper.data.size().await.unwrap();
        let second = ends(second, "the second seal").await;

        assert_message(&refused(second), SEALED_ALREADY);
        assert_eq!(set.upper.data.size().await.unwrap(), len, "{layout:?}");
        open_file_ro(set.upper.data.clone()).await.unwrap();
    }
}

#[tokio::test]
async fn a_dropped_seal_that_has_started_runs_to_its_end() {
    for fails in [false, true] {
        let set = set(RwLayout::LogStructured).await;
        set.data.hold_next(Call::Write);
        let file = set.file.clone();
        let seal = tokio::spawn(async move { file.close_seal().await });
        set.data.reached().await;
        set.data.fail_write.store(fails, Ordering::SeqCst);
        seal.abort();
        assert!(seal.await.unwrap_err().is_cancelled());

        let mut measured = Box::pin(set.file.sync_for_undo(Duration::from_secs(60)));
        assert!(run_a_while(&mut measured).await.is_none());
        set.data.release.notify_one();

        let measured = ends(measured, "sync_for_undo").await;
        assert_message(&refused(measured), "sync_for_undo: the file is sealed");
        assert_reads_end(&set.file, "after the seal").await;
        assert!(
            !ends(set.file.stop_writes_if_unwritten(), "a stop")
                .await
                .unwrap()
        );
        assert_eq!(open_file_ro(set.upper.data.clone()).await.is_ok(), !fails);
    }
}

/// Records that the walk of a seal meets in more than two windows and that the merge joins
/// to the largest length, and more records than one write of the index holds. The digest is
/// that of the file that a seal with one walk and one merge of the whole list makes.
#[tokio::test]
async fn a_seal_of_many_records_writes_the_same_file() {
    let upper = Upper::new();
    create_file_rw(upper.info(RwLayout::LogStructured, 1024 * MIB))
        .await
        .unwrap();
    let mut records = Vec::new();
    // Joined: each follows the one before it, in the image and in the file.
    for n in 0..10_000 {
        records.push(SegmentMapping::new(n * 4, 4, 8 + n * 4, false, 0));
    }
    // Zeros that follow each other, then records that follow only in the image.
    for n in 0..5_000 {
        records.push(SegmentMapping::new(40_000 + n * 4, 4, 8, true, 0));
    }
    for n in 0..5_000 {
        records.push(SegmentMapping::new(60_000 + n * 4, 4, 8, false, 0));
    }
    // Apart from each other.
    for n in 0..70_000 {
        records.push(SegmentMapping::new(100_000 + n * 16, 8, 8, false, 0));
    }
    upper.write_records(&records);
    upper.set_data_len(4096 + 40_000 * 512);
    let file = upper.open(vec![]).await.unwrap();

    file.close_seal().await.unwrap();

    let size = usize::try_from(upper.data.size().await.unwrap()).unwrap();
    let mut bytes = upper.data.read_at(0, size).await.unwrap().to_vec();
    // The digest is pinned with `UPPER_UUID`: the header and the trailer get it here.
    let (own, pinned) = (upper.uuid.to_string(), UPPER_UUID.to_string());
    let mut places = 0;
    for at in 0..=size - own.len() {
        if bytes[at..].starts_with(own.as_bytes()) {
            bytes[at..at + own.len()].copy_from_slice(pinned.as_bytes());
            places += 1;
        }
    }
    assert_eq!(places, 2, "the uuid in the header and the trailer");
    let digest: String = Sha256::digest(&bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert_eq!(
        format!("{size} {digest}"),
        "21688320 d6ff79e5a67cd1cc5cea92cddafba446d483f8d62ebd900bcc0ad4b15c9e43dd"
    );
}

/// The size and the digest of a file.
async fn state(file: &LocalFile) -> (u64, String) {
    let size = file.size().await.unwrap();
    let bytes = file
        .read_at(0, usize::try_from(size).unwrap())
        .await
        .unwrap();
    let digest = Sha256::digest(&bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    (size, digest)
}

/// The newer of two records at the last offset that a record can have cuts the older one,
/// and the part that is left starts past that offset. Their data places are apart, so the
/// join does not take the part back. It comes after more records than one write of the
/// index holds.
#[tokio::test]
async fn a_seal_that_refuses_a_record_writes_nothing() {
    let last = (1 << 50) - 1;
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    upper.set_virtual_size((1 << 59) + MIB);
    let mut records: Vec<_> = (0..70_000)
        .map(|n| SegmentMapping::new(n * 16, 8, 8, false, 0))
        .collect();
    records.push(SegmentMapping::new(last, 2, 8, false, 0));
    records.push(SegmentMapping::new(last, 1, 16, false, 0));
    upper.write_records(&records);
    upper.set_data_len(17 * 512);
    let file = upper.open(vec![]).await.unwrap();
    let data = state(&upper.data).await;
    let index = state(&upper.index).await;

    file.close_seal().await.unwrap_err();

    assert_eq!(state(&upper.data).await, data, "the data file");
    assert_eq!(state(&upper.index).await, index, "the index file");
}
