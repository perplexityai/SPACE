//! Tests of single checks of `close_seal`, `stop_writes_if_unwritten` and a write in
//! pieces. They are not in the ported source.

use super::port_readwrite_open::{BLOCK, MIB, Upper};
use super::sealed::{open_file_ro, open_files_ro};
use crate::lsmt_file::error::{Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::stack::stack_files_from_unchecked;
use crate::lsmt_file::{
    LSMTFile, LSMTReadOnlyFile, LayerInfo, RwLayout, create_file_rw, open_file_rw,
};
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::SegmentMapping;
use async_trait::async_trait;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::sync::Notify;
use uuid::Uuid;
use zerocopy::{FromBytes, IntoBytes};

const LEN: usize = 4096;
const LAYOUTS: [RwLayout; 3] = [
    RwLayout::LogStructured,
    RwLayout::HybridLogStructured,
    RwLayout::Sparse,
];

#[derive(Default)]
struct Pool {
    bytes: Mutex<Vec<u8>>,
    running: AtomicUsize,
    none: Notify,
    go_on: Notify,
    landed: Notify,
    /// The largest size of the file, as on a full disk; 0 is no limit.
    room: AtomicUsize,
}

impl Pool {
    /// Writes `data`, or as much of it as there is room for and an error.
    fn store(&self, offset: u64, data: &[u8]) -> Result<usize> {
        let (Ok(mut bytes), Ok(start)) = (self.bytes.lock(), usize::try_from(offset)) else {
            bail!("the file cannot take the write");
        };
        let room = self.room.load(Ordering::SeqCst);
        let end = start + data.len();
        if room == 0 || end <= room {
            put(&mut bytes, offset, data);
            return Ok(data.len());
        }
        let fits = data.len().saturating_sub(end - room);
        if fits > 0 {
            put(&mut bytes, offset, &data[..fits]);
        }
        bail!("no space left")
    }
}

#[derive(Default)]
struct Stage {
    pool: Arc<Pool>,
    /// The writes to go until the one that is held, which counts too; 0 holds none.
    hold: AtomicUsize,
    held: Notify,
    fail_sync: AtomicBool,
    /// The next write that is not held stores all its bytes and gives an error.
    fail_after: AtomicBool,
}

/// `call`, or a failed test after 10 seconds.
pub(super) async fn ends<F: Future>(call: F, what: &str) -> F::Output {
    match tokio::time::timeout(Duration::from_secs(10), call).await {
        Ok(output) => output,
        Err(_) => panic!("did not end: {what}"),
    }
}

pub(super) fn poll_once<F: Future + ?Sized>(call: Pin<&mut F>) -> Poll<F::Output> {
    call.poll(&mut Context::from_waker(Waker::noop()))
}

/// Lets `call` and the tasks of the runtime run until the call ends or can only wait.
pub(super) async fn run_a_while<F: Future + Unpin>(call: &mut F) -> Option<F::Output> {
    for _ in 0..100 {
        if let Poll::Ready(output) = poll_once(Pin::new(&mut *call)) {
            return Some(output);
        }
        tokio::task::yield_now().await;
    }
    None
}

fn put(bytes: &mut Vec<u8>, offset: u64, data: &[u8]) {
    let start = usize::try_from(offset).unwrap();
    let end = start + data.len();
    if bytes.len() < end {
        bytes.resize(end, 0);
    }
    bytes[start..end].copy_from_slice(data);
}

impl Stage {
    fn bytes(&self) -> Vec<u8> {
        self.pool.bytes.lock().unwrap().clone()
    }

    /// Holds the `nth` write from now on, from 1.
    fn hold_write(&self, nth: usize) {
        self.hold.store(nth, Ordering::SeqCst);
    }

    /// Lets the held write go on and waits until its bytes are in the file.
    async fn land(&self) {
        self.pool.go_on.notify_one();
        ends(self.pool.landed.notified(), "the held write").await;
    }
}

#[async_trait]
impl VirtualFile for Stage {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let bytes = self.pool.bytes.lock().unwrap();
        let start = usize::try_from(offset).unwrap().min(bytes.len());
        let end = start.saturating_add(len).min(bytes.len());
        Ok(Bytes::copy_from_slice(&bytes[start..end]))
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        let left = self.hold.load(Ordering::SeqCst);
        if left > 0 {
            self.hold.store(left - 1, Ordering::SeqCst);
        }
        if left != 1 {
            self.pool.store(offset, data)?;
            if self.fail_after.swap(false, Ordering::SeqCst) {
                bail!("the stage fails this write after its bytes");
            }
            return Ok(data.len());
        }
        self.pool.running.fetch_add(1, Ordering::SeqCst);
        let pool = self.pool.clone();
        let data = data.to_vec();
        let task = tokio::spawn(async move {
            pool.go_on.notified().await;
            let stored = pool.store(offset, &data);
            pool.running.fetch_sub(1, Ordering::SeqCst);
            pool.none.notify_waiters();
            pool.landed.notify_one();
            stored
        });
        self.held.notify_one();
        task.await.unwrap()
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.pool.bytes.lock().unwrap().len() as u64)
    }

    async fn wait_for_pool_writes(&self) {
        loop {
            let none = self.pool.none.notified();
            if self.pool.running.load(Ordering::SeqCst) == 0 {
                return;
            }
            none.await;
        }
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        let size = usize::try_from(size).unwrap();
        self.pool.bytes.lock().unwrap().resize(size, 0);
        Ok(())
    }

    async fn sync(&self) -> Result<()> {
        if self.fail_sync.swap(false, Ordering::SeqCst) {
            bail!("the stage fails this sync");
        }
        Ok(())
    }
}

struct Set {
    data: Arc<Stage>,
    index: Arc<Stage>,
    file: Arc<LSMTFile>,
}

async fn set(layout: RwLayout) -> Set {
    let data = Arc::new(Stage::default());
    let index = Arc::new(Stage::default());
    let mut info = LayerInfo::new(data.clone(), Some(index.clone()), MIB);
    // A uuid of its own: an open waits for the write tasks of its uuid in this process.
    info.uuid = Uuid::now_v7();
    info.rw_layout = layout;
    let file = Arc::new(create_file_rw(info).await.unwrap());
    Set { data, index, file }
}

impl Set {
    async fn open(&self) -> Result<LSMTFile> {
        open_file_rw(self.data.clone(), Some(self.index.clone())).await
    }

    /// The first byte of each of `blocks` in the sealed data file, opened as a layer.
    async fn in_the_layer(&self, blocks: &[u64]) -> Vec<u8> {
        let layer = open_file_ro(self.data.clone()).await.unwrap();
        let mut found = Vec::new();
        for block in blocks {
            found.push(block_byte(&layer, *block).await);
        }
        found
    }
}

/// The byte that fills `block`; a block of more than one byte value fails the test.
async fn block_byte(file: &dyn VirtualFile, block: u64) -> u8 {
    let bytes = file.read_at(block * BLOCK, LEN).await.unwrap();
    assert_eq!(bytes.len(), LEN, "block {block}");
    assert!(
        bytes.iter().all(|byte| *byte == bytes[0]),
        "block {block} holds foreign bytes"
    );
    bytes[0]
}

async fn put_block(file: &LSMTFile, block: u64, byte: u8) -> Result<usize> {
    file.write_at(block * BLOCK, &[byte; LEN]).await
}

fn digest_of(bytes: &[u8]) -> String {
    format!("sha256:{}", hex::encode(Sha256::digest(bytes)))
}

/// A sealed layer with the byte 9 in block 9.
async fn lower() -> LSMTReadOnlyFile {
    let lower = set(RwLayout::LogStructured).await;
    put_block(&lower.file, 9, 9).await.unwrap();
    lower.file.close_seal().await.unwrap();
    let data: Arc<dyn VirtualFile> = lower.data.clone();
    open_files_ro(&[data]).await.unwrap()
}

impl Set {
    /// Seals this file after a write or a flush that failed. The seal may be refused. Where it
    /// says Ok, the layer opens, has `blocks`, gives for `failed` what this file gives, and
    /// has the digest and the size that the seal names.
    async fn seal_after_a_failure(&self, blocks: &[(u64, u8)], failed: u64, case: &str) {
        let live = block_byte(&*self.file, failed).await;
        let sealed = match ends(self.file.close_seal(), "the seal").await {
            Ok(sealed) => sealed,
            Err(err) => {
                println!("{case}: the seal is refused: {err:?}");
                return;
            }
        };
        println!("{case}: the seal says Ok, digest: {}", sealed.is_some());
        for (block, byte) in blocks {
            assert_eq!(
                self.in_the_layer(&[*block]).await,
                [*byte],
                "{case}: {block}"
            );
        }
        assert_eq!(self.in_the_layer(&[failed]).await, [live], "{case}: failed");
        let bytes = self.data.bytes();
        assert_eq!(bytes.len() % 512, 0, "{case}: the size of the layer");
        if let Some(sealed) = sealed {
            assert_eq!(sealed.digest, digest_of(&bytes), "{case}");
            assert_eq!(sealed.size, bytes.len() as u64, "{case}");
        }
    }
}

/// The mappings of an upper over one lower layer have the tag 1 in memory.
#[tokio::test]
async fn the_records_of_a_stacked_upper_have_the_tag_0() {
    let set = set(RwLayout::LogStructured).await;
    let stacked = stack_files_from_unchecked(&set.file, &lower().await)
        .await
        .unwrap();
    put_block(&stacked, 0, 1).await.unwrap();
    put_block(&stacked, 1, 2).await.unwrap();
    stacked.close_seal().await.unwrap();
    let record = DiskSegmentMapping::from_memory(&SegmentMapping::new(0, 16, 8, false, 0)).unwrap();
    let bytes = set.data.bytes();
    assert_eq!(&bytes[3 * LEN..3 * LEN + 16], record.as_bytes());
    assert_eq!(set.in_the_layer(&[0, 1, 9]).await, [1, 2, 0]);
}

/// A stop is dropped while it waits for the range of a write.
#[tokio::test]
async fn a_dropped_stop_changes_nothing() {
    for layout in LAYOUTS {
        let set = set(layout).await;
        set.data.hold_write(1);
        let mut write = Box::pin(put_block(&set.file, 0, 1));
        assert!(poll_once(write.as_mut()).is_pending());
        ends(set.data.held.notified(), "the hold").await;
        let mut stop = Box::pin(set.file.stop_writes_if_unwritten());
        assert!(poll_once(stop.as_mut()).is_pending());
        // This one waits behind the stop, and must be woken by its drop.
        let mut behind = Box::pin(put_block(&set.file, 5, 5));
        assert!(poll_once(behind.as_mut()).is_pending());
        drop(stop);
        // A log upper holds its index over the write, so there it waits for that too.
        if layout == RwLayout::LogStructured {
            set.data.land().await;
            ends(behind, "the write behind the stop").await.unwrap();
        } else {
            ends(behind, "the write behind the stop").await.unwrap();
            set.data.land().await;
        }
        ends(write, "the held write").await.unwrap();
        ends(put_block(&set.file, 1, 2), "a later write")
            .await
            .unwrap();
        let stopped = ends(set.file.stop_writes_if_unwritten(), "a second stop").await;
        assert!(!stopped.unwrap(), "{layout:?}");
        ends(set.file.close_seal(), "the seal").await.unwrap();
        assert_eq!(set.in_the_layer(&[0, 1, 5]).await, [1, 2, 5], "{layout:?}");
    }
}

/// A stop of an empty file is dropped while it waits for the pool.
#[tokio::test]
async fn a_stop_dropped_in_the_wait_for_the_pool_gives_the_ranges_back() {
    let set = set(RwLayout::LogStructured).await;
    let header = set.data.bytes();
    set.data.hold_write(1);
    drop_after_one_poll(set.data.write_at(0, &header));
    drop_after_one_poll(set.file.stop_writes_if_unwritten());
    let mut again = Box::pin(set.file.stop_writes_if_unwritten());
    assert!(poll_once(again.as_mut()).is_pending());
    set.data.land().await;
    assert!(ends(again, "a second stop").await.unwrap());
    let late = ends(put_block(&set.file, 0, 1), "a write after the stop").await;
    late.unwrap_err();
}

/// Polls `call` once, which must not end, and drops it.
fn drop_after_one_poll<F: Future>(call: F) {
    let mut call = Box::pin(call);
    assert!(poll_once(call.as_mut()).is_pending());
}

/// On an empty file the stop holds every range when the seal comes. One of the two wins,
/// and never both.
#[tokio::test]
async fn a_seal_that_meets_a_running_stop_on_an_empty_file() {
    let set = set(RwLayout::LogStructured).await;
    let header = set.data.bytes();
    set.data.hold_write(1);
    drop_after_one_poll(set.data.write_at(0, &header));
    let mut stop = Box::pin(set.file.stop_writes_if_unwritten());
    assert!(poll_once(stop.as_mut()).is_pending());
    // It passes the first look at the flags and waits for its range.
    let mut write = Box::pin(put_block(&set.file, 0, 1));
    assert!(poll_once(write.as_mut()).is_pending());
    let mut seal = Box::pin(set.file.close_seal());
    let early = match poll_once(seal.as_mut()) {
        Poll::Ready(sealed) => Some(sealed),
        Poll::Pending => None,
    };
    set.data.land().await;
    let stopped = ends(stop, "the stop").await.unwrap();
    let sealed = match early {
        Some(sealed) => sealed,
        None => ends(seal, "the seal").await,
    };
    assert_ne!(stopped, sealed.is_ok(), "both or none of the two won");
    let written = ends(write, "the write").await;
    assert!(written.is_err(), "a write was let in after the end");
    if sealed.is_ok() {
        assert_eq!(set.in_the_layer(&[0]).await, [0]);
    }
}

/// How an append to the index file fails: with none, half or all of its bytes in the file.
const FAULTS: [&str; 3] = ["none", "half", "all"];

fn fail_next_record(index: &Stage, fault: &str) {
    let len = index.bytes().len();
    match fault {
        "none" => index.pool.room.store(len, Ordering::SeqCst),
        "half" => index.pool.room.store(len + 8, Ordering::SeqCst),
        _ => index.fail_after.store(true, Ordering::SeqCst),
    }
}

/// The first write of a file fails after its bytes. The file is not one that took no write.
#[tokio::test]
async fn a_stop_after_a_failed_first_write_says_false() {
    for layout in LAYOUTS {
        let case = format!("{layout:?}");
        let set = set(layout).await;
        set.data.fail_after.store(true, Ordering::SeqCst);
        assert!(put_block(&set.file, 0, 1).await.is_err(), "{case}");
        assert!(
            !set.file.stop_writes_if_unwritten().await.unwrap(),
            "{case}"
        );
        let mut want = Vec::new();
        if put_block(&set.file, 2, 3).await.is_ok() {
            want.push((2, 3));
        }
        set.seal_after_a_failure(&want, 0, &case).await;
    }
}

/// The seal waits for a write that is in flight; the record of that write fails. The seal is
/// refused, writes nothing, and the file opens again with the write before it.
#[tokio::test]
async fn a_seal_that_waits_for_a_write_whose_record_fails_is_refused() {
    for layout in LAYOUTS {
        for fault in FAULTS {
            let case = format!("{layout:?}, {fault}");
            let set = set(layout).await;
            put_block(&set.file, 9, 9).await.unwrap();
            fail_next_record(&set.index, fault);
            set.data.hold_write(1);
            let mut write = Box::pin(put_block(&set.file, 0, 1));
            assert!(run_a_while(&mut write).await.is_none(), "{case}");
            let mut seal = Box::pin(set.file.close_seal());
            assert!(run_a_while(&mut seal).await.is_none(), "{case}");
            set.data.land().await;
            let landed = set.data.bytes();
            let both = async { tokio::join!(write, seal) };
            let (written, sealed) = ends(both, "the write and the seal").await;
            assert!(written.is_err(), "{case}: the write");
            assert!(sealed.is_err(), "{case}: the seal");
            assert!(set.data.bytes() == landed, "{case}: the seal wrote");
            set.index.pool.room.store(0, Ordering::SeqCst);

            let again = set.open().await.unwrap();
            assert_eq!(block_byte(&again, 9).await, 9, "{case}");
            assert!([0, 1].contains(&block_byte(&again, 0).await), "{case}");
            ends(again.close_seal(), "the second seal").await.unwrap();
            assert_eq!(set.in_the_layer(&[9]).await, [9], "{case}");
        }
    }
}

/// A sync fails between two pieces of one write: the write is refused and its second piece
/// does not reach the file. A log upper is left out: its first piece holds the lock of the
/// index, so the sync cannot run between the two.
#[tokio::test]
async fn a_later_piece_after_a_failed_sync_is_refused() {
    for layout in [RwLayout::HybridLogStructured, RwLayout::Sparse] {
        let set = set(layout).await;
        set.file.set_max_io_size(LEN).unwrap();
        let mut data = vec![1; LEN];
        data.extend_from_slice(&[2; LEN]);
        set.data.hold_write(1);
        let mut write = Box::pin(set.file.write_at(0, &data));
        assert!(run_a_while(&mut write).await.is_none(), "{layout:?}");
        set.data.fail_sync.store(true, Ordering::SeqCst);
        assert!(ends(set.file.sync(), "the sync").await.is_err());
        set.data.land().await;
        let written = ends(write, "the write").await;
        assert!(written.is_err(), "{layout:?}: a later piece was let in");
        assert_eq!(block_byte(&*set.file, 1).await, 0, "{layout:?}");
        assert!(set.file.close_seal().await.is_err(), "{layout:?}");
    }
}

/// A zeroed mapping of a write file can keep the place of its block. The sealed records
/// name none, and so two zeroed neighbours become one record. A reader drops the place of a
/// zeroed record when it loads it, so the bytes of the sealed file are read here.
#[tokio::test]
async fn a_zeroed_mapping_is_sealed_with_no_place_in_its_record() {
    let upper = Upper::created(RwLayout::HybridLogStructured, MIB).await;
    upper.data.truncate(5 * BLOCK).await.unwrap();
    upper.write_records(&[
        SegmentMapping::new(0, 8, 8, false, 0),
        SegmentMapping::new(8, 8, 16, true, 0),
        SegmentMapping::new(16, 8, 32, true, 0),
    ]);
    let file = upper.open(vec![]).await.unwrap();
    file.close_seal().await.unwrap();

    let bytes = std::fs::read(upper.data_path()).unwrap();
    let trailer =
        HeaderTrailer::read_from_bytes(&bytes[bytes.len() - LEN..][..size_of::<HeaderTrailer>()])
            .unwrap();
    let want: Vec<u8> = [
        SegmentMapping::new(0, 8, 8, false, 0),
        SegmentMapping::new(8, 16, NO_PHYSICAL_OFFSET, true, 0),
    ]
    .iter()
    .flat_map(|m| {
        DiskSegmentMapping::from_memory(m)
            .unwrap()
            .as_bytes()
            .to_vec()
    })
    .collect();
    assert_eq!(trailer.index_size.get(), 2);
    let at = usize::try_from(trailer.index_offset.get()).unwrap();
    assert_eq!(&bytes[at..at + want.len()], &want[..]);
}
