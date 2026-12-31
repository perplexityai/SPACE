//! Tests of a write whose future is dropped or whose pool call fails, and of the two
//! refusals of an open that go with them. They are not in the ported source.

use super::port_readonly::{chain, write_layer};
use super::port_readwrite_open::{BLOCK, MIB, Upper, assert_message, refused, until_waits};
use super::port_readwrite_write::{LAYOUTS, data_mapping, pattern, records_of, upper_mappings};
use super::sealed::{open_file_index, open_file_ro, open_files_ro};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{LSMTFile, RwLayout, create_file_rw, undo_unfinished_seal};
use async_trait::async_trait;
use bytes::Bytes;
use std::fs;
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, Semaphore};
use tokio::task::JoinHandle;
use uuid::Uuid;

/// A file of an upper whose next write can be held or made to fail. A held write goes on
/// after its future is dropped, as a task of the blocking pool does.
pub(super) struct Held {
    inner: Arc<LocalFile>,
    hold: AtomicBool,
    pub(super) reached: Notify,
    pub(super) release: Arc<Notify>,
    pub(super) landed: Arc<Notify>,
    /// The next write puts this many of its bytes into the file and returns an error.
    fail_after: Mutex<Option<usize>>,
    /// Every `sync` returns an error.
    fail_syncs: AtomicBool,
}

impl Held {
    pub(super) fn new(inner: Arc<LocalFile>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            hold: AtomicBool::new(false),
            reached: Notify::new(),
            release: Arc::new(Notify::new()),
            landed: Arc::new(Notify::new()),
            fail_after: Mutex::new(None),
            fail_syncs: AtomicBool::new(false),
        })
    }

    pub(super) fn hold_next_write(&self) {
        self.hold.store(true, Ordering::SeqCst);
    }

    pub(super) fn fail_next_write(&self, after: usize) {
        *self.fail_after.lock().unwrap() = Some(after);
    }

    pub(super) fn fail_syncs(&self) {
        self.fail_syncs.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl VirtualFile for Held {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        let failure = self.fail_after.lock().unwrap().take();
        if let Some(after) = failure {
            let part = data.get(..after.min(data.len())).unwrap_or_default();
            self.inner.write_at(offset, part).await?;
            bail!("the write failed");
        }
        if !self.hold.swap(false, Ordering::SeqCst) {
            return self.inner.write_at(offset, data).await;
        }
        let (inner, data) = (self.inner.clone(), data.to_vec());
        let (release, landed) = (self.release.clone(), self.landed.clone());
        let pool = tokio::spawn(async move {
            release.notified().await;
            let written = inner.write_at(offset, &data).await;
            landed.notify_one();
            written
        });
        self.reached.notify_one();
        pool.await.unwrap()
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.inner.truncate(size).await
    }

    async fn sync(&self) -> Result<()> {
        if self.fail_syncs.load(Ordering::SeqCst) {
            bail!("the sync failed");
        }
        self.inner.sync().await
    }
}

/// An upper that is open through two held files.
struct Set {
    upper: Upper,
    data: Arc<Held>,
    index: Arc<Held>,
    file: Arc<LSMTFile>,
}

async fn set(layout: RwLayout) -> Set {
    let upper = Upper::created(layout, MIB).await;
    let data = Held::new(upper.data.clone());
    let index = Held::new(upper.index.clone());
    let file = LSMTFile::open(data.clone(), Some(index.clone()), None, vec![])
        .await
        .unwrap();
    Set {
        upper,
        data,
        index,
        file: Arc::new(file),
    }
}

/// Starts a write, waits until `held` holds one of its pool calls and drops its future.
async fn dropped_write(set: &Set, held: &Held, offset: u64, data: Vec<u8>) {
    held.hold_next_write();
    let file = set.file.clone();
    let write = tokio::spawn(async move { file.write_at(offset, &data).await });
    held.reached.notified().await;
    write.abort();
    assert!(write.await.unwrap_err().is_cancelled());
}

/// Makes a second write while the dropped one is held, then lets the held call run. The
/// second write is acknowledged when this returns.
async fn write_beside(set: &Set, held: &Held, offset: u64, data: Vec<u8>) {
    let waits = set.file.waits();
    let file = set.file.clone();
    let second = tokio::spawn(async move { file.write_at(offset, &data).await });
    // The held call is let go when the second write is done, or waits for it.
    until_waits(&set.file, waits, || second.is_finished()).await;
    held.release.notify_one();
    held.landed.notified().await;
    let done = tokio::time::timeout(Duration::from_secs(10), second).await;
    done.expect("the second write did not end")
        .unwrap()
        .unwrap();
}

/// The bytes of the first `len` of `file`, which an open of the two files gives too.
async fn read_and_reopened(set: &Set, len: usize) -> Bytes {
    let read = set.file.read_at(0, len).await.unwrap();
    let reopened = set.upper.open(vec![]).await.unwrap();
    assert!(
        reopened.read_at(0, len).await.unwrap() == read,
        "an open of the two files does not give the bytes that a read gives"
    );
    read
}

fn block(bytes: &[u8], number: usize) -> &[u8] {
    bytes.chunks(4096).nth(number).unwrap()
}

#[tokio::test]
async fn a_write_after_a_dropped_write_is_not_written_over_by_it() {
    for layout in LAYOUTS {
        // The same block, and another one, which a log upper puts at the same place.
        for second_block in [0, 8] {
            let set = set(layout).await;
            set.file.write_at(0, &pattern(4096, 1)).await.unwrap();
            let (first, second) = (pattern(4096, 2), pattern(4096, 3));

            dropped_write(&set, &set.data, 0, first.clone()).await;
            write_beside(&set, &set.data, second_block * 4096, second.clone()).await;

            let bytes = read_and_reopened(&set, 65536).await;
            let number = usize::try_from(second_block).unwrap();
            assert!(block(&bytes, number) == second, "{layout:?} {second_block}");
            if second_block != 0 {
                assert!(block(&bytes, 0) == first, "{layout:?} {second_block}");
            }
        }
    }
}

#[tokio::test]
async fn a_dropped_write_of_two_pieces_runs_to_its_end_before_a_later_write() {
    for layout in LAYOUTS {
        let set = set(layout).await;
        set.file.set_max_io_size(4096).unwrap();
        let (first, second) = (pattern(8192, 2), pattern(4096, 3));

        dropped_write(&set, &set.data, 0, first.clone()).await;
        write_beside(&set, &set.data, 4096, second.clone()).await;

        let bytes = read_and_reopened(&set, 8192).await;
        assert!(block(&bytes, 0) == block(&first, 0), "{layout:?}");
        assert!(block(&bytes, 1) == second, "{layout:?}");
    }
}

#[tokio::test]
async fn a_write_that_is_dropped_at_its_record_loses_no_later_write() {
    for layout in LAYOUTS {
        let set = set(layout).await;
        let (first, second) = (pattern(4096, 2), pattern(4096, 3));

        dropped_write(&set, &set.index, 0, first.clone()).await;
        write_beside(&set, &set.index, 8 * 4096, second.clone()).await;

        let bytes = read_and_reopened(&set, 65536).await;
        assert!(block(&bytes, 0) == first, "{layout:?}");
        assert!(block(&bytes, 8) == second, "{layout:?}");
    }
}

#[tokio::test]
async fn a_write_whose_record_failed_is_in_no_index() {
    for layout in LAYOUTS {
        let set = set(layout).await;
        set.index.fail_next_write(0);
        let err = refused(set.file.write_at(0, &pattern(4096, 2)).await);
        assert_message(&err, "the write failed");

        let bytes = read_and_reopened(&set, 4096).await;
        assert!(bytes.iter().all(|byte| *byte == 0), "{layout:?}");
    }
}

/// What a write gives after an append to the index file failed.
const NO_WRITE: &str = "an earlier append to the index file failed: no write is taken until \
                        the file is opened again";

#[tokio::test]
async fn after_a_failed_append_no_write_is_taken_until_the_file_is_opened_again() {
    // How many bytes of the two records of the failed write reach the index file.
    for landed in [0, 5, 16, 31, 32] {
        let set = set(RwLayout::HybridLogStructured).await;
        set.file.write_at(8192, &pattern(4096, 1)).await.unwrap();

        // One record for each side of the block that the upper holds.
        set.index.fail_next_write(landed);
        let failed = pattern(20480, 2);
        let err = refused(set.file.write_at(0, &failed).await);
        assert_message(&err, "the write failed");

        // A new block, and the block that would be written in place.
        let before = set.upper.data.size().await.unwrap();
        let bytes = set.file.read_at(0, 20480).await.unwrap();
        for offset in [32768, 8192] {
            let err = refused(set.file.write_at(offset, &pattern(4096, 3)).await);
            assert_message(&err, NO_WRITE);
        }
        assert_eq!(set.upper.data.size().await.unwrap(), before, "{landed}");
        assert!(
            set.file.read_at(0, 20480).await.unwrap() == bytes,
            "{landed}"
        );

        // The open takes the whole records, which name bytes of the failed write, and
        // cuts the part of one.
        let file = set.upper.open(vec![]).await.unwrap();
        let read = file.read_at(0, 20480).await.unwrap();
        let zeros = [0; 4096];
        for (number, record) in [(0, 0), (1, 0), (3, 1), (4, 1)] {
            let expected = match landed >= (record + 1) * 16 {
                true => block(&failed, number),
                false => &zeros[..],
            };
            assert!(block(&read, number) == expected, "{landed} {number}");
        }
        assert!(block(&read, 2) == block(&failed, 2), "{landed}");
        assert_eq!(records_of(&set.upper).len(), 1 + landed / 16, "{landed}");

        // What this open takes stays over the records of the failed write.
        let later = pattern(20480, 4);
        file.write_at(0, &later).await.unwrap();
        drop(file);
        let file = set.upper.open(vec![]).await.unwrap();
        assert!(file.read_at(0, 20480).await.unwrap() == later, "{landed}");
    }
}

#[tokio::test]
async fn a_write_that_waits_for_a_failed_write_is_refused() {
    let set = set(RwLayout::HybridLogStructured).await;
    set.file.write_at(8192, &pattern(4096, 1)).await.unwrap();

    // The first write is held at its data and then fails its append. The second one is of
    // the block that the upper holds: it would be written in place and add no record.
    set.data.hold_next_write();
    set.index.fail_next_write(0);
    let (file, failed) = (set.file.clone(), pattern(12288, 2));
    let first = tokio::spawn(async move { file.write_at(0, &failed).await });
    set.data.reached.notified().await;
    let waits = set.file.waits();
    let file = set.file.clone();
    let second = tokio::spawn(async move { file.write_at(8192, &pattern(4096, 3)).await });
    until_waits(&set.file, waits, || second.is_finished()).await;
    assert!(!second.is_finished(), "the second write did not wait");
    set.data.release.notify_one();

    assert_message(&refused(first.await.unwrap()), "the write failed");
    assert_message(&refused(second.await.unwrap()), NO_WRITE);
    let read = set.file.read_at(8192, 4096).await.unwrap();
    assert!(read == pattern(12288, 2)[8192..]);
}

#[tokio::test]
async fn a_write_beside_a_failed_append_adds_no_record() {
    let set = set(RwLayout::HybridLogStructured).await;

    set.data.hold_next_write();
    let file = set.file.clone();
    let beside = tokio::spawn(async move { file.write_at(32768, &pattern(4096, 3)).await });
    set.data.reached.notified().await;
    set.index.fail_next_write(16);
    let err = refused(set.file.write_at(0, &pattern(4096, 2)).await);
    assert_message(&err, "the write failed");
    set.data.release.notify_one();

    assert_message(&refused(beside.await.unwrap()), NO_WRITE);
    assert_eq!(records_of(&set.upper).len(), 1);
}

#[tokio::test]
async fn a_log_write_that_failed_keeps_its_place() {
    let set = set(RwLayout::LogStructured).await;
    set.data.fail_next_write(512);
    let err = refused(set.file.write_at(0, &pattern(4096, 2)).await);
    assert_message(&err, "the write failed");

    let data = pattern(4096, 3);
    set.file.write_at(4096, &data).await.unwrap();
    // The failed write had sectors 8 to 15 of the data file.
    assert_eq!(upper_mappings(&set.file).await, [data_mapping(8, 8, 16)]);
    let bytes = read_and_reopened(&set, 8192).await;
    assert!(block(&bytes, 1) == data);
}

#[tokio::test]
async fn an_open_refuses_a_mapping_that_ends_past_the_data_file() {
    // Sectors 8 to 15 of a data file of one header block, and, for a sparse upper, the
    // sectors past its virtual size.
    for (layout, sector) in [
        (RwLayout::LogStructured, 8),
        (RwLayout::HybridLogStructured, 8),
        (RwLayout::Sparse, (MIB + BLOCK) / 512),
    ] {
        let upper = Upper::created(layout, MIB).await;
        upper.write_records(&[data_mapping(0, 8, sector)]);
        let size = upper.data.size().await.unwrap();

        let err = refused(upper.open(vec![]).await);
        assert_message(
            &err,
            &format!(
                "the index file has a mapping that ends past the data file: 8 sectors at \
                 sector {sector} of a file of {size} bytes"
            ),
        );
    }
}

#[tokio::test]
async fn an_open_refuses_a_virtual_size_that_is_no_multiple_of_512() {
    const TEXT: &str = "the virtual size 4196 is not a multiple of 512 bytes";
    for layout in LAYOUTS {
        let upper = Upper::created(layout, MIB).await;
        upper.set_virtual_size(4196);
        let err = refused(upper.open(vec![]).await);
        assert_message(&err, TEXT);
    }

    let dir = tempfile::tempdir().unwrap();
    let layer: Arc<dyn VirtualFile> = write_layer(&dir, "layer", 4196, &[], Uuid::now_v7(), None);
    assert_message(&refused(open_file_ro(layer.clone()).await), TEXT);
    assert_message(&refused(open_file_index(layer.clone()).await), TEXT);
    let err = refused(open_files_ro(&[layer]).await);
    assert!(chain(&err).contains(TEXT), "{}", chain(&err));
}

/// An index file that can hold the reads of its header, and that holds its first cut. A held
/// cut goes on after its future is dropped, as a task of the blocking pool does.
struct CutGate {
    inner: Arc<LocalFile>,
    /// The reads of the header block that have begun, and the permits that let them go on.
    reads: AtomicUsize,
    read_on: Semaphore,
    cuts: AtomicUsize,
    cut_on: Arc<Notify>,
    cut_landed: Arc<Notify>,
}

impl CutGate {
    fn new(inner: Arc<LocalFile>, reads: usize) -> Arc<Self> {
        Arc::new(Self {
            inner,
            reads: AtomicUsize::new(0),
            read_on: Semaphore::new(reads),
            cuts: AtomicUsize::new(0),
            cut_on: Arc::new(Notify::new()),
            cut_landed: Arc::new(Notify::new()),
        })
    }

    fn cuts(&self) -> usize {
        self.cuts.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl VirtualFile for CutGate {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        if offset == 0 {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.read_on.acquire().await.unwrap().forget();
        }
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        if self.cuts.fetch_add(1, Ordering::SeqCst) != 0 {
            return self.inner.truncate(size).await;
        }
        let (inner, on) = (self.inner.clone(), self.cut_on.clone());
        let landed = self.cut_landed.clone();
        let pool = tokio::spawn(async move {
            on.notified().await;
            let cut = inner.truncate(size).await;
            landed.notify_one();
            cut
        });
        pool.await.unwrap()
    }

    async fn sync(&self) -> Result<()> {
        self.inner.sync().await
    }
}

/// An upper with one block of data and a part of a record after its records. Its uuid is its
/// own, so no other test counts under it.
async fn torn_upper() -> (Upper, Uuid) {
    let upper = Upper::new();
    let uuid = Uuid::now_v7();
    let mut info = upper.info(RwLayout::LogStructured, MIB);
    info.uuid = uuid;
    let file = create_file_rw(info).await.unwrap();
    file.write_at(0, &pattern(4096, 1)).await.unwrap();
    drop(file);
    fs::OpenOptions::new()
        .append(true)
        .open(upper.index_path())
        .unwrap()
        .write_all(&[0xff; 5])
        .unwrap();
    (upper, uuid)
}

fn spawn_open(upper: &Upper, index: &Arc<CutGate>) -> JoinHandle<Result<LSMTFile>> {
    let (data, index) = (upper.data.clone(), index.clone());
    tokio::spawn(async move { LSMTFile::open(data, Some(index), None, vec![]).await })
}

/// Gives the other tasks their turns until `done`. The limit is for a failed test.
pub(super) async fn until(what: &str, done: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !done() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect(what);
}

#[tokio::test]
async fn the_cut_of_a_dropped_open_removes_no_record_of_a_later_open() {
    let (upper, uuid) = torn_upper().await;
    let index = CutGate::new(upper.index.clone(), 100);

    let first = spawn_open(&upper, &index);
    until("no cut began", || index.cuts() == 1).await;
    first.abort();
    assert!(first.await.err().unwrap().is_cancelled());

    let second = spawn_open(&upper, &index);
    until("the second open neither ended nor waited", || {
        second.is_finished() || LSMTFile::waiting_opens(uuid) == 1
    })
    .await;
    let early = second.is_finished();
    if !early {
        index.cut_on.notify_one();
    }
    let file = second.await.unwrap().unwrap();
    file.write_at(8 * 4096, &pattern(4096, 2)).await.unwrap();
    if early {
        index.cut_on.notify_one();
    }
    index.cut_landed.notified().await;
    drop(file);

    let file = upper.open(vec![]).await.unwrap();
    let bytes = file.read_at(0, 9 * 4096).await.unwrap();
    assert!(block(&bytes, 0) == pattern(4096, 1));
    assert!(block(&bytes, 8) == pattern(4096, 2), "a record is lost");
    assert!(!early, "the second open did not wait for the cut");
}

#[tokio::test]
async fn two_opens_of_a_torn_upper_are_not_in_the_cut_together() {
    let (upper, uuid) = torn_upper().await;
    let index = CutGate::new(upper.index.clone(), 0);

    let opens = [spawn_open(&upper, &index), spawn_open(&upper, &index)];
    // Both are held at the header of the index file, or one of them waits for the other.
    until("the two opens did not start", || {
        let reads = index.reads.load(Ordering::SeqCst);
        reads == 2 || (reads == 1 && LSMTFile::waiting_opens(uuid) == 1)
    })
    .await;
    index.read_on.add_permits(100);
    until("the two opens did not come to the cut", || {
        index.cuts() == 2 || (index.cuts() == 1 && LSMTFile::waiting_opens(uuid) == 1)
    })
    .await;
    let inside = index.cuts();
    index.cut_on.notify_one();
    for open in opens {
        open.await.unwrap().unwrap();
    }
    assert_eq!(inside, 1, "two opens were inside the cut");
}

#[tokio::test]
async fn a_dropped_open_that_cuts_nothing_does_not_hold_the_next_open() {
    let (upper, _) = torn_upper().await;
    drop(upper.open(vec![]).await.unwrap());
    let index = CutGate::new(upper.index.clone(), 0);

    let first = spawn_open(&upper, &index);
    until("no header was read", || {
        index.reads.load(Ordering::SeqCst) == 1
    })
    .await;
    first.abort();
    assert!(first.await.err().unwrap().is_cancelled());

    let second = tokio::time::timeout(Duration::from_secs(10), upper.open(vec![]));
    second.await.expect("the next open waits").unwrap();
    assert_eq!(index.cuts(), 0);
}

#[tokio::test]
async fn an_undo_changes_nothing_while_an_open_is_at_its_index_header() {
    let (upper, uuid) = torn_upper().await;
    let file = upper.open(vec![]).await.unwrap();
    let limit = Duration::from_secs(10);
    let (data_len, index_len) = file.sync_for_undo(limit).await.unwrap();
    drop(file);
    // A seal that did not end left a block past the recorded length.
    fs::OpenOptions::new()
        .append(true)
        .open(upper.data_path())
        .unwrap()
        .write_all(&[0xff; 4096])
        .unwrap();
    let len = || fs::metadata(upper.data_path()).unwrap().len();
    let index = CutGate::new(upper.index.clone(), 0);

    let open = spawn_open(&upper, &index);
    until("no header was read", || {
        index.reads.load(Ordering::SeqCst) == 1
    })
    .await;
    let (data, plain) = (upper.data.clone(), upper.index.clone());
    let undo =
        tokio::spawn(
            async move { undo_unfinished_seal(data, Some(plain), data_len, index_len).await },
        );
    until("the undo neither ended nor waited", || {
        undo.is_finished() || LSMTFile::waiting_opens(uuid) == 1
    })
    .await;
    assert_eq!(len(), data_len + 4096, "the undo did not wait for the open");

    index.read_on.add_permits(100);
    open.await.unwrap().unwrap();
    assert!(undo.await.unwrap().unwrap());
    assert_eq!(len(), data_len);
}

/// A data file that holds its second `size`: the first one that an open asks for after it
/// has read the header.
struct SizeGate {
    inner: Arc<LocalFile>,
    sizes: AtomicUsize,
    reached: Notify,
    release: Notify,
}

#[async_trait]
impl VirtualFile for SizeGate {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        if self.sizes.fetch_add(1, Ordering::SeqCst) == 1 {
            self.reached.notify_one();
            self.release.notified().await;
        }
        self.inner.size().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.inner.truncate(size).await
    }
}

/// Holds an open of an upper, calls `beside` on an object of the upper that was made before,
/// and says whether that call ended while the open was held.
async fn ends_beside_a_held_open<F, Fut>(layout: RwLayout, beside: F) -> bool
where
    F: FnOnce(LSMTFile) -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    let upper = Upper::new();
    let uuid = Uuid::now_v7();
    let mut info = upper.info(layout, MIB);
    info.uuid = uuid;
    let file = create_file_rw(info).await.unwrap();
    file.write_at(0, &pattern(4096, 1)).await.unwrap();

    let data = Arc::new(SizeGate {
        inner: upper.data.clone(),
        sizes: AtomicUsize::new(0),
        reached: Notify::new(),
        release: Notify::new(),
    });
    let (gate, index) = (data.clone(), upper.index.clone());
    let open = tokio::spawn(async move { LSMTFile::open(gate, Some(index), None, vec![]).await });
    data.reached.notified().await;
    let call = tokio::spawn(beside(file));
    until("the call neither ended nor waited", || {
        call.is_finished() || LSMTFile::waiting_opens(uuid) == 1
    })
    .await;
    let early = call.is_finished();

    data.release.notify_one();
    let opened = open.await.unwrap();
    // A seal that did not wait leaves a sealed file, which the held open then refuses.
    if !early {
        opened.unwrap();
    }
    call.await.unwrap();
    early
}

#[tokio::test]
async fn a_write_through_another_object_waits_for_an_open() {
    let mut early = Vec::new();
    for layout in LAYOUTS {
        let write = |file: LSMTFile| async move {
            file.write_at(8192, &pattern(4096, 2)).await.unwrap();
        };
        early.push(ends_beside_a_held_open(layout, write).await);
    }
    assert_eq!(early, [false; 3], "a write ran beside an open");
}

#[tokio::test]
async fn a_seal_through_another_object_waits_for_an_open() {
    let mut early = Vec::new();
    for layout in LAYOUTS {
        let seal = |file: LSMTFile| async move {
            file.close_seal().await.unwrap();
        };
        early.push(ends_beside_a_held_open(layout, seal).await);
    }
    assert_eq!(early, [false; 3], "a seal ran beside an open");
}

/// An index file that holds its first cut after the cut is made.
struct HeldAfterCut {
    inner: Arc<LocalFile>,
    held: AtomicBool,
    reached: Notify,
    release: Notify,
}

#[async_trait]
impl VirtualFile for HeldAfterCut {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.inner.truncate(size).await?;
        if !self.held.swap(true, Ordering::SeqCst) {
            self.reached.notify_one();
            self.release.notified().await;
        }
        Ok(())
    }
}

/// Holds an open of an empty log-structured upper after it has cut its torn index file, calls `beside` on an object of the upper that was made before, and
/// says whether that call ended while the open was held.
async fn ends_beside_an_open_after_its_cut<F, Fut>(beside: F) -> bool
where
    F: FnOnce(LSMTFile) -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    let upper = Upper::new();
    let uuid = Uuid::now_v7();
    let mut info = upper.info(RwLayout::LogStructured, MIB);
    info.uuid = uuid;
    let file = create_file_rw(info).await.unwrap();
    fs::OpenOptions::new()
        .append(true)
        .open(upper.index_path())
        .unwrap()
        .write_all(&[0xff; 5])
        .unwrap();

    let gate = Arc::new(HeldAfterCut {
        inner: upper.index.clone(),
        held: AtomicBool::new(false),
        reached: Notify::new(),
        release: Notify::new(),
    });
    let (data, index) = (upper.data.clone(), gate.clone());
    let open = tokio::spawn(async move { LSMTFile::open(data, Some(index), None, vec![]).await });
    tokio::time::timeout(Duration::from_secs(10), gate.reached.notified())
        .await
        .expect("the open did not cut its index");
    let call = tokio::spawn(beside(file));
    until("the call neither ended nor waited", || {
        call.is_finished() || LSMTFile::waiting_opens(uuid) == 1
    })
    .await;
    let early = call.is_finished();

    gate.release.notify_one();
    let opened = open.await.unwrap();
    // A seal that did not wait can leave a file that the held open refuses.
    if !early {
        opened.unwrap();
    }
    call.await.unwrap();
    early
}

#[tokio::test]
async fn a_write_and_a_seal_wait_for_an_open_that_has_cut_its_index() {
    let write = |file: LSMTFile| async move {
        file.write_at(0, &pattern(4096, 2)).await.unwrap();
    };
    let seal = |file: LSMTFile| async move {
        file.close_seal().await.unwrap();
    };
    let early = [
        ends_beside_an_open_after_its_cut(write).await,
        ends_beside_an_open_after_its_cut(seal).await,
    ];
    assert_eq!(early, [false; 2], "a write or a seal ran beside an open");
}
