//! Tests of `sync_for_undo` and `undo_unfinished_seal`, which are not in the source.

use super::port_readwrite_open::{MIB, Upper, assert_message, refused};
use super::port_readwrite_write::{LAYOUTS, pattern};
use super::sealed::open_file_ro;
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{FileError, Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{LSMTFile, RwLayout, UndoSyncError, create_file_rw, undo_unfinished_seal};
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::SegmentMapping;
use async_trait::async_trait;
use bytes::Bytes;
use std::error::Error;
use std::fs;
use std::future::Future;
use std::io;
use std::mem::size_of;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, watch};
use tokio::time::timeout;
use zerocopy::little_endian::U64;
use zerocopy::{FromBytes, IntoBytes};

const SIZE: usize = MIB as usize;
const LIMIT: Duration = Duration::from_secs(30);
const SHORT: Duration = Duration::from_millis(50);
/// Where a seal of the two written blocks of a hybrid upper ends: the data ends at byte
/// 12288, the index at 12800, and the trailer block starts at 16384.
const TAIL_END: u64 = 20480;

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Call {
    Write,
    Truncate,
    Size,
    Sync,
    Read,
}

/// A file that can hold one call until it is released, and can fail a call.
pub(super) struct Gate {
    inner: Arc<LocalFile>,
    held: parking_lot::Mutex<Option<Call>>,
    reached: Notify,
    release: Notify,
    /// The writes and truncates since `fail_from_here`, and the one that fails.
    calls: AtomicUsize,
    fail_at: AtomicUsize,
    /// The next write puts this many of its bytes into the file and returns an error.
    torn: AtomicUsize,
    fail_sync: AtomicBool,
    /// The syncs that pass before `fail_sync` counts.
    passing_syncs: AtomicUsize,
    /// The calls of every kind, and the one that fails.
    io_calls: AtomicUsize,
    io_fail_at: AtomicUsize,
}

impl Gate {
    pub(super) fn new(inner: Arc<LocalFile>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            held: parking_lot::Mutex::new(None),
            reached: Notify::new(),
            release: Notify::new(),
            calls: AtomicUsize::new(0),
            fail_at: AtomicUsize::new(usize::MAX),
            torn: AtomicUsize::new(usize::MAX),
            fail_sync: AtomicBool::new(false),
            passing_syncs: AtomicUsize::new(0),
            io_calls: AtomicUsize::new(0),
            io_fail_at: AtomicUsize::new(usize::MAX),
        })
    }

    pub(super) fn fail_from_here(&self, fail_at: usize) {
        self.calls.store(0, Ordering::SeqCst);
        self.fail_at.store(fail_at, Ordering::SeqCst);
    }

    /// Whether a call has failed since `fail_from_here`.
    fn has_failed(&self) -> bool {
        self.calls.load(Ordering::SeqCst) > self.fail_at.load(Ordering::SeqCst)
    }

    fn fails(&self) -> bool {
        self.calls.fetch_add(1, Ordering::SeqCst) == self.fail_at.load(Ordering::SeqCst)
    }

    pub(super) fn hold(&self, call: Call) {
        *self.held.lock() = Some(call);
    }

    /// Returns when the held call has come.
    pub(super) async fn reached(&self) {
        self.reached.notified().await;
    }

    pub(super) fn release(&self) {
        self.release.notify_one();
    }

    pub(super) fn fail_syncs(&self) {
        self.fail_sync.store(true, Ordering::SeqCst);
    }

    /// Every sync after the next `count` fails.
    pub(super) fn fail_syncs_after(&self, count: usize) {
        self.passing_syncs.store(count, Ordering::SeqCst);
        self.fail_syncs();
    }

    pub(super) fn fail_next_call(&self) {
        let next = self.io_calls.load(Ordering::SeqCst);
        self.io_fail_at.store(next, Ordering::SeqCst);
    }

    fn io(&self) -> Result<()> {
        if self.io_calls.fetch_add(1, Ordering::SeqCst) == self.io_fail_at.load(Ordering::SeqCst) {
            bail!("the call failed");
        }
        Ok(())
    }

    async fn pass(&self, call: Call) {
        let held = {
            let mut held = self.held.lock();
            let is_held = *held == Some(call);
            if is_held {
                *held = None;
            }
            is_held
        };
        if held {
            self.reached.notify_one();
            self.release.notified().await;
        }
    }
}

#[async_trait]
impl VirtualFile for Gate {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.io()?;
        self.pass(Call::Read).await;
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.pass(Call::Write).await;
        self.io()?;
        let torn = self.torn.swap(usize::MAX, Ordering::SeqCst);
        if torn != usize::MAX {
            let part = data.get(..torn).unwrap_or_default();
            self.inner.write_at(offset, part).await?;
            bail!("the write failed");
        }
        if self.fails() {
            let part = data.get(..data.len() / 2).unwrap_or_default();
            self.inner.write_at(offset, part).await?;
            bail!("the write failed");
        }
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.pass(Call::Size).await;
        self.io()?;
        self.inner.size().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.pass(Call::Truncate).await;
        self.io()?;
        if self.fails() {
            bail!("the truncate failed");
        }
        self.inner.truncate(size).await
    }

    async fn sync(&self) -> Result<()> {
        self.pass(Call::Sync).await;
        self.io()?;
        let passes = self
            .passing_syncs
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok();
        if !passes && self.fail_sync.load(Ordering::SeqCst) {
            bail!("the sync failed");
        }
        self.inner.sync().await
    }

    async fn preallocate(&self, offset: u64, len: u64) -> Result<bool> {
        self.inner.preallocate(offset, len).await
    }

    async fn wait_for_pool_writes(&self) {
        self.inner.wait_for_pool_writes().await;
    }
}

#[derive(Clone, Copy, Debug)]
enum Shape {
    Plain(RwLayout),
    /// A hybrid upper that preallocates in chunks of this size, which is then the length
    /// of its data file.
    Preallocated(u64),
    /// A hybrid upper opened again, with bytes past its mapped end up to `TAIL_END`.
    Orphans,
}

/// The preallocated shapes have a seal that ends above, at and below the recorded length.
const SHAPES: [Shape; 7] = [
    Shape::Plain(RwLayout::LogStructured),
    Shape::Plain(RwLayout::HybridLogStructured),
    Shape::Plain(RwLayout::Sparse),
    Shape::Preallocated(16384),
    Shape::Preallocated(TAIL_END),
    Shape::Preallocated(65536),
    Shape::Orphans,
];

const LOG: Shape = Shape::Plain(RwLayout::LogStructured);
const PREALLOCATED: Shape = Shape::Preallocated(65536);

/// A write file with two written blocks, and the pair that `sync_for_undo` gave.
struct Written {
    upper: Upper,
    data: Arc<Gate>,
    file: LSMTFile,
    data_len: u64,
    index_len: Option<u64>,
    image: Vec<u8>,
}

async fn open_gated(upper: &Upper, data: &Arc<Gate>) -> LSMTFile {
    LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![])
        .await
        .unwrap()
}

async fn put(file: &LSMTFile, image: &mut [u8], at: usize, seed: usize) {
    let block = pattern(4096, seed);
    file.write_at(at as u64, &block).await.unwrap();
    image[at..at + 4096].copy_from_slice(&block);
}

async fn written(shape: Shape) -> Written {
    let layout = match shape {
        Shape::Plain(layout) => layout,
        Shape::Preallocated(_) | Shape::Orphans => RwLayout::HybridLogStructured,
    };
    // A uuid of its own: the mark of a failed undo stays with the uuid for the whole
    // process.
    let upper = Upper::new();
    let mut info = upper.info(layout, MIB);
    info.uuid = uuid::Uuid::now_v7();
    create_file_rw(info).await.unwrap();
    let data = Gate::new(upper.data.clone());
    let mut file = open_gated(&upper, &data).await;
    if let Shape::Preallocated(chunk) = shape {
        // The header block is before the chunk.
        file.set_prealloc_chunk_size(chunk - 4096);
    }
    let mut image = vec![0; SIZE];
    put(&file, &mut image, 0, 1).await;
    put(&file, &mut image, 8192, 2).await;
    if matches!(shape, Shape::Orphans) {
        drop(file);
        data.truncate(TAIL_END).await.unwrap();
        file = open_gated(&upper, &data).await;
    }
    let (data_len, index_len) = file.sync_for_undo(LIMIT).await.unwrap();
    assert_eq!(data_len, data.size().await.unwrap());
    if let Shape::Preallocated(chunk) = shape {
        assert_eq!(data_len, chunk, "nothing was preallocated");
    }
    Written {
        upper,
        data,
        file,
        data_len,
        index_len,
        image,
    }
}

async fn undo(upper: &Upper, data_len: u64, index_len: Option<u64>) -> Result<bool> {
    let index = index_len.map(|_| upper.index.clone() as Arc<dyn VirtualFile>);
    undo_unfinished_seal(upper.data.clone(), index, data_len, index_len).await
}

fn both(upper: &Upper) -> (Vec<u8>, Vec<u8>) {
    let data = fs::read(upper.data_path()).unwrap();
    (data, fs::read(upper.index_path()).unwrap_or_default())
}

async fn refused_with_no_change(
    upper: &Upper,
    data_len: u64,
    index_len: Option<u64>,
    message: &str,
) {
    let before = both(upper);
    assert_message(&refused(undo(upper, data_len, index_len).await), message);
    assert!(both(upper) == before, "a file was changed: {message}");
}

/// The upper opens, reads `image`, takes a write, and reads it after a second open.
async fn opens_and_writes(upper: &Upper, mut image: Vec<u8>, about: &str) {
    let file = upper.open(vec![]).await.unwrap();
    assert!(file.read_at(0, SIZE).await.unwrap() == image, "{about}");
    put(&file, &mut image, 16384, 3).await;
    file.sync().await.unwrap();
    drop(file);
    let file = upper.open(vec![]).await.unwrap();
    assert!(file.read_at(0, SIZE).await.unwrap() == image, "{about}");
}

#[tokio::test]
async fn a_seal_cut_off_at_any_of_its_writes_is_undone() {
    for shape in SHAPES {
        let about = format!("{shape:?}");
        let mut failures = 0;
        loop {
            let w = written(shape).await;
            w.data.fail_from_here(failures);
            let sealed = w.file.close_seal().await;
            drop(w.file);
            // A seal that fails on its own would fail again at every turn of this loop.
            assert!(
                sealed.is_ok() || w.data.has_failed(),
                "{about}: the seal failed and no call did: {:?}",
                sealed.err()
            );

            undo(&w.upper, w.data_len, w.index_len).await.unwrap();
            assert_eq!(w.upper.data.size().await.unwrap(), w.data_len, "{about}");
            let bytes = both(&w.upper);
            assert!(
                !undo(&w.upper, w.data_len, w.index_len).await.unwrap(),
                "{about}"
            );
            assert!(both(&w.upper) == bytes, "{about}");
            opens_and_writes(&w.upper, w.image, &about).await;

            if sealed.is_ok() {
                break;
            }
            failures += 1;
        }
        // The index, the pad to the trailer and the trailer.
        assert!(failures >= 3, "{about}: {failures}");
    }
}

#[tokio::test]
async fn a_sealed_file_with_a_damaged_index_is_undone_and_written_again() {
    for shape in SHAPES {
        let w = written(shape).await;
        w.file.close_seal().await.unwrap();
        drop(w.file);
        let end = w.upper.data.size().await.unwrap();
        let trailer = trailer_at(&w.upper, end - 4096).await;
        w.upper
            .data
            .write_at(trailer.index_offset.get(), &[0x5a; 32])
            .await
            .unwrap();
        refused(open_file_ro(w.upper.data.clone()).await);

        assert!(
            undo(&w.upper, w.data_len, w.index_len).await.unwrap(),
            "{shape:?}"
        );
        assert_eq!(w.upper.data.size().await.unwrap(), w.data_len, "{shape:?}");
        opens_and_writes(&w.upper, w.image, &format!("{shape:?}")).await;
    }
}

#[tokio::test]
async fn an_undo_where_no_seal_began_changes_nothing() {
    for shape in SHAPES {
        let w = written(shape).await;
        drop(w.file);
        let bytes = both(&w.upper);
        assert!(
            !undo(&w.upper, w.data_len, w.index_len).await.unwrap(),
            "{shape:?}"
        );
        if matches!(shape, Shape::Plain(RwLayout::Sparse)) {
            assert!(!undo(&w.upper, w.data_len, None).await.unwrap());
        }
        assert!(both(&w.upper) == bytes, "{shape:?}");
    }
}

#[tokio::test]
async fn an_undo_keeps_a_last_written_block_that_looks_like_a_trailer() {
    let w = written(LOG).await;
    w.file.close_seal().await.unwrap();
    let end = w.upper.data.size().await.unwrap();
    let trailer = w.upper.data.read_at(end - 4096, 4096).await.unwrap();

    for layout in LAYOUTS {
        for seal in [false, true] {
            let upper = Upper::created(layout, MIB).await;
            let file = upper.open(vec![]).await.unwrap();
            // The last block of the image, so that it ends the data file of a sparse
            // upper too.
            file.write_at(MIB - 4096, &trailer).await.unwrap();
            let (data_len, index_len) = file.sync_for_undo(LIMIT).await.unwrap();
            if seal {
                file.close_seal().await.unwrap();
            }
            drop(file);
            assert_eq!(undo(&upper, data_len, index_len).await.unwrap(), seal);

            let mut image = vec![0; SIZE];
            image[SIZE - 4096..].copy_from_slice(&trailer);
            opens_and_writes(&upper, image, &format!("{layout:?} {seal}")).await;
        }
    }
}

/// The guest's block has the id of this upper here, the closest that it can come to the
/// trailer of a seal. A record names it, so it is data, also after a seal that failed.
#[tokio::test]
async fn an_undo_after_a_failed_seal_keeps_a_mapped_last_block_with_the_id_of_the_upper() {
    let w = written(LOG).await;
    w.file.close_seal().await.unwrap();
    let end = w.upper.data.size().await.unwrap();
    let sealed = w.upper.data.read_at(end - 4096, 4096).await.unwrap();

    for layout in LAYOUTS {
        let mut failures = 0;
        loop {
            let about = format!("{layout:?} {failures}");
            let upper = Upper::new();
            let mut info = upper.info(layout, MIB);
            info.uuid = uuid::Uuid::now_v7();
            create_file_rw(info).await.unwrap();
            let mut forged = sealed.to_vec();
            let mut trailer = trailer_at(&w.upper, end - 4096).await;
            trailer.uuid = trailer_at(&upper, 0).await.uuid;
            forged[..size_of::<HeaderTrailer>()].copy_from_slice(trailer.as_bytes());

            let data = Gate::new(upper.data.clone());
            let file = open_gated(&upper, &data).await;
            // The last block of the image, so that it ends the data file of a sparse
            // upper too.
            file.write_at(MIB - 4096, &forged).await.unwrap();
            let (data_len, index_len) = file.sync_for_undo(LIMIT).await.unwrap();
            let bytes = fs::read(upper.data_path()).unwrap();
            assert!(bytes[..data_len as usize].ends_with(&forged), "{about}");
            data.fail_from_here(failures);
            let outcome = file.close_seal().await;
            drop(file);

            undo(&upper, data_len, index_len).await.unwrap();
            let mut image = vec![0; SIZE];
            image[SIZE - 4096..].copy_from_slice(&forged);
            opens_and_writes(&upper, image, &about).await;

            if outcome.is_ok() {
                break;
            }
            failures += 1;
        }
        assert!(failures > 0, "{layout:?}: no seal failed");
    }
}

#[tokio::test]
async fn a_record_that_was_added_after_the_lengths_is_refused_with_no_change() {
    for (shape, at) in [(LOG, 0usize), (PREALLOCATED, 32768)] {
        let w = written(shape).await;
        let index_len = w.index_len.unwrap();
        let mut image = w.image.clone();
        put(&w.file, &mut image, at, 9).await;
        drop(w.file);
        // The record is in the index file, and its bytes are not in the data file.
        let data = fs::read(w.upper.data_path()).unwrap();
        let new = pattern(4096, 9);
        let place = data
            .windows(4096)
            .position(|block| block == &new[..])
            .unwrap();
        w.upper
            .data
            .write_at(place as u64, &[0; 4096])
            .await
            .unwrap();

        let message = format!(
            "undo_unfinished_seal refused: the index file has {} bytes and not the recorded \
             {index_len}: it is not as it was when the lengths were recorded",
            index_len + 16
        );
        refused_with_no_change(&w.upper, w.data_len, w.index_len, &message).await;
    }
}

/// The shapes of an upper that appends: a log one, and a hybrid one with and without
/// preallocated space.
const APPENDED: [Shape; 3] = [
    LOG,
    Shape::Plain(RwLayout::HybridLogStructured),
    PREALLOCATED,
];

/// The lengths are recorded, one more block is written and synced, and the file is dropped
/// with no seal, as a process that dies leaves it. The image holds all three blocks.
async fn died_after_a_synced_write(shape: Shape) -> Written {
    let mut w = written(shape).await;
    drop(w.file);
    w.file = w.upper.open(vec![]).await.unwrap();
    let (data_len, index_len) = w.file.sync_for_undo(LIMIT).await.unwrap();
    (w.data_len, w.index_len) = (data_len, index_len);
    put(&w.file, &mut w.image, 32768, 9).await;
    w.file.sync().await.unwrap();
    w
}

#[tokio::test]
async fn a_write_synced_after_the_lengths_stays_when_the_undo_is_refused() {
    for shape in APPENDED {
        let w = died_after_a_synced_write(shape).await;
        drop(w.file);
        let index_len = w.index_len.unwrap();
        let message = format!(
            "undo_unfinished_seal refused: the index file has {} bytes and not the recorded \
             {index_len}: it is not as it was when the lengths were recorded",
            index_len + 32
        );
        refused_with_no_change(&w.upper, w.data_len, w.index_len, &message).await;
        let file = w.upper.open(vec![]).await.unwrap();
        assert!(file.read_at(0, SIZE).await.unwrap() == w.image, "{shape:?}");
    }
}

#[tokio::test]
async fn an_index_cut_in_the_middle_of_a_record_is_refused_with_nothing_cut() {
    for shape in APPENDED {
        // In the record of the later write, and in the last record before the lengths.
        for past_recorded in [8i64, -8] {
            let w = died_after_a_synced_write(shape).await;
            drop(w.file);
            let index_len = w.index_len.unwrap();
            let cut = index_len.checked_add_signed(past_recorded).unwrap();
            w.upper.index.truncate(cut).await.unwrap();
            let message = format!(
                "undo_unfinished_seal refused: the index file has {cut} bytes and not the \
                 recorded {index_len}: it is not as it was when the lengths were recorded"
            );
            refused_with_no_change(&w.upper, w.data_len, w.index_len, &message).await;
        }
    }
}

#[tokio::test]
async fn a_shorter_log_or_sparse_file_is_not_made_longer() {
    for shape in [LOG, Shape::Plain(RwLayout::Sparse)] {
        let w = written(shape).await;
        w.file.close_seal().await.unwrap();
        drop(w.file);
        // The file ends in a trailer of this upper, and a longer length is given for it.
        let sealed = w.upper.data.size().await.unwrap();
        assert!(trailer_at(&w.upper, sealed - 4096).await.verify_magic());
        let recorded = sealed + 4096;
        let message = not_cut_by_its_seal(sealed, recorded);
        refused_with_no_change(&w.upper, recorded, w.index_len, &message).await;
    }
}

#[tokio::test]
async fn sync_for_undo_waits_for_a_write_dropped_by_another_open_file() {
    let w = written(LOG).await;
    let other = w.upper.open(vec![]).await.unwrap();
    w.data.hold(Call::Write);
    let block = pattern(4096, 4);
    timeout(SHORT, w.file.write_at(16384, &block))
        .await
        .unwrap_err();
    drop(w.file);
    let mut lengths = pin!(other.sync_for_undo(LIMIT));
    assert!(
        timeout(SHORT, &mut lengths).await.is_err(),
        "it did not wait"
    );
    w.data.release.notify_one();
    let expected = (w.data_len + 4096, w.index_len.map(|len| len + 16));
    assert_eq!(lengths.await.unwrap(), expected);
}

/// A file whose next writes can be lost, with an error. It preallocates nothing.
struct Lossy {
    inner: Arc<LocalFile>,
    /// The next writes that put nothing into the file.
    lost: AtomicUsize,
    /// The write after them puts its bytes into the file and returns an error.
    torn: AtomicBool,
}

#[async_trait]
impl VirtualFile for Lossy {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        let lost = self.lost.load(Ordering::SeqCst);
        if lost > 0 {
            self.lost.store(lost - 1, Ordering::SeqCst);
            bail!("the write failed");
        }
        let written = self.inner.write_at(offset, data).await?;
        if self.torn.swap(false, Ordering::SeqCst) {
            bail!("the write failed");
        }
        Ok(written)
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

    async fn wait_for_pool_writes(&self) {
        self.inner.wait_for_pool_writes().await;
    }
}

/// Failed appends keep their places, so the data file of a hybrid upper can end far past
/// its last mapped byte after an open. The file of this test is sparse.
#[tokio::test]
async fn an_undo_takes_the_length_given_after_many_failed_appends() {
    const FAILED: usize = 1100;
    let upper = Upper::new();
    let mut info = upper.info(RwLayout::HybridLogStructured, 4 * MIB);
    info.uuid = uuid::Uuid::now_v7();
    create_file_rw(info).await.unwrap();
    let data = Arc::new(Lossy {
        inner: upper.data.clone(),
        lost: AtomicUsize::new(0),
        torn: AtomicBool::new(false),
    });
    let open = || LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![]);
    let file = open().await.unwrap();
    let first = pattern(4096, 1);
    file.write_at(0, &first).await.unwrap();
    let append = pattern(SIZE, 2);
    data.lost.store(FAILED, Ordering::SeqCst);
    for _ in 0..FAILED {
        file.write_at(MIB, &append).await.unwrap_err();
    }
    data.torn.store(true, Ordering::SeqCst);
    file.write_at(MIB, &append).await.unwrap_err();
    drop(file);
    let physical = data.size().await.unwrap();
    assert!(physical > FAILED as u64 * MIB, "{physical}");

    let file = open().await.unwrap();
    let (data_len, index_len) = file.sync_for_undo(LIMIT).await.unwrap();
    file.close_seal().await.unwrap();
    drop(file);

    assert!(undo(&upper, data_len, index_len).await.unwrap());
    let file = upper.open(vec![]).await.unwrap();
    assert!(file.read_at(0, 4096).await.unwrap() == first);
    assert!(file.read_at(MIB, SIZE).await.unwrap() == vec![0; SIZE]);
}

#[tokio::test]
async fn an_undo_refuses_a_header_that_no_writer_makes() {
    let w = written(LOG).await;
    drop(w.file);
    let header = trailer_at(&w.upper, 0).await;
    let mut both_flags = header;
    both_flags.set_sparse_rw();
    both_flags.set_hybrid_rw();
    put_trailer(&w.upper, 0, &both_flags).await;
    let message = "undo_unfinished_seal refused: invalid RW header: sparse and hybrid flags are \
                   both set";
    refused_with_no_change(&w.upper, w.data_len, w.index_len, message).await;
    let w = written(Shape::Plain(RwLayout::Sparse)).await;
    drop(w.file);
    w.upper.set_virtual_size(u64::MAX - 100);
    let message = "undo_unfinished_seal refused: sparse RW virtual size overflow";
    refused_with_no_change(&w.upper, w.data_len, w.index_len, message).await;
}

#[tokio::test]
async fn a_sparse_upper_without_an_index_file_is_undone() {
    let upper = Upper::created(RwLayout::Sparse, MIB).await;
    let data = upper.data.clone() as Arc<dyn VirtualFile>;
    let open = || LSMTFile::open(data.clone(), None, None, vec![]);
    let file = open().await.unwrap();
    let mut image = vec![0; SIZE];
    put(&file, &mut image, 0, 1).await;
    let (data_len, index_len) = file.sync_for_undo(LIMIT).await.unwrap();
    assert_eq!(index_len, None);
    file.close_seal().await.unwrap();
    drop(file);
    let undone = undo_unfinished_seal(data.clone(), None, data_len, None).await;
    assert!(undone.unwrap());
    assert_eq!(data.size().await.unwrap(), data_len);
    let file = open().await.unwrap();
    assert!(file.read_at(0, SIZE).await.unwrap() == image);
    put(&file, &mut image, 16384, 3).await;
    assert!(file.read_at(0, SIZE).await.unwrap() == image);
}

#[tokio::test]
async fn known_limit_an_undo_does_not_bring_back_a_block_that_was_written_in_place() {
    for shape in [Shape::Plain(RwLayout::HybridLogStructured), PREALLOCATED] {
        let mut w = written(shape).await;
        put(&w.file, &mut w.image, 0, 9).await;
        w.data.fail_from_here(1);
        refused(w.file.close_seal().await);
        drop(w.file);

        undo(&w.upper, w.data_len, w.index_len).await.unwrap();
        opens_and_writes(&w.upper, w.image, &format!("{shape:?}")).await;
    }
}

#[tokio::test]
async fn an_undo_refuses_what_it_cannot_check() {
    let w = written(LOG).await;
    drop(w.file);
    let (data_len, index_len) = (w.data_len, w.index_len.unwrap());
    assert_eq!((data_len, index_len), (12288, 4096 + 64));
    let upper = &w.upper;

    let longer = |recorded: u64| {
        format!(
            "undo_unfinished_seal refused: the index file has {index_len} bytes and not the recorded \
             {recorded}: it is not as it was when the lengths were recorded"
        )
    };
    // One record shorter and one record longer than the file.
    for recorded in [index_len - 16, index_len + 16] {
        refused_with_no_change(upper, data_len, Some(recorded), &longer(recorded)).await;
    }
    refused_with_no_change(
        upper,
        data_len,
        Some(index_len - 1),
        "undo_unfinished_seal refused: the recorded index length 4159 is not a header and whole \
         records",
    )
    .await;
    refused_with_no_change(
        upper,
        data_len - 512,
        w.index_len,
        "undo_unfinished_seal refused: the data of the file ends at byte 12288, past the recorded \
         length 11776",
    )
    .await;
    refused_with_no_change(
        upper,
        data_len + 4096,
        w.index_len,
        "undo_unfinished_seal refused: the data file has 12288 bytes, less than the recorded length \
         16384, and no seal of this upper cut it; it is not made longer",
    )
    .await;
    refused_with_no_change(
        upper,
        data_len,
        None,
        "undo_unfinished_seal refused: missing index file",
    )
    .await;
    assert_message(
        &refused(undo_unfinished_seal(upper.data.clone(), None, data_len, w.index_len).await),
        "undo_unfinished_seal refused: an index file and its recorded length go together",
    );
    let other = written(LOG).await;
    let block = other.upper.index.read_at(0, 4096).await.unwrap();
    let mut header = HeaderTrailer::read_from_bytes(&block[..size_of::<HeaderTrailer>()]).unwrap();
    header.uuid[0] ^= 1;
    let mut block = vec![0; 4096];
    block[..size_of::<HeaderTrailer>()].copy_from_slice(header.as_bytes());
    other.upper.index.write_at(0, &block).await.unwrap();
    let before = both(upper);
    let (data, index) = (upper.data.clone(), other.upper.index.clone());
    assert_message(
        &refused(undo_unfinished_seal(data, Some(index), data_len, w.index_len).await),
        "undo_unfinished_seal refused: the index file is not the one of this data file",
    );
    assert!(both(upper) == before);

    // A record that does not read.
    let records = upper.index.read_at(4096, 16).await.unwrap();
    upper.index.write_at(4096, &[0; 16]).await.unwrap();
    refused_with_no_change(
        upper,
        data_len,
        w.index_len,
        "undo_unfinished_seal refused: the index does not read: the index has a record \
         of length 0",
    )
    .await;
    upper.index.write_at(4096, &records).await.unwrap();

    // Headers that do not read.
    for (file, name) in [(&upper.index, "index"), (&upper.data, "data")] {
        let header = file.read_at(0, 4096).await.unwrap();
        file.write_at(0, &[0; 4096]).await.unwrap();
        let message =
            format!("undo_unfinished_seal refused: the header of the {name} file is not valid");
        refused_with_no_change(upper, data_len, w.index_len, &message).await;
        file.write_at(0, &header).await.unwrap();
    }
}

async fn trailer_at(upper: &Upper, offset: u64) -> HeaderTrailer {
    let block = upper.data.read_at(offset, 4096).await.unwrap();
    HeaderTrailer::read_from_bytes(&block[..size_of::<HeaderTrailer>()]).unwrap()
}

async fn put_trailer(upper: &Upper, offset: u64, trailer: &HeaderTrailer) {
    let mut block = vec![0; 4096];
    block[..size_of::<HeaderTrailer>()].copy_from_slice(trailer.as_bytes());
    upper.data.write_at(offset, &block).await.unwrap();
}

fn not_cut_by_its_seal(size: u64, data_len: u64) -> String {
    format!(
        "undo_unfinished_seal refused: the data file has {size} bytes, less than the recorded length \
         {data_len}, and no seal of this upper cut it; it is not made longer"
    )
}

#[tokio::test]
async fn a_shorter_hybrid_file_is_extended_only_for_a_trailer_of_this_upper_that_ends_it() {
    let w = written(PREALLOCATED).await;
    w.file.close_seal().await.unwrap();
    drop(w.file);
    assert_eq!(w.upper.data.size().await.unwrap(), TAIL_END);
    let own = trailer_at(&w.upper, TAIL_END - 4096).await;
    let message = not_cut_by_its_seal(TAIL_END, w.data_len);

    let mut foreign = own;
    foreign.uuid[0] ^= 1;
    let mut of_another_size = own;
    of_another_size.virtual_size = U64::new(2 * MIB);
    let mut ends_elsewhere = own;
    ends_elsewhere.index_size = U64::new(1000);
    for trailer in [foreign, of_another_size, ends_elsewhere] {
        put_trailer(&w.upper, TAIL_END - 4096, &trailer).await;
        refused_with_no_change(&w.upper, w.data_len, w.index_len, &message).await;
    }
    // A trailer that is written over in part.
    put_trailer(&w.upper, TAIL_END - 4096, &own).await;
    w.upper
        .data
        .write_at(TAIL_END - 4096, &[0; 8])
        .await
        .unwrap();
    refused_with_no_change(&w.upper, w.data_len, w.index_len, &message).await;
    // A file that is cut inside its mapped data.
    w.upper.data.truncate(8192).await.unwrap();
    let message = not_cut_by_its_seal(8192, w.data_len);
    refused_with_no_change(&w.upper, w.data_len, w.index_len, &message).await;
}

#[tokio::test]
async fn the_trailer_of_an_undone_seal_stays_and_is_refused_after_an_append() {
    let w = written(PREALLOCATED).await;
    w.file.close_seal().await.unwrap();
    drop(w.file);
    undo(&w.upper, w.data_len, w.index_len).await.unwrap();
    // The file was made longer again, and the old trailer is still in it.
    assert!(trailer_at(&w.upper, TAIL_END - 4096).await.verify_magic());

    // With nothing appended since, a cut to the end of the old trailer loses nothing.
    w.upper.data.truncate(TAIL_END).await.unwrap();
    assert!(undo(&w.upper, w.data_len, w.index_len).await.unwrap());
    assert_eq!(w.upper.data.size().await.unwrap(), w.data_len);

    // A seal that fails in part does not cut, and is undone over the old trailer.
    let data = Gate::new(w.upper.data.clone());
    let file = open_gated(&w.upper, &data).await;
    let (data_len, index_len) = file.sync_for_undo(LIMIT).await.unwrap();
    data.fail_from_here(1);
    refused(file.close_seal().await);
    drop(file);
    undo(&w.upper, data_len, index_len).await.unwrap();
    opens_and_writes(&w.upper, w.image.clone(), "after the second undo").await;

    // With a block appended since, the old trailer does not explain a shorter file.
    let (data_len, index_len) = {
        let file = w.upper.open(vec![]).await.unwrap();
        file.sync_for_undo(LIMIT).await.unwrap()
    };
    put_trailer(
        &w.upper,
        TAIL_END - 4096,
        &trailer_at(&w.upper, TAIL_END - 4096).await,
    )
    .await;
    w.upper.data.truncate(TAIL_END).await.unwrap();
    let message = not_cut_by_its_seal(TAIL_END, data_len);
    refused_with_no_change(&w.upper, data_len, index_len, &message).await;
}

#[tokio::test]
async fn a_torn_last_write_is_undone_to_the_recorded_lengths() {
    for shape in [LOG, Shape::Plain(RwLayout::HybridLogStructured)] {
        let w = written(shape).await;
        w.data.torn.store(700, Ordering::SeqCst);
        refused(w.file.write_at(16384, &pattern(4096, 4)).await);
        // The lengths after the failed write, which are no multiple of 512.
        let (torn_len, torn_index) = w.file.sync_for_undo(LIMIT).await.unwrap();
        assert_eq!(torn_len, w.data_len + 700, "{shape:?}");
        drop(w.file);

        // Before any undo the torn upper takes the write.
        opens_and_writes(&w.upper, w.image.clone(), &format!("{shape:?}")).await;

        let w = written(shape).await;
        w.data.torn.store(700, Ordering::SeqCst);
        refused(w.file.write_at(16384, &pattern(4096, 4)).await);
        drop(w.file);

        assert!(undo(&w.upper, w.data_len, w.index_len).await.unwrap());
        opens_and_writes(&w.upper, w.image, &format!("{shape:?}")).await;

        // A recorded length that is itself no multiple of 512 is taken as it is.
        let w = written(shape).await;
        w.data.torn.store(700, Ordering::SeqCst);
        refused(w.file.write_at(16384, &pattern(4096, 4)).await);
        let pair = w.file.sync_for_undo(LIMIT).await.unwrap();
        assert_eq!(pair, (torn_len, torn_index));
        w.file.close_seal().await.unwrap();
        drop(w.file);
        undo(&w.upper, pair.0, pair.1).await.unwrap();
        assert_eq!(w.upper.data.size().await.unwrap(), torn_len);
        opens_and_writes(&w.upper, w.image, &format!("{shape:?}")).await;
    }
}

/// The lengths of a torn upper are its real sizes, not the place of its next write, so
/// an undo after a process that died before its seal wrote a byte takes them.
#[tokio::test]
async fn an_undo_takes_the_lengths_of_a_torn_upper_whose_seal_wrote_nothing() {
    let w = written(LOG).await;
    w.data.torn.store(700, Ordering::SeqCst);
    refused(w.file.write_at(16384, &pattern(4096, 4)).await);
    drop(w.file);
    let file = w.upper.open(vec![]).await.unwrap();
    let (data_len, index_len) = file.sync_for_undo(LIMIT).await.unwrap();
    assert_eq!(data_len, w.data_len + 700);
    drop(file);

    assert!(!undo(&w.upper, data_len, index_len).await.unwrap());
    assert_eq!(w.upper.data.size().await.unwrap(), data_len);
    opens_and_writes(&w.upper, w.image, "after the undo").await;
}

#[tokio::test]
async fn a_failed_seal_of_a_torn_log_upper_is_undone_and_written_again() {
    for cut in [1, 513] {
        let mut failures = 0;
        loop {
            let about = format!("{cut} bytes, {failures} calls");
            let w = written(LOG).await;
            w.data.torn.store(cut, Ordering::SeqCst);
            refused(w.file.write_at(16384, &pattern(4096, 4)).await);
            let (data_len, index_len) = w.file.sync_for_undo(LIMIT).await.unwrap();
            assert_eq!(data_len, w.data_len + cut as u64, "{about}");
            w.data.fail_from_here(failures);
            let sealed = w.file.close_seal().await;
            drop(w.file);
            if sealed.is_ok() {
                break;
            }
            assert!(w.data.has_failed(), "{about}: {:?}", sealed.err());

            undo(&w.upper, data_len, index_len).await.unwrap();
            assert_eq!(w.upper.data.size().await.unwrap(), data_len, "{about}");
            opens_and_writes(&w.upper, w.image, &about).await;
            failures += 1;
        }
        // The index, the pad to the trailer and the trailer.
        assert!(failures >= 3, "{cut} bytes: {failures}");
    }
}

#[tokio::test]
async fn an_undo_that_stops_between_two_of_its_steps_is_made_again() {
    let mut stopped = 0;
    for shape in SHAPES {
        for fail_at in 0.. {
            let w = written(shape).await;
            w.file.close_seal().await.unwrap();
            drop(w.file);
            let data = Gate::new(w.upper.data.clone());
            data.fail_from_here(fail_at);
            let index = Some(w.upper.index.clone() as Arc<dyn VirtualFile>);
            let first = undo_unfinished_seal(data, index, w.data_len, w.index_len).await;
            if first.is_ok() {
                break;
            }
            stopped += 1;
            let again = undo(&w.upper, w.data_len, w.index_len).await;
            assert!(undo_sync_error(&refused(again)).is_some());
            as_in_a_new_process(&w.upper);
            undo(&w.upper, w.data_len, w.index_len).await.unwrap();
            assert_eq!(w.upper.data.size().await.unwrap(), w.data_len);
            opens_and_writes(&w.upper, w.image, &format!("{shape:?} {fail_at}")).await;
        }
    }
    assert!(stopped >= SHAPES.len(), "{stopped}");
}

/// A write that failed can leave a part of a sector at the end of the file. The seal then
/// writes its index at the next sector, past the recorded length.
#[tokio::test]
async fn an_undo_mends_a_torn_header_after_a_failed_write_left_a_part_of_a_sector() {
    for part in [1, 513] {
        let w = written(LOG).await;
        w.data.torn.store(part, Ordering::SeqCst);
        refused(w.file.write_at(32768, &pattern(4096, 9)).await);
        let (data_len, index_len) = w.file.sync_for_undo(LIMIT).await.unwrap();
        assert!(!data_len.is_multiple_of(512), "{part}: {data_len}");
        w.file.close_seal().await.unwrap();
        drop(w.file);
        w.upper.data.write_at(0, &[0; 4096]).await.unwrap();

        assert!(undo(&w.upper, data_len, index_len).await.unwrap());

        assert_eq!(w.upper.data.size().await.unwrap(), data_len);
        opens_and_writes(&w.upper, w.image, &format!("{part} bytes")).await;
    }
}

#[tokio::test]
async fn an_undo_after_a_failed_call_is_made_again_and_the_error_is_no_refusal() {
    for shape in [LOG, PREALLOCATED] {
        for of_index in [false, true] {
            for fail_at in 0.. {
                let w = written(shape).await;
                w.file.close_seal().await.unwrap();
                drop(w.file);
                let data = Gate::new(w.upper.data.clone());
                let index = Gate::new(w.upper.index.clone());
                let gate = if of_index { &index } else { &data };
                gate.io_fail_at.store(fail_at, Ordering::SeqCst);
                let first = undo_unfinished_seal(data, Some(index), w.data_len, w.index_len).await;
                let Err(error) = first else {
                    assert!(fail_at >= 3, "{shape:?} {of_index}: {fail_at}");
                    break;
                };
                let text = format!("{error:#}");
                assert!(text.contains("the call failed"), "{text}");
                assert!(!text.contains("refused"), "{text}");
                as_in_a_new_process(&w.upper);
                undo(&w.upper, w.data_len, w.index_len).await.unwrap();
                assert_eq!(w.upper.data.size().await.unwrap(), w.data_len);
                opens_and_writes(&w.upper, w.image, &format!("{shape:?} {fail_at}")).await;
            }
        }
    }
}

#[tokio::test]
async fn an_undo_syncs_the_data_file() {
    let w = written(LOG).await;
    w.file.close_seal().await.unwrap();
    drop(w.file);
    let data = Gate::new(w.upper.data.clone());
    data.fail_sync.store(true, Ordering::SeqCst);
    let index = Some(w.upper.index.clone() as Arc<dyn VirtualFile>);
    let undone = undo_unfinished_seal(data, index, w.data_len, w.index_len).await;
    assert_message(&refused(undone), "the sync failed");
}

#[tokio::test]
async fn an_undo_waits_for_the_cut_of_a_seal_that_was_dropped() {
    let w = written(PREALLOCATED).await;
    w.data.hold(Call::Truncate);
    {
        let mut seal = pin!(w.file.close_seal());
        tokio::select! {
            _ = &mut seal => panic!("the seal ended"),
            () = w.data.reached.notified() => {}
        }
    }
    // Through other file objects, which know nothing of the calls of the seal.
    let data = Arc::new(LocalFile::open_rw(w.upper.data_path(), false).unwrap());
    let index: Arc<dyn VirtualFile> =
        Arc::new(LocalFile::open_rw(w.upper.index_path(), false).unwrap());
    let before = both(&w.upper);
    let dropped = undo_unfinished_seal(data.clone(), Some(index.clone()), w.data_len, w.index_len);
    assert!(
        timeout(SHORT, dropped).await.is_err(),
        "the undo did not wait"
    );
    assert!(
        both(&w.upper) == before,
        "the undo changed a file while it waited"
    );

    let mut undone = pin!(undo_unfinished_seal(
        data,
        Some(index),
        w.data_len,
        w.index_len
    ));
    assert!(
        timeout(SHORT, &mut undone).await.is_err(),
        "the undo did not wait"
    );
    w.data.release.notify_one();
    assert!(undone.await.unwrap());
    assert_eq!(w.upper.data.size().await.unwrap(), w.data_len);
    drop(w.file);
    opens_and_writes(&w.upper, w.image, "after a dropped seal").await;
}

#[tokio::test]
async fn sync_for_undo_waits_for_a_write_that_was_dropped() {
    let w = written(LOG).await;
    w.data.hold(Call::Write);
    let block = pattern(4096, 4);
    timeout(SHORT, w.file.write_at(16384, &block))
        .await
        .unwrap_err();
    let mut lengths = pin!(w.file.sync_for_undo(LIMIT));
    assert!(
        timeout(SHORT, &mut lengths).await.is_err(),
        "it did not wait"
    );
    w.data.release.notify_one();
    // The record of the write, and the sync mark behind it.
    let expected = (w.data_len + 4096, w.index_len.map(|len| len + 2 * 16));
    assert_eq!(lengths.await.unwrap(), expected);
}

#[tokio::test]
async fn sync_for_undo_reads_the_lengths_while_it_holds_the_writes_back() {
    let w = written(LOG).await;
    w.data.hold(Call::Size);
    let mut lengths = pin!(w.file.sync_for_undo(LIMIT));
    tokio::select! {
        _ = &mut lengths => panic!("the call ended"),
        () = w.data.reached.notified() => {}
    }
    let block = pattern(4096, 4);
    let mut write = pin!(w.file.write_at(16384, &block));
    assert!(
        timeout(SHORT, &mut write).await.is_err(),
        "the write was let in"
    );
    w.data.release.notify_one();
    assert_eq!(lengths.await.unwrap(), (w.data_len, w.index_len));
    write.await.unwrap();
}

#[tokio::test]
async fn sync_for_undo_gives_no_lengths_after_its_time_limit() {
    let message = "sync_for_undo: the lengths are not known: the time limit of 50ms ended";
    for held in [Call::Write, Call::Sync] {
        let w = written(LOG).await;
        w.data.hold(held);
        let block = pattern(4096, 4);
        if held == Call::Write {
            timeout(SHORT, w.file.write_at(16384, &block))
                .await
                .unwrap_err();
        }
        assert_message(&refused(w.file.sync_for_undo(SHORT).await), message);
        w.data.release.notify_one();
        // The file is not marked: it syncs, writes and answers again.
        w.file.sync().await.unwrap();
        w.file.write_at(0, &block).await.unwrap();
        w.file.sync_for_undo(LIMIT).await.unwrap();
        w.file.close_seal().await.unwrap();
        assert_message(
            &refused(w.file.sync_for_undo(LIMIT).await),
            "sync_for_undo: the file is sealed",
        );
    }
}

/// The walk of the cause chain that a caller makes.
pub(super) fn undo_sync_error(error: &FileError) -> Option<&UndoSyncError> {
    let top: &(dyn Error + 'static) = error;
    std::iter::successors(Some(top), |&cause| cause.source())
        .find_map(|cause| cause.downcast_ref::<UndoSyncError>())
}

#[tokio::test]
async fn only_the_failed_sync_of_an_undo_has_the_undo_sync_error() {
    let w = written(LOG).await;
    w.file.close_seal().await.unwrap();
    drop(w.file);
    let index = Some(w.upper.index.clone() as Arc<dyn VirtualFile>);
    let refusal = undo_unfinished_seal(w.upper.data.clone(), index, w.data_len, None).await;
    assert!(undo_sync_error(&refused(refusal)).is_none());

    let mut found = Vec::new();
    for fail_at in 0.. {
        let w = written(LOG).await;
        w.file.close_seal().await.unwrap();
        drop(w.file);
        let data = Gate::new(w.upper.data.clone());
        data.io_fail_at.store(fail_at, Ordering::SeqCst);
        let index = Some(w.upper.index.clone() as Arc<dyn VirtualFile>);
        let undone = undo_unfinished_seal(data, index, w.data_len, w.index_len).await;
        let Err(error) = undone else { break };
        found.push(undo_sync_error(&error).is_some());
    }
    // One sync follows the write of the header, and one is the last call on the data file.
    let last = found.pop();
    assert_eq!(last, Some(true));
    let others = found.iter().filter(|is_sync| **is_sync).count();
    assert!(found.len() >= 3 && others == 1, "{found:?}");
}

/// A file whose second `sync`, the one at the end of an undo, fails with an error of the
/// OS.
struct SecondSyncFails {
    inner: Arc<LocalFile>,
    syncs: AtomicUsize,
}

#[async_trait]
impl VirtualFile for SecondSyncFails {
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
        self.inner.truncate(size).await
    }

    async fn sync(&self) -> Result<()> {
        if self.syncs.fetch_add(1, Ordering::SeqCst) == 1 {
            return Err(io::Error::from_raw_os_error(5).into());
        }
        self.inner.sync().await
    }
}

#[tokio::test]
async fn the_undo_sync_error_has_the_io_error_of_the_sync_as_its_source() {
    let w = written(LOG).await;
    w.file.close_seal().await.unwrap();
    drop(w.file);
    let data = Arc::new(SecondSyncFails {
        inner: w.upper.data.clone(),
        syncs: AtomicUsize::new(0),
    });
    let index = Some(w.upper.index.clone() as Arc<dyn VirtualFile>);
    let first = undo_unfinished_seal(data.clone(), index.clone(), w.data_len, w.index_len).await;
    let error = refused(first);
    let failed = undo_sync_error(&error).unwrap();
    assert_eq!(
        failed.to_string(),
        "the sync at the end of undo_unfinished_seal failed: the change may not be on the disk"
    );
    let of_sync = failed
        .source()
        .and_then(|cause| cause.downcast_ref::<io::Error>());
    assert_eq!(of_sync.and_then(io::Error::raw_os_error), Some(5));
    assert_eq!(
        error.to_string(),
        io::Error::from_raw_os_error(5).to_string()
    );

    let again = undo_unfinished_seal(data.clone(), index.clone(), w.data_len, w.index_len).await;
    assert!(undo_sync_error(&refused(again)).is_some());
    as_in_a_new_process(&w.upper);
    // The second call finds nothing to change, which says nothing about the disk.
    let second = undo_unfinished_seal(data, index, w.data_len, w.index_len).await;
    assert!(!second.unwrap());
}

/// Gives the files of `upper` a new uuid. The mark of an undo is kept under the uuid and in
/// this process only, so this stands for a new process.
fn as_in_a_new_process(upper: &Upper) {
    let data = fs::read(upper.data_path()).unwrap();
    let head = &data[..size_of::<HeaderTrailer>()];
    let field = HeaderTrailer::read_from_bytes(head).unwrap().uuid;
    let new = uuid::Uuid::now_v7().hyphenated().to_string();
    for path in [upper.data_path(), upper.index_path()] {
        let Ok(mut bytes) = fs::read(&path) else {
            continue;
        };
        for at in 0..bytes.len().saturating_sub(35) {
            if bytes[at..at + 36] == field[..36] {
                bytes[at..at + 36].copy_from_slice(new.as_bytes());
            }
        }
        fs::write(&path, bytes).unwrap();
    }
}

/// A sealed log-structured upper, which an undo has to cut.
async fn sealed() -> Written {
    let w = written(LOG).await;
    w.file.close_seal().await.unwrap();
    w
}

/// Starts an undo through `data` and drops it while its cut is held.
async fn drop_in_the_cut(w: &Written, data: &Arc<Gate>) {
    data.hold(Call::Truncate);
    let index = Some(w.upper.index.clone() as Arc<dyn VirtualFile>);
    let mut call = pin!(undo_unfinished_seal(
        data.clone(),
        index,
        w.data_len,
        w.index_len
    ));
    tokio::select! {
        _ = &mut call => panic!("the undo made no cut"),
        () = data.reached.notified() => {}
    }
}

async fn marked(upper: &Upper, data_len: u64, index_len: Option<u64>) {
    let again = undo(upper, data_len, index_len).await;
    assert!(undo_sync_error(&refused(again)).is_some(), "a later undo");
    let opened = upper.open(vec![]).await;
    assert!(undo_sync_error(&refused(opened)).is_some(), "a later open");
}

#[tokio::test]
async fn a_failed_sync_of_a_dropped_undo_is_seen_by_a_later_undo_and_open() {
    let w = sealed().await;
    let data = Gate::new(w.upper.data.clone());
    // The sync of the header passes: the sync at the end is the one after the cut.
    data.fail_syncs_after(1);
    drop_in_the_cut(&w, &data).await;
    data.release.notify_one();
    marked(&w.upper, w.data_len, w.index_len).await;
}

#[tokio::test]
async fn two_undos_of_one_upper_run_one_after_the_other() {
    for same_files in [true, false] {
        let w = sealed().await;
        let other = sealed().await;
        let data = Gate::new(w.upper.data.clone());
        drop_in_the_cut(&w, &data).await;
        let second: Arc<dyn VirtualFile> = if same_files {
            data.clone()
        } else {
            w.upper.data.clone()
        };
        let index = Some(w.upper.index.clone() as Arc<dyn VirtualFile>);
        let mut second = pin!(undo_unfinished_seal(second, index, w.data_len, w.index_len));
        assert!(
            timeout(SHORT, &mut second).await.is_err(),
            "the second undo did not wait: {same_files}"
        );
        // The undo of another upper is not held up.
        assert!(
            undo(&other.upper, other.data_len, other.index_len)
                .await
                .unwrap()
        );
        data.release.notify_one();
        assert!(!second.await.unwrap(), "{same_files}");
        opens_and_writes(&w.upper, w.image, "after two undos").await;
    }
}

#[tokio::test]
async fn only_a_failure_from_the_first_change_on_leaves_the_mark() {
    let w = sealed().await;
    drop(w.file);
    let index = Some(w.upper.index.clone() as Arc<dyn VirtualFile>);
    refused(undo_unfinished_seal(w.upper.data.clone(), index, w.data_len, None).await);
    assert!(undo(&w.upper, w.data_len, w.index_len).await.unwrap());
    opens_and_writes(&w.upper, w.image, "after a refusal and an undo").await;

    let mut marks = Vec::new();
    for fail_at in 0.. {
        let w = sealed().await;
        drop(w.file);
        let data = Gate::new(w.upper.data.clone());
        data.io_fail_at.store(fail_at, Ordering::SeqCst);
        let index = Some(w.upper.index.clone() as Arc<dyn VirtualFile>);
        let first = undo_unfinished_seal(data, index, w.data_len, w.index_len).await;
        if first.is_ok() {
            break;
        }
        let again = undo(&w.upper, w.data_len, w.index_len).await;
        marks.push(again.is_err());
        if marks.last() == Some(&true) {
            marked(&w.upper, w.data_len, w.index_len).await;
        }
    }
    // No mark for the calls before the first change, and one for each call from it on.
    assert!(
        marks.first() == Some(&false) && marks.last() == Some(&true),
        "{marks:?}"
    );
    assert!(marks.is_sorted(), "{marks:?}");
}

/// A file whose `truncate` panics.
struct CutPanics(Arc<LocalFile>);

#[async_trait]
impl VirtualFile for CutPanics {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.0.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.0.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.0.size().await
    }

    async fn truncate(&self, _size: u64) -> Result<()> {
        panic!("the planned panic of the cut");
    }

    async fn sync(&self) -> Result<()> {
        self.0.sync().await
    }
}

#[tokio::test]
async fn a_panic_in_an_undo_leaves_the_mark() {
    let w = sealed().await;
    let data = Arc::new(CutPanics(w.upper.data.clone()));
    let index = Some(w.upper.index.clone() as Arc<dyn VirtualFile>);
    let call = tokio::spawn(undo_unfinished_seal(data, index, w.data_len, w.index_len));
    assert!(call.await.is_err_and(|error| error.is_panic()));
    marked(&w.upper, w.data_len, w.index_len).await;
}

#[test]
fn a_runtime_that_is_shut_down_in_an_undo_leaves_the_mark() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let first = runtime();
    let w = first.block_on(async {
        let w = sealed().await;
        let data = Gate::new(w.upper.data.clone());
        drop_in_the_cut(&w, &data).await;
        w
    });
    drop(first);
    runtime().block_on(async {
        let later = marked(&w.upper, w.data_len, w.index_len);
        timeout(LIMIT, later).await.expect("a later call hangs");
    });
}

/// How long a call is watched that must not end.
const WATCHED: Duration = Duration::from_millis(500);

/// A file that can say that a write of it still runs on the pool, as a `LocalFile` does
/// whose writer was cut off. It counts the reads and the looks at its size.
struct Unsettled {
    inner: Arc<LocalFile>,
    busy: watch::Sender<bool>,
    looks: AtomicUsize,
}

impl Unsettled {
    fn new(inner: &Arc<LocalFile>) -> Arc<Self> {
        Arc::new(Self {
            inner: inner.clone(),
            busy: watch::Sender::new(false),
            looks: AtomicUsize::new(0),
        })
    }

    fn set_busy(&self, busy: bool) {
        self.busy.send_replace(busy);
    }

    fn looks(&self) -> usize {
        self.looks.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl VirtualFile for Unsettled {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.looks.fetch_add(1, Ordering::SeqCst);
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.looks.fetch_add(1, Ordering::SeqCst);
        self.inner.size().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.inner.truncate(size).await
    }

    async fn sync(&self) -> Result<()> {
        self.inner.sync().await
    }

    async fn wait_for_pool_writes(&self) {
        self.busy.subscribe().wait_for(|busy| !*busy).await.unwrap();
        self.inner.wait_for_pool_writes().await;
    }
}

async fn still_runs<F: Future + Unpin>(call: &mut F) -> bool {
    timeout(WATCHED, call).await.is_err()
}

#[tokio::test]
async fn an_undo_changes_nothing_while_a_write_of_the_data_file_runs() {
    let w = sealed().await;
    let data = Unsettled::new(&w.upper.data);
    data.set_busy(true);
    let before = both(&w.upper);
    let index = Some(w.upper.index.clone() as Arc<dyn VirtualFile>);
    let mut call = pin!(undo_unfinished_seal(
        data.clone(),
        index,
        w.data_len,
        w.index_len
    ));
    assert!(still_runs(&mut call).await, "it did not wait");
    assert_eq!(data.looks(), 1, "more than the header was read");
    assert!(both(&w.upper) == before, "a file was changed");
    data.set_busy(false);
    assert!(call.await.unwrap());
}

/// A write can start on the data file while the undo waits for another call of the upper.
#[tokio::test]
async fn an_undo_waits_for_a_write_that_started_while_it_waited_for_other_calls() {
    let w = written(LOG).await;
    w.data.hold(Call::Sync);
    let mut other = pin!(w.file.sync_for_undo(LIMIT));
    tokio::select! {
        _ = &mut other => panic!("the call ended"),
        () = w.data.reached() => {}
    }
    let data = Unsettled::new(&w.upper.data);
    let index = Some(w.upper.index.clone() as Arc<dyn VirtualFile>);
    let mut call = pin!(undo_unfinished_seal(
        data.clone(),
        index,
        w.data_len,
        w.index_len
    ));
    assert!(still_runs(&mut call).await, "it did not wait for the call");
    assert!(data.looks() > 0, "it is not past its first look");
    data.set_busy(true);
    w.data.release();
    other.await.unwrap();
    assert!(still_runs(&mut call).await, "it did not wait for the write");
    data.set_busy(false);
    assert!(!call.await.unwrap());
}

#[tokio::test]
async fn an_undo_changes_nothing_while_a_write_of_the_index_file_runs() {
    let w = sealed().await;
    let index = Unsettled::new(&w.upper.index);
    index.set_busy(true);
    let before = both(&w.upper);
    let mut call = pin!(undo_unfinished_seal(
        w.upper.data.clone(),
        Some(index.clone() as Arc<dyn VirtualFile>),
        w.data_len,
        w.index_len
    ));
    assert!(still_runs(&mut call).await, "it did not wait");
    assert_eq!(index.looks(), 0, "the index file was read");
    assert!(both(&w.upper) == before, "a file was changed");
    index.set_busy(false);
    assert!(call.await.unwrap());
}

/// A zeroed mapping names no byte of the data file, so it is no part of the end of data.
#[tokio::test]
async fn an_undo_takes_an_index_with_a_zeroed_mapping() {
    for shape in [LOG, Shape::Plain(RwLayout::HybridLogStructured)] {
        let w = written(shape).await;
        drop(w.file);
        let zero = SegmentMapping::new(128, 8, NO_PHYSICAL_OFFSET, true, 0);
        let mut index = fs::read(w.upper.index_path()).unwrap();
        index.extend_from_slice(DiskSegmentMapping::from_memory(&zero).unwrap().as_bytes());
        fs::write(w.upper.index_path(), index).unwrap();
        let file = w.upper.open(vec![]).await.unwrap();
        let (data_len, index_len) = file.sync_for_undo(LIMIT).await.unwrap();
        drop(file);
        assert!(!undo(&w.upper, data_len, index_len).await.unwrap());
        opens_and_writes(&w.upper, w.image, &format!("{shape:?}")).await;
    }
}

/// `sync_for_undo` of a file whose data file, or whose index file, has a write on the pool.
async fn sync_for_undo_waits_for_the_file(of_data: bool) {
    let w = written(LOG).await;
    drop(w.file);
    let data = Unsettled::new(&w.upper.data);
    let index = Unsettled::new(&w.upper.index);
    let file = LSMTFile::open(data.clone(), Some(index.clone()), None, vec![])
        .await
        .unwrap();
    let busy = if of_data { &data } else { &index };
    busy.set_busy(true);
    let mut lengths = pin!(file.sync_for_undo(LIMIT));
    assert!(still_runs(&mut lengths).await, "it did not wait");
    busy.set_busy(false);
    assert_eq!(lengths.await.unwrap(), (w.data_len, w.index_len));
}

#[tokio::test]
async fn sync_for_undo_waits_for_a_write_of_the_data_file_on_the_pool() {
    sync_for_undo_waits_for_the_file(true).await;
}

#[tokio::test]
async fn sync_for_undo_waits_for_a_write_of_the_index_file_on_the_pool() {
    sync_for_undo_waits_for_the_file(false).await;
}

#[tokio::test]
async fn an_undo_waits_for_the_sync_of_a_dropped_sync_for_undo() {
    let w = written(LOG).await;
    w.data.hold(Call::Sync);
    {
        let mut dropped = pin!(w.file.sync_for_undo(LIMIT));
        tokio::select! {
            _ = &mut dropped => panic!("the call ended"),
            () = w.data.reached() => {}
        }
    }
    let mut call = pin!(undo(&w.upper, w.data_len, w.index_len));
    assert!(still_runs(&mut call).await, "it did not wait");
    w.data.release();
    assert!(!call.await.unwrap());
}

#[tokio::test]
async fn an_undo_refuses_an_index_file_that_says_it_is_a_data_file() {
    let w = written(LOG).await;
    drop(w.file);
    let block = w.upper.index.read_at(0, 4096).await.unwrap();
    let mut header = HeaderTrailer::read_from_bytes(&block[..size_of::<HeaderTrailer>()]).unwrap();
    header.set_data_file();
    let mut block = block.to_vec();
    block[..size_of::<HeaderTrailer>()].copy_from_slice(header.as_bytes());
    w.upper.index.write_at(0, &block).await.unwrap();
    refused_with_no_change(
        &w.upper,
        w.data_len,
        w.index_len,
        "undo_unfinished_seal refused: the index file is not the one of this data file",
    )
    .await;
}

/// What two undos of one upper share.
#[derive(Default)]
struct Pair {
    /// The undos that have read the header of their data file.
    read: AtomicUsize,
    /// The undos that are between their first call after the wait and their last.
    at_work: AtomicUsize,
    both_at_work: AtomicBool,
}

/// A file in memory of one of two undos that change nothing.
struct Racer {
    bytes: Arc<[u8]>,
    pair: Arc<Pair>,
    /// For the data file, the turns that its undo waits after both have read the header.
    /// `None` for the index file.
    held_back: Option<u32>,
    /// The syncs of this file.
    syncs: AtomicUsize,
}

#[async_trait]
impl VirtualFile for Racer {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let start = usize::try_from(offset).unwrap();
        let block = Bytes::copy_from_slice(&self.bytes[start..start + len]);
        if let Some(turns) = self.held_back {
            // It blocks its thread, so that neither undo has to be woken to go on.
            self.pair.read.fetch_add(1, Ordering::SeqCst);
            let since = Instant::now();
            let mut spins = 0_u32;
            while self.pair.read.load(Ordering::SeqCst) < 2 {
                std::hint::spin_loop();
                spins = spins.wrapping_add(1);
                if spins.is_multiple_of(1024) {
                    assert!(since.elapsed() < LIMIT, "the other undo did not come");
                    std::thread::yield_now();
                }
            }
            for _ in 0..turns {
                std::hint::spin_loop();
            }
        }
        Ok(block)
    }

    /// An undo with nothing to undo writes the header as it is.
    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        let start = usize::try_from(offset).unwrap();
        if offset == 0 && self.bytes.get(start..start + data.len()) == Some(data) {
            return Ok(data.len());
        }
        bail!("an undo with nothing to undo changed the file");
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.bytes.len() as u64)
    }

    /// The first call of an undo on a file once it has its turn.
    async fn wait_for_pool_writes(&self) {
        if self.held_back.is_none() {
            return;
        }
        if self.pair.at_work.fetch_add(1, Ordering::SeqCst) != 0 {
            self.pair.both_at_work.store(true, Ordering::SeqCst);
        }
        let since = Instant::now();
        while since.elapsed() < Duration::from_micros(50) {
            tokio::task::yield_now().await;
        }
    }

    /// The second `sync` is the last call of an undo, on the data file alone.
    async fn sync(&self) -> Result<()> {
        if self.syncs.fetch_add(1, Ordering::SeqCst) == 1 {
            self.pair.at_work.fetch_sub(1, Ordering::SeqCst);
        }
        Ok(())
    }
}

/// In some rounds both undos see no write task at the same time. Only one of them may
/// count its own; the other has to wait again. A round in which they miss each other
/// passes, so this test can miss a fault there, and does not fail without one.
#[test]
fn two_undos_that_ask_at_the_same_time_are_never_both_at_work() {
    const ROUNDS: u32 = 4000;
    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }
    let upper = Upper::new();
    let mut info = upper.info(RwLayout::LogStructured, MIB);
    info.uuid = uuid::Uuid::now_v7();
    drop(runtime().block_on(create_file_rw(info)).unwrap());
    let data: Arc<[u8]> = fs::read(upper.data_path()).unwrap().into();
    let index: Arc<[u8]> = fs::read(upper.index_path()).unwrap().into();
    let (data_len, index_len) = (data.len() as u64, index.len() as u64);
    for round in 0..ROUNDS {
        let pair = Arc::new(Pair::default());
        // One side, in turn, is held back a little longer, so that the two meet.
        let calls = [0, 1].map(|side| {
            let turns = if side == round % 2 {
                (round / 2) % 256
            } else {
                0
            };
            let file = |bytes: &Arc<[u8]>, held_back| {
                Arc::new(Racer {
                    bytes: Arc::clone(bytes),
                    pair: Arc::clone(&pair),
                    held_back,
                    syncs: AtomicUsize::new(0),
                })
            };
            let data = file(&data, Some(turns));
            let index = file(&index, None);
            std::thread::spawn(move || {
                runtime().block_on(async {
                    let call = undo_unfinished_seal(data, Some(index), data_len, Some(index_len));
                    timeout(LIMIT, call).await.unwrap()
                })
            })
        });
        let answers = calls.map(|call| call.join().unwrap());
        assert!(!pair.both_at_work.load(Ordering::SeqCst), "round {round}");
        for answer in answers {
            assert!(!answer.unwrap(), "round {round}");
        }
    }
}

/// The longest data file that the two written blocks of a hybrid upper of one MiB can have
/// had: the seal puts its index at byte 12288.
const LONGEST: u64 = 12288 + 2 * MIB + (1 << 30) + 4096;

fn too_long(data_len: u64) -> String {
    format!(
        "undo_unfinished_seal refused: the recorded length {data_len} is more than the data file \
         can have had before its seal, at most {LONGEST} bytes"
    )
}

#[tokio::test]
async fn a_length_that_the_file_cannot_have_had_is_refused_and_leaves_no_mark() {
    let w = written(PREALLOCATED).await;
    w.file.close_seal().await.unwrap();
    drop(w.file);
    for data_len in [LONGEST + 512, 1 << 40, u64::MAX] {
        refused_with_no_change(&w.upper, data_len, w.index_len, &too_long(data_len)).await;
    }
    assert!(undo(&w.upper, w.data_len, w.index_len).await.unwrap());
    assert_eq!(w.upper.data.size().await.unwrap(), w.data_len);
    opens_and_writes(&w.upper, w.image, "after the refused lengths").await;
}

#[tokio::test]
async fn the_longest_length_that_a_file_can_have_had_is_taken() {
    let w = written(PREALLOCATED).await;
    w.file.close_seal().await.unwrap();
    drop(w.file);
    assert!(undo(&w.upper, LONGEST, w.index_len).await.unwrap());
    assert_eq!(w.upper.data.size().await.unwrap(), LONGEST);
}

#[tokio::test]
async fn a_file_that_preallocated_the_largest_chunk_is_undone() {
    let w = written(Shape::Preallocated(1 << 30)).await;
    w.file.close_seal().await.unwrap();
    drop(w.file);
    assert!(undo(&w.upper, w.data_len, w.index_len).await.unwrap());
    assert_eq!(w.upper.data.size().await.unwrap(), 1 << 30);
    opens_and_writes(&w.upper, w.image, "after the largest chunk").await;
}

/// Appends that fail keep their places while the file is open. `failures` writes of everything
/// past the two written blocks fail with nothing on the disk.
async fn fail_appends(file: &LSMTFile, data: &Gate, failures: u64) {
    let block = pattern(MIB as usize - 16384, 3);
    for _ in 0..failures {
        data.torn.store(0, Ordering::SeqCst);
        file.write_at(16384, &block).await.unwrap_err();
    }
}

/// The file is opened again, its two lengths are recorded, it is sealed, and the seal is
/// undone with those lengths.
async fn reopen_seal_and_undo(upper: &Upper, data: &Arc<Gate>, image: Vec<u8>) {
    let file = open_gated(upper, data).await;
    let (data_len, index_len) = file.sync_for_undo(LIMIT).await.unwrap();
    println!("recorded length {data_len}, the bound of the offset of this index {LONGEST}");
    assert!(data_len <= LONGEST, "recorded length {data_len}");
    file.close_seal().await.unwrap();
    drop(file);
    println!("sealed length {}", upper.data.size().await.unwrap());
    assert!(undo(upper, data_len, index_len).await.unwrap());
    assert_eq!(upper.data.size().await.unwrap(), data_len);
    opens_and_writes(upper, image, "after failed appends").await;
}

/// The count of failed writes of this size after which the append end is past the largest
/// preallocation chunk.
const FAILURES: u64 = (1 << 30) / (MIB - 16384) + 2;

/// Preallocation grows the data file in front of each append, also of one that then fails.
#[tokio::test]
async fn a_seal_is_undone_after_failed_appends_that_preallocated() {
    let w = written(Shape::Preallocated(1 << 30)).await;
    fail_appends(&w.file, &w.data, FAILURES).await;
    let (upper, data, image) = (w.upper, w.data, w.image);
    drop(w.file);
    reopen_seal_and_undo(&upper, &data, image).await;
}

/// Without preallocation one failed write that left a sector is enough to make the file as
/// long as the places that the failed writes before it have taken.
#[tokio::test]
async fn a_seal_is_undone_after_failed_appends_and_one_that_left_a_sector() {
    let w = written(Shape::Plain(RwLayout::HybridLogStructured)).await;
    fail_appends(&w.file, &w.data, FAILURES + 3).await;
    w.data.torn.store(512, Ordering::SeqCst);
    w.file.write_at(16384, &pattern(4096, 4)).await.unwrap_err();
    let (upper, data, image) = (w.upper, w.data, w.image);
    drop(w.file);
    reopen_seal_and_undo(&upper, &data, image).await;
}

/// Far past the bound of the small uppers here, so that `sync_for_undo` cuts. The file is
/// grown sparse.
const GROWN: u64 = 1 << 31;

/// Where the data of an upper with three appended blocks ends.
const THREE_BLOCKS_END: u64 = 16384;

async fn first_bytes(file: &LocalFile, len: u64) -> Bytes {
    let len = usize::try_from(len).unwrap();
    let bytes = file.read_at(0, len).await.unwrap();
    assert_eq!(bytes.len(), len);
    bytes
}

async fn reads(file: &LSMTFile, image: &[u8], about: &str) {
    assert!(file.read_at(0, SIZE).await.unwrap() == image, "{about}");
}

/// `sync_for_undo` cuts the grown file to `end` and no byte below `end` or of the image
/// changes, also after a seal, its undo and a new open.
async fn cut_then_seal_and_undo(
    upper: &Upper,
    data: &Arc<Gate>,
    file: LSMTFile,
    image: Vec<u8>,
    end: u64,
) {
    assert_eq!(data.size().await.unwrap(), GROWN);
    let before = first_bytes(&upper.data, end).await;
    let (data_len, index_len) = file.sync_for_undo(LIMIT).await.unwrap();
    assert_eq!(data_len, end, "the cut");
    assert!(
        first_bytes(&upper.data, end).await == before,
        "after the cut"
    );
    reads(&file, &image, "after the cut").await;
    file.close_seal().await.unwrap();
    drop(file);
    assert!(undo(upper, data_len, index_len).await.unwrap());
    assert!(
        first_bytes(&upper.data, end).await == before,
        "after the undo"
    );
    let file = open_gated(upper, data).await;
    reads(&file, &image, "after the undo").await;
}

#[tokio::test]
async fn the_cut_keeps_the_place_of_a_zeroed_record_past_every_other_mapping() {
    let mut w = written(Shape::Plain(RwLayout::HybridLogStructured)).await;
    put(&w.file, &mut w.image, 4096, 3).await;
    put(&w.file, &mut w.image, 0, 4).await;
    let (upper, data, mut image) = (w.upper, w.data, w.image);
    drop(w.file);
    // A zeroed record keeps its place for a later write. Here no other record names that
    // place, and it lies past every other mapping: the block after the three.
    let zeroed = DiskSegmentMapping::from_memory(&SegmentMapping::new(8, 8, 32, true, 0)).unwrap();
    let end = THREE_BLOCKS_END + 4096;
    let at = upper.index.size().await.unwrap();
    upper.index.write_at(at, zeroed.as_bytes()).await.unwrap();
    image[4096..8192].fill(0);
    data.truncate(GROWN).await.unwrap();
    let file = open_gated(&upper, &data).await;
    reads(&file, &image, "after the open").await;
    let kept = first_bytes(&upper.data, end).await;
    file.sync_for_undo(LIMIT).await.unwrap();
    assert_eq!(data.size().await.unwrap(), end);
    assert!(first_bytes(&upper.data, end).await == kept);
    // The write takes the place of the zeroed record again.
    put(&file, &mut image, 4096, 5).await;
    reads(&file, &image, "after the write of the zeroed block").await;
    assert_eq!(data.size().await.unwrap(), end);
    data.truncate(GROWN).await.unwrap();
    cut_then_seal_and_undo(&upper, &data, file, image, end).await;
}

#[tokio::test]
async fn the_cut_keeps_what_was_written_in_place_and_appended_inside_the_long_tail() {
    let w = written(Shape::Plain(RwLayout::HybridLogStructured)).await;
    let (upper, data, mut image) = (w.upper, w.data, w.image);
    drop(w.file);
    data.truncate(GROWN).await.unwrap();
    let file = open_gated(&upper, &data).await;
    file.set_prealloc_chunk_size(65536);
    put(&file, &mut image, 0, 3).await;
    put(&file, &mut image, 16384, 4).await;
    put(&file, &mut image, 16384, 5).await;
    put(&file, &mut image, 8192, 6).await;
    cut_then_seal_and_undo(&upper, &data, file, image, THREE_BLOCKS_END).await;
}

#[tokio::test]
async fn the_cut_waits_for_an_accepted_write_whose_caller_dropped_it() {
    let w = written(Shape::Plain(RwLayout::HybridLogStructured)).await;
    let (upper, data, mut image) = (w.upper, w.data, w.image);
    drop(w.file);
    data.truncate(GROWN).await.unwrap();
    let file = open_gated(&upper, &data).await;
    let block = pattern(4096, 7);
    data.hold(Call::Write);
    {
        let write = pin!(file.write_at(16384, &block));
        tokio::select! {
            result = write => panic!("the held write answered: {result:?}"),
            () = data.reached() => {}
        }
    }
    image[16384..20480].copy_from_slice(&block);
    {
        let mut sync = pin!(file.sync_for_undo(LIMIT));
        assert!(
            timeout(SHORT, &mut sync).await.is_err(),
            "sync_for_undo answered beside an accepted write"
        );
        assert_eq!(data.size().await.unwrap(), GROWN, "cut beside a write");
        data.release();
        let (data_len, _) = sync.await.unwrap();
        assert_eq!(data_len, THREE_BLOCKS_END);
    }
    assert!(first_bytes(&upper.data, THREE_BLOCKS_END).await[12288..] == block[..]);
    data.truncate(GROWN).await.unwrap();
    cut_then_seal_and_undo(&upper, &data, file, image, THREE_BLOCKS_END).await;
}

#[tokio::test]
async fn a_refused_sync_for_undo_cuts_nothing() {
    for (fail_sync, message) in [
        (true, "An earlier sync of this file failed."),
        (
            false,
            "an earlier append to the index file failed: no write is taken until the file is \
             opened again",
        ),
    ] {
        let w = written(Shape::Plain(RwLayout::HybridLogStructured)).await;
        let (upper, data) = (w.upper, w.data);
        drop(w.file);
        data.truncate(GROWN).await.unwrap();
        let index = Gate::new(upper.index.clone());
        let file = LSMTFile::open(data.clone(), Some(index.clone()), None, vec![])
            .await
            .unwrap();
        if fail_sync {
            data.fail_syncs();
            file.sync().await.unwrap_err();
        } else {
            index.torn.store(0, Ordering::SeqCst);
            file.write_at(16384, &pattern(4096, 3)).await.unwrap_err();
        }
        assert_message(&refused(file.sync_for_undo(LIMIT).await), message);
        assert_eq!(data.size().await.unwrap(), GROWN, "{message}");
    }
}

#[tokio::test]
async fn a_seal_syncs_its_trailer_before_it_cuts_the_data_file() {
    let Written {
        upper,
        data,
        file,
        data_len,
        index_len,
        image,
    } = written(PREALLOCATED).await;
    data.hold(Call::Sync);
    let seal = tokio::spawn(async move { file.close_seal().await });
    data.reached().await;
    // The trailer is written and the file is not cut.
    assert!(trailer_at(&upper, TAIL_END - 4096).await.verify_magic());
    assert_eq!(upper.data.size().await.unwrap(), data_len);
    data.release();
    seal.await.unwrap().unwrap();
    assert_eq!(upper.data.size().await.unwrap(), TAIL_END);
    assert!(undo(&upper, data_len, index_len).await.unwrap());
    opens_and_writes(&upper, image, "stopped after the cut").await;
}

#[tokio::test]
async fn a_seal_that_cuts_nothing_syncs_its_trailer_too() {
    for shape in [
        LOG,
        Shape::Plain(RwLayout::HybridLogStructured),
        Shape::Plain(RwLayout::Sparse),
        Shape::Preallocated(16384),
        Shape::Preallocated(TAIL_END),
    ] {
        let w = written(shape).await;
        w.data.fail_syncs();
        // A seal that cannot sync gives no layer, also where it has nothing to cut.
        refused(w.file.close_seal().await);
    }
}

#[tokio::test]
async fn a_seal_whose_sync_before_the_cut_fails_cuts_nothing_and_marks_the_file() {
    let w = written(PREALLOCATED).await;
    w.data.fail_syncs();
    assert_message(&refused(w.file.close_seal().await), "the sync failed");
    assert_eq!(w.upper.data.size().await.unwrap(), w.data_len);
    assert_message(
        &refused(w.file.sync().await),
        "An earlier sync of this file failed.",
    );
    drop(w.file);
    undo(&w.upper, w.data_len, w.index_len).await.unwrap();
    opens_and_writes(&w.upper, w.image, "stopped before the sync").await;
}

/// Without the prefix of a refusal the caller makes the call again.
#[tokio::test]
async fn a_failed_read_of_an_undo_is_no_refusal() {
    let w = written(LOG).await;
    drop(w.file);
    w.data.fail_next_call();
    let index = w.upper.index.clone() as Arc<dyn VirtualFile>;
    let undone = undo_unfinished_seal(w.data.clone(), Some(index), w.data_len, w.index_len);
    assert_message(&refused(undone.await), "the call failed");
}
