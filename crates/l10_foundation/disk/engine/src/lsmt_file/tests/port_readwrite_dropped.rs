//! Tests of a write whose future is dropped or whose pool call fails, and of the two
//! refusals of an open that go with them. They are not in the ported source.

use super::port_readonly::{chain, write_layer};
use super::port_readwrite_open::{BLOCK, MIB, Upper, assert_message, refused};
use super::port_readwrite_write::{LAYOUTS, data_mapping, pattern, records_of, upper_mappings};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{LSMTFile, RwLayout, open_file_index, open_file_ro, open_files_ro};
use async_trait::async_trait;
use bytes::Bytes;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;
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
    failed_truncates: AtomicUsize,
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
            failed_truncates: AtomicUsize::new(0),
        })
    }

    pub(super) fn hold_next_write(&self) {
        self.hold.store(true, Ordering::SeqCst);
    }

    fn fail_next_write(&self, after: usize) {
        *self.fail_after.lock().unwrap() = Some(after);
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
        let fails = self
            .failed_truncates
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
        if fails.is_ok() {
            bail!("the truncate failed");
        }
        self.inner.truncate(size).await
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
    let file = set.file.clone();
    let mut second = tokio::spawn(async move { file.write_at(offset, &data).await });
    // A write that does not wait for the held one is done in this time.
    let early = tokio::time::timeout(Duration::from_millis(500), &mut second).await;
    held.release.notify_one();
    held.landed.notified().await;
    match early {
        Ok(done) => done.unwrap().unwrap(),
        Err(_) => second.await.unwrap().unwrap(),
    };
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

#[tokio::test]
async fn the_records_of_a_failed_append_do_not_come_back_after_a_later_write() {
    // How many cuts of the index file fail: none, or the one that follows the failure.
    for failed_cuts in [0, 1] {
        let set = set(RwLayout::HybridLogStructured).await;
        set.file.write_at(8192, &pattern(4096, 1)).await.unwrap();

        // Two records, one for each side of the block that the upper holds; both reach
        // the file before the error.
        set.index.fail_next_write(32);
        set.index
            .failed_truncates
            .store(failed_cuts, Ordering::SeqCst);
        let err = refused(set.file.write_at(0, &pattern(20480, 2)).await);
        assert_message(&err, "the write failed");

        let later = pattern(4096, 3);
        set.file.write_at(12288, &later).await.unwrap();

        let bytes = read_and_reopened(&set, 20480).await;
        assert!(block(&bytes, 3) == later, "{failed_cuts}");
        assert!(block(&bytes, 0).iter().all(|byte| *byte == 0));
        assert_eq!(records_of(&set.upper).len(), 2, "{failed_cuts}");
    }
}

#[tokio::test]
async fn an_index_file_that_cannot_be_cut_takes_no_record() {
    let set = set(RwLayout::LogStructured).await;
    set.index.fail_next_write(16);
    set.index.failed_truncates.store(2, Ordering::SeqCst);
    let err = refused(set.file.write_at(0, &pattern(4096, 2)).await);
    assert_message(&err, "the write failed");

    let err = refused(set.file.write_at(4096, &pattern(4096, 3)).await);
    assert_message(&err, "the truncate failed");

    set.file.write_at(8192, &pattern(4096, 4)).await.unwrap();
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
        let upper = Upper::created(layout, 4196).await;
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
