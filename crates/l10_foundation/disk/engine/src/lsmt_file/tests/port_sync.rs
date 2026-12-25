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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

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
        })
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
            ["sync data", "sync index"],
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
        ["write index", "sync data", "sync index"]
    );
    let index = fs::metadata(upper.upper.index_path()).unwrap();
    assert_eq!(index.len(), BLOCK + 2 * RECORD);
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
    assert_eq!(upper.calls.take(), ["sync data", "sync index"]);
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
    assert_eq!(calls.take(), ["sync data", "sync index"]);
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
        assert_eq!(index.len() as u64, BLOCK + RECORD, "{layout:?}");
    }
}
