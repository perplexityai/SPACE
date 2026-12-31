//! Tests of a write that a file takes only part of: the file answers `Ok` with a smaller
//! count. The call fails when the next write takes nothing or finds the disk full, and
//! ends when the next one takes the rest. A `LocalFile` writes all bytes or fails, so a
//! stand-in gives the short count.

use super::port_readwrite_open::{BLOCK, MIB, RECORD, Upper, assert_message, refused};
use super::port_readwrite_write::{data_len, data_mapping, index_len, pattern, records_of};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{LSMTFile, RwLayout};
use async_trait::async_trait;
use bytes::Bytes;
use std::sync::{Arc, Mutex};

const SECTOR: usize = 512;
const LEN: usize = 4096;

/// A file whose next write takes as many bytes as the test says, and answers that count.
/// The write after it takes nothing or finds the disk full, so the call that goes on with
/// the rest fails.
struct Short {
    file: Arc<LocalFile>,
    /// The answers of the next writes, the last one first. `None` is a full disk.
    takes: Mutex<Vec<Option<usize>>>,
}

impl Short {
    fn new(file: Arc<LocalFile>) -> Arc<Self> {
        Arc::new(Self {
            file,
            takes: Mutex::new(Vec::new()),
        })
    }

    fn next_takes(&self, count: usize) {
        *self.takes.lock().unwrap() = vec![Some(0), Some(count)];
    }

    /// The next write takes `count` bytes, and the ones after it all of theirs.
    fn next_takes_once(&self, count: usize) {
        *self.takes.lock().unwrap() = vec![Some(count)];
    }

    fn next_takes_and_is_full(&self, count: usize) {
        *self.takes.lock().unwrap() = vec![None, Some(count)];
    }
}

#[async_trait]
impl VirtualFile for Short {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.file.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        let next = self.takes.lock().unwrap().pop();
        let Some(count) = next.unwrap_or(Some(data.len())) else {
            bail!("no space left on device");
        };
        self.file.write_at(offset, &data[..count]).await
    }

    async fn size(&self) -> Result<u64> {
        self.file.size().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.file.truncate(size).await
    }
}

/// An upper with its first block written, open through two stand-ins.
struct Set {
    upper: Upper,
    data: Arc<Short>,
    index: Arc<Short>,
    file: LSMTFile,
}

async fn set(layout: RwLayout) -> Set {
    let upper = Upper::created(layout, MIB).await;
    let data = Short::new(upper.data.clone());
    let index = Short::new(upper.index.clone());
    let file = LSMTFile::open(data.clone(), Some(index.clone()), None, vec![])
        .await
        .unwrap();
    file.write_at(0, &pattern(LEN, 1)).await.unwrap();
    Set {
        upper,
        data,
        index,
        file,
    }
}

async fn block(file: &LSMTFile, number: u64) -> Bytes {
    file.read_at(number * BLOCK, LEN).await.unwrap()
}

/// A new block, with a short write of its data and of its record, and then a write over an
/// old block, with a short write of its data.
#[tokio::test]
async fn a_short_write_that_the_next_write_completes_keeps_every_byte() {
    for layout in [
        RwLayout::LogStructured,
        RwLayout::HybridLogStructured,
        RwLayout::Sparse,
    ] {
        let set = set(layout).await;
        set.data.next_takes_once(SECTOR);
        set.index.next_takes_once(7);
        let written = set.file.write_at(BLOCK, &pattern(LEN, 2)).await.unwrap();
        assert_eq!(written, LEN, "{layout:?}");
        assert!(set.data.takes.lock().unwrap().is_empty(), "{layout:?}");
        assert!(set.index.takes.lock().unwrap().is_empty(), "{layout:?}");
        assert_eq!(index_len(&set.upper), BLOCK + 3 * RECORD, "{layout:?}");

        set.data.next_takes_once(SECTOR);
        let written = set.file.write_at(0, &pattern(LEN, 3)).await.unwrap();
        assert_eq!(written, LEN, "{layout:?}");
        assert!(set.data.takes.lock().unwrap().is_empty(), "{layout:?}");

        assert_eq!(block(&set.file, 0).await, pattern(LEN, 3), "{layout:?}");
        assert_eq!(block(&set.file, 1).await, pattern(LEN, 2), "{layout:?}");
        drop(set.file);
        let file = set.upper.open(vec![]).await.unwrap();
        assert_eq!(block(&file, 0).await, pattern(LEN, 3), "{layout:?}");
        assert_eq!(block(&file, 1).await, pattern(LEN, 2), "{layout:?}");
    }
}

/// The place of the append is taken before the write and is not given back.
#[tokio::test]
async fn a_short_write_of_appended_data_fails_and_keeps_its_place() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let set = set(layout).await;
        let records = records_of(&set.upper);
        set.data.next_takes(SECTOR);
        let err = refused(set.file.write_at(BLOCK, &pattern(LEN, 2)).await);
        assert_message(&err, "a write of 3584 byte(s) at offset 8704 took 0");
        assert_eq!(block(&set.file, 1).await, vec![0u8; LEN], "{layout:?}");
        assert_eq!(records_of(&set.upper), records, "{layout:?}");

        set.file.write_at(BLOCK, &pattern(LEN, 3)).await.unwrap();
        let last = records_of(&set.upper).pop();
        assert_eq!(last, Some(data_mapping(8, 8, 24)), "{layout:?}");
        drop(set.file);
        let file = set.upper.open(vec![]).await.unwrap();
        assert_eq!(block(&file, 0).await, pattern(LEN, 1), "{layout:?}");
        assert_eq!(block(&file, 1).await, pattern(LEN, 3), "{layout:?}");
    }
}

/// The part that the file took is over the old bytes, so those sectors read mixed.
#[tokio::test]
async fn a_short_write_in_place_fails() {
    let set = set(RwLayout::HybridLogStructured).await;
    let records = records_of(&set.upper);
    let len = data_len(&set.upper);
    set.data.next_takes(SECTOR);
    let new = pattern(LEN, 2);
    let err = refused(set.file.write_at(0, &new).await);
    assert_message(&err, "a write of 3584 byte(s) at offset 4608 took 0");
    let mut mixed = pattern(LEN, 1);
    mixed[..SECTOR].copy_from_slice(&new[..SECTOR]);
    assert_eq!(block(&set.file, 0).await, mixed);
    assert_eq!(records_of(&set.upper), records);
    assert_eq!(data_len(&set.upper), len);
}

#[tokio::test]
async fn a_short_write_of_sparse_data_fails_and_adds_no_record() {
    let set = set(RwLayout::Sparse).await;
    let records = records_of(&set.upper);
    set.data.next_takes(SECTOR);
    let err = refused(set.file.write_at(BLOCK, &pattern(LEN, 2)).await);
    assert_message(&err, "a write of 3584 byte(s) at offset 8704 took 0");
    assert_eq!(block(&set.file, 1).await, vec![0u8; LEN]);
    assert_eq!(records_of(&set.upper), records);
}

/// The rule of a failed append holds: no later write is taken, and an open cuts the part
/// of the record.
#[tokio::test]
async fn a_short_append_to_the_index_file_fails_and_ends_the_writes() {
    for layout in [
        RwLayout::LogStructured,
        RwLayout::HybridLogStructured,
        RwLayout::Sparse,
    ] {
        let set = set(layout).await;
        set.index.next_takes(7);
        let err = refused(set.file.write_at(BLOCK, &pattern(LEN, 2)).await);
        assert_message(&err, "a write of 9 byte(s) at offset 4135 took 0");
        assert_eq!(index_len(&set.upper), BLOCK + 2 * RECORD + 7, "{layout:?}");
        let err = refused(set.file.write_at(2 * BLOCK, &pattern(LEN, 3)).await);
        assert_message(
            &err,
            "an earlier append to the index file failed: no write is taken until the file is \
             opened again",
        );
        assert_eq!(block(&set.file, 1).await, vec![0u8; LEN], "{layout:?}");
        drop(set.file);
        let file = set.upper.open(vec![]).await.unwrap();
        assert_eq!(index_len(&set.upper), BLOCK + 2 * RECORD, "{layout:?}");
        assert_eq!(block(&file, 0).await, pattern(LEN, 1), "{layout:?}");
        assert_eq!(block(&file, 1).await, vec![0u8; LEN], "{layout:?}");
    }
}

/// A full disk after a part: the call fails with the error of the file, and the files are
/// left as after a write that takes nothing.
#[tokio::test]
async fn a_full_disk_after_a_part_of_a_write_fails_it() {
    const FULL: &str = "no space left on device";
    for layout in [
        RwLayout::LogStructured,
        RwLayout::HybridLogStructured,
        RwLayout::Sparse,
    ] {
        let data = set(layout).await;
        let records = records_of(&data.upper);
        data.data.next_takes_and_is_full(SECTOR);
        let err = refused(data.file.write_at(BLOCK, &pattern(LEN, 2)).await);
        assert_message(&err, FULL);
        assert_eq!(block(&data.file, 1).await, vec![0u8; LEN], "{layout:?}");
        assert_eq!(records_of(&data.upper), records, "{layout:?}");

        let index = set(layout).await;
        index.index.next_takes_and_is_full(7);
        let err = refused(index.file.write_at(BLOCK, &pattern(LEN, 2)).await);
        assert_message(&err, FULL);
        assert_eq!(
            index_len(&index.upper),
            BLOCK + 2 * RECORD + 7,
            "{layout:?}"
        );
        let err = refused(index.file.write_at(2 * BLOCK, &pattern(LEN, 3)).await);
        assert_message(
            &err,
            "an earlier append to the index file failed: no write is taken until the file is \
             opened again",
        );
        assert_eq!(block(&index.file, 1).await, vec![0u8; LEN], "{layout:?}");
        drop(index.file);
        let file = index.upper.open(vec![]).await.unwrap();
        assert_eq!(index_len(&index.upper), BLOCK + 2 * RECORD, "{layout:?}");
        assert_eq!(block(&file, 0).await, pattern(LEN, 1), "{layout:?}");
        assert_eq!(block(&file, 1).await, vec![0u8; LEN], "{layout:?}");
    }

    // An appended write keeps its place.
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let set = set(layout).await;
        set.data.next_takes_and_is_full(SECTOR);
        let err = refused(set.file.write_at(BLOCK, &pattern(LEN, 2)).await);
        assert_message(&err, FULL);
        set.file.write_at(BLOCK, &pattern(LEN, 3)).await.unwrap();
        let last = records_of(&set.upper).pop();
        assert_eq!(last, Some(data_mapping(8, 8, 24)), "{layout:?}");
        drop(set.file);
        let file = set.upper.open(vec![]).await.unwrap();
        assert_eq!(block(&file, 0).await, pattern(LEN, 1), "{layout:?}");
        assert_eq!(block(&file, 1).await, pattern(LEN, 3), "{layout:?}");
    }

    // A write in place keeps the part that landed.
    let set = set(RwLayout::HybridLogStructured).await;
    let records = records_of(&set.upper);
    let len = data_len(&set.upper);
    set.data.next_takes_and_is_full(SECTOR);
    let new = pattern(LEN, 2);
    let err = refused(set.file.write_at(0, &new).await);
    assert_message(&err, FULL);
    let mut mixed = pattern(LEN, 1);
    mixed[..SECTOR].copy_from_slice(&new[..SECTOR]);
    assert_eq!(block(&set.file, 0).await, mixed);
    assert_eq!(records_of(&set.upper), records);
    assert_eq!(data_len(&set.upper), len);
}
