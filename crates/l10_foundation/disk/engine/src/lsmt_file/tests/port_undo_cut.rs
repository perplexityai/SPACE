//! Tests of the cut that `sync_for_undo` makes in a long data file, and of the undo
//! after it.

use super::port_readwrite_dropped::until;
use super::port_readwrite_open::{MIB, Upper};
use super::port_readwrite_write::pattern;
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{LSMTFile, RwLayout, create_file_rw, undo_unfinished_seal};
use async_trait::async_trait;
use bytes::Bytes;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::timeout;
use uuid::Uuid;

const SIZE: usize = MIB as usize;
const LIMIT: Duration = Duration::from_secs(30);
const CHUNK: u64 = 65536;
const GIB: u64 = 1 << 30;

/// A data file whose next writes can be lost, with an error. Preallocation goes to the file.
struct Lossy {
    inner: Arc<LocalFile>,
    lost: AtomicUsize,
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

    async fn preallocate(&self, offset: u64, len: u64) -> Result<bool> {
        self.inner.preallocate(offset, len).await
    }
}

/// Every byte of the first 4 MiB of the layer is the byte of `image`.
async fn holds(file: &LSMTFile, image: &[u8], when: &str) {
    for (i, want) in image.chunks(SIZE).enumerate() {
        let got = file.read_at(i as u64 * MIB, SIZE).await.unwrap();
        assert!(got == want, "{when}: MiB {i} differs");
    }
}

async fn put(file: &LSMTFile, image: &mut [u8], at: usize, seed: usize) {
    let block = pattern(4096, seed);
    file.write_at(at as u64, &block).await.unwrap();
    image[at..at + 4096].copy_from_slice(&block);
}

async fn hybrid(virtual_size: u64) -> (Upper, Uuid) {
    let uuid = Uuid::now_v7();
    let upper = Upper::new();
    let mut info = upper.info(RwLayout::HybridLogStructured, virtual_size);
    info.uuid = uuid;
    create_file_rw(info).await.unwrap();
    (upper, uuid)
}

/// Mapped synced data, many failed appends, a new open, writes and a sync, the cut of
/// `sync_for_undo`, a write after the cut with preallocation on, a new open, a seal, an undo.
#[tokio::test]
async fn every_acknowledged_byte_stays_over_the_cut_and_the_undo() {
    let (upper, _) = hybrid(4 * MIB).await;
    let data = Arc::new(Lossy {
        inner: upper.data.clone(),
        lost: AtomicUsize::new(0),
        torn: AtomicBool::new(false),
    });
    let open = || LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![]);
    let mut image = vec![0; 4 * SIZE];
    let file = open().await.unwrap();
    put(&file, &mut image, 0, 1).await;
    put(&file, &mut image, 8192, 2).await;
    file.sync().await.unwrap();
    let append = pattern(SIZE, 9);
    data.lost.store(1100, Ordering::SeqCst);
    for _ in 0..1100 {
        file.write_at(MIB, &append).await.unwrap_err();
    }
    data.torn.store(true, Ordering::SeqCst);
    file.write_at(MIB, &append).await.unwrap_err();
    drop(file);
    assert!(data.size().await.unwrap() > GIB, "the file is not long");

    let file = open().await.unwrap();
    put(&file, &mut image, 2 * SIZE, 3).await;
    put(&file, &mut image, 0, 4).await;
    file.sync().await.unwrap();
    holds(&file, &image, "before the cut").await;
    let (cut_len, _) = file.sync_for_undo(LIMIT).await.unwrap();
    assert!(cut_len < MIB, "not cut: {cut_len}");
    holds(&file, &image, "after the cut").await;

    file.set_prealloc_chunk_size(CHUNK);
    put(&file, &mut image, 3 * SIZE, 5).await;
    file.sync().await.unwrap();
    let physical = data.size().await.unwrap();
    assert!(
        physical >= cut_len + CHUNK,
        "no preallocation after the cut: {physical} after {cut_len}"
    );
    drop(file);

    let file = open().await.unwrap();
    holds(&file, &image, "opened again").await;
    let (data_len, index_len) = file.sync_for_undo(LIMIT).await.unwrap();
    file.close_seal().await.unwrap();
    drop(file);
    let index = index_len.map(|_| upper.index.clone() as Arc<dyn VirtualFile>);
    assert!(
        undo_unfinished_seal(upper.data.clone(), index, data_len, index_len)
            .await
            .unwrap()
    );
    let file = open().await.unwrap();
    holds(&file, &image, "after the undo").await;
}

/// The data file of a hybrid upper with one block, made `len` bytes long. The append end
/// of the next open is 8192.
async fn long(extra: u64) -> (Upper, Uuid, u64) {
    let (upper, uuid) = hybrid(MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    file.write_at(0, &pattern(4096, 1)).await.unwrap();
    file.sync().await.unwrap();
    drop(file);
    let len = 8192 + 2 * MIB + GIB + 4096 + extra;
    upper.set_data_len(len);
    (upper, uuid, len)
}

#[tokio::test]
async fn a_file_of_exactly_the_longest_length_is_not_cut() {
    let (upper, _, longest) = long(0).await;
    let file = upper.open(vec![]).await.unwrap();
    assert_eq!(file.sync_for_undo(LIMIT).await.unwrap().0, longest);
    drop(file);
    upper.set_data_len(longest + 4096);
    let file = upper.open(vec![]).await.unwrap();
    assert_eq!(file.sync_for_undo(LIMIT).await.unwrap().0, 8192);
    assert!(file.read_at(0, 4096).await.unwrap() == pattern(4096, 1));
}

#[tokio::test]
async fn a_replaced_object_cuts_nothing() {
    let (upper, _, len) = long(4096).await;
    let file = upper.open(vec![]).await.unwrap();
    file.mark_replaced();
    file.sync_for_undo(LIMIT).await.unwrap_err();
    assert_eq!(upper.data.size().await.unwrap(), len);
}

/// A data file whose truncate is held. It goes on after its future is dropped.
struct Held {
    inner: Arc<LocalFile>,
    reached: Notify,
    release: Arc<Notify>,
    landed: Arc<Notify>,
}

#[async_trait]
impl VirtualFile for Held {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }

    async fn sync(&self) -> Result<()> {
        self.inner.sync().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        let (inner, release, landed) = (
            self.inner.clone(),
            self.release.clone(),
            self.landed.clone(),
        );
        let pool = tokio::spawn(async move {
            release.notified().await;
            let cut = inner.truncate(size).await;
            landed.notify_one();
            cut
        });
        self.reached.notify_one();
        pool.await.unwrap()
    }
}

#[tokio::test]
async fn a_write_after_a_dropped_cut_and_a_new_open_stays() {
    let (upper, uuid, _) = long(4096).await;
    let held = Arc::new(Held {
        inner: upper.data.clone(),
        reached: Notify::new(),
        release: Arc::new(Notify::new()),
        landed: Arc::new(Notify::new()),
    });
    let file = LSMTFile::open(held.clone(), Some(upper.index.clone()), None, vec![])
        .await
        .unwrap();
    {
        let mut call = Box::pin(file.sync_for_undo(LIMIT));
        tokio::select! {
            _ = &mut call => panic!("sync_for_undo made no cut"),
            () = held.reached.notified() => {}
        }
    }
    drop(file);

    let (d, i) = (upper.data_path(), upper.index_path());
    let later = tokio::spawn(async move {
        let data = Arc::new(LocalFile::open_rw(&d, false).unwrap());
        let index = Arc::new(LocalFile::open_rw(&i, false).unwrap());
        let file = LSMTFile::open(data, Some(index), None, vec![])
            .await
            .unwrap();
        file.write_at(65536, &pattern(4096, 2)).await.unwrap();
        file.sync().await.unwrap();
    });
    until(
        "the later open neither waited for the cut nor ended",
        || later.is_finished() || LSMTFile::waiting_opens(uuid) == 1,
    )
    .await;
    let early = later.is_finished();
    held.release.notify_one();
    held.landed.notified().await;
    timeout(LIMIT, later)
        .await
        .expect("the later calls did not end after the cut")
        .unwrap();

    let file = upper.open(vec![]).await.unwrap();
    assert!(file.read_at(0, 4096).await.unwrap() == pattern(4096, 1));
    assert!(
        file.read_at(65536, 4096).await.unwrap() == pattern(4096, 2),
        "a synced write is lost"
    );
    assert!(!early, "the later open did not wait for the cut");
}
