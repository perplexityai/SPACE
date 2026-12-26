//! Tests of an undo whose future is dropped while its cut still runs: an undo or an open
//! through new file objects of the same paths must not let the cut land after a write that
//! was answered and synced. They are not in the ported source.

use super::port_readwrite_dropped::until;
use super::port_readwrite_open::{MIB, Upper};
use super::port_readwrite_write::pattern;
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::Result;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{LSMTFile, RwLayout, create_file_rw, undo_unfinished_seal};
use async_trait::async_trait;
use bytes::Bytes;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::timeout;
use uuid::Uuid;

const SIZE: usize = MIB as usize;
const LIMIT: Duration = Duration::from_secs(30);
const AT: usize = 65536;
const LAYOUTS: [RwLayout; 3] = [
    RwLayout::LogStructured,
    RwLayout::HybridLogStructured,
    RwLayout::Sparse,
];

/// A data file whose truncate is held. As a task of the blocking pool, it goes on after its
/// future is dropped.
struct HeldCut {
    inner: Arc<LocalFile>,
    reached: Notify,
    release: Arc<Notify>,
    landed: Arc<Notify>,
}

#[async_trait]
impl VirtualFile for HeldCut {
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

fn opened(path: &PathBuf) -> Arc<LocalFile> {
    Arc::new(LocalFile::open_rw(path, false).unwrap())
}

/// Drops an undo while its cut is held. Then, through new file objects: an undo if `undo`,
/// an open, a write and a sync. Then the cut goes on. The synced write must be there.
async fn synced_write_after_a_dropped_undo_stays(layout: RwLayout, undo: bool) {
    let about = format!("{layout:?}, second undo: {undo}");
    // Its own uuid, so that only the calls of this test are counted as waiting.
    let uuid = Uuid::now_v7();
    let upper = Upper::new();
    let mut info = upper.info(layout, MIB);
    info.uuid = uuid;
    create_file_rw(info).await.unwrap();
    let file = upper.open(vec![]).await.unwrap();
    let mut image = vec![0; SIZE];
    let first = pattern(4096, 1);
    file.write_at(0, &first).await.unwrap();
    image[..4096].copy_from_slice(&first);
    let (data_len, index_len) = file.sync_for_undo(LIMIT).await.unwrap();
    file.close_seal().await.unwrap();
    drop(file);
    // The seal ended before its trailer: an open takes the file.
    let (data_path, index_path) = (upper.data_path(), upper.index_path());
    let mut bytes = fs::read(&data_path).unwrap();
    let trailer = bytes.len() - 4096;
    bytes[trailer..].fill(0);
    fs::write(&data_path, bytes).unwrap();

    let held = Arc::new(HeldCut {
        inner: opened(&data_path),
        reached: Notify::new(),
        release: Arc::new(Notify::new()),
        landed: Arc::new(Notify::new()),
    });
    {
        let index = index_len.map(|_| opened(&index_path) as Arc<dyn VirtualFile>);
        let mut call = Box::pin(undo_unfinished_seal(
            held.clone(),
            index,
            data_len,
            index_len,
        ));
        tokio::select! {
            _ = &mut call => panic!("{about}: the undo made no cut"),
            () = held.reached.notified() => {}
        }
    }

    let (d, i) = (data_path.clone(), index_path.clone());
    let later = tokio::spawn(async move {
        let (data, index) = (opened(&d), opened(&i));
        if undo {
            let index = index_len.map(|_| index.clone() as Arc<dyn VirtualFile>);
            undo_unfinished_seal(data.clone(), index, data_len, index_len)
                .await
                .unwrap();
        }
        let file = LSMTFile::open(data, Some(index), None, vec![])
            .await
            .unwrap();
        file.write_at(AT as u64, &pattern(4096, 2)).await.unwrap();
        file.sync().await.unwrap();
    });
    // The cut is let go only when the later call waits for the dropped undo. A call that
    // does not wait ends here, with its write answered before the cut lands.
    until(
        "the later call neither waited for the undo nor ended",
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

    image[AT..AT + 4096].copy_from_slice(&pattern(4096, 2));
    let file = match upper.open(vec![]).await {
        Ok(file) => file,
        Err(error) => panic!("{about}: a synced write is lost, the open fails: {error}"),
    };
    assert!(
        file.read_at(0, SIZE).await.unwrap() == image,
        "{about}: a synced write is lost"
    );
    assert!(!early, "{about}: the later call did not wait for the cut");
}

#[tokio::test]
async fn a_write_after_a_dropped_undo_and_an_undo_on_new_files_is_not_cut() {
    for layout in LAYOUTS {
        synced_write_after_a_dropped_undo_stays(layout, true).await;
    }
}

#[tokio::test]
async fn a_write_after_a_dropped_undo_and_an_open_on_new_files_is_not_cut() {
    for layout in LAYOUTS {
        synced_write_after_a_dropped_undo_stays(layout, false).await;
    }
}
