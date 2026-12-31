//! Tests of a write whose future is dropped before the write ends. The file under it goes on
//! with the write that it was given, as `LocalFile` does on the blocking pool. A later write
//! that was acknowledged must keep its bytes and its record.
//!
//! No test asks the later write to end before the dropped one has landed: it may wait for it.

use super::port_readonly::write_layer;
use super::port_readwrite_open::{BLOCK, MIB};
use super::port_readwrite_write::LAYOUTS;
use super::sealed::open_file_ro;
use crate::lsmt_file::error::Result;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{
    LSMTFile, LayerInfo, RwLayout, create_file_rw, open_file_rw, stack_files_unchecked,
};
use async_trait::async_trait;
use bytes::Bytes;
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::sync::Notify;
use uuid::Uuid;

const BLOCK_LEN: usize = 4096;

/// A file in memory. While `holds` is set, a write hands its bytes to a task of its own, which
/// waits for the test: a drop of the future does not stop it.
#[derive(Default)]
struct Held {
    bytes: Arc<Mutex<Vec<u8>>>,
    holds: AtomicBool,
    held: Notify,
    go_on: Arc<Notify>,
    landed: Arc<Notify>,
}

/// Waits for `event`, and fails the test after 10 seconds.
async fn wait(event: &Notify, what: &str) {
    tokio::time::timeout(Duration::from_secs(10), event.notified())
        .await
        .expect(what);
}

fn put(bytes: &Mutex<Vec<u8>>, offset: u64, data: &[u8]) {
    let mut bytes = bytes.lock().unwrap();
    let start = usize::try_from(offset).unwrap();
    let end = start + data.len();
    if bytes.len() < end {
        bytes.resize(end, 0);
    }
    bytes[start..end].copy_from_slice(data);
}

impl Held {
    /// Lets the held write go on and waits until its bytes are in the file.
    async fn land(&self) {
        self.go_on.notify_one();
        wait(&self.landed, "the held write did not land").await;
    }
}

#[async_trait]
impl VirtualFile for Held {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let bytes = self.bytes.lock().unwrap();
        let start = usize::try_from(offset).unwrap().min(bytes.len());
        let end = start.saturating_add(len).min(bytes.len());
        Ok(Bytes::copy_from_slice(&bytes[start..end]))
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        if !self.holds.load(Ordering::SeqCst) {
            put(&self.bytes, offset, data);
            return Ok(data.len());
        }
        let bytes = self.bytes.clone();
        let go_on = self.go_on.clone();
        let landed = self.landed.clone();
        let data = data.to_vec();
        let task = tokio::spawn(async move {
            go_on.notified().await;
            put(&bytes, offset, &data);
            landed.notify_one();
            data.len()
        });
        self.held.notify_one();
        Ok(task.await.unwrap())
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.bytes.lock().unwrap().len() as u64)
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        let size = usize::try_from(size).unwrap();
        self.bytes.lock().unwrap().resize(size, 0);
        Ok(())
    }

    async fn preallocate(&self, _offset: u64, _len: u64) -> Result<bool> {
        Ok(true)
    }

    async fn sync(&self) -> Result<()> {
        Ok(())
    }
}

/// Lets the tasks of the runtime work until none of them can go on without the test.
async fn quiet() {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}

/// Block 0 has data. A second write of it is dropped while its data write is held. Then a
/// write of the block at `offset` starts, the dropped write lands, and the new write ends.
/// The block at `offset` must have the bytes of the last write, now and after an open.
async fn the_last_write_must_stay(layout: RwLayout, offset: u64) {
    let data = Arc::new(Held::default());
    let index = Arc::new(Held::default());
    let mut info = LayerInfo::new(data.clone(), Some(index.clone()), MIB);
    info.rw_layout = layout;
    let file = create_file_rw(info).await.unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    file.write_at(0, &[1; BLOCK_LEN]).await.unwrap();

    data.holds.store(true, Ordering::SeqCst);
    {
        let dropped = [2; BLOCK_LEN];
        let mut write = pin!(file.write_at(0, &dropped));
        let poll = write.as_mut().poll(&mut cx);
        assert!(poll.is_pending(), "{layout:?}: the write was not held");
    }
    wait(&data.held, "no data write was held").await;
    data.holds.store(false, Ordering::SeqCst);

    let written = {
        let last = [3; BLOCK_LEN];
        let mut write = pin!(file.write_at(offset, &last));
        let mut ended = None;
        for _ in 0..100 {
            if let Poll::Ready(written) = write.as_mut().poll(&mut cx) {
                ended = Some(written);
                break;
            }
            tokio::task::yield_now().await;
        }
        data.land().await;
        match ended {
            Some(written) => written,
            None => tokio::time::timeout(Duration::from_secs(10), write)
                .await
                .expect("the last write did not end"),
        }
    };
    assert_eq!(written.unwrap(), BLOCK_LEN, "{layout:?}");
    quiet().await;
    let live = file.read_at(offset, BLOCK_LEN).await.unwrap();
    assert_eq!(live[..], [3; BLOCK_LEN], "{layout:?}: before the open");

    drop(file);
    let file = open_file_rw(data, Some(index)).await.unwrap();
    let opened = file.read_at(offset, BLOCK_LEN).await.unwrap();
    assert_eq!(opened[..], [3; BLOCK_LEN], "{layout:?}: after the open");
}

#[tokio::test]
async fn a_dropped_log_write_must_not_replace_a_later_write_of_the_block() {
    the_last_write_must_stay(RwLayout::LogStructured, 0).await;
}

#[tokio::test]
async fn a_dropped_hybrid_write_must_not_replace_a_later_write_of_the_block() {
    the_last_write_must_stay(RwLayout::HybridLogStructured, 0).await;
}

#[tokio::test]
async fn a_dropped_sparse_write_must_not_replace_a_later_write_of_the_block() {
    the_last_write_must_stay(RwLayout::Sparse, 0).await;
}

#[tokio::test]
async fn a_dropped_log_write_must_not_replace_a_later_write_of_another_block() {
    the_last_write_must_stay(RwLayout::LogStructured, BLOCK).await;
}

/// Drops a write of block 0 whose record is held, writes block 1, and returns the first byte
/// of block 1 after the two files are opened again, or `None` if the write of block 1 was
/// refused. The held record lands before the write of block 1 or after its first poll.
async fn block_1_after_a_dropped_write(layout: RwLayout, lands_before: bool) -> Option<u8> {
    let data = Arc::new(Held::default());
    let index = Arc::new(Held::default());
    let mut info = LayerInfo::new(data.clone(), Some(index.clone()), MIB);
    info.rw_layout = layout;
    let file = create_file_rw(info).await.unwrap();
    let mut cx = Context::from_waker(Waker::noop());

    index.holds.store(true, Ordering::SeqCst);
    {
        let first = [1; BLOCK_LEN];
        let mut write = pin!(file.write_at(0, &first));
        let poll = write.as_mut().poll(&mut cx);
        assert!(poll.is_pending(), "{layout:?}: the write was not held");
    }
    wait(&index.held, "no record was held").await;
    index.holds.store(false, Ordering::SeqCst);

    if lands_before {
        index.land().await;
    }
    let written = {
        let second = [2; BLOCK_LEN];
        let mut write = pin!(file.write_at(BLOCK, &second));
        let poll = write.as_mut().poll(&mut cx);
        if !lands_before {
            index.land().await;
        }
        match poll {
            Poll::Ready(written) => written,
            Poll::Pending => write.await,
        }
    };
    if written.is_err() {
        return None;
    }
    let live = file.read_at(BLOCK, BLOCK_LEN).await.unwrap();
    assert_eq!(live[..], [2; BLOCK_LEN], "{layout:?}: before the open");

    drop(file);
    let file = open_file_rw(data, Some(index)).await.unwrap();
    Some(file.read_at(BLOCK, BLOCK_LEN).await.unwrap()[0])
}

/// The control of the tests below: it passes with and without a mend.
#[tokio::test]
async fn a_dropped_record_that_lands_before_the_next_write_takes_nothing() {
    for layout in LAYOUTS {
        let byte = block_1_after_a_dropped_write(layout, true).await;
        assert!(matches!(byte, None | Some(2)), "{layout:?}: {byte:?}");
    }
}

/// If the write of block 1 was acknowledged, an open must find it.
async fn the_next_write_must_be_found(layout: RwLayout) {
    let byte = block_1_after_a_dropped_write(layout, false).await;
    assert!(
        matches!(byte, None | Some(2)),
        "{layout:?}: block 1 is lost after an open: {byte:?}"
    );
}

#[tokio::test]
async fn a_dropped_log_write_must_not_take_the_place_of_the_next_record() {
    the_next_write_must_be_found(RwLayout::LogStructured).await;
}

#[tokio::test]
async fn a_dropped_hybrid_write_must_not_take_the_place_of_the_next_record() {
    the_next_write_must_be_found(RwLayout::HybridLogStructured).await;
}

#[tokio::test]
async fn a_dropped_sparse_write_must_not_take_the_place_of_the_next_record() {
    the_next_write_must_be_found(RwLayout::Sparse).await;
}

/// Starts a write of block 0 whose data write is held, and drops it. Returns the files of the
/// log upper with that write still on its way.
async fn files_with_a_held_write() -> (Arc<Held>, Arc<Held>, LSMTFile) {
    let data = Arc::new(Held::default());
    let index = Arc::new(Held::default());
    let info = LayerInfo::new(data.clone(), Some(index.clone()), MIB);
    let file = create_file_rw(info).await.unwrap();
    data.holds.store(true, Ordering::SeqCst);
    {
        let dropped = [2; BLOCK_LEN];
        let mut write = pin!(file.write_at(0, &dropped));
        let poll = write.as_mut().poll(&mut Context::from_waker(Waker::noop()));
        assert!(poll.is_pending(), "the write was not held");
    }
    wait(&data.held, "no data write was held").await;
    data.holds.store(false, Ordering::SeqCst);
    (data, index, file)
}

/// Polls `opening` while the write is held, lets the write land, and returns what `opening`
/// gives. It must not be done before the write is.
async fn done_after_the_write<T>(data: &Held, opening: impl Future<Output = T>) -> T {
    let mut opening = pin!(opening);
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..100 {
        let poll = opening.as_mut().poll(&mut cx);
        assert!(poll.is_pending(), "it did not wait for the write");
        tokio::task::yield_now().await;
    }
    data.land().await;
    tokio::time::timeout(Duration::from_secs(10), opening)
        .await
        .expect("it did not end after the write")
}

#[tokio::test]
async fn an_open_waits_for_a_write_task_of_the_same_files() {
    let (data, index, file) = files_with_a_held_write().await;
    drop(file);
    let opening = open_file_rw(data.clone(), Some(index));
    let file = done_after_the_write(&data, opening).await.unwrap();
    assert_eq!(
        file.read_at(0, BLOCK_LEN).await.unwrap()[..],
        [2; BLOCK_LEN]
    );
}

#[tokio::test]
async fn stack_files_waits_for_a_write_task_of_the_write_file() {
    let dir = tempfile::tempdir().unwrap();
    let layer = write_layer(&dir, "layer", MIB, &[(BLOCK, 1)], Uuid::now_v7(), None);
    let lower = open_file_ro(layer).await.unwrap();
    let (data, _index, file) = files_with_a_held_write().await;
    let stacking = stack_files_unchecked(file, &lower);
    let stacked = done_after_the_write(&data, stacking).await.unwrap();
    assert_eq!(
        stacked.read_at(0, BLOCK_LEN).await.unwrap()[..],
        [2; BLOCK_LEN]
    );
}
