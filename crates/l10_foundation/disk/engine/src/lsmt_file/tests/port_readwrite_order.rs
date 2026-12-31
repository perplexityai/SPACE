//! Tests of the read-write file for calls that meet: a read and a write of the same blocks,
//! a write beside another write, a write over blocks of which some are mapped and some are
//! not, and a write whose data write fails.
//!
//! How a test sees that a call waits: the data file is a `Gated` file in memory, which never
//! waits by itself. The test stops one call at the gate of that file and then polls the other
//! call many times, with a turn for the tasks of the runtime after each poll. A call that
//! nothing holds ends in these polls, also if it works in a task of its own. No test sleeps.
//! `end` has a time limit, so a call that nobody wakes fails its test and does not hang it.

use super::port_readwrite_open::{BLOCK, MIB, RECORD, Upper, assert_message, refused};
use super::port_readwrite_write::{
    LAYOUTS, data_at, data_mapping, index_len, pattern, upper_mappings,
};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{LSMTFile, LayerInfo, RwLayout, create_file_rw};
use async_trait::async_trait;
use bytes::Bytes;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::sync::Notify;

/// How many turns a call gets to end or to come to the gate.
const TURNS: usize = 100;

/// A file in memory that can hold a read or a write until the test opens its gate. The call
/// is held before it reads or writes a byte.
#[derive(Default)]
struct Gated {
    bytes: Mutex<Vec<u8>>,
    /// The gate that the next read or write takes.
    next_gate: Mutex<Option<Arc<Notify>>>,
}

impl Gated {
    async fn pass(&self) {
        let gate = self.next_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.notified().await;
        }
    }

    /// Polls `call` until its read or write of this file is held, and gives the gate that
    /// holds it. `notify_one` opens the gate.
    async fn hold<F: Future + Unpin>(&self, call: &mut F) -> Arc<Notify> {
        let gate = Arc::new(Notify::new());
        *self.next_gate.lock().unwrap() = Some(gate.clone());
        for _ in 0..TURNS {
            assert!(poll_once(call).is_pending(), "the call was not held");
            if self.next_gate.lock().unwrap().is_none() {
                return gate;
            }
            tokio::task::yield_now().await;
        }
        panic!("the call did not come to the data file");
    }
}

#[async_trait]
impl VirtualFile for Gated {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.pass().await;
        let bytes = self.bytes.lock().unwrap();
        let start = usize::try_from(offset).unwrap().min(bytes.len());
        let end = start.saturating_add(len).min(bytes.len());
        Ok(Bytes::copy_from_slice(&bytes[start..end]))
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.pass().await;
        let mut bytes = self.bytes.lock().unwrap();
        let start = usize::try_from(offset).unwrap();
        let end = start + data.len();
        if bytes.len() < end {
            bytes.resize(end, 0);
        }
        bytes[start..end].copy_from_slice(data);
        Ok(data.len())
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.bytes.lock().unwrap().len() as u64)
    }
}

/// A new hybrid upper whose data file is `Gated`.
async fn gated_hybrid() -> (Arc<Gated>, LSMTFile) {
    let data = Arc::new(Gated::default());
    let index = Arc::new(Gated::default());
    let mut info = LayerInfo::new(data.clone(), Some(index), MIB);
    info.rw_layout = RwLayout::HybridLogStructured;
    let file = create_file_rw(info).await.unwrap();
    (data, file)
}

/// One poll of `call` with a waker that does nothing.
fn poll_once<F: Future + Unpin>(call: &mut F) -> Poll<F::Output> {
    Pin::new(call).poll(&mut Context::from_waker(Waker::noop()))
}

/// Whether `call` does not end in `TURNS` polls.
async fn waits<F: Future + Unpin>(call: &mut F) -> bool {
    for _ in 0..TURNS {
        if poll_once(call).is_ready() {
            return false;
        }
        tokio::task::yield_now().await;
    }
    true
}

/// The value of `call`, which must end without an error inside the time limit.
async fn end<T>(call: impl Future<Output = Result<T>>) -> T {
    tokio::time::timeout(Duration::from_secs(10), call)
        .await
        .expect("the call did not end")
        .unwrap()
}

// ---------------------------------------------------------------------------
// a read and a write that meet in a hybrid upper
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_write_that_ends_does_not_free_the_blocks_of_another_write() {
    let (data, file) = gated_hybrid().await;
    end(file.write_at(0, &pattern(4096, 70))).await;

    let new = pattern(4096, 71);
    let mut write = file.write_at(0, &new);
    let gate = data.hold(&mut write).await;
    // A write of another block starts after the held one and runs to its end.
    let other = pattern(4096, 72);
    end(file.write_at(4096, &other)).await;

    let mut read = file.read_at(0, 4096);
    assert!(
        waits(&mut read).await,
        "the read did not wait for the write of its block"
    );

    gate.notify_one();
    assert_eq!(end(write).await, 4096);
    assert_eq!(end(read).await, &new[..]);
    assert_eq!(end(file.read_at(4096, 4096)).await, &other[..]);
}

/// Two writes in place are held, and the one that started last ends first. It gives back its
/// own block and not that of the other write.
#[tokio::test]
async fn of_two_held_writes_the_one_that_ends_first_frees_its_own_block_only() {
    let (data, file) = gated_hybrid().await;
    end(file.write_at(0, &pattern(8192, 83))).await;

    let first_bytes = pattern(4096, 84);
    let mut first = file.write_at(0, &first_bytes);
    let first_gate = data.hold(&mut first).await;
    let second_bytes = pattern(4096, 85);
    let mut second = file.write_at(4096, &second_bytes);
    let second_gate = data.hold(&mut second).await;

    second_gate.notify_one();
    assert_eq!(end(second).await, 4096);
    let mut read = file.read_at(0, 4096);
    assert!(
        waits(&mut read).await,
        "the read did not wait for the write of its block"
    );
    assert_eq!(end(file.read_at(4096, 4096)).await, &second_bytes[..]);

    first_gate.notify_one();
    assert_eq!(end(first).await, 4096);
    assert_eq!(end(read).await, &first_bytes[..]);
}

#[tokio::test]
async fn a_write_in_place_holds_each_of_its_blocks() {
    let (data, file) = gated_hybrid().await;
    end(file.write_at(0, &pattern(8192, 73))).await;

    let new = pattern(8192, 74);
    let mut write = file.write_at(0, &new);
    let gate = data.hold(&mut write).await;
    // A block after the write is free.
    assert!(!waits(&mut file.read_at(8192, 4096)).await);

    // The last block of the write is not.
    let mut read = file.read_at(4096, 4096);
    assert!(
        waits(&mut read).await,
        "the read did not wait for the write of its block"
    );
    let last = pattern(4096, 75);
    let mut second = file.write_at(4096, &last);
    assert!(
        waits(&mut second).await,
        "the second write did not wait for the first one"
    );

    gate.notify_one();
    assert_eq!(end(write).await, 8192);
    assert_eq!(end(read).await, &new[4096..]);
    assert_eq!(end(second).await, 4096);
    assert_eq!(end(file.read_at(0, 4096)).await, &new[..4096]);
    assert_eq!(end(file.read_at(4096, 4096)).await, &last[..]);
}

/// The held write starts at block 2, so the start of its range is not 0.
#[tokio::test]
async fn a_write_in_place_past_the_first_blocks_holds_its_own_block_only() {
    let (data, file) = gated_hybrid().await;
    end(file.write_at(8192, &pattern(4096, 86))).await;

    let new = pattern(4096, 87);
    let mut write = file.write_at(8192, &new);
    let gate = data.hold(&mut write).await;
    assert!(
        !waits(&mut file.read_at(12288, 4096)).await,
        "the read waited for a write of another block"
    );
    let mut read = file.read_at(8192, 4096);
    assert!(
        waits(&mut read).await,
        "the read did not wait for the write of its block"
    );

    gate.notify_one();
    assert_eq!(end(write).await, 4096);
    assert_eq!(end(read).await, &new[..]);
}

#[tokio::test]
async fn a_read_holds_each_of_its_blocks_against_a_write_in_place() {
    let (data, file) = gated_hybrid().await;
    let old = pattern(8192, 76);
    end(file.write_at(0, &old)).await;

    let mut read = file.read_at(0, 8192);
    let gate = data.hold(&mut read).await;
    // A write of a block after the read does not wait.
    end(file.write_at(8192, &pattern(4096, 77))).await;

    // A write of the last block of the read does.
    let new = pattern(4096, 78);
    let mut write = file.write_at(4096, &new);
    assert!(
        waits(&mut write).await,
        "the write did not wait for the read of its block"
    );

    gate.notify_one();
    assert_eq!(end(read).await, &old[..]);
    assert_eq!(end(write).await, 4096);
    assert_eq!(end(file.read_at(0, 4096)).await, &old[..4096]);
    assert_eq!(end(file.read_at(4096, 4096)).await, &new[..]);
}

/// The first write of a block needs the lock of the index after its data write. A read that
/// waits for that write must not hold the lock.
#[tokio::test]
async fn a_read_that_waits_for_the_first_write_of_a_block_lets_the_write_end() {
    let (data, file) = gated_hybrid().await;
    let new = pattern(4096, 79);
    let mut write = file.write_at(0, &new);
    let gate = data.hold(&mut write).await;

    let mut read = file.read_at(0, 4096);
    assert!(
        waits(&mut read).await,
        "the read did not wait for the write of its block"
    );

    gate.notify_one();
    assert_eq!(end(write).await, 4096);
    assert_eq!(end(read).await, &new[..]);
}

/// A read looks its blocks up before it knows that it must wait. After the wait it looks
/// them up again and keeps nothing of the first answer: here the write gives block 0 a
/// mapping that the first answer, which holds block 1 only, does not have.
#[tokio::test]
async fn a_read_that_waited_for_a_write_uses_the_mappings_of_after_the_wait() {
    let (data, file) = gated_hybrid().await;
    let old = pattern(4096, 89);
    end(file.write_at(4096, &old)).await;

    let new = pattern(4096, 90);
    let mut write = file.write_at(0, &new);
    let gate = data.hold(&mut write).await;
    let mut read = file.read_at(0, 8192);
    assert!(
        waits(&mut read).await,
        "the read did not wait for the write of its block"
    );

    gate.notify_one();
    assert_eq!(end(write).await, 4096);
    let bytes = end(read).await;
    assert_eq!(bytes[..4096], new[..]);
    assert_eq!(bytes[4096..], old[..]);
}

/// A hybrid write takes its places of the data file while it holds the write lock of the
/// index, so no two writes plan at one time. A reader of the index holds that lock off: the
/// write must not come to its data write.
#[tokio::test]
async fn a_hybrid_write_does_not_plan_while_the_index_is_read() {
    let (data, file) = gated_hybrid().await;
    let index = file.index();
    let reader = index.read().await;

    let new = pattern(4096, 91);
    let mut write = file.write_at(0, &new);
    assert!(waits(&mut write).await, "the write did not wait");
    assert_eq!(
        data.size().await.unwrap(),
        BLOCK,
        "the write planned while the index was read"
    );

    drop(reader);
    assert_eq!(end(write).await, 4096);
    assert_eq!(end(file.read_at(0, 4096)).await, &new[..]);
}

// ---------------------------------------------------------------------------
// which bytes a write takes, and a data write that fails
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_hybrid_write_over_mapped_blocks_and_the_gap_between_them_gives_each_its_own_bytes() {
    let upper = Upper::created(RwLayout::HybridLogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    end(file.write_at(0, &pattern(4096, 80))).await;
    end(file.write_at(8192, &pattern(4096, 81))).await;

    // Blocks 0 and 2 are written in place, and block 1 is appended.
    let new = pattern(12288, 82);
    assert_ne!(new[..4096], new[4096..8192]);
    assert_eq!(end(file.write_at(0, &new)).await, 12288);
    assert_eq!(
        upper_mappings(&file).await,
        [
            data_mapping(0, 8, 8),
            data_mapping(8, 8, 24),
            data_mapping(16, 8, 16),
        ]
    );
    assert_eq!(data_at(&upper, BLOCK, 4096), new[..4096]);
    assert_eq!(data_at(&upper, 3 * BLOCK, 4096), new[4096..8192]);
    assert_eq!(data_at(&upper, 2 * BLOCK, 4096), new[8192..]);
    assert_eq!(end(file.read_at(0, 12288)).await, &new[..]);
}

/// The write runs in a task, so a panic in it comes to the test as an error.
#[tokio::test]
async fn a_hybrid_write_in_a_task_ends_without_a_panic() {
    let upper = Upper::created(RwLayout::HybridLogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    let new = pattern(4096, 88);
    let data = new.clone();
    let written = tokio::spawn(async move { file.write_at(0, &data).await.unwrap() })
        .await
        .expect("the write panicked");
    assert_eq!(written, 4096);
    assert_eq!(data_at(&upper, BLOCK, 4096), new);
}

/// A data file whose writes fail while `fail` is set. Nothing is written then.
struct FailingData {
    inner: Arc<LocalFile>,
    fail: AtomicBool,
}

#[async_trait]
impl VirtualFile for FailingData {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        if self.fail.load(Ordering::Acquire) {
            bail!("the data write fails");
        }
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.inner.truncate(size).await
    }
}

/// The bytes go to the data file before the record goes to the index file: a write whose
/// data write fails leaves no record, in each layout, and the opened upper reads zeros.
#[tokio::test]
async fn a_write_whose_data_write_fails_leaves_no_record() {
    for layout in LAYOUTS {
        let upper = Upper::new();
        let data = Arc::new(FailingData {
            inner: upper.data.clone(),
            fail: AtomicBool::new(false),
        });
        let mut info = LayerInfo::new(data.clone(), Some(upper.index.clone()), MIB);
        info.rw_layout = layout;
        let file = create_file_rw(info).await.unwrap();
        let kept = pattern(4096, 60);
        file.write_at(0, &kept).await.unwrap();
        assert_eq!(data_at(&upper, BLOCK, 4096), kept, "{layout:?}");

        data.fail.store(true, Ordering::Release);
        let err = refused(file.write_at(8192, &pattern(4096, 61)).await);
        assert_message(&err, "the data write fails");
        assert_eq!(index_len(&upper), BLOCK + 2 * RECORD, "{layout:?}");
        drop(file);

        let file = upper.open(vec![]).await.unwrap();
        assert_eq!(file.read_at(0, 4096).await.unwrap(), &kept[..]);
        assert_eq!(file.read_at(8192, 4096).await.unwrap(), &[0u8; 4096][..]);
    }
}
