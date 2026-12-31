//! Tests of what an undo, a `sync_for_undo`, a seal and a write of one write file do
//! beside each other, and of two refusals around them. They are not in the ported source.

use super::port_readonly::write_layer;
use super::port_readwrite_open::{MIB, Upper, assert_message, refused};
use super::port_readwrite_write::{LAYOUTS, pattern};
use super::port_undo::{Call, Gate};
use super::sealed::open_file_ro;
use crate::lsmt_file::error::Result;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::stack::stack_files_from_unchecked;
use crate::lsmt_file::{LSMTFile, RwLayout, create_file_rw, undo_unfinished_seal};
use crate::lsmt_index::format::{DiskSegmentMapping, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::{Segment, SegmentMapping};
use std::fs;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;
use uuid::Uuid;
use zerocopy::IntoBytes;

const BLOCK: usize = 4096;
const LIMIT: Duration = Duration::from_secs(30);
const SHORT: Duration = Duration::from_millis(50);

/// A write file with a uuid of its own, with no write yet.
async fn created(layout: RwLayout) -> Upper {
    let upper = Upper::new();
    let mut info = upper.info(layout, MIB);
    info.uuid = Uuid::now_v7();
    create_file_rw(info).await.unwrap();
    upper
}

async fn opened(upper: &Upper, data: &Arc<Gate>) -> LSMTFile {
    LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![])
        .await
        .unwrap()
}

/// Whether `call` is still pending after a short time.
async fn waits<F: Future>(call: Pin<&mut F>) -> bool {
    timeout(SHORT, call).await.is_err()
}

#[tokio::test]
async fn an_undo_refuses_an_index_file_that_is_given_as_the_data_file() {
    let upper = created(RwLayout::LogStructured).await;
    let zeroed = DiskSegmentMapping::from_memory(&SegmentMapping {
        segment: Segment {
            offset: 0,
            length: 8,
        },
        moffset: NO_PHYSICAL_OFFSET,
        zeroed: true,
        tag: 0,
    })
    .unwrap();
    let mut index = fs::read(upper.index_path()).unwrap();
    index.extend_from_slice(zeroed.as_bytes());
    fs::write(upper.index_path(), &index).unwrap();

    let file = upper.index.clone() as Arc<dyn VirtualFile>;
    let len = index.len() as u64;
    let call = undo_unfinished_seal(file.clone(), Some(file), BLOCK as u64, Some(len));
    assert_message(
        &refused(call.await),
        "undo_unfinished_seal refused: the data file is not a data file",
    );
    assert!(fs::read(upper.index_path()).unwrap() == index);
}

/// A hybrid upper whose seal another object made, and an object that was opened before.
struct Sealed {
    upper: Upper,
    /// The data file of `other`.
    data: Arc<Gate>,
    other: LSMTFile,
    /// The data file of the undo.
    cut: Arc<Gate>,
    data_len: u64,
    index_len: Option<u64>,
}

async fn sealed() -> Sealed {
    let upper = created(RwLayout::HybridLogStructured).await;
    let first = opened(&upper, &Gate::new(upper.data.clone())).await;
    first.write_at(0, &pattern(BLOCK, 1)).await.unwrap();
    let (data_len, index_len) = first.sync_for_undo(LIMIT).await.unwrap();
    let data = Gate::new(upper.data.clone());
    let other = opened(&upper, &data).await;
    first.close_seal().await.unwrap();
    Sealed {
        cut: Gate::new(upper.data.clone()),
        upper,
        data,
        other,
        data_len,
        index_len,
    }
}

impl Sealed {
    fn undo(&self) -> impl Future<Output = Result<bool>> + 'static {
        undo_unfinished_seal(
            self.cut.clone(),
            Some(self.upper.index.clone()),
            self.data_len,
            self.index_len,
        )
    }
}

#[tokio::test]
async fn a_seal_waits_for_a_running_undo_and_is_not_cut_off() {
    let w = sealed().await;
    w.cut.hold(Call::Truncate);
    let undo = tokio::spawn(w.undo());
    w.cut.reached().await;
    let mut seal = pin!(w.other.close_seal());
    let waited = waits(seal.as_mut()).await;
    w.cut.release();
    assert!(undo.await.unwrap().unwrap());
    assert!(waited, "the seal ran beside the undo");
    seal.await.unwrap();
    let layer = open_file_ro(w.upper.data.clone()).await.unwrap();
    let read = layer.read_at(0, BLOCK).await.unwrap();
    assert!(read == pattern(BLOCK, 1));
}

#[tokio::test]
async fn a_write_waits_for_a_running_undo() {
    let w = sealed().await;
    w.cut.hold(Call::Truncate);
    let undo = tokio::spawn(w.undo());
    w.cut.reached().await;
    let block = pattern(BLOCK, 2);
    let mut write = pin!(w.other.write_at(8192, &block));
    let waited = waits(write.as_mut()).await;
    w.cut.release();
    assert!(undo.await.unwrap().unwrap());
    assert!(waited, "the write ran beside the undo");
    write.await.unwrap();
    assert!(w.other.read_at(8192, BLOCK).await.unwrap() == block);
}

/// The wait for the range is behind a read, which is not counted: the undo begins in it.
#[tokio::test]
async fn a_sync_for_undo_waits_for_an_undo_that_began_after_it() {
    let w = sealed().await;
    w.data.hold(Call::Read);
    let mut read = pin!(w.other.read_at(0, BLOCK));
    assert!(waits(read.as_mut()).await);
    let mut lengths = pin!(w.other.sync_for_undo(LIMIT));
    assert!(waits(lengths.as_mut()).await);
    w.cut.hold(Call::Truncate);
    let undo = tokio::spawn(w.undo());
    w.cut.reached().await;
    w.data.release();
    read.await.unwrap();
    let waited = waits(lengths.as_mut()).await;
    w.cut.release();
    assert!(undo.await.unwrap().unwrap());
    assert!(waited, "the lengths were read beside the undo");
    assert_eq!(lengths.await.unwrap(), (w.data_len, w.index_len));
}

/// A seal and a write that wait for the count are dropped there: the object still takes
/// writes and a seal, and says that it took none before.
#[tokio::test]
async fn a_seal_and_a_write_that_are_dropped_in_the_wait_leave_no_mark() {
    for layout in LAYOUTS {
        let upper = created(layout).await;
        let data = Gate::new(upper.data.clone());
        let first = opened(&upper, &data).await;
        let other = opened(&upper, &Gate::new(upper.data.clone())).await;
        data.hold(Call::Sync);
        let mut lengths = pin!(first.sync_for_undo(LIMIT));
        tokio::select! {
            _ = &mut lengths => panic!("{layout:?}: the call ended"),
            () = data.reached() => {}
        }
        let block = pattern(BLOCK, 3);
        let seal_waited = timeout(SHORT, other.close_seal()).await.is_err();
        let write_waited = timeout(SHORT, other.write_at(0, &block)).await.is_err();
        data.release();
        lengths.await.unwrap();
        assert!(seal_waited && write_waited, "{layout:?}: no wait");
        // A sparse file counts as written from its open.
        assert_eq!(other.took_write(), layout == RwLayout::Sparse, "{layout:?}");
        other.write_at(0, &block).await.unwrap();
        other.close_seal().await.unwrap();
    }
}

#[tokio::test]
async fn sync_for_undo_refuses_a_stacked_object_at_once_while_the_returned_file_writes() {
    let upper = created(RwLayout::LogStructured).await;
    let dir = tempfile::tempdir().unwrap();
    let layer = write_layer(&dir, "layer", MIB, &[(8192, 9)], Uuid::from_u128(1), None);
    let lower = open_file_ro(layer).await.unwrap();
    let data = Gate::new(upper.data.clone());
    let old = opened(&upper, &data).await;
    let stacked = stack_files_from_unchecked(&old, &lower).await.unwrap();
    data.hold(Call::Write);
    let block = pattern(BLOCK, 4);
    let mut write = pin!(stacked.write_at(0, &block));
    assert!(waits(write.as_mut()).await);
    let answer = old.sync_for_undo(SHORT).await;
    data.release();
    write.await.unwrap();
    assert_message(
        &refused(answer),
        "the file was stacked: the object that stack_files returned has its files",
    );
}

/// `true` would tell the caller that the returned file holds nothing that was written.
#[tokio::test]
async fn the_stacked_file_keeps_that_a_write_was_let_in() {
    for layout in LAYOUTS {
        let upper = created(layout).await;
        let dir = tempfile::tempdir().unwrap();
        let layer = write_layer(&dir, "layer", MIB, &[(8192, 9)], Uuid::from_u128(1), None);
        let lower = open_file_ro(layer).await.unwrap();
        let data = Gate::new(upper.data.clone());
        let old = opened(&upper, &data).await;
        data.fail_next_call();
        refused(old.write_at(0, &pattern(BLOCK, 5)).await);
        let stacked = stack_files_from_unchecked(&old, &lower).await.unwrap();
        assert!(stacked.took_write(), "{layout:?}");
        assert!(
            !stacked.stop_writes_if_unwritten().await.unwrap(),
            "{layout:?}"
        );
    }
}

/// A seal that counted itself before it has the ranges would wait for a `sync_for_undo`
/// that holds them and waits for that count: both would wait to the time limit.
#[tokio::test]
async fn a_seal_behind_a_sync_for_undo_is_not_counted_before_it_has_the_ranges() {
    for layout in LAYOUTS {
        let upper = created(layout).await;
        let data = Gate::new(upper.data.clone());
        let file = opened(&upper, &data).await;
        data.hold(Call::Write);
        let block = pattern(BLOCK, 6);
        let mut write = pin!(file.write_at(0, &block));
        tokio::select! {
            _ = &mut write => panic!("{layout:?}: the write ended"),
            () = data.reached() => {}
        }
        let mut lengths = pin!(file.sync_for_undo(LIMIT));
        assert!(waits(lengths.as_mut()).await, "{layout:?}");
        let mut seal = pin!(file.close_seal());
        assert!(waits(seal.as_mut()).await, "{layout:?}");
        data.release();
        write.await.unwrap();
        // The seal froze the writes, so it goes first. It must not count itself before it
        // has the ranges, or neither call would end.
        let (lengths, seal) = timeout(LIMIT / 3, async { tokio::join!(lengths, seal) })
            .await
            .expect("waits for the seal");
        seal.unwrap();
        let refused = format!("{:#}", lengths.expect_err("the file is sealed"));
        assert!(
            refused.contains("the file is sealed"),
            "{layout:?}: {refused}"
        );
    }
}

/// The `sync_for_undo` holds every range while it waits for the write of another object:
/// a seal of its own object that were counted before its ranges would block both.
#[tokio::test]
async fn a_seal_behind_a_waiting_sync_for_undo_of_its_object_does_not_block_it() {
    let upper = created(RwLayout::LogStructured).await;
    let first = opened(&upper, &Gate::new(upper.data.clone())).await;
    let data = Gate::new(upper.data.clone());
    let other = opened(&upper, &data).await;
    data.hold(Call::Write);
    let block = pattern(BLOCK, 3);
    let mut write = pin!(other.write_at(0, &block));
    tokio::select! {
        _ = &mut write => panic!("the write ended"),
        () = data.reached() => {}
    }
    let mut lengths = pin!(first.sync_for_undo(LIMIT));
    assert!(waits(lengths.as_mut()).await);
    let mut seal = pin!(first.close_seal());
    assert!(waits(seal.as_mut()).await);
    data.release();
    write.await.unwrap();
    let both = async { tokio::join!(lengths, seal) };
    let (lengths, seal) = timeout(Duration::from_secs(5), both)
        .await
        .expect("the two calls block each other");
    lengths.unwrap();
    seal.unwrap();
}
