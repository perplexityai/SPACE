//! Tests of the write file that `stack_files` was given: once a second object has its
//! files, it takes no write, seal or sync.

use super::port_readonly::write_layer;
use super::port_readwrite_open::{MIB, Upper, assert_message, refused};
use super::port_readwrite_write::{LAYOUTS, pattern};
use super::port_undo::{Call, Gate, undo_sync_error};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{
    LSMTFile, LSMTReadOnlyFile, RwLayout, create_file_rw, open_file_ro, stack_files,
    undo_unfinished_seal,
};
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::time::timeout;
use uuid::Uuid;

const BLOCK_LEN: usize = 4096;
const LIMIT: Duration = Duration::from_secs(30);
const SHORT: Duration = Duration::from_millis(50);
const REPLACED: &str = "the file was stacked: the object that stack_files returned has its files";

/// A write file with one written block, and a layer to stack it on.
struct Stacking {
    _dir: TempDir,
    lower: LSMTReadOnlyFile,
    upper: Upper,
    data: Arc<Gate>,
    old: LSMTFile,
}

impl Stacking {
    async fn new(layout: RwLayout) -> Self {
        let stacking = Self::unwritten(layout).await;
        stacking.old.write_at(0, &block(1)).await.unwrap();
        stacking
    }

    async fn unwritten(layout: RwLayout) -> Self {
        Self::of(Upper::created(layout, MIB).await).await
    }

    /// With a uuid of its own: the mark of a failed undo is by uuid, in the whole process.
    async fn with_own_uuid(layout: RwLayout) -> Self {
        let upper = Upper::new();
        let mut info = upper.info(layout, MIB);
        info.uuid = Uuid::now_v7();
        create_file_rw(info).await.unwrap();
        let stacking = Self::of(upper).await;
        stacking.old.write_at(0, &block(1)).await.unwrap();
        stacking
    }

    async fn of(upper: Upper) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let layer = write_layer(
            &dir,
            "layer",
            MIB,
            &[(2 * 4096, 9)],
            Uuid::from_u128(1),
            None,
        );
        let lower = open_file_ro(layer).await.unwrap();
        let data = Gate::new(upper.data.clone());
        let old = LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![])
            .await
            .unwrap();
        Self {
            _dir: dir,
            lower,
            upper,
            data,
            old,
        }
    }

    async fn stack(&self) -> LSMTFile {
        stack_files(&self.old, &self.lower, false).await.unwrap()
    }

    /// What an open of the two files gives after both objects are done with them.
    async fn block_after_open(&self, offset: u64) -> Vec<u8> {
        let file = self.upper.open(vec![]).await.unwrap();
        block_of(&file, offset).await
    }
}

fn block(seed: usize) -> Vec<u8> {
    pattern(BLOCK_LEN, seed)
}

async fn block_of(file: &LSMTFile, offset: u64) -> Vec<u8> {
    file.read_at(offset, BLOCK_LEN).await.unwrap().to_vec()
}

#[tokio::test]
async fn a_write_through_the_old_object_is_refused_after_stack_files() {
    for layout in LAYOUTS {
        let stacking = Stacking::new(layout).await;
        let stacked = stacking.stack().await;
        stacked.write_at(4096, &block(2)).await.unwrap();

        // A new sector, a sector in place and no byte.
        let old = &stacking.old;
        assert_message(&refused(old.write_at(12288, &block(3)).await), REPLACED);
        assert_message(&refused(old.write_at(0, &block(3)).await), REPLACED);
        assert_message(&refused(old.write_at(0, &[]).await), REPLACED);

        // The old object still answers reads.
        assert!(block_of(old, 0).await == block(1), "{layout:?}");
        assert!(block_of(&stacked, 0).await == block(1), "{layout:?}");
        assert!(block_of(&stacked, 4096).await == block(2), "{layout:?}");
        assert!(
            stacking.block_after_open(4096).await == block(2),
            "{layout:?}"
        );
    }
}

#[tokio::test]
async fn a_seal_through_the_old_object_is_refused_after_stack_files() {
    for layout in LAYOUTS {
        let stacking = Stacking::new(layout).await;
        let stacked = stacking.stack().await;
        stacked.write_at(4096, &block(2)).await.unwrap();

        assert_message(&refused(stacking.old.close_seal().await), REPLACED);
        // Nothing of the old object was written over what the new one answered.
        assert!(
            stacking.block_after_open(4096).await == block(2),
            "{layout:?}"
        );
    }
}

#[tokio::test]
async fn a_sync_through_the_old_object_is_refused_after_stack_files() {
    for layout in LAYOUTS {
        let stacking = Stacking::new(layout).await;
        let _stacked = stacking.stack().await;

        assert_message(&refused(stacking.old.sync().await), REPLACED);
        assert_message(&refused(stacking.old.sync_for_undo(LIMIT).await), REPLACED);
    }
}

/// `true` would tell the caller that the files hold nothing.
#[tokio::test]
async fn the_old_object_does_not_say_that_it_held_nothing_after_stack_files() {
    for layout in LAYOUTS {
        let stacking = Stacking::unwritten(layout).await;
        let stacked = stacking.stack().await;
        stacked.write_at(0, &block(2)).await.unwrap();

        assert_message(
            &refused(stacking.old.stop_writes_if_unwritten().await),
            REPLACED,
        );
    }
}

#[tokio::test]
async fn the_old_object_is_not_stacked_a_second_time() {
    for layout in LAYOUTS {
        let stacking = Stacking::new(layout).await;
        let _stacked = stacking.stack().await;

        assert_message(
            &refused(stack_files(&stacking.old, &stacking.lower, false).await),
            REPLACED,
        );
    }
}

/// A write that waits for the range of another write is not inside the object yet:
/// `stack_files` goes first, and the write is refused when it has its range.
#[tokio::test]
async fn a_write_that_waits_for_its_range_is_refused_by_stack_files() {
    for layout in LAYOUTS {
        let stacking = Stacking::new(layout).await;
        let old = &stacking.old;
        stacking.data.hold(Call::Write);
        let (first_bytes, second_bytes) = (block(2), block(3));
        let mut first = pin!(old.write_at(4096, &first_bytes));
        timeout(SHORT, &mut first).await.unwrap_err();
        stacking.data.reached().await;
        let mut second = pin!(old.write_at(4096, &second_bytes));
        timeout(SHORT, &mut second).await.unwrap_err();
        let mut stacked = pin!(stack_files(old, &stacking.lower, false));
        assert!(
            timeout(SHORT, &mut stacked).await.is_err(),
            "{layout:?}: stack_files did not wait for the write in flight"
        );

        stacking.data.release();
        let (first, second, stacked) = tokio::join!(first, second, stacked);
        first.unwrap();
        assert_message(&refused(second), REPLACED);
        assert!(
            block_of(&stacked.unwrap(), 4096).await == block(2),
            "{layout:?}"
        );
        assert!(
            stacking.block_after_open(4096).await == block(2),
            "{layout:?}"
        );
    }
}

#[tokio::test]
async fn calls_that_wait_while_stack_files_opens_the_files_are_refused() {
    for layout in LAYOUTS {
        let stacking = Stacking::unwritten(layout).await;
        let old = &stacking.old;
        stacking.data.hold(Call::Size);
        let mut stacked = pin!(stack_files(old, &stacking.lower, false));
        assert!(timeout(SHORT, &mut stacked).await.is_err());
        stacking.data.reached().await;
        let bytes = block(2);
        let mut write = pin!(old.write_at(0, &bytes));
        assert!(timeout(SHORT, &mut write).await.is_err(), "write");
        let mut sync = pin!(old.sync());
        assert!(timeout(SHORT, &mut sync).await.is_err(), "sync");
        let mut seal = pin!(old.close_seal());
        assert!(timeout(SHORT, &mut seal).await.is_err(), "seal");
        let mut lengths = pin!(old.sync_for_undo(LIMIT));
        assert!(timeout(SHORT, &mut lengths).await.is_err(), "lengths");
        let mut stop = pin!(old.stop_writes_if_unwritten());
        assert!(timeout(SHORT, &mut stop).await.is_err(), "stop");

        stacking.data.release();
        let (stacked, write, sync, seal, lengths, stop) =
            tokio::join!(stacked, write, sync, seal, lengths, stop);
        stacked.unwrap();
        assert_message(&refused(write), REPLACED);
        assert_message(&refused(sync), REPLACED);
        assert_message(&refused(seal), REPLACED);
        assert_message(&refused(lengths), REPLACED);
        assert_message(&refused(stop), REPLACED);
    }
}

/// A second object would not know of a sync that fails after `stack_files` looked.
#[tokio::test]
async fn stack_files_waits_for_a_sync_and_refuses_a_file_whose_sync_failed() {
    for layout in LAYOUTS {
        let stacking = Stacking::new(layout).await;
        stacking.data.hold(Call::Sync);
        stacking.data.fail_syncs();
        let mut sync = pin!(stacking.old.sync());
        timeout(SHORT, &mut sync).await.unwrap_err();
        stacking.data.reached().await;
        let mut stacked = pin!(stack_files(&stacking.old, &stacking.lower, false));
        assert!(
            timeout(SHORT, &mut stacked).await.is_err(),
            "{layout:?}: stack_files did not wait for the sync"
        );

        stacking.data.release();
        let (sync, stacked) = tokio::join!(sync, stacked);
        refused(sync);
        assert_message(
            &refused(stacked),
            "stack_files: a sync of the write file has failed",
        );
    }
}

#[tokio::test]
async fn a_failed_stack_files_leaves_the_old_object_as_it_was() {
    for layout in LAYOUTS {
        let stacking = Stacking::new(layout).await;
        stacking.data.fail_next_call();
        refused(stack_files(&stacking.old, &stacking.lower, false).await);

        stacking.old.write_at(4096, &block(2)).await.unwrap();
        stacking.old.sync().await.unwrap();
        assert!(
            block_of(&stacking.old, 4096).await == block(2),
            "{layout:?}"
        );
        stacking.old.close_seal().await.unwrap();
    }
}

#[tokio::test]
async fn a_dropped_stack_files_leaves_the_old_object_as_it_was() {
    for layout in LAYOUTS {
        // Dropped while it opens the files.
        let stacking = Stacking::new(layout).await;
        stacking.data.hold(Call::Size);
        {
            let mut stacked = pin!(stack_files(&stacking.old, &stacking.lower, false));
            assert!(timeout(SHORT, &mut stacked).await.is_err());
            stacking.data.reached().await;
        }
        stacking.old.write_at(4096, &block(2)).await.unwrap();
        stacking.old.sync().await.unwrap();

        // Dropped while it waits for a write in flight.
        stacking.data.hold(Call::Write);
        let bytes = block(3);
        let mut write = pin!(stacking.old.write_at(12288, &bytes));
        timeout(SHORT, &mut write).await.unwrap_err();
        stacking.data.reached().await;
        {
            let mut stacked = pin!(stack_files(&stacking.old, &stacking.lower, false));
            assert!(timeout(SHORT, &mut stacked).await.is_err());
        }
        stacking.data.release();
        write.await.unwrap();
        stacking.old.write_at(16384, &block(4)).await.unwrap();

        let stacked = stacking.stack().await;
        for (offset, seed) in [(4096, 2), (12288, 3), (16384, 4)] {
            assert!(
                block_of(&stacked, offset).await == block(seed),
                "{layout:?}"
            );
        }
    }
}

#[tokio::test]
async fn an_upper_marked_by_a_failed_undo_is_not_stacked_and_its_object_goes_on() {
    for layout in LAYOUTS {
        let stacking = Stacking::with_own_uuid(layout).await;
        let old = &stacking.old;
        let (data_len, index_len) = old.sync_for_undo(LIMIT).await.unwrap();
        let data = Gate::new(stacking.upper.data.clone());
        data.fail_syncs();
        let index: Arc<dyn VirtualFile> = stacking.upper.index.clone();
        let undo = undo_unfinished_seal(data, Some(index), data_len, index_len).await;
        assert!(undo_sync_error(&refused(undo)).is_some(), "{layout:?}");

        let stacked = stack_files(old, &stacking.lower, false).await;
        assert!(undo_sync_error(&refused(stacked)).is_some(), "{layout:?}");

        old.write_at(4096, &block(2)).await.unwrap();
        assert!(block_of(old, 4096).await == block(2), "{layout:?}");
        old.sync().await.unwrap();
    }
}

/// What the old object reads after the returned file has written a block that the old one
/// held (at 0) and one that it did not hold (at 4096). `in_place`: the layout writes a
/// held block where it lies.
async fn old_reads_after_new_writes(layout: RwLayout, in_place: bool) {
    let stacking = Stacking::new(layout).await;
    let old = &stacking.old;
    let before = old.data_stat().await.unwrap();
    let stacked = stacking.stack().await;
    stacked.write_at(0, &block(5)).await.unwrap();
    stacked.write_at(4096, &block(6)).await.unwrap();

    let held = if in_place { block(5) } else { block(1) };
    let zeros = vec![0; BLOCK_LEN];
    assert!(block_of(old, 0).await == held);
    assert!(block_of(old, 4096).await == zeros);
    // The block of the lower layer: the old object has no lower layers.
    assert!(block_of(old, 8192).await == zeros);
    assert!(block_of(&stacked, 8192).await == vec![9; BLOCK_LEN]);
    // One read over both.
    let both = old.read_at(0, 2 * BLOCK_LEN).await.unwrap();
    assert!(both[..] == [held, zeros].concat()[..]);

    let after = old.data_stat().await.unwrap();
    assert_eq!(after.valid_data_size, before.valid_data_size);
    // The size of the data file is what a log-structured upper gives as its total.
    assert_eq!(
        after.total_data_size > before.total_data_size,
        layout == RwLayout::LogStructured
    );

    // A read does not wait for a write of the returned file that runs.
    stacking.data.hold(Call::Write);
    let bytes = block(7);
    let mut write = pin!(stacked.write_at(0, &bytes));
    timeout(SHORT, &mut write).await.unwrap_err();
    stacking.data.reached().await;
    let read = timeout(LIMIT, block_of(old, 0)).await.unwrap();
    assert!(read == if in_place { block(5) } else { block(1) });
    stacking.data.release();
    write.await.unwrap();
}

#[tokio::test]
async fn old_reads_of_a_log_structured_upper_give_what_it_held_at_the_call() {
    old_reads_after_new_writes(RwLayout::LogStructured, false).await;
}

#[tokio::test]
async fn old_reads_of_a_hybrid_upper_see_a_held_block_written_in_place() {
    old_reads_after_new_writes(RwLayout::HybridLogStructured, true).await;
}

#[tokio::test]
async fn old_reads_of_a_sparse_upper_see_a_held_block_written_in_place() {
    old_reads_after_new_writes(RwLayout::Sparse, true).await;
}

#[tokio::test]
async fn only_the_reads_of_a_hybrid_or_sparse_upper_wait_for_stack_files() {
    for layout in LAYOUTS {
        let stacking = Stacking::new(layout).await;
        let old = &stacking.old;
        stacking.data.hold(Call::Size);
        let mut stacked = pin!(stack_files(old, &stacking.lower, false));
        assert!(timeout(SHORT, &mut stacked).await.is_err());
        stacking.data.reached().await;
        // A held block and one that is not held.
        let mut held = pin!(old.read_at(0, BLOCK_LEN));
        let mut empty = pin!(old.read_at(4096, BLOCK_LEN));
        let waits = layout != RwLayout::LogStructured;
        assert_eq!(
            timeout(SHORT, &mut held).await.is_err(),
            waits,
            "{layout:?}"
        );
        assert_eq!(
            timeout(SHORT, &mut empty).await.is_err(),
            waits,
            "{layout:?}"
        );

        stacking.data.release();
        stacked.await.unwrap();
        if waits {
            assert!(held.await.unwrap() == block(1), "{layout:?}");
            empty.await.unwrap();
        }
    }
}
