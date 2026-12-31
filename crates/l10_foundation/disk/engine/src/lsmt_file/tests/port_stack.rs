//! Tests of the write file that `stack_files` was given: once a second object has its
//! files, it takes no write, seal, sync or read.

use super::port_readonly::write_layer;
use super::port_readwrite_open::{MIB, Upper, assert_message, refused};
use super::port_readwrite_write::{LAYOUTS, pattern};
use super::port_undo::{Call, Gate, undo_sync_error};
use super::sealed::open_file_ro;
use crate::lsmt_file::error::{FileError, FileErrorKind, MovedError};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::stack::stack_files_from_unchecked;
use crate::lsmt_file::{
    LSMTFile, LSMTReadOnlyFile, RwLayout, create_file_rw, undo_unfinished_seal,
};
use crate::lsmt_index::index::Segment;
use std::error::Error;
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
        stack_files_from_unchecked(&self.old, &self.lower)
            .await
            .unwrap()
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
            &refused(stack_files_from_unchecked(&stacking.old, &stacking.lower).await),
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
        let mut stacked = pin!(stack_files_from_unchecked(old, &stacking.lower));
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
        let mut stacked = pin!(stack_files_from_unchecked(old, &stacking.lower));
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
        let mut stacked = pin!(stack_files_from_unchecked(&stacking.old, &stacking.lower));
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
        refused(stack_files_from_unchecked(&stacking.old, &stacking.lower).await);

        stacking.old.write_at(4096, &block(2)).await.unwrap();
        stacking.old.sync().await.unwrap();
        assert_reads_answer(&stacking.old, 4096, 2).await;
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
            let mut stacked = pin!(stack_files_from_unchecked(&stacking.old, &stacking.lower));
            assert!(timeout(SHORT, &mut stacked).await.is_err());
            stacking.data.reached().await;
        }
        stacking.old.write_at(4096, &block(2)).await.unwrap();
        stacking.old.sync().await.unwrap();
        assert_reads_answer(&stacking.old, 4096, 2).await;

        // Dropped while it waits for a write in flight.
        stacking.data.hold(Call::Write);
        let bytes = block(3);
        let mut write = pin!(stacking.old.write_at(12288, &bytes));
        timeout(SHORT, &mut write).await.unwrap_err();
        stacking.data.reached().await;
        {
            let mut stacked = pin!(stack_files_from_unchecked(&stacking.old, &stacking.lower));
            assert!(timeout(SHORT, &mut stacked).await.is_err());
        }
        stacking.data.release();
        write.await.unwrap();
        stacking.old.write_at(16384, &block(4)).await.unwrap();
        assert_reads_answer(&stacking.old, 16384, 4).await;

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

        let stacked = stack_files_from_unchecked(old, &stacking.lower).await;
        assert!(undo_sync_error(&refused(stacked)).is_some(), "{layout:?}");

        old.write_at(4096, &block(2)).await.unwrap();
        assert!(block_of(old, 4096).await == block(2), "{layout:?}");
        old.sync().await.unwrap();
    }
}

const MOVED: &str = "moved: use the returned object";

/// The refusal of a read of a replaced object: its own kind, and a cause that a caller
/// finds in the chain.
#[track_caller]
fn assert_moved(error: FileError) {
    assert_eq!(error.to_string(), MOVED);
    assert_eq!(error.kind(), FileErrorKind::Other);
    let mut causes = std::iter::successors(error.source(), |&cause| cause.source());
    assert!(causes.any(|cause| cause.is::<MovedError>()));
}

async fn assert_reads_answer(file: &LSMTFile, offset: u64, seed: usize) {
    assert!(block_of(file, offset).await == block(seed));
    let mut into = vec![0; BLOCK_LEN];
    assert_eq!(
        file.read_at_into(offset, &mut into).await.unwrap(),
        BLOCK_LEN
    );
    assert!(into == block(seed));
    assert!(file.data_stat().await.unwrap().valid_data_size >= BLOCK_LEN as u64);
    let mut segments = Vec::new();
    assert!(file.seek_data(0, MIB, &mut segments).await.unwrap() > 0);
}

/// A stacked write file whose returned object has written a held block and a new one.
async fn replaced(layout: RwLayout) -> (Stacking, LSMTFile) {
    let stacking = Stacking::new(layout).await;
    let stacked = stacking.stack().await;
    stacked.write_at(0, &block(5)).await.unwrap();
    stacked.write_at(4096, &block(6)).await.unwrap();
    (stacking, stacked)
}

/// A held block, one written after, one of the lower layer, two at once, no byte, the end
/// and past the end.
const RANGES: [(u64, usize); 7] = [
    (0, BLOCK_LEN),
    (4096, BLOCK_LEN),
    (8192, BLOCK_LEN),
    (0, 2 * BLOCK_LEN),
    (0, 0),
    (MIB, BLOCK_LEN),
    (2 * MIB, BLOCK_LEN),
];

#[tokio::test]
async fn read_at_of_the_old_object_is_refused_after_stack_files() {
    for layout in LAYOUTS {
        let (stacking, stacked) = replaced(layout).await;
        for (offset, len) in RANGES {
            assert_moved(refused(stacking.old.read_at(offset, len).await));
        }
        assert_reads_answer(&stacked, 0, 5).await;
    }
}

#[tokio::test]
async fn read_at_into_of_the_old_object_is_refused_after_stack_files() {
    for layout in LAYOUTS {
        let (stacking, _stacked) = replaced(layout).await;
        for (offset, len) in RANGES {
            let mut into = vec![7; len];
            assert_moved(refused(stacking.old.read_at_into(offset, &mut into).await));
            assert!(into == vec![7; len], "{layout:?}");
        }
    }
}

#[tokio::test]
async fn data_stat_of_the_old_object_is_refused_after_stack_files() {
    for layout in LAYOUTS {
        let (stacking, _stacked) = replaced(layout).await;
        assert_moved(refused(stacking.old.data_stat().await));
        // Also when a call on the file would fail: none is made.
        stacking.data.fail_next_call();
        assert_moved(refused(stacking.old.data_stat().await));
    }
}

#[tokio::test]
async fn seek_data_of_the_old_object_is_refused_after_stack_files() {
    for layout in LAYOUTS {
        let (stacking, _stacked) = replaced(layout).await;
        for (begin, end) in [(0, MIB), (4096, 4096), (MIB, 2 * MIB)] {
            let mut segments = vec![Segment::new(1, 1)];
            assert_moved(refused(
                stacking.old.seek_data(begin, end, &mut segments).await,
            ));
            assert_eq!(segments.len(), 1, "{layout:?}");
        }
    }
}

/// Each call has passed its first look and waits for the index when the file is replaced.
#[tokio::test]
async fn a_read_that_waits_for_the_index_over_stack_files_is_refused() {
    for layout in LAYOUTS {
        let stacking = Stacking::new(layout).await;
        let old = &stacking.old;
        let index = old.index();
        let held = index.write().await;
        let mut read = pin!(old.read_at(0, BLOCK_LEN));
        assert!(timeout(SHORT, &mut read).await.is_err(), "read_at");
        let mut into = vec![0; BLOCK_LEN];
        let mut read_into = pin!(old.read_at_into(0, &mut into));
        assert!(
            timeout(SHORT, &mut read_into).await.is_err(),
            "read_at_into"
        );
        let mut stat = pin!(old.data_stat());
        assert!(timeout(SHORT, &mut stat).await.is_err(), "data_stat");
        let mut segments = Vec::new();
        let mut seek = Box::pin(old.seek_data(0, MIB, &mut segments));
        assert!(timeout(SHORT, &mut seek).await.is_err(), "seek_data");

        let _stacked = timeout(LIMIT, stacking.stack()).await.unwrap();
        drop(held);
        let (read, read_into, stat, seek) = tokio::join!(read, read_into, stat, seek);
        assert_moved(refused(read));
        assert_moved(refused(read_into));
        assert_moved(refused(stat));
        assert_moved(refused(seek));
        assert!(segments.is_empty(), "{layout:?}");
    }
}

#[tokio::test]
async fn a_read_that_waits_while_stack_files_opens_the_files_is_refused() {
    for layout in LAYOUTS {
        let stacking = Stacking::new(layout).await;
        let old = &stacking.old;
        stacking.data.hold(Call::Size);
        let mut stacked = pin!(stack_files_from_unchecked(old, &stacking.lower));
        assert!(timeout(SHORT, &mut stacked).await.is_err());
        stacking.data.reached().await;
        // A held block and one that is not held.
        let mut held = pin!(old.read_at(0, BLOCK_LEN));
        let mut empty = pin!(old.read_at(4096, BLOCK_LEN));
        if layout == RwLayout::LogStructured {
            // No wait, and the object is not replaced yet.
            assert!(timeout(LIMIT, held).await.unwrap().unwrap() == block(1));
            assert!(timeout(LIMIT, empty).await.unwrap().unwrap() == vec![0; BLOCK_LEN]);
            stacking.data.release();
            stacked.await.unwrap();
        } else {
            assert!(timeout(SHORT, &mut held).await.is_err(), "{layout:?}");
            assert!(timeout(SHORT, &mut empty).await.is_err(), "{layout:?}");
            stacking.data.release();
            stacked.await.unwrap();
            assert_moved(refused(held.await));
            assert_moved(refused(empty.await));
        }
    }
}

/// The read of the data file is under way when `stack_files` is called.
#[tokio::test]
async fn a_read_in_flight_over_stack_files_gives_the_bytes_of_the_call() {
    for layout in LAYOUTS {
        let stacking = Stacking::new(layout).await;
        let old = &stacking.old;
        stacking.data.hold(Call::Read);
        let mut read = pin!(old.read_at(0, BLOCK_LEN));
        timeout(SHORT, &mut read).await.unwrap_err();
        stacking.data.reached().await;
        let mut stacked = pin!(stack_files_from_unchecked(old, &stacking.lower));
        if layout == RwLayout::LogStructured {
            let stacked = timeout(LIMIT, stacked).await.unwrap().unwrap();
            // The block of the read and one more, before the read goes on.
            stacked.write_at(0, &block(5)).await.unwrap();
            stacked.write_at(4096, &block(6)).await.unwrap();
            stacking.data.release();
            assert!(read.await.unwrap() == block(1));
        } else {
            // They write in place, so `stack_files` waits for the read.
            assert!(timeout(SHORT, &mut stacked).await.is_err(), "{layout:?}");
            stacking.data.release();
            assert!(read.await.unwrap() == block(1), "{layout:?}");
            stacked.await.unwrap();
        }
    }
}

/// A read of more than one step looks again before each step.
#[tokio::test]
async fn a_later_step_of_a_log_structured_read_is_refused_after_stack_files() {
    let stacking = Stacking::new(RwLayout::LogStructured).await;
    let old = &stacking.old;
    old.write_at(4096, &block(2)).await.unwrap();
    old.set_max_io_size(BLOCK_LEN).unwrap();
    stacking.data.hold(Call::Read);
    let mut read = pin!(old.read_at(0, 2 * BLOCK_LEN));
    timeout(SHORT, &mut read).await.unwrap_err();
    stacking.data.reached().await;
    let _stacked = timeout(LIMIT, stacking.stack()).await.unwrap();
    stacking.data.release();
    assert_moved(refused(read.await));
}
