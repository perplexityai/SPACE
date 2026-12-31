//! Tests of `stack_files_owned`: the loaded index of the write file goes into the stack,
//! and the stack is the one that `stack_files` gives. They are not in the ported source.

use super::port_readonly::write_layer;
use super::port_readwrite_dropped::Held;
use super::port_readwrite_open::{MIB, Upper, assert_message, refused};
use super::port_readwrite_write::{LAYOUTS, pattern};
use super::port_undo::{Gate, undo_sync_error};
use super::sealed::open_files_ro;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{
    LSMTFile, LSMTReadOnlyFile, LayerInfo, RwLayout, create_file_rw, stack_files,
    stack_files_owned, undo_unfinished_seal,
};
use crate::lsmt_index::index::{LogIndex, Segment, SegmentMapping};
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use uuid::Uuid;

const BLOCK_LEN: usize = 4096;
const LIMIT: Duration = Duration::from_secs(30);

fn block(seed: usize) -> Vec<u8> {
    pattern(BLOCK_LEN, seed)
}

/// Two sealed layers, the newer one over a part of the older one.
async fn layers() -> (TempDir, LSMTReadOnlyFile) {
    let dir = tempfile::tempdir().unwrap();
    let (base, top) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let old: Vec<(u64, u8)> = (0..8).map(|n| (n * 4096, 10 + n as u8)).collect();
    let new = [(2 * 4096, 40), (4 * 4096, 41), (9 * 4096, 42)];
    let old = write_layer(&dir, "base", MIB, &old, base, None);
    let new = write_layer(&dir, "top", MIB, &new, top, Some(base));
    let files: [Arc<dyn VirtualFile>; 2] = [old, new];
    let lower = open_files_ro(&files).await.unwrap();
    (dir, lower)
}

/// An upper with a uuid of its own. The mark of a failed undo and the queue of write
/// tasks are by uuid, in the whole process, and the tests can share a process.
async fn own_upper(layout: RwLayout) -> Upper {
    let upper = Upper::new();
    let mut info = upper.info(layout, MIB);
    info.uuid = Uuid::now_v7();
    // The newer layer of [`layers`].
    info.parent_uuid = Some(Uuid::from_u128(2));
    create_file_rw(info).await.unwrap();
    upper
}

#[derive(Debug, PartialEq)]
struct Seen {
    map: Vec<SegmentMapping>,
    uuids: Vec<Uuid>,
    bytes: Vec<u8>,
    size: u64,
    upper_mappings: usize,
    took_write: bool,
}

async fn seen(file: &LSMTFile) -> Seen {
    let mut map = Vec::new();
    let sectors = u32::try_from(MIB / 512).unwrap();
    let index = file.index();
    index
        .read()
        .await
        .lookup(Segment::new(0, sectors), &mut map);
    Seen {
        map,
        uuids: (0..=file.lower_count())
            .map(|layer| file.get_uuid(layer).unwrap())
            .collect(),
        bytes: file
            .read_at(0, usize::try_from(MIB).unwrap())
            .await
            .unwrap()
            .to_vec(),
        size: file.size().await.unwrap(),
        upper_mappings: file.mapping_count().await,
        took_write: file.took_write(),
    }
}

#[tokio::test]
async fn stack_files_owned_gives_the_map_uuids_and_bytes_of_stack_files() {
    for layout in LAYOUTS {
        let (_dir, lower) = layers().await;
        let upper = own_upper(layout).await;
        let file = upper.open(vec![]).await.unwrap();
        // Over a block of each layer, over a hole, and a part of a block.
        for (offset, seed) in [(4096, 1), (4 * 4096, 2), (12 * 4096, 3)] {
            file.write_at(offset, &block(seed)).await.unwrap();
        }
        file.write_at(2 * 4096 + 512, &pattern(1024, 4))
            .await
            .unwrap();
        file.sync().await.unwrap();
        drop(file);

        let first = upper.open(vec![]).await.unwrap();
        let stacked = stack_files(first, &lower).await.unwrap();
        let expected = seen(&stacked).await;
        drop(stacked);

        let file = upper.open(vec![]).await.unwrap();
        let owned = stack_files_owned(file, &lower).await.unwrap();
        assert_eq!(seen(&owned).await, expected, "{layout:?}");

        // A write of the stacked file is in its files.
        owned.write_at(5 * 4096, &block(5)).await.unwrap();
        owned.sync().await.unwrap();
        let after = seen(&owned).await.bytes;
        drop(owned);
        let again = upper.open(vec![]).await.unwrap();
        let again = stack_files_owned(again, &lower).await.unwrap();
        assert!(seen(&again).await.bytes == after, "{layout:?}");
    }
}

#[tokio::test]
async fn stack_files_owned_refuses_an_index_that_the_caller_holds() {
    let (_dir, lower) = layers().await;
    let upper = own_upper(RwLayout::HybridLogStructured).await;
    let file = upper.open(vec![]).await.unwrap();
    let held = file.index();

    let error = refused(stack_files_owned(file, &lower).await);

    assert_message(&error, "the index is already shared");
    drop(held);
}

#[tokio::test]
async fn stack_files_owned_refuses_a_file_that_a_write_task_still_holds() {
    let (_dir, lower) = layers().await;
    let upper = own_upper(RwLayout::HybridLogStructured).await;
    let data = Held::new(upper.data.clone());
    let file = LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![])
        .await
        .unwrap();
    data.hold_next_write();
    {
        let bytes = block(1);
        let mut write = pin!(file.write_at(0, &bytes));
        tokio::select! {
            answer = &mut write => panic!("the write was not held: {answer:?}"),
            () = data.reached.notified() => {}
        }
    }

    let error = refused(stack_files_owned(file, &lower).await);

    assert_message(&error, "the file is already shared");
    data.release.notify_one();
    data.landed.notified().await;
}

/// The control of the test above: the same held write, but the caller waits for its
/// end, so no task holds the file and the stack is made.
#[tokio::test]
async fn stack_files_owned_takes_a_file_once_its_write_task_has_ended() {
    let (_dir, lower) = layers().await;
    let upper = own_upper(RwLayout::HybridLogStructured).await;
    let data = Held::new(upper.data.clone());
    let file = LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![])
        .await
        .unwrap();
    data.hold_next_write();
    {
        let bytes = block(1);
        let mut write = pin!(file.write_at(0, &bytes));
        tokio::select! {
            answer = &mut write => panic!("the write was not held: {answer:?}"),
            () = data.reached.notified() => {}
        }
        data.release.notify_one();
        write.await.unwrap();
    }

    let owned = stack_files_owned(file, &lower).await.unwrap();

    assert_eq!(
        &owned.read_at(0, BLOCK_LEN).await.unwrap()[..],
        &block(1)[..]
    );
}

#[tokio::test]
async fn stack_files_owned_refuses_an_upper_marked_by_a_failed_undo() {
    for layout in LAYOUTS {
        let (_dir, lower) = layers().await;
        let upper = own_upper(layout).await;
        let file = upper.open(vec![]).await.unwrap();
        file.write_at(0, &block(1)).await.unwrap();
        let (data_len, index_len) = file.sync_for_undo(LIMIT).await.unwrap();
        let data = Gate::new(upper.data.clone());
        data.fail_syncs();
        let index: Arc<dyn VirtualFile> = upper.index.clone();
        let undo = undo_unfinished_seal(data, Some(index), data_len, index_len).await;
        assert!(undo_sync_error(&refused(undo)).is_some(), "{layout:?}");

        let stacked = stack_files_owned(file, &lower).await;

        assert!(undo_sync_error(&refused(stacked)).is_some(), "{layout:?}");
    }
}

#[tokio::test]
async fn a_sparse_upper_without_an_index_file_is_not_stacked_in_place() {
    let (_dir, lower) = layers().await;
    let upper = Upper::new();
    let mut info = LayerInfo::new(upper.data.clone(), None, MIB);
    info.rw_layout = RwLayout::Sparse;
    // The newer layer of [`layers`].
    info.parent_uuid = Some(Uuid::from_u128(2));
    let file = create_file_rw(info).await.unwrap();
    assert_message(
        &refused(stack_files_owned(file, &lower).await),
        "a sparse upper without an index file takes no lower layer: an open takes every \
         sector of an allocated block as written, and those would hide the lower layers",
    );
}

#[tokio::test]
async fn a_stack_shows_nothing_of_the_lower_layers_past_the_size_of_the_write_file() {
    for kind in LAYOUTS {
        let dir = tempfile::tempdir().unwrap();
        let big = write_layer(
            &dir,
            "big",
            4 * MIB,
            &[(3 * MIB, 7)],
            Uuid::from_u128(1),
            None,
        );
        let files: [Arc<dyn VirtualFile>; 1] = [big];
        let lower = open_files_ro(&files).await.unwrap();
        let upper = Upper::created_over(kind, 2 * MIB, Uuid::from_u128(1)).await;
        let file = upper.open(vec![]).await.unwrap();
        let stacked = stack_files_owned(file, &lower).await.unwrap();
        let mut found: Vec<SegmentMapping> = Vec::new();
        let index = stacked.index();
        let past = Segment::new(2 * MIB / 512, (2 * MIB / 512) as u32);
        index.read().await.lookup(past, &mut found);
        assert!(found.is_empty(), "{kind:?}: {found:?}");
    }
}
