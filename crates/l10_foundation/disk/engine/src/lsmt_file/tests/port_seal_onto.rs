//! Tests of `close_seal_and_reopen` and `close_seal_onto_lowers` beyond those of the source.

use super::port_readonly::write_layer;
use super::port_readwrite_open::{MIB, Upper, assert_message, refused};
use super::port_readwrite_write::{LAYOUTS, pattern};
use super::port_undo::{Call, Gate};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{
    LSMTFile, LSMTFileType, LSMTReadOnlyFile, MAX_STACK_LAYERS, RwLayout, create_file_rw,
    open_file_ro, open_files_ro, stack_files, undo_unfinished_seal,
};
use crate::lsmt_index::index::ReadOnlyIndex;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::time::timeout;
use uuid::Uuid;

const BLOCK_LEN: usize = 4096;
/// The blocks that the tests compare.
const IMAGE: usize = 8 * BLOCK_LEN;
const LIMIT: Duration = Duration::from_secs(30);
const SHORT: Duration = Duration::from_millis(50);

/// A write file with a uuid of its own on two layers, with a block written over one of the
/// lower layers and a new one.
struct Stacked {
    _dir: TempDir,
    lower: LSMTReadOnlyFile,
    lower_files: [Arc<Gate>; 2],
    upper: Upper,
    uuid: Uuid,
    data: Arc<Gate>,
    file: LSMTFile,
}

impl Stacked {
    async fn new(layout: RwLayout) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let bottom = write_layer(
            &dir,
            "bottom",
            MIB,
            &[(0, 1), (4096, 2), (8192, 3)],
            Uuid::from_u128(1),
            None,
        );
        let top = write_layer(
            &dir,
            "top",
            MIB,
            &[(4096, 4), (12288, 5)],
            Uuid::from_u128(2),
            Some(Uuid::from_u128(1)),
        );
        let lower_files = [Gate::new(bottom), Gate::new(top)];
        let layers: [Arc<dyn VirtualFile>; 2] = [lower_files[0].clone(), lower_files[1].clone()];
        let lower = open_files_ro(&layers).await.unwrap();

        let upper = Upper::new();
        let mut info = upper.info(layout, MIB);
        info.uuid = Uuid::now_v7();
        let uuid = info.uuid;
        create_file_rw(info).await.unwrap();
        let data = Gate::new(upper.data.clone());
        let plain = LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![])
            .await
            .unwrap();
        let file = stack_files(&plain, &lower, false).await.unwrap();
        file.write_at(0, &block(6)).await.unwrap();
        file.write_at(16384, &block(7)).await.unwrap();
        Self {
            _dir: dir,
            lower,
            lower_files,
            upper,
            uuid,
            data,
            file,
        }
    }
}

fn block(seed: usize) -> Vec<u8> {
    pattern(BLOCK_LEN, seed)
}

async fn image(file: &dyn VirtualFile) -> Vec<u8> {
    file.read_at(0, IMAGE).await.unwrap().to_vec()
}

/// A new write file on `stack`, and its data file, which keeps it on the disk.
async fn upper_on(stack: &LSMTReadOnlyFile, layout: RwLayout) -> (Upper, LSMTFile) {
    let upper = Upper::new();
    let mut info = upper.info(layout, MIB);
    info.uuid = Uuid::now_v7();
    info.parent_uuid = Some(stack.get_uuid(0).unwrap());
    let plain = create_file_rw(info).await.unwrap();
    let file = stack_files(&plain, stack, false).await.unwrap();
    (upper, file)
}

#[tokio::test]
async fn close_seal_onto_lowers_gives_the_bytes_of_the_write_file_on_its_layers() {
    for layout in LAYOUTS {
        let stacked = Stacked::new(layout).await;
        stacked.file.set_max_io_size(2 * BLOCK_LEN).unwrap();
        let before = image(&stacked.file).await;

        let (stack, descriptor) = stacked.file.close_seal_onto_lowers().await.unwrap();

        assert!(image(&stack).await == before, "{layout:?}");
        assert_eq!(
            descriptor.is_some(),
            layout == RwLayout::LogStructured,
            "{layout:?}"
        );
        assert_eq!(stack.file_type(), LSMTFileType::ReadOnly);
        assert_eq!(stack.size().await.unwrap(), MIB);
        assert_eq!(stack.get_max_io_size(), 2 * BLOCK_LEN);
        // The newest layer first.
        assert_eq!(stack.get_uuid(0).unwrap(), stacked.uuid, "{layout:?}");
        assert_eq!(stack.get_uuid(1).unwrap(), Uuid::from_u128(2));
        assert_eq!(stack.get_uuid(2).unwrap(), Uuid::from_u128(1));
        let files = stack.get_lower_files();
        assert_eq!(files.len(), 3, "{layout:?}");
        // The same layers, opened from their files.
        let oldest_first: Vec<_> = files.iter().rev().cloned().collect();
        let opened = open_files_ro(&oldest_first).await.unwrap();
        assert!(image(&opened).await == before, "{layout:?}");

        assert_message(
            &refused(stacked.file.write_at(0, &block(8)).await),
            "File is sealed.",
        );
        assert!(image(&stacked.file).await == before, "{layout:?}");

        // And once more, with a new write file on the stack.
        let (_upper, file) = upper_on(&stack, layout).await;
        assert!(image(&file).await == before, "{layout:?}");
        file.write_at(4096, &block(8)).await.unwrap();
        let after = image(&file).await;
        let (twice, _) = file.close_seal_onto_lowers().await.unwrap();
        assert!(image(&twice).await == after, "{layout:?}");
        assert_eq!(twice.get_lower_files().len(), 4, "{layout:?}");
    }
}

#[tokio::test]
async fn close_seal_onto_lowers_does_not_read_the_lower_layers() {
    let stacked = Stacked::new(RwLayout::LogStructured).await;
    for lower in &stacked.lower_files {
        lower.fail_next_call();
    }

    stacked.file.close_seal_onto_lowers().await.unwrap();
}

#[tokio::test]
async fn close_seal_onto_lowers_without_lower_layers_gives_the_sealed_file_alone() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        file.write_at(4096, &block(1)).await.unwrap();
        let before = image(&file).await;

        let (stack, _) = file.close_seal_onto_lowers().await.unwrap();

        assert!(image(&stack).await == before, "{layout:?}");
        assert_eq!(stack.get_lower_files().len(), 1, "{layout:?}");
    }
}

#[tokio::test]
async fn close_seal_and_reopen_gives_the_sealed_file_without_its_lower_layers() {
    for layout in LAYOUTS {
        let stacked = Stacked::new(layout).await;
        stacked.file.set_max_io_size(2 * BLOCK_LEN).unwrap();

        let (alone, _) = stacked.file.close_seal_and_reopen().await.unwrap();

        assert_eq!(alone.get_max_io_size(), 2 * BLOCK_LEN);
        assert_eq!(alone.get_lower_files().len(), 1, "{layout:?}");
        let got = image(&alone).await;
        assert!(got[..BLOCK_LEN] == block(6)[..], "{layout:?}");
        // A block that only a lower layer holds.
        assert!(got[8192..8192 + BLOCK_LEN] == vec![0; BLOCK_LEN][..]);
    }
}

/// A write file opened on `count` lower layers, each the same empty one.
async fn on_lower_layers(upper: &Upper, count: usize, merged: bool) -> LSMTFile {
    let dir = tempfile::tempdir().unwrap();
    let layer = write_layer(&dir, "empty", MIB, &[], Uuid::from_u128(1), None);
    let layers: Vec<Arc<dyn VirtualFile>> = vec![layer; count];
    let index = merged.then(|| Arc::new(ReadOnlyIndex::new(vec![]).unwrap()));
    LSMTFile::open(upper.data.clone(), Some(upper.index.clone()), index, layers)
        .await
        .unwrap()
}

#[tokio::test]
async fn close_seal_onto_lowers_is_refused_with_no_room_for_one_more_layer() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = on_lower_layers(&upper, MAX_STACK_LAYERS, true).await;

    assert_message(
        &refused(file.close_seal_onto_lowers().await),
        "close_seal_onto_lowers: no room for one more layer on 255 lower layers",
    );
    // Nothing is sealed.
    file.write_at(0, &block(1)).await.unwrap();
}

#[tokio::test]
async fn close_seal_onto_lowers_takes_the_last_free_layer() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = on_lower_layers(&upper, MAX_STACK_LAYERS - 1, true).await;
    file.write_at(0, &block(1)).await.unwrap();

    let (stack, _) = file.close_seal_onto_lowers().await.unwrap();

    assert_eq!(stack.get_lower_files().len(), MAX_STACK_LAYERS);
    assert!(image(&stack).await[..BLOCK_LEN] == block(1)[..]);
}

#[tokio::test]
async fn close_seal_onto_lowers_is_refused_for_lower_layers_without_a_merged_index() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = on_lower_layers(&upper, 1, false).await;

    assert_message(
        &refused(file.close_seal_onto_lowers().await),
        "close_seal_onto_lowers: the lower layers have no merged index",
    );
    file.write_at(0, &block(1)).await.unwrap();
}

#[tokio::test]
async fn each_refusal_of_close_seal_is_one_of_close_seal_onto_lowers() {
    for layout in LAYOUTS {
        // A replaced object: the returned one goes on.
        let dir = tempfile::tempdir().unwrap();
        let layer = write_layer(&dir, "layer", MIB, &[], Uuid::from_u128(1), None);
        let lower = open_file_ro(layer).await.unwrap();
        let upper = Upper::created(layout, MIB).await;
        let old = upper.open(vec![]).await.unwrap();
        let new = stack_files(&old, &lower, false).await.unwrap();
        refused(old.close_seal_onto_lowers().await);
        refused(old.close_seal_and_reopen().await);
        new.write_at(0, &block(1)).await.unwrap();

        // A failed sync.
        let stacked = Stacked::new(layout).await;
        stacked.data.fail_syncs();
        refused(stacked.file.sync().await);
        assert_message(
            &refused(stacked.file.close_seal_onto_lowers().await),
            "A sync of this file has failed; it cannot be sealed.",
        );

        // A second seal.
        let stacked = Stacked::new(layout).await;
        stacked.file.close_seal_onto_lowers().await.unwrap();
        assert_message(
            &refused(stacked.file.close_seal_onto_lowers().await),
            "File has already been sealed.",
        );

        // A file stopped while it held nothing.
        let upper = Upper::created(layout, MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        assert!(file.stop_writes_if_unwritten().await.unwrap());
        refused(file.close_seal_onto_lowers().await);
    }
}

#[tokio::test]
async fn close_seal_onto_lowers_takes_no_write_once_the_seal_has_started() {
    for layout in LAYOUTS {
        let stacked = Stacked::new(layout).await;
        let file = &stacked.file;
        stacked.data.hold(Call::Write);
        let mut sealing = pin!(file.close_seal_onto_lowers());
        assert!(timeout(SHORT, &mut sealing).await.is_err());
        stacked.data.reached().await;

        assert_message(
            &refused(file.write_at(0, &block(8)).await),
            "File is sealed.",
        );

        stacked.data.release();
        timeout(LIMIT, sealing).await.unwrap().unwrap();
    }
}

/// The road back from a seal that failed part of the way.
#[tokio::test]
async fn a_failed_close_seal_onto_lowers_can_be_undone_and_the_write_file_goes_on() {
    for layout in LAYOUTS {
        let stacked = Stacked::new(layout).await;
        let file = &stacked.file;
        let before = image(file).await;
        let (data_len, index_len) = file.sync_for_undo(LIMIT).await.unwrap();
        stacked.data.fail_from_here(1);

        refused(file.close_seal_onto_lowers().await);

        refused(file.write_at(0, &block(8)).await);
        let index: Arc<dyn VirtualFile> = stacked.upper.index.clone();
        undo_unfinished_seal(stacked.upper.data.clone(), Some(index), data_len, index_len)
            .await
            .unwrap();
        let plain = stacked.upper.open(vec![]).await.unwrap();
        let again = stack_files(&plain, &stacked.lower, false).await.unwrap();
        assert!(image(&again).await == before, "{layout:?}");
        again.write_at(0, &block(8)).await.unwrap();
    }
}
