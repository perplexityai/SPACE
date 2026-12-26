//! Tests of `close_seal_and_reopen` and `close_seal_onto_lowers` beyond those of the source.

use super::port_readonly::write_layer;
use super::port_readwrite_open::{MIB, Upper, assert_message, refused};
use super::port_readwrite_write::{LAYOUTS, pattern};
use super::port_undo::{Call, Gate};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{FileError, FileErrorKind, Result, SealedNotReopenedError, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::stack::stack_files_from;
use crate::lsmt_file::{
    LSMTFile, LSMTFileType, LSMTReadOnlyFile, MAX_STACK_LAYERS, RwLayout, create_file_rw,
    open_file_ro, open_file_rw, open_files_ro, stack_files, undo_unfinished_seal,
};
use crate::lsmt_index::index::ReadOnlyIndex;
use async_trait::async_trait;
use bytes::Bytes;
use std::error::Error;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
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
        let file = stack_files(plain, &lower, false).await.unwrap();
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
    let file = stack_files(plain, stack, false).await.unwrap();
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
        let new = stack_files_from(&old, &lower, false).await.unwrap();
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
        let again = stack_files(plain, &stacked.lower, false).await.unwrap();
        assert!(image(&again).await == before, "{layout:?}");
        again.write_at(0, &block(8)).await.unwrap();
    }
}

/// A data file that counts the reads of its header block and can fail one of them.
struct HeaderReads {
    inner: Arc<LocalFile>,
    count: AtomicUsize,
    fail_at: AtomicUsize,
}

#[async_trait]
impl VirtualFile for HeaderReads {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        if offset == 0
            && self.count.fetch_add(1, Ordering::SeqCst) == self.fail_at.load(Ordering::SeqCst)
        {
            bail!("the read of the header failed");
        }
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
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

    async fn preallocate(&self, offset: u64, len: u64) -> Result<bool> {
        self.inner.preallocate(offset, len).await
    }

    async fn wait_for_pool_writes(&self) {
        self.inner.wait_for_pool_writes().await;
    }
}

/// A write file with one written block, whose reads of the header are counted from here.
async fn counted(layout: RwLayout) -> (Upper, Arc<HeaderReads>, LSMTFile) {
    let upper = Upper::new();
    let mut info = upper.info(layout, MIB);
    info.uuid = Uuid::now_v7();
    create_file_rw(info).await.unwrap();
    let data = Arc::new(HeaderReads {
        inner: upper.data.clone(),
        count: AtomicUsize::new(0),
        fail_at: AtomicUsize::new(usize::MAX),
    });
    let file = LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![])
        .await
        .unwrap();
    file.write_at(0, &block(1)).await.unwrap();
    data.count.store(0, Ordering::SeqCst);
    (upper, data, file)
}

/// The walk of the cause chain that a caller makes.
fn not_reopened(error: &FileError) -> Option<&SealedNotReopenedError> {
    let top: &(dyn Error + 'static) = error;
    std::iter::successors(Some(top), |&cause| cause.source())
        .find_map(|cause| cause.downcast_ref::<SealedNotReopenedError>())
}

#[tokio::test]
async fn a_reopen_that_fails_after_a_good_seal_is_told_apart_from_a_failed_seal() {
    for layout in LAYOUTS {
        // The reads of the header that the seal itself makes: the next one is the first
        // of the reopen.
        let (_upper, data, file) = counted(layout).await;
        file.close_seal().await.unwrap();
        let of_the_seal = data.count.load(Ordering::SeqCst);

        for onto in [false, true] {
            let about = format!("{layout:?} onto {onto}");
            let (upper, data, file) = counted(layout).await;
            let before = image(&file).await;
            data.fail_at.store(of_the_seal, Ordering::SeqCst);

            let error = if onto {
                refused(file.close_seal_onto_lowers().await)
            } else {
                refused(file.close_seal_and_reopen().await)
            };

            assert_eq!(error.kind(), FileErrorKind::SealedNotReopened, "{about}");
            let cause = not_reopened(&error).unwrap();
            assert_eq!(
                cause.descriptor.is_some(),
                layout == RwLayout::LogStructured,
                "{about}"
            );
            assert_eq!(
                cause.source().unwrap().to_string(),
                "the read of the header failed"
            );
            assert_message(
                &refused(file.write_at(0, &block(8)).await),
                "File is sealed.",
            );
            assert_eq!(
                refused(file.close_seal_onto_lowers().await).kind(),
                FileErrorKind::Other
            );
            let sealed = open_file_ro(upper.data.clone()).await.unwrap();
            assert!(image(&sealed).await == before, "{about}");
        }
    }
}

#[tokio::test]
async fn a_failed_seal_is_not_told_as_sealed() {
    for layout in LAYOUTS {
        for onto in [false, true] {
            let stacked = Stacked::new(layout).await;
            stacked.data.fail_from_here(0);

            let error = if onto {
                refused(stacked.file.close_seal_onto_lowers().await)
            } else {
                refused(stacked.file.close_seal_and_reopen().await)
            };

            assert_eq!(error.kind(), FileErrorKind::Other, "{layout:?} {onto}");
            assert!(not_reopened(&error).is_none(), "{layout:?} {onto}");
        }
    }
}

/// The seal writes in a task of its own, so it ends also when its caller is gone.
#[tokio::test]
async fn a_close_seal_onto_lowers_dropped_in_the_seal_leaves_a_whole_sealed_file() {
    for layout in LAYOUTS {
        let stacked = Stacked::new(layout).await;
        let before = image(&stacked.file).await;
        stacked.data.hold(Call::Write);
        {
            let mut sealing = pin!(stacked.file.close_seal_onto_lowers());
            assert!(timeout(SHORT, &mut sealing).await.is_err());
            stacked.data.reached().await;
        }
        stacked.data.release();

        // The open waits for the seal, and then finds the file sealed.
        refused(timeout(LIMIT, stacked.upper.open(vec![])).await.unwrap());

        let mut layers: Vec<_> = stacked.lower.get_lower_files();
        layers.reverse();
        layers.push(stacked.upper.data.clone());
        let sealed = open_files_ro(&layers).await.unwrap();
        assert!(image(&sealed).await == before, "{layout:?}");
        refused(stacked.file.write_at(0, &block(8)).await);
    }
}

#[tokio::test]
async fn a_close_seal_onto_lowers_dropped_before_the_seal_changes_nothing() {
    for layout in LAYOUTS {
        let stacked = Stacked::new(layout).await;
        let file = &stacked.file;
        stacked.data.hold(Call::Write);
        let last = block(8);
        let mut write = pin!(file.write_at(20480, &last));
        timeout(SHORT, &mut write).await.unwrap_err();
        stacked.data.reached().await;
        {
            let mut sealing = pin!(file.close_seal_onto_lowers());
            assert!(timeout(SHORT, &mut sealing).await.is_err());
        }
        stacked.data.release();
        timeout(LIMIT, write).await.unwrap().unwrap();

        // The drop was in a wait: for the merged index in a log-structured upper, for
        // the write in the other layouts. The file is not sealed and takes writes, and a
        // second call seals it.
        refused(open_file_ro(stacked.upper.data.clone()).await);
        file.write_at(0, &block(9)).await.unwrap();
        let (stack, _) = file.close_seal_onto_lowers().await.unwrap();
        let sealed = image(&stack).await;
        assert!(sealed[..BLOCK_LEN] == block(9)[..], "{layout:?}");
        assert!(sealed[20480..24576] == last[..], "{layout:?}");
    }
}

#[tokio::test]
async fn a_write_file_taken_up_again_is_sealed_onto_lowers_that_check_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let (one, two) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let layer = |name, seed, uuid, parent| -> Arc<dyn VirtualFile> {
        write_layer(&dir, name, MIB, &[(0, seed)], uuid, parent)
    };
    let bottom = layer("bottom", 1, one, None);
    let top = layer("top", 2, two, Some(one));
    let of_another_volume = layer("other", 3, Uuid::from_u128(3), None);

    let upper = Upper::new();
    let mut info = upper.info(RwLayout::LogStructured, MIB);
    info.uuid = Uuid::now_v7();
    info.parent_uuid = Some(two);
    let uuid = info.uuid;
    let written = create_file_rw(info).await.unwrap();
    written.write_at(16384, &block(7)).await.unwrap();
    drop(written);

    let plain = open_file_rw(upper.data.clone(), Some(upper.index.clone()))
        .await
        .unwrap();
    let wrong = open_files_ro(&[of_another_volume, top.clone()])
        .await
        .unwrap();
    let error = refused(stack_files_from(&plain, &wrong, true).await.map(drop));
    assert_eq!(
        error.to_string(),
        "parent uuid mismatch at layer 1: got 00000000-0000-0000-0000-000000000003, expected \
         00000000-0000-0000-0000-000000000001"
    );

    let lower = open_files_ro(&[bottom, top]).await.unwrap();
    let file = stack_files(plain, &lower, true).await.unwrap();
    let bytes = image(&file).await;
    assert!(bytes[16384..20480] == block(7)[..]);
    let (sealed, _) = file.close_seal_onto_lowers().await.unwrap();

    let next = Upper::new();
    let mut info = next.info(RwLayout::LogStructured, MIB);
    info.uuid = Uuid::now_v7();
    info.parent_uuid = Some(uuid);
    let plain = create_file_rw(info).await.unwrap();
    let file = stack_files(plain, &sealed, true).await.unwrap();
    assert!(image(&file).await == bytes);
}
