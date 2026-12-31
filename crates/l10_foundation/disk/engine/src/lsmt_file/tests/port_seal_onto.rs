//! Tests of `close_seal_and_reopen`, `close_seal_onto_lowers` and `close_seal_onto` beyond
//! those of the source.

use super::port_readonly::{chain, write_layer};
use super::port_readwrite_open::{MIB, Upper, assert_message, refused};
use super::port_readwrite_write::{LAYOUTS, pattern};
use super::port_undo::{Call, Gate};
use super::sealed::{open_file_ro, open_files_ro};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{
    FileError, FileErrorKind, Result, SealError, SealedNotReopenedError, bail,
};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::stack::{stack_files_from, stack_files_from_unchecked};
use crate::lsmt_file::{
    self, LSMTFile, LSMTFileType, LSMTReadOnlyFile, LayerInfo, MAX_STACK_LAYERS, RwLayout,
    SealProof, SealedLayer, create_file_rw, open_file_rw, stack_files, stack_files_unchecked,
    undo_unfinished_seal,
};
use crate::lsmt_index::format::HeaderTrailer;
use crate::lsmt_index::index::ReadOnlyIndex;
use async_trait::async_trait;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::error::Error;
use std::mem::size_of;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tempfile::TempDir;
use tokio::time::timeout;
use uuid::Uuid;
use zerocopy::{FromBytes, IntoBytes};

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
        let file = stack_files_unchecked(plain, &lower).await.unwrap();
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
    let file = stack_files_unchecked(plain, stack).await.unwrap();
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
async fn the_stack_of_the_last_free_layer_takes_a_new_write_file() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = on_lower_layers(&upper, MAX_STACK_LAYERS - 1, true).await;
    file.write_at(0, &block(1)).await.unwrap();
    let (stack, _) = file.close_seal_onto_lowers().await.unwrap();

    let (_next_upper, next) = upper_on(&stack, RwLayout::LogStructured).await;
    next.write_at(4096, &block(2)).await.unwrap();

    let got = image(&next).await;
    assert!(got[..BLOCK_LEN] == block(1)[..]);
    assert!(got[4096..2 * BLOCK_LEN] == block(2)[..]);
}

/// A write file on the two layers of `stacked`, opened with `open`, which is given no id
/// of them. `open` takes the layers newest first.
async fn opened_on_lowers(stacked: &Stacked) -> (Upper, LSMTFile) {
    let upper = Upper::new();
    let mut info = upper.info(RwLayout::LogStructured, MIB);
    info.uuid = Uuid::now_v7();
    info.parent_uuid = Some(Uuid::from_u128(2));
    create_file_rw(info).await.unwrap();
    let layers: Vec<Arc<dyn VirtualFile>> = vec![
        stacked.lower_files[1].clone(),
        stacked.lower_files[0].clone(),
    ];
    let file = LSMTFile::open(
        upper.data.clone(),
        Some(upper.index.clone()),
        stacked.lower.index_view(),
        layers,
    )
    .await
    .unwrap();
    (upper, file)
}

#[tokio::test]
async fn the_stack_of_lower_layers_given_to_open_passes_the_order_check() {
    let stacked = Stacked::new(RwLayout::LogStructured).await;
    let (_upper, file) = opened_on_lowers(&stacked).await;
    file.write_at(0, &block(6)).await.unwrap();
    let (stack, _) = file.close_seal_onto_lowers().await.unwrap();

    assert_eq!(stack.get_uuid(1).unwrap(), Uuid::from_u128(2));
    assert_eq!(stack.get_uuid(2).unwrap(), Uuid::from_u128(1));
    let next_upper = Upper::new();
    let mut info = next_upper.info(RwLayout::LogStructured, MIB);
    info.uuid = Uuid::now_v7();
    info.parent_uuid = Some(stack.get_uuid(0).unwrap());
    let plain = create_file_rw(info).await.unwrap();
    let next = stack_files(plain, &stack).await.unwrap();
    assert!(image(&next).await[..BLOCK_LEN] == block(6)[..]);
}

#[tokio::test]
async fn an_unread_id_of_a_lower_layer_refuses_before_the_seal() {
    let stacked = Stacked::new(RwLayout::LogStructured).await;
    let (_upper, file) = opened_on_lowers(&stacked).await;
    stacked.lower_files[1].fail_next_call();

    assert_message(
        &refused(file.close_seal_onto_lowers().await),
        "the call failed",
    );

    // Nothing is sealed, and the call can be made again.
    file.write_at(0, &block(6)).await.unwrap();
    file.close_seal_onto_lowers().await.unwrap();
}

/// The uuid fields that name no layer: empty, the nil uuid and other text.
const NO_UUID: [&[u8]; 3] = [b"", b"00000000-0000-0000-0000-000000000000", b"not a uuid"];

/// Sets the uuid field of the header and of the trailer in `path` to `field`, as a writer
/// makes them.
fn set_uuid_field(path: &std::path::Path, field: &[u8]) {
    let mut bytes = std::fs::read(path).unwrap();
    for at in [0, bytes.len() - BLOCK_LEN] {
        let block = &mut bytes[at..at + size_of::<HeaderTrailer>()];
        let mut changed = HeaderTrailer::read_from_bytes(block).unwrap();
        changed.uuid = [0; 37];
        changed.uuid[..field.len()].copy_from_slice(field);
        block.copy_from_slice(changed.as_bytes());
    }
    std::fs::write(path, bytes).unwrap();
}

/// No proof has a nil uuid, so no open of the library takes a layer whose uuid field names
/// none: `open` of it is refused, also with the uuid that the layer had.
async fn assert_refused_at_open(file: Arc<dyn VirtualFile>, had: Uuid) {
    let file_size = file.size().await.unwrap();
    let proof = SealProof::new(had, file_size).unwrap();
    let error = refused(lsmt_file::open_file_ro(SealedLayer { file, proof }).await);
    let want = SealError::OtherLayer { sealed: had }.to_string();
    assert!(chain(&error).contains(&want), "{}", chain(&error));
}

/// The top and the bottom one of two layers, where the uuid field is `field`, are refused.
async fn refused_for_a_lower_layer_with_the_uuid_field(field: &[u8]) {
    let one = Uuid::from_u128(1);
    let two = Uuid::from_u128(2);
    for (bad, had) in [("top", two), ("bottom", one)] {
        let dir = tempfile::tempdir().unwrap();
        let bottom = write_layer(&dir, "bottom", MIB, &[(0, 1)], one, None);
        let top = write_layer(&dir, "top", MIB, &[(4096, 2)], two, Some(one));
        set_uuid_field(&dir.path().join(format!("{bad}.data")), field);
        let file = if bad == "top" { top } else { bottom };
        assert_refused_at_open(file, had).await;
    }
}

#[tokio::test]
async fn close_seal_onto_lowers_is_refused_for_an_empty_uuid_of_a_lower_layer() {
    refused_for_a_lower_layer_with_the_uuid_field(NO_UUID[0]).await;
}

#[tokio::test]
async fn close_seal_onto_lowers_is_refused_for_the_nil_uuid_of_a_lower_layer() {
    refused_for_a_lower_layer_with_the_uuid_field(NO_UUID[1]).await;
}

#[tokio::test]
async fn close_seal_onto_lowers_is_refused_for_a_malformed_uuid_of_a_lower_layer() {
    refused_for_a_lower_layer_with_the_uuid_field(NO_UUID[2]).await;
}

#[tokio::test]
async fn close_seal_onto_is_refused_for_a_lower_layer_without_a_uuid() {
    for field in NO_UUID {
        refused_for_a_lower_layer_with_the_uuid_field(field).await;
    }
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
        let new = stack_files_from_unchecked(&old, &lower).await.unwrap();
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
        let again = stack_files_unchecked(plain, &stacked.lower).await.unwrap();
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
    let error = refused(stack_files_from(&plain, &wrong).await.map(drop));
    assert_eq!(
        error.to_string(),
        "parent uuid mismatch at layer 1: got 00000000-0000-0000-0000-000000000003, expected \
         00000000-0000-0000-0000-000000000001"
    );

    let lower = open_files_ro(&[bottom, top]).await.unwrap();
    let file = stack_files(plain, &lower).await.unwrap();
    let bytes = image(&file).await;
    assert!(bytes[16384..20480] == block(7)[..]);
    let (sealed, _) = file.close_seal_onto_lowers().await.unwrap();

    let next = Upper::new();
    let mut info = next.info(RwLayout::LogStructured, MIB);
    info.uuid = Uuid::now_v7();
    info.parent_uuid = Some(uuid);
    let plain = create_file_rw(info).await.unwrap();
    let file = stack_files(plain, &sealed).await.unwrap();
    assert!(image(&file).await == bytes);
}

// ---------------------------------------------------------------------------
// close_seal_onto
// ---------------------------------------------------------------------------

const MERGED: Uuid = Uuid::from_u128(9);

/// Lower layers that read as those of [`Stacked`], as their files, oldest first.
fn merged_files(dir: &TempDir, keep_bottom: bool) -> Vec<Arc<dyn VirtualFile>> {
    let one = Uuid::from_u128(1);
    if keep_bottom {
        let bottom = write_layer(
            dir,
            "bottom",
            MIB,
            &[(0, 1), (4096, 2), (8192, 3)],
            one,
            None,
        );
        let top = write_layer(
            dir,
            "merged",
            MIB,
            &[(4096, 4), (12288, 5)],
            MERGED,
            Some(one),
        );
        vec![bottom, top]
    } else {
        let writes = [(0, 1), (4096, 4), (8192, 3), (12288, 5)];
        vec![write_layer(dir, "merged", MIB, &writes, MERGED, None)]
    }
}

async fn merged(dir: &TempDir, keep_bottom: bool) -> LSMTReadOnlyFile {
    open_files_ro(&merged_files(dir, keep_bottom))
        .await
        .unwrap()
}

/// The parent field of the header block and of the trailer block of `data`.
fn parents(data: &[u8]) -> [String; 2] {
    [0, data.len() - BLOCK_LEN].map(|at| {
        let (block, _) = HeaderTrailer::read_from_prefix(&data[at..]).unwrap();
        String::from_utf8_lossy(&block.parent_uuid)
            .trim_end_matches('\0')
            .to_string()
    })
}

#[tokio::test]
async fn close_seal_onto_puts_the_sealed_file_on_the_merged_layers() {
    for layout in LAYOUTS {
        for keep_bottom in [false, true] {
            let about = format!("{layout:?} {keep_bottom}");
            let stacked = Stacked::new(layout).await;
            let dir = tempfile::tempdir().unwrap();
            let lowers = merged(&dir, keep_bottom).await;
            stacked.file.set_max_io_size(2 * BLOCK_LEN).unwrap();
            let before = image(&stacked.file).await;
            let path = stacked.upper.data_path();
            let header = std::fs::read(&path).unwrap()[..BLOCK_LEN].to_vec();

            let (stack, descriptor) = stacked.file.close_seal_onto(&lowers, MERGED).await.unwrap();

            assert!(image(&stack).await == before, "{about}");
            assert_eq!(stack.file_type(), LSMTFileType::ReadOnly);
            assert_eq!(stack.size().await.unwrap(), MIB);
            assert_eq!(stack.get_max_io_size(), 2 * BLOCK_LEN);
            assert_eq!(stack.get_uuid(0).unwrap(), stacked.uuid, "{about}");
            assert_eq!(stack.get_uuid(1).unwrap(), MERGED, "{about}");
            let files = stack.get_lower_files();
            assert_eq!(files.len(), 2 + usize::from(keep_bottom), "{about}");
            // The returned object reads through the very files that were given.
            let given = lowers.get_lower_files();
            assert!(
                files[1..]
                    .iter()
                    .zip(&given)
                    .all(|(a, b)| Arc::ptr_eq(a, b)),
                "{about}"
            );

            // The header and the trailer name the merged layer; no other byte of the
            // header has changed.
            let data = std::fs::read(&path).unwrap();
            let (mut expected, _) = HeaderTrailer::read_from_prefix(&header).unwrap();
            assert_eq!(
                parents(&data),
                [MERGED.to_string(), MERGED.to_string()],
                "{about}"
            );
            expected.parent_uuid = [0; 37];
            expected.parent_uuid[..36].copy_from_slice(MERGED.to_string().as_bytes());
            let mut expected_block = header.clone();
            expected_block[..size_of::<HeaderTrailer>()].copy_from_slice(expected.as_bytes());
            assert!(data[..BLOCK_LEN] == expected_block[..], "{about}");
            // The digest is that of the file with this trailer.
            match descriptor {
                Some(descriptor) => {
                    let digest = hex::encode(Sha256::digest(&data));
                    assert_eq!(descriptor.digest, format!("sha256:{digest}"), "{about}");
                    assert_eq!(descriptor.size, data.len() as u64, "{about}");
                }
                None => assert_ne!(layout, RwLayout::LogStructured, "{about}"),
            }

            // Read again from the files, byte for byte.
            let oldest_first: Vec<_> = files.iter().rev().cloned().collect();
            let opened = open_files_ro(&oldest_first).await.unwrap();
            assert!(image(&opened).await == before, "{about}");
            let (_upper, file) = upper_on(&opened, layout).await;
            assert!(image(&file).await == before, "{about}");
        }
    }
}

/// A merge of every layer above the bottom one, under a write file that names the old top.
#[tokio::test]
async fn close_seal_onto_names_the_merged_layer_where_the_header_names_the_old_top() {
    for layout in LAYOUTS {
        let stacked = Stacked::new(layout).await;
        let old_top = stacked.lower.get_uuid(0).unwrap();
        let upper = Upper::new();
        let mut info = upper.info(layout, MIB);
        info.uuid = Uuid::now_v7();
        info.parent_uuid = Some(old_top);
        let plain = create_file_rw(info).await.unwrap();
        let file = stack_files(plain, &stacked.lower).await.unwrap();
        file.write_at(0, &block(6)).await.unwrap();
        let before = image(&file).await;
        let dir = tempfile::tempdir().unwrap();
        let lowers = merged(&dir, true).await;

        let (stack, _) = file.close_seal_onto(&lowers, MERGED).await.unwrap();

        assert!(image(&stack).await == before, "{layout:?}");
        let data = std::fs::read(upper.data_path()).unwrap();
        assert_eq!(
            parents(&data),
            [MERGED.to_string(), MERGED.to_string()],
            "{layout:?}"
        );
    }
}

#[tokio::test]
async fn close_seal_onto_puts_a_write_file_without_layers_on_the_given_ones() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        file.write_at(0, &block(6)).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let lowers = merged(&dir, false).await;

        let (stack, _) = file.close_seal_onto(&lowers, MERGED).await.unwrap();

        let got = image(&stack).await;
        assert!(got[..BLOCK_LEN] == block(6)[..], "{layout:?}");
        // A block that only the given layer holds.
        assert!(got[8192..8192 + BLOCK_LEN] == [3; BLOCK_LEN], "{layout:?}");
        assert_eq!(stack.get_lower_files().len(), 2, "{layout:?}");
    }
}

/// `close_seal_onto` is refused with `message`, and the write file goes on: nothing was
/// written to its data file, it takes a write and it can be sealed.
async fn assert_goes_on(stacked: &Stacked, lowers: &LSMTReadOnlyFile, parent: Uuid, message: &str) {
    let path = stacked.upper.data_path();
    let data = std::fs::read(&path).unwrap();

    assert_message(
        &refused(stacked.file.close_seal_onto(lowers, parent).await),
        message,
    );

    assert!(std::fs::read(&path).unwrap() == data, "{message}");
    stacked.file.write_at(20480, &block(8)).await.unwrap();
    stacked.file.close_seal_onto_lowers().await.unwrap();
}

#[tokio::test]
async fn close_seal_onto_is_refused_for_a_parent_that_is_not_the_top() {
    for layout in LAYOUTS {
        // The top of the old layers, an inner layer of the new ones, and the nil uuid.
        for parent in [Uuid::from_u128(2), Uuid::from_u128(1), Uuid::nil()] {
            let stacked = Stacked::new(layout).await;
            let dir = tempfile::tempdir().unwrap();
            let lowers = merged(&dir, true).await;
            assert_goes_on(
                &stacked,
                &lowers,
                parent,
                &format!(
                    "close_seal_onto: the parent {parent} is not the uuid {MERGED} of the top of \
                     the lower layers"
                ),
            )
            .await;
        }
    }
}

#[tokio::test]
async fn close_seal_onto_is_refused_for_a_top_without_a_uuid() {
    let dir = tempfile::tempdir().unwrap();
    let layer = write_layer(&dir, "nil", MIB, &[], Uuid::nil(), None);
    assert_refused_at_open(layer, Uuid::from_u128(1)).await;
}

#[tokio::test]
async fn close_seal_onto_is_refused_for_lower_layers_without_a_merged_index() {
    let stacked = Stacked::new(RwLayout::LogStructured).await;
    let dir = tempfile::tempdir().unwrap();
    let mut lowers = merged(&dir, false).await;
    lowers.index_view = None;

    assert_goes_on(
        &stacked,
        &lowers,
        MERGED,
        "close_seal_onto: the lower layers have no merged index",
    )
    .await;
}

/// `count` layers that pass the order check: one file that names itself as its parent, over
/// an oldest layer of the same uuid that names none.
async fn many(dir: &TempDir, count: usize) -> LSMTReadOnlyFile {
    let layer = write_layer(dir, "many", MIB, &[], MERGED, Some(MERGED));
    let base = write_layer(dir, "base", MIB, &[], MERGED, None);
    let mut layers: Vec<Arc<dyn VirtualFile>> = vec![layer; count];
    layers[0] = base;
    open_files_ro(&layers).await.unwrap()
}

#[tokio::test]
async fn close_seal_onto_is_refused_with_no_room_for_one_more_layer() {
    let stacked = Stacked::new(RwLayout::LogStructured).await;
    let dir = tempfile::tempdir().unwrap();
    let lowers = many(&dir, MAX_STACK_LAYERS).await;

    assert_goes_on(
        &stacked,
        &lowers,
        MERGED,
        "close_seal_onto: no room for one more layer on 255 lower layers",
    )
    .await;
}

#[tokio::test]
async fn close_seal_onto_counts_the_room_on_the_given_layers() {
    // The last free place of the given layers.
    let stacked = Stacked::new(RwLayout::LogStructured).await;
    let dir = tempfile::tempdir().unwrap();
    let lowers = many(&dir, MAX_STACK_LAYERS - 1).await;
    let (stack, _) = stacked.file.close_seal_onto(&lowers, MERGED).await.unwrap();
    assert_eq!(stack.get_lower_files().len(), MAX_STACK_LAYERS);

    // A write file with no room of its own, on a merged layer that leaves room.
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = on_lower_layers(&upper, MAX_STACK_LAYERS, true).await;
    let lowers = merged(&dir, false).await;
    let (stack, _) = file.close_seal_onto(&lowers, MERGED).await.unwrap();
    assert_eq!(stack.get_lower_files().len(), 2);
}

#[tokio::test]
async fn close_seal_onto_is_refused_for_a_virtual_size_that_does_not_fit() {
    // Lower layers larger than the write file.
    let stacked = Stacked::new(RwLayout::LogStructured).await;
    let dir = tempfile::tempdir().unwrap();
    let layer = write_layer(&dir, "large", 2 * MIB, &[], MERGED, None);
    assert_goes_on(
        &stacked,
        &open_file_ro(layer).await.unwrap(),
        MERGED,
        "close_seal_onto: the virtual size 1048576 of the write file is 0 or under the 2097152 \
         of the lower layers",
    )
    .await;

    // A write file of size 0, whose sealed layer would not give the stack its size.
    let upper = Upper::created(RwLayout::LogStructured, 0).await;
    let file = upper.open(vec![]).await.unwrap();
    let layer = write_layer(&dir, "none", 0, &[], MERGED, None);
    assert_message(
        &refused(
            file.close_seal_onto(&open_file_ro(layer).await.unwrap(), MERGED)
                .await,
        ),
        "close_seal_onto: the virtual size 0 of the write file is 0 or under the 0 of the lower \
         layers",
    );
    file.close_seal().await.unwrap();
}

#[tokio::test]
async fn close_seal_onto_is_refused_for_lower_layers_that_do_not_check_in_order() {
    let stacked = Stacked::new(RwLayout::LogStructured).await;
    let dir = tempfile::tempdir().unwrap();
    let (base, other) = (Uuid::from_u128(1), Uuid::from_u128(7));
    let layers: [Arc<dyn VirtualFile>; 2] = [
        write_layer(&dir, "base", MIB, &[], base, None),
        write_layer(&dir, "merged", MIB, &[], MERGED, Some(other)),
    ];

    assert_goes_on(
        &stacked,
        &open_files_ro(&layers).await.unwrap(),
        MERGED,
        &format!("parent uuid mismatch at layer 1: got {base}, expected {other}"),
    )
    .await;
}

#[tokio::test]
async fn close_seal_onto_is_refused_when_a_lower_layer_cannot_be_read() {
    let stacked = Stacked::new(RwLayout::LogStructured).await;
    let dir = tempfile::tempdir().unwrap();
    let base = write_layer(&dir, "base", MIB, &[], Uuid::from_u128(1), None);
    let top = Gate::new(write_layer(
        &dir,
        "merged",
        MIB,
        &[],
        MERGED,
        Some(Uuid::from_u128(1)),
    ));
    let layers: [Arc<dyn VirtualFile>; 2] = [base, top.clone()];
    let lowers = open_files_ro(&layers).await.unwrap();
    let data = std::fs::read(stacked.upper.data_path()).unwrap();

    top.fail_next_call();
    refused(stacked.file.close_seal_onto(&lowers, MERGED).await);

    assert!(std::fs::read(stacked.upper.data_path()).unwrap() == data);
    stacked.file.write_at(20480, &block(8)).await.unwrap();
    stacked.file.close_seal_onto(&lowers, MERGED).await.unwrap();
}

/// The road back from a seal onto merged layers that failed part of the way.
#[tokio::test]
async fn a_failed_close_seal_onto_can_be_undone_and_made_again() {
    for layout in LAYOUTS {
        let stacked = Stacked::new(layout).await;
        let before = image(&stacked.file).await;
        let dir = tempfile::tempdir().unwrap();
        let lowers = merged(&dir, false).await;
        let (data_len, index_len) = stacked.file.sync_for_undo(LIMIT).await.unwrap();
        stacked.data.fail_from_here(1);

        let error = refused(stacked.file.close_seal_onto(&lowers, MERGED).await);

        assert_eq!(error.kind(), FileErrorKind::Other, "{layout:?}");
        refused(stacked.file.write_at(0, &block(8)).await);
        let index: Arc<dyn VirtualFile> = stacked.upper.index.clone();
        undo_unfinished_seal(stacked.upper.data.clone(), Some(index), data_len, index_len)
            .await
            .unwrap();
        // Back on the old layers, and then the same seal again.
        let plain = stacked.upper.open(vec![]).await.unwrap();
        // Unchecked: the write file of `Stacked` names no parent.
        let again = stack_files_unchecked(plain, &stacked.lower).await.unwrap();
        assert!(image(&again).await == before, "{layout:?}");
        let (stack, _) = again.close_seal_onto(&lowers, MERGED).await.unwrap();
        assert!(image(&stack).await == before, "{layout:?}");
        let data = std::fs::read(stacked.upper.data_path()).unwrap();
        assert_eq!(parents(&data)[1], MERGED.to_string(), "{layout:?}");
    }
}

#[tokio::test]
async fn a_reopen_that_fails_after_a_good_close_seal_onto_is_sealed_not_reopened() {
    let dir = tempfile::tempdir().unwrap();
    let lowers = merged(&dir, false).await;
    for layout in LAYOUTS {
        // The reads of the header that the reopen makes, and then those that the seal onto
        // `lowers` makes itself: the next one is the first of the reopen.
        let (_upper, data, file) = counted(layout).await;
        file.close_seal().await.unwrap();
        let of_a_seal = data.count.load(Ordering::SeqCst);
        let (_upper, data, file) = counted(layout).await;
        file.close_seal_and_reopen().await.unwrap();
        let of_the_reopen = data.count.load(Ordering::SeqCst) - of_a_seal;
        let (_upper, data, file) = counted(layout).await;
        file.close_seal_onto(&lowers, MERGED).await.unwrap();
        let of_the_seal = data.count.load(Ordering::SeqCst) - of_the_reopen;

        let (upper, data, file) = counted(layout).await;
        data.fail_at.store(of_the_seal, Ordering::SeqCst);
        let error = refused(file.close_seal_onto(&lowers, MERGED).await);

        assert_eq!(error.kind(), FileErrorKind::SealedNotReopened, "{layout:?}");
        assert!(not_reopened(&error).is_some(), "{layout:?}");
        let sealed = std::fs::read(upper.data_path()).unwrap();
        assert_eq!(parents(&sealed)[1], MERGED.to_string(), "{layout:?}");
    }
}

/// A new write file whose header names the top of `stack`, not stacked yet.
async fn naming_the_top_of(stack: &LSMTReadOnlyFile, layout: RwLayout) -> (Upper, LSMTFile) {
    let upper = Upper::new();
    let mut info = upper.info(layout, MIB);
    info.uuid = Uuid::now_v7();
    info.parent_uuid = Some(stack.get_uuid(0).unwrap());
    let plain = create_file_rw(info).await.unwrap();
    (upper, plain)
}

/// The order check takes the sealed layer on the merged layer, and not on the old top that
/// the write file was made on.
#[tokio::test]
async fn a_stack_of_close_seal_onto_checks_in_order_after_a_reopen_from_its_files() {
    for layout in LAYOUTS {
        let dir = tempfile::tempdir().unwrap();
        let (one, two) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let base = write_layer(&dir, "base", MIB, &[(0, 1)], one, None);
        let old = write_layer(&dir, "old", MIB, &[(4096, 2)], two, Some(one));
        let new = write_layer(&dir, "merged", MIB, &[(4096, 2)], MERGED, Some(one));
        let layers: [Arc<dyn VirtualFile>; 2] = [base.clone(), old.clone()];
        let lower = open_files_ro(&layers).await.unwrap();
        // A write file made on the old layers, so that its header names the old top until
        // the seal.
        let upper = Upper::new();
        let mut info = upper.info(layout, MIB);
        info.uuid = Uuid::now_v7();
        info.parent_uuid = Some(two);
        let plain = create_file_rw(info).await.unwrap();
        let file = stack_files(plain, &lower).await.unwrap();
        file.write_at(16384, &block(7)).await.unwrap();
        let before = image(&file).await;
        let layers: [Arc<dyn VirtualFile>; 2] = [base.clone(), new.clone()];
        let merged = open_files_ro(&layers).await.unwrap();

        file.close_seal_onto(&merged, MERGED).await.unwrap();

        let sealed: Arc<dyn VirtualFile> = upper.data.clone();
        let layers = [base.clone(), new as Arc<dyn VirtualFile>, sealed.clone()];
        let opened = open_files_ro(&layers).await.unwrap();
        let (_next, again) = {
            let (next, plain) = naming_the_top_of(&opened, layout).await;
            let again = stack_files(plain, &opened).await.unwrap();
            (next, again)
        };
        assert!(image(&again).await == before, "{layout:?}");

        let layers = [base as Arc<dyn VirtualFile>, old, sealed];
        let opened = open_files_ro(&layers).await.unwrap();
        let (_next, plain) = naming_the_top_of(&opened, layout).await;
        assert_message(
            &refused(stack_files(plain, &opened).await),
            &format!("parent uuid mismatch at layer 1: got {two}, expected {MERGED}"),
        );
    }
}

/// Without its index file, the mappings of a sparse upper are its extents, which the file
/// system gives in blocks of its own size: it is sealed onto no lower layer.
#[tokio::test]
async fn close_seal_onto_refuses_a_sparse_upper_without_an_index_file() {
    let dir = tempfile::tempdir().unwrap();
    let layer = write_layer(&dir, "base", MIB, &[], Uuid::from_u128(1), None);
    let lower = open_files_ro(&[layer]).await.unwrap();
    let path = dir.path().join("upper");
    let data = Arc::new(LocalFile::new(path.clone()).unwrap());
    let mut info = LayerInfo::new(data, None, MIB);
    info.rw_layout = RwLayout::Sparse;
    info.uuid = Uuid::now_v7();
    let file = create_file_rw(info).await.unwrap();
    let before = std::fs::read(&path).unwrap();

    let top = lower.get_uuid(0).unwrap();
    let err = refused(file.close_seal_onto(&lower, top).await.map(drop));

    let wanted = "a sparse upper without an index file takes no lower layer";
    assert!(err.to_string().contains(wanted), "{err}");
    assert!(std::fs::read(&path).unwrap() == before);
}

/// The size that the trailer of `file` gives.
async fn trailer_size(file: &Arc<dyn VirtualFile>) -> u64 {
    let end = file.size().await.unwrap() - BLOCK_LEN as u64;
    let block = file.read_at(end, BLOCK_LEN).await.unwrap();
    let (trailer, _) = HeaderTrailer::read_from_prefix(&block).unwrap();
    trailer.virtual_size.get()
}

/// The sizes of the returned layers are those of the given ones, not of the layers that
/// the write file was on.
#[tokio::test]
async fn close_seal_onto_gives_the_sizes_and_uuids_of_the_given_layers() {
    for layout in LAYOUTS {
        let dir = tempfile::tempdir().unwrap();
        let ids = [1, 2, 3].map(Uuid::from_u128);
        let merged_id = Uuid::from_u128(9);
        let old: [Arc<dyn VirtualFile>; 3] = [
            write_layer(&dir, "first", MIB / 4, &[(0, 1)], ids[0], None),
            write_layer(&dir, "second", MIB / 2, &[(4096, 2)], ids[1], Some(ids[0])),
            write_layer(&dir, "third", MIB, &[(8192, 3)], ids[2], Some(ids[1])),
        ];
        let old = open_files_ro(&old).await.unwrap();
        let writes = [(0, 1), (4096, 2), (8192, 3)];
        let merged: [Arc<dyn VirtualFile>; 1] = [write_layer(
            &dir,
            "merged",
            MIB / 2,
            &writes,
            merged_id,
            None,
        )];
        let merged = open_files_ro(&merged).await.unwrap();
        let upper = Upper::new();
        let mut info = upper.info(layout, MIB);
        let own = Uuid::now_v7();
        info.uuid = own;
        info.parent_uuid = Some(old.get_uuid(0).unwrap());
        let plain = create_file_rw(info).await.unwrap();
        let file = stack_files(plain, &old).await.unwrap();

        let (stack, _) = file.close_seal_onto(&merged, merged_id).await.unwrap();

        let files = stack.get_lower_files();
        assert_eq!(files.len(), 2, "{layout:?}");
        for (layer, (file, uuid)) in files.iter().zip([own, merged_id]).enumerate() {
            assert_eq!(stack.get_uuid(layer).unwrap(), uuid, "{layout:?}");
            let size = stack.get_layer_virtual_size(layer).unwrap();
            assert_eq!(size, trailer_size(file).await, "{layout:?} {layer}");
        }
        assert!(stack.get_uuid(2).is_err(), "{layout:?}");
        assert!(stack.get_layer_virtual_size(2).is_err(), "{layout:?}");
    }
}
