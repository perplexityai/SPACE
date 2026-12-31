//! Tests of the refusal of a layer format version that this code does not know, which is
//! not in the source.

use super::port_readwrite_open::{MIB, Upper, assert_message, refused};
use super::port_readwrite_write::pattern;
use super::sealed::{open_file_index, open_file_ro, open_files_ro};
use crate::lsmt_file::error::{FileError, FileErrorKind};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{
    RwLayout, UnknownVersionError, create_file_rw, is_lsmt, meta_sha256, read_rw_parent_uuid,
    undo_unfinished_seal, validate_rw_header_pair_paths,
};
use std::error::Error;
use std::fs;
use std::iter::successors;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use uuid::Uuid;

/// Where the version and the sub-version lie in a header or a trailer block.
const VERSION_AT: u64 = 132;
const BLOCK: u64 = 4096;
const KNOWN: (u8, u8) = (1, 1);
/// A higher and a lower version and sub-version.
const OTHERS: [(u8, u8); 5] = [(2, 1), (1, 2), (0, 1), (1, 0), (2, 0)];

fn set_version(path: &Path, block: u64, (version, sub_version): (u8, u8)) {
    let file = fs::OpenOptions::new().write(true).open(path).unwrap();
    file.write_all_at(&[version, sub_version], block + VERSION_AT)
        .unwrap();
}

#[track_caller]
fn assert_refused(error: &FileError, block: &str, (version, sub_version): (u8, u8)) {
    assert_eq!(error.kind(), FileErrorKind::UnknownVersion, "{error}");
    let found = successors(Some(error as &dyn Error), |error| (*error).source())
        .find_map(|cause| cause.downcast_ref::<UnknownVersionError>())
        .unwrap();
    assert_eq!(
        (found.block, found.version, found.sub_version),
        (block, version, sub_version)
    );
    // The message of the cause: a call can put its own message in front of it.
    assert_eq!(
        found.to_string(),
        format!(
            "the {block} of the layer file has format version {version}.{sub_version}, and only \
             1.1 is read"
        )
    );
}

/// A sealed layer of one written block, and where its trailer block starts.
async fn sealed() -> (Upper, u64) {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    file.write_at(0, &pattern(4096, 1)).await.unwrap();
    file.close_seal().await.unwrap();
    let end = upper.data.size().await.unwrap();
    (upper, end - BLOCK)
}

#[tokio::test]
async fn a_layer_of_another_format_version_is_not_read() {
    let (upper, trailer) = sealed().await;
    let path = upper.data_path();
    for other in OTHERS {
        // The header alone, the trailer alone, and two pairs that are not alike.
        for (in_header, in_trailer, block, pair) in [
            (other, KNOWN, "header", other),
            (KNOWN, other, "trailer", other),
            (other, (3, 3), "header", other),
        ] {
            set_version(&path, 0, in_header);
            set_version(&path, trailer, in_trailer);
            let before = fs::read(&path).unwrap();
            let file: Arc<dyn VirtualFile> = upper.data.clone();
            assert_refused(&refused(open_file_ro(file.clone()).await), block, pair);
            let stacked = open_files_ro(std::slice::from_ref(&file)).await;
            assert_refused(&refused(stacked), block, pair);
            assert_refused(&refused(meta_sha256(&file).await), block, pair);
            assert_refused(&refused(open_file_index(file).await), block, pair);
            assert!(fs::read(&path).unwrap() == before);
        }
    }
    set_version(&path, 0, KNOWN);
    set_version(&path, trailer, KNOWN);
    let file = open_file_ro(upper.data.clone()).await.unwrap();
    assert!(file.read_at(0, 4096).await.unwrap() == pattern(4096, 1));
}

#[tokio::test]
async fn a_write_file_of_another_format_version_is_not_opened() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let (data, index) = (upper.data_path(), upper.index_path());
    for path in [&data, &index] {
        set_version(path, 0, (2, 1));
        let before = (fs::read(&data).unwrap(), fs::read(&index).unwrap());
        assert_refused(&refused(upper.open(vec![]).await), "header", (2, 1));
        let checked =
            validate_rw_header_pair_paths(&data, Some(&index), MIB, RwLayout::LogStructured);
        assert_refused(&refused(checked), "header", (2, 1));
        assert!((fs::read(&data).unwrap(), fs::read(&index).unwrap()) == before);
        set_version(path, 0, KNOWN);
    }
    set_version(&data, 0, (1, 2));
    let file: Arc<dyn VirtualFile> = upper.data.clone();
    assert_refused(&refused(read_rw_parent_uuid(&file).await), "header", (1, 2));
    set_version(&data, 0, KNOWN);
    upper.open(vec![]).await.unwrap();
}

#[tokio::test]
async fn a_sealed_file_of_another_format_version_is_not_taken_as_a_write_file() {
    let (upper, trailer) = sealed().await;
    set_version(&upper.data_path(), trailer, (2, 1));
    let before = fs::read(upper.data_path()).unwrap();
    assert_refused(&refused(upper.open(vec![]).await), "trailer", (2, 1));
    assert!(fs::read(upper.data_path()).unwrap() == before);
}

#[tokio::test]
async fn a_guest_block_that_looks_like_a_trailer_of_another_version_is_data() {
    let (layer, trailer) = sealed().await;
    set_version(&layer.data_path(), trailer, (2, 1));
    let bytes = fs::read(layer.data_path()).unwrap();
    let block = &bytes[usize::try_from(trailer).unwrap()..];
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    file.write_at(0, block).await.unwrap();
    drop(file);
    let file = upper.open(vec![]).await.unwrap();
    assert!(file.read_at(0, 4096).await.unwrap() == block);
}

#[tokio::test]
async fn a_seal_copies_no_header_of_another_format_version() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    file.write_at(0, &pattern(4096, 1)).await.unwrap();
    set_version(&upper.data_path(), 0, (2, 1));
    let before = fs::read(upper.data_path()).unwrap();
    assert_refused(&refused(file.close_seal().await), "header", (2, 1));
    assert!(fs::read(upper.data_path()).unwrap() == before);
}

#[tokio::test]
async fn an_undo_changes_no_file_of_another_format_version() {
    let upper = Upper::new();
    let mut info = upper.info(RwLayout::HybridLogStructured, MIB);
    // A uuid of its own: the mark of an undo stays with the uuid for the whole process.
    info.uuid = uuid::Uuid::now_v7();
    create_file_rw(info).await.unwrap();
    let file = upper.open(vec![]).await.unwrap();
    file.write_at(0, &pattern(4096, 1)).await.unwrap();
    let (data_len, index_len) = file
        .sync_for_undo(std::time::Duration::from_secs(30))
        .await
        .unwrap();
    file.close_seal().await.unwrap();
    drop(file);
    let (data, index) = (upper.data_path(), upper.index_path());
    let trailer = upper.data.size().await.unwrap() - BLOCK;
    let undo = || {
        undo_unfinished_seal(
            upper.data.clone(),
            Some(upper.index.clone() as Arc<dyn VirtualFile>),
            data_len,
            index_len,
        )
    };
    for (path, at, block) in [
        (&data, 0, "header"),
        (&index, 0, "header"),
        (&data, trailer, "trailer"),
    ] {
        set_version(path, at, (2, 1));
        let before = (fs::read(&data).unwrap(), fs::read(&index).unwrap());
        assert_refused(&refused(undo().await), block, (2, 1));
        assert!((fs::read(&data).unwrap(), fs::read(&index).unwrap()) == before);
        set_version(path, at, KNOWN);
    }
    // No refusal left a mark.
    assert!(undo().await.unwrap());
    upper.open(vec![]).await.unwrap();
}

#[tokio::test]
async fn an_undo_refuses_its_own_trailer_of_another_version_at_the_recorded_length() {
    let uuid = Uuid::now_v7();
    let tail = trailer_block(uuid, (2, 0)).await;
    let (upper, data_len, index_len) = with_tail(uuid, &tail).await;
    let data_len = data_len + BLOCK;
    let before = fs::read(upper.data_path()).unwrap();
    let index = upper.index.clone() as Arc<dyn VirtualFile>;
    let undone = undo_unfinished_seal(upper.data.clone(), Some(index), data_len, index_len);
    let error = refused(undone.await);
    assert_refused(&error, "trailer", (2, 0));
    assert!(
        error
            .to_string()
            .starts_with("undo_unfinished_seal refused: "),
        "{error}"
    );
    assert!(fs::read(upper.data_path()).unwrap() == before);
}

#[tokio::test]
async fn is_lsmt_does_not_answer_that_a_layer_of_another_version_is_no_layer() {
    let (upper, trailer) = sealed().await;
    let path = upper.data_path();
    for (in_header, in_trailer, block, pair) in [
        ((2, 1), KNOWN, "header", (2, 1)),
        (KNOWN, (2, 1), "trailer", (2, 1)),
        ((1, 2), (3, 3), "header", (1, 2)),
    ] {
        set_version(&path, 0, in_header);
        set_version(&path, trailer, in_trailer);
        assert_refused(&refused(is_lsmt(upper.data.clone()).await), block, pair);
    }
    set_version(&path, 0, KNOWN);
    set_version(&path, trailer, KNOWN);
    assert_eq!(is_lsmt(upper.data.clone()).await.unwrap(), 1);
}

/// The trailer block of a sealed file, with the uuid `uuid` and the pair `version`.
async fn trailer_block(uuid: Uuid, version: (u8, u8)) -> Vec<u8> {
    let made = Uuid::from_u128(7);
    let upper = Upper::new();
    let mut info = upper.info(RwLayout::LogStructured, MIB);
    info.uuid = made;
    create_file_rw(info).await.unwrap();
    let file = upper.open(vec![]).await.unwrap();
    file.close_seal().await.unwrap();
    let end = upper.data.size().await.unwrap();
    set_version(&upper.data_path(), end - BLOCK, version);
    let bytes = fs::read(upper.data_path()).unwrap();
    let mut block = bytes[bytes.len() - 4096..].to_vec();
    let from = made.to_string();
    let at = block
        .windows(from.len())
        .position(|window| window == from.as_bytes())
        .unwrap();
    block[at..at + from.len()].copy_from_slice(uuid.to_string().as_bytes());
    block
}

/// A write file of `uuid` with one written block and after it `tail`, which no record
/// names, and the lengths from before `tail`.
async fn with_tail(uuid: Uuid, tail: &[u8]) -> (Upper, u64, Option<u64>) {
    let upper = Upper::new();
    let mut info = upper.info(RwLayout::LogStructured, MIB);
    info.uuid = uuid;
    create_file_rw(info).await.unwrap();
    let file = upper.open(vec![]).await.unwrap();
    file.write_at(0, &pattern(4096, 1)).await.unwrap();
    let (data_len, index_len) = file
        .sync_for_undo(std::time::Duration::from_secs(30))
        .await
        .unwrap();
    drop(file);
    let data = fs::OpenOptions::new()
        .write(true)
        .open(upper.data_path())
        .unwrap();
    data.write_all_at(tail, data.metadata().unwrap().len())
        .unwrap();
    (upper, data_len, index_len)
}

/// Another version and the known one, each with the uuid of another file and the nil uuid.
fn not_its_own() -> [((u8, u8), Uuid); 4] {
    let (other, nil) = (Uuid::from_u128(7), Uuid::nil());
    [((2, 0), other), ((2, 0), nil), (KNOWN, other), (KNOWN, nil)]
}

/// The block is at the end of the data file, and then at the end that the cut leaves.
#[tokio::test]
async fn an_undo_takes_a_trailer_without_the_uuid_of_the_file_for_data() {
    for (version, uuid) in not_its_own() {
        let tail = trailer_block(uuid, version).await;
        let (upper, data_len, index_len) = with_tail(Uuid::now_v7(), &tail).await;
        let index = upper.index.clone() as Arc<dyn VirtualFile>;
        let undone = undo_unfinished_seal(upper.data.clone(), Some(index), data_len, index_len);
        assert!(undone.await.unwrap());
        upper.open(vec![]).await.unwrap();
    }
}

#[tokio::test]
async fn an_undo_keeps_a_last_block_of_another_file_and_answers_no_change() {
    for (version, uuid) in not_its_own() {
        let tail = trailer_block(uuid, version).await;
        let (upper, data_len, index_len) = with_tail(Uuid::now_v7(), &tail).await;
        // The recorded length holds the block, so nothing is cut.
        let data_len = data_len + BLOCK;
        let before = fs::read(upper.data_path()).unwrap();
        let index = upper.index.clone() as Arc<dyn VirtualFile>;
        let undone = undo_unfinished_seal(upper.data.clone(), Some(index), data_len, index_len);
        assert!(!undone.await.unwrap(), "{version:?} {uuid}");
        assert!(
            fs::read(upper.data_path()).unwrap() == before,
            "{version:?} {uuid}"
        );
        upper.open(vec![]).await.unwrap();
    }
}

#[tokio::test]
async fn an_open_takes_a_trailer_without_the_uuid_of_the_file_for_data() {
    for (version, uuid) in not_its_own() {
        let tail = trailer_block(uuid, version).await;
        let (upper, _, _) = with_tail(Uuid::now_v7(), &tail).await;
        let file = upper.open(vec![]).await.unwrap();
        assert!(file.read_at(0, 4096).await.unwrap() == pattern(4096, 1));
    }
}

#[tokio::test]
async fn an_open_refuses_a_last_block_that_is_a_trailer_with_the_uuid_of_the_file() {
    for version in [KNOWN, (2, 0)] {
        let uuid = Uuid::now_v7();
        let tail = trailer_block(uuid, version).await;
        let (upper, _, _) = with_tail(uuid, &tail).await;
        let error = refused(upper.open(vec![]).await);
        if version == KNOWN {
            assert_message(&error, "Cannot open a Sealed LSMT file in RW mode.");
        } else {
            assert_refused(&error, "trailer", version);
        }
    }
}
