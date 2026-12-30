//! The parent of a layer is one identity: the two headers of a write file must name the same
//! one, and only an empty field or the nil uuid says that a layer has none.

use super::port_readonly::{file_of, sealed_bytes, uuid_field};
use super::port_readwrite_open::{MIB, Upper, refused};
use super::port_readwrite_write::LAYOUTS;
use crate::lsmt_file::error::ParentError;
use crate::lsmt_file::{
    RwLayout, SealProof, SealedLayer, open_files_ro, open_files_ro_unchecked, stack_files,
    validate_rw_header_pair_paths,
};
use crate::lsmt_index::format::HeaderTrailer;
use std::mem::{offset_of, size_of};
use std::os::unix::fs::FileExt;
use std::path::Path;
use tempfile::TempDir;
use uuid::Uuid;

const BLOCK: usize = 4096;
const A: Uuid = Uuid::from_u128(0xa);
const B: Uuid = Uuid::from_u128(0xb);

/// Changes the one byte of the parent field of the first block of `path` in which the text
/// of [`A`] and the text of [`B`] differ, so that a file that names `A` names `B`.
fn name_b(path: &Path) {
    let at = offset_of!(HeaderTrailer, parent_uuid) + 35;
    let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    file.write_all_at(&uuid_field(B)[35..36], at as u64)
        .unwrap();
}

/// Refused by the check of the two paths and by the reopen, before there is a file to read.
async fn assert_pair_refused(change: fn(&Upper) -> std::path::PathBuf) {
    for layout in LAYOUTS {
        let upper = Upper::created_over(layout, MIB, A).await;
        let (data, index) = (upper.data_path(), upper.index_path());
        validate_rw_header_pair_paths(&data, Some(&index), MIB, layout).unwrap();
        name_b(&change(&upper));

        let by_paths = validate_rw_header_pair_paths(&data, Some(&index), MIB, layout);
        for err in [refused(by_paths), refused(upper.open(vec![]).await)] {
            assert_eq!(
                err.downcast_ref(),
                Some(&ParentError::DataIndexMismatch),
                "{layout:?}: {err}"
            );
        }
    }
}

#[tokio::test]
async fn a_data_header_that_names_another_parent_than_the_index_header_is_refused() {
    assert_pair_refused(Upper::data_path).await;
}

#[tokio::test]
async fn an_index_header_that_names_another_parent_than_the_data_header_is_refused() {
    assert_pair_refused(Upper::index_path).await;
}

/// A sealed layer of `uuid` whose two blocks hold `parent` as the bytes of the parent field.
fn layer_with_parent_field(dir: &TempDir, name: &str, uuid: Uuid, parent: [u8; 37]) -> SealedLayer {
    let mut bytes = sealed_bytes(MIB, &[], &[], uuid, None);
    let trailer = bytes.len() - BLOCK;
    for block in [0, trailer] {
        let at = block + offset_of!(HeaderTrailer, parent_uuid);
        bytes[at..at + size_of::<[u8; 37]>()].copy_from_slice(&parent);
    }
    SealedLayer {
        file: file_of(dir, name, &bytes),
        proof: SealProof::new(uuid, bytes.len() as u64).unwrap(),
    }
}

/// The data header of an open write file comes to name the layer under it, while its index
/// header still names another one.
#[tokio::test]
async fn stack_files_refuses_a_write_file_whose_headers_come_to_name_two_parents() {
    let dir = TempDir::new().unwrap();
    let under = [layer_with_parent_field(&dir, "b", B, [0; 37])];
    let lower = open_files_ro(&under).await.unwrap();
    for layout in LAYOUTS {
        let upper = Upper::created_over(layout, MIB, A).await;
        let file = upper.open(vec![]).await.unwrap();
        name_b(&upper.data_path());

        let err = refused(stack_files(file, &lower).await);
        assert_eq!(
            err.downcast_ref(),
            Some(&ParentError::DataIndexMismatch),
            "{layout:?}: {err}"
        );
    }
}

/// A uuid with its first character set to `z`.
fn text() -> [u8; 37] {
    let mut field = uuid_field(A);
    field[0] = b'z';
    field
}

fn not_utf8() -> [u8; 37] {
    let mut field = uuid_field(A);
    field[0] = 0xff;
    field
}

/// A field that starts as the empty one does and is not empty.
fn after_a_nul() -> [u8; 37] {
    let mut field = uuid_field(A);
    field[0] = 0;
    field
}

/// The nil uuid without its hyphens, which `create` does not write.
fn another_nil() -> [u8; 37] {
    let mut field = [0; 37];
    field[..32].fill(b'0');
    field
}

/// The oldest layer, alone and under its child.
fn chains_over(dir: &TempDir, parent: [u8; 37]) -> [Vec<SealedLayer>; 2] {
    let base = layer_with_parent_field(dir, "base", B, parent);
    let child = layer_with_parent_field(dir, "child", A, uuid_field(B));
    [vec![base.clone()], vec![base, child]]
}

async fn assert_open_files_ro_refuses(parent: [u8; 37]) {
    let dir = TempDir::new().unwrap();
    for layers in chains_over(&dir, parent) {
        let err = refused(open_files_ro(&layers).await);
        assert_eq!(err.downcast_ref(), Some(&ParentError::BaseParentMalformed));
        open_files_ro_unchecked(&layers).await.unwrap();
    }
}

async fn assert_stack_files_refuses(parent: [u8; 37]) {
    let dir = TempDir::new().unwrap();
    for layers in chains_over(&dir, parent) {
        let lower = open_files_ro_unchecked(&layers).await.unwrap();
        let newest = lower.get_uuid(0).unwrap();
        let upper = Upper::created_over(RwLayout::LogStructured, MIB, newest).await;
        let file = upper.open(vec![]).await.unwrap();

        let err = refused(stack_files(file, &lower).await);
        assert_eq!(err.downcast_ref(), Some(&ParentError::BaseParentMalformed));
    }
}

#[tokio::test]
async fn open_files_ro_refuses_an_oldest_layer_whose_parent_is_malformed_text() {
    assert_open_files_ro_refuses(text()).await;
}

#[tokio::test]
async fn open_files_ro_refuses_an_oldest_layer_whose_parent_is_not_utf8() {
    assert_open_files_ro_refuses(not_utf8()).await;
}

#[tokio::test]
async fn open_files_ro_refuses_an_oldest_layer_with_bytes_after_an_empty_parent() {
    assert_open_files_ro_refuses(after_a_nul()).await;
}

#[tokio::test]
async fn open_files_ro_refuses_an_oldest_layer_whose_parent_is_another_form_of_nil() {
    assert_open_files_ro_refuses(another_nil()).await;
}

#[tokio::test]
async fn stack_files_refuses_an_oldest_layer_whose_parent_is_malformed_text() {
    assert_stack_files_refuses(text()).await;
}

#[tokio::test]
async fn stack_files_refuses_an_oldest_layer_whose_parent_is_not_utf8() {
    assert_stack_files_refuses(not_utf8()).await;
}

#[tokio::test]
async fn stack_files_refuses_an_oldest_layer_with_bytes_after_an_empty_parent() {
    assert_stack_files_refuses(after_a_nul()).await;
}

#[tokio::test]
async fn stack_files_refuses_an_oldest_layer_whose_parent_is_another_form_of_nil() {
    assert_stack_files_refuses(another_nil()).await;
}
