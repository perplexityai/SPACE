//! A read-only open takes a layer only with the proof of its seal, and only where the
//! header and the trailer agree with each other and with the proof. The writer of a write
//! file can put an index and a trailer into it with ordinary writes.

use super::port_readonly::{chain, file_of, sealed_bytes, uuid_field, write_layer};
use super::port_readwrite_open::{MIB, Upper, refused};
use super::port_readwrite_write::LAYOUTS;
use crate::lsmt_file::error::{FileError, ParentError, SealError};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::read_back::check_sealed_layer;
use crate::lsmt_file::{
    BoundedOpenError, LSMTFile, RwLayout, SealProof, SealedLayer, is_lsmt, open_file_index,
    open_file_ro, open_files_ro, open_files_ro_unchecked, open_files_ro_within, stack_files,
    stack_files_owned, stack_on_files_ro,
};
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer};
use crate::lsmt_index::index::SegmentMapping;
use std::sync::Arc;
use tempfile::TempDir;
use uuid::Uuid;
use zerocopy::little_endian::U64;
use zerocopy::{FromBytes, IntoBytes};

const BLOCK: usize = 4096;

/// The message of each open of `layer`: alone, as a list of one, as the upper of a list
/// over `base`, and as an index.
async fn refusals(layer: &SealedLayer, base: &SealedLayer) -> [(&'static str, FileError); 4] {
    let alone = std::slice::from_ref(layer);
    let two = [base.clone(), layer.clone()];
    [
        (
            "open_file_ro",
            refused(open_file_ro(layer.clone()).await.map(drop)),
        ),
        (
            "open_files_ro of one",
            refused(open_files_ro(alone).await.map(drop)),
        ),
        (
            "open_files_ro of two",
            refused(open_files_ro(&two).await.map(drop)),
        ),
        (
            "open_file_index",
            refused(open_file_index(layer.clone()).await.map(drop)),
        ),
    ]
}

async fn assert_each_open_refuses(layer: &SealedLayer, base: &SealedLayer, want: &SealError) {
    for (call, err) in refusals(layer, base).await {
        let text = chain(&err);
        assert!(text.contains(&want.to_string()), "{call}: {text}");
    }
}

fn proven(file: Arc<dyn VirtualFile>, uuid: Uuid, file_size: u64) -> SealedLayer {
    let proof = SealProof::new(uuid, file_size).unwrap();
    SealedLayer { file, proof }
}

fn good_base(dir: &TempDir) -> SealedLayer {
    let uuid = Uuid::now_v7();
    let file = write_layer(dir, "base", MIB, &[(0, 1)], uuid, None);
    let size = std::fs::metadata(dir.path().join("base.data"))
        .unwrap()
        .len();
    proven(file, uuid, size)
}

/// A block of an index whose one record says that the first 8 sectors are zeros, and a
/// block of a sealed trailer of a data file.
fn forged_blocks(mut trailer: HeaderTrailer, index_offset: u64) -> [Vec<u8>; 2] {
    let record = SegmentMapping::new(0, 8, 0, true, 0);
    let mut index = DiskSegmentMapping::from_memory(&record)
        .unwrap()
        .as_bytes()
        .to_vec();
    index.resize(BLOCK, 0);
    trailer.set_trailer();
    trailer.set_data_file();
    trailer.set_sealed();
    trailer.index_offset = U64::new(index_offset);
    trailer.index_size = U64::new(1);
    let mut block = trailer.as_bytes().to_vec();
    block.resize(BLOCK, 0);
    [index, block]
}

fn header_of(upper: &Upper) -> HeaderTrailer {
    let bytes = std::fs::read(upper.data_path()).unwrap();
    HeaderTrailer::read_from_prefix(&bytes).unwrap().0
}

/// Writes 78 to the first block of a new upper, and then an index and a trailer as the
/// data of two more blocks, so that the data file ends in the trailer. `copy` makes the
/// trailer from the header of the upper.
pub(super) async fn forged_upper(layout: RwLayout, copy: bool) -> (Upper, Uuid) {
    let upper = Upper::created(layout, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    let uuid = file.get_uuid(0).unwrap();
    file.write_at(0, &[78; BLOCK]).await.unwrap();

    // A sparse upper has each sector at its own place, so the last blocks of the disk are
    // the last of the file. The others append in the order of the writes.
    let block = BLOCK as u64;
    let (at, index_offset) = match layout {
        RwLayout::Sparse => (MIB - 2 * block, MIB - block),
        RwLayout::LogStructured | RwLayout::HybridLogStructured => (block, 2 * block),
    };
    let trailer = if copy {
        header_of(&upper)
    } else {
        let mut other = HeaderTrailer::new();
        other.set_uuid(&Uuid::now_v7());
        other.virtual_size = U64::new(2 * MIB);
        other
    };
    let [index, trailer] = forged_blocks(trailer, index_offset);
    file.write_at(at, &index).await.unwrap();
    file.write_at(at + block, &trailer).await.unwrap();
    let bytes = std::fs::read(upper.data_path()).unwrap();
    assert!(bytes.ends_with(&trailer), "{layout:?}");
    (upper, uuid)
}

#[tokio::test]
async fn an_index_and_a_trailer_written_with_write_at_open_no_read_only_layer() {
    for layout in LAYOUTS {
        let (upper, uuid) = forged_upper(layout, false).await;
        assert_eq!(is_lsmt(upper.data.clone()).await.unwrap(), 0, "{layout:?}");

        let dir = TempDir::new().unwrap();
        let size = upper.data.size().await.unwrap();
        let layer = proven(upper.data.clone(), uuid, size);
        let want = SealError::BlocksDiffer { field: "uuid" };
        assert_each_open_refuses(&layer, &good_base(&dir), &want).await;
        let err = refused(open_file_ro(layer).await.map(drop));
        assert_eq!(err.downcast_ref(), Some(&want), "{layout:?}");

        let file: LSMTFile = upper.open(vec![]).await.unwrap();
        assert_eq!(file.get_uuid(0).unwrap(), uuid, "{layout:?}");
        assert_eq!(file.size().await.unwrap(), MIB, "{layout:?}");
        assert_eq!(
            file.read_at(0, BLOCK).await.unwrap()[..],
            [78; BLOCK],
            "{layout:?}"
        );
    }
}

/// The writer knows the uuid of its disk and copies the header. The two blocks agree, so
/// the file has the shape of a layer; the record of the owner does not name its size.
#[tokio::test]
async fn a_trailer_that_copies_the_header_has_a_shape_and_no_proof() {
    for layout in LAYOUTS {
        let (upper, uuid) = forged_upper(layout, true).await;
        assert_eq!(is_lsmt(upper.data.clone()).await.unwrap(), 1, "{layout:?}");

        // A fixed size of an earlier seal, of another length than the forged file.
        let sealed = 3 * BLOCK as u64;
        let layer = proven(upper.data.clone(), uuid, sealed);
        let found = upper.data.size().await.unwrap();
        let dir = TempDir::new().unwrap();
        let want = SealError::FileSize { sealed, found };
        assert_each_open_refuses(&layer, &good_base(&dir), &want).await;
    }
}

#[tokio::test]
async fn a_header_and_a_trailer_that_differ_in_one_field_are_not_one_layer() {
    type Change = fn(&mut HeaderTrailer);
    let cases: [(&str, Change); 6] = [
        ("uuid", |ht| ht.uuid = uuid_field(Uuid::from_u128(7))),
        ("parent uuid", |ht| {
            ht.parent_uuid = uuid_field(Uuid::from_u128(8));
        }),
        ("virtual size", |ht| ht.virtual_size = U64::new(2 * MIB)),
        ("file type", HeaderTrailer::set_index_file),
        ("layout", HeaderTrailer::set_sparse_rw),
        ("layout", HeaderTrailer::set_hybrid_rw),
    ];
    let uuid = Uuid::now_v7();
    let good = sealed_bytes(MIB, &[], &[], uuid, Some(Uuid::now_v7()));
    let dir = TempDir::new().unwrap();
    let base = good_base(&dir);
    for (n, (field, change)) in cases.into_iter().enumerate() {
        // The file type is changed in the header: a trailer of an index file is refused
        // on its own.
        let at = if field == "file type" {
            0
        } else {
            good.len() - BLOCK
        };
        let mut bytes = good.clone();
        let (mut block, _) = HeaderTrailer::read_from_prefix(&bytes[at..]).unwrap();
        change(&mut block);
        bytes[at..at + size_of::<HeaderTrailer>()].copy_from_slice(block.as_bytes());

        let file = file_of(&dir, &format!("case{n}"), &bytes);
        assert_eq!(is_lsmt(file.clone()).await.unwrap(), 0, "{field}");
        let layer = proven(file, uuid, bytes.len() as u64);
        let want = SealError::BlocksDiffer { field };
        assert_each_open_refuses(&layer, &base, &want).await;
    }
}

#[tokio::test]
async fn a_layer_opens_with_the_proof_of_its_seal_and_no_other() {
    let dir = TempDir::new().unwrap();
    let uuid = Uuid::now_v7();
    let base = good_base(&dir);
    let bytes = sealed_bytes(MIB, &[], &[], uuid, Some(base.proof.uuid()));
    let size = bytes.len() as u64;
    let file = file_of(&dir, "layer", &bytes);

    let right = proven(file.clone(), uuid, size);
    let lower = open_files_ro(&[base.clone(), right.clone()]).await.unwrap();
    assert_eq!(lower.get_uuid(0).unwrap(), uuid);
    open_file_ro(right.clone()).await.unwrap();
    open_file_index(right).await.unwrap();

    let other = Uuid::now_v7();
    let want = SealError::OtherLayer { sealed: other };
    assert_each_open_refuses(&proven(file.clone(), other, size), &base, &want).await;
    for sealed in [size - 1, size + 1, size + BLOCK as u64] {
        let want = SealError::FileSize {
            sealed,
            found: size,
        };
        assert_each_open_refuses(&proven(file.clone(), uuid, sealed), &base, &want).await;
    }
    assert_eq!(SealProof::new(Uuid::nil(), size), Err(SealError::NilUuid));
}

#[tokio::test]
async fn a_layer_with_no_uuid_has_no_proof_that_opens_it() {
    let dir = TempDir::new().unwrap();
    let mut bytes = sealed_bytes(MIB, &[], &[], Uuid::now_v7(), None);
    let at = std::mem::offset_of!(HeaderTrailer, uuid);
    let trailer = bytes.len() - BLOCK;
    for block in [0, trailer] {
        bytes[block + at..block + at + 37].fill(0);
    }
    let size = bytes.len() as u64;
    let sealed = Uuid::now_v7();
    let layer = proven(file_of(&dir, "bare", &bytes), sealed, size);
    let want = SealError::OtherLayer { sealed };
    assert_each_open_refuses(&layer, &good_base(&dir), &want).await;
}

/// A layer of `uuid` that names `parent`, with the proof of its seal.
fn link(dir: &TempDir, name: &str, uuid: Uuid, parent: Option<Uuid>) -> SealedLayer {
    let bytes = sealed_bytes(MIB, &[], &[], uuid, parent);
    proven(file_of(dir, name, &bytes), uuid, bytes.len() as u64)
}

async fn assert_chain_refused(layers: &[SealedLayer], want: ParentError) {
    let err = refused(open_files_ro(layers).await.map(drop));
    assert_eq!(err.downcast_ref(), Some(&want));
    open_files_ro_unchecked(layers).await.unwrap();
}

#[tokio::test]
async fn open_files_ro_takes_only_layers_that_name_the_layer_under_them() {
    let dir = TempDir::new().unwrap();
    let [a, b, c] = [(); 3].map(|()| Uuid::now_v7());
    let base = link(&dir, "base", a, None);
    let mid = link(&dir, "mid", b, Some(a));
    let top = link(&dir, "top", c, Some(b));
    open_files_ro(&[base.clone(), mid.clone(), top.clone()])
        .await
        .unwrap();

    for (name, parent) in [("none", None), ("nil", Some(Uuid::nil()))] {
        let orphan = link(&dir, name, c, parent);
        assert_chain_refused(
            &[base.clone(), mid.clone(), orphan],
            ParentError::LayerNamesNoParent { layer: 2 },
        )
        .await;
    }
    // A layer is left out.
    assert_chain_refused(
        &[base.clone(), top.clone()],
        ParentError::LayerMismatch {
            layer: 1,
            declared: b,
            below: a,
        },
    )
    .await;
    // The order is wrong.
    assert_chain_refused(
        &[mid, base, top],
        ParentError::LayerNamesNoParent { layer: 1 },
    )
    .await;
}

#[tokio::test]
async fn the_checked_opens_refuse_a_chain_whose_base_is_missing() {
    let dir = TempDir::new().unwrap();
    let [a, b, c] = [(); 3].map(|()| Uuid::now_v7());
    let mid = link(&dir, "mid", b, Some(a));
    let top = link(&dir, "top", c, Some(b));
    let want = ParentError::BaseNamesParent { declared: a };
    for layers in [vec![mid.clone()], vec![mid.clone(), top.clone()]] {
        assert_chain_refused(&layers, want.clone()).await;

        let lower = open_files_ro_unchecked(&layers).await.unwrap();
        let newest = lower.get_uuid(0).unwrap();
        let upper = Upper::created_over(RwLayout::LogStructured, MIB, newest).await;
        let paths = [upper.data_path(), upper.index_path()];
        let before = paths.clone().map(|path| std::fs::read(path).unwrap());
        let file = upper.open(vec![]).await.unwrap();
        let err = refused(stack_files(file, &lower).await.map(drop));
        assert_eq!(err.downcast_ref(), Some(&want));
        assert!(paths.map(|path| std::fs::read(path).unwrap()) == before);
    }
    // A nil parent names no layer.
    let nil = link(&dir, "nil", a, Some(Uuid::nil()));
    open_files_ro(&[nil, mid, top]).await.unwrap();
}

#[tokio::test]
async fn stack_on_files_ro_checks_the_parents() {
    let dir = TempDir::new().unwrap();
    let [a, b, c] = [(); 3].map(|()| Uuid::now_v7());
    let base = link(&dir, "base", a, None);
    let mid = link(&dir, "mid", b, Some(a));
    let top = link(&dir, "top", c, Some(b));

    // The new layer does not name the newest layer of the stack.
    let lower = open_files_ro(&[base]).await.unwrap();
    let err = refused(stack_on_files_ro(&lower, top.clone()).await.map(drop));
    let want = ParentError::LayerMismatch {
        layer: 1,
        declared: b,
        below: a,
    };
    assert_eq!(err.downcast_ref(), Some(&want));
    stack_on_files_ro(&lower, mid.clone()).await.unwrap();

    // The base of the stack is missing.
    let lower = open_files_ro_unchecked(&[mid]).await.unwrap();
    let err = refused(stack_on_files_ro(&lower, top).await.map(drop));
    let want = ParentError::BaseNamesParent { declared: a };
    assert_eq!(err.downcast_ref(), Some(&want));
}

#[tokio::test]
async fn stack_files_owned_checks_the_parents() {
    let dir = TempDir::new().unwrap();
    let [a, b, other] = [(); 3].map(|()| Uuid::now_v7());
    let base = link(&dir, "base", a, None);
    let mid = link(&dir, "mid", b, Some(a));
    let whole = open_files_ro(&[base]).await.unwrap();
    let no_base = open_files_ro_unchecked(&[mid]).await.unwrap();
    for (lower, named, want) in [
        // The write file does not name the newest lower layer.
        (
            &whole,
            other,
            ParentError::Mismatch {
                declared: other,
                newest: a,
            },
        ),
        // The base of the lower layers is missing.
        (&no_base, b, ParentError::BaseNamesParent { declared: a }),
    ] {
        let upper = Upper::created_over(RwLayout::LogStructured, MIB, named).await;
        let file = upper.open(vec![]).await.unwrap();
        let err = refused(stack_files_owned(file, lower).await.map(drop));
        assert_eq!(err.downcast_ref(), Some(&want));
    }
    let upper = Upper::created_over(RwLayout::LogStructured, MIB, a).await;
    let file = upper.open(vec![]).await.unwrap();
    stack_files_owned(file, &whole).await.unwrap();
}

#[tokio::test]
async fn open_files_ro_within_checks_the_parents() {
    let dir = TempDir::new().unwrap();
    let [a, b] = [(); 2].map(|()| Uuid::now_v7());
    let mid = link(&dir, "mid", b, Some(a));
    let opened = open_files_ro_within(&[mid], MIB, u64::MAX).await;
    let Err(BoundedOpenError::File(err)) = opened else {
        panic!("a chain whose base is missing is not refused");
    };
    let want = ParentError::BaseNamesParent { declared: a };
    assert_eq!(err.downcast_ref(), Some(&want));
}

#[tokio::test]
async fn the_read_back_of_a_seal_refuses_the_nil_uuid() {
    let dir = TempDir::new().unwrap();
    let bytes = sealed_bytes(MIB, &[], &[], Uuid::nil(), None);
    let file: Arc<dyn VirtualFile> = file_of(&dir, "nil", &bytes);
    let err = refused(check_sealed_layer(&file).await);
    assert_eq!(err.downcast_ref(), Some(&SealError::NilUuid));
}

/// A record with no digest gives an empty one: the refusal says that it is missing, and a
/// digest that is there and is no digest is refused as before.
#[test]
fn a_proof_with_no_meta_sha256_is_refused_by_name() {
    let proof = SealProof::new(Uuid::from_u128(1), 8192).unwrap();
    for (hex, want) in [
        ("", SealError::NoMetaSha256),
        ("b", SealError::BadMetaSha256),
    ] {
        assert_eq!(proof.with_meta_sha256(hex).err(), Some(want), "{hex:?}");
    }
}
