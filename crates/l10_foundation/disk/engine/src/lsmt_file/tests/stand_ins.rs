//! A merged layer that stands in for the ids of the layers it replaces. Not in the ported
//! source.
//!
//! The unmerged stack is `base` (1), `top` (2) and `over` (3). The merged layer (10) reads
//! as `base` and `top` and stands in for 2, so `over` lies on it unchanged.

use super::port_readonly::write_layer;
use super::port_readwrite_open::{MIB, Upper, refused};
use super::port_readwrite_write::LAYOUTS;
use crate::lsmt_file::error::{FileError, ParentError, SealError, StandInError};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{
    LSMTFile, LSMTReadOnlyFile, MAX_STAND_INS, RwLayout, SealProof, SealedLayer, StandIns,
    create_file_rw, open_file_ro, open_files_ro, open_files_ro_within, read_sealed_parent_uuid,
    read_stand_ins, stack_files, stack_files_owned, stack_on_files_ro,
    stack_on_files_ro_sealed_now, stand_in_tag,
};
use crate::lsmt_index::format::HeaderTrailer;
use std::sync::Arc;
use tempfile::TempDir;
use uuid::Uuid;
use zerocopy::{FromBytes, IntoBytes};

const BLOCK: usize = 4096;
const IMAGE: usize = 4 * BLOCK;

fn id(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

fn ids(of: &[u128]) -> StandIns {
    StandIns::new(&of.iter().map(|&n| id(n)).collect::<Vec<_>>()).unwrap()
}

/// A sealed layer file `name` and the proof of it, with `tag` in its header and trailer.
fn layer(
    dir: &TempDir,
    name: &str,
    uuid: u128,
    parent: Option<u128>,
    writes: &[(u64, u8)],
    tag: Option<[u8; 256]>,
) -> SealedLayer {
    let file = write_layer(dir, name, MIB, writes, id(uuid), parent.map(id));
    let path = dir.path().join(format!("{name}.data"));
    let mut bytes = std::fs::read(&path).unwrap();
    if let Some(tag) = tag {
        for at in [0, bytes.len() - BLOCK] {
            let (mut block, _) = HeaderTrailer::read_from_prefix(&bytes[at..]).unwrap();
            block.user_tag = tag;
            bytes[at..at + size_of::<HeaderTrailer>()].copy_from_slice(block.as_bytes());
        }
        std::fs::write(&path, &bytes).unwrap();
    }
    let proof = SealProof::new(id(uuid), bytes.len() as u64).unwrap();
    SealedLayer { file, proof }
}

fn standing(mut layer: SealedLayer, stands: &[u128]) -> SealedLayer {
    layer.proof = layer.proof.with_stand_ins(ids(stands)).unwrap();
    layer
}

struct Chain {
    dir: TempDir,
    base: SealedLayer,
    top: SealedLayer,
    over: SealedLayer,
    /// The merged layer, with no stand-in in its proof.
    merged: SealedLayer,
}

impl Chain {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let base = layer(&dir, "base", 1, None, &[(0, 1), (4096, 2)], None);
        let top = layer(&dir, "top", 2, Some(1), &[(4096, 3)], None);
        let over = layer(&dir, "over", 3, Some(2), &[(8192, 4)], None);
        let tag = stand_in_tag(id(10), &ids(&[2])).unwrap();
        let merged = layer(&dir, "merged", 10, None, &[(0, 1), (4096, 3)], Some(tag));
        Self {
            dir,
            base,
            top,
            over,
            merged,
        }
    }

    fn listed(&self) -> SealedLayer {
        standing(self.merged.clone(), &[2])
    }
}

/// A write file that names `parent`, with nothing written.
async fn upper(parent: u128, layout: RwLayout) -> (Upper, LSMTFile) {
    let upper = Upper::new();
    let mut info = upper.info(layout, MIB);
    info.uuid = Uuid::now_v7();
    info.parent_uuid = Some(id(parent));
    let file = create_file_rw(info).await.unwrap();
    (upper, file)
}

async fn image(file: &dyn VirtualFile) -> Vec<u8> {
    file.read_at(0, IMAGE).await.unwrap().to_vec()
}

fn parent_error(error: &FileError) -> ParentError {
    error
        .downcast_ref::<ParentError>()
        .unwrap_or_else(|| panic!("no parent error in {error}"))
        .clone()
}

/// The one layer is opened, so the error has no layer number in front of it.
async fn open_error(layer: SealedLayer) -> FileError {
    refused(open_file_ro(layer).await.map(drop))
}

#[tokio::test]
async fn a_layer_over_a_merged_layer_opens_and_reads_as_the_unmerged_stack() {
    let chain = Chain::new();
    let unmerged = [chain.base.clone(), chain.top.clone(), chain.over.clone()];
    let want = image(&open_files_ro(&unmerged).await.unwrap()).await;
    let list = [chain.listed(), chain.over.clone()];
    assert_eq!(image(&open_files_ro(&list).await.unwrap()).await, want);
    let (within, _) = open_files_ro_within(&list, MIB, 16).await.unwrap();
    assert_eq!(image(&within).await, want);
    let merged = open_file_ro(chain.listed()).await.unwrap();
    let grown = stack_on_files_ro(&merged, chain.over.clone())
        .await
        .unwrap();
    assert_eq!(image(&grown).await, want);
    // Newest first, as `get_uuid` counts.
    assert_eq!(grown.stand_ins(0), None);
    assert_eq!(grown.stand_ins(1), Some(ids(&[2])));
    assert_eq!(grown.stand_ins(2), None);
    assert!(ids(&[2]).contains(id(2)));
    assert!(!ids(&[2]).contains(id(1)));
    assert!(!ids(&[2]).contains(Uuid::nil()));

    // The write file names `top`: over the merged layer itself, and over `over`.
    for layout in LAYOUTS {
        let below = image(&open_files_ro(&unmerged[..2]).await.unwrap()).await;
        let (_kept, file) = upper(2, layout).await;
        let file = stack_files(file, &merged).await.unwrap();
        assert_eq!(image(&file).await, below);
        let (_kept, file) = upper(2, layout).await;
        let file = stack_files_owned(file, &merged).await.unwrap();
        assert_eq!(image(&file).await, below);
        let (_kept, file) = upper(3, layout).await;
        let file = stack_files(file, &grown).await.unwrap();
        assert_eq!(image(&file).await, want);
    }
}

/// The guard: a proof that lists no stand-in accepts none, whatever the tag says.
#[tokio::test]
async fn a_merged_layer_whose_proof_lists_no_stand_in_takes_no_child() {
    let chain = Chain::new();
    let list = [chain.merged.clone(), chain.over.clone()];
    let want = ParentError::LayerMismatch {
        layer: 1,
        declared: id(2),
        below: id(10),
    };
    let error = refused(open_files_ro(&list).await.map(drop));
    assert_eq!(parent_error(&error), want);
    let merged = open_file_ro(chain.merged.clone()).await.unwrap();
    let error = refused(
        stack_on_files_ro(&merged, chain.over.clone())
            .await
            .map(drop),
    );
    assert_eq!(parent_error(&error), want);
    let (_kept, file) = upper(2, RwLayout::LogStructured).await;
    let error = refused(stack_files(file, &merged).await.map(drop));
    let want = ParentError::Mismatch {
        declared: id(2),
        newest: id(10),
    };
    assert_eq!(parent_error(&error), want);
}

#[tokio::test]
async fn a_proof_and_a_tag_that_name_other_ids_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let cases: [(&[u128], &[u128]); 6] = [
        (&[2], &[4]),
        (&[4], &[2]),
        (&[2], &[]),
        (&[2, 4], &[4, 2]),
        (&[2, 4], &[2]),
        (&[2], &[2, 4]),
    ];
    for (n, (listed, in_file)) in cases.into_iter().enumerate() {
        let tag = (!in_file.is_empty()).then(|| stand_in_tag(id(10), &ids(in_file)).unwrap());
        let merged = layer(&dir, &format!("m{n}"), 10, None, &[(0, 1)], tag);
        let error = open_error(standing(merged, listed)).await;
        let Some(StandInError::Differs {
            layer,
            listed: said,
            in_file: found,
        }) = error.downcast_ref()
        else {
            panic!("case {n}: {error}");
        };
        assert_eq!(*layer, id(10));
        assert_eq!(said, ids(listed).ids(), "case {n}");
        let want: Vec<Uuid> = in_file.iter().map(|&n| id(n)).collect();
        assert_eq!(found, &want, "case {n}");
    }
}

#[tokio::test]
async fn the_merged_file_of_another_run_is_refused_in_the_place_of_a_merged_layer() {
    let chain = Chain::new();
    let tag = stand_in_tag(id(11), &ids(&[5])).unwrap();
    let other = layer(
        &chain.dir,
        "other",
        11,
        None,
        &[(0, 1), (4096, 3)],
        Some(tag),
    );
    assert_eq!(other.proof.file_size(), chain.merged.proof.file_size());
    let swapped = SealedLayer {
        file: other.file,
        proof: chain.listed().proof,
    };
    // It has another id than the one of the proof, which is compared first.
    let error = open_error(swapped).await;
    let want = SealError::OtherLayer { sealed: id(10) };
    assert_eq!(error.downcast_ref::<SealError>(), Some(&want));
}

#[tokio::test]
async fn an_inner_layer_of_the_run_cannot_be_named_as_the_parent() {
    let chain = Chain::new();
    let child = layer(&chain.dir, "inner", 3, Some(1), &[(8192, 4)], None);
    let want = ParentError::LayerMismatch {
        layer: 1,
        declared: id(1),
        below: id(10),
    };
    let list = [chain.listed(), child.clone()];
    let error = refused(open_files_ro(&list).await.map(drop));
    assert_eq!(parent_error(&error), want);
    let merged = open_file_ro(chain.listed()).await.unwrap();
    let error = refused(stack_on_files_ro(&merged, child).await.map(drop));
    assert_eq!(parent_error(&error), want);
    let (_kept, file) = upper(1, RwLayout::LogStructured).await;
    let error = refused(stack_files_owned(file, &merged).await.map(drop));
    let want = ParentError::Mismatch {
        declared: id(1),
        newest: id(10),
    };
    assert_eq!(parent_error(&error), want);
}

/// Whether `stack` takes a write file that names its newest layer, which checks the whole
/// chain under it.
async fn takes_a_child(stack: &LSMTReadOnlyFile) {
    let upper = Upper::new();
    let mut info = upper.info(RwLayout::LogStructured, MIB);
    info.uuid = Uuid::now_v7();
    info.parent_uuid = Some(stack.get_uuid(0).unwrap());
    let file = create_file_rw(info).await.unwrap();
    stack_files(file, stack).await.unwrap();
}

#[tokio::test]
async fn the_stand_ins_stay_with_a_stack_through_every_seal() {
    let chain = Chain::new();
    let list = [chain.listed(), chain.over.clone()];
    let lower = open_files_ro(&list).await.unwrap();

    let (kept, file) = upper(3, RwLayout::LogStructured).await;
    let file = stack_files(file, &lower).await.unwrap();
    let (now, _) = file.close_seal_proven().await.unwrap();
    let sealed = stack_on_files_ro_sealed_now(&lower, now, kept.data.clone())
        .await
        .unwrap();
    takes_a_child(&sealed).await;

    let (_kept, file) = upper(3, RwLayout::LogStructured).await;
    let file = stack_files_owned(file, &lower).await.unwrap();
    let (sealed, _) = file.close_seal_onto_lowers().await.unwrap();
    takes_a_child(&sealed).await;

    let (_kept, file) = upper(3, RwLayout::LogStructured).await;
    let (sealed, _) = file.close_seal_onto(&lower, id(3)).await.unwrap();
    takes_a_child(&sealed).await;

    // A write file that names `top`, sealed onto the merged layer, then names the layer.
    let merged = open_file_ro(chain.listed()).await.unwrap();
    let (kept, file) = upper(2, RwLayout::LogStructured).await;
    let (sealed, _) = file.close_seal_onto(&merged, id(10)).await.unwrap();
    let data: Arc<dyn VirtualFile> = kept.data.clone();
    assert_eq!(read_sealed_parent_uuid(&data).await.unwrap(), Some(id(10)));
    takes_a_child(&sealed).await;
}

/// What a merge passes as `user_tag` goes into the trailer at the seal.
#[tokio::test]
async fn the_tag_of_a_new_file_is_read_from_the_trailer_of_its_seal() {
    let upper = Upper::new();
    let mut info = upper.info(RwLayout::LogStructured, MIB);
    info.uuid = Uuid::now_v7();
    let uuid = info.uuid;
    info.user_tag = Some(stand_in_tag(uuid, &ids(&[2, 4])).unwrap().to_vec());
    let file = create_file_rw(info).await.unwrap();
    file.close_seal().await.unwrap();
    let data: Arc<dyn VirtualFile> = upper.data.clone();
    assert_eq!(read_stand_ins(&data).await.unwrap(), Some(ids(&[2, 4])));
    let size = data.size().await.unwrap();
    let proof = SealProof::new(uuid, size).unwrap();
    let proof = proof.with_stand_ins(ids(&[2, 4])).unwrap();
    open_file_ro(SealedLayer { file: data, proof })
        .await
        .unwrap();
}

#[tokio::test]
async fn a_merge_of_a_merged_top_names_up_to_the_limit_of_ids() {
    let below: Vec<Uuid> = (1..MAX_STAND_INS as u128).map(|n| id(100 + n)).collect();
    let mut all = vec![id(10)];
    all.extend(&below);
    let dir = tempfile::tempdir().unwrap();
    let tag = stand_in_tag(id(12), &StandIns::new(&all).unwrap()).unwrap();
    let merged = layer(&dir, "again", 12, None, &[(0, 1)], Some(tag));
    let read = read_stand_ins(&merged.file).await.unwrap().unwrap();
    assert_eq!(read.ids(), all);
    let proof = merged.proof.with_stand_ins(read).unwrap();
    open_file_ro(SealedLayer { proof, ..merged }).await.unwrap();

    all.push(id(200));
    let error = StandIns::new(&all).unwrap_err();
    assert!(
        matches!(error, StandInError::TooMany { count: 16, .. }),
        "{error}"
    );
}

#[tokio::test]
async fn each_malformed_tag_is_refused() {
    let good = stand_in_tag(id(10), &ids(&[2, 4])).unwrap();
    assert_eq!(&good[..9], b"SPSTAND\x01\x02");
    assert_eq!(&good[16..32], id(2).as_bytes());
    let edit = |at: usize, bytes: &[u8]| {
        let mut tag = good;
        tag[at..at + bytes.len()].copy_from_slice(bytes);
        tag
    };
    let cases: [([u8; 256], &str); 11] = [
        (edit(0, b"X"), "Malformed"),
        (edit(7, &[2]), "Malformed"),
        (edit(8, &[0]), "Empty"),
        (edit(8, &[16]), "TooMany"),
        (edit(8, &[1]), "Malformed"),
        (edit(9, &[1]), "Malformed"),
        (edit(255, &[1]), "Malformed"),
        (edit(16, &[0; 16]), "NilId"),
        (edit(32, id(2).as_bytes()), "Repeated"),
        (edit(32, id(10).as_bytes()), "Repeated"),
        (edit(0, &[0; 8]), "Malformed"),
    ];
    let dir = tempfile::tempdir().unwrap();
    for (n, (tag, want)) in cases.into_iter().enumerate() {
        let merged = layer(&dir, &format!("m{n}"), 10, None, &[(0, 1)], Some(tag));
        let error = read_stand_ins(&merged.file).await.unwrap_err();
        assert!(
            format!("{error:?}").starts_with(want),
            "case {n}: {error:?}"
        );
        // Read only for a layer whose proof lists ids.
        open_file_ro(merged.clone()).await.unwrap();
        let error = open_error(standing(merged, &[2, 4])).await;
        let found = error.downcast_ref::<StandInError>().unwrap();
        assert!(
            format!("{found:?}").starts_with(want),
            "case {n}: {found:?}"
        );
    }
}

#[tokio::test]
async fn ids_that_no_layer_can_stand_in_for_are_refused() {
    let error = StandIns::new(&[]).unwrap_err();
    assert!(matches!(error, StandInError::Empty { .. }), "{error}");
    let error = StandIns::new(&[id(2), Uuid::nil()]).unwrap_err();
    assert!(matches!(error, StandInError::NilId { .. }), "{error}");
    let error = StandIns::new(&[id(2), id(2)]).unwrap_err();
    assert!(matches!(error, StandInError::Repeated { .. }), "{error}");
    let error = stand_in_tag(Uuid::nil(), &ids(&[2])).unwrap_err();
    assert!(matches!(error, StandInError::NilId { .. }), "{error}");
    let error = stand_in_tag(id(2), &ids(&[2])).unwrap_err();
    assert!(matches!(error, StandInError::Repeated { .. }), "{error}");
    let proof = SealProof::new(id(2), 1).unwrap();
    let error = proof.with_stand_ins(ids(&[4, 2])).unwrap_err();
    assert!(matches!(error, StandInError::Repeated { .. }), "{error}");
    // A second call replaces the first, and the same call twice changes nothing.
    let once = proof.with_stand_ins(ids(&[4])).unwrap();
    assert_eq!(once.with_stand_ins(ids(&[4])).unwrap(), once);
    let dir = tempfile::tempdir().unwrap();
    let short = dir.path().join("short");
    std::fs::write(&short, b"x").unwrap();
    let short: Arc<dyn VirtualFile> =
        Arc::new(crate::lsmt_file::backend::local::LocalFile::new(short).unwrap());
    let error = read_stand_ins(&short).await.unwrap_err();
    assert!(matches!(error, StandInError::Read { .. }), "{error}");
}
