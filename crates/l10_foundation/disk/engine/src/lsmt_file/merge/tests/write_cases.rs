//! Tests of the writer of a merged layer. Every layer of a run here is made by the seal of a
//! write file, and the merged file is read with the loader of a sealed layer.

use super::files::{Fault, MemFile, assert_send};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::Result;
use crate::lsmt_file::helper::{parse_uuid_field, rw_header, verify_ht};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::merge::write::{DATA_START, end_layer, write_merged_layer};
use crate::lsmt_file::{
    self, LSMTFile, LSMTReadOnlyFile, RwLayout, SealProof, SealedLayer, open_file_rw,
    read_rw_parent_uuid,
};
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::SegmentMapping;
use std::io::Write as _;
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;
use uuid::Uuid;
use zerocopy::little_endian::U64;
use zerocopy::{FromBytes, IntoBytes};

const SECTOR: usize = 512;
const UUID: Uuid = Uuid::from_u128(0x1111_2222_3333_4444_5555_6666_7777_8888);
const PARENT: Uuid = Uuid::from_u128(0x9999_aaaa_bbbb_cccc_dddd_eeee_ffff_0001);

/// `file` with the proof that its size and header give. A caller of the library must not
/// take a proof from the file under test (see `SealProof`); a test of the merge may.
pub(super) async fn layer_of(file: Arc<dyn VirtualFile>) -> SealedLayer {
    let size = file.size().await.unwrap();
    let header = verify_ht(&file, false, size).await.unwrap();
    let uuid = parse_uuid_field(&header.uuid).unwrap();
    let proof = SealProof::new(uuid, size).unwrap();
    SealedLayer { file, proof }
}

async fn open_file_ro(file: Arc<dyn VirtualFile>) -> Result<LSMTReadOnlyFile> {
    lsmt_file::open_file_ro(layer_of(file).await).await
}

/// Each file with its proof, as [`layer_of`] gives it.
async fn layers_of(files: &[Arc<dyn VirtualFile>]) -> Vec<SealedLayer> {
    let mut layers = Vec::with_capacity(files.len());
    for file in files {
        layers.push(layer_of(file.clone()).await);
    }
    layers
}

/// The open that compares no parent: the layers of these runs name none.
async fn open_files_ro(files: &[Arc<dyn VirtualFile>]) -> Result<LSMTReadOnlyFile> {
    lsmt_file::open_files_ro_unchecked(&layers_of(files).await).await
}

/// What one write file of a run holds before its seal, in sectors.
#[derive(Default)]
struct Layer {
    /// The offset, the length and a seed of the bytes of each write.
    writes: Vec<(u64, u64, u8)>,
    /// The offset and the length of each range that is zero. These go in after the writes.
    zeros: Vec<(u64, u32)>,
}

fn layer(writes: &[(u64, u64, u8)], zeros: &[(u64, u32)]) -> Layer {
    Layer {
        writes: writes.to_vec(),
        zeros: zeros.to_vec(),
    }
}

/// The bytes of a write. Each sector differs from its neighbors, so a copy from a wrong
/// offset shows.
fn content(offset: u64, length: u64, seed: u8) -> Vec<u8> {
    (offset..offset + length)
        .flat_map(|sector| {
            let mut bytes = [seed; SECTOR];
            bytes[..8].copy_from_slice(&sector.to_le_bytes());
            bytes
        })
        .collect()
}

fn local(path: &Path) -> Arc<dyn VirtualFile> {
    // Not `LocalFile::new`, which empties a file that is there.
    Arc::new(LocalFile::open_rw(path, true).unwrap())
}

/// A write file of `virtual_size` bytes with the content of `layer`, not sealed.
///
/// A write file has no call that makes a range zero, so the zero records are appended to
/// its index file, and the file is opened again.
async fn upper(dir: &TempDir, name: &str, virtual_size: u64, layer: &Layer) -> LSMTFile {
    let data = local(&dir.path().join(name));
    let index_path = dir.path().join(format!("{name}.index"));
    let index = local(&index_path);
    let file = LSMTFile::create(data.clone(), Some(index.clone()), virtual_size, false)
        .await
        .unwrap();
    for &(offset, length, seed) in &layer.writes {
        let bytes = content(offset, length, seed);
        let written = file.write_at(offset * 512, &bytes).await.unwrap();
        assert_eq!(written, bytes.len());
    }
    if layer.zeros.is_empty() {
        return file;
    }
    file.sync().await.unwrap();
    drop(file);
    let mut records = std::fs::OpenOptions::new()
        .append(true)
        .open(&index_path)
        .unwrap();
    for &(offset, length) in &layer.zeros {
        let zero = SegmentMapping::new(offset, length, NO_PHYSICAL_OFFSET, true, 0);
        let record = DiskSegmentMapping::from_memory(&zero).unwrap();
        records.write_all(record.as_bytes()).unwrap();
    }
    open_file_rw(data, Some(index)).await.unwrap()
}

/// The sealed layer files of `layers`, the oldest first.
async fn run(dir: &TempDir, virtual_size: u64, layers: &[Layer]) -> Vec<Arc<dyn VirtualFile>> {
    let mut files = Vec::new();
    for (place, layer) in layers.iter().enumerate() {
        let name = format!("layer{place}");
        upper(dir, &name, virtual_size, layer)
            .await
            .close_seal()
            .await
            .unwrap();
        files.push(local(&dir.path().join(name)));
    }
    files
}

/// The virtual disk that `layers` make, the oldest first.
fn expected(virtual_size: u64, layers: &[Layer]) -> Vec<u8> {
    let mut disk = vec![0u8; usize::try_from(virtual_size).unwrap()];
    for layer in layers {
        for &(offset, length, seed) in &layer.writes {
            let at = usize::try_from(offset).unwrap() * SECTOR;
            let bytes = content(offset, length, seed);
            disk[at..at + bytes.len()].copy_from_slice(&bytes);
        }
        for &(offset, length) in &layer.zeros {
            let at = usize::try_from(offset).unwrap() * SECTOR;
            disk[at..at + usize::try_from(length).unwrap() * SECTOR].fill(0);
        }
    }
    disk
}

/// Merges the sealed files of `layers` and compares every block of the merged layer with a
/// read through the run and with `expected`.
async fn merge_and_compare(virtual_size: u64, layers: &[Layer]) -> (TempDir, u64) {
    let dir = tempfile::tempdir().unwrap();
    let files = run(&dir, virtual_size, layers).await;
    let target = local(&dir.path().join("merged"));
    let size = assert_send(write_merged_layer(
        &layers_of(&files).await,
        &target,
        UUID,
        Some(PARENT),
        None,
    ))
    .await
    .unwrap();
    assert_eq!(size, target.size().await.unwrap());

    let length = usize::try_from(virtual_size).unwrap();
    let through_run = open_files_ro(&files)
        .await
        .unwrap()
        .read_at(0, length)
        .await
        .unwrap();
    let merged = open_file_ro(local(&dir.path().join("merged")))
        .await
        .unwrap();
    assert_eq!(merged.size().await.unwrap(), virtual_size);
    let through_merged = merged.read_at(0, length).await.unwrap();
    assert_eq!(through_merged.len(), length);
    let want = expected(virtual_size, layers);
    for block in 0..length / SECTOR {
        let range = block * SECTOR..(block + 1) * SECTOR;
        assert!(
            through_merged[range.clone()] == through_run[range.clone()],
            "block {block} differs from the read through the run"
        );
        assert!(
            through_merged[range.clone()] == want[range],
            "block {block} differs from what was written"
        );
    }
    (dir, size)
}

#[tokio::test]
async fn a_run_of_2_sealed_layers_reads_as_the_merged_layer() {
    let layers = [
        layer(&[(0, 16, 1), (20, 8, 2), (40, 4, 3)], &[]),
        layer(&[(4, 4, 4), (30, 4, 5)], &[]),
    ];
    merge_and_compare(64 * 512, &layers).await;
}

#[tokio::test]
async fn a_zero_mapping_hides_the_bytes_of_an_older_layer_of_the_run() {
    let layers = [
        layer(&[(0, 16, 1), (20, 8, 2)], &[]),
        layer(&[(8, 2, 3)], &[(2, 4), (22, 2), (50, 2)]),
        layer(&[(3, 1, 4)], &[]),
    ];
    merge_and_compare(64 * 512, &layers).await;
}

#[tokio::test]
async fn a_mapping_longer_than_one_copy_buffer_reads_as_before() {
    // 3 MiB in one range, and the buffer of the copy is 1 MiB.
    let layers = [layer(&[(8, 6144, 1)], &[]), layer(&[(8000, 8, 2)], &[])];
    let (_dir, size) = merge_and_compare(8192 * 512, &layers).await;
    assert!(size > 3 * 1024 * 1024);
}

#[tokio::test]
async fn a_run_of_254_sealed_layers_reads_as_the_merged_layer() {
    let layers: Vec<Layer> = (0..254)
        .map(|place| {
            let seed = u8::try_from(place).unwrap();
            layer(&[(0, 1, seed), (place + 1, 2, seed)], &[])
        })
        .collect();
    merge_and_compare(256 * 512, &layers).await;
}

#[tokio::test]
async fn a_merge_of_more_records_than_one_piece_of_the_tail_keeps_all_of_them() {
    // One record more than a piece of the tail writer holds, and no two of them join.
    const RECORDS: u64 = (1 << 16) + 1;
    let every_second = |first: u64| Layer {
        writes: (first..RECORDS)
            .step_by(2)
            .map(|record| (2 * record, 1, u8::try_from(record % 251).unwrap()))
            .collect(),
        zeros: Vec::new(),
    };
    let layers = [every_second(0), every_second(1)];

    let (dir, _) = merge_and_compare(2 * RECORDS * 512, &layers).await;

    let merged = std::fs::read(dir.path().join("merged")).unwrap();
    let (trailer, _) = HeaderTrailer::read_from_prefix(&merged[merged.len() - 4096..]).unwrap();
    assert_eq!(trailer.index_size.get(), RECORDS);
}

#[tokio::test]
async fn layers_without_data_merge_into_a_layer_that_opens() {
    let (_dir, size) = merge_and_compare(64 * 512, &[layer(&[], &[]), layer(&[], &[])]).await;
    assert_eq!(size, 2 * 4096);
}

#[tokio::test]
async fn the_header_and_the_trailer_hold_the_ids_of_the_caller() {
    let dir = tempfile::tempdir().unwrap();
    let files = run(&dir, 64 * 512, &[layer(&[(0, 1, 1)], &[]), layer(&[], &[])]).await;
    let target = local(&dir.path().join("merged"));
    let size = write_merged_layer(
        &layers_of(&files).await,
        &target,
        UUID,
        Some(PARENT),
        Some(b"tag of the test"),
    )
    .await
    .unwrap();
    assert_eq!(read_rw_parent_uuid(&target).await.unwrap(), Some(PARENT));
    let header = verify_ht(&target, false, size).await.unwrap();
    let trailer = verify_ht(&target, true, size).await.unwrap();
    let text = |ht: &HeaderTrailer| {
        let id = UUID.hyphenated().to_string();
        assert_eq!(&ht.uuid[..id.len()], id.as_bytes());
        assert_eq!(&ht.user_tag[..15], b"tag of the test");
        assert_eq!(ht.virtual_size.get(), 64 * 512);
    };
    text(&header);
    text(&trailer);
    assert!(!header.is_sealed());
}

/// Calls the writer on `files` and a file in memory, and gives the message of the refusal.
async fn refused(files: &[Arc<dyn VirtualFile>], user_tag: Option<&[u8]>) -> String {
    let target = Arc::new(MemFile::empty());
    let as_file: Arc<dyn VirtualFile> = target.clone();
    let error = write_merged_layer(&layers_of(files).await, &as_file, UUID, None, user_tag)
        .await
        .unwrap_err();
    assert!(target.writes().is_empty(), "{error}");
    error.to_string()
}

#[tokio::test]
async fn a_run_that_cannot_be_merged_leaves_the_new_file_empty() {
    let dir = tempfile::tempdir().unwrap();
    let mut files = run(&dir, 64 * 512, &[layer(&[(0, 1, 1)], &[])]).await;
    let sealed = files[0].clone();

    // Not sealed.
    drop(upper(&dir, "open", 64 * 512, &layer(&[(1, 1, 2)], &[])).await);
    files.push(local(&dir.path().join("open")));
    let message = refused(&files, None).await;
    assert!(message.starts_with("layer 1 of the run: "), "{message}");

    // Another virtual size.
    let other = tempfile::tempdir().unwrap();
    files[1] = run(&other, 72 * 512, &[layer(&[], &[])]).await.remove(0);
    let message = refused(&files, None).await;
    assert!(message.contains("virtual size of 36864 bytes"), "{message}");

    // A user tag that is longer than its field.
    files[1] = sealed;
    let message = refused(&files, Some(&[7; 4096])).await;
    assert!(message.starts_with("user tag of 4096 bytes"), "{message}");
}

#[tokio::test]
async fn a_virtual_size_that_is_no_multiple_of_512_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let files = run(&dir, 1024, &[layer(&[], &[]), layer(&[], &[])]).await;
    // No write file is made with such a size, so it is set in the headers and the trailers.
    for place in 0..2 {
        let path = dir.path().join(format!("layer{place}"));
        let mut bytes = std::fs::read(&path).unwrap();
        let at = bytes.len() - 4096;
        for at in [0, at] {
            let (mut block, _) = HeaderTrailer::read_from_prefix(&bytes[at..]).unwrap();
            block.virtual_size = U64::new(1000);
            bytes[at..at + size_of::<HeaderTrailer>()].copy_from_slice(block.as_bytes());
        }
        std::fs::write(&path, bytes).unwrap();
    }
    let target = Arc::new(MemFile::empty());
    let as_file: Arc<dyn VirtualFile> = target.clone();
    let error = write_merged_layer(&layers_of(&files).await, &as_file, UUID, None, None)
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "layer 0 of the run: the virtual size 1000 is not a multiple of 512 bytes"
    );
    assert!(target.writes().is_empty());
}

#[tokio::test]
async fn a_new_file_that_holds_bytes_is_refused_and_kept() {
    let dir = tempfile::tempdir().unwrap();
    let files = run(&dir, 64 * 512, &[layer(&[], &[]), layer(&[], &[])]).await;
    let target = Arc::new(MemFile::new(vec![9; 10]));
    let as_file: Arc<dyn VirtualFile> = target.clone();
    let error = write_merged_layer(&layers_of(&files).await, &as_file, UUID, None, None)
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "the file of the merged layer holds 10 bytes, and it must be empty"
    );
    assert_eq!(target.bytes(), vec![9; 10]);
}

#[tokio::test]
async fn the_new_file_is_synced_and_a_failed_sync_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let files = run(&dir, 64 * 512, &[layer(&[(0, 1, 1)], &[]), layer(&[], &[])]).await;

    let target = Arc::new(MemFile::empty());
    let as_file: Arc<dyn VirtualFile> = target.clone();
    write_merged_layer(&layers_of(&files).await, &as_file, UUID, None, None)
        .await
        .unwrap();
    assert_eq!(target.writes_at_each_sync(), [target.writes().len()]);

    let target: Arc<dyn VirtualFile> = Arc::new(MemFile::empty().with_fault(Fault::SyncFails));
    let error = write_merged_layer(&layers_of(&files).await, &target, UUID, None, None)
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "the test file fails this sync");
}

#[tokio::test]
async fn a_file_that_does_not_open_after_the_write_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let files = run(&dir, 64 * 512, &[layer(&[(0, 1, 1)], &[]), layer(&[], &[])]).await;
    // The first read of the new file is that of the open after the sync, which fails.
    let fault = Fault::ReadFails { call: 0 };
    let target: Arc<dyn VirtualFile> = Arc::new(MemFile::empty().with_fault(fault));
    let error = write_merged_layer(&layers_of(&files).await, &target, UUID, None, None)
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "the merged layer does not open");
}

#[tokio::test]
async fn records_that_a_sealed_layer_must_not_have_are_refused_before_a_write() {
    let data = |offset, moffset| SegmentMapping::new(offset, 2, moffset, false, 0);
    let order = "record 1 of the merged layer is empty, out of order or overlaps";
    let past = "record 0 of the merged layer points outside the data that was written";
    let header = rw_header(64 * 512, RwLayout::LogStructured, UUID, None, None).unwrap();
    // The data of the file ends at this sector.
    let data_end = DATA_START + 4;
    for (records, message) in [
        (vec![data(4, DATA_START), data(0, DATA_START + 2)], order),
        (vec![data(0, DATA_START), data(1, DATA_START + 2)], order),
        (vec![data(0, DATA_START + 3)], past),
        (vec![data(0, DATA_START - 1)], past),
    ] {
        let target = Arc::new(MemFile::empty());
        let as_file: Arc<dyn VirtualFile> = target.clone();
        let error = end_layer(&as_file, &header, data_end, &records)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), message);
        assert!(target.writes().is_empty());
    }
}
