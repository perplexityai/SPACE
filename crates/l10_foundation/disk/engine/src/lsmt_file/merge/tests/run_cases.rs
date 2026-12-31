//! Tests of the load of a run from its files and of the merge of its data.
//!
//! `write_layer` puts a sealed layer together from the parts that the file layer has: the
//! header of `rw_header`, the records of `DiskSegmentMapping::from_memory`, and the same
//! header marked as a sealed trailer. The tests of files that the seal made are in
//! `write_cases`.

use super::files::{MemFile, assert_send, block_on};
use super::write_cases::layer_of;
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{FileError, FileErrorKind, SealError};
use crate::lsmt_file::helper::{rw_header, write_header_block};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::merge::run::{MAX_RUN_LAYERS, MergedRun, RunError, load_run, merge_run_data};
use crate::lsmt_file::merge::write::write_merged_layer;
use crate::lsmt_file::types::MAX_SEALED_INDEX_MAPPINGS;
use crate::lsmt_file::types::{RwLayout, SealProof, SealedLayer};
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::SegmentMapping;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::cell::Cell;
use std::error::Error as _;
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;
use uuid::Uuid;
use zerocopy::little_endian::U64;
use zerocopy::{FromBytes, IntoBytes};

const SECTOR: usize = 512;
/// The sectors of the header block, and so the first sector of data.
const DATA_START: u64 = 8;
/// The virtual size of the layers of these tests, in sectors.
const SECTORS: u64 = 64;

/// What one layer does to a range of sectors.
#[derive(Debug, Clone, Copy)]
enum Change {
    /// Each sector of the range gets bytes of this value plus its offset.
    Data {
        offset: u64,
        length: u32,
        seed: u8,
    },
    Zero {
        offset: u64,
        length: u32,
    },
}

fn data(offset: u64, length: u32, seed: u8) -> Change {
    Change::Data {
        offset,
        length,
        seed,
    }
}

fn zero(offset: u64, length: u32) -> Change {
    Change::Zero { offset, length }
}

/// The byte that fills the sector `sector` of data with `seed`.
fn byte(seed: u8, sector: u64) -> u8 {
    seed.wrapping_add(u8::try_from(sector % 251).unwrap())
}

/// Writes a sealed layer with `changes`, which do not overlap and are in the order of their
/// offsets, into `file`.
async fn write_layer(file: &Arc<dyn VirtualFile>, virtual_sectors: u64, changes: &[Change]) {
    let header = rw_header(
        virtual_sectors * 512,
        RwLayout::LogStructured,
        Uuid::now_v7(),
        None,
        None,
    )
    .unwrap();
    write_header_block(file, &header).await.unwrap();

    let mut end = DATA_START;
    let mut records = Vec::new();
    for change in changes {
        let mapping = match *change {
            Change::Data {
                offset,
                length,
                seed,
            } => {
                let bytes: Vec<u8> = (offset..offset + u64::from(length))
                    .flat_map(|sector| [byte(seed, sector); SECTOR])
                    .collect();
                file.write_at(end * 512, &bytes).await.unwrap();
                let mapping = SegmentMapping::new(offset, length, end, false, 0);
                end += u64::from(length);
                mapping
            }
            Change::Zero { offset, length } => {
                SegmentMapping::new(offset, length, NO_PHYSICAL_OFFSET, true, 0)
            }
        };
        let record = DiskSegmentMapping::from_memory(&mapping).unwrap();
        records.extend_from_slice(record.as_bytes());
    }

    let index_offset = end * 512;
    records.resize(records.len().next_multiple_of(4096), 0xff);
    if !records.is_empty() {
        file.write_at(index_offset, &records).await.unwrap();
    }

    let mut trailer = header;
    trailer.set_trailer();
    trailer.set_sealed();
    trailer.index_offset = U64::new(index_offset);
    trailer.index_size = U64::new(u64::try_from(changes.len()).unwrap());
    let mut block = vec![0u8; 4096];
    block[..trailer.as_bytes().len()].copy_from_slice(trailer.as_bytes());
    let trailer_offset = index_offset + u64::try_from(records.len()).unwrap();
    file.write_at(trailer_offset, &block).await.unwrap();
}

fn local(path: &Path) -> Arc<dyn VirtualFile> {
    Arc::new(LocalFile::new(path).unwrap())
}

/// A sealed layer on a file of `dir` for each list of changes.
async fn layers(dir: &TempDir, of: &[Vec<Change>]) -> Vec<Arc<dyn VirtualFile>> {
    let mut files = Vec::new();
    for (place, changes) in of.iter().enumerate() {
        let file = local(&dir.path().join(format!("layer-{place}")));
        write_layer(&file, SECTORS, changes).await;
        files.push(file);
    }
    files
}

/// The bytes of the virtual disk after `of`, the oldest first, as a plain array. It does not
/// use an index.
fn expected(of: &[Vec<Change>]) -> Vec<u8> {
    let mut disk = vec![0u8; usize::try_from(SECTORS).unwrap() * SECTOR];
    for change in of.iter().flatten() {
        let (offset, length, seed) = match *change {
            Change::Data {
                offset,
                length,
                seed,
            } => (offset, length, Some(seed)),
            Change::Zero { offset, length } => (offset, length, None),
        };
        for sector in offset..offset + u64::from(length) {
            let at = usize::try_from(sector).unwrap() * SECTOR;
            disk[at..at + SECTOR].fill(seed.map_or(0, |seed| byte(seed, sector)));
        }
    }
    disk
}

/// The bytes of the virtual disk through the mappings and the new file.
async fn read_through(merged: &MergedRun, file: &Arc<dyn VirtualFile>) -> Vec<u8> {
    let mut disk = vec![0u8; usize::try_from(merged.virtual_size).unwrap()];
    for mapping in merged.mappings.iter().filter(|mapping| !mapping.zeroed) {
        let at = usize::try_from(mapping.offset()).unwrap() * SECTOR;
        let length = usize::try_from(mapping.length()).unwrap() * SECTOR;
        let read = file
            .read_at_into(mapping.moffset * 512, &mut disk[at..at + length])
            .await
            .unwrap();
        assert_eq!(read, length);
    }
    disk
}

/// Each file with the proof that its size and header give.
async fn sealed(files: &[Arc<dyn VirtualFile>]) -> Vec<SealedLayer> {
    let mut layers = Vec::with_capacity(files.len());
    for file in files {
        layers.push(layer_of(file.clone()).await);
    }
    layers
}

/// `file` with a proof of nothing, for a test in which no byte of it is read.
fn unread(file: Arc<dyn VirtualFile>) -> SealedLayer {
    let proof = SealProof::new(Uuid::now_v7(), 1).unwrap();
    SealedLayer { file, proof }
}

async fn merge_into(layers: &[SealedLayer], target: &dyn VirtualFile) -> FileError {
    merge_run_data(layers, target, DATA_START, 4096, 0, &|_, _, _| {}, |_| {})
        .await
        .unwrap_err()
}

fn run_error(error: &FileError) -> RunError {
    *error.source().unwrap().downcast_ref::<RunError>().unwrap()
}

#[tokio::test]
async fn a_run_of_fewer_than_2_files_is_refused_without_a_read() {
    for count in [0, 1] {
        let mem: Vec<Arc<MemFile>> = (0..count).map(|_| Arc::new(MemFile::empty())).collect();
        let files: Vec<SealedLayer> = mem.iter().map(|file| unread(file.clone())).collect();
        let target = MemFile::empty();
        let error = merge_into(&files, &target).await;
        assert_eq!(run_error(&error), RunError::TooFewLayers { count });
        assert_eq!(
            error.to_string(),
            format!("merge refused: a run of {count} layers, and a run has at least 2")
        );
        assert!(mem.iter().all(|file| file.reads().is_empty()));
        assert!(target.writes().is_empty());
    }
}

#[tokio::test]
async fn a_run_of_254_files_loads_and_one_more_is_refused_without_a_read() {
    assert_eq!(MAX_RUN_LAYERS, 254);
    let layer: Arc<dyn VirtualFile> = Arc::new(MemFile::empty());
    write_layer(&layer, SECTORS, &[data(0, 1, 7)]).await;
    let files = vec![layer_of(layer).await; MAX_RUN_LAYERS];
    let run = load_run(&files).await.unwrap();
    assert_eq!(run.layers.len(), MAX_RUN_LAYERS);

    let mem = Arc::new(MemFile::empty());
    let files = vec![unread(mem.clone()); 255];
    let target = MemFile::empty();
    let error = merge_into(&files, &target).await;
    assert_eq!(run_error(&error), RunError::TooManyLayers { count: 255 });
    assert_eq!(
        error.to_string(),
        "merge refused: a run of 255 layers, and a run has at most 254"
    );
    assert!(mem.reads().is_empty());
    assert!(target.writes().is_empty());
}

#[tokio::test]
async fn layers_of_unequal_virtual_sizes_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut files = layers(&dir, &[vec![data(0, 2, 1)], vec![data(2, 2, 2)]]).await;
    let other = local(&dir.path().join("other"));
    write_layer(&other, SECTORS + 8, &[data(4, 2, 3)]).await;
    files.push(other);

    let target = MemFile::empty();
    let error = merge_into(&sealed(&files).await, &target).await;
    assert_eq!(
        run_error(&error),
        RunError::VirtualSizeMismatch {
            layer: 2,
            size: (SECTORS + 8) * 512,
            first: SECTORS * 512,
        }
    );
    assert_eq!(
        error.to_string(),
        "merge refused: layer 2 of the run has a virtual size of 36864 bytes, and layer 0 has 32768"
    );
    assert!(target.writes().is_empty());
}

#[tokio::test]
async fn a_file_that_is_not_a_sealed_layer_is_refused_with_its_place() {
    let dir = tempfile::tempdir().unwrap();
    let sealed_file = layers(&dir, &[vec![data(0, 2, 1)]]).await.remove(0);

    // A writable upper: a header block and no trailer.
    let upper = local(&dir.path().join("upper"));
    let header = rw_header(
        SECTORS * 512,
        RwLayout::LogStructured,
        Uuid::now_v7(),
        None,
        None,
    )
    .unwrap();
    write_header_block(&upper, &header).await.unwrap();
    let empty = local(&dir.path().join("empty"));

    let size = SealError::FileSize {
        sealed: 1,
        found: 0,
    };
    for (file, check) in [
        (
            layer_of(upper).await,
            "trailer magic, trailer type, file type or sealedness doesn't match".to_owned(),
        ),
        (unread(empty), size.to_string()),
    ] {
        let target = MemFile::empty();
        let error = merge_into(&[layer_of(sealed_file.clone()).await, file], &target).await;
        assert_eq!(error.to_string(), format!("layer 1 of the run: {check}"));
        assert_eq!(error.source().unwrap().to_string(), check);
        assert!(target.writes().is_empty());
    }
}

/// Merges two sound layers, then the same two after `damage` changed the older one:
/// `damage` gets the bytes of its file and its trailer, and says what the trailer gives as
/// the place of the index and the count of its records. The merge is then refused with
/// `words` of the place the records are at, and nothing is written.
async fn a_damaged_older_index_is_refused(
    damage: impl FnOnce(&mut Vec<u8>, &HeaderTrailer) -> (u64, u64),
    words: impl FnOnce(u64) -> String,
) {
    let dir = TempDir::new().unwrap();
    let changes = vec![data(0, 2, 1), data(4, 2, 2), data(8, 2, 3)];
    let files = layers(&dir, &[changes.clone(), changes]).await;
    let sound: Arc<dyn VirtualFile> = Arc::new(MemFile::empty());
    write_merged_layer(&sealed(&files).await, &sound, Uuid::now_v7(), None, None)
        .await
        .unwrap();

    let path = dir.path().join("layer-0");
    let mut bytes = std::fs::read(&path).unwrap();
    let at = bytes.len() - 4096;
    let (mut trailer, _) = HeaderTrailer::read_from_prefix(&bytes[at..]).unwrap();
    let records_at = trailer.index_offset.get();
    let (index_offset, index_size) = damage(&mut bytes, &trailer);
    trailer.index_offset = U64::new(index_offset);
    trailer.index_size = U64::new(index_size);
    let at = bytes.len() - 4096;
    bytes[at..at + trailer.as_bytes().len()].copy_from_slice(trailer.as_bytes());
    std::fs::write(&path, bytes).unwrap();

    let target = Arc::new(MemFile::empty());
    let output: Arc<dyn VirtualFile> = target.clone();
    let result =
        write_merged_layer(&sealed(&files).await, &output, Uuid::now_v7(), None, None).await;

    let Err(error) = result else {
        panic!("the merge was not refused");
    };
    let expected = format!("layer 0 of the run: {}", words(records_at));
    assert!(error.to_string().contains(&expected), "{error}");
    assert!(target.writes().is_empty());
}

fn inside_the_header(at: u64) -> String {
    format!("sealed layer index starts at {at}, inside the header block")
}

/// The words for an index of 3 records at `at` in a file of `length` bytes.
fn past_the_trailer(at: u64, length: u64) -> String {
    let (end, trailer) = (at + 48, length - 4096);
    format!("sealed layer index ends at {end}, past the start of the trailer block {trailer}")
}

/// The same for a place that is `shift` bytes from the start of the trailer block.
async fn a_place_near_the_trailer_is_refused(shift: i64) {
    let place = Cell::new((0, 0));
    a_damaged_older_index_is_refused(
        |bytes, trailer| {
            let length = bytes.len() as u64;
            let at = (length - 4096).checked_add_signed(shift).unwrap();
            place.set((at, length));
            (at, trailer.index_size.get())
        },
        |_| past_the_trailer(place.get().0, place.get().1),
    )
    .await;
}

#[tokio::test]
async fn an_index_place_in_the_header_block_is_refused() {
    // The header block is zeros here, and a record of zeros is skipped.
    a_damaged_older_index_is_refused(
        |_, trailer| (2048, trailer.index_size.get()),
        |_| inside_the_header(2048),
    )
    .await;
}

#[tokio::test]
async fn an_index_place_in_the_trailer_block_is_refused() {
    a_place_near_the_trailer_is_refused(512).await;
}

#[tokio::test]
async fn an_index_place_across_the_start_of_the_trailer_block_is_refused() {
    a_place_near_the_trailer_is_refused(-16).await;
}

#[tokio::test]
async fn an_index_place_past_the_end_is_refused() {
    a_place_near_the_trailer_is_refused(8192).await;
}

#[tokio::test]
async fn an_index_at_place_0_with_no_records_is_refused() {
    a_damaged_older_index_is_refused(|_, _| (0, 0), |_| inside_the_header(0)).await;
}

#[tokio::test]
async fn an_index_with_more_records_than_the_limit_is_refused() {
    let count = MAX_SEALED_INDEX_MAPPINGS + 1;
    a_damaged_older_index_is_refused(
        |_, trailer| (trailer.index_offset.get(), count),
        |_| format!("index size overflow: sealed layer index has {count} mappings"),
    )
    .await;
}

#[tokio::test]
async fn a_cut_index_is_refused() {
    let length = Cell::new(0);
    a_damaged_older_index_is_refused(
        |bytes, trailer| {
            // One record of the three stays, and the trailer block follows it.
            let records_at = trailer.index_offset.get();
            let kept = usize::try_from(records_at).unwrap() + 16;
            bytes.drain(kept..bytes.len() - 4096);
            length.set(bytes.len() as u64);
            (records_at, trailer.index_size.get())
        },
        |at| past_the_trailer(at, length.get()),
    )
    .await;
}

#[tokio::test]
async fn the_load_gives_the_records_the_virtual_size_and_the_file_size_of_each_layer() {
    let dir = tempfile::tempdir().unwrap();
    let files = layers(&dir, &[vec![data(1, 3, 1), zero(10, 2)], vec![]]).await;
    let run = load_run(&sealed(&files).await).await.unwrap();
    assert_eq!(run.virtual_size, SECTORS * 512);
    assert_eq!(
        run.layers[0].index.mappings(),
        [
            SegmentMapping::new(1, 3, DATA_START, false, 0),
            SegmentMapping::new(10, 2, NO_PHYSICAL_OFFSET, true, 0),
        ]
    );
    assert!(run.layers[1].index.mappings().is_empty());
    for (layer, file) in run.layers.iter().zip(&files) {
        assert_eq!(layer.file_size, file.size().await.unwrap());
    }
}

#[tokio::test]
async fn a_read_through_the_merged_mappings_and_the_new_file_gives_what_the_run_gave() {
    let of = [
        vec![data(0, 16, 1), data(20, 8, 2), data(40, 4, 3)],
        vec![data(4, 4, 4), zero(22, 2), data(30, 4, 5)],
        vec![zero(0, 2), data(6, 4, 6), zero(40, 8), data(63, 1, 7)],
    ];
    let dir = tempfile::tempdir().unwrap();
    let files = layers(&dir, &of).await;
    let target = local(&dir.path().join("new"));
    let mut copied = Vec::new();
    let merged = assert_send(merge_run_data(
        &sealed(&files).await,
        target.as_ref(),
        DATA_START,
        1024,
        0,
        &|_, _, _| {},
        |chunk| copied.extend_from_slice(chunk),
    ))
    .await
    .unwrap();

    assert_eq!(merged.virtual_size, SECTORS * 512);
    assert!(read_through(&merged, &target).await == expected(&of));
    // The data starts where the caller said, and nothing else is in the file.
    let size = target.size().await.unwrap();
    assert_eq!(size, merged.data_end * 512);
    let before = target.read_at(0, 4096).await.unwrap();
    assert!(before.iter().all(|byte| *byte == 0));
    let after = target.read_at(4096, copied.len()).await.unwrap();
    assert!(after == copied);
    assert_eq!(size, 4096 + u64::try_from(copied.len()).unwrap());
}

#[test]
fn a_read_after_a_merge_of_random_layers_gives_what_the_run_gave() {
    for seed in 0..32 {
        let mut random = StdRng::seed_from_u64(seed);
        let of: Vec<Vec<Change>> = (0..random.random_range(2..6))
            .map(|_| {
                let mut changes = Vec::new();
                let mut offset = random.random_range(0..8);
                while offset < SECTORS {
                    let length = random.random_range(1..9).min(SECTORS - offset);
                    let short = u32::try_from(length).unwrap();
                    changes.push(if random.random_bool(0.25) {
                        zero(offset, short)
                    } else {
                        data(offset, short, random.random())
                    });
                    offset += length + random.random_range(0..12);
                }
                changes
            })
            .collect();
        block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let files = layers(&dir, &of).await;
            let target = local(&dir.path().join("new"));
            let merged = merge_run_data(
                &sealed(&files).await,
                target.as_ref(),
                DATA_START,
                1536,
                4096,
                &|_, _, _| {},
                |_| {},
            )
            .await
            .unwrap();
            assert!(
                read_through(&merged, &target).await == expected(&of),
                "seed {seed}"
            );
        });
    }
}

#[tokio::test]
async fn a_failed_write_of_the_new_file_keeps_the_kind_of_the_error_of_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let files = layers(&dir, &[vec![data(0, 2, 1)], vec![data(2, 2, 2)]]).await;
    let path = dir.path().join("new");
    std::fs::write(&path, b"").unwrap();
    let target = LocalFile::open_ro(&path).unwrap();
    let error = merge_into(&sealed(&files).await, &target).await;
    assert_eq!(
        error.to_string(),
        "copy of the merge: write of piece 0 at byte 4096 of the new file"
    );
    assert_eq!(
        error.kind(),
        FileErrorKind::Io(std::io::ErrorKind::PermissionDenied)
    );
}

#[tokio::test]
async fn a_plan_that_is_refused_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let files = layers(&dir, &[vec![data(0, 2, 1)], vec![data(2, 2, 2)]]).await;
    let target = MemFile::empty();
    let error = merge_run_data(
        &sealed(&files).await,
        &target,
        NO_PHYSICAL_OFFSET,
        4096,
        0,
        &|_, _, _| {},
        |_| {},
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().starts_with("plan of the merge: "),
        "{error}"
    );
    assert!(target.writes().is_empty());
}

#[tokio::test]
async fn records_past_the_virtual_size_are_not_merged() {
    let dir = tempfile::tempdir().unwrap();
    let of = [
        vec![data(62, 4, 1), data(70, 2, 2), zero(80, 4)],
        vec![zero(30, 2), zero(56, 4), data(100, 1, 3)],
    ];
    let files = layers(&dir, &of).await;
    let target = local(&dir.path().join("new"));
    let merged = merge_run_data(
        &sealed(&files).await,
        target.as_ref(),
        DATA_START,
        1024,
        0,
        &|_, _, _| {},
        |_| {},
    )
    .await
    .unwrap();

    let ranges: Vec<_> = merged
        .mappings
        .iter()
        .map(|m| (m.offset(), m.end()))
        .collect();
    assert_eq!(ranges, [(30, 32), (56, 60), (62, SECTORS)]);
    assert_eq!(merged.data_end, DATA_START + 2);
}

#[tokio::test]
async fn layers_of_no_virtual_size_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut files = Vec::new();
    for name in ["old", "new"] {
        let file = local(&dir.path().join(name));
        write_layer(&file, 0, &[data(1, 2, 1)]).await;
        files.push(file);
    }

    let target = MemFile::empty();
    let error = merge_into(&sealed(&files).await, &target).await;
    assert_eq!(
        error.to_string(),
        "merge refused: the layers of the run have no virtual size"
    );
    assert!(target.writes().is_empty());
}
