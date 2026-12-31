//! Tests of the refusals and limits that the ported source does not have: what an open
//! takes from the files, what a create and a stack take, and what a write of the index may
//! leave behind. `Rigged` is a file in memory whose writes a test can
//! make fail.

use super::port_readonly::write_layer;
use super::port_readwrite_open::{BLOCK, MIB, RECORD, Upper, assert_message, refused};
use super::sealed::open_file_ro;
use crate::lsmt_file::error::{ReadBufferError, Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{
    LSMTFile, LayerInfo, RwLayout, create_file_rw, open_file_rw, stack_files_unchecked,
};
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::{ReadOnlyIndex, SegmentMapping};
use async_trait::async_trait;
use bytes::Bytes;
use std::fs;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::TempDir;
use uuid::Uuid;
use zerocopy::{FromBytes, IntoBytes};

const LOG: RwLayout = RwLayout::LogStructured;
const HYBRID: RwLayout = RwLayout::HybridLogStructured;
const SPARSE: RwLayout = RwLayout::Sparse;
/// Where a layer of one block has its one index record: after the header and the block.
const RECORD_AT: u64 = 8192;

/// A file in memory. A write after its header block writes at most `fails_after` bytes and
/// returns an error; `usize::MAX` writes all and returns no error.
struct Rigged {
    bytes: parking_lot::Mutex<Vec<u8>>,
    fails_after: AtomicUsize,
}

impl Rigged {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            bytes: parking_lot::Mutex::new(Vec::new()),
            fails_after: AtomicUsize::new(usize::MAX),
        })
    }
}

#[async_trait]
impl VirtualFile for Rigged {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let bytes = self.bytes.lock();
        let start = usize::try_from(offset).unwrap().min(bytes.len());
        let end = start.saturating_add(len).min(bytes.len());
        Ok(Bytes::copy_from_slice(&bytes[start..end]))
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        let fails_after = match offset < BLOCK {
            true => usize::MAX,
            false => self.fails_after.load(Ordering::SeqCst),
        };
        let count = data.len().min(fails_after);
        let start = usize::try_from(offset).unwrap();
        let mut bytes = self.bytes.lock();
        if bytes.len() < start + count {
            bytes.resize(start + count, 0);
        }
        bytes[start..start + count].copy_from_slice(&data[..count]);
        if fails_after != usize::MAX {
            bail!("the rigged file fails this write");
        }
        Ok(count)
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.bytes.lock().len() as u64)
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        let size = usize::try_from(size).unwrap();
        self.bytes.lock().resize(size, 0);
        Ok(())
    }

    async fn sync(&self) -> Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_failed_index_batch_stops_later_writes_and_loses_none() {
    let data = Rigged::new();
    let index = Rigged::new();
    let mut info = LayerInfo::new(data.clone(), Some(index.clone()), MIB);
    info.rw_layout = HYBRID;
    let file = create_file_rw(info).await.unwrap();
    file.write_at(4096, &block(1)).await.unwrap();

    // Blocks 0 and 2 are new: two records in one write, which lands and then fails. Block 1
    // is written in place.
    let both = usize::try_from(2 * RECORD).unwrap();
    index.fails_after.store(both, Ordering::SeqCst);
    refused(file.write_at(0, &[2; 12288]).await);
    index.fails_after.store(usize::MAX, Ordering::SeqCst);

    // One record, which would cover the first of the two that the failed write left.
    let err = refused(file.write_at(8192, &block(3)).await);
    assert_message(
        &err,
        "an earlier append to the index file failed: no write is taken until the file is \
         opened again",
    );

    drop(file);
    let file = open_file_rw(data.clone(), Some(index.clone()))
        .await
        .unwrap();
    file.write_at(8192, &block(3)).await.unwrap();
    drop(file);
    let file = open_file_rw(data, Some(index)).await.unwrap();
    for (offset, byte) in [(0, 2), (4096, 2), (8192, 3)] {
        assert_eq!(byte_at(&file, offset).await, byte);
    }
}

#[tokio::test]
async fn open_refuses_a_record_past_the_end_before_an_append_fills_it() {
    for layout in [LOG, HYBRID] {
        let upper = Upper::created(layout, MIB).await;
        // The record is on disk and the bytes that it names are not.
        upper.write_records(&[SegmentMapping::new(0, 8, 8, false, 0)]);
        let err = refused(upper.open(vec![]).await);
        assert_message(
            &err,
            "the index file has a mapping that ends past the data file: 8 sectors at sector 8 \
             of a file of 4096 bytes",
        );
    }
}

#[tokio::test]
async fn open_refuses_a_record_of_the_header_block() {
    for layout in [LOG, HYBRID] {
        let upper = Upper::created(layout, MIB).await;
        upper.write_records(&[SegmentMapping::new(0, 8, 0, false, 0)]);
        let err = refused(upper.open(vec![]).await);
        assert_message(
            &err,
            "the index file has a mapping inside the header block of the data file: 8 sectors \
             at sector 0",
        );
    }
}

/// A sparse write goes to the place of its sector, so a record of logical sector 0 at
/// physical sector 9 would read what a write of sector 1 puts there. The record is added
/// after the open, so that the stack is what reads it.
#[tokio::test]
async fn a_stack_refuses_a_sparse_record_of_the_place_of_another_sector() {
    let dir = TempDir::new().unwrap();
    let base = write_layer(&dir, "base", MIB, &[(4096, 1)], Uuid::now_v7(), None);
    let lower = open_file_ro(base).await.unwrap();
    let upper = Upper::created(SPARSE, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    upper.write_records(&[SegmentMapping::new(0, 1, 9, false, 0)]);

    assert_message(
        &refused(stack_files_unchecked(file, &lower).await.map(drop)),
        "the index file maps sector 0 of a sparse upper to sector 9 of the data file, not \
         to sector 8",
    );
}

#[tokio::test]
async fn open_takes_only_the_places_of_its_own_sectors_for_a_sparse_upper() {
    let image = MIB / 512;
    for (record, message) in [
        // A zeroed mapping that keeps a place is written in that place too.
        (
            SegmentMapping::new(0, 8, 16, true, 0),
            "the index file maps sector 0 of a sparse upper to sector 16 of the data file, \
             not to sector 8"
                .to_owned(),
        ),
        (
            SegmentMapping::new(image, 8, image + 8, false, 0),
            format!(
                "the index file has a mapping past the image of a sparse upper: 8 sectors at \
                 sector {image} of an image of {image} sectors"
            ),
        ),
        (
            SegmentMapping::new(image - 1, 2, image + 7, false, 0),
            format!(
                "the index file has a mapping past the image of a sparse upper: 2 sectors at \
                 sector {} of an image of {image} sectors",
                image - 1
            ),
        ),
    ] {
        let upper = Upper::created(SPARSE, MIB).await;
        // Room for the record that lies past the image.
        upper.set_data_len(BLOCK + MIB + BLOCK);
        upper.write_records(&[record]);
        assert_message(&refused(upper.open(vec![]).await), &message);
    }

    // The last sector of the image, and a mapping that keeps no place.
    let upper = Upper::created(SPARSE, MIB).await;
    upper.write_records(&[
        SegmentMapping::new(image - 1, 1, image + 7, false, 0),
        SegmentMapping::new(0, 8, NO_PHYSICAL_OFFSET, true, 0),
    ]);
    upper.open(vec![]).await.unwrap();
}

#[tokio::test]
async fn a_guest_block_that_looks_like_a_trailer_does_not_stop_an_open() {
    for layout in [LOG, HYBRID, SPARSE] {
        let upper = Upper::created(layout, MIB).await;
        let bytes = trailer_block(&upper.data_path());
        let file = upper.open(vec![]).await.unwrap();
        // The last block of the disk is the last append too.
        file.write_at(MIB - 4096, &bytes).await.unwrap();
        drop(file);
        let file = upper.open(vec![]).await;
        assert!(file.is_ok(), "{layout:?}: the upper does not open again");
    }
}

#[tokio::test]
async fn a_guest_block_like_a_trailer_does_not_stop_a_sparse_upper_with_no_index_file() {
    let upper = Upper::new();
    let mut info = upper.info(SPARSE, MIB);
    info.findex = None;
    create_file_rw(info).await.unwrap();
    let bytes = trailer_block(&upper.data_path());
    let file = open_file_rw(upper.data.clone(), None).await.unwrap();
    file.write_at(MIB - 4096, &bytes).await.unwrap();
    drop(file);
    let file = open_file_rw(upper.data.clone(), None).await;
    assert!(file.is_ok(), "the upper does not open again");
}

#[tokio::test]
async fn a_trailer_past_the_virtual_size_is_that_of_a_sealed_sparse_file() {
    for with_index in [true, false] {
        let upper = Upper::new();
        let mut info = upper.info(SPARSE, MIB);
        if !with_index {
            info.findex = None;
        }
        create_file_rw(info).await.unwrap();
        let trailer = trailer_block(&upper.data_path());
        let data = fs::OpenOptions::new()
            .write(true)
            .open(upper.data_path())
            .unwrap();
        let end = data.metadata().unwrap().len();
        assert_eq!(end, BLOCK + MIB);
        data.write_all_at(&trailer, end).unwrap();

        let index: Option<Arc<dyn VirtualFile>> = if with_index {
            Some(upper.index.clone())
        } else {
            None
        };
        let err = refused(open_file_rw(upper.data.clone(), index).await);
        assert_message(&err, "Cannot open a Sealed LSMT file in RW mode.");
    }
}

#[tokio::test]
async fn a_trailer_after_the_last_mapped_block_is_that_of_a_sealed_file() {
    for layout in [LOG, HYBRID] {
        let upper = Upper::created(layout, MIB).await;
        let trailer = trailer_block(&upper.data_path());
        let file = upper.open(vec![]).await.unwrap();
        file.write_at(0, &block(1)).await.unwrap();
        drop(file);
        let data = fs::OpenOptions::new()
            .write(true)
            .open(upper.data_path())
            .unwrap();
        let end = data.metadata().unwrap().len();
        data.write_all_at(&trailer, end).unwrap();

        let err = refused(upper.open(vec![]).await);
        assert_message(&err, "Cannot open a Sealed LSMT file in RW mode.");
    }
}

#[tokio::test]
async fn open_refuses_the_index_of_another_upper() {
    let one = upper_with(0, 1).await;
    let other = upper_with(8192, 2).await;
    fs::copy(other.index_path(), one.index_path()).unwrap();
    let err = refused(one.open(vec![]).await);
    assert_message(&err, "the index file has another uuid than the data file");
}

#[tokio::test]
async fn open_refuses_an_index_without_a_header() {
    let upper = upper_with(0, 1).await;
    fs::write(upper.index_path(), block(0)).unwrap();
    let err = refused(upper.open(vec![]).await);
    assert_message(&err, "the header of the index file");
}

#[tokio::test]
async fn open_refuses_a_data_header_in_the_index_file() {
    let upper = upper_with(0, 1).await;
    let mut bytes = fs::read(upper.data_path()).unwrap();
    bytes.truncate(usize::try_from(BLOCK).unwrap());
    fs::write(upper.index_path(), bytes).unwrap();
    let err = refused(upper.open(vec![]).await);
    assert_message(&err, "the index file has the header of a data file");
}

#[tokio::test]
async fn create_refuses_files_that_are_not_empty() {
    for layout in [LOG, HYBRID, SPARSE] {
        let upper = Upper::created(layout, MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        file.write_at(0, &block(1)).await.unwrap();
        drop(file);
        let before = files_of(&upper);

        // The header block and the one block written; a sparse data file holds the whole
        // disk after its header block. The index file is its header block and one record.
        let data_size = match layout {
            SPARSE => BLOCK + MIB,
            _ => BLOCK + BLOCK,
        };
        let index_size = BLOCK + 2 * RECORD;
        assert_eq!(fs::metadata(upper.data_path()).unwrap().len(), data_size);
        assert_eq!(fs::metadata(upper.index_path()).unwrap().len(), index_size);

        let err = refused(create_file_rw(upper.info(layout, MIB)).await);
        assert_message(
            &err,
            &format!("create: the data file is not empty: {data_size} bytes"),
        );
        assert!(files_of(&upper) == before, "{layout:?}: a file changed");

        fs::write(upper.data_path(), []).unwrap();
        let err = refused(create_file_rw(upper.info(layout, MIB)).await);
        assert_message(
            &err,
            &format!("create: the index file is not empty: {index_size} bytes"),
        );
        assert!(fs::read(upper.data_path()).unwrap().is_empty());
    }
}

#[tokio::test]
async fn an_upper_record_of_length_0_is_refused() {
    let upper = upper_with(0, 1).await;
    let index = fs::OpenOptions::new()
        .write(true)
        .open(upper.index_path())
        .unwrap();
    index.write_all_at(&[0; 16], BLOCK).unwrap();
    let err = refused(upper.open(vec![]).await);
    assert_message(&err, "the index has a record of length 0");
}

#[tokio::test]
async fn an_upper_zeroed_record_of_length_0_is_refused() {
    let upper = upper_with(0, 1).await;
    upper.write_records(&[SegmentMapping::new(0, 0, 0, true, 0)]);
    let err = refused(upper.open(vec![]).await);
    assert_message(&err, "the index has a record of length 0");
}

#[tokio::test]
async fn create_refuses_a_virtual_size_that_is_no_multiple_of_512() {
    const TEXT: &str = "the virtual size 4196 is not a multiple of 512 bytes";
    for layout in [LOG, HYBRID, SPARSE] {
        let upper = Upper::new();
        let err = refused(create_file_rw(upper.info(layout, 4196)).await);
        assert_message(&err, TEXT);
        assert!(
            fs::read(upper.data_path()).unwrap().is_empty(),
            "{layout:?}"
        );
        assert!(
            fs::read(upper.index_path()).unwrap().is_empty(),
            "{layout:?}"
        );
    }
    for sparse in [false, true] {
        let upper = Upper::new();
        let index: Arc<dyn VirtualFile> = upper.index.clone();
        let made = LSMTFile::create(upper.data.clone(), Some(index), 4196, sparse).await;
        assert_message(&refused(made), TEXT);
        assert!(fs::read(upper.data_path()).unwrap().is_empty(), "{sparse}");
        assert!(fs::read(upper.index_path()).unwrap().is_empty(), "{sparse}");
    }
}

#[tokio::test]
async fn a_sealed_record_of_length_0_is_refused() {
    let err = refused(read_with_record(&[0; 16]).await);
    assert!(
        format!("{err:?}").contains("has length 0 and is not a padding record"),
        "{err:?}"
    );
}

#[tokio::test]
async fn a_record_of_an_unused_place_is_skipped() {
    let unused = SegmentMapping::new((1 << 50) - 1, 0, 0, false, 0);
    let record = DiskSegmentMapping::from_memory(&unused).unwrap();
    let read = read_with_record(record.as_bytes()).await.unwrap();
    assert!(read.iter().all(|byte| *byte == 0));
}

#[tokio::test]
async fn an_open_for_writes_skips_a_record_of_an_unused_place() {
    let upper = upper_with(0, 1).await;
    let unused = SegmentMapping::new((1 << 50) - 1, 0, 0, false, 0);
    let record = DiskSegmentMapping::from_memory(&unused).unwrap();
    let index = fs::OpenOptions::new()
        .write(true)
        .open(upper.index_path())
        .unwrap();
    // After the mark of the create and the record of the write.
    index
        .write_all_at(record.as_bytes(), BLOCK + 2 * RECORD)
        .unwrap();
    let file = upper.open(vec![]).await.unwrap();
    assert_eq!(byte_at(&file, 0).await, 1);
}

#[tokio::test]
async fn the_lower_index_of_a_write_file_keeps_the_size_of_the_write_file() {
    let dir = TempDir::new().unwrap();
    let lower_file = write_layer(&dir, "lower", MIB, &[(0, 1)], Uuid::now_v7(), None);
    // The lower layers are of 1 MiB and map nothing past the 4 KiB of the write file.
    let mapped = SegmentMapping::new(0, 8, 8, false, 0);
    let lower = ReadOnlyIndex::new(vec![mapped]).unwrap().with_size(2048);
    let upper = Upper::created(LOG, 4096).await;
    let file = LSMTFile::open(
        upper.data.clone(),
        Some(upper.index.clone()),
        Some(Arc::new(lower)),
        vec![lower_file],
    )
    .await
    .unwrap();
    let kept = file.index().read().await.lower.clone().unwrap();
    let older = ReadOnlyIndex::new(vec![SegmentMapping::new(16, 8, 100, false, 0)]).unwrap();
    assert_eq!(kept.stack_onto(&older).unwrap().mappings(), [mapped]);
}

/// A length that no allocation holds is refused by name, by both kinds of file.
#[tokio::test]
async fn a_read_at_of_more_than_memory_holds_is_refused() {
    let size = 1u64 << 63;
    let len = 1usize << 63;
    let dir = TempDir::new().unwrap();
    let file = write_layer(&dir, "huge", size, &[(0, 1)], Uuid::now_v7(), None);
    let read_only = open_file_ro(file).await.unwrap();
    let upper = Upper::created(LOG, size).await;
    let written = upper.open(vec![]).await.unwrap();
    let files: [&dyn VirtualFile; 2] = [&read_only, &written];
    for file in files {
        let err = refused(file.read_at(0, len).await);
        assert_eq!(err.downcast_ref(), Some(&ReadBufferError { len }));
    }
}

#[tokio::test]
async fn a_sealed_mapping_into_the_header_is_refused() {
    refused_as_outside_the_data(0).await;
}

#[tokio::test]
async fn a_sealed_mapping_into_the_index_is_refused() {
    refused_as_outside_the_data(16).await;
}

#[tokio::test]
async fn a_sealed_mapping_into_the_trailer_is_refused() {
    refused_as_outside_the_data(24).await;
}

#[tokio::test]
async fn an_open_of_an_odd_size_changes_no_file() {
    let upper = Upper::created(LOG, MIB).await;
    upper.set_virtual_size(4196);
    // A part of a record at the end, which an open cuts off.
    let index = fs::OpenOptions::new()
        .write(true)
        .open(upper.index_path())
        .unwrap();
    index.write_all_at(&[1; 3], BLOCK).unwrap();
    let before = files_of(&upper);
    refused(upper.open(vec![]).await);
    assert!(files_of(&upper) == before, "a file changed");
}

#[tokio::test]
async fn a_refused_open_keeps_a_torn_index_tail() {
    let upper = Upper::created(LOG, MIB).await;
    upper.write_records(&[SegmentMapping::new(0, 8, 8, false, 0)]);
    let index = fs::OpenOptions::new()
        .write(true)
        .open(upper.index_path())
        .unwrap();
    index.write_all_at(&[1; 3], BLOCK + RECORD).unwrap();
    let before = files_of(&upper);
    refused(upper.open(vec![]).await);
    assert!(files_of(&upper) == before, "a file changed");
}

#[tokio::test]
async fn a_stacked_write_file_keeps_its_uuid() {
    let dir = TempDir::new().unwrap();
    let first = write_layer(&dir, "first", MIB, &[(0, 1)], Uuid::now_v7(), None);
    let first = open_file_ro(first).await.unwrap();
    let upper = Upper::created(LOG, MIB).await;
    let old = upper.open(vec![]).await.unwrap();
    let uuid = old.get_uuid(0).unwrap();

    let stacked = stack_files_unchecked(old, &first).await.unwrap();
    assert_eq!(stacked.get_uuid(1).unwrap(), uuid);
}

#[tokio::test]
async fn a_second_stack_does_not_lose_the_first_layer() {
    let dir = TempDir::new().unwrap();
    let first = write_layer(&dir, "first", MIB, &[(0, 1)], Uuid::now_v7(), None);
    let second = write_layer(&dir, "second", MIB, &[(4096, 2)], Uuid::now_v7(), None);
    let first = open_file_ro(first).await.unwrap();
    let second = open_file_ro(second).await.unwrap();
    let upper = Upper::created(LOG, MIB).await;
    let old = upper.open(vec![]).await.unwrap();
    let stacked = stack_files_unchecked(old, &first).await.unwrap();
    assert_eq!(byte_at(&stacked, 0).await, 1, "the first stack");

    let err = refused(stack_files_unchecked(stacked, &second).await);
    assert_message(&err, "stack_files: the write file has lower layers already");
}

#[tokio::test]
async fn the_largest_chunk_size_does_not_panic() {
    let data = Rigged::new();
    let index = Rigged::new();
    let mut info = LayerInfo::new(data, Some(index), MIB);
    info.rw_layout = HYBRID;
    let file = create_file_rw(info).await.unwrap();
    file.set_prealloc_chunk_size(u64::MAX);
    file.write_at(0, &block(1)).await.unwrap();
    assert_eq!(byte_at(&file, 0).await, 1);
}

fn block(byte: u8) -> Vec<u8> {
    vec![byte; 4096]
}

/// The first byte of the block of the image at `offset`, and that the block holds no other.
async fn byte_at(file: &LSMTFile, offset: u64) -> u8 {
    let bytes = file.read_at(offset, 4096).await.unwrap();
    assert_eq!(bytes.len(), 4096);
    assert!(bytes.iter().all(|byte| *byte == bytes[0]));
    bytes[0]
}

/// The bytes of the data file and of the index file.
fn files_of(upper: &Upper) -> (Vec<u8>, Vec<u8>) {
    (
        fs::read(upper.data_path()).unwrap(),
        fs::read(upper.index_path()).unwrap(),
    )
}

/// A log upper with one acknowledged block of `byte` at `offset`.
async fn upper_with(offset: u64, byte: u8) -> Upper {
    let upper = Upper::created(LOG, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    file.write_at(offset, &block(byte)).await.unwrap();
    upper
}

/// A sealed trailer made from the header of `path`, in a block of 4096 bytes.
fn trailer_block(path: &std::path::Path) -> Vec<u8> {
    let mut bytes = fs::read(path).unwrap();
    bytes.truncate(usize::try_from(BLOCK).unwrap());
    let (head, rest) = bytes.split_at_mut(size_of::<HeaderTrailer>());
    let mut trailer = HeaderTrailer::read_from_bytes(head).unwrap();
    trailer.set_trailer();
    trailer.set_sealed();
    head.copy_from_slice(trailer.as_bytes());
    rest.fill(0);
    bytes
}

/// Opens a layer of one block of 7s whose one index record is replaced by `record`, and
/// reads the block. An error of the open or of the read is the error of the call.
async fn read_with_record(record: &[u8]) -> Result<Vec<u8>> {
    let dir = TempDir::new().unwrap();
    let layer = write_layer(&dir, "layer", MIB, &[(0, 7)], Uuid::now_v7(), None);
    let good = open_file_ro(layer.clone()).await.unwrap();
    assert_eq!(good.read_at(0, 4096).await.unwrap(), block(7));

    fs::OpenOptions::new()
        .write(true)
        .open(dir.path().join("layer.data"))
        .unwrap()
        .write_all_at(record, RECORD_AT)
        .unwrap();
    let file = open_file_ro(layer).await?;
    Ok(file.read_at(0, 4096).await?.to_vec())
}

/// A record of 8 sectors with its data at sector `at` of a sealed layer is refused.
async fn refused_as_outside_the_data(at: u64) {
    let mapping = SegmentMapping::new(0, 8, at, false, 0);
    let record = DiskSegmentMapping::from_memory(&mapping).unwrap();
    let err = refused(read_with_record(record.as_bytes()).await);
    assert!(
        format!("{err:?}").contains("a mapping outside the data of the layer"),
        "{err:?}"
    );
}

/// Tests of what the read-write file asks of the files under it: a write that a file takes
/// only in part is continued or fails, and a sparse upper without an index file, which an
/// open cannot recover sector by sector, takes no lower layer.
mod under {
    use super::super::port_readwrite_open::{BLOCK, MIB, Upper, assert_message, refused};
    use crate::lsmt_file::error::Result;
    use crate::lsmt_file::io::virtual_file::VirtualFile;
    use crate::lsmt_file::{LSMTFile, LayerInfo, RwLayout, create_file_rw};
    use crate::lsmt_index::index::{ReadOnlyIndex, SegmentMapping};
    use async_trait::async_trait;
    use bytes::Bytes;
    use std::fs;
    use std::os::unix::fs::FileExt;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    const SECTOR: usize = 512;
    const NO_INDEX: &str = "a sparse upper without an index file takes no lower layer: an open takes \
                            every sector of an allocated block as written, and those would hide the \
                            lower layers";

    /// A file in memory that takes at most `limit` bytes of a write and says `extra` more
    /// than it took.
    struct Short {
        bytes: parking_lot::Mutex<Vec<u8>>,
        limit: AtomicUsize,
        extra: AtomicUsize,
    }

    impl Short {
        fn holding(bytes: Vec<u8>) -> Arc<Self> {
            Arc::new(Self {
                bytes: parking_lot::Mutex::new(bytes),
                limit: AtomicUsize::new(usize::MAX),
                extra: AtomicUsize::new(0),
            })
        }

        fn new() -> Arc<Self> {
            Self::holding(Vec::new())
        }

        fn take_at_most(&self, limit: usize) {
            self.limit.store(limit, Ordering::SeqCst);
        }
    }

    #[async_trait]
    impl VirtualFile for Short {
        async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
            let bytes = self.bytes.lock();
            let start = usize::try_from(offset).unwrap().min(bytes.len());
            let end = start.saturating_add(len).min(bytes.len());
            Ok(Bytes::copy_from_slice(&bytes[start..end]))
        }

        async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
            // A write that takes nothing must not keep the only thread of the test for good.
            tokio::task::yield_now().await;
            let count = data.len().min(self.limit.load(Ordering::SeqCst));
            let start = usize::try_from(offset).unwrap();
            let mut bytes = self.bytes.lock();
            if bytes.len() < start + count {
                bytes.resize(start + count, 0);
            }
            bytes[start..start + count].copy_from_slice(&data[..count]);
            Ok(count + self.extra.load(Ordering::SeqCst))
        }

        async fn size(&self) -> Result<u64> {
            Ok(self.bytes.lock().len() as u64)
        }

        async fn truncate(&self, size: u64) -> Result<()> {
            self.bytes.lock().resize(usize::try_from(size).unwrap(), 0);
            Ok(())
        }

        async fn sync(&self) -> Result<()> {
            Ok(())
        }
    }

    const LAYOUTS: [RwLayout; 3] = [
        RwLayout::LogStructured,
        RwLayout::HybridLogStructured,
        RwLayout::Sparse,
    ];

    async fn created(layout: RwLayout, data: &Arc<Short>, index: &Arc<Short>) -> Result<LSMTFile> {
        let mut info = LayerInfo::new(data.clone(), Some(index.clone()), MIB);
        info.rw_layout = layout;
        create_file_rw(info).await
    }

    async fn reopened(data: &Arc<Short>, index: &Arc<Short>) -> LSMTFile {
        LSMTFile::open(data.clone(), Some(index.clone()), None, vec![])
            .await
            .unwrap()
    }

    async fn bounded<T>(call: impl Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(10), call)
            .await
            .expect("the call did not end")
    }

    #[tokio::test]
    async fn a_write_that_the_files_take_in_parts_is_whole_after_a_reopen() {
        for layout in LAYOUTS {
            // Header blocks, data and records each come in parts.
            let (data, index) = (Short::new(), Short::new());
            data.take_at_most(SECTOR + 1);
            index.take_at_most(5);
            let file = created(layout, &data, &index).await.unwrap();
            let bytes = vec![7u8; 4 * SECTOR];
            assert_eq!(file.write_at(BLOCK, &bytes).await.unwrap(), bytes.len());
            assert_eq!(
                file.read_at(BLOCK, bytes.len()).await.unwrap(),
                &bytes[..],
                "{layout:?}"
            );
            drop(file);
            let file = reopened(&data, &index).await;
            assert_eq!(
                file.read_at(BLOCK, bytes.len()).await.unwrap(),
                &bytes[..],
                "{layout:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_write_that_a_file_takes_nothing_of_fails_and_is_not_published() {
        for layout in LAYOUTS {
            for (of_index, extra) in [(false, 0), (true, 0), (false, 4096), (true, 4096)] {
                let (data, index) = (Short::new(), Short::new());
                let file = created(layout, &data, &index).await.unwrap();
                let stuck = if of_index { &index } else { &data };
                // With `extra` the file takes a part and says more than it was given.
                stuck.take_at_most(if extra == 0 { 0 } else { 8 });
                stuck.extra.store(extra, Ordering::SeqCst);
                let bytes = vec![7u8; 4 * SECTOR];
                let written = bounded(file.write_at(BLOCK, &bytes)).await;
                assert!(
                    written.is_err(),
                    "{layout:?} {of_index} {extra}: {written:?}"
                );
                let read = file.read_at(BLOCK, bytes.len()).await.unwrap();
                assert_eq!(
                    read,
                    &vec![0u8; bytes.len()][..],
                    "{layout:?} {of_index} {extra}"
                );
            }
        }
    }

    #[tokio::test]
    async fn a_create_whose_header_block_is_not_taken_fails() {
        for of_index in [false, true] {
            let (data, index) = (Short::new(), Short::new());
            let stuck = if of_index { &index } else { &data };
            stuck.take_at_most(0);
            let made = bounded(created(RwLayout::LogStructured, &data, &index)).await;
            assert!(made.is_err(), "{of_index}");
        }
    }

    /// The index and the file of one lower layer whose sector `n` is filled with `n + 1`.
    fn lower() -> (Arc<ReadOnlyIndex>, Arc<Short>, Vec<u8>) {
        let image: Vec<u8> = (0..16u8).flat_map(|n| [n + 1; SECTOR]).collect();
        let mut file = vec![0u8; BLOCK as usize];
        file.extend_from_slice(&image);
        let mapping = SegmentMapping::new(0, 16, BLOCK / SECTOR as u64, false, 0);
        let index = Arc::new(ReadOnlyIndex::new(vec![mapping]).unwrap());
        (index, Short::holding(file), image)
    }

    /// A sparse upper without an index file, and the path of its data file.
    async fn sparse_without_index() -> Upper {
        let upper = Upper::new();
        let mut info = upper.info(RwLayout::Sparse, MIB);
        info.findex = None;
        create_file_rw(info).await.unwrap();
        upper
    }

    #[tokio::test]
    async fn a_sparse_upper_without_an_index_file_takes_no_lower_layer() {
        for sector in 0..8 {
            let upper = sparse_without_index().await;
            let before = fs::read(upper.data_path()).unwrap();
            let (index, lower_file, image) = lower();
            let lowers: Vec<Arc<dyn VirtualFile>> = vec![lower_file];
            let opened = LSMTFile::open(
                upper.data.clone(),
                None,
                Some(index.clone()),
                lowers.clone(),
            )
            .await;
            match opened {
                Err(err) => {
                    assert_message(&err, NO_INDEX);
                    assert!(fs::read(upper.data_path()).unwrap() == before, "{sector}");
                }
                // An open that takes the layer must keep its bytes beside the write.
                Ok(file) => {
                    let at = BLOCK + sector * SECTOR as u64;
                    file.write_at(at, &[0xEE; SECTOR]).await.unwrap();
                    drop(file);
                    let file = LSMTFile::open(upper.data.clone(), None, Some(index), lowers)
                        .await
                        .unwrap();
                    let mut want = image[BLOCK as usize..].to_vec();
                    let from = usize::try_from(sector).unwrap() * SECTOR;
                    want[from..from + SECTOR].fill(0xEE);
                    let read = file.read_at(BLOCK, want.len()).await.unwrap();
                    assert!(
                        read == want[..],
                        "sector {sector}: a neighbour lost the lower bytes"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn a_sparse_upper_without_an_index_file_takes_neither_half_of_a_lower_layer() {
        let upper = sparse_without_index().await;
        fs::OpenOptions::new()
            .write(true)
            .open(upper.data_path())
            .unwrap()
            .write_all_at(&[0xEE; SECTOR], BLOCK + BLOCK)
            .unwrap();
        let before = fs::read(upper.data_path()).unwrap();
        let (index, lower_file, _) = lower();
        let only_index = LSMTFile::open(upper.data.clone(), None, Some(index), vec![]).await;
        assert_message(&refused(only_index), NO_INDEX);
        let only_file = LSMTFile::open(upper.data.clone(), None, None, vec![lower_file]).await;
        assert_message(&refused(only_file), NO_INDEX);
        assert!(fs::read(upper.data_path()).unwrap() == before);
        LSMTFile::open(upper.data.clone(), None, None, vec![])
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn each_sector_of_an_indexed_sparse_upper_stays_alone_over_two_reopenings() {
        for sector in 0..8 {
            let upper = Upper::created(RwLayout::Sparse, MIB).await;
            let (index, lower_file, image) = lower();
            let lowers: Vec<Arc<dyn VirtualFile>> = vec![lower_file];
            let open = || {
                LSMTFile::open(
                    upper.data.clone(),
                    Some(upper.index.clone()),
                    Some(index.clone()),
                    lowers.clone(),
                )
            };
            let mut want = image[BLOCK as usize..].to_vec();
            let from = usize::try_from(sector).unwrap() * SECTOR;
            want[from..from + SECTOR].fill(0xEE);
            let file = open().await.unwrap();
            let at = BLOCK + sector * SECTOR as u64;
            file.write_at(at, &[0xEE; SECTOR]).await.unwrap();
            for reopening in 0..2 {
                drop(open().await.unwrap());
                let again = open().await.unwrap();
                let read = again.read_at(BLOCK, want.len()).await.unwrap();
                assert!(read == want[..], "sector {sector}, reopening {reopening}");
            }
        }
    }
}

/// An upper with no index record whose last block is a sealed trailer with `uuid`, or with
/// the uuid of its own header.
async fn ends_in_trailer_of(layout: RwLayout, uuid: Option<Uuid>) -> Upper {
    let upper = Upper::created(layout, MIB).await;
    let mut bytes = trailer_block(&upper.data_path());
    if let Some(uuid) = uuid {
        let (head, _) = bytes.split_at_mut(size_of::<HeaderTrailer>());
        let mut trailer = HeaderTrailer::read_from_bytes(head).unwrap();
        trailer.set_uuid(&uuid);
        head.copy_from_slice(trailer.as_bytes());
    }
    let data = fs::OpenOptions::new()
        .write(true)
        .open(upper.data_path())
        .unwrap();
    data.write_all_at(&bytes, BLOCK).unwrap();
    upper
}

#[tokio::test]
async fn a_trailer_with_another_uuid_leaves_the_write_file_open() {
    // A hybrid upper appends after its last record, a log upper at the end of the file.
    for (layout, at) in [(HYBRID, BLOCK), (LOG, 2 * BLOCK)] {
        let upper = ends_in_trailer_of(layout, Some(Uuid::from_u128(7))).await;
        let file = upper.open(vec![]).await.unwrap();
        file.write_at(0, &block(1)).await.unwrap();
        drop(file);
        let data = fs::read(upper.data_path()).unwrap();
        let at = usize::try_from(at).unwrap();
        assert_eq!(data.get(at..at + 4096), Some(&block(1)[..]), "{layout:?}");
    }
}

#[tokio::test]
async fn a_trailer_with_the_uuid_of_the_header_is_that_of_a_sealed_file() {
    for layout in [HYBRID, LOG] {
        let upper = ends_in_trailer_of(layout, None).await;
        let err = refused(upper.open(vec![]).await);
        assert_message(&err, "Cannot open a Sealed LSMT file in RW mode.");
    }
}
