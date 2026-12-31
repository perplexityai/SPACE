//! The count rule and the place rule of the index of a sealed layer, each through the
//! three opens that load it. The layers are made by hand, and the tests name no item of
//! the loader.

use super::sealed::{layer_of as sealed_of, layers_of};
use super::sealed::{open_file_index, open_file_ro, open_files_ro};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{FileError, FileErrorKind, Result, bail};
use crate::lsmt_file::helper::set_data_file_parent;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::read_back::check_sealed_layer;
use crate::lsmt_file::{BoundedOpenError, open_files_ro_within, stack_on_files_ro};
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer};
use crate::lsmt_index::index::SegmentMapping;
use async_trait::async_trait;
use bytes::Bytes;
use std::error::Error;
use std::sync::Arc;
use tempfile::TempDir;
use uuid::Uuid;
use zerocopy::IntoBytes;
use zerocopy::little_endian::U64;

const BLOCK: usize = 4096;
const HEADER: u64 = 4096;
/// The trailer block of a layer of four blocks starts here.
const TRAILER: u64 = 3 * HEADER;
/// A size whose index of `MANY` records lies exactly between the header block and the
/// trailer block.
const HUGE: u64 = (1 << 63) + 2 * HEADER;
const MANY: u64 = 1 << 59;

#[derive(Clone, Copy)]
enum Open {
    File,
    Files,
    Index,
}

/// The header block and the sealed trailer block of a layer whose index is at
/// `index_offset` with `index_size` records.
fn header_and_trailer(index_offset: u64, index_size: u64) -> (Vec<u8>, Vec<u8>) {
    let mut header = HeaderTrailer::new();
    header.set_header();
    header.set_data_file();
    header.virtual_size = U64::new(8192);
    header.set_uuid(&Uuid::from_u128(0x5ea1ed));

    let mut trailer = header;
    trailer.set_trailer();
    trailer.set_sealed();
    trailer.index_offset = U64::new(index_offset);
    trailer.index_size = U64::new(index_size);

    let block_of = |fields: &HeaderTrailer| {
        let mut block = fields.as_bytes().to_vec();
        block.resize(BLOCK, 0);
        block
    };
    (block_of(&header), block_of(&trailer))
}

/// A file that reports `HUGE` bytes and has only its header block and its trailer block.
struct TwoBlocks {
    header: Vec<u8>,
    trailer: Vec<u8>,
}

#[async_trait]
impl VirtualFile for TwoBlocks {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let block = if offset == 0 {
            &self.header
        } else if offset == HUGE - HEADER {
            &self.trailer
        } else {
            bail!("a read of neither the header nor the trailer");
        };
        Ok(Bytes::copy_from_slice(&block[..len.min(BLOCK)]))
    }

    async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
        bail!("no write");
    }

    async fn size(&self) -> Result<u64> {
        Ok(HUGE)
    }
}

/// The error of the refusal of `file`.
async fn refusal(open: Open, file: Arc<dyn VirtualFile>) -> FileError {
    let result = match open {
        Open::File => open_file_ro(file).await.map(drop),
        Open::Files => open_files_ro(&[file]).await.map(drop),
        Open::Index => open_file_index(file).await.map(drop),
    };
    let Err(err) = result else {
        panic!("the layer was opened");
    };
    err
}

/// Asserts the kind of the refusal, and then its message with those of the errors under it.
fn assert_refusal(open: Open, err: &FileError, message: &str) {
    assert_eq!(err.kind(), FileErrorKind::Other);
    let mut text = err.to_string();
    let mut source = err.source();
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    let expected = match open {
        Open::Files => format!("failed to load readonly layer 0 index: {message}"),
        Open::File | Open::Index => message.to_string(),
    };
    assert_eq!(text, expected);
}

async fn the_count_is_refused(open: Open) {
    let (header, trailer) = header_and_trailer(HEADER, MANY);
    let file = Arc::new(TwoBlocks { header, trailer });
    assert_refusal(
        open,
        &refusal(open, file).await,
        "index size overflow: sealed layer index has 576460752303423488 mappings, \
         more than the limit 268435456",
    );
}

/// A good layer of a header, a block of data, an index of one record and a trailer, with
/// the place of the index as its trailer gives it set to `index_offset`.
async fn the_place_is_refused(open: Open, index_offset: u64, text: &str) {
    let (mut bytes, trailer) = header_and_trailer(index_offset, 1);
    bytes.resize(2 * BLOCK, 0);
    let record = SegmentMapping::new(0, 8, 8, false, 0);
    bytes.extend_from_slice(DiskSegmentMapping::from_memory(&record).unwrap().as_bytes());
    bytes.resize(3 * BLOCK, 0);
    bytes.extend_from_slice(&trailer);
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("layer.data");
    std::fs::write(&path, bytes).unwrap();
    let file = Arc::new(LocalFile::builder().open(path).unwrap());
    assert_refusal(open, &refusal(open, file).await, text);
}

async fn an_index_at_offset_0_is_refused(open: Open) {
    let text = "sealed layer index starts at 0, inside the header block";
    the_place_is_refused(open, 0, text).await;
}

async fn an_index_at_the_trailer_block_is_refused(open: Open) {
    let text = "sealed layer index ends at 12304, past the start of the trailer block 12288";
    the_place_is_refused(open, TRAILER, text).await;
}

#[tokio::test]
async fn open_file_ro_refuses_a_count_above_the_top_that_fits_the_file() {
    the_count_is_refused(Open::File).await;
}

#[tokio::test]
async fn open_files_ro_refuses_a_count_above_the_top_that_fits_the_file() {
    the_count_is_refused(Open::Files).await;
}

#[tokio::test]
async fn open_file_index_refuses_a_count_above_the_top_that_fits_the_file() {
    the_count_is_refused(Open::Index).await;
}

#[tokio::test]
async fn open_file_ro_refuses_an_index_at_offset_0() {
    an_index_at_offset_0_is_refused(Open::File).await;
}

#[tokio::test]
async fn open_files_ro_refuses_an_index_at_offset_0() {
    an_index_at_offset_0_is_refused(Open::Files).await;
}

#[tokio::test]
async fn open_file_index_refuses_an_index_at_offset_0() {
    an_index_at_offset_0_is_refused(Open::Index).await;
}

#[tokio::test]
async fn open_file_ro_refuses_an_index_at_the_trailer_block() {
    an_index_at_the_trailer_block_is_refused(Open::File).await;
}

#[tokio::test]
async fn open_files_ro_refuses_an_index_at_the_trailer_block() {
    an_index_at_the_trailer_block_is_refused(Open::Files).await;
}

#[tokio::test]
async fn open_file_index_refuses_an_index_at_the_trailer_block() {
    an_index_at_the_trailer_block_is_refused(Open::Index).await;
}

type Record = [u8; 16];

/// A record of 16 zero bytes.
const ZEROS: Record = [0; 16];

fn record_of(mapping: SegmentMapping) -> Record {
    let mut record = ZEROS;
    record.copy_from_slice(
        DiskSegmentMapping::from_memory(&mapping)
            .unwrap()
            .as_bytes(),
    );
    record
}

/// The record number `place` of a good layer: 2 sectors of its block of data.
fn real(place: u64) -> Record {
    record_of(SegmentMapping::new(2 * place, 2, 8 + 2 * place, false, 0))
}

/// The padding record that another writer counts: the largest offset, the length 0, the
/// physical offset 0, not zeroed and the tag 0.
fn padding() -> Record {
    record_of(SegmentMapping::new((1 << 50) - 1, 0, 0, false, 0))
}

/// A layer of a block of data and an index of `records`, all counted, with 0xff up to a
/// multiple of 512 bytes and zeros up to the trailer block.
fn layer_of(dir: &TempDir, name: &str, records: &[Record]) -> Arc<LocalFile> {
    let (mut bytes, trailer) = header_and_trailer(2 * HEADER, records.len() as u64);
    bytes.resize(2 * BLOCK, 0x5a);
    bytes.extend(records.iter().flatten());
    bytes.resize(bytes.len().next_multiple_of(512), 0xff);
    bytes.resize(bytes.len().next_multiple_of(BLOCK), 0);
    bytes.extend_from_slice(&trailer);
    let path = dir.path().join(name);
    std::fs::write(&path, bytes).unwrap();
    Arc::new(LocalFile::builder().open(path).unwrap())
}

/// The three opens and the read-back refuse a layer with `records`, with `text`.
async fn the_records_are_refused(records: &[Record], text: &str) {
    let dir = TempDir::new().unwrap();
    let damaged = layer_of(&dir, "damaged", records);
    for open in [Open::File, Open::Files, Open::Index] {
        assert_refusal(open, &refusal(open, damaged.clone()).await, text);
    }
    let file: Arc<dyn VirtualFile> = damaged.clone();
    let error = check_sealed_layer(&file).await.unwrap_err();
    assert_eq!(format!("{error:#}"), text);
}

async fn a_record_of_length_0_is_refused(records: &[Record], first: usize) {
    let text =
        format!("sealed layer index record {first} has length 0 and is not a padding record");
    the_records_are_refused(records, &text).await;
}

#[tokio::test]
async fn an_index_whose_counted_records_are_all_zeros_is_refused() {
    a_record_of_length_0_is_refused(&[ZEROS, ZEROS, ZEROS], 0).await;
}

#[tokio::test]
async fn an_index_whose_first_record_is_zeros_is_refused() {
    a_record_of_length_0_is_refused(&[ZEROS, real(1), real(2)], 0).await;
}

#[tokio::test]
async fn an_index_with_a_record_of_zeros_in_the_middle_is_refused() {
    a_record_of_length_0_is_refused(&[real(0), ZEROS, real(2)], 1).await;
}

#[tokio::test]
async fn an_index_whose_last_record_is_zeros_is_refused() {
    a_record_of_length_0_is_refused(&[real(0), real(1), ZEROS], 2).await;
}

#[tokio::test]
async fn a_padding_record_with_a_tag_is_refused() {
    let tagged = record_of(SegmentMapping::new((1 << 50) - 1, 0, 0, false, 1));
    a_record_of_length_0_is_refused(&[real(0), tagged], 1).await;
}

#[tokio::test]
async fn a_padding_record_before_a_real_record_is_refused() {
    the_records_are_refused(
        &[real(0), padding(), real(1)],
        "sealed layer index record 2 comes after a padding record",
    )
    .await;
}

#[tokio::test]
async fn a_layer_of_one_record_and_255_padding_records_opens() {
    let dir = TempDir::new().unwrap();
    let mut records = vec![padding(); 256];
    records[0] = real(0);
    let layer = layer_of(&dir, "padded", &records);
    let opened = open_file_ro(layer.clone()).await.unwrap();
    assert_eq!(opened.read_at(0, 1024).await.unwrap()[..], [0x5a; 1024]);
    open_files_ro(&[layer.clone() as Arc<dyn VirtualFile>])
        .await
        .unwrap();
    assert_eq!(
        open_file_index(layer.clone())
            .await
            .unwrap()
            .mappings()
            .len(),
        1
    );
}

#[tokio::test]
async fn a_layer_of_padding_records_only_opens_as_empty() {
    let dir = TempDir::new().unwrap();
    let layer = layer_of(&dir, "padded", &vec![padding(); 256]);
    open_file_ro(layer.clone()).await.unwrap();
    assert!(open_file_index(layer).await.unwrap().mappings().is_empty());
}

/// The bounded open of a disk and a stack on open layers refuse the records that the
/// other opens refuse, with the damaged layer over a good one.
#[tokio::test]
async fn a_stack_open_refuses_the_same_records() {
    let tagged = record_of(SegmentMapping::new((1 << 50) - 1, 0, 0, false, 1));
    let zeros = "sealed layer index record 1 has length 0 and is not a padding record";
    let after = "sealed layer index record 2 comes after a padding record";
    let cases: [(&[Record], &str); 4] = [
        (&[real(0), ZEROS, real(2)], zeros),
        (
            &[real(0), real(1), ZEROS],
            "sealed layer index record 2 has length 0",
        ),
        (&[real(0), tagged], zeros),
        (&[real(0), padding(), real(1)], after),
    ];
    for (records, text) in cases {
        let dir = TempDir::new().unwrap();
        let good: Arc<dyn VirtualFile> = layer_of(&dir, "good", &[real(0)]);
        let damaged: Arc<dyn VirtualFile> = layer_of(&dir, "damaged", records);
        let lower = open_files_ro(std::slice::from_ref(&good)).await.unwrap();
        // Both opens compare the parent before they read an index.
        let parent = Some(lower.get_uuid(0).unwrap());
        set_data_file_parent(&damaged, parent, true).await.unwrap();
        let top = sealed_of(damaged.clone()).await;
        let Err(error) = stack_on_files_ro(&lower, top).await else {
            panic!("the stack on open layers was made");
        };
        assert!(error.to_string().contains(text), "{error}");
        let Err(error) =
            open_files_ro_within(&layers_of(&[good, damaged]).await, 1 << 20, 1 << 20).await
        else {
            panic!("the bounded open was made");
        };
        let BoundedOpenError::File(error) = error else {
            panic!("refused for its mappings");
        };
        let mut all = error.to_string();
        let mut source = error.source();
        while let Some(cause) = source {
            all.push_str(": ");
            all.push_str(&cause.to_string());
            source = cause.source();
        }
        assert!(
            all.contains("failed to load readonly layer 1 index") && all.contains(text),
            "{all}"
        );
    }
}
