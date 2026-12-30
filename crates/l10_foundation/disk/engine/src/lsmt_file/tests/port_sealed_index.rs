//! The count rule and the place rule of the index of a sealed layer, each through the
//! three opens that load it. The layers are made by hand, and the tests name no item of
//! the loader.

use super::sealed::{open_file_index, open_file_ro, open_files_ro};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{FileError, FileErrorKind, Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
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
