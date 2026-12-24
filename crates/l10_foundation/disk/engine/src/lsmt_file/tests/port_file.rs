//! Tests of the file types and of the three helpers `validate_rw_header_pair_paths`,
//! `checkpoint_sparse_index` and `create_mappings_from_sparse`, beyond the upstream tests of
//! `carried_file.rs`. The two upstream tests of `validate_rw_header_pair_paths` and the one
//! of `checkpoint_sparse_index` make their files with functions that are not in this crate,
//! so the tests here write the header blocks themselves.

#[cfg(target_os = "linux")]
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{FileError, FileErrorKind, Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
#[cfg(target_os = "linux")]
use crate::lsmt_file::tests::probe::filesystem_type;
use crate::lsmt_file::{
    DataStat, LSMTFileType, LayerInfo, MAX_STACK_LAYERS, RwLayout, checkpoint_sparse_index,
    create_mappings_from_sparse, validate_rw_header_pair_paths,
};
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::{IndexError, Segment, SegmentMapping};
use async_trait::async_trait;
use bytes::Bytes;
use std::error::Error;
use std::fs::{self, OpenOptions};
use std::future::Future;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use tempfile::TempDir;
use uuid::Uuid;
use zerocopy::little_endian::U64;
use zerocopy::{FromBytes, IntoBytes};

const BLOCK: u64 = 4096;
const RECORD: u64 = 16;
/// The largest offset that a record holds.
const LAST_OFFSET: u64 = (1 << 50) - 1;
/// The UUID in the headers of the tests.
const UPPER_UUID: Uuid = Uuid::from_u128(0x0123_4567_89ab_cdef_fedc_ba98_7654_3210);

fn assert_message(err: &FileError, text: &str) {
    assert_eq!(err.to_string(), text);
    assert_eq!(err.kind(), FileErrorKind::Other);
    assert!(err.source().is_none());
}

// ---------------------------------------------------------------------------
// The types
// ---------------------------------------------------------------------------

/// A file that only has a size.
struct SizeOnly(u64);

#[async_trait]
impl VirtualFile for SizeOnly {
    async fn read_at(&self, _offset: u64, _len: usize) -> Result<Bytes> {
        bail!("read_at not needed");
    }

    async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
        bail!("write_at not needed");
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.0)
    }
}

#[tokio::test]
async fn layer_info_new_keeps_its_arguments_and_sets_the_defaults() {
    let data: Arc<dyn VirtualFile> = Arc::new(SizeOnly(1));
    let index: Arc<dyn VirtualFile> = Arc::new(SizeOnly(2));
    let info = LayerInfo::new(data.clone(), Some(index.clone()), 8192);
    assert!(Arc::ptr_eq(&info.fdata, &data));
    assert!(Arc::ptr_eq(info.findex.as_ref().unwrap(), &index));
    assert_eq!(info.virtual_size, 8192);
    assert_eq!(info.parent_uuid, None);
    assert_eq!(info.user_tag, None);
    assert_eq!(info.rw_layout, RwLayout::LogStructured);
    assert_eq!(info.uuid.get_version_num(), 7);

    let other = LayerInfo::new(data, None, 0);
    assert!(other.findex.is_none());
    assert_eq!(other.virtual_size, 0);
    assert_ne!(other.uuid, info.uuid);

    let copy = info.clone();
    assert_eq!(copy.uuid, info.uuid);
    assert_eq!(copy.fdata.size().await.unwrap(), 1);
}

#[test]
fn the_file_types_have_the_numbers_of_the_source() {
    assert_eq!(LSMTFileType::ReadOnly as u8, 0);
    assert_eq!(LSMTFileType::ReadWrite as u8, 1);
    assert_eq!(LSMTFileType::SparseReadWrite as u8, 2);
    assert_eq!(LSMTFileType::HybridReadWrite as u8, 3);
    assert_eq!(MAX_STACK_LAYERS, 255);
}

#[test]
fn data_stat_is_zero_by_default_and_keeps_its_field_names_in_json() {
    assert_eq!(
        DataStat::default(),
        DataStat {
            total_data_size: 0,
            valid_data_size: 0
        }
    );
    let stat = DataStat {
        total_data_size: 8192,
        valid_data_size: 4096,
    };
    let json = serde_json::to_string(&stat).unwrap();
    assert_eq!(json, r#"{"total_data_size":8192,"valid_data_size":4096}"#);
    assert_eq!(serde_json::from_str::<DataStat>(&json).unwrap(), stat);
}

// ---------------------------------------------------------------------------
// validate_rw_header_pair_paths
// ---------------------------------------------------------------------------

fn data_header(virtual_size: u64, layout: RwLayout, uuid: &Uuid) -> HeaderTrailer {
    let mut header = HeaderTrailer::new();
    header.virtual_size = U64::new(virtual_size);
    header.set_header();
    header.set_data_file();
    match layout {
        RwLayout::LogStructured => {}
        RwLayout::Sparse => header.set_sparse_rw(),
        RwLayout::HybridLogStructured => header.set_hybrid_rw(),
    }
    header.set_uuid(uuid);
    header
}

fn index_header(data: &HeaderTrailer) -> HeaderTrailer {
    let mut header = *data;
    header.set_index_file();
    header.set_unsealed_index_offset();
    header
}

/// Writes a file of `len` bytes that starts with `header`.
fn write_layer(path: &Path, header: &HeaderTrailer, len: u64) {
    fs::write(path, header.as_bytes()).unwrap();
    OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .set_len(len)
        .unwrap();
}

struct Upper {
    _dir: TempDir,
    data: PathBuf,
    index: PathBuf,
    data_header: HeaderTrailer,
}

impl Upper {
    /// A data file and an index file as a new upper of `layout` has them: the data file is
    /// one header block, and for the sparse layout the virtual size more; the index file
    /// is one header block.
    fn new(layout: RwLayout, virtual_size: u64) -> Self {
        let dir = TempDir::new().unwrap();
        let data = dir.path().join("upper.data");
        let index = dir.path().join("upper.index");
        let data_header = data_header(virtual_size, layout, &UPPER_UUID);
        let data_len = match layout {
            RwLayout::Sparse => BLOCK + virtual_size,
            RwLayout::LogStructured | RwLayout::HybridLogStructured => BLOCK,
        };
        write_layer(&data, &data_header, data_len);
        write_layer(&index, &index_header(&data_header), BLOCK);
        Self {
            _dir: dir,
            data,
            index,
            data_header,
        }
    }

    fn check(&self, virtual_size: u64, layout: RwLayout) -> Result<()> {
        validate_rw_header_pair_paths(&self.data, Some(&self.index), virtual_size, layout)
    }

    fn refusal(&self, layout: RwLayout) -> String {
        let err = self.check(8192, layout).unwrap_err();
        assert_eq!(err.kind(), FileErrorKind::Other);
        assert!(err.source().is_none());
        err.to_string()
    }
}

#[test]
fn validate_takes_each_layout_as_a_new_upper_has_it() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let upper = Upper::new(layout, 8192);
        upper.check(8192, layout).unwrap();
    }

    let sparse = Upper::new(RwLayout::Sparse, 8192);
    sparse.check(8192, RwLayout::Sparse).unwrap();
    validate_rw_header_pair_paths(&sparse.data, None, 8192, RwLayout::Sparse).unwrap();
}

/// Data after the header block in whole sectors and whole records after the header block of
/// the index are taken.
#[test]
fn validate_takes_an_upper_with_data_and_records() {
    let upper = Upper::new(RwLayout::LogStructured, 8192);
    write_layer(&upper.data, &upper.data_header, BLOCK + 512);
    write_layer(
        &upper.index,
        &index_header(&upper.data_header),
        BLOCK + 3 * RECORD,
    );
    upper.check(8192, RwLayout::LogStructured).unwrap();
}

#[test]
fn validate_names_the_file_that_it_cannot_open_and_keeps_the_os_error() {
    let upper = Upper::new(RwLayout::LogStructured, 8192);
    fs::remove_file(&upper.index).unwrap();
    let err = upper.check(8192, RwLayout::LogStructured).unwrap_err();
    assert_eq!(
        err.to_string(),
        format!("open RW layer {}", upper.index.display())
    );
    assert_eq!(err.kind(), FileErrorKind::Os(libc::ENOENT));
    assert!(err.source().is_some());

    fs::remove_file(&upper.data).unwrap();
    let err = upper.check(8192, RwLayout::LogStructured).unwrap_err();
    assert_eq!(
        err.to_string(),
        format!("open RW layer {}", upper.data.display())
    );
    assert_eq!(err.kind(), FileErrorKind::Os(libc::ENOENT));
    assert!(err.source().is_some());
}

#[test]
fn validate_refuses_a_file_without_a_whole_header_block() {
    let upper = Upper::new(RwLayout::LogStructured, 8192);
    write_layer(&upper.data, &upper.data_header, BLOCK - 1);
    assert_eq!(
        upper.refusal(RwLayout::LogStructured),
        format!(
            "RW layer is shorter than its header block: {}",
            upper.data.display()
        )
    );

    let upper = Upper::new(RwLayout::LogStructured, 8192);
    write_layer(&upper.index, &index_header(&upper.data_header), BLOCK - 1);
    assert_eq!(
        upper.refusal(RwLayout::LogStructured),
        format!(
            "RW layer is shorter than its header block: {}",
            upper.index.display()
        )
    );
}

#[test]
fn validate_refuses_a_header_that_is_not_an_unsealed_header_of_this_format() {
    let upper = Upper::new(RwLayout::LogStructured, 8192);
    fs::write(&upper.data, vec![0_u8; 4096]).unwrap();
    assert_eq!(
        upper.refusal(RwLayout::LogStructured),
        format!("invalid RW header magic: {}", upper.data.display())
    );

    let mut trailer = upper.data_header;
    trailer.set_trailer();
    write_layer(&upper.data, &trailer, BLOCK);
    assert_eq!(
        upper.refusal(RwLayout::LogStructured),
        format!("expected unsealed RW header: {}", upper.data.display())
    );

    let mut sealed = upper.data_header;
    sealed.set_sealed();
    write_layer(&upper.data, &sealed, BLOCK);
    assert_eq!(
        upper.refusal(RwLayout::LogStructured),
        format!("expected unsealed RW header: {}", upper.data.display())
    );

    write_layer(&upper.data, &upper.data_header, BLOCK);
    let mut sealed = index_header(&upper.data_header);
    sealed.set_sealed();
    write_layer(&upper.index, &sealed, BLOCK);
    assert_eq!(
        upper.refusal(RwLayout::LogStructured),
        format!("expected unsealed RW header: {}", upper.index.display())
    );
}

#[test]
fn validate_refuses_another_virtual_size_in_either_file() {
    let upper = Upper::new(RwLayout::LogStructured, 8192);
    let err = upper.check(4096, RwLayout::LogStructured).unwrap_err();
    assert_message(
        &err,
        &format!(
            "RW virtual size mismatch in {}: expected 4096, got 8192",
            upper.data.display()
        ),
    );

    let mut header = index_header(&upper.data_header);
    header.virtual_size = U64::new(16384);
    write_layer(&upper.index, &header, BLOCK);
    assert_eq!(
        upper.refusal(RwLayout::LogStructured),
        format!(
            "RW virtual size mismatch in {}: expected 8192, got 16384",
            upper.index.display()
        )
    );
}

#[test]
fn validate_refuses_a_data_file_with_the_wrong_type_or_layout() {
    let upper = Upper::new(RwLayout::LogStructured, 8192);
    write_layer(&upper.data, &index_header(&upper.data_header), BLOCK);
    assert_eq!(
        upper.refusal(RwLayout::LogStructured),
        format!(
            "RW data header has index-file type: {}",
            upper.data.display()
        )
    );

    let mut both = upper.data_header;
    both.set_sparse_rw();
    both.set_hybrid_rw();
    write_layer(&upper.data, &both, BLOCK);
    assert_eq!(
        upper.refusal(RwLayout::LogStructured),
        "RW data header has both sparse and hybrid flags"
    );

    write_layer(&upper.data, &upper.data_header, BLOCK);
    assert_eq!(
        upper.refusal(RwLayout::HybridLogStructured),
        "RW layout mismatch: expected HybridLogStructured, got LogStructured"
    );
    assert_eq!(
        upper.refusal(RwLayout::Sparse),
        "RW layout mismatch: expected Sparse, got LogStructured"
    );

    let hybrid = Upper::new(RwLayout::HybridLogStructured, 8192);
    assert_eq!(
        hybrid.refusal(RwLayout::LogStructured),
        "RW layout mismatch: expected LogStructured, got HybridLogStructured"
    );
    let sparse = Upper::new(RwLayout::Sparse, 8192);
    assert_eq!(
        sparse.refusal(RwLayout::LogStructured),
        "RW layout mismatch: expected LogStructured, got Sparse"
    );
}

/// A sparse data file is the header block and the whole virtual size, no more and no less,
/// also by one byte, with an index file and without one.
#[test]
fn validate_refuses_a_sparse_data_file_of_another_size() {
    let upper = Upper::new(RwLayout::Sparse, 8192);
    for len in [
        BLOCK,
        BLOCK + 8192 - 512,
        BLOCK + 8192 - 1,
        BLOCK + 8192 + 1,
        BLOCK + 8192 + 512,
    ] {
        write_layer(&upper.data, &upper.data_header, len);
        let text = format!("sparse RW data size mismatch: expected 12288, got {len}");
        assert_eq!(upper.refusal(RwLayout::Sparse), text);
        let err =
            validate_rw_header_pair_paths(&upper.data, None, 8192, RwLayout::Sparse).unwrap_err();
        assert_message(&err, &text);
    }
}

/// Not in the ported source, whose plain sum panics when overflow checks are on and wraps
/// when they are off: a virtual size whose data file would end past `u64::MAX` is an error.
#[test]
fn validate_refuses_a_sparse_virtual_size_whose_data_size_is_past_u64() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("upper.data");
    for virtual_size in [u64::MAX, u64::MAX - BLOCK + 1] {
        let header = data_header(virtual_size, RwLayout::Sparse, &UPPER_UUID);
        write_layer(&path, &header, BLOCK);
        let err =
            validate_rw_header_pair_paths(&path, None, virtual_size, RwLayout::Sparse).unwrap_err();
        assert_message(&err, "RW virtual size overflow");
    }

    // The largest sum that fits is compared with the size of the file.
    let virtual_size = u64::MAX - BLOCK;
    let header = data_header(virtual_size, RwLayout::Sparse, &UPPER_UUID);
    write_layer(&path, &header, BLOCK);
    let err =
        validate_rw_header_pair_paths(&path, None, virtual_size, RwLayout::Sparse).unwrap_err();
    assert_message(
        &err,
        "sparse RW data size mismatch: expected 18446744073709551615, got 4096",
    );
}

#[test]
fn validate_refuses_a_log_structured_upper_without_an_index_path() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let upper = Upper::new(layout, 8192);
        let err = validate_rw_header_pair_paths(&upper.data, None, 8192, layout).unwrap_err();
        assert_message(&err, "log-structured RW layer requires an index file");
    }
}

#[test]
fn validate_refuses_an_index_header_that_does_not_belong_to_the_data_file() {
    let upper = Upper::new(RwLayout::LogStructured, 8192);
    write_layer(&upper.index, &upper.data_header, BLOCK);
    assert_eq!(
        upper.refusal(RwLayout::LogStructured),
        format!(
            "RW index header has data-file type: {}",
            upper.index.display()
        )
    );

    let other = data_header(8192, RwLayout::LogStructured, &Uuid::from_u128(2));
    write_layer(&upper.index, &index_header(&other), BLOCK);
    assert_eq!(
        upper.refusal(RwLayout::LogStructured),
        "RW data/index UUID mismatch"
    );

    let mut header = index_header(&upper.data_header);
    header.index_offset = U64::new(0);
    write_layer(&upper.index, &header, BLOCK);
    assert_eq!(
        upper.refusal(RwLayout::LogStructured),
        "RW index header has invalid unsealed index offset: 0"
    );
    header.index_offset = U64::new(BLOCK + RECORD);
    write_layer(&upper.index, &header, BLOCK + RECORD);
    assert_eq!(
        upper.refusal(RwLayout::LogStructured),
        "RW index header has invalid unsealed index offset: 4112"
    );

    let mut header = index_header(&upper.data_header);
    header.set_hybrid_rw();
    write_layer(&upper.index, &header, BLOCK);
    assert_eq!(
        upper.refusal(RwLayout::LogStructured),
        "RW data/index hybrid flag mismatch"
    );

    let hybrid = Upper::new(RwLayout::HybridLogStructured, 8192);
    let plain = data_header(8192, RwLayout::LogStructured, &Uuid::nil());
    let mut header = index_header(&plain);
    header.uuid = hybrid.data_header.uuid;
    write_layer(&hybrid.index, &header, BLOCK);
    assert_eq!(
        hybrid.refusal(RwLayout::HybridLogStructured),
        "RW data/index hybrid flag mismatch"
    );
}

#[test]
fn validate_refuses_sizes_that_are_not_whole_sectors_or_whole_records() {
    let upper = Upper::new(RwLayout::LogStructured, 8192);
    for len in [BLOCK + 1, BLOCK + 256, BLOCK + 511] {
        write_layer(&upper.data, &upper.data_header, len);
        assert_eq!(
            upper.refusal(RwLayout::LogStructured),
            format!("RW data file size is not 512-byte aligned: {len}")
        );
    }

    write_layer(&upper.data, &upper.data_header, BLOCK);
    for len in [BLOCK + 1, BLOCK + RECORD / 2, BLOCK + RECORD - 1] {
        write_layer(&upper.index, &index_header(&upper.data_header), len);
        assert_eq!(
            upper.refusal(RwLayout::LogStructured),
            format!("RW index mapping area is misaligned: {len}")
        );
    }
}

/// The index of a sparse upper is checked when its path is given, and not when it is not.
#[test]
fn validate_checks_the_index_of_a_sparse_upper_only_when_it_is_given() {
    let upper = Upper::new(RwLayout::Sparse, 8192);
    write_layer(&upper.index, &upper.data_header, BLOCK);
    assert_eq!(
        upper.refusal(RwLayout::Sparse),
        format!(
            "RW index header has data-file type: {}",
            upper.index.display()
        )
    );
    validate_rw_header_pair_paths(&upper.data, None, 8192, RwLayout::Sparse).unwrap();

    // A virtual size that is not whole sectors gives a data file that is not: the size
    // check of the sparse layout passes, and the sector check comes with the index.
    let odd = Upper::new(RwLayout::Sparse, 100);
    let err = odd.check(100, RwLayout::Sparse).unwrap_err();
    assert_message(&err, "RW data file size is not 512-byte aligned: 4196");
    validate_rw_header_pair_paths(&odd.data, None, 100, RwLayout::Sparse).unwrap();
}

// ---------------------------------------------------------------------------
// checkpoint_sparse_index
// ---------------------------------------------------------------------------

fn data(offset: u64, length: u32, moffset: u64) -> SegmentMapping {
    SegmentMapping::new(offset, length, moffset, false, 0)
}

fn record(mapping: &SegmentMapping) -> DiskSegmentMapping {
    DiskSegmentMapping::from_memory(mapping).unwrap()
}

/// A record with these fields as they are, also one that `from_memory` does not give.
fn raw_record(offset: u64, length: u64, moffset: u64, zeroed: bool) -> DiskSegmentMapping {
    DiskSegmentMapping {
        data_low: U64::new(offset | (length << 50)),
        data_high: U64::new(moffset | (u64::from(zeroed) << 55)),
    }
}

/// An index file in `dir`: the header block of a sparse upper, then `records`.
fn index_file(dir: &TempDir, records: &[DiskSegmentMapping]) -> PathBuf {
    let path = dir.path().join("upper.index");
    let header = index_header(&data_header(1 << 30, RwLayout::Sparse, &UPPER_UUID));
    let mut bytes = vec![0_u8; 4096];
    bytes[..header.as_bytes().len()].copy_from_slice(header.as_bytes());
    for record in records {
        bytes.extend_from_slice(record.as_bytes());
    }
    fs::write(&path, bytes).unwrap();
    path
}

fn header_block(path: &Path) -> Vec<u8> {
    let mut block = vec![0_u8; 4096];
    fs::File::open(path)
        .unwrap()
        .read_exact_at(&mut block, 0)
        .unwrap();
    block
}

/// The mappings of the records after the header block.
fn mappings_of(path: &Path) -> Vec<SegmentMapping> {
    let bytes = fs::read(path).unwrap();
    let (_, records) = bytes.split_at(4096);
    let (records, rest) = records.as_chunks::<16>();
    assert!(rest.is_empty(), "whole records after the header block");
    records
        .iter()
        .map(|bytes| {
            DiskSegmentMapping::read_from_bytes(bytes.as_slice())
                .unwrap()
                .to_memory()
                .unwrap()
        })
        .collect()
}

/// Runs a checkpoint that must fail, checks that the file is as it was, and gives the error.
async fn refused(path: &Path, ranges: Vec<Segment>) -> FileError {
    let before = fs::read(path).unwrap();
    let err = checkpoint_sparse_index(path, ranges).await.unwrap_err();
    assert_eq!(
        fs::read(path).unwrap(),
        before,
        "a refused checkpoint writes nothing"
    );
    err
}

/// The error is the error of the index as `?` takes it over: its text, and no cause.
fn assert_index_error(err: &FileError, expected: IndexError) {
    assert_eq!(err.to_string(), expected.to_string());
    assert_eq!(err.kind(), FileErrorKind::Other);
    assert!(err.source().is_none());
}

/// A range of the data file is recorded as data at the same sector of the file, which is
/// 8 sectors after the header block.
#[tokio::test]
async fn checkpoint_records_each_range_at_its_place_after_the_header_block() {
    let dir = TempDir::new().unwrap();
    let path = index_file(&dir, &[]);
    let header = header_block(&path);

    checkpoint_sparse_index(&path, vec![Segment::new(16, 8), Segment::new(0, 8)])
        .await
        .unwrap();
    assert_eq!(mappings_of(&path), [data(0, 8, 8), data(16, 8, 24)]);
    assert_eq!(header_block(&path), header);

    // A second checkpoint keeps what the first one wrote.
    checkpoint_sparse_index(&path, vec![Segment::new(100, 1)])
        .await
        .unwrap();
    assert_eq!(
        mappings_of(&path),
        [data(0, 8, 8), data(16, 8, 24), data(100, 1, 108)]
    );
    assert_eq!(header_block(&path), header);
}

/// A new range takes the place of the parts of the stored mappings that it covers, the
/// records of length 0 are dropped, and the file ends after the last record.
#[tokio::test]
async fn checkpoint_cuts_the_stored_mappings_and_drops_the_padding() {
    let dir = TempDir::new().unwrap();
    let padding = record(&data(LAST_OFFSET, 0, 0));
    let stored = [
        record(&data(0, 8, 8)),
        padding,
        record(&SegmentMapping::new(8, 8, NO_PHYSICAL_OFFSET, true, 0)),
        padding,
        DiskSegmentMapping::default(),
    ];
    let path = index_file(&dir, &stored);
    assert_eq!(fs::metadata(&path).unwrap().len(), BLOCK + 5 * RECORD);

    checkpoint_sparse_index(&path, vec![Segment::new(4, 8), Segment::new(40, 0)])
        .await
        .unwrap();
    assert_eq!(
        mappings_of(&path),
        [
            data(0, 4, 8),
            data(4, 8, 12),
            SegmentMapping::new(12, 4, NO_PHYSICAL_OFFSET, true, 0),
        ]
    );
    assert_eq!(fs::metadata(&path).unwrap().len(), BLOCK + 3 * RECORD);
}

/// With no range the stored mappings are written back without the padding.
#[tokio::test]
async fn checkpoint_without_ranges_rewrites_the_stored_mappings() {
    let dir = TempDir::new().unwrap();
    let stored = [
        record(&data(LAST_OFFSET, 0, 0)),
        record(&data(32, 8, 40)),
        record(&data(0, 8, 8)),
    ];
    let path = index_file(&dir, &stored);
    checkpoint_sparse_index(&path, Vec::new()).await.unwrap();
    assert_eq!(mappings_of(&path), [data(0, 8, 8), data(32, 8, 40)]);
}

#[tokio::test]
async fn checkpoint_refuses_a_file_that_is_not_a_header_block_and_whole_records() {
    let dir = TempDir::new().unwrap();
    let path = index_file(&dir, &[]);
    for len in [
        0,
        BLOCK - 1,
        BLOCK + 1,
        BLOCK + RECORD / 2,
        BLOCK + RECORD - 1,
    ] {
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(len)
            .unwrap();
        let err = refused(&path, vec![Segment::new(0, 8)]).await;
        assert_message(&err, "invalid sparse index size");
    }

    // The error of the open is the error of the OS as it is, without the path.
    let err = checkpoint_sparse_index(&dir.path().join("missing"), Vec::new())
        .await
        .unwrap_err();
    assert_eq!(err.kind(), FileErrorKind::Os(libc::ENOENT));
    assert_eq!(
        err.to_string(),
        std::io::Error::from_raw_os_error(libc::ENOENT).to_string()
    );
    assert!(err.source().is_none());
}

/// Not in the ported source, which gives such a record to the index: a stored data record
/// at the "no backing" marker is refused by the decode, at any length.
#[tokio::test]
async fn checkpoint_refuses_a_stored_data_record_at_the_marker() {
    let dir = TempDir::new().unwrap();
    for length in [0, 8] {
        let stored = [
            record(&data(0, 8, 8)),
            raw_record(64, length, NO_PHYSICAL_OFFSET, false),
        ];
        let path = index_file(&dir, &stored);
        let err = refused(&path, vec![Segment::new(16, 8)]).await;
        assert_index_error(
            &err,
            IndexError::PhysicalRangePastMarker {
                moffset: NO_PHYSICAL_OFFSET,
                length: u32::try_from(length).unwrap(),
            },
        );
    }
}

/// Not in the ported source, which takes it: a stored zeroed record whose physical range
/// reaches the marker passes the decode and is refused by the index.
#[tokio::test]
async fn checkpoint_refuses_a_stored_zeroed_record_whose_range_reaches_the_marker() {
    let dir = TempDir::new().unwrap();
    let stored = [raw_record(64, 5, NO_PHYSICAL_OFFSET - 4, true)];
    let path = index_file(&dir, &stored);
    let err = refused(&path, Vec::new()).await;
    assert_index_error(
        &err,
        IndexError::PhysicalRangePastMarker {
            moffset: NO_PHYSICAL_OFFSET - 4,
            length: 5,
        },
    );

    // One sector less ends at the marker and is taken.
    let stored = [raw_record(64, 4, NO_PHYSICAL_OFFSET - 4, true)];
    let path = index_file(&dir, &stored);
    checkpoint_sparse_index(&path, Vec::new()).await.unwrap();
    assert_eq!(
        mappings_of(&path),
        [SegmentMapping::new(64, 4, NO_PHYSICAL_OFFSET - 4, true, 0)]
    );
}

/// Not in the ported source, which takes the range and cuts it to the bits of the record:
/// a range that does not fit a record is refused.
#[tokio::test]
async fn checkpoint_refuses_a_range_that_does_not_fit_a_record() {
    let dir = TempDir::new().unwrap();
    let path = index_file(&dir, &[record(&data(0, 8, 8))]);

    let err = refused(&path, vec![Segment::new(16, Segment::MAX_LENGTH + 1)]).await;
    assert_index_error(
        &err,
        IndexError::RecordFieldOverflow {
            offset: 16,
            length: Segment::MAX_LENGTH + 1,
            moffset: 24,
        },
    );

    let err = refused(&path, vec![Segment::new(LAST_OFFSET + 1, 1)]).await;
    assert_index_error(
        &err,
        IndexError::RecordFieldOverflow {
            offset: LAST_OFFSET + 1,
            length: 1,
            moffset: LAST_OFFSET + 9,
        },
    );

    // The first range is good and the second is not: nothing is written.
    let err = refused(
        &path,
        vec![Segment::new(16, 8), Segment::new(LAST_OFFSET + 1, 1)],
    )
    .await;
    assert_index_error(
        &err,
        IndexError::RecordFieldOverflow {
            offset: LAST_OFFSET + 1,
            length: 1,
            moffset: LAST_OFFSET + 9,
        },
    );

    // The largest range that fits.
    checkpoint_sparse_index(
        &path,
        vec![
            Segment::new(LAST_OFFSET, 1),
            Segment::new(16, Segment::MAX_LENGTH),
        ],
    )
    .await
    .unwrap();
    assert_eq!(
        mappings_of(&path),
        [
            data(0, 8, 8),
            data(16, Segment::MAX_LENGTH, 24),
            data(LAST_OFFSET, 1, LAST_OFFSET + 8),
        ]
    );
}

/// Not in the ported source, whose plain sum panics when overflow checks are on: an offset
/// whose place in the file is past `u64::MAX` is an error.
#[tokio::test]
async fn checkpoint_refuses_a_range_whose_place_in_the_file_is_past_u64() {
    let dir = TempDir::new().unwrap();
    let path = index_file(&dir, &[record(&data(0, 8, 8))]);
    for offset in [u64::MAX - 7, u64::MAX] {
        let err = refused(&path, vec![Segment::new(offset, 1)]).await;
        assert_message(&err, "sparse range offset overflow");
    }

    // The sum fits, and the index refuses the mapping.
    let err = refused(&path, vec![Segment::new(u64::MAX - 8, 1)]).await;
    assert_index_error(
        &err,
        IndexError::PhysicalRangePastMarker {
            moffset: u64::MAX,
            length: 1,
        },
    );
}

/// Not in the ported source, which writes a record with the offset cut to 50 bits: a part
/// that a cut leaves past the last offset of a record is refused when it is written.
#[tokio::test]
async fn checkpoint_refuses_a_cut_that_leaves_a_part_past_the_last_record_offset() {
    let dir = TempDir::new().unwrap();
    let path = index_file(&dir, &[record(&data(LAST_OFFSET, 2, 100))]);
    let err = refused(&path, vec![Segment::new(LAST_OFFSET, 1)]).await;
    assert_index_error(
        &err,
        IndexError::RecordFieldOverflow {
            offset: LAST_OFFSET + 1,
            length: 1,
            moffset: 101,
        },
    );
}

fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

/// A file of at most 64 KiB with at most 4096 ranges is done in the call, on the thread of
/// the caller. A larger file or more ranges go to the blocking threads of the runtime. The
/// runtime of this test has one blocking thread, and a task holds it: the small checkpoint
/// is done at the first poll, and the two large ones wait until the thread is free.
#[test]
fn checkpoint_runs_a_small_index_in_the_call_and_a_large_one_on_a_blocking_thread() {
    let dir = TempDir::new().unwrap();
    let small = index_file(&dir, &[]);
    OpenOptions::new()
        .write(true)
        .open(&small)
        .unwrap()
        .set_len(64 * 1024)
        .unwrap();
    let many_dir = TempDir::new().unwrap();
    let many = index_file(&many_dir, &[]);
    let long_dir = TempDir::new().unwrap();
    let long = index_file(&long_dir, &[record(&data(0, 8, 8))]);
    OpenOptions::new()
        .write(true)
        .open(&long)
        .unwrap()
        .set_len(64 * 1024 + RECORD)
        .unwrap();
    let many_before = fs::read(&many).unwrap();
    let long_before = fs::read(&long).unwrap();
    let ranges =
        |count: u64| -> Vec<Segment> { (0..count).map(|i| Segment::new(i * 2, 1)).collect() };

    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let (release, held) = std::sync::mpsc::channel::<()>();
        let holder = tokio::task::spawn_blocking(move || held.recv());

        let mut in_call = pin!(checkpoint_sparse_index(&small, ranges(4096)));
        assert!(matches!(poll_once(in_call.as_mut()), Poll::Ready(Ok(()))));
        assert_eq!(mappings_of(&small).len(), 4096);

        let mut by_ranges = pin!(checkpoint_sparse_index(&many, ranges(4097)));
        assert!(poll_once(by_ranges.as_mut()).is_pending());
        let mut by_size = pin!(checkpoint_sparse_index(&long, Vec::new()));
        assert!(poll_once(by_size.as_mut()).is_pending());
        assert_eq!(fs::read(&many).unwrap(), many_before);
        assert_eq!(fs::read(&long).unwrap(), long_before);

        release.send(()).unwrap();
        holder.await.unwrap().unwrap();
        by_ranges.await.unwrap();
        by_size.await.unwrap();
    });

    let written = mappings_of(&many);
    assert_eq!(written.len(), 4097);
    assert_eq!(written.first(), Some(&data(0, 1, 8)));
    assert_eq!(written.last(), Some(&data(8192, 1, 8200)));
    assert_eq!(mappings_of(&long), [data(0, 8, 8)]);
}

/// An error of a checkpoint on a blocking thread comes back to the caller as it is.
#[tokio::test]
async fn checkpoint_on_a_blocking_thread_gives_its_error_to_the_caller() {
    let dir = TempDir::new().unwrap();
    let path = index_file(&dir, &[record(&data(0, 8, 8))]);
    let mut ranges: Vec<Segment> = (0..4097).map(|i| Segment::new(i * 2, 1)).collect();
    ranges.push(Segment::new(u64::MAX, 1));
    let err = refused(&path, ranges).await;
    assert_message(&err, "sparse range offset overflow");
}

// ---------------------------------------------------------------------------
// create_mappings_from_sparse
// ---------------------------------------------------------------------------

type Seek = Box<dyn Fn(u64) -> Result<Option<u64>> + Send + Sync>;

/// A file whose size and whose two seeks are given by the test.
struct SeekFile {
    size: Result<u64, &'static str>,
    data: Seek,
    hole: Seek,
}

impl SeekFile {
    fn shared(size: u64, data: Seek, hole: Seek) -> Arc<dyn VirtualFile> {
        Arc::new(Self {
            size: Ok(size),
            data,
            hole,
        })
    }
}

#[async_trait]
impl VirtualFile for SeekFile {
    async fn read_at(&self, _offset: u64, _len: usize) -> Result<Bytes> {
        bail!("read_at not needed");
    }

    async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
        bail!("write_at not needed");
    }

    async fn size(&self) -> Result<u64> {
        match self.size {
            Ok(size) => Ok(size),
            Err(text) => bail!("{text}"),
        }
    }

    async fn seek_data(&self, offset: u64) -> Result<Option<u64>> {
        (self.data)(offset)
    }

    async fn seek_hole(&self, offset: u64) -> Result<Option<u64>> {
        (self.hole)(offset)
    }
}

/// Data from `begin` to `end`, as `lseek` reports it: a seek for data inside the range
/// gives the offset it was asked for.
fn one_extent(begin: u64, end: u64) -> (Seek, Seek) {
    let data = move |offset: u64| Ok((offset < end).then_some(offset.max(begin)));
    let hole = move |offset: u64| {
        Ok(Some(if (begin..end).contains(&offset) {
            end
        } else {
            offset
        }))
    };
    (Box::new(data), Box::new(hole))
}

/// A file that cannot search its extents is an error. In the ported source the default
/// seek answers "no data", and the scan takes the file for an empty one.
#[tokio::test]
async fn create_mappings_refuses_a_file_that_cannot_seek() {
    let file: Arc<dyn VirtualFile> = Arc::new(SizeOnly(8192));
    let err = create_mappings_from_sparse(&file, 0).await.unwrap_err();
    assert_message(&err, "seek_data is not supported");

    // No seek is made for a file that ends at or before the start.
    let mappings = create_mappings_from_sparse(&file, 8192).await.unwrap();
    assert!(mappings.is_empty());
}

#[tokio::test]
async fn create_mappings_passes_on_the_error_of_the_size_and_of_each_seek() {
    let (data, hole) = one_extent(0, 4096);
    let file: Arc<dyn VirtualFile> = Arc::new(SeekFile {
        size: Err("no size"),
        data,
        hole,
    });
    let err = create_mappings_from_sparse(&file, 0).await.unwrap_err();
    assert_message(&err, "no size");

    let (data, _) = one_extent(0, 4096);
    let file = SeekFile::shared(8192, data, Box::new(|_| bail!("no hole")));
    let err = create_mappings_from_sparse(&file, 0).await.unwrap_err();
    assert_message(&err, "no hole");

    // The alignment of the start is checked before the file is asked for anything.
    let err = create_mappings_from_sparse(&file, 511).await.unwrap_err();
    assert_message(
        &err,
        "start_offset 511 of create_mappings_from_sparse must be aligned to 512 bytes",
    );
}

/// An extent that does not start and end on a sector is an error, where a division would
/// drop the last part of a sector without one. The file here ends inside a sector.
#[tokio::test]
async fn create_mappings_refuses_an_extent_that_is_not_whole_sectors() {
    let (data, hole) = one_extent(4096, 4196);
    let file = SeekFile::shared(4196, data, hole);
    let err = create_mappings_from_sparse(&file, 4096).await.unwrap_err();
    assert_message(
        &err,
        "unaligned data extent [4096, 4196) reported for a file scanned by \
         create_mappings_from_sparse: extent boundaries must be multiples of 512 bytes",
    );

    let (data, hole) = one_extent(4100, 8192);
    let file = SeekFile::shared(8192, data, hole);
    let err = create_mappings_from_sparse(&file, 4096).await.unwrap_err();
    assert_message(
        &err,
        "unaligned data extent [4100, 8192) reported for a file scanned by \
         create_mappings_from_sparse: extent boundaries must be multiples of 512 bytes",
    );
}

/// The end of the data is the end of the file when the seek for a hole finds none, and
/// when it gives an offset past the end of the file.
#[tokio::test]
async fn create_mappings_ends_the_data_at_the_end_of_the_file() {
    let (data, _) = one_extent(4096, 16384);
    let file = SeekFile::shared(8192, data, Box::new(|_| Ok(None)));
    let mappings = create_mappings_from_sparse(&file, 4096).await.unwrap();
    assert_eq!(mappings, [data_mapping(0, 8, 8)]);

    let (data, hole) = one_extent(4096, 16384);
    let file = SeekFile::shared(8192, data, hole);
    let mappings = create_mappings_from_sparse(&file, 4096).await.unwrap();
    assert_eq!(mappings, [data_mapping(0, 8, 8)]);
}

fn data_mapping(offset: u64, length: u32, moffset: u64) -> SegmentMapping {
    data(offset, length, moffset)
}

/// The scan ends at data that starts at or after the end of the file, and at a hole that
/// is not after the data it follows; what was found before is kept.
#[tokio::test]
async fn create_mappings_ends_the_scan_at_an_answer_that_does_not_go_forward() {
    let file = SeekFile::shared(
        8192,
        Box::new(|_| Ok(Some(8192))),
        Box::new(|_| Ok(Some(16384))),
    );
    let mappings = create_mappings_from_sparse(&file, 0).await.unwrap();
    assert!(mappings.is_empty());

    // The first extent is [0, 4096); after it the seek for data answers with the size of
    // the file. No hole is looked for from there: this file has an error for that seek.
    let file = SeekFile::shared(
        8192,
        Box::new(|offset| Ok(Some(if offset == 0 { 0 } else { 8192 }))),
        Box::new(|offset| {
            if offset >= 8192 {
                bail!("no seek for a hole at the end of the file");
            }
            Ok(Some(4096))
        }),
    );
    let mappings = create_mappings_from_sparse(&file, 0).await.unwrap();
    assert_eq!(mappings, [data_mapping(0, 8, 0)]);

    // The first extent is [0, 4096); after it the seek for a hole answers with the offset
    // of the data.
    let file = SeekFile::shared(
        16384,
        Box::new(|offset| Ok(Some(offset))),
        Box::new(|offset| Ok(Some(if offset == 0 { 4096 } else { offset }))),
    );
    let mappings = create_mappings_from_sparse(&file, 0).await.unwrap();
    assert_eq!(mappings, [data_mapping(0, 8, 0)]);
}

/// Kept from the source: when a seek for data answers with an offset before the start, the
/// whole extent is passed over, also its part after the start. `lseek` does not answer so:
/// it gives an offset at or after the one it was asked for. The case is not safe for a file
/// that answers so every time: this file answers with later data on its next seek, and the
/// scan ends. The next test has the case where the scan would not end.
#[tokio::test]
async fn create_mappings_passes_over_an_extent_that_is_reported_from_before_the_start() {
    let data: Seek = Box::new(|offset| {
        Ok(match offset {
            0..8192 => Some(2048),
            8192..12288 => Some(12288),
            12288..16384 => Some(offset),
            _ => None,
        })
    });
    let hole: Seek = Box::new(|offset| Ok(Some(if offset < 8192 { 8192 } else { 16384 })));
    let file = SeekFile::shared(16384, data, hole);
    let mappings = create_mappings_from_sparse(&file, 4096).await.unwrap();
    assert_eq!(mappings, [data_mapping(16, 8, 24)]);
}

/// Kept from the source: an extent that is reported from before the start and ends at or
/// before the start is passed over, and the next seek for data is asked at the start, not
/// at the end of that extent. The file here answers its first seek for data with such an
/// extent and its second one with "no data". A file that gives the first answer every time
/// keeps the scan at the start without an end; `lseek` does not answer so, and a
/// `VirtualFile` must not.
#[tokio::test]
async fn create_mappings_asks_again_at_the_start_after_an_extent_that_ends_before_it() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let offsets = asked.clone();
    let data: Seek = Box::new(move |offset| {
        let mut offsets = offsets.lock().unwrap();
        offsets.push(offset);
        Ok((offsets.len() == 1).then_some(1024))
    });
    let hole: Seek = Box::new(|offset| Ok(Some(offset + 1024)));
    let file = SeekFile::shared(16384, data, hole);
    let mappings = create_mappings_from_sparse(&file, 4096).await.unwrap();
    assert!(mappings.is_empty());
    assert_eq!(*asked.lock().unwrap(), [4096, 4096]);
}

/// The scan of a sparse file of the filesystem, through `LocalFile`: 8 MiB after the header
/// block, with 8192 bytes of data 1 MiB after it. The one mapping has the sector of the
/// data without the header block as its offset, and the sector in the file as its place.
/// The filesystem must report the holes of a file; where it does not, the first assertion
/// fails and names it.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn create_mappings_finds_the_data_of_a_sparse_local_file() {
    const MIB: u64 = 1024 * 1024;
    let dir = TempDir::new().unwrap();
    let local = LocalFile::new(dir.path().join("sparse.data")).unwrap();
    local.truncate(BLOCK + 8 * MIB).await.unwrap();
    let begin = BLOCK + MIB;
    assert_eq!(local.write_at(begin, &[0xa5; 8192]).await.unwrap(), 8192);
    assert_eq!(
        local.seek_data(0).await.unwrap(),
        Some(begin),
        "seek_data: the filesystem of {} ({}) must report the holes of a file",
        dir.path().display(),
        filesystem_type(dir.path())
    );
    assert_eq!(local.seek_hole(begin).await.unwrap(), Some(begin + 8192));

    let file: Arc<dyn VirtualFile> = Arc::new(local);
    let mappings = create_mappings_from_sparse(&file, BLOCK).await.unwrap();
    assert_eq!(mappings, [data_mapping(MIB / 512, 8192 / 512, begin / 512)]);

    // From the start of the file the offset of the mapping is its place.
    let mappings = create_mappings_from_sparse(&file, 0).await.unwrap();
    assert_eq!(
        mappings,
        [data_mapping(begin / 512, 8192 / 512, begin / 512)]
    );
}
