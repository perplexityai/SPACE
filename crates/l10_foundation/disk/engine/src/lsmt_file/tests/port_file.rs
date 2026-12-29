//! Tests of the file types and of the two helpers `validate_rw_header_pair_paths` and
//! `create_mappings_from_sparse`, beyond the upstream tests of `carried_file.rs`. The two
//! upstream tests of `validate_rw_header_pair_paths` make their files with functions that
//! are not in this crate, so the tests here write the header blocks themselves.

#[cfg(target_os = "linux")]
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{FileError, FileErrorKind, Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
#[cfg(target_os = "linux")]
use crate::lsmt_file::tests::probe::filesystem_type;
use crate::lsmt_file::{
    DataStat, LSMTFileType, LayerInfo, MAX_STACK_LAYERS, RwLayout, create_mappings_from_sparse,
    validate_rw_header_pair_paths,
};
use crate::lsmt_index::format::HeaderTrailer;
use crate::lsmt_index::index::SegmentMapping;
use async_trait::async_trait;
use bytes::Bytes;
use std::error::Error;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;
use uuid::Uuid;
use zerocopy::IntoBytes;
use zerocopy::little_endian::U64;

const BLOCK: u64 = 4096;
const RECORD: u64 = 16;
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

/// The index header of a new upper is a copy of the data header but for the file type and
/// the index offset, so the two have the sparse flag or neither has it.
#[test]
fn validate_refuses_an_index_header_whose_sparse_flag_is_not_that_of_the_data() {
    for (data_layout, index_layout) in [
        (RwLayout::Sparse, RwLayout::LogStructured),
        (RwLayout::LogStructured, RwLayout::Sparse),
    ] {
        let upper = Upper::new(data_layout, 8192);
        let other = data_header(8192, index_layout, &UPPER_UUID);
        write_layer(&upper.index, &index_header(&other), BLOCK);
        assert_eq!(
            upper.refusal(data_layout),
            "RW data/index sparse flag mismatch"
        );
    }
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

fn data(offset: u64, length: u32, moffset: u64) -> SegmentMapping {
    SegmentMapping::new(offset, length, moffset, false, 0)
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

/// `lseek` finds a hole at the end of every file, so no hole after data means that the file
/// was cut short after the seek for the data.
#[tokio::test]
async fn create_mappings_refuses_data_with_no_hole_after_it() {
    let (data, _) = one_extent(4096, 16384);
    let file = SeekFile::shared(8192, data, Box::new(|_| Ok(None)));
    let err = create_mappings_from_sparse(&file, 4096).await.unwrap_err();
    assert_message(
        &err,
        "no hole at or after the data at 4096: the file was cut short during the scan, \
         which started at a size of 8192 bytes",
    );
}

/// The end of the data is the end of the file when the seek for a hole gives an offset
/// past the end of the file.
#[tokio::test]
async fn create_mappings_ends_the_data_at_the_end_of_the_file() {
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
