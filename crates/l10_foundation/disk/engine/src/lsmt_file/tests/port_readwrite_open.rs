//! Tests of `create` and `open` of the read-write file, of its getters and setters and of
//! the two functions of `stack.rs`, beyond the upstream tests of `carried_readwrite.rs`.
//! The tests read the two files of an upper with `std::fs` and write index records and
//! trailers by hand, so they do not need the write path.

use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{FileError, FileErrorKind, Result, bail};
use crate::lsmt_file::helper::rw_header;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{
    LSMTFile, LSMTFileType, LayerInfo, MAX_STACK_LAYERS, RwLayout, create_file_rw,
    create_mappings_from_sparse, open_file_rw, validate_rw_header_pair_paths,
};
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::{
    IndexError, LogIndex, MutableIndex, ReadOnlyIndex, Segment, SegmentMapping,
};
use async_trait::async_trait;
use bytes::Bytes;
use std::fs;
use std::mem::size_of;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;
use uuid::Uuid;
use zerocopy::{FromBytes, IntoBytes};

pub(super) const BLOCK: u64 = 4096;
pub(super) const RECORD: u64 = 16;
pub(super) const MIB: u64 = 1024 * 1024;
/// Gives the tasks of the runtime their turns until a call of `file` has gone to wait
/// after it had gone to wait `before` times, or until `ended` says that there is none to
/// wait for. The limit is for a failed test, not for a passing one.
pub(super) async fn until_waits(file: &LSMTFile, before: usize, ended: impl Fn() -> bool) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !ended() && file.waits() == before {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("no call ended or went to wait");
}

/// The size of one I/O that `create` and `open` start with.
const DEFAULT_IO_SIZE: usize = 4 * 1024 * 1024;
/// The largest size of one I/O: 2047 blocks of 4096 bytes, 16376 sectors.
pub(super) const LARGEST_IO_SIZE: usize = 8_384_512;
/// The uuid that the digest of a sealed file is pinned with.
pub(super) const UPPER_UUID: Uuid = Uuid::from_u128(0x0123_4567_89ab_cdef_fedc_ba98_7654_3210);
const PARENT_UUID: Uuid = Uuid::from_u128(0xfedc_ba98_7654_3210_0123_4567_89ab_cdef);

/// The error of a call that must be refused.
#[track_caller]
pub(super) fn refused<T>(result: Result<T>) -> FileError {
    match result {
        Ok(_) => panic!("the call was not refused"),
        Err(err) => err,
    }
}

#[track_caller]
pub(super) fn assert_message(err: &FileError, text: &str) {
    assert_eq!(err.to_string(), text);
    assert_eq!(err.kind(), FileErrorKind::Other);
}

/// The two files of an upper in a directory of their own.
pub(super) struct Upper {
    dir: TempDir,
    pub(super) data: Arc<LocalFile>,
    pub(super) index: Arc<LocalFile>,
    pub(super) uuid: Uuid,
}

impl Upper {
    pub(super) fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let data = Arc::new(LocalFile::new(dir.path().join("upper.data")).unwrap());
        let index = Arc::new(LocalFile::new(dir.path().join("upper.index")).unwrap());
        let uuid = Uuid::now_v7();
        Self {
            dir,
            data,
            index,
            uuid,
        }
    }

    pub(super) fn data_path(&self) -> std::path::PathBuf {
        self.dir.path().join("upper.data")
    }

    pub(super) fn index_path(&self) -> std::path::PathBuf {
        self.dir.path().join("upper.index")
    }

    pub(super) fn info(&self, layout: RwLayout, virtual_size: u64) -> LayerInfo {
        let mut info = LayerInfo::new(self.data.clone(), Some(self.index.clone()), virtual_size);
        info.rw_layout = layout;
        info.uuid = self.uuid;
        info
    }

    /// An upper of `layout` with both files, made by `create_file_rw`.
    pub(super) async fn created(layout: RwLayout, virtual_size: u64) -> Self {
        let upper = Self::new();
        create_file_rw(upper.info(layout, virtual_size))
            .await
            .unwrap();
        upper
    }

    /// As [`Self::created`], with `parent` as the parent that the write file names.
    pub(super) async fn created_over(layout: RwLayout, virtual_size: u64, parent: Uuid) -> Self {
        let upper = Self::new();
        let mut info = upper.info(layout, virtual_size);
        info.parent_uuid = Some(parent);
        create_file_rw(info).await.unwrap();
        upper
    }

    pub(super) async fn open(&self, lowers: Vec<Arc<dyn VirtualFile>>) -> Result<LSMTFile> {
        LSMTFile::open(self.data.clone(), Some(self.index.clone()), None, lowers).await
    }

    /// Writes `virtual_size` into the headers of the two files: a size that no create
    /// takes.
    pub(super) fn set_virtual_size(&self, virtual_size: u64) {
        for path in [self.data_path(), self.index_path()] {
            let (mut header, _) = block_at(&path, 0);
            header.virtual_size = virtual_size.into();
            let file = fs::OpenOptions::new().write(true).open(&path).unwrap();
            file.write_all_at(header.as_bytes(), 0).unwrap();
        }
    }

    /// Makes the data file `len` bytes long, for records that name bytes of it.
    pub(super) fn set_data_len(&self, len: u64) {
        let file = fs::OpenOptions::new()
            .write(true)
            .open(self.data_path())
            .unwrap();
        file.set_len(len).unwrap();
    }

    /// Writes `records` to the index file, after its header.
    pub(super) fn write_records(&self, records: &[SegmentMapping]) {
        let file = fs::OpenOptions::new()
            .write(true)
            .open(self.index_path())
            .unwrap();
        let mut offset = BLOCK;
        for record in records {
            let record = DiskSegmentMapping::from_memory(record).unwrap();
            file.write_all_at(record.as_bytes(), offset).unwrap();
            offset += RECORD;
        }
    }
}

/// The header or the trailer in the block of `path` at `offset`, and whether the bytes of
/// the block after it are all zero.
fn block_at(path: &Path, offset: u64) -> (HeaderTrailer, bool) {
    let mut block = vec![0u8; BLOCK as usize];
    let file = fs::File::open(path).unwrap();
    file.read_exact_at(&mut block, offset).unwrap();
    let (head, rest) = block.split_at(size_of::<HeaderTrailer>());
    let header = HeaderTrailer::read_from_bytes(head).unwrap();
    (header, rest.iter().all(|byte| *byte == 0))
}

/// The text of a UUID field of a header: 36 characters and a zero byte.
fn uuid_field(uuid: Uuid) -> Vec<u8> {
    let mut field = uuid.hyphenated().to_string().into_bytes();
    field.push(0);
    field
}

/// The mappings of the index of `file` in its first `Segment::MAX_LENGTH` sectors, as
/// `lookup` gives them.
async fn mappings_of(file: &LSMTFile) -> Vec<SegmentMapping> {
    let index = file.index();
    let index = index.read().await;
    let mut found = Vec::new();
    index.lookup(Segment::new(0, Segment::MAX_LENGTH), &mut found);
    found
}

/// The address of the file that an `Arc` holds.
fn address<T: ?Sized>(file: &Arc<T>) -> *const () {
    Arc::as_ptr(file).cast::<()>()
}

/// A file in memory that keeps no bytes: it counts its writes, keeps the size of its last
/// `truncate` and gives zeros to a read.
#[derive(Default)]
struct CountingFile {
    writes: Mutex<Vec<(u64, usize)>>,
    truncated_to: Mutex<Option<u64>>,
}

#[async_trait]
impl VirtualFile for CountingFile {
    async fn read_at(&self, _offset: u64, len: usize) -> Result<Bytes> {
        Ok(Bytes::from(vec![0u8; len]))
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.writes.lock().unwrap().push((offset, data.len()));
        Ok(data.len())
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.truncated_to.lock().unwrap().unwrap_or(0))
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        *self.truncated_to.lock().unwrap() = Some(size);
        Ok(())
    }
}

/// A sparse data file in memory: the header block of a sparse upper, a size, and one range
/// of data that `seek_data` and `seek_hole` report.
struct SparseData {
    header: Vec<u8>,
    size: u64,
    data: (u64, u64),
}

#[async_trait]
impl VirtualFile for SparseData {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        // The header block, and zeros where a trailer would be.
        if offset == 0 {
            let n = len.min(self.header.len());
            Ok(Bytes::copy_from_slice(&self.header[..n]))
        } else {
            Ok(Bytes::from(vec![0u8; len]))
        }
    }

    async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
        bail!("write_at not needed");
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.size)
    }

    async fn seek_data(&self, offset: u64) -> Result<Option<u64>> {
        let (start, end) = self.data;
        Ok((offset < end).then_some(offset.max(start)))
    }

    async fn seek_hole(&self, offset: u64) -> Result<Option<u64>> {
        let (start, end) = self.data;
        if offset >= start && offset < end {
            Ok(Some(end))
        } else {
            Ok(Some(offset))
        }
    }
}

// ---------------------------------------------------------------------------
// create
// ---------------------------------------------------------------------------

#[tokio::test]
async fn create_file_rw_writes_every_field_of_its_argument_to_both_headers() {
    let layouts = [
        (
            RwLayout::LogStructured,
            LSMTFileType::ReadWrite,
            false,
            false,
        ),
        (RwLayout::Sparse, LSMTFileType::SparseReadWrite, true, false),
        (
            RwLayout::HybridLogStructured,
            LSMTFileType::HybridReadWrite,
            false,
            true,
        ),
    ];
    for (layout, file_type, sparse, hybrid) in layouts {
        let upper = Upper::new();
        let mut info = upper.info(layout, 3 * MIB);
        info.parent_uuid = Some(PARENT_UUID);
        info.user_tag = Some(b"a tag of the user".to_vec());
        let file = create_file_rw(info).await.unwrap();

        assert_eq!(file.file_type(), file_type);
        assert_eq!(file.lower_count(), 0);
        assert_eq!(file.get_uuid(0).unwrap(), upper.uuid);
        assert_message(&refused(file.get_uuid(1)), "layer_idx 1 out of range");
        let layers = file.get_lower_files();
        assert_eq!(layers.len(), 1);
        assert_eq!(address(&layers[0]), address(&upper.data));
        assert_eq!(file.index().read().await.upper_len(), 0);
        assert_eq!(file.get_max_io_size(), DEFAULT_IO_SIZE);
        assert_eq!(file.get_index_group_commit_size(), 0);
        assert_eq!(file.get_prealloc_chunk_size(), 0);

        let data_size = fs::metadata(upper.data_path()).unwrap().len();
        let expected = if sparse { 3 * MIB + BLOCK } else { BLOCK };
        assert_eq!(data_size, expected, "{layout:?}");
        assert_eq!(
            fs::metadata(upper.index_path()).unwrap().len(),
            BLOCK + RECORD
        );

        let (data, data_rest_is_zero) = block_at(&upper.data_path(), 0);
        let (index, index_rest_is_zero) = block_at(&upper.index_path(), 0);
        assert!(data_rest_is_zero && index_rest_is_zero);
        assert!(data.is_data_file());
        assert!(!index.is_data_file());
        assert_eq!(data.index_offset.get(), 0);
        assert_eq!(index.index_offset.get(), HeaderTrailer::SPACE);
        for header in [data, index] {
            assert!(header.verify_magic() && header.is_header() && !header.is_sealed());
            assert_eq!(header.is_sparse_rw(), sparse, "{layout:?}");
            assert_eq!(header.is_hybrid_rw(), hybrid, "{layout:?}");
            assert_eq!(header.size.get() as usize, size_of::<HeaderTrailer>());
            assert_eq!(header.virtual_size.get(), 3 * MIB);
            assert_eq!(header.index_size.get(), 0);
            assert_eq!(header.uuid.to_vec(), uuid_field(upper.uuid));
            assert_eq!(header.parent_uuid.to_vec(), uuid_field(PARENT_UUID));
            let (tag, rest) = header.user_tag.split_at(17);
            assert_eq!(tag, b"a tag of the user");
            assert!(rest.iter().all(|byte| *byte == 0));
        }
    }
}

#[tokio::test]
async fn create_makes_a_log_or_a_sparse_upper_with_a_version_7_uuid_and_no_parent() {
    let log = Upper::new();
    let file = LSMTFile::create(log.data.clone(), Some(log.index.clone()), MIB, false)
        .await
        .unwrap();
    assert_eq!(file.file_type(), LSMTFileType::ReadWrite);
    let uuid = file.get_uuid(0).unwrap();
    assert_eq!(uuid.get_version_num(), 7);
    let (header, _) = block_at(&log.data_path(), 0);
    assert!(!header.is_sparse_rw() && !header.is_hybrid_rw());
    assert_eq!(header.uuid.to_vec(), uuid_field(uuid));
    assert_eq!(header.parent_uuid, [0u8; 37]);
    assert_eq!(header.user_tag, [0u8; 256]);

    // A sparse upper needs no index file, and then none is written.
    let sparse = Upper::new();
    let file = LSMTFile::create(sparse.data.clone(), None, MIB, true)
        .await
        .unwrap();
    assert_eq!(file.file_type(), LSMTFileType::SparseReadWrite);
    assert_eq!(file.get_uuid(0).unwrap().get_version_num(), 7);
    assert_ne!(file.get_uuid(0).unwrap(), uuid);
    let (header, _) = block_at(&sparse.data_path(), 0);
    assert!(header.is_sparse_rw() && !header.is_hybrid_rw());
    assert_eq!(fs::metadata(sparse.data_path()).unwrap().len(), MIB + BLOCK);
    assert_eq!(fs::metadata(sparse.index_path()).unwrap().len(), 0);
}

#[tokio::test]
async fn create_refuses_a_log_or_a_hybrid_upper_without_an_index_file() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let upper = Upper::new();
        let mut info = upper.info(layout, MIB);
        info.findex = None;
        let err = refused(create_file_rw(info).await);
        assert_message(&err, "missing index file for non-sparse LSMT create");
    }
}

#[tokio::test]
async fn create_refuses_a_missing_index_file_before_it_writes_and_takes_one_after() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let upper = Upper::new();
        let mut info = upper.info(layout, MIB);
        info.findex = None;
        let err = refused(create_file_rw(info).await);
        assert_message(&err, "missing index file for non-sparse LSMT create");
        assert_eq!(
            fs::metadata(upper.data_path()).unwrap().len(),
            0,
            "{layout:?}"
        );
        assert_eq!(
            fs::metadata(upper.index_path()).unwrap().len(),
            0,
            "{layout:?}"
        );

        create_file_rw(upper.info(layout, MIB)).await.unwrap();
    }
}

#[tokio::test]
async fn create_refuses_a_sparse_size_past_u64_max_before_it_writes() {
    // The data file of a sparse upper is the header block and the virtual size.
    let largest = u64::MAX - BLOCK - 511;
    let data = Arc::new(CountingFile::default());
    let mut info = LayerInfo::new(data.clone(), None, largest);
    info.rw_layout = RwLayout::Sparse;
    create_file_rw(info).await.unwrap();
    assert_eq!(*data.writes.lock().unwrap(), [(0, BLOCK as usize)]);
    assert_eq!(*data.truncated_to.lock().unwrap(), Some(u64::MAX - 511));

    for virtual_size in [u64::MAX - BLOCK + 1, u64::MAX] {
        let data = Arc::new(CountingFile::default());
        let index = Arc::new(CountingFile::default());
        let mut info = LayerInfo::new(data.clone(), Some(index.clone()), virtual_size);
        info.rw_layout = RwLayout::Sparse;
        let err = refused(create_file_rw(info).await);
        assert_message(&err, "sparse RW virtual size overflow");
        assert!(data.writes.lock().unwrap().is_empty());
        assert!(index.writes.lock().unwrap().is_empty());
        assert_eq!(*data.truncated_to.lock().unwrap(), None);
    }

    // The sum is that of a sparse upper only: the other layouts take the size.
    let data = Arc::new(CountingFile::default());
    let index = Arc::new(CountingFile::default());
    let info = LayerInfo::new(data.clone(), Some(index.clone()), u64::MAX - 511);
    create_file_rw(info).await.unwrap();
    assert_eq!(*data.truncated_to.lock().unwrap(), None);
    assert_eq!(
        *index.writes.lock().unwrap(),
        [(0, BLOCK as usize), (BLOCK, RECORD as usize)]
    );

    // `u64::MAX` is no multiple of 512: refused with no byte written to either file.
    let data = Arc::new(CountingFile::default());
    let index = Arc::new(CountingFile::default());
    let info = LayerInfo::new(data.clone(), Some(index.clone()), u64::MAX);
    assert_message(
        &refused(create_file_rw(info).await),
        "the virtual size 18446744073709551615 is not a multiple of 512 bytes",
    );
    assert!(data.writes.lock().unwrap().is_empty());
    assert!(index.writes.lock().unwrap().is_empty());
    assert_eq!(*data.truncated_to.lock().unwrap(), None);
}

/// The data file of a sparse upper is the header block and the virtual size, and both
/// `validate_rw_header_pair_paths` and `create_mappings_from_sparse` take whole sectors
/// only. A file that `create` makes passes both, and `create` makes none that would not.
#[tokio::test]
async fn a_sparse_upper_that_create_makes_passes_the_checks_of_whole_sectors() {
    let upper = Upper::new();
    let file = LSMTFile::create(upper.data.clone(), Some(upper.index.clone()), 1536, true)
        .await
        .unwrap();
    file.write_at(0, &[0xAB; 512]).await.unwrap();
    let (data_path, index_path) = (upper.data_path(), upper.index_path());
    validate_rw_header_pair_paths(&data_path, Some(&index_path), 1536, RwLayout::Sparse).unwrap();
    let data: Arc<dyn VirtualFile> = upper.data.clone();
    let mappings = create_mappings_from_sparse(&data, BLOCK).await.unwrap();
    assert_eq!(mappings, [SegmentMapping::new(0, 3, 8, false, 0)]);

    let odd = Upper::new();
    let err = refused(LSMTFile::create(odd.data.clone(), None, 100, true).await);
    assert_message(&err, "the virtual size 100 is not a multiple of 512 bytes");
    assert_eq!(fs::metadata(odd.data_path()).unwrap().len(), 0);
}

// ---------------------------------------------------------------------------
// open
// ---------------------------------------------------------------------------

#[tokio::test]
async fn open_gives_the_layout_and_the_uuid_of_the_header() {
    let layouts = [
        (RwLayout::LogStructured, LSMTFileType::ReadWrite),
        (RwLayout::Sparse, LSMTFileType::SparseReadWrite),
        (RwLayout::HybridLogStructured, LSMTFileType::HybridReadWrite),
    ];
    for (layout, file_type) in layouts {
        let upper = Upper::created(layout, MIB).await;
        let file = open_file_rw(upper.data.clone(), Some(upper.index.clone()))
            .await
            .unwrap();
        assert_eq!(file.file_type(), file_type);
        assert_eq!(file.lower_count(), 0);
        assert_eq!(file.get_uuid(0).unwrap(), upper.uuid);
        let layers = file.get_lower_files();
        assert_eq!(layers.len(), 1);
        assert_eq!(address(&layers[0]), address(&upper.data));
        assert_eq!(file.index().read().await.upper_len(), 0);
        assert_eq!(file.get_max_io_size(), DEFAULT_IO_SIZE);
        assert_eq!(file.get_index_group_commit_size(), 0);
        assert_eq!(file.get_prealloc_chunk_size(), 0);
    }
}

#[tokio::test]
async fn open_gives_a_nil_uuid_for_a_header_without_one() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let (mut header, _) = block_at(&upper.data_path(), 0);
    header.uuid = [0u8; 37];
    let file = fs::OpenOptions::new()
        .write(true)
        .open(upper.data_path())
        .unwrap();
    file.write_all_at(header.as_bytes(), 0).unwrap();
    // The index file of the upper has the same field.
    let (mut header, _) = block_at(&upper.index_path(), 0);
    header.uuid = [0u8; 37];
    let file = fs::OpenOptions::new()
        .write(true)
        .open(upper.index_path())
        .unwrap();
    file.write_all_at(header.as_bytes(), 0).unwrap();

    let file = upper.open(vec![]).await.unwrap();
    assert_eq!(file.get_uuid(0).unwrap(), Uuid::nil());
}

#[tokio::test]
async fn open_loads_the_records_of_the_index_file_with_the_tag_of_the_upper_layer() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let upper = Upper::created(layout, MIB).await;
        // The tag of a record on disk is not kept: the upper layer has the tag that
        // follows those of the lower layers.
        upper.write_records(&[
            SegmentMapping::new(8, 8, 8, false, 7),
            SegmentMapping::new(64, 16, 16, false, 0),
            SegmentMapping::new(128, 4, NO_PHYSICAL_OFFSET, true, 3),
        ]);
        upper.set_data_len(32 * 512);

        let file = upper.open(vec![]).await.unwrap();
        assert_eq!(
            mappings_of(&file).await,
            [
                SegmentMapping::new(8, 8, 8, false, 0),
                SegmentMapping::new(64, 16, 16, false, 0),
                SegmentMapping::new(128, 4, NO_PHYSICAL_OFFSET, true, 0),
            ]
        );

        let lowers: Vec<Arc<dyn VirtualFile>> = vec![
            Arc::new(CountingFile::default()),
            Arc::new(CountingFile::default()),
        ];
        let lower_index = ReadOnlyIndex::new(vec![
            SegmentMapping::new(0, 8, 100, false, 0),
            SegmentMapping::new(64, 32, 200, false, 1),
        ])
        .unwrap();
        let file = LSMTFile::open(
            upper.data.clone(),
            Some(upper.index.clone()),
            Some(Arc::new(lower_index)),
            lowers.clone(),
        )
        .await
        .unwrap();
        assert_eq!(file.lower_count(), 2);
        assert_eq!(file.get_uuid(0).unwrap(), Uuid::nil());
        assert_eq!(file.get_uuid(1).unwrap(), Uuid::nil());
        assert_eq!(file.get_uuid(2).unwrap(), upper.uuid);
        assert_message(&refused(file.get_uuid(3)), "layer_idx 3 out of range");
        let layers = file.get_lower_files();
        let addresses: Vec<_> = layers.iter().map(address).collect();
        assert_eq!(
            addresses,
            [
                address(&lowers[0]),
                address(&lowers[1]),
                address(&upper.data)
            ]
        );
        // The mappings of the lower index show where the upper has none.
        assert_eq!(
            mappings_of(&file).await,
            [
                SegmentMapping::new(0, 8, 100, false, 0),
                SegmentMapping::new(8, 8, 8, false, 2),
                SegmentMapping::new(64, 16, 16, false, 2),
                SegmentMapping::new(80, 16, 216, false, 1),
                SegmentMapping::new(128, 4, NO_PHYSICAL_OFFSET, true, 2),
            ]
        );
    }
}

/// The records of a write file that stopped in the middle of a record, put back over
/// lower layers, give what one map gives that takes the layers and then each record.
#[tokio::test]
async fn open_replays_records_over_lower_layers_as_one_map_of_all_of_them() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let lower = [
        SegmentMapping::new(0, 600, 100, false, 0),
        SegmentMapping::new(700, 900, 900, false, 1),
    ];
    let mut expected = MutableIndex::new();
    for mapping in lower {
        expected.insert(mapping).unwrap();
    }
    let records: Vec<SegmentMapping> = (0..300u64)
        .map(|n| {
            let length = 1 + (n * 7 % 40) as u32;
            SegmentMapping::new(n * 389 % 1900, length, 8 + n * 64, false, 0)
        })
        .collect();
    for mapping in &records {
        let tagged = SegmentMapping { tag: 2, ..*mapping };
        expected.insert(tagged).unwrap();
    }
    upper.write_records(&records);
    upper.set_data_len((8 + 300 * 64) * 512);
    let file = fs::OpenOptions::new()
        .write(true)
        .open(upper.index_path())
        .unwrap();
    file.write_all_at(&[0xa5; 9], BLOCK + 300 * RECORD).unwrap();

    let opened = LSMTFile::open(
        upper.data.clone(),
        Some(upper.index.clone()),
        Some(Arc::new(ReadOnlyIndex::new(lower.to_vec()).unwrap())),
        vec![
            Arc::new(CountingFile::default()),
            Arc::new(CountingFile::default()),
        ],
    )
    .await
    .unwrap();
    assert_eq!(mappings_of(&opened).await, expected.dump());
}

#[tokio::test]
async fn open_cuts_a_torn_record_from_the_end_of_the_index_file() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    upper.write_records(&[SegmentMapping::new(8, 8, 8, false, 0)]);
    upper.set_data_len(16 * 512);
    let file = fs::OpenOptions::new()
        .write(true)
        .open(upper.index_path())
        .unwrap();
    file.write_all_at(&[0xa5; 9], BLOCK + RECORD).unwrap();
    assert_eq!(file.metadata().unwrap().len(), BLOCK + RECORD + 9);

    let opened = upper.open(vec![]).await.unwrap();
    assert_eq!(file.metadata().unwrap().len(), BLOCK + RECORD);
    assert_eq!(
        mappings_of(&opened).await,
        [SegmentMapping::new(8, 8, 8, false, 0)]
    );
}

#[tokio::test]
async fn truncate_torn_index_tail_cuts_a_part_of_a_record_only() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("index");
    let local = Arc::new(LocalFile::new(&path).unwrap());
    let index: Arc<dyn VirtualFile> = local.clone();
    // Each line: the size before, whether something is cut, the size after.
    let cases = [
        (BLOCK, false, BLOCK),
        (BLOCK + RECORD, false, BLOCK + RECORD),
        (BLOCK + 3 * RECORD, false, BLOCK + 3 * RECORD),
        (BLOCK + 1, true, BLOCK),
        (BLOCK + RECORD - 1, true, BLOCK),
        (BLOCK + RECORD + 1, true, BLOCK + RECORD),
        (BLOCK + 3 * RECORD + 5, true, BLOCK + 3 * RECORD),
    ];
    for (before, cut, after) in cases {
        local.truncate(before).await.unwrap();
        assert_eq!(
            LSMTFile::truncate_torn_index_tail(&index).await.unwrap(),
            cut,
            "{before}"
        );
        assert_eq!(fs::metadata(&path).unwrap().len(), after, "{before}");
    }

    for size in [BLOCK - 1, 0] {
        local.truncate(size).await.unwrap();
        let err = refused(LSMTFile::truncate_torn_index_tail(&index).await);
        assert_message(
            &err,
            &format!("index file is smaller than its header: {size} bytes"),
        );
        assert_eq!(fs::metadata(&path).unwrap().len(), size);
    }
}

#[tokio::test]
async fn open_refuses_a_log_or_a_hybrid_upper_without_an_index_file() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let upper = Upper::created(layout, MIB).await;
        let err = refused(open_file_rw(upper.data.clone(), None).await);
        assert_message(&err, "missing index file for non-sparse LSMT open");
    }
}

#[tokio::test]
async fn open_refuses_a_data_file_without_a_header() {
    let upper = Upper::new();
    upper.data.truncate(2 * BLOCK).await.unwrap();
    upper.index.truncate(BLOCK).await.unwrap();
    let err = refused(upper.open(vec![]).await);
    assert_message(&err, "header magic/type don't match");
}

#[tokio::test]
async fn open_refuses_a_data_file_that_ends_in_the_trailer_of_a_sealed_file() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let (mut trailer, _) = block_at(&upper.data_path(), 0);
    trailer.set_trailer();
    let file = fs::OpenOptions::new()
        .write(true)
        .open(upper.data_path())
        .unwrap();

    // A trailer that is not marked as sealed is not the trailer of a sealed file.
    file.write_all_at(trailer.as_bytes(), BLOCK).unwrap();
    file.set_len(2 * BLOCK).unwrap();
    upper.open(vec![]).await.unwrap();

    // The smallest sealed file: the header block and the trailer block.
    trailer.set_sealed();
    file.write_all_at(trailer.as_bytes(), BLOCK).unwrap();
    let err = refused(upper.open(vec![]).await);
    assert_message(&err, "Cannot open a Sealed LSMT file in RW mode.");

    // The trailer is that of the last block, where the file ends.
    file.set_len(3 * BLOCK).unwrap();
    upper.open(vec![]).await.unwrap();
    file.write_all_at(trailer.as_bytes(), 2 * BLOCK).unwrap();
    let err = refused(upper.open(vec![]).await);
    assert_message(&err, "Cannot open a Sealed LSMT file in RW mode.");

    // A file below two blocks has no room for a trailer after its header, so the bytes
    // of a trailer inside its last 4096 bytes are not looked at.
    file.write_all_at(&[0u8; 4096], BLOCK).unwrap();
    file.write_all_at(trailer.as_bytes(), 512).unwrap();
    file.set_len(BLOCK + 512).unwrap();
    upper.open(vec![]).await.unwrap();
}

/// A data file that fails its read number `fail_at`, counted from 0.
struct FailsOneRead {
    inner: Arc<LocalFile>,
    reads: AtomicUsize,
    fail_at: usize,
}

#[async_trait]
impl VirtualFile for FailsOneRead {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        if self.reads.fetch_add(1, Ordering::SeqCst) == self.fail_at {
            bail!("the read failed");
        }
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }
}

#[tokio::test]
async fn an_open_that_fails_to_read_the_data_file_leaves_a_torn_index_file_as_it_is() {
    for fail_at in 0.. {
        let upper = Upper::created(RwLayout::LogStructured, MIB).await;
        let index = fs::OpenOptions::new()
            .write(true)
            .open(upper.index_path())
            .unwrap();
        index.write_all_at(&[0xa5; 9], BLOCK + RECORD).unwrap();
        let before = fs::read(upper.index_path()).unwrap();
        let data = Arc::new(FailsOneRead {
            inner: upper.data.clone(),
            reads: AtomicUsize::new(0),
            fail_at,
        });
        let opened = LSMTFile::open(data, Some(upper.index.clone()), None, vec![]).await;
        if opened.is_ok() {
            // The header, and the header again for the digest of an empty upper.
            assert_eq!(fail_at, 2);
            break;
        }
        assert!(
            fs::read(upper.index_path()).unwrap() == before,
            "read {fail_at}"
        );
    }
}

#[tokio::test]
async fn open_refuses_a_data_file_that_is_smaller_than_its_header() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    for len in [512, BLOCK - 1] {
        upper.set_data_len(len);
        assert_message(
            &refused(upper.open(vec![]).await),
            &format!("data file is smaller than its header: {len} bytes"),
        );
    }
    upper.set_data_len(BLOCK);
    upper.open(vec![]).await.unwrap();
}

/// The block of a sealed trailer with the header of `upper`, and so with its uuid.
fn own_trailer(upper: &Upper) -> HeaderTrailer {
    let (mut trailer, _) = block_at(&upper.data_path(), 0);
    trailer.set_trailer();
    trailer.set_sealed();
    trailer
}

#[tokio::test]
async fn open_takes_a_last_block_with_a_record_after_its_first_sector_for_data() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    // Seven sectors of the last block have a record. The first, which reads as the
    // trailer of this file, has none.
    upper.write_records(&[SegmentMapping::new(0, 7, 9, false, 0)]);
    upper.set_data_len(2 * BLOCK);
    let data = fs::OpenOptions::new()
        .write(true)
        .open(upper.data_path())
        .unwrap();
    data.write_all_at(own_trailer(&upper).as_bytes(), BLOCK)
        .unwrap();
    data.write_all_at(&[0x5a; 7 * 512], BLOCK + 512).unwrap();

    let file = upper.open(vec![]).await.unwrap();
    assert_eq!(
        file.read_at(0, 7 * 512).await.unwrap(),
        &[0x5a; 7 * 512][..]
    );
}

#[tokio::test]
async fn open_takes_a_last_block_with_a_record_of_its_first_sector_for_data() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    // Only the first sector of the last block has a record, and it reads as the trailer of
    // this file.
    upper.write_records(&[SegmentMapping::new(0, 1, 8, false, 0)]);
    upper.set_data_len(2 * BLOCK);
    let trailer = own_trailer(&upper);
    fs::OpenOptions::new()
        .write(true)
        .open(upper.data_path())
        .unwrap()
        .write_all_at(trailer.as_bytes(), BLOCK)
        .unwrap();

    let file = upper.open(vec![]).await.unwrap();
    let sector = file.read_at(0, 512).await.unwrap();
    assert!(trailer.as_bytes().starts_with(&sector) || sector.starts_with(trailer.as_bytes()));
}

#[tokio::test]
async fn open_takes_a_trailer_with_another_uuid_for_data() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    file.write_at(0, &[0x5a; 4096]).await.unwrap();
    drop(file);
    let data = fs::OpenOptions::new()
        .write(true)
        .open(upper.data_path())
        .unwrap();
    let end = data.metadata().unwrap().len();
    data.set_len(end + BLOCK).unwrap();

    // No record names the block, as after a write whose record was lost.
    let mut trailer = own_trailer(&upper);
    trailer.uuid.copy_from_slice(&uuid_field(PARENT_UUID));
    data.write_all_at(trailer.as_bytes(), end).unwrap();
    let file = upper.open(vec![]).await.unwrap();
    assert_eq!(file.read_at(0, 4096).await.unwrap(), &[0x5a; 4096][..]);
    drop(file);

    data.write_all_at(own_trailer(&upper).as_bytes(), end)
        .unwrap();
    assert_message(
        &refused(upper.open(vec![]).await),
        "Cannot open a Sealed LSMT file in RW mode.",
    );
}

/// A data file of two blocks whose read of the second fails, or gives `short` bytes.
struct BadLastBlock {
    inner: Arc<LocalFile>,
    short: Option<usize>,
}

#[async_trait]
impl VirtualFile for BadLastBlock {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        match self.short {
            _ if offset != BLOCK => self.inner.read_at(offset, len).await,
            Some(short) => self.inner.read_at(offset, short).await,
            None => bail!("the read failed"),
        }
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }
}

#[tokio::test]
async fn open_refuses_a_data_file_whose_last_block_is_not_read_whole() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    upper.set_data_len(2 * BLOCK);
    fs::OpenOptions::new()
        .write(true)
        .open(upper.data_path())
        .unwrap()
        .write_all_at(own_trailer(&upper).as_bytes(), BLOCK)
        .unwrap();

    for (short, message) in [
        (None, "the read failed"),
        (
            Some(100),
            "failed to read the last block of the data file: 100 of 4096 bytes",
        ),
    ] {
        let data = Arc::new(BadLastBlock {
            inner: upper.data.clone(),
            short,
        });
        let opened = LSMTFile::open(data, Some(upper.index.clone()), None, vec![]).await;
        assert_message(&refused(opened), message);
    }
}

#[tokio::test]
async fn open_refuses_a_record_that_the_index_refuses() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    // The decode of a record takes a zeroed mapping with any physical offset; the index
    // keeps the offset and refuses a range that passes the marker.
    upper.write_records(&[SegmentMapping::new(8, 2, NO_PHYSICAL_OFFSET - 1, true, 0)]);

    let err = refused(upper.open(vec![]).await);
    let expected = IndexError::PhysicalRangePastMarker {
        moffset: NO_PHYSICAL_OFFSET - 1,
        length: 2,
    };
    assert_eq!(err.to_string(), expected.to_string());
}

#[tokio::test]
async fn open_takes_255_lower_layers_and_refuses_256() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    upper.write_records(&[SegmentMapping::new(8, 8, 8, false, 0)]);
    upper.set_data_len(16 * 512);
    let lower: Arc<dyn VirtualFile> = Arc::new(CountingFile::default());

    assert_eq!(MAX_STACK_LAYERS, 255);
    let file = upper.open(vec![lower.clone(); 255]).await.unwrap();
    assert_eq!(file.lower_count(), 255);
    assert_eq!(file.get_lower_files().len(), 256);
    assert_eq!(
        mappings_of(&file).await,
        [SegmentMapping::new(8, 8, 8, false, 255)]
    );

    let err = refused(upper.open(vec![lower; 256]).await);
    let expected = IndexError::TooManyReadOnlyLayers { count: 256 };
    assert_eq!(err.to_string(), expected.to_string());
}

#[tokio::test]
async fn open_refuses_a_lower_index_with_the_tag_of_no_lower_layer() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let lower: Arc<dyn VirtualFile> = Arc::new(CountingFile::default());
    let lower_index =
        Arc::new(ReadOnlyIndex::new(vec![SegmentMapping::new(0, 8, 100, false, 1)]).unwrap());

    let result = LSMTFile::open(
        upper.data.clone(),
        Some(upper.index.clone()),
        Some(lower_index),
        vec![lower],
    )
    .await;
    let expected = IndexError::LowerTagNotBelowLayers { tag: 1, layers: 1 };
    assert_eq!(refused(result).to_string(), expected.to_string());
}

/// The header block of a sparse upper of `virtual_size`.
fn sparse_header_block(virtual_size: u64) -> Vec<u8> {
    let header = rw_header(virtual_size, RwLayout::Sparse, Uuid::now_v7(), None, None).unwrap();
    let mut block = header.as_bytes().to_vec();
    block.resize(BLOCK as usize, 0);
    block
}

#[tokio::test]
async fn open_of_a_sparse_upper_without_an_index_file_takes_its_mappings_from_the_extents() {
    let upper = Upper::created(RwLayout::Sparse, MIB).await;
    let block = vec![0x5a; BLOCK as usize];
    upper
        .data
        .write_at(BLOCK + 8 * BLOCK, &block)
        .await
        .unwrap();

    // The block at 8 blocks of the image is the block at 9 blocks of the file.
    let file = open_file_rw(upper.data.clone(), None).await.unwrap();
    assert_eq!(file.file_type(), LSMTFileType::SparseReadWrite);
    assert_eq!(
        mappings_of(&file).await,
        [SegmentMapping::new(64, 8, 72, false, 0)]
    );

    // With an index file the mappings are its records, and the extents are not read.
    let file = upper.open(vec![]).await.unwrap();
    assert_eq!(mappings_of(&file).await, []);
    upper.write_records(&[SegmentMapping::new(16, 8, 24, false, 0)]);
    let file = upper.open(vec![]).await.unwrap();
    assert_eq!(
        mappings_of(&file).await,
        [SegmentMapping::new(16, 8, 24, false, 0)]
    );
}

#[tokio::test]
async fn open_of_a_sparse_upper_refuses_an_extent_that_does_not_fit_a_record() {
    // A record holds an offset of 50 bits, in sectors of 512 bytes.
    let first_past = (1u64 << 50) * 512;
    let header = sparse_header_block(first_past + BLOCK);
    let fits: Arc<dyn VirtualFile> = Arc::new(SparseData {
        header: header.clone(),
        size: first_past + 2 * BLOCK,
        data: (first_past, first_past + BLOCK),
    });
    let file = open_file_rw(fits, None).await.unwrap();
    assert_eq!(file.index().read().await.upper_len(), 1);

    let past: Arc<dyn VirtualFile> = Arc::new(SparseData {
        header,
        size: first_past + 2 * BLOCK,
        data: (first_past + BLOCK, first_past + 2 * BLOCK),
    });
    let err = refused(open_file_rw(past, None).await);
    let expected = IndexError::RecordFieldOverflow {
        offset: 1 << 50,
        length: 8,
        moffset: (1 << 50) + 8,
    };
    assert_eq!(err.to_string(), expected.to_string());
}

// ---------------------------------------------------------------------------
// The getters and the setters
// ---------------------------------------------------------------------------

#[tokio::test]
async fn set_max_io_size_takes_a_multiple_of_4096_up_to_the_largest_mapping() {
    // The largest size is the largest count of blocks whose sectors fit one mapping.
    assert_eq!(LARGEST_IO_SIZE % 4096, 0);
    assert!(LARGEST_IO_SIZE / 512 <= Segment::MAX_LENGTH as usize);
    assert!((LARGEST_IO_SIZE + 4096) / 512 > Segment::MAX_LENGTH as usize);

    let created = Upper::created(RwLayout::LogStructured, MIB).await;
    let opened = created.open(vec![]).await.unwrap();
    let other = Upper::new();
    let made = create_file_rw(other.info(RwLayout::HybridLogStructured, MIB))
        .await
        .unwrap();
    for file in [opened, made] {
        assert_eq!(file.get_max_io_size(), DEFAULT_IO_SIZE);
        assert!(file.get_max_io_size() <= LARGEST_IO_SIZE);

        for size in [4096, 8192, LARGEST_IO_SIZE - 4096, LARGEST_IO_SIZE] {
            file.set_max_io_size(size).unwrap();
            assert_eq!(file.get_max_io_size(), size);
        }
        file.set_max_io_size(65536).unwrap();

        for size in [0, 1, 512, 4095, 4097, LARGEST_IO_SIZE - 1] {
            let err = refused(file.set_max_io_size(size));
            assert_message(
                &err,
                &format!("size {size} must be non-zero and aligned to 4K"),
            );
            assert_eq!(file.get_max_io_size(), 65536);
        }
        for size in [LARGEST_IO_SIZE + 4096, 16 * 1024 * 1024, usize::MAX - 4095] {
            let err = refused(file.set_max_io_size(size));
            assert_message(
                &err,
                &format!("size {size} is above 8384512, the largest size of one I/O"),
            );
            assert_eq!(file.get_max_io_size(), 65536);
        }
    }
}

#[tokio::test]
async fn the_group_commit_size_and_the_chunk_size_are_what_was_set() {
    let upper = Upper::new();
    let file = create_file_rw(upper.info(RwLayout::HybridLogStructured, MIB))
        .await
        .unwrap();

    file.set_index_group_commit(0).unwrap();
    assert_eq!(file.get_index_group_commit_size(), 0);
    assert_eq!(file.get_prealloc_chunk_size(), 0);

    file.set_prealloc_chunk_size(16 * MIB);
    assert_eq!(file.get_prealloc_chunk_size(), 16 * MIB);
    assert_eq!(file.get_index_group_commit_size(), 0);
    file.set_prealloc_chunk_size(0);
    assert_eq!(file.get_prealloc_chunk_size(), 0);
    assert_eq!(file.get_max_io_size(), DEFAULT_IO_SIZE);
}

#[tokio::test]
async fn index_gives_the_index_of_the_file_and_not_a_copy() {
    let upper = Upper::new();
    let file = create_file_rw(upper.info(RwLayout::LogStructured, MIB))
        .await
        .unwrap();

    let index = file.index();
    assert!(Arc::ptr_eq(&index, &file.index()));
    let mapping = SegmentMapping::new(8, 8, 8, false, 0);
    index.write().await.insert(mapping).unwrap();
    assert_eq!(mappings_of(&file).await, [mapping]);
}
