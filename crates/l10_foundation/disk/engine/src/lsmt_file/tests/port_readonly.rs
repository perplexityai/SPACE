//! Tests of the read-only layer file and of the functions of `stack.rs` that open and stack
//! sealed layers, beyond the upstream tests of `carried_readonly.rs`. Each test writes its
//! sealed layers by hand: the header at 0,
//! the data, the index records, padded with 0xff to a sector and then with zeros to 4096
//! bytes, and the trailer of 4096 bytes.

use super::port_readwrite_open::{MIB, Upper, assert_message, refused};
use super::sealed::{layer_of, layers_of, open_file_index, open_file_ro, open_files_ro};
use crate::lsmt_file::SealedLayer;
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{FileErrorKind, Result, bail};
use crate::lsmt_file::helper::{load_index_and_reset_tags, try_vec_with_capacity};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::readonly::read_step;
use crate::lsmt_file::types::MAX_SEALED_INDEX_MAPPINGS;
use crate::lsmt_file::{
    BoundedOpenError, MappingsRefused, open_files_ro_within, stack_on_files_ro,
};
use crate::lsmt_file::{
    DataStat, LSMTFile, LSMTFileType, LSMTReadOnlyFile, MAX_STACK_LAYERS, RwLayout, is_lsmt,
    stack_files, stack_files_unchecked,
};
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer};
use crate::lsmt_index::index::{ReadOnlyIndex, Segment, SegmentMapping};
use async_trait::async_trait;
use bytes::Bytes;
use std::error::Error;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::TempDir;
use uuid::Uuid;
use zerocopy::little_endian::U64;
use zerocopy::{FromBytes, IntoBytes};

const SECTOR: u64 = 512;
// The sizes of one record of an index in the file and of one mapping in memory.
const _: () = assert!(size_of::<DiskSegmentMapping>() == 16 && size_of::<SegmentMapping>() == 32);
const BLOCK: usize = 4096;
const TIB: u64 = 1 << 40;

/// The message of an error and of each error under it.
pub(super) fn chain(err: &dyn Error) -> String {
    let mut text = err.to_string();
    let mut source = err.source();
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    text
}

fn block_of(bytes: &HeaderTrailer) -> Vec<u8> {
    let mut block = bytes.as_bytes().to_vec();
    block.resize(BLOCK, 0);
    block
}

pub(super) fn uuid_field(uuid: Uuid) -> [u8; 37] {
    let mut field = [0; 37];
    field[..36].copy_from_slice(uuid.hyphenated().to_string().as_bytes());
    field
}

/// The bytes of a sealed layer. `data` follows the header, so its first byte is sector 8
/// of the file; `records` are the index as it stands on the disk.
pub(super) fn sealed_bytes(
    virtual_size: u64,
    data: &[u8],
    records: &[SegmentMapping],
    uuid: Uuid,
    parent: Option<Uuid>,
) -> Vec<u8> {
    let mut header = HeaderTrailer::new();
    header.set_header();
    header.set_data_file();
    header.virtual_size = U64::new(virtual_size);
    header.uuid = uuid_field(uuid);
    header.parent_uuid = parent.map_or([0; 37], uuid_field);

    let mut trailer = header;
    trailer.set_trailer();
    trailer.set_sealed();
    trailer.index_offset = U64::new((BLOCK + data.len()) as u64);
    trailer.index_size = U64::new(records.len() as u64);

    let mut bytes = block_of(&header);
    bytes.extend_from_slice(data);
    for record in records {
        bytes.extend_from_slice(DiskSegmentMapping::from_memory(record).unwrap().as_bytes());
    }
    // `close_seal` of the source pads the records to a sector with 0xff, and then the file
    // to a block with zeros.
    let records_end = bytes.len();
    let index_len = records_end - (BLOCK + data.len());
    bytes.resize(
        records_end + index_len.next_multiple_of(SECTOR as usize) - index_len,
        0xff,
    );
    bytes.resize(bytes.len().next_multiple_of(BLOCK), 0);
    bytes.extend(block_of(&trailer));
    bytes
}

pub(super) fn file_of(dir: &TempDir, name: &str, bytes: &[u8]) -> Arc<LocalFile> {
    let path = dir.path().join(format!("{name}.data"));
    std::fs::write(&path, bytes).unwrap();
    Arc::new(LocalFile::builder().open(path).unwrap())
}

/// A sealed layer with the bytes of each write at its offset.
fn layer(
    dir: &TempDir,
    name: &str,
    virtual_size: u64,
    writes: &[(u64, &[u8])],
    uuid: Uuid,
    parent: Option<Uuid>,
) -> Arc<LocalFile> {
    let mut data = Vec::new();
    let mut records = Vec::new();
    for (offset, bytes) in writes {
        records.push(SegmentMapping::new(
            offset / SECTOR,
            u32::try_from(bytes.len() as u64 / SECTOR).unwrap(),
            (BLOCK + data.len()) as u64 / SECTOR,
            false,
            0,
        ));
        data.extend_from_slice(bytes);
    }
    records.sort_by_key(SegmentMapping::offset);
    file_of(
        dir,
        name,
        &sealed_bytes(virtual_size, &data, &records, uuid, parent),
    )
}

pub(super) fn write_layer_of(
    dir: &TempDir,
    name: &str,
    virtual_size: u64,
    writes: &[(u64, &[u8])],
) -> Arc<LocalFile> {
    layer(dir, name, virtual_size, writes, Uuid::now_v7(), None)
}

/// A sealed layer with one block of one byte value at each offset.
pub(super) fn write_layer(
    dir: &TempDir,
    name: &str,
    virtual_size: u64,
    writes: &[(u64, u8)],
    uuid: Uuid,
    parent: Option<Uuid>,
) -> Arc<LocalFile> {
    let blocks: Vec<(u64, Vec<u8>)> = writes
        .iter()
        .map(|&(offset, byte)| (offset, vec![byte; BLOCK]))
        .collect();
    let writes: Vec<(u64, &[u8])> = blocks
        .iter()
        .map(|(offset, bytes)| (*offset, bytes.as_slice()))
        .collect();
    layer(dir, name, virtual_size, &writes, uuid, parent)
}

/// A layer of `blocks` blocks that are each their own read: the data stands in the file in
/// the reverse of the order of the image. Block `n` holds the byte `n + 1`.
pub(super) fn fragmented(dir: &TempDir, blocks: usize) -> Arc<LocalFile> {
    let mut data = Vec::new();
    let mut records = Vec::new();
    for n in (0..blocks).rev() {
        records.push(SegmentMapping::new(
            (n * BLOCK) as u64 / SECTOR,
            8,
            (BLOCK + data.len()) as u64 / SECTOR,
            false,
            0,
        ));
        data.extend(vec![u8::try_from(n + 1).unwrap(); BLOCK]);
    }
    records.reverse();
    let size = (blocks * BLOCK) as u64;
    file_of(
        dir,
        "fragmented",
        &sealed_bytes(size, &data, &records, Uuid::now_v7(), None),
    )
}

pub(super) fn fragmented_content(blocks: usize) -> Vec<u8> {
    (0..blocks)
        .flat_map(|n| vec![u8::try_from(n + 1).unwrap(); BLOCK])
        .collect()
}

/// Counts the reads that are in flight at one time, and can fail one of them.
pub(super) struct TrackingFile {
    inner: Arc<dyn VirtualFile>,
    now: AtomicUsize,
    pub(super) peak: AtomicUsize,
    pub(super) done: AtomicUsize,
    pub(super) fail_at: AtomicUsize,
}

impl TrackingFile {
    pub(super) fn new(inner: Arc<dyn VirtualFile>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            now: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            done: AtomicUsize::new(0),
            fail_at: AtomicUsize::new(usize::MAX),
        })
    }
}

#[async_trait]
impl VirtualFile for TrackingFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        let now = self.now.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        if offset == self.fail_at.load(Ordering::SeqCst) as u64 {
            self.now.fetch_sub(1, Ordering::SeqCst);
            bail!("the read at {offset} fails");
        }
        tokio::task::yield_now().await;
        let read = self.inner.read_at_into(offset, dst).await;
        self.now.fetch_sub(1, Ordering::SeqCst);
        self.done.fetch_add(1, Ordering::SeqCst);
        read
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }
}

/// Answers late: each `read_at`, `read_at_into` and `size` first gives up its turn
/// `yields` times, so of the layers that load together the one with the fewest ends first.
struct LateFile {
    inner: Arc<dyn VirtualFile>,
    yields: usize,
}

impl LateFile {
    async fn wait(&self) {
        for _ in 0..self.yields {
            tokio::task::yield_now().await;
        }
    }
}

#[async_trait]
impl VirtualFile for LateFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.wait().await;
        self.inner.read_at(offset, len).await
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.wait().await;
        self.inner.read_at_into(offset, dst).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.wait().await;
        self.inner.size().await
    }
}

async fn read_all(file: &dyn VirtualFile) -> Vec<u8> {
    let size = usize::try_from(file.size().await.unwrap()).unwrap();
    let mut dst = vec![0xFF; size];
    assert_eq!(file.read_at_into(0, &mut dst).await.unwrap(), size);
    assert_eq!(file.read_at(0, size).await.unwrap().as_ref(), dst);
    dst
}

pub(super) fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|n| (n % 251) as u8 + 1).collect()
}

// ---------------------------------------------------------------------------
// One layer
// ---------------------------------------------------------------------------

#[test]
fn a_layer_written_by_hand_has_the_layout_of_a_sealed_file() {
    let records = [SegmentMapping::new(0, 8, 8, false, 0)];
    let bytes = sealed_bytes(8192, &[1; BLOCK], &records, Uuid::now_v7(), None);
    let index = 2 * BLOCK;
    let records_end = index + 16;
    let sector_end = index + SECTOR as usize;
    let trailer = 3 * BLOCK;
    assert_eq!(bytes.len(), trailer + BLOCK);
    assert!(bytes[records_end..sector_end].iter().all(|&b| b == 0xff));
    assert!(bytes[sector_end..trailer].iter().all(|&b| b == 0));
    let (found, _) = HeaderTrailer::read_from_prefix(&bytes[trailer..]).unwrap();
    assert!(found.is_trailer() && found.is_sealed());
    assert_eq!(found.index_offset.get(), index as u64);
    assert_eq!(found.index_size.get(), 1);
}

#[tokio::test]
async fn open_file_ro_gives_the_data_and_the_holes_of_a_sealed_layer() {
    let dir = TempDir::new().unwrap();
    let uuid = Uuid::now_v7();
    let data = pattern(8192);
    let file = layer(&dir, "one", 65536, &[(8192, &data)], uuid, None);
    let ro = open_file_ro(file.clone()).await.unwrap();

    let mut expected = vec![0; 65536];
    expected[8192..16384].copy_from_slice(&data);
    assert_eq!(read_all(&ro).await, expected);
    assert_eq!(ro.size().await.unwrap(), 65536);
    assert_eq!(ro.read_at(65536 - 512, 4096).await.unwrap().len(), 512);
    assert!(ro.read_at(65536, 512).await.unwrap().is_empty());
    assert!(ro.read_at(0, 0).await.unwrap().is_empty());
    assert_eq!(ro.read_at_into(65536, &mut [1; 512]).await.unwrap(), 0);
    assert_eq!(ro.read_at_into(0, &mut []).await.unwrap(), 0);

    assert_eq!(ro.file_type(), LSMTFileType::ReadOnly);
    assert_eq!(ro.get_uuid(0).unwrap(), uuid);
    assert_message(&refused(ro.get_uuid(1)), "layer_idx 1 out of range");
    assert_eq!(ro.get_lower_files().len(), 1);
    let mapping = SegmentMapping::new(16, 16, 8, false, 0);
    assert_eq!(ro.index_view().unwrap().mappings(), [mapping]);
    let mut found = Vec::new();
    ro.index().lookup(Segment::new(0, 128), &mut found);
    assert_eq!(found, [mapping]);
}

#[tokio::test]
async fn a_read_only_file_refuses_a_write() {
    let dir = TempDir::new().unwrap();
    let file = write_layer(&dir, "one", 8192, &[(0, 7)], Uuid::now_v7(), None);
    let before = std::fs::read(dir.path().join("one.data")).unwrap();
    let ro = open_file_ro(file).await.unwrap();
    assert_message(
        &refused(ro.write_at(0, &[1; 512]).await),
        "File is read-only",
    );
    assert_eq!(std::fs::read(dir.path().join("one.data")).unwrap(), before);
}

#[tokio::test]
async fn a_read_of_a_part_of_a_sector_is_refused() {
    let dir = TempDir::new().unwrap();
    let file = write_layer(&dir, "one", 8192, &[(0, 7)], Uuid::now_v7(), None);
    let ro = open_file_ro(file).await.unwrap();
    for (offset, len) in [(1, 512), (0, 100)] {
        let err = refused(ro.read_at(offset, len).await);
        assert!(err.to_string().contains("align"), "{err}");
    }
}

#[tokio::test]
async fn a_read_only_layer_checks_the_length_asked_for_before_the_cut_to_the_size() {
    let dir = TempDir::new().unwrap();
    let file = write_layer_of(&dir, "one", SECTOR, &[(0, &[7; 512])]);
    let ro = open_file_ro(file).await.unwrap();
    for (offset, len) in [(0, 513), (513, 512)] {
        let text = format!("IO must be aligned to 512 bytes (offset: {offset}, len: {len})");
        assert_message(&refused(ro.read_at(offset, len).await), &text);
        let mut dst = vec![0; len];
        assert_message(&refused(ro.read_at_into(offset, &mut dst).await), &text);
    }
    assert_eq!(ro.read_at(0, 1024).await.unwrap(), &[7; 512][..]);
    let mut dst = [0; 1024];
    assert_eq!(ro.read_at_into(0, &mut dst).await.unwrap(), 512);
    assert_eq!(dst[..512], [7; 512]);
    for offset in [0, 1] {
        assert!(ro.read_at(offset, 0).await.unwrap().is_empty());
        assert_eq!(ro.read_at_into(offset, &mut []).await.unwrap(), 0);
    }
}

#[tokio::test]
async fn a_layer_that_is_not_sealed_is_not_opened_read_only() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let data: Arc<dyn VirtualFile> = upper.data.clone();
    assert!(open_file_ro(data.clone()).await.map(drop).is_err());
    assert!(open_file_index(data.clone()).await.map(drop).is_err());
    assert_eq!(is_lsmt(data).await.unwrap(), 0);

    let dir = TempDir::new().unwrap();
    let other: Arc<dyn VirtualFile> = file_of(&dir, "other", &[7; 8192]);
    assert!(open_file_ro(other.clone()).await.map(drop).is_err());
    assert_eq!(is_lsmt(other).await.unwrap(), 0);
}

#[tokio::test]
async fn is_lsmt_and_open_file_index_take_a_sealed_layer() {
    let dir = TempDir::new().unwrap();
    let file = write_layer(&dir, "one", 16384, &[(4096, 7)], Uuid::now_v7(), None);
    assert_eq!(is_lsmt(file.clone()).await.unwrap(), 1);
    let index = open_file_index(file).await.unwrap();
    assert_eq!(index.mappings(), [SegmentMapping::new(8, 8, 8, false, 0)]);
}

// ---------------------------------------------------------------------------
// max_io_size and the reads in flight
// ---------------------------------------------------------------------------

#[tokio::test]
async fn max_io_size_cuts_a_read_into_steps_with_the_same_bytes() {
    let dir = TempDir::new().unwrap();
    let data = pattern(16384);
    let file = write_layer_of(&dir, "one", 32768, &[(4096, &data)]);
    let tracking = TrackingFile::new(file);
    let ro = open_file_ro(tracking.clone()).await.unwrap();
    assert_eq!(ro.get_max_io_size(), 4 * 1024 * 1024);
    for size in [0, 512, 4097] {
        let text = format!("size {size} must be non-zero and aligned to 4K");
        assert_message(&refused(ro.set_max_io_size(size)), &text);
    }
    let whole = read_all(&ro).await;
    ro.set_max_io_size(4096).unwrap();
    assert_eq!(ro.get_max_io_size(), 4096);
    tracking.done.store(0, Ordering::SeqCst);
    assert_eq!(read_all(&ro).await, whole);
    // `read_all` reads twice, and each step with data is one read: four steps.
    assert_eq!(tracking.done.load(Ordering::SeqCst), 8);
}

#[tokio::test]
async fn the_reads_in_flight_are_at_most_the_setting() {
    let dir = TempDir::new().unwrap();
    let tracking = TrackingFile::new(fragmented(&dir, 20));
    let ro = open_file_ro(tracking.clone()).await.unwrap();
    assert_eq!(ro.get_max_concurrent_segment_reads(), 8);
    let mut dst = vec![0; 20 * BLOCK];
    for (setting, peak) in [(8, 8), (1, 1), (3, 3), (64, 20)] {
        ro.set_max_concurrent_segment_reads(setting).unwrap();
        assert_eq!(ro.get_max_concurrent_segment_reads(), setting);
        tracking.peak.store(0, Ordering::SeqCst);
        dst.fill(0);
        ro.read_at_into(0, &mut dst).await.unwrap();
        assert_eq!(dst, fragmented_content(20));
        assert_eq!(tracking.peak.load(Ordering::SeqCst), peak, "{setting}");
    }
}

#[tokio::test]
async fn zero_reads_in_flight_is_refused_and_keeps_the_setting() {
    let dir = TempDir::new().unwrap();
    let ro = open_file_ro(fragmented(&dir, 2)).await.unwrap();
    ro.set_max_concurrent_segment_reads(5).unwrap();
    assert_message(
        &refused(ro.set_max_concurrent_segment_reads(0)),
        "max concurrent segment reads must be non-zero",
    );
    assert_eq!(ro.get_max_concurrent_segment_reads(), 5);
}

#[tokio::test]
async fn two_extents_that_touch_in_the_image_and_in_the_file_are_one_read() {
    let dir = TempDir::new().unwrap();
    let layer = write_layer(
        &dir,
        "one",
        8192,
        &[(0, 1), (4096, 2)],
        Uuid::now_v7(),
        None,
    );
    let tracking = TrackingFile::new(layer);
    let ro = open_file_ro(tracking.clone()).await.unwrap();
    tracking.done.store(0, Ordering::SeqCst);
    let data = ro.read_at(0, 2 * BLOCK).await.unwrap();
    assert_eq!(data.as_ref(), [[1; BLOCK], [2; BLOCK]].concat());
    assert_eq!(tracking.done.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_failed_read_is_returned_after_the_other_reads_of_its_batch_end() {
    let dir = TempDir::new().unwrap();
    let tracking = TrackingFile::new(fragmented(&dir, 4));
    let ro = open_file_ro(tracking.clone()).await.unwrap();
    // The data of block 0 is the last of the four in the file.
    tracking.fail_at.store(4 * BLOCK, Ordering::SeqCst);
    tracking.done.store(0, Ordering::SeqCst);
    let err = refused(ro.read_at_into(0, &mut vec![0; 4 * BLOCK]).await);
    assert_message(&err, "the read at 16384 fails");
    assert_eq!(tracking.done.load(Ordering::SeqCst), 3);
}

// ---------------------------------------------------------------------------
// More than one layer
// ---------------------------------------------------------------------------

#[tokio::test]
async fn open_files_ro_gives_each_block_of_the_newest_layer_that_has_it() {
    let dir = TempDir::new().unwrap();
    let ids = [Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7()];
    let base = write_layer(
        &dir,
        "base",
        32768,
        &[(0, 1), (4096, 1), (8192, 1)],
        ids[0],
        None,
    );
    let mid = write_layer(&dir, "mid", 32768, &[(4096, 2), (8192, 2)], ids[1], None);
    let top = write_layer(&dir, "top", 32768, &[(8192, 3), (16384, 3)], ids[2], None);
    let ro = open_files_ro(&[base, mid, top]).await.unwrap();

    let mut expected = vec![0; 32768];
    for (block, byte) in [(0, 1), (1, 2), (2, 3), (4, 3)] {
        expected[block * BLOCK..(block + 1) * BLOCK].fill(byte);
    }
    assert_eq!(read_all(&ro).await, expected);
    // Layer 0 of a stack is the newest.
    for (layer, uuid) in ids.iter().rev().enumerate() {
        assert_eq!(ro.get_uuid(layer).unwrap(), *uuid);
    }
    assert_eq!(ro.get_lower_files().len(), 3);
}

#[tokio::test]
async fn open_files_ro_refuses_no_file_and_too_many_files() {
    assert_message(
        &refused(open_files_ro(&[]).await.map(drop)),
        "empty file list",
    );
    let dir = TempDir::new().unwrap();
    let one: Arc<dyn VirtualFile> = write_layer(&dir, "one", 8192, &[(0, 1)], Uuid::now_v7(), None);
    let files = vec![one; MAX_STACK_LAYERS + 1];
    assert_message(
        &refused(open_files_ro(&files).await.map(drop)),
        "too many layers: 256 > 255",
    );
    let ro = open_files_ro(&files[..MAX_STACK_LAYERS]).await.unwrap();
    assert_eq!(read_all(&ro).await[..BLOCK], [1; BLOCK]);
}

#[tokio::test]
async fn stack_on_files_ro_takes_no_layer_over_the_limit() {
    let dir = TempDir::new().unwrap();
    // Its own parent, so that it lies on itself, over a base that names none.
    let id = Uuid::now_v7();
    let base: Arc<dyn VirtualFile> = write_layer(&dir, "base", 8192, &[(0, 1)], id, None);
    let one: Arc<dyn VirtualFile> = write_layer(&dir, "one", 8192, &[(0, 1)], id, Some(id));
    let mut files = vec![one.clone(); MAX_STACK_LAYERS - 1];
    files[0] = base;
    let lower = open_files_ro(&files).await.unwrap();
    let layer = layer_of(one.clone()).await;
    let full = stack_on_files_ro(&lower, layer.clone()).await.unwrap();
    assert_eq!(full.get_lower_files().len(), MAX_STACK_LAYERS);

    let new = Arc::new(Counted(one, AtomicUsize::new(0)));
    let top = SealedLayer {
        file: new.clone(),
        proof: layer.proof,
    };
    assert_message(
        &refused(stack_on_files_ro(&full, top).await.map(drop)),
        "too many layers: 256 > 255",
    );
    assert_eq!(new.1.load(Ordering::SeqCst), 0, "the new file was read");
}

/// Without the check of the list this call never ends, so it has a time limit.
#[tokio::test]
async fn open_files_ro_of_no_file_ends_with_an_error() {
    let answer = tokio::time::timeout(std::time::Duration::from_secs(10), open_files_ro(&[]))
        .await
        .expect("the call did not end");
    assert_message(&refused(answer.map(drop)), "empty file list");
}

#[tokio::test]
async fn open_files_ro_names_the_layer_that_fails() {
    let dir = TempDir::new().unwrap();
    let good: Arc<dyn VirtualFile> =
        write_layer(&dir, "good", 8192, &[(0, 1)], Uuid::now_v7(), None);
    let no_layer: Arc<dyn VirtualFile> = file_of(&dir, "no", &[7; 8192]);
    let err = refused(open_files_ro(&[good.clone(), no_layer]).await.map(drop));
    assert_message(&err, "failed to read readonly layer 1 metadata");
    assert!(
        chain(&err).contains("header magic/type don't match"),
        "{}",
        chain(&err)
    );

    // A record of data that has the marker of no backing as its place.
    let mut bytes = sealed_bytes(
        8192,
        &[1; BLOCK],
        &[SegmentMapping::new(0, 8, 8, false, 0)],
        Uuid::now_v7(),
        None,
    );
    bytes[2 * BLOCK + 8..2 * BLOCK + 16].copy_from_slice(&((1_u64 << 55) - 1).to_le_bytes());
    let bad_index: Arc<dyn VirtualFile> = file_of(&dir, "bad", &bytes);
    let err = refused(open_files_ro(&[good, bad_index]).await.map(drop));
    assert_message(&err, "failed to load readonly layer 1 index");
    assert!(
        chain(&err).contains("is not below the no-backing marker"),
        "{}",
        chain(&err)
    );
}

// ---------------------------------------------------------------------------
// data_stat and seek_data
// ---------------------------------------------------------------------------

#[tokio::test]
async fn data_stat_and_seek_data_of_a_read_only_file_count_data_and_not_zeros() {
    let dir = TempDir::new().unwrap();
    let records = [
        SegmentMapping::new(8, 8, 8, false, 0),
        SegmentMapping::new(32, 8, 0, true, 0),
        SegmentMapping::new(64, 16, 16, false, 0),
    ];
    let bytes = sealed_bytes(65536, &pattern(3 * BLOCK), &records, Uuid::now_v7(), None);
    let ro = open_file_ro(file_of(&dir, "one", &bytes)).await.unwrap();
    let stat = DataStat {
        total_data_size: 3 * 4096,
        valid_data_size: 3 * 4096,
    };
    assert_eq!(ro.data_stat(), stat);
    let mut segments = Vec::new();
    assert_eq!(ro.seek_data(0, 65536, &mut segments).unwrap(), 2);
    assert_eq!(segments, [Segment::new(8, 8), Segment::new(64, 16)]);
    segments.clear();
    for (begin, end) in [(4096, 4096), (8192, 4096), (8192, 16384)] {
        assert_eq!(ro.seek_data(begin, end, &mut segments).unwrap(), 0);
    }
}

#[tokio::test]
async fn data_stat_and_seek_data_look_up_a_read_only_file_of_more_than_2_tib() {
    /// The first sector that one query of 32 bits does not reach from sector 0.
    const QUERY_END: u64 = (1 << 32) - 1;
    let dir = TempDir::new().unwrap();
    let records = [
        SegmentMapping::new(0, 8, 8, false, 0),
        SegmentMapping::new(QUERY_END + 8, 8, 16, false, 0),
    ];
    let bytes = sealed_bytes(4 * TIB, &pattern(2 * BLOCK), &records, Uuid::now_v7(), None);
    let ro = open_file_ro(file_of(&dir, "one", &bytes)).await.unwrap();
    assert_eq!(ro.data_stat().valid_data_size, 2 * 4096);
    let mut segments = Vec::new();
    assert_eq!(ro.seek_data(0, 4 * TIB, &mut segments).unwrap(), 2);
    assert_eq!(
        segments,
        [Segment::new(0, 8), Segment::new(QUERY_END + 8, 8)]
    );
}

// ---------------------------------------------------------------------------
// stack_files
// ---------------------------------------------------------------------------

#[tokio::test]
async fn stack_files_refuses_a_write_file_of_virtual_size_0() {
    let dir = TempDir::new().unwrap();
    let base = write_layer(&dir, "base", 32768, &[(0, 1)], Uuid::now_v7(), None);
    let lower = open_files_ro(&[base]).await.unwrap();
    let upper = Upper::created(RwLayout::LogStructured, 0).await;
    let file = upper.open(vec![]).await.unwrap();
    assert_message(
        &refused(stack_files_unchecked(file, &lower).await.map(drop)),
        "stack_files: the virtual size of the write file is 0; create the write file with \
         the virtual size of the volume",
    );
}

#[tokio::test]
async fn stack_files_reads_the_lower_layers_and_writes_the_write_file() {
    let dir = TempDir::new().unwrap();
    let ids = [Uuid::now_v7(), Uuid::now_v7()];
    let base = write_layer(&dir, "base", MIB, &[(0, 1), (4096, 1)], ids[0], None);
    let top = write_layer(&dir, "top", MIB, &[(4096, 2)], ids[1], Some(ids[0]));
    let lower = open_files_ro(&[base, top]).await.unwrap();
    let upper = Upper::created_over(RwLayout::LogStructured, 2 * MIB, ids[1]).await;
    let file = upper.open(vec![]).await.unwrap();
    file.set_max_io_size(8192).unwrap();
    file.set_prealloc_chunk_size(MIB);
    let group_commit_size = file.get_index_group_commit_size();
    let uuid = file.get_uuid(0).unwrap();

    let stacked = stack_files(file, &lower).await.unwrap();
    assert_eq!(stacked.size().await.unwrap(), 2 * MIB);
    assert_eq!(stacked.get_max_io_size(), 8192);
    assert_eq!(stacked.get_index_group_commit_size(), group_commit_size);
    assert_eq!(stacked.get_prealloc_chunk_size(), MIB);
    // The lower layers newest first, then the write file.
    assert_eq!(stacked.get_uuid(0).unwrap(), ids[1]);
    assert_eq!(stacked.get_uuid(1).unwrap(), ids[0]);
    assert_eq!(stacked.get_uuid(2).unwrap(), uuid);

    assert_eq!(stacked.read_at(0, 4096).await.unwrap()[..], [1; BLOCK]);
    assert_eq!(stacked.read_at(4096, 4096).await.unwrap()[..], [2; BLOCK]);
    stacked.write_at(0, &[3; BLOCK]).await.unwrap();
    assert_eq!(stacked.read_at(0, 4096).await.unwrap()[..], [3; BLOCK]);
    assert_eq!(lower.read_at(0, 4096).await.unwrap()[..], [1; BLOCK]);
}

#[tokio::test]
async fn stack_files_with_check_order_takes_one_lower_layer() {
    let dir = TempDir::new().unwrap();
    let id = Uuid::now_v7();
    let base = write_layer(&dir, "base", MIB, &[(0, 1)], id, None);
    let lower = open_files_ro(&[base]).await.unwrap();
    let upper = Upper::created_over(RwLayout::LogStructured, MIB, id).await;
    let file = upper.open(vec![]).await.unwrap();
    let stacked = stack_files(file, &lower).await.unwrap();
    assert_eq!(stacked.read_at(0, 4096).await.unwrap()[..], [1; BLOCK]);
}

#[tokio::test]
async fn stack_files_with_check_order_takes_a_right_chain_of_three_layers() {
    let dir = TempDir::new().unwrap();
    let ids = [Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7()];
    let base = write_layer(&dir, "base", MIB, &[(0, 1)], ids[0], None);
    let mid = write_layer(&dir, "mid", MIB, &[(4096, 2)], ids[1], Some(ids[0]));
    let top = write_layer(&dir, "top", MIB, &[(8192, 3)], ids[2], Some(ids[1]));
    let lower = open_files_ro(&[base, mid, top]).await.unwrap();
    let upper = Upper::created_over(RwLayout::LogStructured, MIB, ids[2]).await;
    let file = upper.open(vec![]).await.unwrap();
    let stacked = stack_files(file, &lower).await.unwrap();
    for (offset, byte) in [(0, 1), (4096, 2), (8192, 3)] {
        assert_eq!(
            stacked.read_at(offset, 4096).await.unwrap()[..],
            [byte; BLOCK]
        );
    }
}

/// One lower layer has no pair to compare, so only the write file can tell that it is not
/// its parent.
#[tokio::test]
async fn stack_files_refuses_one_lower_layer_that_the_write_file_does_not_name() {
    let dir = TempDir::new().unwrap();
    let [parent, other] = [(); 2].map(|()| Uuid::now_v7());
    let lower = write_layer(&dir, "other", MIB, &[(0, 1)], other, None);
    let lower = open_files_ro(&[lower]).await.unwrap();
    let upper = Upper::created_over(RwLayout::LogStructured, MIB, parent).await;
    let file = upper.open(vec![]).await.unwrap();
    assert_message(
        &refused(stack_files(file, &lower).await.map(drop)),
        &format!(
            "parent uuid mismatch at the write file: it names {parent}, the newest lower layer \
             is {other}"
        ),
    );
}

#[tokio::test]
async fn stack_files_refuses_a_right_chain_that_the_write_file_does_not_name() {
    let dir = TempDir::new().unwrap();
    let [parent, base_id, top_id] = [(); 3].map(|()| Uuid::now_v7());
    let base = write_layer(&dir, "base", MIB, &[(0, 1)], base_id, None);
    let top = write_layer(&dir, "top", MIB, &[(4096, 2)], top_id, Some(base_id));
    let lower = open_files_ro(&[base, top]).await.unwrap();
    // The write file names a layer under the newest, or one that is not there.
    for named in [base_id, parent] {
        let upper = Upper::created_over(RwLayout::LogStructured, MIB, named).await;
        let file = upper.open(vec![]).await.unwrap();
        assert_message(
            &refused(stack_files(file, &lower).await.map(drop)),
            &format!(
                "parent uuid mismatch at the write file: it names {named}, the newest lower \
                 layer is {top_id}"
            ),
        );
    }
}

#[tokio::test]
async fn stack_files_refuses_a_missing_identity() {
    let dir = TempDir::new().unwrap();
    let base = write_layer(&dir, "base", MIB, &[(0, 1)], Uuid::now_v7(), None);
    let lower = open_files_ro(&[base]).await.unwrap();
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    assert_message(
        &refused(stack_files(file, &lower).await.map(drop)),
        "the write file names no parent",
    );
}

#[tokio::test]
async fn open_files_ro_keeps_the_order_of_the_layers_when_an_older_layer_answers_late() {
    // The yields of base, mid and top. In the first case the layers end in the reverse of
    // the order in which they are given, in the second the newest ends last.
    for yields in [[9, 5, 1], [5, 1, 9]] {
        let dir = TempDir::new().unwrap();
        let ids = [Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7()];
        let late = |name, size, own, byte, id, yields| -> Arc<dyn VirtualFile> {
            let inner = write_layer(&dir, name, size, &[(0, byte), (own, byte)], id, None);
            Arc::new(LateFile { inner, yields })
        };
        let base = late("base", MIB, 4096, 1, ids[0], yields[0]);
        let mid = late("mid", 2 * MIB, 8192, 2, ids[1], yields[1]);
        let top = late("top", 3 * MIB, 12288, 3, ids[2], yields[2]);

        let file = open_files_ro(&[base, mid, top]).await.unwrap();

        let newest_first = [0, 1, 2].map(|layer| file.get_uuid(layer).unwrap());
        assert_eq!(newest_first, [ids[2], ids[1], ids[0]], "{yields:?}");
        assert_eq!(file.size().await.unwrap(), 3 * MIB, "{yields:?}");
        for (offset, byte) in [(0, 3), (4096, 1), (8192, 2), (12288, 3)] {
            assert_eq!(
                file.read_at(offset, 4096).await.unwrap()[..],
                [byte; BLOCK],
                "{yields:?} at {offset}"
            );
        }
    }
}

/// A sealed layer whose header gives `parent_field` as its parent, whatever it holds.
fn layer_with_parent_field(dir: &TempDir, name: &str, parent_field: &[u8]) -> Arc<LocalFile> {
    let mut bytes = sealed_bytes(MIB, &[], &[], Uuid::now_v7(), None);
    let at = std::mem::offset_of!(HeaderTrailer, parent_uuid);
    let trailer = bytes.len() - BLOCK;
    for block in [0, trailer] {
        bytes[block + at..block + at + parent_field.len()].copy_from_slice(parent_field);
    }
    file_of(dir, name, &bytes)
}

/// Stacks a new write file that names the newest of `layers`, given oldest first, as its
/// parent.
async fn stack_checked(layers: &[Arc<dyn VirtualFile>]) -> Result<()> {
    let lower = open_files_ro(layers).await.unwrap();
    let newest = lower.get_uuid(0).unwrap();
    let upper = Upper::created_over(RwLayout::LogStructured, MIB, newest).await;
    let file = upper.open(vec![]).await.unwrap();
    stack_files(file, &lower).await.map(drop)
}

#[tokio::test]
async fn stack_files_with_check_order_refuses_two_lower_layers_in_the_wrong_order() {
    let dir = TempDir::new().unwrap();
    let [absent_id, mid_id, top_id] = [(); 3].map(|()| Uuid::now_v7());

    // A layer and the layer under it that has no parent of its own.
    let base = write_layer(&dir, "base", MIB, &[(0, 1)], mid_id, None);
    let top = write_layer(&dir, "top", MIB, &[(4096, 2)], top_id, Some(mid_id));
    assert_message(
        &refused(stack_checked(&[top, base]).await),
        "layer 0 names no parent: its parent uuid field is empty, no uuid or the nil uuid, \
         and a layer lies under it",
    );

    // Two layers of a longer chain, so that both have a parent.
    let mid = write_layer(&dir, "mid", MIB, &[(0, 1)], mid_id, Some(absent_id));
    let top = write_layer(&dir, "newest", MIB, &[(4096, 2)], top_id, Some(mid_id));
    assert_message(
        &refused(stack_checked(&[top, mid]).await),
        &format!("parent uuid mismatch at layer 1: got {top_id}, expected {absent_id}"),
    );
}

#[tokio::test]
async fn stack_files_with_check_order_takes_a_right_pair() {
    let dir = TempDir::new().unwrap();
    let [base_id, top_id] = [(); 2].map(|()| Uuid::now_v7());
    let base = write_layer(&dir, "base", MIB, &[(0, 1)], base_id, None);
    let top = write_layer(&dir, "top", MIB, &[(4096, 2)], top_id, Some(base_id));
    stack_checked(&[base, top]).await.unwrap();
}

#[tokio::test]
async fn stack_files_with_check_order_refuses_a_wrong_parent_of_the_newest_lower_layer() {
    let dir = TempDir::new().unwrap();
    let [base_id, mid_id, top_id, wrong_id] = [(); 4].map(|()| Uuid::now_v7());
    let base = write_layer(&dir, "base", MIB, &[(0, 1)], base_id, None);
    let mid = write_layer(&dir, "mid", MIB, &[(4096, 2)], mid_id, Some(base_id));
    let top = write_layer(&dir, "top", MIB, &[(8192, 3)], top_id, Some(wrong_id));
    assert_message(
        &refused(stack_checked(&[base, mid, top]).await),
        &format!("parent uuid mismatch at layer 1: got {mid_id}, expected {wrong_id}"),
    );
}

#[tokio::test]
async fn stack_files_with_check_order_refuses_an_empty_parent_field_over_a_layer() {
    let dir = TempDir::new().unwrap();
    let base = write_layer(&dir, "base", MIB, &[(0, 1)], Uuid::now_v7(), None);
    let top = layer_with_parent_field(&dir, "top", &[0; 37]);
    assert_message(
        &refused(stack_checked(&[base, top]).await),
        "layer 0 names no parent: its parent uuid field is empty, no uuid or the nil uuid, \
         and a layer lies under it",
    );
}

#[tokio::test]
async fn stack_files_with_check_order_refuses_a_parent_field_that_is_no_uuid() {
    let dir = TempDir::new().unwrap();
    let base = write_layer(&dir, "base", MIB, &[(0, 1)], Uuid::now_v7(), None);
    let top = layer_with_parent_field(&dir, "top", b"not-a-uuid");
    assert_message(
        &refused(stack_checked(&[base, top]).await),
        "layer 0 names no parent: its parent uuid field is empty, no uuid or the nil uuid, \
         and a layer lies under it",
    );
}

/// A layer whose parent field holds the nil uuid, over a layer. The oldest is first.
fn nil_parent_over_a_layer(dir: &TempDir) -> [Arc<dyn VirtualFile>; 2] {
    let base = write_layer(dir, "base", MIB, &[(0, 1)], Uuid::now_v7(), None);
    let nil = Some(Uuid::nil());
    let top = write_layer(dir, "top", MIB, &[(4096, 2)], Uuid::now_v7(), nil);
    [base, top]
}

#[tokio::test]
async fn stack_files_with_check_order_refuses_the_nil_uuid_as_a_parent() {
    let dir = TempDir::new().unwrap();
    assert_message(
        &refused(stack_checked(&nil_parent_over_a_layer(&dir)).await),
        "layer 0 names no parent: its parent uuid field is empty, no uuid or the nil uuid, \
         and a layer lies under it",
    );
}

#[tokio::test]
async fn stack_files_without_check_order_takes_the_nil_uuid_as_a_parent() {
    let dir = TempDir::new().unwrap();
    let lower = open_files_ro(&nil_parent_over_a_layer(&dir)).await.unwrap();
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    let stacked = stack_files_unchecked(file, &lower).await.unwrap();
    for (offset, byte) in [(0, 1), (4096, 2)] {
        assert_eq!(
            stacked.read_at(offset, 4096).await.unwrap()[..],
            [byte; BLOCK]
        );
    }
}

/// The parent of a layer stands in its first and in its last block, and an open wants the two
/// the same.
#[tokio::test]
async fn stack_files_with_check_order_compares_the_parent_of_the_last_block() {
    let dir = TempDir::new().unwrap();
    let [base_id, wrong_id] = [(); 2].map(|()| Uuid::now_v7());
    let base = write_layer(&dir, "base", MIB, &[(0, 1)], base_id, None);
    let top = |name, first: Uuid, last: Uuid| {
        let mut bytes = sealed_bytes(MIB, &[], &[], Uuid::now_v7(), Some(last));
        let at = std::mem::offset_of!(HeaderTrailer, parent_uuid);
        bytes[at..at + 37].copy_from_slice(&uuid_field(first));
        file_of(&dir, name, &bytes)
    };

    // An open refuses a layer whose two blocks name different parents, so the order check
    // is never asked about one.
    for (name, first, last) in [
        ("right_last", wrong_id, base_id),
        ("wrong_last", base_id, wrong_id),
    ] {
        let layers: [Arc<dyn VirtualFile>; 2] = [base.clone(), top(name, first, last)];
        assert_eq!(
            chain(&refused(open_files_ro(&layers).await.map(drop))),
            "failed to read readonly layer 1 metadata: the header and the trailer of the \
             layer differ in the parent uuid",
        );
    }
}

// ---------------------------------------------------------------------------
// the place and the count of the index of a sealed layer
// ---------------------------------------------------------------------------

const HEADER: u64 = BLOCK as u64;

/// The layer of [`moved_index`] has its header, its data, its index and its trailer at
/// the blocks 0, 1, 2 and 3. This place gives one record that ends one byte too late.
const ONE_BYTE_LATE: u64 = 3 * HEADER - 15;
const LATE: &str = "sealed layer index ends at 12289, past the start of the trailer block 12288";

/// A sealed layer of one mapping and a block of zero data, with the place and the count
/// of its index as its trailer gives them set to these.
fn moved_index(index_offset: u64, index_size: u64) -> Vec<u8> {
    let records = [SegmentMapping::new(0, 8, 8, false, 0)];
    let mut bytes = sealed_bytes(8192, &[0; BLOCK], &records, Uuid::now_v7(), None);
    let at = bytes.len() - BLOCK;
    let (mut trailer, _) = HeaderTrailer::read_from_prefix(&bytes[at..]).unwrap();
    trailer.index_offset = U64::new(index_offset);
    trailer.index_size = U64::new(index_size);
    bytes[at..].copy_from_slice(&block_of(&trailer));
    bytes
}

/// A file that has only its header and its trailer, at the two ends of the size that it
/// reports. It keeps each read, and a read of anything else fails.
struct Hollow {
    size: u64,
    header: Vec<u8>,
    trailer: Vec<u8>,
    reads: Mutex<Vec<(u64, usize)>>,
}

impl Hollow {
    fn new(size: u64, index_offset: u64, index_size: u64) -> Arc<Self> {
        let bytes = moved_index(index_offset, index_size);
        Arc::new(Self {
            size,
            header: bytes[..BLOCK].to_vec(),
            trailer: bytes[bytes.len() - BLOCK..].to_vec(),
            reads: Mutex::default(),
        })
    }
}

#[async_trait]
impl VirtualFile for Hollow {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.reads.lock().unwrap().push((offset, len));
        let block = if offset == 0 {
            &self.header
        } else if offset == self.size - HEADER {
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
        Ok(self.size)
    }
}

fn above_the_top(count: u64) -> String {
    format!(
        "index size overflow: sealed layer index has {count} mappings, more than the limit \
         {MAX_SEALED_INDEX_MAPPINGS}"
    )
}

#[tokio::test]
async fn open_file_ro_refuses_an_index_inside_the_header_block() {
    let dir = TempDir::new().unwrap();
    let file = file_of(&dir, "early", &moved_index(HEADER - 1, 1));
    let err = refused(open_file_ro(file).await.map(drop));
    assert_message(
        &err,
        "sealed layer index starts at 4095, inside the header block",
    );
}

#[tokio::test]
async fn open_file_ro_refuses_an_index_that_runs_into_the_trailer_block() {
    let dir = TempDir::new().unwrap();
    let file = file_of(&dir, "late", &moved_index(ONE_BYTE_LATE, 1));
    assert_message(&refused(open_file_ro(file).await.map(drop)), LATE);
}

#[tokio::test]
async fn open_file_index_refuses_an_index_that_runs_into_the_trailer_block() {
    let dir = TempDir::new().unwrap();
    let file = file_of(&dir, "late", &moved_index(ONE_BYTE_LATE, 1));
    assert_message(&refused(open_file_index(file).await.map(drop)), LATE);
}

#[tokio::test]
async fn open_files_ro_refuses_an_index_that_runs_into_the_trailer_block() {
    let dir = TempDir::new().unwrap();
    let good: Arc<dyn VirtualFile> =
        write_layer(&dir, "good", 8192, &[(0, 1)], Uuid::now_v7(), None);
    let late: Arc<dyn VirtualFile> = file_of(&dir, "late", &moved_index(ONE_BYTE_LATE, 1));
    let err = refused(open_files_ro(&[good, late]).await.map(drop));
    assert_eq!(err.kind(), FileErrorKind::Other);
    assert_eq!(
        chain(&err),
        format!("failed to load readonly layer 1 index: {LATE}")
    );
}

#[tokio::test]
async fn open_file_index_refuses_a_file_shorter_than_a_header_and_a_trailer() {
    let dir = TempDir::new().unwrap();
    let bytes = moved_index(HEADER, 0);
    let file = file_of(&dir, "short", &bytes[bytes.len() - BLOCK..]);
    assert_message(
        &refused(open_file_index(file).await.map(drop)),
        "header magic/type don't match",
    );
}

#[tokio::test]
async fn an_index_count_above_the_top_is_refused_with_no_read_of_the_index() {
    let count = MAX_SEALED_INDEX_MAPPINGS + 1;
    let size = 2 * HEADER + count * 16 + HEADER;
    let hollow = Hollow::new(size, HEADER, count);
    let layer = layer_of(hollow.clone()).await;
    // Only the reads of the open are counted, not the one that made the proof.
    hollow.reads.lock().unwrap().clear();
    let err = refused(crate::lsmt_file::open_file_ro(layer).await.map(drop));
    assert_message(&err, &above_the_top(count));
    // The header block and the trailer block, and no byte of the index.
    let reads = hollow.reads.lock().unwrap();
    assert_eq!(*reads, [(0, BLOCK), (size - HEADER, BLOCK)]);
}

#[tokio::test]
async fn an_index_count_that_no_memory_holds_is_refused_by_the_top() {
    let count = (usize::MAX / 16) as u64;
    let hollow = Hollow::new(u64::MAX, HEADER, count);
    let err = refused(open_file_ro(hollow).await.map(drop));
    assert_message(&err, &above_the_top(count));
}

#[tokio::test]
async fn an_index_count_at_the_top_is_not_refused_by_the_top() {
    // The index ends 16 bytes into the trailer block, so the range refuses it.
    let size = HEADER + MAX_SEALED_INDEX_MAPPINGS * 16 + HEADER - 16;
    let hollow = Hollow::new(size, HEADER, MAX_SEALED_INDEX_MAPPINGS);
    let err = refused(open_file_ro(hollow).await.map(drop));
    assert_message(
        &err,
        &format!(
            "sealed layer index ends at {}, past the start of the trailer block {}",
            HEADER + MAX_SEALED_INDEX_MAPPINGS * 16,
            size - HEADER
        ),
    );
}

#[tokio::test]
async fn load_index_gives_an_error_when_the_memory_cannot_be_taken() {
    let file: Arc<dyn VirtualFile> = Hollow::new(u64::MAX, HEADER, 1);
    let count = usize::MAX / 16;
    let err = refused(load_index_and_reset_tags(&file, 0, count).await);
    assert_message(
        &err,
        &format!("cannot take {} bytes of memory for the index", count * 16),
    );
}

#[test]
fn room_for_more_bytes_than_memory_holds_is_an_error() {
    let text = "no memory for the bytes";
    let err = refused(try_vec_with_capacity::<u8>(usize::MAX, || text.to_string()));
    assert_message(&err, text);
}

#[test]
fn room_for_more_mappings_than_memory_holds_is_an_error() {
    let text = "no memory for the mappings";
    let count = usize::MAX / 16;
    let err = refused(try_vec_with_capacity::<SegmentMapping>(count, || {
        text.to_string()
    }));
    assert_message(&err, text);
}

#[tokio::test]
async fn a_sealed_layer_whose_index_ends_at_the_trailer_block_is_opened() {
    let dir = TempDir::new().unwrap();
    let mut bytes = moved_index(3 * HEADER - 16, 1);
    bytes.copy_within(2 * BLOCK..2 * BLOCK + 16, 3 * BLOCK - 16);
    let ro = open_file_ro(file_of(&dir, "last", &bytes)).await.unwrap();
    let mapping = SegmentMapping::new(0, 8, 8, false, 0);
    assert_eq!(ro.index_view().unwrap().mappings(), [mapping]);
}

#[tokio::test]
async fn a_sealed_layer_whose_index_starts_at_the_header_block_end_is_opened() {
    let dir = TempDir::new().unwrap();
    let records = [SegmentMapping::new(0, 8, 0, true, 0)];
    let bytes = sealed_bytes(8192, &[], &records, Uuid::now_v7(), None);
    let ro = open_file_ro(file_of(&dir, "first", &bytes)).await.unwrap();
    assert_eq!(ro.index_view().unwrap().mappings().len(), 1);
    assert_eq!(read_all(&ro).await, [0; 8192]);
}

/// A seal starts the index where the data ends, which need not be a multiple of 4096.
#[tokio::test]
async fn a_sealed_layer_whose_index_starts_after_one_sector_of_data_is_opened() {
    let dir = TempDir::new().unwrap();
    let records = [SegmentMapping::new(0, 1, 8, false, 0)];
    let bytes = sealed_bytes(8192, &[1; 512], &records, Uuid::now_v7(), None);
    let ro = open_file_ro(file_of(&dir, "sector", &bytes)).await.unwrap();
    assert_eq!(ro.index_view().unwrap().mappings(), records);
    let mut expected = [0; 8192];
    expected[..512].fill(1);
    assert_eq!(read_all(&ro).await, expected);
}

// ---------------------------------------------------------------------------
// what a read does after a failure, and which reads it joins
// ---------------------------------------------------------------------------

#[tokio::test]
async fn no_read_of_a_later_batch_or_step_starts_after_a_failed_read() {
    // The setting of `max_io_size`, that of the reads in flight, and the reads that end:
    // those that started in the batch of the failed read, without it.
    for (step, reads, done) in [
        (MIB as usize, 2, 1),
        (2 * BLOCK, 8, 1),
        (BLOCK, 8, 0),
        (MIB as usize, 1, 0),
    ] {
        let dir = TempDir::new().unwrap();
        let tracking = TrackingFile::new(fragmented(&dir, 6));
        let ro = open_file_ro(tracking.clone()).await.unwrap();
        ro.set_max_io_size(step).unwrap();
        ro.set_max_concurrent_segment_reads(reads).unwrap();
        // The data of block 0 is the last of the six in the file.
        tracking.fail_at.store(6 * BLOCK, Ordering::SeqCst);
        tracking.done.store(0, Ordering::SeqCst);
        let err = refused(ro.read_at_into(0, &mut vec![0; 6 * BLOCK]).await);
        assert_message(&err, "the read at 24576 fails");
        let ended = tracking.done.load(Ordering::SeqCst);
        assert_eq!(ended, done, "step {step}, reads {reads}");
    }
}

/// Fails each read of data at or after `from`, the one at `from + BLOCK` last in time.
struct FailingFile {
    inner: Arc<dyn VirtualFile>,
    from: AtomicUsize,
}

#[async_trait]
impl VirtualFile for FailingFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        let from = self.from.load(Ordering::SeqCst);
        if offset >= from as u64 {
            if offset == (from + BLOCK) as u64 {
                for _ in 0..4 {
                    tokio::task::yield_now().await;
                }
            }
            bail!("the read at {offset} fails");
        }
        self.inner.read_at_into(offset, dst).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }
}

#[tokio::test]
async fn of_two_failed_reads_the_first_in_the_order_of_the_image_is_returned() {
    let dir = TempDir::new().unwrap();
    let failing = Arc::new(FailingFile {
        inner: fragmented(&dir, 4),
        from: AtomicUsize::new(usize::MAX),
    });
    let ro = open_file_ro(failing.clone()).await.unwrap();
    // The data of the blocks 0 and 1 stands at 16384 and at 12288.
    failing.from.store(3 * BLOCK, Ordering::SeqCst);
    let err = refused(ro.read_at_into(0, &mut vec![0; 4 * BLOCK]).await);
    assert_message(&err, "the read at 16384 fails");
}

#[tokio::test]
async fn extents_of_two_layers_that_touch_in_the_image_and_in_their_files_are_two_reads() {
    let dir = TempDir::new().unwrap();
    // Block 0 stands at 4096 of the older file and block 1 at 8192 of the newer one.
    let base = write_layer(&dir, "base", 32768, &[(0, 1)], Uuid::now_v7(), None);
    let writes = [(5 * BLOCK as u64, 3), (BLOCK as u64, 2)];
    let top = write_layer(&dir, "top", 32768, &writes, Uuid::now_v7(), None);
    let base = TrackingFile::new(base);
    let top = TrackingFile::new(top);
    let ro = open_files_ro(&[base.clone(), top.clone()]).await.unwrap();
    base.done.store(0, Ordering::SeqCst);
    top.done.store(0, Ordering::SeqCst);
    let data = ro.read_at(0, 2 * BLOCK).await.unwrap();
    assert_eq!(data.as_ref(), [[1; BLOCK], [2; BLOCK]].concat());
    assert_eq!(base.done.load(Ordering::SeqCst), 1);
    assert_eq!(top.done.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn read_at_into_past_the_end_gives_the_bytes_up_to_it_and_leaves_the_rest() {
    let dir = TempDir::new().unwrap();
    let writes = [(0, 1), (BLOCK as u64, 2)];
    let layer = write_layer(&dir, "short", 8192, &writes, Uuid::now_v7(), None);
    let ro = open_file_ro(layer).await.unwrap();
    let mut dst = vec![0xEE; 2 * BLOCK];
    assert_eq!(ro.read_at_into(4096, &mut dst).await.unwrap(), BLOCK);
    assert_eq!(dst[..BLOCK], [2; BLOCK]);
    assert_eq!(dst[BLOCK..], [0xEE; BLOCK]);
}

#[tokio::test]
async fn read_at_into_writes_zeros_over_the_buffer_for_a_zeroed_mapping() {
    let dir = TempDir::new().unwrap();
    let records = [SegmentMapping::new(8, 8, 0, true, 0)];
    let bytes = sealed_bytes(3 * BLOCK as u64, &[], &records, Uuid::now_v7(), None);
    let ro = open_file_ro(file_of(&dir, "zeroed", &bytes)).await.unwrap();
    let mut dst = vec![0xAA; BLOCK];
    assert_eq!(ro.read_at_into(HEADER, &mut dst).await.unwrap(), BLOCK);
    assert_eq!(dst, [0; BLOCK]);
}

// ---------------------------------------------------------------------------
// the refusals of the opens
// ---------------------------------------------------------------------------

/// A good layer with the first byte of its header changed: its trailer stays good.
fn broken_header(dir: &TempDir) -> Arc<LocalFile> {
    let records = [SegmentMapping::new(0, 8, 8, false, 0)];
    let mut bytes = sealed_bytes(8192, &[1; BLOCK], &records, Uuid::now_v7(), None);
    bytes[0] ^= 0xff;
    file_of(dir, "broken", &bytes)
}

const BAD_HEADER: &str = "header magic/type don't match";

#[tokio::test]
async fn open_file_ro_refuses_a_bad_header_before_a_good_trailer() {
    let dir = TempDir::new().unwrap();
    let file = broken_header(&dir);
    assert_message(
        &refused(open_file_index(file.clone()).await.map(drop)),
        BAD_HEADER,
    );
    assert_message(&refused(open_file_ro(file).await.map(drop)), BAD_HEADER);
}

#[tokio::test]
async fn is_lsmt_gives_0_for_a_bad_header_before_a_good_trailer() {
    let dir = TempDir::new().unwrap();
    assert_eq!(is_lsmt(broken_header(&dir)).await.unwrap(), 0);
}

#[tokio::test]
async fn open_files_ro_refuses_a_bad_header_before_a_good_trailer() {
    let dir = TempDir::new().unwrap();
    let file: Arc<dyn VirtualFile> = broken_header(&dir);
    let err = refused(open_files_ro(&[file]).await.map(drop));
    assert_eq!(
        chain(&err),
        format!("failed to read readonly layer 0 metadata: {BAD_HEADER}")
    );
}

/// What a write file with a forged last block looks like: its header has one id and the
/// block at its end has another.
#[tokio::test]
async fn an_open_refuses_a_layer_whose_trailer_has_another_id_than_its_header() {
    let dir = TempDir::new().unwrap();
    let records = [SegmentMapping::new(0, 8, 8, false, 0)];
    let layer = |id| sealed_bytes(8192, &[1; BLOCK], &records, id, None);
    let mut bytes = layer(Uuid::now_v7());
    let other = layer(Uuid::now_v7());
    let end = bytes.len() - BLOCK;
    bytes[end..].copy_from_slice(&other[end..]);
    let file: Arc<dyn VirtualFile> = file_of(&dir, "spliced", &bytes);

    const REFUSAL: &str = "the header and the trailer of the layer differ in the uuid";
    assert_message(
        &refused(open_file_ro(file.clone()).await.map(drop)),
        REFUSAL,
    );
    let err = refused(open_files_ro(&[file]).await.map(drop));
    assert_eq!(
        chain(&err),
        format!("failed to read readonly layer 0 metadata: {REFUSAL}")
    );
}

/// A sealed layer whose index is `records`.
fn with_index(dir: &TempDir, records: &[SegmentMapping]) -> Arc<LocalFile> {
    let bytes = sealed_bytes(16384, &[1; 2 * BLOCK], records, Uuid::now_v7(), None);
    file_of(dir, "index", &bytes)
}

const BAD_LIST: &str = "mapping 1 is empty, starts before the previous ends, or ends past u64::MAX";

/// An index out of order, and one whose two records overlap.
fn bad_lists() -> [[SegmentMapping; 2]; 2] {
    [
        [
            SegmentMapping::new(8, 8, 16, false, 0),
            SegmentMapping::new(0, 8, 8, false, 0),
        ],
        [
            SegmentMapping::new(0, 16, 8, false, 0),
            SegmentMapping::new(8, 8, 16, false, 0),
        ],
    ]
}

#[tokio::test]
async fn open_file_ro_refuses_an_index_that_is_out_of_order_or_overlaps() {
    for records in bad_lists() {
        let dir = TempDir::new().unwrap();
        let file = with_index(&dir, &records);
        let err = refused(open_file_ro(file).await.map(drop));
        assert_eq!(chain(&err), BAD_LIST);
    }
}

#[tokio::test]
async fn open_files_ro_refuses_an_index_that_is_out_of_order_or_overlaps() {
    for records in bad_lists() {
        let dir = TempDir::new().unwrap();
        let file: Arc<dyn VirtualFile> = with_index(&dir, &records);
        let err = refused(open_files_ro(&[file]).await.map(drop));
        assert_eq!(
            chain(&err),
            format!("failed to load readonly layer 0 index: {BAD_LIST}")
        );
    }
}

#[tokio::test]
async fn open_file_index_refuses_an_index_that_is_out_of_order_or_overlaps() {
    for records in bad_lists() {
        let dir = TempDir::new().unwrap();
        let file = with_index(&dir, &records);
        let err = refused(open_file_index(file).await.map(drop));
        assert_eq!(chain(&err), BAD_LIST);
    }
}

/// How many loads of an index are in progress, and the most that were.
#[derive(Default)]
struct Loads {
    now: AtomicUsize,
    peak: AtomicUsize,
}

/// A sealed layer in memory. The read of its index gives up its turn many times, so
/// that every load that may run beside it has started before it ends.
struct MemLayer {
    bytes: Vec<u8>,
    loads: Arc<Loads>,
}

#[async_trait]
impl VirtualFile for MemLayer {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let start = usize::try_from(offset).unwrap();
        // The index stands between the header block and the trailer block.
        if start > 0 && start < self.bytes.len() - BLOCK {
            let now = self.loads.now.fetch_add(1, Ordering::SeqCst) + 1;
            self.loads.peak.fetch_max(now, Ordering::SeqCst);
            for _ in 0..100 {
                tokio::task::yield_now().await;
            }
            self.loads.now.fetch_sub(1, Ordering::SeqCst);
        }
        let end = self.bytes.len().min(start + len);
        Ok(Bytes::copy_from_slice(&self.bytes[start..end]))
    }

    async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
        bail!("no write");
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.bytes.len() as u64)
    }
}

#[tokio::test]
async fn a_stack_loads_32_indexes_at_one_time_and_no_more() {
    let loads = Arc::new(Loads::default());
    let records = [SegmentMapping::new(0, 8, 8, false, 0)];
    let files: Vec<Arc<dyn VirtualFile>> = (0..40)
        .map(|_| {
            let bytes = sealed_bytes(8192, &[1; BLOCK], &records, Uuid::now_v7(), None);
            let loads = loads.clone();
            Arc::new(MemLayer { bytes, loads }) as Arc<dyn VirtualFile>
        })
        .collect();
    open_files_ro(&files).await.unwrap();
    assert_eq!(loads.peak.load(Ordering::SeqCst), 32);
}

/// A good sealed layer whose size cannot be read.
struct NoSize(Arc<LocalFile>);

#[async_trait]
impl VirtualFile for NoSize {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.0.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.0.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        bail!("no size");
    }
}

#[tokio::test]
async fn is_lsmt_gives_0_when_the_size_cannot_be_read() {
    let dir = TempDir::new().unwrap();
    let file = write_layer(&dir, "one", 8192, &[(0, 7)], Uuid::now_v7(), None);
    assert_eq!(is_lsmt(file.clone()).await.unwrap(), 1);
    assert_eq!(is_lsmt(Arc::new(NoSize(file))).await.unwrap(), 0);
}

#[tokio::test]
async fn seek_data_returns_the_length_of_the_list_it_is_given() {
    let dir = TempDir::new().unwrap();
    let file = write_layer(&dir, "one", 16384, &[(4096, 7)], Uuid::now_v7(), None);
    let ro = open_file_ro(file).await.unwrap();
    let before = Segment::new(1000, 1);
    let mut segments = vec![before];
    assert_eq!(ro.seek_data(0, 16384, &mut segments).unwrap(), 2);
    assert_eq!(segments, [before, Segment::new(8, 8)]);
    for (begin, end) in [(16384, 20480), (8192, 4096)] {
        assert_eq!(ro.seek_data(begin, end, &mut segments).unwrap(), 2);
    }
    assert_eq!(segments.len(), 2);
}

/// A compile-time check: the futures of the opens, of the stack and of the reads are
/// `Send`, also as parts of a future of their own, as a spawned task holds them.
#[test]
fn the_futures_of_the_opens_the_stack_and_the_reads_are_send() {
    fn require_send<T: Send>(_: T) {}
    fn require_spawnable<T: Send + 'static>(_: T) {}
    fn of_a_stack(upper: LSMTFile, lower: &LSMTReadOnlyFile) {
        require_send(stack_files(upper, lower));
        require_send(lower.read_at(0, 0));
        require_send(lower.read_at_into(0, &mut []));
    }
    let _ = of_a_stack;
    let files: Vec<Arc<dyn VirtualFile>> = Vec::new();
    require_send(open_files_ro(&files));
    require_spawnable(async move { open_files_ro(&files).await.map(drop) });
    let dir = TempDir::new().unwrap();
    let file: Arc<dyn VirtualFile> = file_of(&dir, "any", &[]);
    require_send(open_file_ro(file.clone()));
    require_send(open_file_index(file.clone()));
    require_send(is_lsmt(file));
}

/// The sectors of one step of a read are counted in 32 bits. A step of 2^41 bytes is 2^32
/// sectors, which is 0 in 32 bits: the step would read as zeros.
#[cfg(target_pointer_width = "64")]
#[test]
fn a_step_of_a_read_counts_all_of_its_sectors() {
    for size in [1usize << 41, (1 << 41) + 4096, usize::MAX - 4095] {
        let (step, sectors) = read_step(size, size);
        assert!(step > 0 && step.is_multiple_of(4096), "{size}: {step}");
        assert_eq!(u64::from(sectors) * SECTOR, step as u64, "{size}");
    }
}

// ---------------------------------------------------------------------------
// layers of different sizes
// ---------------------------------------------------------------------------

/// Every sector that `seek_data` reports for the whole of a range far past every layer.
fn sectors_of(segments: &[Segment]) -> Vec<u64> {
    segments
        .iter()
        .flat_map(|segment| segment.offset..segment.end())
        .collect()
}

/// A base of 4 MiB with data at 3 MiB, and a layer of 2 MiB over it.
fn shrunk(dir: &TempDir) -> [Arc<dyn VirtualFile>; 2] {
    let data = [7u8; BLOCK];
    let base = layer(
        dir,
        "base",
        4 * MIB,
        &[(3 * MIB, &data)],
        Uuid::now_v7(),
        None,
    );
    let small = layer(dir, "small", 2 * MIB, &[], Uuid::now_v7(), None);
    [base, small]
}

#[tokio::test]
async fn what_a_smaller_layer_cut_off_reads_as_zeros_through_a_larger_write_file() {
    for kind in [
        RwLayout::LogStructured,
        RwLayout::HybridLogStructured,
        RwLayout::Sparse,
    ] {
        let dir = TempDir::new().unwrap();
        let lower = open_files_ro(&shrunk(&dir)).await.unwrap();
        let upper = Upper::created(kind, 8 * MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        let file = stack_files_unchecked(file, &lower).await.unwrap();

        let read = file.read_at(3 * MIB, BLOCK).await.unwrap();
        assert!(read == vec![0u8; BLOCK], "{kind:?}");
        let mut found = Vec::new();
        file.seek_data(0, 8 * MIB, &mut found).await.unwrap();
        assert_eq!(sectors_of(&found), Vec::<u64>::new(), "{kind:?}");
        assert_eq!(
            file.data_stat().await.unwrap().valid_data_size,
            0,
            "{kind:?}"
        );
    }
}

#[tokio::test]
async fn a_layer_over_a_smaller_one_does_not_bring_back_what_that_one_cut_off() {
    let dir = TempDir::new().unwrap();
    let [base, small] = shrunk(&dir);
    let large = layer(&dir, "large", 8 * MIB, &[], Uuid::now_v7(), None);
    let stack = open_files_ro(&[base, small, large]).await.unwrap();
    assert!(stack.read_at(3 * MIB, BLOCK).await.unwrap() == vec![0u8; BLOCK]);
    let mut found = Vec::new();
    stack.seek_data(0, 8 * MIB, &mut found).unwrap();
    assert_eq!(sectors_of(&found), Vec::<u64>::new());
}

#[tokio::test]
async fn a_layer_shows_nothing_past_its_own_size() {
    let dir = TempDir::new().unwrap();
    let data = [7u8; BLOCK];
    // The one write starts in the last half of the size of the layer and ends past it.
    let at = MIB - BLOCK as u64 / 2;
    let file = layer(&dir, "over", MIB, &[(at, &data)], Uuid::now_v7(), None);
    let kept: Vec<u64> = (at / SECTOR..MIB / SECTOR).collect();

    let index = open_file_index(file.clone()).await.unwrap();
    assert_eq!(index.mappings().last().unwrap().end(), MIB / SECTOR);
    let layer = open_file_ro(file).await.unwrap();
    let mut found = Vec::new();
    layer.seek_data(0, 8 * MIB, &mut found).unwrap();
    assert_eq!(sectors_of(&found), kept);
}

/// The indexes of the layers, one at a time, are what `merge` and `stack_onto` are given
/// by a caller that keeps a merged index and puts a layer on it.
#[tokio::test]
async fn a_merged_index_that_is_stacked_on_keeps_what_was_cut_off_hidden() {
    let dir = TempDir::new().unwrap();
    let [base, small] = shrunk(&dir);
    let large = layer(&dir, "large", 8 * MIB, &[], Uuid::now_v7(), None);
    let base = open_file_index(base).await.unwrap();
    let small = open_file_index(small).await.unwrap();
    let large = open_file_index(large).await.unwrap();

    let merged = ReadOnlyIndex::merge(&[&small, &base]).unwrap();
    assert_eq!(merged.mappings(), []);
    assert_eq!(large.stack_onto(&merged).unwrap().mappings(), []);
    let stacked = small.stack_onto(&base).unwrap();
    assert_eq!(large.stack_onto(&stacked).unwrap().mappings(), []);
    // And a merged index is still cut by the layers that went into it when it is merged
    // again.
    assert_eq!(
        ReadOnlyIndex::merge(&[&large, &merged]).unwrap().mappings(),
        []
    );
}

#[tokio::test]
async fn a_sparse_upper_without_an_index_takes_no_stack_after_a_write_into_it() {
    let dir = TempDir::new().unwrap();
    let data = [7u8; BLOCK];
    let base = layer(&dir, "base", MIB, &[(0, &data)], Uuid::now_v7(), None);
    let lower = open_file_ro(base).await.unwrap();
    let path = dir.path().join("sparse.data");
    let file = Arc::new(LocalFile::new(&path).unwrap());
    let upper = LSMTFile::create(file.clone(), None, MIB, true)
        .await
        .unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .write_all_at(&[9u8; 512], BLOCK as u64)
        .unwrap();
    let before = std::fs::read(&path).unwrap();
    let err = refused(stack_files_unchecked(upper, &lower).await.map(drop));
    assert!(
        chain(&err).contains("a sparse upper without an index file takes no lower layer"),
        "{err}"
    );
    assert!(std::fs::read(&path).unwrap() == before);
}

const MODEL_SECTORS: u64 = 64;

/// A number below `below` from a fixed list of numbers.
fn roll(state: &mut u64, below: u64) -> u64 {
    *state = state
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    (*state >> 33) % below
}

/// Writes of one layer of a random stack, in order and apart: (sector, count, byte).
fn random_writes(state: &mut u64) -> Vec<(u64, u64, u8)> {
    let mut writes = Vec::new();
    let mut at = roll(state, 24);
    while at < MODEL_SECTORS {
        let count = (1 + roll(state, 12)).min(MODEL_SECTORS - at);
        writes.push((at, count, 1 + roll(state, 250) as u8));
        at += count + roll(state, 24);
    }
    writes
}

/// The plain model of a stack: a layer with a size hides what lies past it in all that is
/// under it, and shows nothing there itself. A size of 0 cuts nothing.
fn put(model: &mut [Option<u8>], size: u64, writes: &[(u64, u64, u8)]) {
    let end = if size == 0 { MODEL_SECTORS } else { size };
    for sector in end..MODEL_SECTORS {
        model[sector as usize] = None;
    }
    for &(at, count, byte) in writes {
        for sector in at..(at + count).min(end) {
            model[sector as usize] = Some(byte);
        }
    }
}

fn model_bytes(model: &[Option<u8>], size: u64) -> Vec<u8> {
    model[..size as usize]
        .iter()
        .flat_map(|sector| [sector.unwrap_or(0); SECTOR as usize])
        .collect()
}

fn model_data(model: &[Option<u8>]) -> Vec<u64> {
    (0..MODEL_SECTORS)
        .filter(|sector| model[*sector as usize].is_some())
        .collect()
}

#[tokio::test]
async fn random_stacks_of_layers_of_different_sizes_agree_with_a_plain_model() {
    let mut state = 0x5eed_u64;
    for round in 0..200 {
        let dir = TempDir::new().unwrap();
        let mut model = [None; MODEL_SECTORS as usize];
        let mut files: Vec<Arc<dyn VirtualFile>> = Vec::new();
        let mut size_of_stack = 0;
        let mut stacked: Option<ReadOnlyIndex> = None;
        for number in 0..1 + roll(&mut state, 4) {
            // One size in five is 0; the first layer has a size.
            let size = match roll(&mut state, 5) {
                0 if number > 0 => 0,
                _ => 8 * (1 + roll(&mut state, MODEL_SECTORS / 8)),
            };
            let writes = random_writes(&mut state);
            let bytes: Vec<Vec<u8>> = writes
                .iter()
                .map(|&(_, count, byte)| vec![byte; (count * SECTOR) as usize])
                .collect();
            let at: Vec<(u64, &[u8])> = writes
                .iter()
                .zip(&bytes)
                .map(|(write, bytes)| (write.0 * SECTOR, &bytes[..]))
                .collect();
            let name = format!("layer{number}");
            let file = layer(&dir, &name, size * SECTOR, &at, Uuid::now_v7(), None);
            put(&mut model, size, &writes);
            if size > 0 {
                size_of_stack = size;
            }
            let index = open_file_index(file.clone()).await.unwrap();
            stacked = Some(match stacked {
                None => index,
                Some(lower) => index.stack_onto(&lower).unwrap(),
            });
            files.push(file);
        }

        let lower = open_files_ro(&files).await.unwrap();
        let read = lower
            .read_at(0, (size_of_stack * SECTOR) as usize)
            .await
            .unwrap();
        assert!(read == model_bytes(&model, size_of_stack), "read {round}");
        let mut found = Vec::new();
        lower
            .seek_data(0, MODEL_SECTORS * SECTOR, &mut found)
            .unwrap();
        // A layer of size 0 can have data past the size of the stack: a seek ends there.
        let mut inside = model_data(&model);
        inside.retain(|sector| *sector < size_of_stack);
        assert_eq!(sectors_of(&found), inside, "seek {round}");
        // One layer at a time gives the index of all of them at once.
        assert_eq!(
            stacked.unwrap().mappings(),
            lower.index_view().unwrap().mappings(),
            "stack_onto {round}"
        );

        let kind = match roll(&mut state, 3) {
            0 => RwLayout::LogStructured,
            1 => RwLayout::HybridLogStructured,
            _ => RwLayout::Sparse,
        };
        let size = 8 * (1 + roll(&mut state, MODEL_SECTORS / 8));
        let upper = Upper::created(kind, size * SECTOR).await;
        let file = upper.open(vec![]).await.unwrap();
        let file = stack_files_unchecked(file, &lower).await.unwrap();
        let mut writes = random_writes(&mut state);
        writes.retain(|write| write.0 + write.1 <= size);
        for &(at, count, byte) in &writes {
            let bytes = vec![byte; (count * SECTOR) as usize];
            file.write_at(at * SECTOR, &bytes).await.unwrap();
        }
        put(&mut model, size, &writes);
        let read = file.read_at(0, (size * SECTOR) as usize).await.unwrap();
        assert!(read == model_bytes(&model, size), "{kind:?} read {round}");
        let mut found = Vec::new();
        file.seek_data(0, MODEL_SECTORS * SECTOR, &mut found)
            .await
            .unwrap();
        assert_eq!(
            sectors_of(&found),
            model_data(&model),
            "{kind:?} seek {round}"
        );
    }
}

/// The records of an index of `records` blocks of the volume, all in one block of data.
fn many_records(records: u64) -> Vec<SegmentMapping> {
    (0..records)
        .map(|block| SegmentMapping::new(block * 8, 8, 8, false, 0))
        .collect()
}

/// A layer of a volume of `records` blocks with an index of 512 KiB.
fn half_mebibyte_layer(loads: &Arc<Loads>, records: &[SegmentMapping]) -> Arc<dyn VirtualFile> {
    let size = records.len() as u64 * BLOCK as u64;
    let bytes = sealed_bytes(size, &[1; BLOCK], records, Uuid::now_v7(), None);
    let loads = loads.clone();
    Arc::new(MemLayer { bytes, loads })
}

#[tokio::test]
async fn a_stack_reads_ahead_no_more_index_bytes_than_its_limit() {
    let loads = Arc::new(Loads::default());
    let records = many_records(1 << 15);
    let files: Vec<_> = (0..8)
        .map(|_| half_mebibyte_layer(&loads, &records))
        .collect();
    open_files_ro(&files).await.unwrap();
    // The limit is 1 MiB, which is more than the index of a full layer here.
    assert_eq!(loads.peak.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_layer_refused_after_others_were_folded_gives_no_map() {
    let loads = Arc::new(Loads::default());
    let records = many_records(1 << 15);
    let mut outside = records.clone();
    // A place past the data of the layer.
    outside[7].moffset = 1 << 40;
    let mut files: Vec<_> = (0..5)
        .map(|_| half_mebibyte_layer(&loads, &records))
        .collect();
    files[3] = half_mebibyte_layer(&loads, &outside);
    let message = chain(&open_files_ro(&files).await.err().unwrap());
    assert!(message.contains("layer 3 index"), "{message}");
    assert!(files.iter().all(|file| Arc::strong_count(file) == 1));
}

/// A layer of a volume of 16 blocks with these records, as sectors and lengths.
fn small_layer(loads: &Arc<Loads>, records: &[(u64, u32)]) -> Arc<dyn VirtualFile> {
    // Its own parent, so that any of these layers lies on any other but the oldest.
    small_layer_naming(loads, records, Some(Uuid::from_u128(7)))
}

/// [`small_layer`] as the oldest of its list, which names no parent.
fn small_base(loads: &Arc<Loads>, records: &[(u64, u32)]) -> Arc<dyn VirtualFile> {
    small_layer_naming(loads, records, None)
}

fn small_layer_naming(
    loads: &Arc<Loads>,
    records: &[(u64, u32)],
    parent: Option<Uuid>,
) -> Arc<dyn VirtualFile> {
    let records: Vec<_> = records
        .iter()
        .map(|&(at, length)| SegmentMapping::new(at, length, 8, false, 0))
        .collect();
    let data = [1; 4 * BLOCK];
    let id = Uuid::from_u128(7);
    let bytes = sealed_bytes(16 * BLOCK as u64, &data, &records, id, parent);
    let loads = loads.clone();
    Arc::new(MemLayer { bytes, loads })
}

async fn refusal(files: &[Arc<dyn VirtualFile>], volume_bytes: u64, top: u64) -> MappingsRefused {
    match open_files_ro_within(&layers_of(files).await, volume_bytes, top).await {
        Err(BoundedOpenError::Refused(refused)) => refused,
        other => panic!("not refused: {:?}", other.map(|(_, mappings)| mappings)),
    }
}

#[tokio::test]
async fn a_bounded_open_gives_the_count_of_mappings_up_to_the_top() {
    let loads = Arc::new(Loads::default());
    let files = [
        small_base(&loads, &[(0, 8), (8, 8)]),
        small_layer(&loads, &[(64, 8)]),
    ];
    let (_, mappings) = open_files_ro_within(&layers_of(&files).await, 16 * BLOCK as u64, 4)
        .await
        .unwrap();
    assert_eq!(mappings, 3);
}

#[tokio::test]
async fn a_bounded_open_reads_no_index_when_a_count_is_too_large() {
    let loads = Arc::new(Loads::default());
    let files = [
        small_base(&loads, &[(0, 8)]),
        small_layer(&loads, &[(0, 8), (8, 8), (16, 8)]),
    ];
    assert_eq!(
        refusal(&files, 2 * BLOCK as u64, 100).await,
        MappingsRefused::LayerOverVolume {
            layer: 1,
            records: 3,
            blocks: 2
        }
    );
    assert_eq!(
        refusal(&files, 16 * BLOCK as u64, 2).await,
        MappingsRefused::LayerOverTop {
            layer: 1,
            records: 3,
            top: 2
        }
    );
    assert_eq!(loads.peak.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_bounded_open_stops_at_the_layer_that_would_pass_the_top() {
    let loads = Arc::new(Loads::default());
    let files = [
        small_base(&loads, &[(0, 8), (8, 8)]),
        small_layer(&loads, &[(64, 8), (72, 8)]),
        small_layer(&loads, &[(96, 8)]),
    ];
    assert_eq!(
        refusal(&files, 16 * BLOCK as u64, 3).await,
        MappingsRefused::MapOverTop {
            layer: 1,
            mappings: 6,
            top: 3
        }
    );
}

#[tokio::test]
async fn a_bounded_open_counts_a_record_that_a_newer_one_cuts_in_two() {
    let loads = Arc::new(Loads::default());
    // One record and one more are 2, and the newer one in the middle makes 3.
    let files = [
        small_base(&loads, &[(0, 24)]),
        small_layer(&loads, &[(8, 8)]),
    ];
    assert_eq!(
        refusal(&files, 16 * BLOCK as u64, 2).await,
        MappingsRefused::MapOverTop {
            layer: 1,
            mappings: 3,
            top: 2
        }
    );
}

#[tokio::test]
async fn a_bounded_open_adds_the_next_layer_to_the_map_before_it_puts_it_in() {
    let loads = Arc::new(Loads::default());
    // The newer layer writes the same two blocks, so the whole map has 2.
    let files = [
        small_base(&loads, &[(0, 8), (8, 8)]),
        small_layer(&loads, &[(0, 8), (8, 8)]),
    ];
    assert_eq!(
        refusal(&files, 16 * BLOCK as u64, 3).await,
        MappingsRefused::MapOverTop {
            layer: 1,
            mappings: 6,
            top: 3
        }
    );
}

/// Counts the reads of one file.
struct Counted(Arc<dyn VirtualFile>, AtomicUsize);

#[async_trait]
impl VirtualFile for Counted {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.1.fetch_add(1, Ordering::SeqCst);
        self.0.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.0.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.0.size().await
    }
}

#[tokio::test]
async fn a_layer_stacked_on_a_stack_gives_the_map_of_an_open_of_all() {
    let dir = TempDir::new().unwrap();
    let ids = [Uuid::from_u128(1), Uuid::from_u128(2), Uuid::from_u128(3)];
    let block = BLOCK as u64;
    let size = 8 * block;
    let base = write_layer(&dir, "base", size, &[(0, 1), (block, 1)], ids[0], None);
    let middle = [(block, 2), (2 * block, 2)];
    let middle = write_layer(&dir, "middle", size, &middle, ids[1], Some(ids[0]));
    let top = [(0, 3), (4 * block, 4)];
    let top: Arc<dyn VirtualFile> = write_layer(&dir, "top", size, &top, ids[2], Some(ids[1]));
    let counted = [base, middle].map(|file| Arc::new(Counted(file, AtomicUsize::new(0))));
    let below: Vec<Arc<dyn VirtualFile>> = counted.iter().map(|file| file.clone() as _).collect();
    let lower = open_files_ro(&below).await.unwrap();
    let before = counted.each_ref().map(|file| file.1.load(Ordering::SeqCst));

    let stacked = stack_on_files_ro(&lower, layer_of(top.clone()).await)
        .await
        .unwrap();

    // One read of each lower layer, of its trailer for the parent it names: no index.
    assert_eq!(
        counted.each_ref().map(|file| file.1.load(Ordering::SeqCst)),
        before.map(|reads| reads + 1)
    );
    let all = open_files_ro(&[below[0].clone(), below[1].clone(), top])
        .await
        .unwrap();
    let map = |file: &LSMTReadOnlyFile| file.index_view().unwrap().mappings().to_vec();
    assert_eq!(map(&stacked), map(&all));
    assert_eq!(read_all(&stacked).await, read_all(&all).await);
    for layer in 0..3 {
        assert_eq!(
            stacked.get_uuid(layer).unwrap(),
            all.get_uuid(layer).unwrap()
        );
    }
}

#[tokio::test]
async fn open_files_ro_refuses_a_layer_whose_two_blocks_name_another_parent() {
    let dir = TempDir::new().unwrap();
    let [base_id, wrong_id] = [(); 2].map(|()| Uuid::now_v7());
    let base = write_layer(&dir, "base", MIB, &[(0, 1)], base_id, None);
    let top = |name, first: Uuid, last: Uuid| {
        let mut bytes = sealed_bytes(MIB, &[], &[], Uuid::now_v7(), Some(last));
        let at = std::mem::offset_of!(HeaderTrailer, parent_uuid);
        bytes[at..at + 37].copy_from_slice(&uuid_field(first));
        file_of(&dir, name, &bytes)
    };

    for (name, first, last) in [
        ("right_last", wrong_id, base_id),
        ("wrong_last", base_id, wrong_id),
    ] {
        let layers: [Arc<dyn VirtualFile>; 2] = [base.clone(), top(name, first, last)];
        let Err(err) = open_files_ro(&layers).await else {
            panic!("{name}: the open must refuse the layer");
        };
        let got = chain(&err);
        assert!(
            got.contains("failed to read readonly layer 1 metadata")
                && got
                    .contains("the header and the trailer of the layer differ in the parent uuid"),
            "{name}: {got}"
        );
    }
}

#[tokio::test]
async fn a_layer_stacked_on_a_stack_keeps_the_size_of_each_layer() {
    let dir = TempDir::new().unwrap();
    let ids = [1, 2, 3, 4].map(Uuid::from_u128);
    // Oldest first. No two are the same, so a size in another place is seen.
    let sizes = [8, 12, 10, 16].map(|blocks: u64| blocks * BLOCK as u64);
    let layers: Vec<Arc<dyn VirtualFile>> = (0..sizes.len())
        .map(|n| {
            let name = format!("layer{n}");
            let parent = n.checked_sub(1).map(|below| ids[below]);
            write_layer(&dir, &name, sizes[n], &[(0, 1)], ids[n], parent) as _
        })
        .collect();

    let mut stacked = open_files_ro(&layers[..2]).await.unwrap();
    for layer in &layers[2..] {
        let layer = layer_of(layer.clone()).await;
        stacked = stack_on_files_ro(&stacked, layer).await.unwrap();
    }
    let all = open_files_ro(&layers).await.unwrap();

    for file in [&stacked, &all] {
        // The newest layer is 0, as in the list of the IDs.
        for (layer, n) in (0..4).rev().enumerate() {
            assert_eq!(file.get_uuid(layer).unwrap(), ids[n]);
            assert_eq!(file.get_layer_virtual_size(layer).unwrap(), sizes[n]);
        }
        file.get_layer_virtual_size(4).unwrap_err();
    }
}
