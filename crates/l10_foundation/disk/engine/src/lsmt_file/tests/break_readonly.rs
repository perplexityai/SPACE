//! Break tests of the read-only layer file and of the functions that open and stack sealed
//! layers: cases that the tests of `port_readonly.rs` and `carried_readonly.rs` do not have.
//! Each test has the number of its case in its name. The layers are written by hand, as in
//! `port_readonly.rs`.

use super::port_readonly::{chain, write_layer, write_layer_of};
use super::port_readwrite_open::{MIB, Upper, assert_message, refused};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{
    LSMTReadOnlyFile, RwLayout, is_lsmt, open_file_index, open_file_ro, open_files_ro, stack_files,
};
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer};
use crate::lsmt_index::index::{Segment, SegmentMapping};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::FutureExt;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::TempDir;
use uuid::Uuid;
use zerocopy::IntoBytes;
use zerocopy::little_endian::U64;

const SECTOR: u64 = 512;
const BLOCK: usize = 4096;
const BLOCK_U64: u64 = 4096;
/// The size of one step of a read: the `max_io_size` that a file starts with.
const STEP: usize = 4 * 1024 * 1024;
/// The size of one record of an index.
const RECORD: u64 = 16;
/// Where a header or a trailer has its field `index_offset`.
const INDEX_OFFSET_AT: usize = 32;

// ---------------------------------------------------------------------------
// The layers and the files of the tests
// ---------------------------------------------------------------------------

fn block_of(bytes: &HeaderTrailer) -> Vec<u8> {
    let mut block = bytes.as_bytes().to_vec();
    block.resize(BLOCK, 0);
    block
}

fn uuid_field(uuid: Uuid) -> [u8; 37] {
    let mut field = [0; 37];
    field[..36].copy_from_slice(uuid.hyphenated().to_string().as_bytes());
    field
}

/// The header block and the trailer block of a sealed layer.
fn header_and_trailer(
    virtual_size: u64,
    index_offset: u64,
    index_size: u64,
    uuid: Uuid,
    parent: Option<Uuid>,
) -> (Vec<u8>, Vec<u8>) {
    let mut header = HeaderTrailer::new();
    header.set_header();
    header.set_data_file();
    header.virtual_size = U64::new(virtual_size);
    header.uuid = uuid_field(uuid);
    header.parent_uuid = parent.map_or([0; 37], uuid_field);

    let mut trailer = header;
    trailer.set_trailer();
    trailer.set_sealed();
    trailer.index_offset = U64::new(index_offset);
    trailer.index_size = U64::new(index_size);
    (block_of(&header), block_of(&trailer))
}

/// The bytes of a sealed layer, as `sealed_bytes` of `port_readonly.rs` makes them. `data`
/// follows the header, so its first byte is sector 8 of the file; `records` are the index
/// as it stands on the disk.
fn sealed_bytes(
    virtual_size: u64,
    data: &[u8],
    records: &[SegmentMapping],
    uuid: Uuid,
    parent: Option<Uuid>,
) -> Vec<u8> {
    let index_offset = BLOCK + data.len();
    let (mut bytes, trailer) = header_and_trailer(
        virtual_size,
        index_offset as u64,
        records.len() as u64,
        uuid,
        parent,
    );
    bytes.extend_from_slice(data);
    for record in records {
        bytes.extend_from_slice(DiskSegmentMapping::from_memory(record).unwrap().as_bytes());
    }
    let records_end = bytes.len();
    let index_len = records_end - index_offset;
    bytes.resize(
        records_end + index_len.next_multiple_of(SECTOR as usize) - index_len,
        0xff,
    );
    bytes.resize(bytes.len().next_multiple_of(BLOCK), 0);
    bytes.extend(trailer);
    bytes
}

fn file_of(dir: &TempDir, name: &str, bytes: &[u8]) -> Arc<LocalFile> {
    let path = dir.path().join(format!("{name}.data"));
    std::fs::write(&path, bytes).unwrap();
    Arc::new(LocalFile::builder().open(path).unwrap())
}

/// A layer of `blocks` blocks that are each their own read: the data stands in the file in
/// the reverse of the order of the image. Block `n` holds the byte `n + 1`, and its data is
/// at the offset `(blocks - n) * 4096` of the file.
fn fragmented(dir: &TempDir, blocks: usize) -> Arc<LocalFile> {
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

fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|n| (n % 251) as u8 + 1).collect()
}

/// The bytes of blocks that each hold one byte value.
fn blocks_of(bytes: &[u8]) -> Vec<u8> {
    bytes.iter().flat_map(|byte| vec![*byte; BLOCK]).collect()
}

/// What a call gave: "Ok", "Err: " and the messages of the error, or "panic: " and the
/// message of the panic. A panic of the call does not end the test here, so the assert of
/// the test can name it.
async fn outcome<T>(call: impl Future<Output = Result<T>>) -> String {
    match AssertUnwindSafe(call).catch_unwind().await {
        Ok(Ok(_)) => "Ok".to_owned(),
        Ok(Err(err)) => format!("Err: {}", chain(&err)),
        Err(panic) => {
            let text = panic
                .downcast_ref::<&str>()
                .map(|text| (*text).to_owned())
                .or_else(|| panic.downcast_ref::<String>().cloned())
                .unwrap_or_default();
            format!("panic: {text}")
        }
    }
}

/// A file of `size` bytes that has a header block at 0 and a trailer block at its end and
/// nothing that can be read between them. It gives the two blocks and refuses each other
/// read, so no reader can fill memory from it. It keeps the length of the longest read
/// that was asked of it.
struct HollowFile {
    size: u64,
    header: Vec<u8>,
    trailer: Vec<u8>,
    longest_read: AtomicUsize,
}

#[async_trait]
impl VirtualFile for HollowFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.longest_read.fetch_max(len, Ordering::SeqCst);
        bail!("the hollow file gives no read_at of {len} bytes at {offset}")
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.longest_read.fetch_max(dst.len(), Ordering::SeqCst);
        if dst.len() != BLOCK {
            bail!(
                "the hollow file gives no read of {} bytes at {offset}",
                dst.len()
            );
        }
        if offset == 0 {
            dst.copy_from_slice(&self.header);
        } else if offset == self.size - BLOCK_U64 {
            dst.copy_from_slice(&self.trailer);
        } else {
            bail!("the hollow file gives no block at {offset}");
        }
        Ok(BLOCK)
    }

    async fn write_at(&self, offset: u64, _data: &[u8]) -> Result<usize> {
        bail!("the hollow file takes no write at {offset}")
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.size)
    }
}

/// Counts the reads that started and the reads that ended well, and fails the reads that
/// start at the offsets of `fail`: each after it gave up its turn the given number of
/// times. A read that does not fail gives up its turn one time.
struct CountingFile {
    inner: Arc<dyn VirtualFile>,
    fail: Vec<(u64, usize)>,
    started: AtomicUsize,
    done: AtomicUsize,
}

impl CountingFile {
    fn new(inner: Arc<dyn VirtualFile>, fail: Vec<(u64, usize)>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            fail,
            started: AtomicUsize::new(0),
            done: AtomicUsize::new(0),
        })
    }

    fn reset(&self) {
        self.started.store(0, Ordering::SeqCst);
        self.done.store(0, Ordering::SeqCst);
    }

    fn started(&self) -> usize {
        self.started.load(Ordering::SeqCst)
    }

    fn done(&self) -> usize {
        self.done.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl VirtualFile for CountingFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.started.fetch_add(1, Ordering::SeqCst);
        let fails_after = self
            .fail
            .iter()
            .find(|(at, _)| *at == offset)
            .map(|(_, yields)| *yields);
        if let Some(yields) = fails_after {
            for _ in 0..yields {
                tokio::task::yield_now().await;
            }
            bail!("the read at {offset} fails");
        }
        tokio::task::yield_now().await;
        let read = self.inner.read_at_into(offset, dst).await;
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

/// Gives at most `most` bytes for one read, as a file may.
struct ShortFile {
    inner: Arc<dyn VirtualFile>,
    most: usize,
}

#[async_trait]
impl VirtualFile for ShortFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len.min(self.most)).await
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        let len = dst.len().min(self.most);
        self.inner.read_at_into(offset, &mut dst[..len]).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }
}

/// A file that cannot tell its size.
struct NoSizeFile {
    inner: Arc<dyn VirtualFile>,
}

#[async_trait]
impl VirtualFile for NoSizeFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        bail!("the file has no size")
    }
}

/// The reads of blocks of 4096 bytes (a header, a trailer) and the other reads (an index)
/// that are in flight at one time, over all the files that share it.
#[derive(Default)]
struct Loads {
    blocks_now: AtomicUsize,
    blocks_peak: AtomicUsize,
    indexes_now: AtomicUsize,
    indexes_peak: AtomicUsize,
}

struct LoadFile {
    inner: Arc<dyn VirtualFile>,
    loads: Arc<Loads>,
}

#[async_trait]
impl VirtualFile for LoadFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        let (now, peak) = if dst.len() == BLOCK {
            (&self.loads.blocks_now, &self.loads.blocks_peak)
        } else {
            (&self.loads.indexes_now, &self.loads.indexes_peak)
        };
        peak.fetch_max(now.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
        tokio::task::yield_now().await;
        let read = self.inner.read_at_into(offset, dst).await;
        now.fetch_sub(1, Ordering::SeqCst);
        read
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }
}

// ---------------------------------------------------------------------------
// The index that a trailer names (cases 01 and 22: they fail at the head of this patch)
// ---------------------------------------------------------------------------

/// The trailer names an index of 2^59 records, 2^63 bytes, that lies between the header
/// block and the trailer block of a file that says it has 2^63 + 8192 bytes. The load must
/// refuse it. No allocation of 2^63 bytes can be made (it is more than `isize::MAX`), and
/// the file gives two blocks of 4096 bytes only: the largest allocation that this test can
/// cause is one block of 4096 bytes. The test is for a target of 64 bits.
#[tokio::test]
async fn break_01_an_index_count_too_large_for_memory_is_refused_and_takes_no_memory() {
    const RECORDS: u64 = 1 << 59;
    let size = RECORDS * RECORD + 2 * BLOCK_U64;
    let (header, trailer) = header_and_trailer(MIB, BLOCK_U64, RECORDS, Uuid::now_v7(), None);
    let hollow = Arc::new(HollowFile {
        size,
        header,
        trailer,
        longest_read: AtomicUsize::new(0),
    });
    let layer: Arc<dyn VirtualFile> = hollow.clone();
    let layers = [layer.clone()];

    let got = [
        ("open_file_ro", outcome(open_file_ro(layer.clone())).await),
        ("open_files_ro", outcome(open_files_ro(&layers)).await),
        (
            "open_file_index",
            outcome(open_file_index(layer.clone())).await,
        ),
    ];
    for (call, got) in got {
        assert!(
            got.starts_with("Err: "),
            "{call} must refuse an index of 2^59 records with an error, and gave: {got}"
        );
    }
    assert!(
        hollow.longest_read.load(Ordering::SeqCst) <= BLOCK,
        "a read of {} bytes was asked of the file",
        hollow.longest_read.load(Ordering::SeqCst)
    );
}

/// The trailer names an index of one record that is in the header block, and one that is
/// in the trailer block. The 16 bytes there are the magic of the block; as a record they
/// have the length 0, and the load drops a record of length 0. The load must refuse an
/// index that is not between the two blocks. The largest allocation: 16 bytes.
#[tokio::test]
async fn break_22_an_index_in_the_header_block_or_in_the_trailer_block_is_refused() {
    let dir = TempDir::new().unwrap();
    let good = sealed_bytes(
        8192,
        &[7; BLOCK],
        &[SegmentMapping::new(0, 8, 8, false, 0)],
        Uuid::now_v7(),
        None,
    );
    // The layer itself is good: this test changes the place of the index and no more.
    let ro = open_file_ro(file_of(&dir, "good", &good)).await.unwrap();
    assert_eq!(ro.read_at(0, BLOCK).await.unwrap()[..], [7; BLOCK]);

    let trailer_at = good.len() - BLOCK;
    let cases = [
        ("in_the_header_block", 0),
        ("in_the_trailer_block", trailer_at as u64),
    ];
    for (name, index_offset) in cases {
        let mut bytes = good.clone();
        let field = trailer_at + INDEX_OFFSET_AT;
        bytes[field..field + 8].copy_from_slice(&index_offset.to_le_bytes());
        let layer: Arc<dyn VirtualFile> = file_of(&dir, name, &bytes);
        let layers = [layer.clone()];

        let got = [
            ("open_file_ro", outcome(open_file_ro(layer.clone())).await),
            ("open_files_ro", outcome(open_files_ro(&layers)).await),
            (
                "open_file_index",
                outcome(open_file_index(layer.clone())).await,
            ),
        ];
        for (call, got) in got {
            assert!(
                got.starts_with("Err: "),
                "{call} must refuse an index {name} with an error, and gave: {got}"
            );
        }
    }
}

// ---------------------------------------------------------------------------
// The reads of one step (cases 02, 03, 15, 16, 17, 20)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn break_02_the_first_failed_read_in_the_order_of_the_image_is_returned() {
    let dir = TempDir::new().unwrap();
    // The data of block 1 is at 12288 of the file and that of block 3 at 4096. The read of
    // block 3 fails at once; that of block 1 fails after the two good reads ended.
    let file = CountingFile::new(fragmented(&dir, 4), vec![(12288, 5), (4096, 0)]);
    let ro = open_file_ro(file.clone()).await.unwrap();
    file.reset();
    let err = refused(ro.read_at_into(0, &mut vec![0; 4 * BLOCK]).await);
    assert_message(&err, "the read at 12288 fails");
    assert_eq!(file.started(), 4);
    assert_eq!(file.done(), 2);
}

#[tokio::test]
async fn break_03_no_read_starts_after_a_batch_or_a_step_with_a_failed_read() {
    let dir = TempDir::new().unwrap();
    // The data of block 0 is at 16384 of the file.
    let file = CountingFile::new(fragmented(&dir, 4), vec![(16384, 0)]);
    let ro = open_file_ro(file.clone()).await.unwrap();

    // Two batches of two reads: the first has the failed read.
    ro.set_max_concurrent_segment_reads(2).unwrap();
    file.reset();
    let err = refused(ro.read_at_into(0, &mut vec![0; 4 * BLOCK]).await);
    assert_message(&err, "the read at 16384 fails");
    assert_eq!(file.started(), 2);
    assert_eq!(file.done(), 1);

    // Four steps of one read: the first has the failed read.
    ro.set_max_io_size(BLOCK).unwrap();
    file.reset();
    let err = refused(ro.read_at_into(0, &mut vec![0; 4 * BLOCK]).await);
    assert_message(&err, "the read at 16384 fails");
    assert_eq!(file.started(), 1);
    assert_eq!(file.done(), 0);

    // The blocks after the failed one can still be read.
    file.reset();
    let mut dst = vec![0xFF; 3 * BLOCK];
    assert_eq!(
        ro.read_at_into(BLOCK_U64, &mut dst).await.unwrap(),
        3 * BLOCK
    );
    assert_eq!(dst, blocks_of(&[2, 3, 4]));
    assert_eq!(file.done(), 3);
}

#[tokio::test]
async fn break_15_a_read_over_the_border_of_two_steps_of_4_mib_gives_the_bytes_of_both() {
    let dir = TempDir::new().unwrap();
    let data = pattern(2 * BLOCK);
    let at = STEP - BLOCK;
    let layer = write_layer_of(&dir, "border", 2 * STEP as u64, &[(at as u64, &data)]);
    let file = CountingFile::new(layer, vec![]);
    let ro = open_file_ro(file.clone()).await.unwrap();
    assert_eq!(ro.get_max_io_size(), STEP);
    let mut expected = vec![0; 2 * STEP];
    expected[at..at + 2 * BLOCK].copy_from_slice(&data);

    // The whole image: two steps, and each has one half of the data.
    file.reset();
    let mut dst = vec![0xFF; 2 * STEP];
    assert_eq!(ro.read_at_into(0, &mut dst).await.unwrap(), 2 * STEP);
    assert!(dst == expected, "the read of the whole image");
    assert_eq!(file.done(), 2);

    // One step that starts one sector after the start of the image: its end is one
    // sector after the border.
    file.reset();
    let mut dst = vec![0xFF; STEP];
    assert_eq!(ro.read_at_into(SECTOR, &mut dst).await.unwrap(), STEP);
    assert!(dst == expected[512..512 + STEP], "the read at sector 1");
    assert_eq!(file.done(), 1);

    // `read_at` over the border, in one step.
    let bytes = ro.read_at(at as u64 - 4096, 4 * BLOCK).await.unwrap();
    assert!(bytes[..] == expected[at - BLOCK..at + 3 * BLOCK]);
}

#[tokio::test]
async fn break_16_extents_of_two_layers_that_touch_are_two_reads() {
    let dir = TempDir::new().unwrap();
    // Block 1 of the base is at 8192 of the file of the base. Block 0 of the top is at
    // 4096 of the file of the top, and the index of the top is at 8192 of that file.
    let base = write_layer(
        &dir,
        "base",
        8192,
        &[(0, 1), (4096, 2)],
        Uuid::now_v7(),
        None,
    );
    let top = write_layer(&dir, "top", 8192, &[(0, 3)], Uuid::now_v7(), None);
    let base = CountingFile::new(base, vec![]);
    let top = CountingFile::new(top, vec![]);
    let layers: [Arc<dyn VirtualFile>; 2] = [base.clone(), top.clone()];
    let ro = open_files_ro(&layers).await.unwrap();

    base.reset();
    top.reset();
    let mut dst = vec![0xFF; 2 * BLOCK];
    assert_eq!(ro.read_at_into(0, &mut dst).await.unwrap(), 2 * BLOCK);
    assert_eq!(dst, blocks_of(&[3, 2]));
    assert_eq!(top.done(), 1);
    assert_eq!(base.done(), 1);
}

#[tokio::test]
async fn break_17_read_at_into_writes_the_zeros_of_a_zeroed_mapping() {
    let dir = TempDir::new().unwrap();
    let records = [
        SegmentMapping::new(0, 8, 8, false, 0),
        SegmentMapping::new(8, 8, 0, true, 0),
    ];
    let data = pattern(BLOCK);
    let bytes = sealed_bytes(4 * BLOCK_U64, &data, &records, Uuid::now_v7(), None);
    let ro = open_file_ro(file_of(&dir, "zeroed", &bytes)).await.unwrap();

    // Block 0 is data, block 1 is a zeroed mapping, blocks 2 and 3 have no mapping.
    let mut dst = vec![0xFF; 4 * BLOCK];
    assert_eq!(ro.read_at_into(0, &mut dst).await.unwrap(), 4 * BLOCK);
    assert_eq!(dst[..BLOCK], data[..]);
    assert_eq!(dst[BLOCK..], [0; 3 * BLOCK]);

    // The zeroed mapping alone.
    let mut dst = vec![0xFF; BLOCK];
    assert_eq!(ro.read_at_into(BLOCK_U64, &mut dst).await.unwrap(), BLOCK);
    assert_eq!(dst, [0; BLOCK]);
}

#[tokio::test]
async fn break_20_a_read_of_two_layers_is_the_same_for_each_setting() {
    let dir = TempDir::new().unwrap();
    let base = write_layer(
        &dir,
        "base",
        8 * BLOCK_U64,
        &[(0, 1), (8192, 1), (16384, 1), (24576, 1)],
        Uuid::now_v7(),
        None,
    );
    // The top has block 2 as data and block 5 as a zeroed mapping.
    let records = [
        SegmentMapping::new(16, 8, 8, false, 0),
        SegmentMapping::new(40, 8, 0, true, 0),
    ];
    let top = sealed_bytes(8 * BLOCK_U64, &[9; BLOCK], &records, Uuid::now_v7(), None);
    let layers: [Arc<dyn VirtualFile>; 2] = [base, file_of(&dir, "top", &top)];
    let ro = open_files_ro(&layers).await.unwrap();

    let expected = blocks_of(&[1, 0, 9, 0, 1, 0, 1, 0]);
    for setting in [2, 1, 3, 8] {
        ro.set_max_concurrent_segment_reads(setting).unwrap();
        let mut dst = vec![0xFF; 8 * BLOCK];
        assert_eq!(
            ro.read_at_into(0, &mut dst).await.unwrap(),
            8 * BLOCK,
            "{setting}"
        );
        assert_eq!(dst, expected, "{setting}");
        assert_eq!(
            ro.read_at(0, 8 * BLOCK).await.unwrap()[..],
            expected[..],
            "{setting}"
        );
    }
}

// ---------------------------------------------------------------------------
// The open of layers (cases 07, 12, 13, 14, 18, 19, 21)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn break_07_an_index_with_records_out_of_order_or_that_overlap_is_refused() {
    let dir = TempDir::new().unwrap();
    let cases = [
        (
            "out_of_order",
            [
                SegmentMapping::new(8, 8, 16, false, 0),
                SegmentMapping::new(0, 8, 8, false, 0),
            ],
        ),
        (
            "overlap",
            [
                SegmentMapping::new(0, 8, 8, false, 0),
                SegmentMapping::new(4, 8, 16, false, 0),
            ],
        ),
    ];
    let text = "mapping 1 is empty, starts before the previous ends, or ends past u64::MAX";
    for (name, records) in cases {
        let bytes = sealed_bytes(MIB, &[1; 2 * BLOCK], &records, Uuid::now_v7(), None);
        let layer: Arc<dyn VirtualFile> = file_of(&dir, name, &bytes);
        let layers = [layer.clone()];

        let err = refused(open_file_ro(layer.clone()).await.map(drop));
        assert!(chain(&err).contains(text), "{name}: {}", chain(&err));
        let err = refused(open_file_index(layer.clone()).await.map(drop));
        assert!(chain(&err).contains(text), "{name}: {}", chain(&err));
        let err = refused(open_files_ro(&layers).await.map(drop));
        assert_message(&err, "failed to load readonly layer 0 index");
        assert!(chain(&err).contains(text), "{name}: {}", chain(&err));
    }
}

#[tokio::test]
async fn break_12_a_short_read_of_a_header_a_trailer_or_an_index_is_an_error_at_open() {
    let dir = TempDir::new().unwrap();
    // 40 records are 640 bytes of index.
    let records: Vec<SegmentMapping> = (0..40)
        .map(|n| SegmentMapping::new(n * 8, 8, 8 + n * 8, false, 0))
        .collect();
    let data = pattern(40 * BLOCK);
    let bytes = sealed_bytes(40 * BLOCK_U64, &data, &records, Uuid::now_v7(), None);
    let whole = file_of(&dir, "whole", &bytes);
    let short = |most| -> Arc<dyn VirtualFile> {
        Arc::new(ShortFile {
            inner: whole.clone(),
            most,
        })
    };

    // A header is 390 bytes.
    let err = refused(open_file_ro(short(256)).await.map(drop));
    assert_message(&err, "failed to read file header.");
    let err = refused(open_file_index(short(256)).await.map(drop));
    assert_message(&err, "failed to read file trailer.");
    let err = refused(open_files_ro(&[short(256)]).await.map(drop));
    assert_message(&err, "failed to read readonly layer 0 metadata");
    assert!(chain(&err).contains("failed to read file header."));
    assert_eq!(is_lsmt(short(256)).await, 0);

    // 512 bytes are a header and a trailer, and not the index.
    assert_eq!(is_lsmt(short(512)).await, 1);
    let err = refused(open_file_ro(short(512)).await.map(drop));
    assert_message(&err, "Index file too short");
    let err = refused(open_files_ro(&[short(512)]).await.map(drop));
    assert_message(&err, "failed to load readonly layer 0 index");
    assert!(chain(&err).contains("Index file too short"));

    // 1024 bytes are the index too. A read of data takes the short reads one after the
    // other.
    let ro = open_file_ro(short(1024)).await.unwrap();
    let mut dst = vec![0xFF; 40 * BLOCK];
    assert_eq!(ro.read_at_into(0, &mut dst).await.unwrap(), 40 * BLOCK);
    assert!(dst == data);
}

/// The bytes of a good layer of one block, and the same with a header block that has a
/// wrong magic, and with the trailer block in the place of the header block.
fn layers_with_a_bad_header() -> (Vec<u8>, [(&'static str, Vec<u8>); 2]) {
    let good = sealed_bytes(
        8192,
        &[7; BLOCK],
        &[SegmentMapping::new(0, 8, 8, false, 0)],
        Uuid::now_v7(),
        None,
    );
    let mut magic = good.clone();
    magic[0] ^= 0xFF;
    let mut trailer_first = good.clone();
    let trailer_at = good.len() - BLOCK;
    trailer_first.copy_within(trailer_at.., 0);
    (good, [("magic", magic), ("trailer_first", trailer_first)])
}

#[tokio::test]
async fn break_13_open_file_index_reads_the_trailer_only_and_takes_a_bad_header() {
    let dir = TempDir::new().unwrap();
    let (_, bad) = layers_with_a_bad_header();
    for (name, bytes) in bad {
        let index = open_file_index(file_of(&dir, name, &bytes)).await.unwrap();
        let mappings = index.mappings();
        assert_eq!(mappings.len(), 1, "{name}");
        assert_eq!(mappings[0].offset(), 0, "{name}");
        assert_eq!(mappings[0].length(), 8, "{name}");
        assert_eq!(mappings[0].moffset, 8, "{name}");
        assert!(!mappings[0].zeroed, "{name}");
    }
}

#[tokio::test]
async fn break_19_a_layer_with_a_good_trailer_and_a_bad_header_is_not_opened_read_only() {
    let dir = TempDir::new().unwrap();
    let (good, bad) = layers_with_a_bad_header();
    assert_eq!(is_lsmt(file_of(&dir, "good", &good)).await, 1);
    for (name, bytes) in bad {
        let layer: Arc<dyn VirtualFile> = file_of(&dir, name, &bytes);
        let layers = [layer.clone()];
        let err = refused(open_file_ro(layer.clone()).await.map(drop));
        assert_message(&err, "header magic/type don't match");
        let err = refused(open_files_ro(&layers).await.map(drop));
        assert_message(&err, "failed to read readonly layer 0 metadata");
        assert!(chain(&err).contains("header magic/type don't match"));
        assert_eq!(is_lsmt(layer).await, 0, "{name}");
    }
}

#[tokio::test]
async fn break_14_is_lsmt_is_0_for_a_file_that_cannot_tell_its_size() {
    let dir = TempDir::new().unwrap();
    let inner = write_layer(&dir, "one", 8192, &[(0, 1)], Uuid::now_v7(), None);
    assert_eq!(is_lsmt(inner.clone()).await, 1);
    let file: Arc<dyn VirtualFile> = Arc::new(NoSizeFile { inner });
    assert_eq!(is_lsmt(file.clone()).await, 0);
    let err = refused(open_file_ro(file.clone()).await.map(drop));
    assert_message(&err, "the file has no size");
    let err = refused(open_file_index(file).await.map(drop));
    assert_message(&err, "the file has no size");
}

#[tokio::test]
async fn break_18_the_size_of_a_stack_is_that_of_the_newest_layer_and_not_the_largest() {
    let dir = TempDir::new().unwrap();
    let base = write_layer(
        &dir,
        "base",
        4 * MIB,
        &[(0, 1), (3 * MIB, 1)],
        Uuid::now_v7(),
        None,
    );
    let top = write_layer(&dir, "top", 2 * MIB, &[(4096, 2)], Uuid::now_v7(), None);
    let ro = open_files_ro(&[base, top]).await.unwrap();
    assert_eq!(ro.size().await.unwrap(), 2 * MIB);
    assert_eq!(
        ro.read_at(0, 2 * BLOCK).await.unwrap()[..],
        blocks_of(&[1, 2])[..]
    );
    // The block of the base at 3 MiB is past the size.
    assert!(ro.read_at(3 * MIB, BLOCK).await.unwrap().is_empty());
    assert_eq!(ro.data_stat().valid_data_size, 2 * BLOCK_U64);
}

#[tokio::test]
async fn break_21_open_files_ro_loads_at_most_32_layers_at_one_time() {
    let dir = TempDir::new().unwrap();
    let loads = Arc::new(Loads::default());
    let layers: Vec<Arc<dyn VirtualFile>> = (1..=40_u8)
        .map(|n| -> Arc<dyn VirtualFile> {
            let name = format!("layer{n}");
            let inner = write_layer(&dir, &name, MIB, &[(0, n)], Uuid::now_v7(), None);
            Arc::new(LoadFile {
                inner,
                loads: loads.clone(),
            })
        })
        .collect();

    let ro = open_files_ro(&layers).await.unwrap();
    // The headers and the trailers, and then the indexes.
    assert_eq!(loads.blocks_peak.load(Ordering::SeqCst), 32);
    assert_eq!(loads.indexes_peak.load(Ordering::SeqCst), 32);
    assert_eq!(ro.read_at(0, BLOCK).await.unwrap()[..], [40; BLOCK]);
}

// ---------------------------------------------------------------------------
// The size of a layer and the settings (cases 06, 08)
// ---------------------------------------------------------------------------

/// Holds what the code does at this head for a virtual size that is not a multiple of 512.
/// It is not a statement that this is right.
#[tokio::test]
async fn break_06_a_virtual_size_that_is_not_a_multiple_of_512() {
    let dir = TempDir::new().unwrap();
    let bytes = sealed_bytes(
        1000,
        &[5; 1024],
        &[SegmentMapping::new(0, 2, 8, false, 0)],
        Uuid::now_v7(),
        None,
    );
    let ro = open_file_ro(file_of(&dir, "odd", &bytes)).await.unwrap();
    assert_eq!(ro.size().await.unwrap(), 1000);
    // Two sectors, counted whole.
    assert_eq!(ro.data_stat().valid_data_size, 1024);

    // `read_at` cuts the length to the size, and the cut length is refused.
    let err = refused(ro.read_at(0, BLOCK).await);
    assert_message(
        &err,
        "IO must be aligned to 512 bytes (offset: 0, len: 1000)",
    );

    // `read_at_into` gives the 1000 bytes and does not write after them.
    let mut dst = vec![0xFF; BLOCK];
    assert_eq!(ro.read_at_into(0, &mut dst).await.unwrap(), 1000);
    assert_eq!(dst[..1000], [5; 1000]);
    assert_eq!(dst[1000..], [0xFF; BLOCK - 1000]);
}

/// Holds what the code does at this head: the read-only file has no top for `max_io_size`.
#[tokio::test]
async fn break_08_a_read_only_file_takes_a_max_io_size_of_2_tib() {
    let dir = TempDir::new().unwrap();
    let ro = open_file_ro(fragmented(&dir, 4)).await.unwrap();
    let size = 1_usize << 41;
    ro.set_max_io_size(size).unwrap();
    assert_eq!(ro.get_max_io_size(), size);
    let mut dst = vec![0xFF; 4 * BLOCK];
    assert_eq!(ro.read_at_into(0, &mut dst).await.unwrap(), 4 * BLOCK);
    assert_eq!(dst, blocks_of(&[1, 2, 3, 4]));
}

// ---------------------------------------------------------------------------
// data_stat and seek_data (cases 09, 10)
// ---------------------------------------------------------------------------

/// A layer of 32768 bytes with data at sectors 8 to 16, and a record of data at sectors 64
/// to 80, which is past the size.
async fn layer_with_a_record_past_the_size(dir: &TempDir) -> LSMTReadOnlyFile {
    let records = [
        SegmentMapping::new(8, 8, 8, false, 0),
        SegmentMapping::new(64, 16, 16, false, 0),
    ];
    let bytes = sealed_bytes(32768, &pattern(3 * BLOCK), &records, Uuid::now_v7(), None);
    open_file_ro(file_of(dir, "past", &bytes)).await.unwrap()
}

#[tokio::test]
async fn break_09_seek_data_returns_the_length_of_the_list_and_not_the_number_it_added() {
    let dir = TempDir::new().unwrap();
    let ro = layer_with_a_record_past_the_size(&dir).await;
    let mut segments = vec![Segment::new(999, 1)];
    assert_eq!(ro.seek_data(0, 32768, &mut segments).unwrap(), 2);
    assert_eq!(segments, [Segment::new(999, 1), Segment::new(8, 8)]);
}

#[tokio::test]
async fn break_10_seek_data_takes_offsets_inside_a_sector_and_is_not_cut_at_the_size() {
    let dir = TempDir::new().unwrap();
    let ro = layer_with_a_record_past_the_size(&dir).await;

    // The sectors that hold the first and the last byte of the range.
    let cases = [
        (4097, 4098, Segment::new(8, 1)),
        (8191, 8192, Segment::new(15, 1)),
        (4096, 4097, Segment::new(8, 1)),
        (4607, 4609, Segment::new(8, 2)),
    ];
    for (begin, end, segment) in cases {
        let mut segments = Vec::new();
        assert_eq!(
            ro.seek_data(begin, end, &mut segments).unwrap(),
            1,
            "{begin} to {end}"
        );
        assert_eq!(segments, [segment], "{begin} to {end}");
    }

    // `data_stat` looks up to the size; `seek_data` looks up to the end that it is given.
    assert_eq!(ro.data_stat().valid_data_size, BLOCK_U64);
    let mut segments = Vec::new();
    assert_eq!(ro.seek_data(0, MIB, &mut segments).unwrap(), 2);
    assert_eq!(segments, [Segment::new(8, 8), Segment::new(64, 16)]);
    assert!(ro.read_at(32768, BLOCK).await.unwrap().is_empty());
}

// ---------------------------------------------------------------------------
// stack_files (cases 04, 05, 11)
// ---------------------------------------------------------------------------

/// With `check_order` a layer with no parent that has a layer under it is refused, also
/// where the two lower layers are given in the wrong order.
#[tokio::test]
async fn break_04_check_order_refuses_two_lower_layers_in_the_wrong_order() {
    let dir = TempDir::new().unwrap();
    let ids = [Uuid::now_v7(), Uuid::now_v7()];
    let base = write_layer(&dir, "base", MIB, &[(0, 1)], ids[0], None);
    let top = write_layer(&dir, "top", MIB, &[(0, 2)], ids[1], Some(ids[0]));
    // The newest first: the wrong order.
    let lower = open_files_ro(&[top, base]).await.unwrap();
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();

    assert_message(
        &refused(stack_files(&file, &lower, true).await.map(drop)),
        "layer 0 names no parent: its parent uuid field is empty, no uuid or the nil uuid, \
         and a layer lies under it",
    );
}

#[tokio::test]
async fn break_05_check_order_refuses_a_wrong_middle_parent_and_a_wrong_order() {
    let dir = TempDir::new().unwrap();
    let [base_id, mid_id, top_id, wrong_id] = [(); 4].map(|()| Uuid::now_v7());
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();

    // The parent of the middle layer is not the base.
    let base = write_layer(&dir, "base", MIB, &[(0, 1)], base_id, None);
    let mid = write_layer(&dir, "mid", MIB, &[(0, 2)], mid_id, Some(wrong_id));
    let top = write_layer(&dir, "top", MIB, &[(4096, 3)], top_id, Some(mid_id));
    let lower = open_files_ro(&[base, mid, top]).await.unwrap();
    let err = refused(stack_files(&file, &lower, true).await.map(drop));
    assert_message(
        &err,
        &format!("parent uuid mismatch at layer 2: got {base_id}, expected {wrong_id}"),
    );
    let stacked = stack_files(&file, &lower, false).await.unwrap();
    assert_eq!(stacked.read_at(0, BLOCK).await.unwrap()[..], [2; BLOCK]);

    // The middle layer names no parent, and it is given as the oldest: the wrong order.
    // The newest layer names the middle one, and the base lies under it.
    let base = write_layer(&dir, "base2", MIB, &[(0, 1)], base_id, None);
    let mid = write_layer(&dir, "mid2", MIB, &[(0, 2)], mid_id, None);
    let top = write_layer(&dir, "top2", MIB, &[(4096, 3)], top_id, Some(mid_id));
    let lower = open_files_ro(&[mid, base, top]).await.unwrap();
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    assert_message(
        &refused(stack_files(&file, &lower, true).await.map(drop)),
        &format!("parent uuid mismatch at layer 1: got {base_id}, expected {mid_id}"),
    );
}

/// Holds what the code does at this head: the size of the stack is that of the write
/// file, and the sizes of the lower layers are not compared with it.
#[tokio::test]
async fn break_11_stack_files_takes_a_write_file_smaller_or_larger_than_the_lower_layers() {
    let dir = TempDir::new().unwrap();
    let base = write_layer(
        &dir,
        "base",
        2 * MIB,
        &[(0, 1), (MIB, 1)],
        Uuid::now_v7(),
        None,
    );
    let lower = open_files_ro(&[base]).await.unwrap();
    assert_eq!(lower.read_at(MIB, BLOCK).await.unwrap()[..], [1; BLOCK]);

    // Smaller: the block of the lower layer at 1 MiB is past the size of the stack.
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    let stacked = stack_files(&file, &lower, false).await.unwrap();
    assert_eq!(stacked.size().await.unwrap(), MIB);
    assert_eq!(stacked.read_at(0, BLOCK).await.unwrap()[..], [1; BLOCK]);
    assert!(stacked.read_at(MIB, BLOCK).await.unwrap().is_empty());

    // Larger: the stack reads zeros past the size of the lower layer.
    let upper = Upper::created(RwLayout::LogStructured, 4 * MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    let stacked = stack_files(&file, &lower, false).await.unwrap();
    assert_eq!(stacked.size().await.unwrap(), 4 * MIB);
    assert_eq!(stacked.read_at(MIB, BLOCK).await.unwrap()[..], [1; BLOCK]);
    assert_eq!(
        stacked.read_at(3 * MIB, BLOCK).await.unwrap()[..],
        [0; BLOCK]
    );
}
