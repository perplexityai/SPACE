//! Tests of the helpers that make, write, read and check the header block of a writable layer
//! and that load the records of its index file: `parse_uuid_field`, `rw_header`,
//! `write_header_block`, `verify_ht` and `load_index_and_reset_tags` of `helper.rs`, and
//! `file_type` and the constants of `types.rs`; and of `check_alignment`, the check of the
//! range of a read or a write. The source has no test that calls only these.

use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{FileError, FileErrorKind, Result, bail};
use crate::lsmt_file::helper::{
    check_alignment, load_index_and_reset_tags, parse_uuid_field, rw_header, verify_ht,
    write_header_block,
};
use crate::lsmt_file::io::virtual_file::VirtualFile;
#[cfg(target_os = "linux")]
use crate::lsmt_file::tests::probe::direct_io_is_refused;
use crate::lsmt_file::types::{ALIGNMENT_4K, ALIGNMENT_USIZE, HEADER_SIZE, MAX_IO_SIZE};
use crate::lsmt_file::{LSMTFileType, RwLayout};
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::{IndexError, Segment, SegmentMapping};
use async_trait::async_trait;
use bytes::Bytes;
#[cfg(target_os = "linux")]
use pplx_space_test_env::disk_tempdir;
use std::error::Error;
use std::fs;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;
use uuid::Uuid;
use zerocopy::IntoBytes;
use zerocopy::little_endian::U64;

const UPPER_UUID: Uuid = Uuid::from_u128(0x0123_4567_89ab_cdef_fedc_ba98_7654_3210);
const UPPER_UUID_TEXT: &[u8; 36] = b"01234567-89ab-cdef-fedc-ba9876543210";
const PARENT_UUID: Uuid = Uuid::from_u128(0xffee_ddcc_bbaa_9988_7766_5544_3322_1100);
const PARENT_UUID_TEXT: &[u8; 36] = b"ffeeddcc-bbaa-9988-7766-554433221100";
/// The size of `HeaderTrailer`.
const HEADER_LEN: usize = 390;
/// The three layouts of a writable layer.
const LAYOUTS: [RwLayout; 3] = [
    RwLayout::LogStructured,
    RwLayout::Sparse,
    RwLayout::HybridLogStructured,
];

fn assert_message(err: &FileError, text: &str) {
    assert_eq!(err.to_string(), text);
    assert_eq!(err.kind(), FileErrorKind::Other);
    assert!(err.source().is_none());
}

/// One call of `write_at`: the offset, the bytes, and the address of the buffer modulo 512.
struct Write {
    offset: u64,
    bytes: Vec<u8>,
    address_in_sector: usize,
}

/// A file in memory. A test can cut each read to `read_limit` bytes, give `size` another
/// answer than the count of its bytes, and make the read, the write or `size` fail.
#[derive(Default)]
struct MemFile {
    bytes: Mutex<Vec<u8>>,
    writes: Mutex<Vec<Write>>,
    reads: Mutex<Vec<(u64, usize)>>,
    read_limit: Option<usize>,
    size: Option<u64>,
    read_error: Option<&'static str>,
    write_error: Option<&'static str>,
    /// The count that a write returns, when it is not the count of its bytes.
    written: Option<usize>,
    size_error: Option<&'static str>,
}

impl MemFile {
    fn with(bytes: Vec<u8>) -> Self {
        Self {
            bytes: Mutex::new(bytes),
            ..Self::default()
        }
    }

    fn shared(bytes: Vec<u8>) -> Arc<dyn VirtualFile> {
        Arc::new(Self::with(bytes))
    }
}

#[async_trait]
impl VirtualFile for MemFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        if let Some(text) = self.read_error {
            bail!("{text}");
        }
        self.reads.lock().unwrap().push((offset, len));
        let bytes = self.bytes.lock().unwrap();
        let start = usize::try_from(offset).unwrap().min(bytes.len());
        let len = len.min(self.read_limit.unwrap_or(usize::MAX));
        let end = start.saturating_add(len).min(bytes.len());
        Ok(Bytes::copy_from_slice(&bytes[start..end]))
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        if let Some(text) = self.write_error {
            bail!("{text}");
        }
        self.writes.lock().unwrap().push(Write {
            offset,
            bytes: data.to_vec(),
            address_in_sector: data.as_ptr().addr() % 512,
        });
        let mut bytes = self.bytes.lock().unwrap();
        let start = usize::try_from(offset).unwrap();
        let end = start + data.len();
        if bytes.len() < end {
            bytes.resize(end, 0);
        }
        bytes[start..end].copy_from_slice(data);
        Ok(self.written.unwrap_or(data.len()))
    }

    async fn size(&self) -> Result<u64> {
        if let Some(text) = self.size_error {
            bail!("{text}");
        }
        Ok(self.size.unwrap_or(self.bytes.lock().unwrap().len() as u64))
    }
}

/// The header of the data file of a new layer of 1 GiB, with no parent and no tag.
fn header_of(layout: RwLayout) -> HeaderTrailer {
    rw_header(1 << 30, layout, UPPER_UUID, None, None).unwrap()
}

/// A block of 4096 bytes that starts with `header`; the other bytes are zero.
fn block_of(header: &HeaderTrailer) -> Vec<u8> {
    let mut block = vec![0_u8; 4096];
    block[..HEADER_LEN].copy_from_slice(header.as_bytes());
    block
}

// ---------------------------------------------------------------------------
// The constants and the file type of a layout
// ---------------------------------------------------------------------------

#[test]
fn each_layout_has_its_file_type() {
    assert_eq!(RwLayout::LogStructured.file_type(), LSMTFileType::ReadWrite);
    assert_eq!(RwLayout::Sparse.file_type(), LSMTFileType::SparseReadWrite);
    assert_eq!(
        RwLayout::HybridLogStructured.file_type(),
        LSMTFileType::HybridReadWrite
    );
}

/// On Linux every layout is supported, and the call gives the layout back.
#[cfg(target_os = "linux")]
#[test]
fn ensure_supported_gives_the_layout_back_on_linux() {
    for layout in LAYOUTS {
        assert_eq!(layout.ensure_supported().unwrap(), layout);
    }
}

/// The default limit of one I/O is 4 MiB. That is 8192 sectors, so one mapping of a write of
/// that size fits the 14 bits that a record has for a length.
#[test]
fn the_default_limit_of_one_io_is_4_mib_and_fits_the_length_of_a_record() {
    assert_eq!(MAX_IO_SIZE, 4 << 20);
    assert_eq!(ALIGNMENT_USIZE, 512);
    assert_eq!(ALIGNMENT_4K, 4096);
    assert_eq!(HEADER_SIZE, 4096);
    assert!(MAX_IO_SIZE.is_multiple_of(ALIGNMENT_4K));
    assert!(MAX_IO_SIZE / ALIGNMENT_USIZE <= Segment::MAX_LENGTH as usize);
}

// ---------------------------------------------------------------------------
// check_alignment
// ---------------------------------------------------------------------------

/// An offset and a length are taken when both are whole sectors of 512 bytes.
#[test]
fn check_alignment_takes_whole_sectors_and_refuses_each_other_range() {
    for (offset, len) in [
        (0, 0),
        (0, 512),
        (512, 4096),
        (u64::MAX - 511, usize::MAX - 511),
    ] {
        check_alignment(offset, len).unwrap();
    }
    for (offset, len) in [
        (1, 512),
        (511, 512),
        (513, 512),
        (u64::MAX, 512),
        (0, 1),
        (0, 511),
        (512, 513),
        (4096, usize::MAX),
    ] {
        let err = check_alignment(offset, len).unwrap_err();
        assert_message(
            &err,
            &format!("IO must be aligned to 512 bytes (offset: {offset}, len: {len})"),
        );
    }
}

// ---------------------------------------------------------------------------
// parse_uuid_field
// ---------------------------------------------------------------------------

#[test]
fn parse_uuid_field_reads_the_text_before_the_first_zero_byte() {
    // The field of a header: 36 characters and a zero byte.
    let mut field = [0_u8; 37];
    field[..36].copy_from_slice(UPPER_UUID_TEXT);
    assert_eq!(parse_uuid_field(&field), Some(UPPER_UUID));

    // A field without a zero byte is read to its end.
    assert_eq!(parse_uuid_field(UPPER_UUID_TEXT), Some(UPPER_UUID));

    // Bytes after the first zero byte are not read.
    let mut long = [b'x'; 64];
    long[..36].copy_from_slice(UPPER_UUID_TEXT);
    long[36] = 0;
    assert_eq!(parse_uuid_field(&long), Some(UPPER_UUID));

    // The text can have each form that `Uuid::parse_str` takes, for example 32 digits.
    assert_eq!(
        parse_uuid_field(b"0123456789abcdeffedcba9876543210\0"),
        Some(UPPER_UUID)
    );
}

#[test]
fn parse_uuid_field_gives_none_for_a_field_without_a_uuid() {
    assert_eq!(parse_uuid_field(&[]), None);
    assert_eq!(parse_uuid_field(&[0_u8; 37]), None);

    // A zero byte at the start ends the text there.
    let mut field = [0_u8; 37];
    field[1..37].copy_from_slice(UPPER_UUID_TEXT);
    assert_eq!(parse_uuid_field(&field), None);

    // Text that is cut by a zero byte, text that is no UUID, and bytes that are no text.
    let mut cut = [0_u8; 37];
    cut[..35].copy_from_slice(&UPPER_UUID_TEXT[..35]);
    assert_eq!(parse_uuid_field(&cut), None);
    assert_eq!(parse_uuid_field(b"not-a-uuid\0"), None);
    assert_eq!(parse_uuid_field(&[0xff_u8; 36]), None);
}

// ---------------------------------------------------------------------------
// rw_header
// ---------------------------------------------------------------------------

/// The header of each layout: the two magic values, the size of the struct, the virtual
/// size, the flags of an unsealed header of a data file with the flag of the layout, and the
/// other fields as `HeaderTrailer::new` leaves them.
#[test]
fn rw_header_sets_the_size_the_virtual_size_and_the_flags_of_the_layout() {
    for (layout, flags) in [
        (RwLayout::LogStructured, 0b00_0011),
        (RwLayout::Sparse, 0b01_0011),
        (RwLayout::HybridLogStructured, 0b10_0011),
    ] {
        let header = rw_header(12345 * 512, layout, UPPER_UUID, None, None).unwrap();
        assert!(header.verify_magic());
        assert_eq!(header.size.get(), 390);
        assert_eq!(header.virtual_size.get(), 12345 * 512);
        assert_eq!(header.flags.get(), flags, "{layout:?}");
        assert!(header.is_header() && header.is_data_file() && !header.is_sealed());
        assert_eq!(header.is_sparse_rw(), layout == RwLayout::Sparse);
        assert_eq!(
            header.is_hybrid_rw(),
            layout == RwLayout::HybridLogStructured
        );
        assert_eq!(header.index_offset.get(), 0);
        assert_eq!(header.index_size.get(), 0);
        assert_eq!(header.reserved.get(), 0);
        assert_eq!((header.version, header.sub_version), (1, 1));
    }
}

/// A UUID is stored as 36 characters with a zero byte after them. A layer without a parent
/// has a parent field of zero bytes.
#[test]
fn rw_header_stores_each_uuid_as_text_with_a_zero_byte_after_it() {
    let header = rw_header(
        8192,
        RwLayout::LogStructured,
        UPPER_UUID,
        Some(PARENT_UUID),
        None,
    )
    .unwrap();
    assert_eq!(&header.uuid[..36], UPPER_UUID_TEXT);
    assert_eq!(header.uuid[36], 0);
    assert_eq!(&header.parent_uuid[..36], PARENT_UUID_TEXT);
    assert_eq!(header.parent_uuid[36], 0);
    assert_eq!(parse_uuid_field(&header.uuid), Some(UPPER_UUID));
    assert_eq!(parse_uuid_field(&header.parent_uuid), Some(PARENT_UUID));

    let header = header_of(RwLayout::LogStructured);
    assert_eq!(&header.uuid[..36], UPPER_UUID_TEXT);
    assert_eq!(header.parent_uuid, [0_u8; 37]);
    assert_eq!(parse_uuid_field(&header.parent_uuid), None);
}

#[test]
fn rw_header_copies_the_user_tag_and_leaves_zero_bytes_after_it() {
    let tagged = |tag: Option<&[u8]>| {
        rw_header(8192, RwLayout::LogStructured, UPPER_UUID, None, tag)
            .unwrap()
            .user_tag
    };
    assert_eq!(tagged(None), [0_u8; 256]);
    assert_eq!(tagged(Some(b"")), [0_u8; 256]);

    let field = tagged(Some(b"snapshot-7"));
    assert_eq!(&field[..10], b"snapshot-7");
    assert_eq!(&field[10..], &[0_u8; 246]);

    // A tag can fill the field, and then no zero byte ends it.
    let full: Vec<u8> = (0..256_u16)
        .map(|i| u8::try_from(i % 251).unwrap() + 1)
        .collect();
    assert_eq!(tagged(Some(&full)).as_slice(), full.as_slice());
}

/// The field of the tag has 256 bytes. The source copies the first 256 bytes of a longer tag
/// and returns the header.
#[test]
fn rw_header_refuses_a_user_tag_of_more_than_256_bytes() {
    let err = rw_header(
        8192,
        RwLayout::LogStructured,
        UPPER_UUID,
        None,
        Some(&[b't'; 257]),
    )
    .unwrap_err();
    assert_message(
        &err,
        "user tag of 257 bytes is longer than the 256 bytes of its header field",
    );
}

// ---------------------------------------------------------------------------
// write_header_block
// ---------------------------------------------------------------------------

/// The block is one write of 4096 bytes at offset 0: the header, then zero bytes. The buffer
/// starts at a multiple of 512 bytes, as a file with direct I/O needs.
#[tokio::test]
async fn write_header_block_writes_the_header_and_zero_bytes_as_one_aligned_block() {
    let mem = Arc::new(MemFile::with(vec![0xee_u8; 8192]));
    let file: Arc<dyn VirtualFile> = mem.clone();
    let header = rw_header(
        1 << 30,
        RwLayout::HybridLogStructured,
        UPPER_UUID,
        Some(PARENT_UUID),
        Some(b"tag"),
    )
    .unwrap();
    write_header_block(&file, &header).await.unwrap();

    let writes = mem.writes.lock().unwrap();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].offset, 0);
    assert_eq!(writes[0].bytes, block_of(&header));
    assert_eq!(writes[0].address_in_sector, 0);
    assert!(mem.reads.lock().unwrap().is_empty());

    // The bytes after the block stay as they were.
    let bytes = mem.bytes.lock().unwrap();
    assert_eq!(bytes.len(), 8192);
    assert_eq!(&bytes[4096..], &[0xee_u8; 4096]);
}

#[tokio::test]
async fn write_header_block_passes_on_the_error_of_the_write() {
    let file: Arc<dyn VirtualFile> = Arc::new(MemFile {
        write_error: Some("the write failed"),
        ..MemFile::default()
    });
    let err = write_header_block(&file, &header_of(RwLayout::LogStructured))
        .await
        .unwrap_err();
    assert_message(&err, "the write failed");
}

#[tokio::test]
async fn write_header_block_refuses_a_short_write() {
    let file: Arc<dyn VirtualFile> = Arc::new(MemFile {
        written: Some(4095),
        ..MemFile::default()
    });
    let err = write_header_block(&file, &header_of(RwLayout::LogStructured))
        .await
        .unwrap_err();
    assert_message(&err, "a write of 1 byte(s) at offset 4095 took 4095");
}

/// A buffered file of the file system gets the block, and `verify_ht` reads the header back.
#[tokio::test]
async fn write_header_block_and_verify_ht_agree_on_a_buffered_local_file() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("upper.data");
    fs::write(&path, [0xee_u8; 6000]).unwrap();
    let file: Arc<dyn VirtualFile> = Arc::new(LocalFile::open_rw(&path, false).unwrap());
    let header = header_of(RwLayout::Sparse);
    write_header_block(&file, &header).await.unwrap();

    let on_disk = fs::read(&path).unwrap();
    assert_eq!(on_disk.len(), 6000);
    assert_eq!(&on_disk[..4096], block_of(&header).as_slice());
    assert_eq!(&on_disk[4096..], &[0xee_u8; 1904]);

    let read = verify_ht(&file, false, 6000).await.unwrap();
    assert_eq!(read.as_bytes(), header.as_bytes());
}

/// A file with direct I/O takes the block: its length and its offset are whole sectors.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn write_header_block_and_verify_ht_agree_on_a_local_file_with_direct_io() {
    let dir = disk_tempdir().unwrap();
    if direct_io_is_refused(
        "write_header_block_and_verify_ht_agree_on_a_local_file_with_direct_io",
        dir.path(),
    ) {
        return;
    }
    let path = dir.path().join("upper.data");
    let file: Arc<dyn VirtualFile> =
        Arc::new(LocalFile::builder().direct_io(true).open(&path).unwrap());
    let header = header_of(RwLayout::HybridLogStructured);
    write_header_block(&file, &header).await.unwrap();
    assert_eq!(fs::read(&path).unwrap(), block_of(&header));

    let read = verify_ht(&file, false, 4096).await.unwrap();
    assert_eq!(read.as_bytes(), header.as_bytes());
}

// ---------------------------------------------------------------------------
// verify_ht
// ---------------------------------------------------------------------------

/// A sealed trailer of a data file, as the last block of a sealed layer has it.
fn sealed_trailer() -> HeaderTrailer {
    let mut trailer = header_of(RwLayout::LogStructured);
    trailer.set_trailer();
    trailer.set_sealed();
    trailer.index_offset = U64::new(4096);
    trailer.index_size = U64::new(3);
    trailer
}

/// The header is read with one read of 4096 bytes at offset 0, and the size that the caller
/// gives is not looked at.
#[tokio::test]
async fn verify_ht_reads_the_header_from_the_first_block() {
    for layout in LAYOUTS {
        let header = header_of(layout);
        let mut bytes = block_of(&header);
        bytes.extend_from_slice(&[0xee_u8; 4096]);
        let mem = Arc::new(MemFile::with(bytes));
        let file: Arc<dyn VirtualFile> = mem.clone();
        for file_size in [0, 8192, u64::MAX] {
            let read = verify_ht(&file, false, file_size).await.unwrap();
            assert_eq!(read.as_bytes(), header.as_bytes());
        }
        assert_eq!(*mem.reads.lock().unwrap(), [(0, 4096); 3]);
    }
}

/// A read that gives the 390 bytes of the struct is enough for the header; one byte less is
/// not.
#[tokio::test]
async fn verify_ht_takes_a_header_read_of_390_bytes_and_refuses_389() {
    let header = header_of(RwLayout::LogStructured);
    let block = block_of(&header);

    let file = MemFile::shared(block[..HEADER_LEN].to_vec());
    let read = verify_ht(&file, false, 390).await.unwrap();
    assert_eq!(read.as_bytes(), header.as_bytes());

    let file = MemFile::shared(block[..HEADER_LEN - 1].to_vec());
    let err = verify_ht(&file, false, 389).await.unwrap_err();
    assert_message(&err, "failed to read file header.");

    let file = MemFile::shared(Vec::new());
    let err = verify_ht(&file, false, 0).await.unwrap_err();
    assert_message(&err, "failed to read file header.");
}

#[tokio::test]
async fn verify_ht_refuses_a_first_block_that_is_not_a_header_of_this_format() {
    let good = header_of(RwLayout::LogStructured);

    let mut magic0 = good;
    magic0.magic0 = U64::new(HeaderTrailer::MAGIC0 + 1);
    let mut magic1 = good;
    magic1.magic1[15] ^= 1;
    let mut trailer = good;
    trailer.set_trailer();

    for (name, header) in [("magic0", magic0), ("magic1", magic1), ("trailer", trailer)] {
        let file = MemFile::shared(block_of(&header));
        let err = verify_ht(&file, false, 4096).await.unwrap_err();
        assert_eq!(err.to_string(), "header magic/type don't match", "{name}");
        assert_eq!(err.kind(), FileErrorKind::Other);
    }

    // An index file has a header too, and a sealed header is a header.
    let mut index = good;
    index.set_index_file();
    let mut sealed = good;
    sealed.set_sealed();
    for header in [index, sealed] {
        let file = MemFile::shared(block_of(&header));
        let read = verify_ht(&file, false, 4096).await.unwrap();
        assert_eq!(read.as_bytes(), header.as_bytes());
    }
}

/// The trailer is read with one read of 4096 bytes that ends at the size that the caller
/// gives.
#[tokio::test]
async fn verify_ht_reads_the_trailer_from_the_last_block_of_the_given_size() {
    let trailer = sealed_trailer();
    let mut bytes = block_of(&header_of(RwLayout::LogStructured));
    bytes.extend_from_slice(&[0xee_u8; 4096]);
    bytes.extend_from_slice(&block_of(&trailer));
    let mem = Arc::new(MemFile::with(bytes));
    let file: Arc<dyn VirtualFile> = mem.clone();

    let read = verify_ht(&file, true, 12288).await.unwrap();
    assert_eq!(read.as_bytes(), trailer.as_bytes());
    assert_eq!(*mem.reads.lock().unwrap(), [(8192, 4096)]);

    // With another size the block that is read is not the trailer.
    let err = verify_ht(&file, true, 8192).await.unwrap_err();
    assert_message(
        &err,
        "trailer magic, trailer type, file type or sealedness doesn't match",
    );

    // A file of one block: the trailer is that block.
    let file = MemFile::shared(block_of(&trailer));
    let read = verify_ht(&file, true, 4096).await.unwrap();
    assert_eq!(read.as_bytes(), trailer.as_bytes());
}

#[tokio::test]
async fn verify_ht_refuses_a_size_below_one_block_and_a_short_read_of_the_trailer() {
    let trailer = sealed_trailer();
    let file = MemFile::shared(block_of(&trailer));
    let err = verify_ht(&file, true, 4095).await.unwrap_err();
    assert_message(&err, "File too small for trailer");
    let err = verify_ht(&file, true, 0).await.unwrap_err();
    assert_message(&err, "File too small for trailer");

    // 390 bytes of the last block are enough, and 389 are not.
    let mut bytes = vec![0xee_u8; 4096];
    bytes.extend_from_slice(&block_of(&trailer)[..HEADER_LEN]);
    let file = MemFile::shared(bytes.clone());
    let read = verify_ht(&file, true, 8192).await.unwrap();
    assert_eq!(read.as_bytes(), trailer.as_bytes());

    bytes.pop();
    let file = MemFile::shared(bytes);
    let err = verify_ht(&file, true, 8192).await.unwrap_err();
    assert_message(&err, "failed to read file trailer.");
}

/// A last block is a trailer only with the magic values, without the header flag, with the
/// type of a data file and with the sealed flag.
#[tokio::test]
async fn verify_ht_refuses_a_last_block_that_is_not_a_sealed_trailer_of_a_data_file() {
    let good = sealed_trailer();

    let mut magic0 = good;
    magic0.magic0 = U64::new(HeaderTrailer::MAGIC0 + 1);
    let mut magic1 = good;
    magic1.magic1[0] ^= 1;
    let mut header = good;
    header.set_header();
    let mut index = good;
    index.set_index_file();
    let mut unsealed = good;
    unsealed.flags.set(good.flags.get() & !0b100);

    for (name, block) in [
        ("magic0", magic0),
        ("magic1", magic1),
        ("header", header),
        ("index", index),
        ("unsealed", unsealed),
    ] {
        let file = MemFile::shared(block_of(&block));
        let err = verify_ht(&file, true, 4096).await.unwrap_err();
        assert_eq!(
            err.to_string(),
            "trailer magic, trailer type, file type or sealedness doesn't match",
            "{name}"
        );
        assert_eq!(err.kind(), FileErrorKind::Other);
    }
}

#[tokio::test]
async fn verify_ht_passes_on_the_error_of_the_read() {
    let file: Arc<dyn VirtualFile> = Arc::new(MemFile {
        read_error: Some("the read failed"),
        ..MemFile::default()
    });
    for is_trailer in [false, true] {
        let err = verify_ht(&file, is_trailer, 4096).await.unwrap_err();
        assert_message(&err, "the read failed");
    }
}

// ---------------------------------------------------------------------------
// load_index_and_reset_tags
// ---------------------------------------------------------------------------

/// A record with these fields as they are, also one that `from_memory` does not give.
fn raw_record(offset: u64, length: u64, moffset: u64, zeroed: bool, tag: u8) -> [u8; 16] {
    let record = DiskSegmentMapping {
        data_low: U64::new(offset | (length << 50)),
        data_high: U64::new(moffset | (u64::from(zeroed) << 55) | (u64::from(tag) << 56)),
    };
    record.as_bytes().try_into().unwrap()
}

/// A file of `lead` bytes of 0xee and then the records.
fn index_bytes(lead: usize, records: &[[u8; 16]]) -> Vec<u8> {
    let mut bytes = vec![0xee_u8; lead];
    for record in records {
        bytes.extend_from_slice(record);
    }
    bytes
}

fn assert_index_error(err: &FileError, expected: IndexError) {
    assert_eq!(err.to_string(), expected.to_string());
    assert_eq!(err.kind(), FileErrorKind::Other);
    assert!(err.source().is_none());
}

/// The records are read from the offset with one read, and they come out in the order of
/// the file, each with the tag 0. The padding record of the source, of the offset
/// `(1 << 50) - 1`, the length 0 and the physical offset 0, is left out. Another record of
/// length 0 is refused.
#[tokio::test]
async fn load_index_gives_the_records_in_the_order_of_the_file_with_the_tag_0() {
    let records = [
        raw_record(100, 8, 2000, false, 7),
        raw_record((1 << 50) - 1, 0, 0, false, 0),
        raw_record(0, 16, 1000, false, 255),
        raw_record(300, 4, NO_PHYSICAL_OFFSET, true, 3),
        raw_record(400, 16383, 9000, true, 0),
    ];
    let mem = Arc::new(MemFile::with(index_bytes(4096, &records)));
    let file: Arc<dyn VirtualFile> = mem.clone();
    let mappings = load_index_and_reset_tags(&file, 4096, 5).await.unwrap();
    assert_eq!(
        mappings,
        [
            SegmentMapping::new(100, 8, 2000, false, 0),
            SegmentMapping::new(0, 16, 1000, false, 0),
            SegmentMapping::new(300, 4, NO_PHYSICAL_OFFSET, true, 0),
            SegmentMapping::new(400, 16383, 9000, true, 0),
        ]
    );
    assert_eq!(*mem.reads.lock().unwrap(), [(4096, 80)]);

    // A count below that of the file reads the first records only, and the offset can be any.
    let mappings = load_index_and_reset_tags(&file, 4096 + 32, 2)
        .await
        .unwrap();
    assert_eq!(
        mappings,
        [
            SegmentMapping::new(0, 16, 1000, false, 0),
            SegmentMapping::new(300, 4, NO_PHYSICAL_OFFSET, true, 0),
        ]
    );
}

/// For a count of 0 the file is not asked for its size and is not read.
#[tokio::test]
async fn load_index_with_a_count_of_0_does_not_touch_the_file() {
    let file: Arc<dyn VirtualFile> = Arc::new(MemFile {
        read_error: Some("the read failed"),
        size_error: Some("no size"),
        ..MemFile::default()
    });
    let mappings = load_index_and_reset_tags(&file, 4096, 0).await.unwrap();
    assert!(mappings.is_empty());
}

#[tokio::test]
async fn load_index_refuses_records_that_are_not_inside_the_file() {
    let records = [raw_record(0, 8, 1000, false, 0); 2];
    let mem = Arc::new(MemFile::with(index_bytes(4096, &records)));
    let file: Arc<dyn VirtualFile> = mem.clone();

    // The two records end at the end of the file.
    assert_eq!(
        load_index_and_reset_tags(&file, 4096, 2)
            .await
            .unwrap()
            .len(),
        2
    );
    for (offset, count) in [(4096, 3), (4097, 2), (4096 + 32, 1), (u64::MAX - 15, 1)] {
        let err = load_index_and_reset_tags(&file, offset, count)
            .await
            .unwrap_err();
        assert_message(&err, "index range exceeds file size");
    }
    // A count whose bytes are past `usize::MAX`.
    let err = load_index_and_reset_tags(&file, 4096, usize::MAX / 16 + 1)
        .await
        .unwrap_err();
    assert_message(&err, "index size overflow");
    // No refused call read the file.
    assert_eq!(*mem.reads.lock().unwrap(), [(4096, 32)]);
}

#[tokio::test]
async fn load_index_refuses_a_read_that_gives_fewer_bytes_than_the_records_have() {
    let records = [raw_record(0, 8, 1000, false, 0); 2];
    let file: Arc<dyn VirtualFile> = Arc::new(MemFile {
        read_limit: Some(31),
        ..MemFile::with(index_bytes(0, &records))
    });
    let err = load_index_and_reset_tags(&file, 0, 2).await.unwrap_err();
    assert_message(&err, "Index file too short");

    // The file says that it has the bytes, and the read gives none.
    let file: Arc<dyn VirtualFile> = Arc::new(MemFile {
        size: Some(4096 + 32),
        ..MemFile::with(vec![0_u8; 4096])
    });
    let err = load_index_and_reset_tags(&file, 4096, 2).await.unwrap_err();
    assert_message(&err, "Index file too short");
}

#[tokio::test]
async fn load_index_passes_on_the_error_of_the_size_and_of_the_read() {
    let file: Arc<dyn VirtualFile> = Arc::new(MemFile {
        size_error: Some("no size"),
        ..MemFile::default()
    });
    let err = load_index_and_reset_tags(&file, 0, 1).await.unwrap_err();
    assert_message(&err, "no size");

    let file: Arc<dyn VirtualFile> = Arc::new(MemFile {
        read_error: Some("the read failed"),
        size: Some(16),
        ..MemFile::default()
    });
    let err = load_index_and_reset_tags(&file, 0, 1).await.unwrap_err();
    assert_message(&err, "the read failed");
}

/// A data record whose physical offset is the "no backing" marker is refused by the decode
/// of the record, with the error of the index. The source refuses it one step later, with
/// the message "data mapping has no physical offset".
#[tokio::test]
async fn load_index_refuses_a_data_record_at_the_marker() {
    let records = [
        raw_record(0, 8, 1000, false, 0),
        raw_record(8, 1, NO_PHYSICAL_OFFSET, false, 0),
    ];
    let file = MemFile::shared(index_bytes(0, &records));
    let err = load_index_and_reset_tags(&file, 0, 2).await.unwrap_err();
    assert_index_error(
        &err,
        IndexError::PhysicalRangePastMarker {
            moffset: NO_PHYSICAL_OFFSET,
            length: 1,
        },
    );
}

/// The source leaves a record of length 0 out before it looks at the physical offset, so it
/// takes a file with a data record of length 0 at the marker. Here the decode refuses it.
#[tokio::test]
async fn load_index_refuses_a_data_record_of_length_0_at_the_marker() {
    let records = [raw_record(8, 0, NO_PHYSICAL_OFFSET, false, 0)];
    let file = MemFile::shared(index_bytes(0, &records));
    let err = load_index_and_reset_tags(&file, 0, 1).await.unwrap_err();
    assert_index_error(
        &err,
        IndexError::PhysicalRangePastMarker {
            moffset: NO_PHYSICAL_OFFSET,
            length: 0,
        },
    );
}

/// The source loads a data record whose physical range goes past the marker. Here the
/// decode refuses it. A range that ends at the marker is loaded.
#[tokio::test]
async fn load_index_refuses_a_data_record_whose_physical_range_goes_past_the_marker() {
    let records = [raw_record(8, 2, NO_PHYSICAL_OFFSET - 2, false, 0)];
    let file = MemFile::shared(index_bytes(0, &records));
    let mappings = load_index_and_reset_tags(&file, 0, 1).await.unwrap();
    assert_eq!(
        mappings,
        [SegmentMapping::new(8, 2, NO_PHYSICAL_OFFSET - 2, false, 0)]
    );

    let records = [raw_record(8, 2, NO_PHYSICAL_OFFSET - 1, false, 0)];
    let file = MemFile::shared(index_bytes(0, &records));
    let err = load_index_and_reset_tags(&file, 0, 1).await.unwrap_err();
    assert_index_error(
        &err,
        IndexError::PhysicalRangePastMarker {
            moffset: NO_PHYSICAL_OFFSET - 1,
            length: 2,
        },
    );
}

/// A zeroed record is loaded with the physical offset that it has, also one whose range goes
/// past the marker: the decode does not check a zeroed record.
#[tokio::test]
async fn load_index_gives_a_zeroed_record_with_the_physical_offset_that_it_has() {
    let records = [
        raw_record(8, 2, NO_PHYSICAL_OFFSET - 1, true, 9),
        raw_record(16, 2, NO_PHYSICAL_OFFSET, true, 9),
    ];
    let file = MemFile::shared(index_bytes(0, &records));
    let mappings = load_index_and_reset_tags(&file, 0, 2).await.unwrap();
    assert_eq!(
        mappings,
        [
            SegmentMapping::new(8, 2, NO_PHYSICAL_OFFSET - 1, true, 0),
            SegmentMapping::new(16, 2, NO_PHYSICAL_OFFSET, true, 0),
        ]
    );
}
