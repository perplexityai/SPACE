//! Tests of the seal that writes its records while it walks the index, and that reads
//! them back a piece at a time. They are not in the ported source.

use super::port_readonly::chain;
use super::port_readwrite_open::{BLOCK, MIB, Upper, refused};
use super::port_readwrite_write::{LAYOUTS, pattern};
use super::port_seal_guards::{ends, run_a_while};
use super::sealed::{layer_of, open_file_ro};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{Result, SealError, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::read_back::{CHECKED_ON, ListCheck, PIECE_RECORDS, check_sealed_layer};
use crate::lsmt_file::readwrite::no_refusal;
use crate::lsmt_file::{
    LSMTFile, LSMTReadOnlyFile, LayerDescriptor, RwLayout, undo_unfinished_seal,
};
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::{ReadOnlyIndex, SegmentMapping};
use async_trait::async_trait;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::mem::size_of;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;
use uuid::Uuid;
use zerocopy::{FromBytes, IntoBytes};

/// The bytes of one record.
const STRIDE: usize = size_of::<DiskSegmentMapping>();

/// Records of 8 sectors that are apart from each other, all of the same 8 sectors of data.
fn apart(count: u64) -> Vec<SegmentMapping> {
    (0..count)
        .map(|n| SegmentMapping::new(n * 16, 8, 8, false, 0))
        .collect()
}

/// An upper with `records` in its index file and a data file that holds what they name.
async fn upper_of(layout: RwLayout, records: &[SegmentMapping]) -> Upper {
    let upper = Upper::created(layout, 4096 * MIB).await;
    upper.write_records(records);
    upper.set_data_len(BLOCK + 64 * 512);
    upper
}

async fn whole(file: &dyn VirtualFile) -> Bytes {
    let size = usize::try_from(file.size().await.unwrap()).unwrap();
    file.read_at(0, size).await.unwrap()
}

/// The trailer that the last block of `bytes` holds.
fn trailer(bytes: &[u8]) -> HeaderTrailer {
    let block = &bytes[bytes.len() - BLOCK as usize..];
    HeaderTrailer::read_from_bytes(&block[..size_of::<HeaderTrailer>()]).unwrap()
}

/// The 16,384th window of the walk ends between two mappings that join into the last
/// record of the first piece.
#[tokio::test]
async fn a_record_that_grows_after_a_full_piece_is_written_whole() {
    let singles = PIECE_RECORDS as u64 - 1;
    let mut records = apart(singles);
    let start = singles * 16;
    for n in 0..3 {
        records.push(SegmentMapping::new(start + n * 8, 8, 8 + n * 8, false, 0));
    }
    let after = start + 64;
    records.extend((0..10).map(|n| SegmentMapping::new(after + n * 16, 8, 8, false, 0)));
    let upper = upper_of(RwLayout::LogStructured, &records).await;
    let file = upper.open(vec![]).await.unwrap();

    file.close_seal().await.unwrap();

    let mut expected = apart(singles);
    expected.push(SegmentMapping::new(start, 24, 8, false, 0));
    expected.extend_from_slice(&records[records.len() - 10..]);
    let bytes = whole(upper.data.as_ref()).await;
    let trailer = trailer(&bytes);
    assert_eq!(trailer.index_size.get(), expected.len() as u64);
    let from = usize::try_from(trailer.index_offset.get()).unwrap();
    let expected: Vec<u8> = expected
        .iter()
        .flat_map(|m| {
            DiskSegmentMapping::from_memory(m)
                .unwrap()
                .as_bytes()
                .to_vec()
        })
        .collect();
    assert!(bytes[from..from + expected.len()] == expected[..]);
}

#[test]
fn one_walk_is_taken_only_where_no_refusal_can_follow() {
    assert!(no_refusal(3, 1 << 50, 3));
    assert!(!no_refusal(4, 1 << 50, 3));
    assert!(!no_refusal(3, (1 << 50) + 1, 3));
}

/// A seal that needs one walk is refused for a header that it cannot take. The header is
/// read before the walk, and no byte is written.
#[tokio::test]
async fn a_seal_of_one_walk_that_is_refused_writes_nothing() {
    let upper = upper_of(RwLayout::LogStructured, &apart(10)).await;
    let file = upper.open(vec![]).await.unwrap();
    // The header gets a version that no file has.
    let block = upper.data.read_at(0, BLOCK as usize).await.unwrap();
    let size = size_of::<HeaderTrailer>();
    let mut header = HeaderTrailer::read_from_bytes(&block[..size]).unwrap();
    header.version = 9;
    upper.data.write_at(0, header.as_bytes()).await.unwrap();
    let data = whole(upper.data.as_ref()).await;
    let index = whole(upper.index.as_ref()).await;

    refused(file.close_seal().await);

    assert!(whole(upper.data.as_ref()).await == data, "the data file");
    assert!(whole(upper.index.as_ref()).await == index, "the index file");
}

/// The data file of a seal. It counts the writes that come after `arm`, holds each until
/// its bit is set, and fails those whose bit is set in `fail`.
struct Writes {
    inner: Arc<LocalFile>,
    armed: AtomicUsize,
    let_go: watch::Sender<u64>,
    fail: AtomicUsize,
    /// The place and the length of each write since `arm`.
    made: Mutex<Vec<(u64, usize)>>,
    running: AtomicUsize,
}

impl Writes {
    fn new(inner: Arc<LocalFile>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            armed: AtomicUsize::new(0),
            let_go: watch::Sender::new(u64::MAX),
            fail: AtomicUsize::new(0),
            made: Mutex::default(),
            running: AtomicUsize::new(0),
        })
    }

    fn arm(&self, let_go: u64, fail: usize) {
        self.let_go.send_replace(let_go);
        self.fail.store(fail, Ordering::SeqCst);
        self.armed.store(1, Ordering::SeqCst);
    }

    fn made(&self) -> Vec<(u64, usize)> {
        self.made.lock().unwrap().clone()
    }
}

#[async_trait]
impl VirtualFile for Writes {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        if self.armed.load(Ordering::SeqCst) == 0 {
            return self.inner.write_at(offset, data).await;
        }
        let number = {
            let mut made = self.made.lock().unwrap();
            made.push((offset, data.len()));
            made.len() - 1
        };
        self.running.fetch_add(1, Ordering::SeqCst);
        let bit = 1u64 << number;
        let mut let_go = self.let_go.subscribe();
        let_go.wait_for(|open| open & bit != 0).await.unwrap();
        let answer = if self.fail.load(Ordering::SeqCst) & (1 << number) != 0 {
            None
        } else {
            Some(self.inner.write_at(offset, data).await)
        };
        self.running.fetch_sub(1, Ordering::SeqCst);
        match answer {
            Some(answer) => answer,
            None => bail!("the disk refused the write"),
        }
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.inner.truncate(size).await
    }

    async fn sync(&self) -> Result<()> {
        self.inner.sync().await
    }
}

/// The second piece of the records fails and the third is written. The file is not a
/// layer, and an undo to the lengths from before the seal gives both files back.
#[tokio::test]
async fn a_seal_with_a_hole_in_its_records_is_undone() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        // A sector of the data file for each record: a hybrid upper refuses a shared one.
        let records: Vec<_> = (0..PIECE_RECORDS as u64 * 2 + 100)
            .map(|n| SegmentMapping::new(n * 16, 1, 8 + n, false, 0))
            .collect();
        let upper = upper_of(layout, &records).await;
        // The data ends with the last byte that a record names, as that of a file with no
        // preallocation does.
        upper.set_data_len(BLOCK + records.len() as u64 * 512);
        let data = Writes::new(upper.data.clone());
        let index = Some(upper.index.clone() as Arc<dyn VirtualFile>);
        let file = crate::lsmt_file::LSMTFile::open(data.clone(), index.clone(), None, vec![])
            .await
            .unwrap();
        let data_before = whole(upper.data.as_ref()).await;
        let index_before = whole(upper.index.as_ref()).await;
        // The first write is held until the third is made. The seal takes the answers in
        // their order, so it does not see the failure of the second before that.
        data.arm(0b110, 0b10);
        let mut seal = Box::pin(file.close_seal());
        let three = async {
            while data.made().len() < 3 {
                assert!(
                    run_a_while(&mut seal).await.is_none(),
                    "{layout:?}: the seal ended"
                );
            }
        };
        ends(three, "three writes were not made").await;
        data.let_go.send_replace(u64::MAX);
        refused(ends(seal, "the seal").await);

        let made = data.made();
        assert_eq!(made.len(), 3, "{layout:?}: records only");
        let (hole, hole_len) = made[1];
        let after = whole(upper.data.as_ref()).await;
        assert_eq!(
            after.len() as u64,
            made[2].0 + made[2].1 as u64,
            "{layout:?}"
        );
        let from = usize::try_from(hole).unwrap();
        if layout == RwLayout::LogStructured {
            assert!(after[from..from + hole_len].iter().all(|byte| *byte == 0));
        }
        refused(open_file_ro(upper.data.clone()).await);
        drop(file);

        let data_len = data_before.len() as u64;
        let index_len = Some(index_before.len() as u64);
        undo_unfinished_seal(upper.data.clone(), index, data_len, index_len)
            .await
            .unwrap();
        assert!(
            whole(upper.data.as_ref()).await == data_before,
            "{layout:?}: data"
        );
        assert!(
            whole(upper.index.as_ref()).await == index_before,
            "{layout:?}: index"
        );
        upper.open(vec![]).await.unwrap();
    }
}

/// Four pieces are written at a time, and after one has failed the seal ends only when
/// each write that started has ended.
#[tokio::test]
async fn a_seal_writes_four_pieces_at_a_time_and_ends_after_all_of_them() {
    let upper = upper_of(
        RwLayout::LogStructured,
        &apart(PIECE_RECORDS as u64 * 5 + 1),
    )
    .await;
    let data = Writes::new(upper.data.clone());
    let file =
        crate::lsmt_file::LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![])
            .await
            .unwrap();
    data.arm(0, 0b1);
    let mut seal = Box::pin(file.close_seal());
    let four = async {
        while data.made().len() < 4 {
            assert!(run_a_while(&mut seal).await.is_none(), "the seal ended");
        }
    };
    ends(four, "four writes were not made").await;
    // The walk has the time to make each further piece.
    for _ in 0..10 {
        assert!(run_a_while(&mut seal).await.is_none(), "the seal ended");
    }
    assert_eq!(data.made().len(), 4);

    // The first fails. The others are held.
    data.let_go.send_replace(0b1);
    for _ in 0..10 {
        assert!(
            run_a_while(&mut seal).await.is_none(),
            "the seal ended with writes that run"
        );
    }
    data.let_go.send_replace(u64::MAX);
    refused(ends(seal, "the seal").await);
    assert_eq!(data.running.load(Ordering::SeqCst), 0);
    assert_eq!(data.made().len(), 4, "no write after the failure");
}

#[tokio::test]
async fn the_read_back_of_a_seal_checks_off_the_runtime_thread() {
    let upper = upper_of(RwLayout::LogStructured, &apart(10)).await;
    let file = upper.open(vec![]).await.unwrap();

    file.close_seal().await.unwrap();

    let threads = CHECKED_ON.lock().unwrap();
    assert!(!threads.is_empty(), "no piece was checked");
    assert!(!threads.contains(&std::thread::current().id()));
}

#[test]
fn a_list_in_pieces_is_refused_as_the_whole_list_is() {
    let at = |offset, length| SegmentMapping::new(offset, length, 8, false, 0);
    let mut unbacked = at(16, 8);
    unbacked.moffset = NO_PHYSICAL_OFFSET;
    let mut past_marker = at(16, 8);
    past_marker.moffset = NO_PHYSICAL_OFFSET - 4;
    let zeros = SegmentMapping::new(16, 8, NO_PHYSICAL_OFFSET - 4, true, 0);
    let lists = [
        vec![],
        vec![at(0, 8), at(8, 8), at(32, 8)],
        vec![at(0, 8), zeros, at(24, 8)],
        vec![at(0, 8), at(7, 8), at(32, 8)],
        vec![at(32, 8), at(0, 8)],
        vec![at(0, 8), at(32, 8), at(16, 8)],
        vec![at(0, 8), at(16, 0), at(32, 8)],
        vec![at(0, 8), unbacked],
        vec![at(0, 8), past_marker],
        vec![at(0, 8), at(u64::MAX - 1, 8)],
    ];
    for list in lists {
        let whole = ReadOnlyIndex::new(list.clone()).map(drop);
        let mut check = ListCheck::default();
        let pieces = list.iter().try_for_each(|m| check.take(*m));
        assert_eq!(pieces, whole, "{list:?}");
    }
}

/// Changes the bytes that a read of a place gives, and gives how many of them the read
/// is said to have taken.
type Change = Box<dyn Fn(u64, &mut [u8]) -> usize + Send + Sync>;

/// A sealed layer file whose reads are falsified.
struct Falsified {
    inner: Arc<LocalFile>,
    change: Change,
}

#[async_trait]
impl VirtualFile for Falsified {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.inner.read_at_into(offset, dst).await?;
        Ok((self.change)(offset, dst))
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }
}

/// Changes the block of the header or of the trailer at `at`.
fn block(at: u64, change: fn(&mut HeaderTrailer)) -> Change {
    Box::new(move |offset, bytes| {
        if offset == at {
            let size = size_of::<HeaderTrailer>();
            let mut block = HeaderTrailer::read_from_bytes(&bytes[..size]).unwrap();
            change(&mut block);
            bytes[..size].copy_from_slice(block.as_bytes());
        }
        bytes.len()
    })
}

/// A read that covers `end` takes the bytes before it only.
fn short(end: u64) -> Change {
    Box::new(move |offset, bytes| match end.checked_sub(offset) {
        Some(taken) if taken < bytes.len() as u64 => usize::try_from(taken).unwrap(),
        _ => bytes.len(),
    })
}

/// Puts `record` in the place of the record `number` of the index at `index`.
fn record(index: u64, number: u64, record: [u8; STRIDE]) -> Change {
    Box::new(move |offset, bytes| {
        let at = index + number * STRIDE as u64;
        if let Some(start) = at.checked_sub(offset)
            && let Ok(start) = usize::try_from(start)
            && let Some(place) = bytes.get_mut(start..start + STRIDE)
            && offset >= index
        {
            place.copy_from_slice(&record);
        }
        bytes.len()
    })
}

fn bytes_of(mapping: SegmentMapping) -> [u8; STRIDE] {
    let record = DiskSegmentMapping::from_memory(&mapping).unwrap();
    record.as_bytes().try_into().unwrap()
}

/// Each check of an open refuses the same file in the read-back of a seal, with the same
/// message. The records are more than one piece.
#[tokio::test]
async fn the_read_back_refuses_what_an_open_refuses() {
    let count = PIECE_RECORDS as u64 + 100;
    let upper = upper_of(RwLayout::LogStructured, &apart(count)).await;
    upper
        .open(vec![])
        .await
        .unwrap()
        .close_seal()
        .await
        .unwrap();
    let bytes = whole(upper.data.as_ref()).await;
    let last = bytes.len() as u64 - BLOCK;
    let index = trailer(&bytes).index_offset.get();
    let border = PIECE_RECORDS as u64;
    let at = |offset, moffset| SegmentMapping::new(offset, 8, moffset, false, 0);
    // A data record at the marker, which no record can be made of: it is made as zeros
    // and the bit of the zeros is then taken away.
    let mut unbacked = bytes_of(SegmentMapping::new(16, 8, NO_PHYSICAL_OFFSET, true, 0));
    unbacked[14] &= 0x7f;

    let cases: Vec<(&str, Change)> = vec![
        ("header magic", block(0, |h| h.magic0 = 0.into())),
        ("header type", block(0, HeaderTrailer::set_trailer)),
        ("header version", block(0, |h| h.version = 9)),
        ("short header", short(100)),
        ("trailer magic", block(last, |h| h.magic0 = 0.into())),
        ("trailer type", block(last, HeaderTrailer::set_header)),
        ("trailer version", block(last, |h| h.version = 9)),
        ("another id in the trailer", block(last, |h| h.uuid[0] ^= 1)),
        ("short trailer", short(last + 100)),
        ("virtual size", block(last, |h| h.virtual_size = 513.into())),
        (
            "index count",
            block(last, |h| h.index_size = u64::MAX.into()),
        ),
        ("index start", block(last, |h| h.index_offset = 512.into())),
        (
            "index end",
            block(last, |h| h.index_size = (1 << 27).into()),
        ),
        ("short records", short(index + 100)),
        ("short second piece", short(index + border * STRIDE as u64)),
        (
            "length 0",
            record(index, 1, bytes_of(SegmentMapping::new(16, 0, 8, false, 0))),
        ),
        ("no data place", record(index, 1, unbacked)),
        ("data in the header", record(index, 1, bytes_of(at(16, 1)))),
        (
            "data past the index",
            record(index, 1, bytes_of(at(16, index / 512))),
        ),
        ("overlap", record(index, 1, bytes_of(at(4, 8)))),
        (
            "overlap across pieces",
            record(index, border, bytes_of(at((border - 1) * 16 + 4, 8))),
        ),
    ];
    let good: Change = Box::new(|_, bytes| bytes.len());
    let zeros = bytes_of(SegmentMapping::new(16, 8, NO_PHYSICAL_OFFSET - 4, true, 0));
    for change in [good, record(index, 1, zeros)] {
        let file: Arc<dyn VirtualFile> = Arc::new(Falsified {
            inner: upper.data.clone(),
            change,
        });
        check_sealed_layer(&file).await.unwrap();
        LSMTReadOnlyFile::open(layer_of(file).await).await.unwrap();
    }
    for (name, change) in cases {
        let file: Arc<dyn VirtualFile> = Arc::new(Falsified {
            inner: upper.data.clone(),
            change,
        });
        let open = LSMTReadOnlyFile::open(layer_of(file.clone()).await).await;
        assert!(open.is_err(), "{name}: the open takes the file");
        let read_back = check_sealed_layer(&file).await;
        assert!(read_back.is_err(), "{name}: the read-back takes the file");
        assert_eq!(
            format!("{:#}", read_back.unwrap_err()),
            format!("{:#}", refused(open)),
            "{name}"
        );
    }
}

/// What another writer of the data file does while a seal writes it.
#[derive(Clone, Copy, Debug)]
enum Meddling {
    /// Puts a copy of the trailer block after the trailer.
    Longer,
    /// Gives the header and the trailer the uuid of another layer.
    OtherUuid,
}

/// A data file that another writer changes at the first sync after `armed` is set.
struct Meddled {
    inner: Arc<LocalFile>,
    armed: Mutex<Option<Meddling>>,
}

impl Meddled {
    async fn meddle(&self, meddling: Meddling) -> Result<()> {
        let end = self.inner.size().await?;
        let last = end - BLOCK;
        let other = Uuid::now_v7();
        let places = match meddling {
            Meddling::Longer => vec![(last, end)],
            Meddling::OtherUuid => vec![(0, 0), (last, last)],
        };
        for (from, to) in places {
            let mut bytes = self.inner.read_at(from, BLOCK as usize).await?.to_vec();
            if let Meddling::OtherUuid = meddling {
                let size = size_of::<HeaderTrailer>();
                let mut block = HeaderTrailer::read_from_bytes(&bytes[..size]).unwrap();
                block.set_uuid(&other);
                bytes[..size].copy_from_slice(block.as_bytes());
            }
            self.inner.write_at(to, &bytes).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl VirtualFile for Meddled {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.inner.read_at_into(offset, dst).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }

    async fn sync(&self) -> Result<()> {
        let meddling = self.armed.lock().unwrap().take();
        if let Some(meddling) = meddling {
            self.meddle(meddling).await?;
        }
        self.inner.sync().await
    }
}

#[tokio::test]
async fn a_seal_is_refused_where_the_file_does_not_have_the_length_or_the_uuid_it_wrote() {
    for meddling in [Meddling::Longer, Meddling::OtherUuid] {
        let upper = Upper::created(RwLayout::LogStructured, MIB).await;
        let data = Arc::new(Meddled {
            inner: upper.data.clone(),
            armed: Mutex::new(None),
        });
        let index = Some(upper.index.clone() as Arc<dyn VirtualFile>);
        let file = LSMTFile::open(data.clone(), index, None, vec![])
            .await
            .unwrap();
        file.write_at(0, &pattern(512, 1)).await.unwrap();
        *data.armed.lock().unwrap() = Some(meddling);

        let error = file.close_seal().await.err();

        let size = upper.data.size().await.unwrap();
        let want = match meddling {
            Meddling::Longer => SealError::FileSize {
                sealed: size - BLOCK,
                found: size,
            },
            Meddling::OtherUuid => SealError::OtherLayer { sealed: upper.uuid },
        };
        let text = error.map(|error| chain(&error));
        assert_eq!(text, Some(want.to_string()), "{meddling:?}");
    }
}

#[tokio::test]
async fn a_write_of_the_last_sector_is_read_from_the_sealed_file() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        let data = pattern(512, 1);
        file.write_at(MIB - 512, &data).await.unwrap();

        file.close_seal().await.unwrap();

        let sealed = open_file_ro(upper.data.clone()).await.unwrap();
        let read = sealed.read_at(MIB - 512, 512).await.unwrap();
        assert!(read == data, "{layout:?}");
    }
}

#[tokio::test]
async fn the_read_back_refuses_a_bad_last_record_that_is_alone_in_its_piece() {
    let border = PIECE_RECORDS as u64;
    let upper = upper_of(RwLayout::LogStructured, &apart(border + 1)).await;
    let file = upper.open(vec![]).await.unwrap();
    file.close_seal().await.unwrap();
    let index = trailer(&whole(upper.data.as_ref()).await)
        .index_offset
        .get();
    let at = |length, moffset| SegmentMapping::new(border * 16, length, moffset, false, 0);

    for (name, bad) in [("length 0", at(0, 8)), ("data in the header", at(8, 1))] {
        let file: Arc<dyn VirtualFile> = Arc::new(Falsified {
            inner: upper.data.clone(),
            change: record(index, border, bytes_of(bad)),
        });
        let read_back = check_sealed_layer(&file).await;
        assert!(read_back.is_err(), "{name}: the read-back takes the file");
        assert_eq!(
            format!("{:#}", read_back.unwrap_err()),
            format!(
                "{:#}",
                refused(LSMTReadOnlyFile::open(layer_of(file).await).await)
            ),
            "{name}"
        );
    }
}

#[tokio::test]
async fn a_seal_of_three_pieces_writes_each_record_at_its_place() {
    let records = apart(PIECE_RECORDS as u64 * 2 + 100);
    let upper = upper_of(RwLayout::LogStructured, &records).await;
    let file = upper.open(vec![]).await.unwrap();

    file.close_seal().await.unwrap();

    let bytes = whole(upper.data.as_ref()).await;
    let trailer = trailer(&bytes);
    assert_eq!(trailer.index_size.get(), records.len() as u64);
    let from = usize::try_from(trailer.index_offset.get()).unwrap();
    // What one write of the whole index holds.
    let mut expected: Vec<u8> = records.iter().flat_map(|m| bytes_of(*m)).collect();
    expected.resize(expected.len().next_multiple_of(512), 0xff);
    assert!(bytes[from..from + expected.len()] == expected[..]);
}

/// The upper holds only its header when it is open, so it keeps a digest of its data file.
#[tokio::test]
async fn the_digest_takes_two_full_pieces_in_the_order_of_their_places() {
    let upper = Upper::created(RwLayout::LogStructured, 1024 * MIB).await;
    let data = Writes::new(upper.data.clone());
    let file =
        crate::lsmt_file::LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![])
            .await
            .unwrap();
    // Every second sector, so that no two records join.
    for n in 0..PIECE_RECORDS as u64 * 2 {
        file.write_at(n * 1024, &[1; 512]).await.unwrap();
    }
    data.arm(0, 0);
    let mut seal = Box::pin(file.close_seal());
    let both = async {
        while data.running.load(Ordering::SeqCst) < 2 {
            assert!(run_a_while(&mut seal).await.is_none(), "the seal ended");
        }
    };
    ends(both, "two writes were not made").await;

    // The second piece is written first.
    data.let_go.send_replace(0b10);
    let second = async {
        while data.running.load(Ordering::SeqCst) > 1 {
            assert!(run_a_while(&mut seal).await.is_none(), "the seal ended");
        }
    };
    ends(second, "the second write did not end").await;
    data.let_go.send_replace(u64::MAX);
    let descriptor = ends(seal, "the seal").await.unwrap();

    let lengths: Vec<usize> = data.made().iter().take(2).map(|(_, len)| *len).collect();
    assert_eq!(lengths, [1 << 20, 1 << 20]);
    let bytes = whole(upper.data.as_ref()).await;
    assert_eq!(
        descriptor,
        Some(LayerDescriptor {
            digest: format!("sha256:{}", hex::encode(Sha256::digest(&bytes))),
            size: bytes.len() as u64,
        })
    );
}
