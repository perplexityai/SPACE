//! Tests of `close_seal`: the order of the flag, the lock and the writes, each refusal,
//! what the file holds after the call, and what it holds after a write of the seal fails.

use super::sealed::{open_file_index, open_file_ro, open_files_ro};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::Result;
use crate::lsmt_file::helper::{load_index_and_reset_tags, verify_ht};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::tests::port_local_offload::{hold_the_pool, runtime_with_one_pool_thread};
use crate::lsmt_file::tests::port_readwrite_open::{BLOCK, MIB, Upper, assert_message, refused};
use crate::lsmt_file::tests::port_undo::{Call, Gate as HeldFile};
use crate::lsmt_file::{
    LSMTFile, LayerDescriptor, RwLayout, create_file_rw, read_rw_parent_uuid,
    read_sealed_parent_uuid,
};
use crate::lsmt_index::format::NO_PHYSICAL_OFFSET;
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer};
use crate::lsmt_index::index::{ReadOnlyIndex, SegmentMapping};
use async_trait::async_trait;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::fs;
use std::future::Future;
use std::io::Write;
use std::mem::size_of;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::sync::Notify;
use uuid::Uuid;
use zerocopy::{FromBytes, IntoBytes};

const SEALED: &str = "File is sealed.";
const SIZE: u64 = MIB;
const PARENT: Uuid = Uuid::from_u128(0x1111_2222_3333_4444_5555_6666_7777_8888);
const LAYOUTS: [RwLayout; 3] = [
    RwLayout::LogStructured,
    RwLayout::HybridLogStructured,
    RwLayout::Sparse,
];

/// What a write of the data file does, once it is its turn.
#[derive(Clone, Copy)]
enum Fault {
    /// Writes nothing and fails.
    Fail,
    /// Writes the first half of the bytes and says so.
    Short,
}

/// The data file of an upper, with a gate that holds one write and a fault for one write.
struct Gate {
    inner: Arc<LocalFile>,
    hold_next: AtomicBool,
    arrived: Notify,
    release: Notify,
    /// The writes to go before the fault, and the fault.
    fault: Mutex<Option<(usize, Fault)>>,
    writes: AtomicUsize,
    /// The calls of `truncate` and `sync`.
    other_changes: AtomicUsize,
}

impl Gate {
    fn new(inner: Arc<LocalFile>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            hold_next: AtomicBool::new(false),
            arrived: Notify::new(),
            release: Notify::new(),
            fault: Mutex::new(None),
            writes: AtomicUsize::new(0),
            other_changes: AtomicUsize::new(0),
        })
    }

    /// The `nth` write from now on, from 1, meets `fault`.
    fn fail_write(&self, nth: usize, fault: Fault) {
        *self.fault.lock().unwrap() = Some((nth, fault));
    }

    async fn pass(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        if self.hold_next.swap(false, Ordering::SeqCst) {
            self.arrived.notify_one();
            self.release.notified().await;
        }
        let fault = {
            let mut slot = self.fault.lock().unwrap();
            match slot.as_mut() {
                Some((left, fault)) => {
                    let fault = *fault;
                    *left -= 1;
                    if *left == 0 {
                        *slot = None;
                        Some(fault)
                    } else {
                        None
                    }
                }
                None => None,
            }
        };
        match fault {
            None => self.inner.write_at(offset, data).await,
            Some(Fault::Fail) => crate::lsmt_file::error::bail!("the gate fails this write"),
            Some(Fault::Short) => {
                let (head, _) = data.split_at(data.len() / 2);
                self.inner.write_at(offset, head).await
            }
        }
    }
}

#[async_trait]
impl VirtualFile for Gate {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.inner.read_at_into(offset, dst).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.pass(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.other_changes.fetch_add(1, Ordering::SeqCst);
        self.inner.truncate(size).await
    }

    async fn sync(&self) -> Result<()> {
        self.other_changes.fetch_add(1, Ordering::SeqCst);
        self.inner.sync().await
    }

    async fn seek_data(&self, offset: u64) -> Result<Option<u64>> {
        self.inner.seek_data(offset).await
    }

    async fn seek_hole(&self, offset: u64) -> Result<Option<u64>> {
        self.inner.seek_hole(offset).await
    }
}

/// An upper of `layout` that `create_file_rw` made, with a gate on its data file.
async fn gated(layout: RwLayout) -> (Upper, Arc<Gate>, LSMTFile) {
    let upper = Upper::new();
    let gate = Gate::new(upper.data.clone());
    let mut info = upper.info(layout, SIZE);
    info.fdata = gate.clone();
    let file = create_file_rw(info).await.unwrap();
    (upper, gate, file)
}

/// Three writes of one block each, at three places that do not touch.
async fn write_three(file: &LSMTFile) {
    for (block, byte) in [(9u64, 0x11u8), (1, 0x22), (5, 0x33)] {
        let data = vec![byte; BLOCK as usize];
        assert_eq!(
            file.write_at(block * BLOCK, &data).await.unwrap(),
            data.len()
        );
    }
}

async fn upper_mappings(file: &LSMTFile) -> Vec<SegmentMapping> {
    let index = file.index();
    let index = index.read().await;
    index.upper.dump()
}

async fn contents(file: &LSMTFile) -> Vec<u8> {
    file.read_at(0, SIZE as usize).await.unwrap().to_vec()
}

fn trailer_of(data: &[u8]) -> HeaderTrailer {
    let (_, block) = data.split_at(data.len() - BLOCK as usize);
    let (head, _) = block.split_at(size_of::<HeaderTrailer>());
    HeaderTrailer::read_from_bytes(head).unwrap()
}

/// The records that the trailer at the end of the data file of `upper` points to.
async fn sealed_records(upper: &Upper) -> Vec<SegmentMapping> {
    let file: Arc<dyn VirtualFile> = upper.data.clone();
    let size = file.size().await.unwrap();
    let trailer = verify_ht(&file, true, size).await.unwrap();
    load_index_and_reset_tags(
        &file,
        trailer.index_offset.get(),
        usize::try_from(trailer.index_size.get()).unwrap(),
    )
    .await
    .unwrap()
}

/// The records of `mappings` with the tag 0, as a seal writes them: bytes 0xff to a
/// multiple of 512.
fn record_bytes(mappings: &[SegmentMapping]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for mapping in mappings {
        let mut mapping = *mapping;
        mapping.tag = 0;
        bytes.extend_from_slice(
            DiskSegmentMapping::from_memory(&mapping)
                .unwrap()
                .as_bytes(),
        );
    }
    bytes.resize(bytes.len().next_multiple_of(512), 0xff);
    bytes
}

/// One poll of `call` with a waker that does nothing.
fn poll_once<F: Future + ?Sized>(call: Pin<&mut F>) -> Poll<F::Output> {
    call.poll(&mut Context::from_waker(Waker::noop()))
}

#[tokio::test]
async fn a_write_after_a_seal_is_refused_also_with_no_bytes() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, SIZE).await;
        let file = upper.open(vec![]).await.unwrap();
        write_three(&file).await;
        file.close_seal().await.unwrap();
        let sealed = fs::read(upper.data_path()).unwrap();

        assert_message(&refused(file.write_at(0, &[7u8; 512]).await), SEALED);
        assert_message(&refused(file.write_at(0, &[]).await), SEALED);
        assert_message(&refused(file.write_at(1, &[7u8; 3]).await), SEALED);
        assert!(fs::read(upper.data_path()).unwrap() == sealed, "{layout:?}");
    }
}

#[tokio::test]
async fn a_write_that_waits_for_its_range_while_the_seal_runs_is_refused() {
    let (upper, gate, file) = gated(RwLayout::LogStructured).await;
    let file = Arc::new(file);
    let first = vec![1u8; BLOCK as usize];
    gate.hold_next.store(true, Ordering::SeqCst);
    let running = tokio::spawn({
        let file = file.clone();
        let first = first.clone();
        async move { file.write_at(0, &first).await }
    });
    gate.arrived.notified().await;

    // It passes the check at the entry and waits for the range of the first write.
    let second = vec![2u8; BLOCK as usize];
    let mut waiting = Box::pin(file.write_at(0, &second));
    assert!(poll_once(waiting.as_mut()).is_pending());

    let mut seal = Box::pin(file.close_seal());
    assert!(poll_once(seal.as_mut()).is_pending());
    gate.release.notify_one();
    assert_eq!(running.await.unwrap().unwrap(), first.len());

    // The first write of the seal is held while the second write still waits.
    gate.hold_next.store(true, Ordering::SeqCst);
    tokio::select! {
        sealed = &mut seal => panic!("the seal ended before its first write: {sealed:?}"),
        () = gate.arrived.notified() => {}
    }
    assert!(poll_once(waiting.as_mut()).is_pending());
    gate.release.notify_one();
    seal.await.unwrap();

    assert_message(&refused(waiting.await), SEALED);
    assert_eq!(sealed_records(&upper).await.len(), 1);
    assert_eq!(fs::read(upper.data_path()).unwrap().len() as u64, 4 * BLOCK);
}

#[tokio::test]
async fn a_second_seal_is_refused_and_writes_nothing() {
    let (upper, gate, file) = gated(RwLayout::LogStructured).await;
    write_three(&file).await;
    file.close_seal().await.unwrap();
    let sealed = fs::read(upper.data_path()).unwrap();
    let writes = gate.writes.load(Ordering::SeqCst);

    assert_message(
        &refused(file.close_seal().await),
        "File has already been sealed.",
    );
    assert_eq!(gate.writes.load(Ordering::SeqCst), writes);
    assert!(fs::read(upper.data_path()).unwrap() == sealed);
}

#[tokio::test]
async fn a_short_write_of_any_part_of_the_seal_is_an_error() {
    // The records, the zero bytes and the trailer block, in the order of the writes.
    for (nth, offset, given) in [(1, 16384u64, 512usize), (2, 16896, 3584), (3, 20480, 4096)] {
        let (_upper, gate, file) = gated(RwLayout::LogStructured).await;
        write_three(&file).await;
        gate.fail_write(nth, Fault::Short);
        assert_message(
            &refused(file.close_seal().await),
            &format!(
                "short write of the seal at offset {offset}: {} of {given} bytes",
                given / 2
            ),
        );
        assert_message(&refused(file.write_at(0, &[1u8; 512]).await), SEALED);
    }
}

#[tokio::test]
async fn a_log_or_hybrid_upper_opens_again_after_each_failed_write_of_the_seal() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        for nth in 1..=3 {
            let case = format!("{layout:?}, write {nth}");
            let (upper, gate, file) = gated(layout).await;
            write_three(&file).await;
            let mappings = upper_mappings(&file).await;
            let read = contents(&file).await;
            let before = fs::read(upper.data_path()).unwrap();
            assert_eq!(before.len() as u64, 4 * BLOCK, "{case}");

            gate.fail_write(nth, Fault::Fail);
            assert_message(
                &refused(file.close_seal().await),
                "the gate fails this write",
            );
            assert_message(&refused(file.write_at(0, &[1u8; 512]).await), SEALED);
            drop(file);

            // What the writes before the failed one left after the data.
            let mut left = before;
            if nth > 1 {
                left.extend(record_bytes(&mappings));
            }
            if nth > 2 {
                left.resize(left.len().next_multiple_of(BLOCK as usize), 0);
            }
            assert!(fs::read(upper.data_path()).unwrap() == left, "{case}");

            let file = upper.open(vec![]).await.unwrap();
            assert_eq!(upper_mappings(&file).await, mappings, "{case}");
            assert!(contents(&file).await == read, "{case}");
            let data = vec![0x44u8; 512];
            assert_eq!(file.write_at(2 * BLOCK, &data).await.unwrap(), 512);
            assert_eq!(file.read_at(2 * BLOCK, 512).await.unwrap(), data);
            let mappings = upper_mappings(&file).await;
            file.close_seal().await.unwrap();
            assert_eq!(sealed_records(&upper).await, mappings, "{case}");
        }
    }
}

/// Without an index file the open reads the mappings from the extents of the data file.
/// What a failed seal left there lies past the virtual size and is not read, also where
/// it ends off a sector.
#[tokio::test]
async fn a_sparse_upper_without_an_index_file_opens_after_a_failed_write_of_the_seal() {
    // A write of the records, of the zero bytes or of the trailer block, of which the
    // file takes nothing or a half.
    let cases = [
        (1, Fault::Fail, 0),
        (2, Fault::Fail, 512),
        (3, Fault::Fail, BLOCK),
        (1, Fault::Short, 256),
        (2, Fault::Short, 512 + 1792),
        (3, Fault::Short, BLOCK + 2048),
    ];
    for (nth, fault, tail) in cases {
        let case = format!("write {nth}, {tail} bytes after the virtual size");
        let upper = Upper::new();
        let gate = Gate::new(upper.data.clone());
        let mut info = upper.info(RwLayout::Sparse, SIZE);
        info.fdata = gate.clone();
        info.findex = None;
        let file = create_file_rw(info).await.unwrap();
        write_three(&file).await;
        let mappings = upper_mappings(&file).await;
        let read = contents(&file).await;

        gate.fail_write(nth, fault);
        refused(file.close_seal().await);
        drop(file);
        let left = fs::read(upper.data_path()).unwrap().len() as u64;
        assert_eq!(left, BLOCK + SIZE + tail, "{case}");

        let open = || LSMTFile::open(upper.data.clone(), None, None, vec![]);
        let file = open().await.unwrap();
        assert_eq!(upper_mappings(&file).await, mappings, "{case}");
        assert!(contents(&file).await == read, "{case}");

        // The second seal ends the file as a layer, which no open takes for writes.
        file.close_seal().await.unwrap();
        assert_eq!(sealed_records(&upper).await, mappings, "{case}");
        drop(file);
        assert_message(
            &refused(open().await),
            "Cannot open a Sealed LSMT file in RW mode.",
        );
    }
}

#[tokio::test]
async fn a_sealed_upper_has_its_records_and_trailer_after_its_data() {
    for layout in LAYOUTS {
        for parent in [None, Some(PARENT)] {
            let upper = Upper::new();
            let mut info = upper.info(layout, SIZE);
            info.parent_uuid = parent;
            let file = create_file_rw(info).await.unwrap();
            write_three(&file).await;
            let mappings = upper_mappings(&file).await;
            let before = fs::read(upper.data_path()).unwrap().len();
            file.close_seal().await.unwrap();

            let data = fs::read(upper.data_path()).unwrap();
            let header =
                HeaderTrailer::read_from_bytes(&data[..size_of::<HeaderTrailer>()]).unwrap();
            let trailer = trailer_of(&data);
            assert!(trailer.is_trailer() && trailer.is_data_file() && trailer.is_sealed());
            assert_eq!(trailer.uuid, header.uuid);
            assert_eq!(trailer.parent_uuid, header.parent_uuid);
            let expected = parent.map_or(String::new(), |uuid| uuid.to_string());
            assert_eq!(&header.parent_uuid[..expected.len()], expected.as_bytes());
            assert!(header.parent_uuid[expected.len()..].iter().all(|b| *b == 0));
            assert_eq!(trailer.virtual_size.get(), SIZE);
            assert_eq!(trailer.index_size.get(), 3);

            let start = usize::try_from(trailer.index_offset.get()).unwrap();
            assert_eq!(start, before, "{layout:?}");
            assert!(start >= BLOCK as usize);
            let records = record_bytes(&mappings);
            let end = start + records.len();
            assert!(end <= data.len() - BLOCK as usize);
            assert!(data[start..end] == records, "{layout:?}");
            assert_eq!(data.len(), end.next_multiple_of(4096) + 4096);
            assert_eq!(sealed_records(&upper).await, mappings, "{layout:?}");
        }
    }
}

#[tokio::test]
async fn a_hybrid_seal_starts_at_the_append_cursor_and_cuts_the_preallocated_tail() {
    let upper = Upper::created(RwLayout::HybridLogStructured, SIZE).await;
    let file = upper.open(vec![]).await.unwrap();
    file.set_prealloc_chunk_size(65536);
    write_three(&file).await;
    // The filesystem may refuse the preallocation: then the file has no tail to cut.
    let allocated = fs::metadata(upper.data_path()).unwrap().len();
    if file.get_prealloc_chunk_size() != 0 {
        assert_eq!(allocated, BLOCK + 65536);
    }
    file.close_seal().await.unwrap();

    let data = fs::read(upper.data_path()).unwrap();
    assert_eq!(trailer_of(&data).index_offset.get(), 4 * BLOCK);
    assert_eq!(data.len() as u64, 6 * BLOCK);
}

#[tokio::test]
async fn an_empty_upper_seals_with_no_records() {
    let upper = Upper::created(RwLayout::LogStructured, SIZE).await;
    let file = upper.open(vec![]).await.unwrap();
    file.close_seal().await.unwrap();

    let data = fs::read(upper.data_path()).unwrap();
    let trailer = trailer_of(&data);
    assert_eq!(trailer.index_offset.get(), BLOCK);
    assert_eq!(trailer.index_size.get(), 0);
    assert_eq!(data.len() as u64, 2 * BLOCK);
}

#[tokio::test]
async fn a_seal_gives_the_digest_of_the_sealed_file_where_it_has_one() {
    let (upper, _gate, file) = gated(RwLayout::LogStructured).await;
    write_three(&file).await;
    let descriptor = file.close_seal().await.unwrap();
    let data = fs::read(upper.data_path()).unwrap();
    assert_eq!(
        descriptor,
        Some(LayerDescriptor {
            digest: format!("sha256:{}", hex::encode(Sha256::digest(&data))),
            size: data.len() as u64,
        })
    );

    for layout in [RwLayout::HybridLogStructured, RwLayout::Sparse] {
        let (_upper, _gate, file) = gated(layout).await;
        assert_eq!(file.close_seal().await.unwrap(), None, "{layout:?}");
    }

    // A log upper that holds data when it is opened has no digest of all of it.
    let upper = Upper::created(RwLayout::LogStructured, SIZE).await;
    write_three(&upper.open(vec![]).await.unwrap()).await;
    let file = upper.open(vec![]).await.unwrap();
    assert_eq!(file.close_seal().await.unwrap(), None);
}

#[tokio::test]
async fn a_write_file_made_after_a_seal_reads_the_same_write_over_the_sealed_layer() {
    let lower = Upper::created(RwLayout::LogStructured, SIZE).await;
    let file = lower.open(vec![]).await.unwrap();
    write_three(&file).await;
    let expected = contents(&file).await;
    file.close_seal().await.unwrap();
    drop(file);

    let records = sealed_records(&lower).await;
    let upper = Upper::created(RwLayout::LogStructured, SIZE).await;
    let file = LSMTFile::open(
        upper.data.clone(),
        Some(upper.index.clone()),
        Some(Arc::new(
            crate::lsmt_index::index::ReadOnlyIndex::new(records).unwrap(),
        )),
        vec![lower.data.clone()],
    )
    .await
    .unwrap();
    assert!(contents(&file).await == expected);
    write_three(&file).await;
    assert!(contents(&file).await == expected);
}

#[tokio::test]
async fn known_limit_an_object_opened_before_the_seal_does_not_see_the_flag() {
    let upper = Upper::created(RwLayout::LogStructured, SIZE).await;
    let older = upper.open(vec![]).await.unwrap();
    let file = upper.open(vec![]).await.unwrap();
    write_three(&file).await;
    file.close_seal().await.unwrap();
    let sealed = fs::read(upper.data_path()).unwrap();

    // The older object writes at its own append cursor, over the data of the sealed layer.
    assert_eq!(older.write_at(0, &[9u8; 512]).await.unwrap(), 512);
    let data = fs::read(upper.data_path()).unwrap();
    assert_eq!(data.len(), sealed.len());
    assert!(data[BLOCK as usize..][..512] == [9u8; 512]);
}

/// Writes one block of the byte `block + 1` at each of `blocks`, in that order.
async fn write_blocks(file: &LSMTFile, blocks: &[u64]) {
    for &block in blocks {
        let data = vec![u8::try_from(block).unwrap() + 1; BLOCK as usize];
        assert_eq!(
            file.write_at(block * BLOCK, &data).await.unwrap(),
            data.len()
        );
    }
}

/// The offset, the length and the physical offset of each record, in sectors.
fn places(records: &[SegmentMapping]) -> Vec<(u64, u32, u64)> {
    records
        .iter()
        .map(|m| (m.offset(), m.length(), m.moffset))
        .collect()
}

#[tokio::test]
async fn a_seal_joins_the_mappings_that_are_adjacent_in_both_places() {
    let upper = Upper::created(RwLayout::LogStructured, SIZE).await;
    let file = upper.open(vec![]).await.unwrap();
    write_blocks(&file, &[0, 1]).await;
    assert_eq!(upper_mappings(&file).await.len(), 2);
    file.close_seal().await.unwrap();
    assert_eq!(places(&sealed_records(&upper).await), [(0, 16, 8)]);
}

#[tokio::test]
async fn a_seal_does_not_join_mappings_whose_data_is_not_adjacent() {
    let upper = Upper::created(RwLayout::LogStructured, SIZE).await;
    let file = upper.open(vec![]).await.unwrap();
    write_blocks(&file, &[1, 0, 3, 4]).await;
    file.close_seal().await.unwrap();
    assert_eq!(
        places(&sealed_records(&upper).await),
        [(0, 8, 16), (8, 8, 8), (24, 16, 24)]
    );
}

#[tokio::test]
async fn a_seal_of_more_records_than_the_limit_writes_nothing() {
    let upper = Upper::created(RwLayout::LogStructured, SIZE).await;
    let file = upper.open(vec![]).await.unwrap();
    write_blocks(&file, &[0, 1, 9, 5]).await;
    let before = fs::read(upper.data_path()).unwrap();

    // Four mappings, three records after the join.
    assert_message(
        &refused(file.seal_at_most(2).await),
        "the index of the seal has 3 records, more than 2",
    );
    assert!(fs::read(upper.data_path()).unwrap() == before);
    assert_message(&refused(file.write_at(0, &[1u8; 512]).await), SEALED);

    let file = upper.open(vec![]).await.unwrap();
    file.seal_at_most(3).await.unwrap();
    assert_eq!(sealed_records(&upper).await.len(), 3);
}

#[tokio::test]
async fn a_seal_of_a_file_of_4_tib_has_the_records_of_the_whole_file() {
    const TIB: u64 = 1 << 40;
    let upper = Upper::created(RwLayout::LogStructured, 4 * TIB).await;
    let file = upper.open(vec![]).await.unwrap();
    for offset in [0, 2 * TIB, 3 * TIB] {
        assert_eq!(file.write_at(offset, &[1u8; 512]).await.unwrap(), 512);
    }
    file.close_seal().await.unwrap();
    let offsets: Vec<u64> = sealed_records(&upper)
        .await
        .iter()
        .map(SegmentMapping::offset)
        .collect();
    assert_eq!(offsets, [0, 2 * TIB / 512, 3 * TIB / 512]);
}

#[tokio::test]
async fn the_count_of_mappings_is_that_of_the_write_file() {
    let lower = Upper::created(RwLayout::LogStructured, SIZE).await;
    let file = lower.open(vec![]).await.unwrap();
    write_three(&file).await;
    assert_eq!(file.mapping_count().await, 3);
    file.close_seal().await.unwrap();

    let sealed: Arc<dyn VirtualFile> = lower.data.clone();
    let records = sealed_records(&lower).await;
    assert_eq!(records.len(), 3);
    let index = Arc::new(ReadOnlyIndex::new(records).unwrap());
    let upper = Upper::created(RwLayout::LogStructured, SIZE).await;
    let file = LSMTFile::open(
        upper.data.clone(),
        Some(upper.index.clone()),
        Some(index),
        vec![sealed],
    )
    .await
    .unwrap();
    // The read shows the lower layer, so its mappings are in the index of the file.
    let block = file.read_at(9 * BLOCK, BLOCK as usize).await.unwrap();
    assert!(block == vec![0x11u8; BLOCK as usize]);
    assert_eq!(file.mapping_count().await, 0);
    write_blocks(&file, &[0]).await;
    assert_eq!(file.mapping_count().await, 1);
}

/// Puts `text` into the field of the parent id of the header in the data file of `upper`.
fn set_parent_field(upper: &Upper, text: &[u8]) {
    let mut data = fs::read(upper.data_path()).unwrap();
    let (head, _) = data.split_at_mut(size_of::<HeaderTrailer>());
    let mut header = HeaderTrailer::read_from_bytes(head).unwrap();
    header.parent_uuid.fill(0);
    let (start, _) = header.parent_uuid.split_at_mut(text.len());
    start.copy_from_slice(text);
    head.copy_from_slice(header.as_bytes());
    fs::write(upper.data_path(), data).unwrap();
}

#[tokio::test]
async fn the_parent_id_is_read_from_the_data_file_and_no_file_changes() {
    for parent in [Some(PARENT), None] {
        let upper = Upper::new();
        let mut info = upper.info(RwLayout::LogStructured, SIZE);
        info.parent_uuid = parent;
        write_three(&create_file_rw(info).await.unwrap()).await;
        // A torn record at the end of the index file, which an open would cut.
        let mut index = fs::read(upper.index_path()).unwrap();
        index.extend([7u8; 5]);
        fs::write(upper.index_path(), &index).unwrap();
        let data = fs::read(upper.data_path()).unwrap();

        let gate = Gate::new(upper.data.clone());
        let file: Arc<dyn VirtualFile> = gate.clone();
        assert_eq!(read_rw_parent_uuid(&file).await.unwrap(), parent);

        assert_eq!(gate.writes.load(Ordering::SeqCst), 0);
        assert_eq!(gate.other_changes.load(Ordering::SeqCst), 0);
        assert!(fs::read(upper.data_path()).unwrap() == data);
        assert!(fs::read(upper.index_path()).unwrap() == index);
    }
}

#[tokio::test]
async fn only_a_hyphenated_uuid_is_a_parent_id() {
    let upper = Upper::created(RwLayout::LogStructured, SIZE).await;
    let file: Arc<dyn VirtualFile> = upper.data.clone();
    let hyphenated = PARENT.hyphenated().to_string();

    let uppercase = hyphenated.to_uppercase();
    let with_rest = [&[0u8][..], b"rest"].concat();
    for (field, parent) in [
        (uppercase.as_bytes(), Some(PARENT)),
        // The text ends at the first zero byte.
        (with_rest.as_slice(), None),
    ] {
        set_parent_field(&upper, field);
        assert_eq!(read_rw_parent_uuid(&file).await.unwrap(), parent);
    }

    let simple = PARENT.simple().to_string();
    let (short, _) = hyphenated.split_at(35);
    for field in [
        simple.as_bytes(),
        short.as_bytes(),
        b"not a uuid",
        &[0xff; 36],
    ] {
        set_parent_field(&upper, field);
        assert_message(
            &refused(read_rw_parent_uuid(&file).await),
            "the parent id of the header is not a hyphenated UUID",
        );
    }
}

#[tokio::test]
async fn the_parent_id_of_a_file_with_no_header_is_refused() {
    let upper = Upper::new();
    let file: Arc<dyn VirtualFile> = upper.data.clone();
    assert_message(
        &refused(read_rw_parent_uuid(&file).await),
        "failed to read file header.",
    );
    fs::write(upper.data_path(), vec![0u8; BLOCK as usize]).unwrap();
    assert_message(
        &refused(read_rw_parent_uuid(&file).await),
        "header magic/type don't match",
    );
}

/// Seals `upper` as a layer whose header names [`PARENT`], then puts `text` into the field
/// of the parent id of its trailer.
async fn sealed_with_parent_field(upper: &Upper, text: &[u8]) -> Arc<dyn VirtualFile> {
    let mut info = upper.info(RwLayout::LogStructured, SIZE);
    info.parent_uuid = Some(PARENT);
    let file = create_file_rw(info).await.unwrap();
    write_three(&file).await;
    file.close_seal().await.unwrap();
    let mut data = fs::read(upper.data_path()).unwrap();
    let at = data.len() - BLOCK as usize;
    let (_, last) = data.split_at_mut(at);
    let (head, _) = last.split_at_mut(size_of::<HeaderTrailer>());
    let mut trailer = HeaderTrailer::read_from_bytes(head).unwrap();
    trailer.parent_uuid.fill(0);
    let (start, _) = trailer.parent_uuid.split_at_mut(text.len());
    start.copy_from_slice(text);
    head.copy_from_slice(trailer.as_bytes());
    fs::write(upper.data_path(), data).unwrap();
    upper.data.clone()
}

#[tokio::test]
async fn the_parent_id_of_a_sealed_layer_is_read_from_its_trailer() {
    let other = Uuid::from_u128(7);
    let upper = Upper::new();
    let file = sealed_with_parent_field(&upper, other.to_string().as_bytes()).await;
    let data = fs::read(upper.data_path()).unwrap();

    assert_eq!(read_sealed_parent_uuid(&file).await.unwrap(), Some(other));

    assert!(fs::read(upper.data_path()).unwrap() == data);
}

#[tokio::test]
async fn an_empty_parent_field_and_the_nil_uuid_of_a_trailer_are_no_parent() {
    let nil = Uuid::nil().to_string();
    for field in [b"".as_slice(), nil.as_bytes()] {
        let upper = Upper::new();
        let file = sealed_with_parent_field(&upper, field).await;
        assert_eq!(read_sealed_parent_uuid(&file).await.unwrap(), None);
    }
}

#[tokio::test]
async fn only_a_hyphenated_uuid_of_a_trailer_is_a_parent_id() {
    let hyphenated = PARENT.hyphenated().to_string();
    let simple = PARENT.simple().to_string();
    let (short, _) = hyphenated.split_at(35);
    for field in [
        simple.as_bytes(),
        short.as_bytes(),
        b"not a uuid",
        &[0xff; 36],
    ] {
        let upper = Upper::new();
        let file = sealed_with_parent_field(&upper, field).await;
        assert_message(
            &refused(read_sealed_parent_uuid(&file).await),
            "the parent id of the trailer is not a hyphenated UUID",
        );
    }
}

#[tokio::test]
async fn the_parent_id_of_a_file_with_no_trailer_is_refused() {
    let upper = Upper::new();
    let file: Arc<dyn VirtualFile> = upper.data.clone();
    assert_message(
        &refused(read_sealed_parent_uuid(&file).await),
        "File too small for trailer",
    );
    // A write file that has a parent in its header and is not sealed.
    let mut info = upper.info(RwLayout::LogStructured, SIZE);
    info.parent_uuid = Some(PARENT);
    write_three(&create_file_rw(info).await.unwrap()).await;
    assert_message(
        &refused(read_sealed_parent_uuid(&file).await),
        "trailer magic, trailer type, file type or sealedness doesn't match",
    );
}

/// A task that was cancelled can leave a call of the data file running on the pool, with
/// no range of the write file held. Only the wait for the pool writes holds the seal back.
#[test]
fn a_seal_waits_for_a_dropped_call_of_the_data_file() {
    let runtime = runtime_with_one_pool_thread();
    let upper = runtime.block_on(Upper::created(RwLayout::LogStructured, MIB));
    let file = runtime.block_on(upper.open(vec![])).unwrap();
    runtime.block_on(file.write_at(0, &[1; 4096])).unwrap();

    let release = hold_the_pool(&runtime);
    {
        let _entered = runtime.enter();
        let data = [2; 4096];
        let mut call = Box::pin(upper.data.write_at(20 * BLOCK, &data));
        let poll = call.as_mut().poll(&mut Context::from_waker(Waker::noop()));
        assert!(poll.is_pending());
    }

    runtime.block_on(async {
        let mut seal = Box::pin(file.close_seal());
        // The task of the seal runs until it waits.
        for _ in 0..8 {
            let poll = seal.as_mut().poll(&mut Context::from_waker(Waker::noop()));
            assert!(poll.is_pending());
            tokio::task::yield_now().await;
        }
        release.send(()).unwrap();
        seal.await.unwrap();
    });

    // The records start after the bytes of the dropped call, so it landed before them.
    let data = fs::read(upper.data_path()).unwrap();
    assert_eq!(trailer_of(&data).index_offset.get(), 21 * BLOCK);
}

#[test]
fn a_seal_waits_for_a_dropped_write_that_still_runs_on_the_pool() {
    let runtime = runtime_with_one_pool_thread();
    let (upper, file) = runtime.block_on(async {
        let upper = Upper::created(RwLayout::LogStructured, SIZE).await;
        let file = upper.open(vec![]).await.unwrap();
        write_three(&file).await;
        (upper, file)
    });
    let _context = runtime.enter();
    let release = hold_the_pool(&runtime);

    // Longer than the records and the trailer block, which are 8192 bytes.
    let data = vec![7u8; 16 * BLOCK as usize];
    let mut write = Box::pin(file.write_at(20 * BLOCK, &data));
    assert!(poll_once(write.as_mut()).is_pending());
    drop(write);
    let mut seal = Box::pin(file.close_seal());
    assert!(poll_once(seal.as_mut()).is_pending());
    release.send(()).unwrap();
    let descriptor = runtime.block_on(seal).unwrap();

    // The data, the dropped write, the records and the trailer block.
    let sealed = fs::read(upper.data_path()).unwrap();
    assert_eq!(sealed.len() as u64, 22 * BLOCK);
    // The dropped write ran to its end, so the digest covers its bytes.
    assert_eq!(
        descriptor,
        Some(LayerDescriptor {
            digest: format!("sha256:{}", hex::encode(Sha256::digest(&sealed))),
            size: sealed.len() as u64,
        })
    );
    assert_eq!(trailer_of(&sealed).index_offset.get(), 20 * BLOCK);
    let records = runtime.block_on(sealed_records(&upper));
    assert_eq!(records.len(), 4);
    // The dropped write: 16 blocks at block 20, after the header and the three writes.
    assert_eq!(places(&records).last(), Some(&(160, 128, 32)));
}

const STOPPED: &str = "File takes no write: it held nothing when it was stopped.";

#[tokio::test]
async fn a_file_that_no_write_reached_is_stopped_and_takes_no_write() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, SIZE).await;
        let file = upper.open(vec![]).await.unwrap();
        let data = fs::read(upper.data_path()).unwrap();
        let index = fs::read(upper.index_path()).unwrap();

        assert!(file.stop_writes_if_unwritten().await.unwrap(), "{layout:?}");
        assert!(file.stop_writes_if_unwritten().await.unwrap(), "{layout:?}");

        assert_message(&refused(file.write_at(0, &[7u8; 512]).await), STOPPED);
        assert_message(&refused(file.write_at(0, &[]).await), STOPPED);
        assert!(contents(&file).await == vec![0u8; SIZE as usize]);
        assert!(fs::read(upper.data_path()).unwrap() == data, "{layout:?}");
        assert!(fs::read(upper.index_path()).unwrap() == index, "{layout:?}");
    }
}

#[tokio::test]
async fn a_file_that_took_a_write_is_not_stopped() {
    let upper = Upper::created(RwLayout::LogStructured, SIZE).await;
    let file = upper.open(vec![]).await.unwrap();
    write_blocks(&file, &[0]).await;
    assert!(!file.stop_writes_if_unwritten().await.unwrap());
    write_blocks(&file, &[1]).await;
}

#[tokio::test]
async fn a_reopened_file_that_holds_a_write_is_not_stopped() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, SIZE).await;
        write_blocks(&upper.open(vec![]).await.unwrap(), &[0]).await;
        let file = upper.open(vec![]).await.unwrap();
        assert!(
            !file.stop_writes_if_unwritten().await.unwrap(),
            "{layout:?}"
        );
        write_blocks(&file, &[1]).await;
    }
}

#[tokio::test]
async fn a_file_with_data_that_no_mapping_names_is_not_stopped() {
    let upper = Upper::created(RwLayout::LogStructured, SIZE).await;
    let mut data = fs::read(upper.data_path()).unwrap();
    data.extend([7u8; 512]);
    fs::write(upper.data_path(), data).unwrap();
    let file = upper.open(vec![]).await.unwrap();
    assert!(!file.stop_writes_if_unwritten().await.unwrap());
}

#[test]
fn a_stop_waits_for_a_dropped_write_that_still_runs_on_the_pool() {
    let runtime = runtime_with_one_pool_thread();
    let (upper, file) = runtime.block_on(async {
        let upper = Upper::created(RwLayout::LogStructured, SIZE).await;
        let file = upper.open(vec![]).await.unwrap();
        (upper, file)
    });
    let _context = runtime.enter();
    let release = hold_the_pool(&runtime);

    let data = vec![7u8; BLOCK as usize];
    let mut write = Box::pin(file.write_at(0, &data));
    assert!(poll_once(write.as_mut()).is_pending());
    // The task of the write runs until it waits for the pool.
    runtime.block_on(tokio::task::yield_now());
    let mut on_the_pool = upper.data.wait_for_pool_writes();
    assert!(
        poll_once(on_the_pool.as_mut()).is_pending(),
        "the write has not reached the pool"
    );
    drop(write);
    let mut stop = Box::pin(file.stop_writes_if_unwritten());
    assert!(poll_once(stop.as_mut()).is_pending());
    release.send(()).unwrap();
    assert!(!runtime.block_on(stop).unwrap());
    let written = fs::read(upper.data_path()).unwrap();
    assert!(written[BLOCK as usize..] == data);
}

#[tokio::test]
async fn a_write_dropped_while_it_waits_to_be_counted_leaves_nothing() {
    let upper = Upper::created(RwLayout::LogStructured, SIZE).await;
    let file = upper.open(vec![]).await.unwrap();
    let held = HeldFile::new(upper.data.clone());
    // The first `size` of an open comes before it is counted alone, the second one after.
    held.hold(Call::Size);
    let open = tokio::spawn(LSMTFile::open(
        held.clone(),
        Some(upper.index.clone()),
        None,
        vec![],
    ));
    held.reached().await;
    held.hold(Call::Size);
    held.release();
    held.reached().await;
    let files = || {
        (
            fs::read(upper.data_path()).unwrap(),
            fs::read(upper.index_path()).unwrap(),
        )
    };
    let before = files();

    {
        let data = vec![7u8; BLOCK as usize];
        let mut write = Box::pin(file.write_at(0, &data));
        assert!(poll_once(write.as_mut()).is_pending());
    }
    held.release();
    open.await.unwrap().unwrap();
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    upper.data.wait_for_pool_writes().await;
    assert!(files() == before);

    // A range that the dropped write still held would keep this one waiting.
    let next = vec![9u8; BLOCK as usize];
    tokio::time::timeout(Duration::from_secs(30), file.write_at(0, &next))
        .await
        .expect("the next write waits")
        .unwrap();
    assert!(files().0[BLOCK as usize..] == next);
}

#[tokio::test]
async fn a_stopped_file_is_not_sealed() {
    let (upper, gate, file) = gated(RwLayout::LogStructured).await;
    assert!(file.stop_writes_if_unwritten().await.unwrap());
    let data = fs::read(upper.data_path()).unwrap();
    let writes = gate.writes.load(Ordering::SeqCst);

    assert_message(
        &refused(file.close_seal().await),
        "the file was stopped while it held nothing: it must not become a layer",
    );
    assert_eq!(gate.writes.load(Ordering::SeqCst), writes);
    assert!(fs::read(upper.data_path()).unwrap() == data);
}

#[tokio::test]
async fn a_sealed_file_is_not_answered_as_stopped() {
    let upper = Upper::created(RwLayout::LogStructured, SIZE).await;
    let file = upper.open(vec![]).await.unwrap();
    file.close_seal().await.unwrap();
    assert!(!file.stop_writes_if_unwritten().await.unwrap());
    assert_message(&refused(file.write_at(0, &[7u8; 512]).await), SEALED);
}

/// Every kind of sealed layer that a write file gives passes the checked load of its index
/// and reads as the upper did: with no records, with data, and with zero mappings.
#[tokio::test]
async fn each_kind_of_sealed_upper_opens_and_reads_as_before() {
    for layout in LAYOUTS {
        for (writes, zeros) in [(false, false), (true, false), (true, true), (false, true)] {
            let case = format!("{layout:?}, writes {writes}, zeros {zeros}");
            let upper = Upper::created(layout, SIZE).await;
            let file = upper.open(vec![]).await.unwrap();
            if writes {
                write_three(&file).await;
            }
            drop(file);
            if zeros {
                let mut index = fs::OpenOptions::new()
                    .append(true)
                    .open(upper.index_path())
                    .unwrap();
                for (sector, length) in [(10, 4), (100, 8)] {
                    let zero = SegmentMapping::new(sector, length, NO_PHYSICAL_OFFSET, true, 0);
                    let record = DiskSegmentMapping::from_memory(&zero).unwrap();
                    index.write_all(record.as_bytes()).unwrap();
                }
            }
            let file = upper.open(vec![]).await.unwrap();
            let before = contents(&file).await;
            let records = upper_mappings(&file).await;
            assert_eq!(records.iter().any(|record| record.zeroed), zeros, "{case}");
            file.close_seal().await.unwrap();

            let data: Arc<dyn VirtualFile> = upper.data.clone();
            let layer = open_file_ro(data.clone()).await.unwrap();
            let read = layer.read_at(0, SIZE as usize).await.unwrap();
            assert!(read[..] == before[..], "{case}");
            open_files_ro(std::slice::from_ref(&data)).await.unwrap();
            open_file_index(data).await.unwrap();
        }
    }
}

#[tokio::test]
async fn a_seal_is_ok_only_for_a_layer_that_opens() {
    let upper = Upper::created(RwLayout::LogStructured, SIZE).await;
    let file = upper.open(vec![]).await.unwrap();
    file.write_at(0, &[1u8; 4096]).await.unwrap();
    // The header block is damaged under the open file.
    upper.data.write_at(0, &[0xaa; 32]).await.unwrap();

    assert_message(
        &refused(file.close_seal().await),
        "the sealed file does not open as a layer",
    );
    assert_message(&refused(file.write_at(0, &[7u8; 512]).await), SEALED);
}
