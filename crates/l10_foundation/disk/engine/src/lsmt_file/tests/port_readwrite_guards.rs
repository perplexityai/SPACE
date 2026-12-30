//! Tests of what `open`, `create`, `seek_data` and the append digest of the read-write file
//! refuse or cut, where the ported source takes it. The pairs that must still open are made
//! by the write file, or have headers built as the ported source builds them.

use super::port_readwrite_open::{BLOCK, MIB, Upper, assert_message, refused};
use super::port_readwrite_write::{LAYOUTS, pattern};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{LSMTFile, LayerInfo, RwLayout, create_file_rw};
use crate::lsmt_index::format::HeaderTrailer;
use crate::lsmt_index::index::{Segment, SegmentMapping};
use async_trait::async_trait;
use bytes::Bytes;
use std::fs;
use std::mem::size_of;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Notify;
use uuid::Uuid;
use zerocopy::{FromBytes, IntoBytes};

fn header_of(path: &Path) -> HeaderTrailer {
    let mut bytes = vec![0u8; size_of::<HeaderTrailer>()];
    let file = fs::File::open(path).unwrap();
    file.read_exact_at(&mut bytes, 0).unwrap();
    HeaderTrailer::read_from_bytes(&bytes).unwrap()
}

fn put_header(path: &Path, header: &HeaderTrailer) {
    let file = fs::OpenOptions::new().write(true).open(path).unwrap();
    file.write_all_at(header.as_bytes(), 0).unwrap();
}

fn patch(path: &Path, edit: impl FnOnce(&mut HeaderTrailer)) {
    let mut header = header_of(path);
    edit(&mut header);
    put_header(path, &header);
}

async fn refused_open(upper: &Upper, message: &str) {
    assert_message(&refused(upper.open(vec![]).await), message);
}

#[tokio::test]
async fn open_refuses_a_data_file_with_the_header_of_an_index_file_or_a_sealed_one() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, MIB).await;
        patch(&upper.data_path(), HeaderTrailer::set_index_file);
        refused_open(&upper, "the data file has the header of an index file").await;

        let upper = Upper::created(layout, MIB).await;
        patch(&upper.data_path(), HeaderTrailer::set_sealed);
        refused_open(&upper, "the header of the data file has the sealed flag").await;
    }
}

#[tokio::test]
async fn open_refuses_an_index_header_that_does_not_agree_with_the_data_header() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, MIB).await;
        patch(&upper.index_path(), HeaderTrailer::set_sealed);
        refused_open(&upper, "the header of the index file has the sealed flag").await;

        let upper = Upper::created(layout, MIB).await;
        patch(&upper.index_path(), |h| h.virtual_size = (2 * MIB).into());
        refused_open(
            &upper,
            "RW data/index virtual size mismatch: 1048576 and 2097152",
        )
        .await;

        let upper = Upper::created(layout, MIB).await;
        patch(&upper.index_path(), |h| h.index_offset = (2 * BLOCK).into());
        refused_open(
            &upper,
            "RW index header has invalid unsealed index offset: 8192",
        )
        .await;
    }
    for (data, index, message) in [
        (
            RwLayout::LogStructured,
            RwLayout::HybridLogStructured,
            "RW data/index hybrid flag mismatch",
        ),
        (
            RwLayout::LogStructured,
            RwLayout::Sparse,
            "RW data/index sparse flag mismatch",
        ),
    ] {
        let upper = Upper::created(data, MIB).await;
        // One uuid for both: the check of the uuids must not answer first.
        let mut other = Upper::new();
        other.uuid = upper.uuid;
        create_file_rw(other.info(index, MIB)).await.unwrap();
        put_header(&upper.index_path(), &header_of(&other.index_path()));
        refused_open(&upper, message).await;
    }
}

/// The ported source makes the header of the index file from that of the data file: the
/// same bytes with the index flag and the place of the first record.
#[tokio::test]
async fn open_takes_an_index_header_that_is_built_from_the_data_header() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, MIB).await;
        let mut header = header_of(&upper.data_path());
        header.set_index_file();
        header.set_unsealed_index_offset();
        put_header(&upper.index_path(), &header);
        upper.open(vec![]).await.unwrap();
    }
}

#[tokio::test]
async fn create_refuses_one_empty_file_as_both_files_and_cuts_nothing() {
    for layout in LAYOUTS {
        for two_handles in [false, true] {
            let upper = Upper::new();
            let index: Arc<dyn VirtualFile> = if two_handles {
                Arc::new(LocalFile::open_rw(upper.data_path(), false).unwrap())
            } else {
                upper.data.clone()
            };
            let mut info = LayerInfo::new(upper.data.clone(), Some(index), MIB);
            info.rw_layout = layout;
            let err = refused(create_file_rw(info).await);
            assert_message(
                &err,
                "create: the data file and the index file are one file; a refused create may \
                 leave a header, and the caller throws the pair away",
            );
            assert_eq!(fs::metadata(upper.data_path()).unwrap().len(), 4096);
            let mut again = LayerInfo::new(upper.data.clone(), Some(upper.index.clone()), MIB);
            again.rw_layout = layout;
            let err = refused(create_file_rw(again).await);
            assert_message(&err, "create: the data file is not empty: 4096 bytes");
        }
    }
}

#[tokio::test]
async fn open_refuses_a_sparse_data_file_that_is_cut_short() {
    for with_index in [true, false] {
        let upper = Upper::created(RwLayout::Sparse, MIB).await;
        upper.set_data_len(BLOCK + MIB - 512);
        let index: Option<Arc<dyn VirtualFile>> = with_index.then(|| upper.index.clone() as _);
        let err = refused(LSMTFile::open(upper.data.clone(), index, None, vec![]).await);
        assert_message(
            &err,
            "sparse RW data file is cut short: 1052160 bytes, at least 1052672 expected",
        );
    }
}

#[tokio::test]
async fn open_refuses_a_sparse_virtual_size_that_overflows() {
    let upper = Upper::created(RwLayout::Sparse, MIB).await;
    upper.set_virtual_size(u64::MAX - 511);
    refused_open(&upper, "sparse RW virtual size overflow").await;
}

/// What a seal that did not finish leaves past the image does not end in a trailer of this
/// file.
#[tokio::test]
async fn open_takes_a_sparse_data_file_that_is_longer_than_the_image() {
    let upper = Upper::created(RwLayout::Sparse, MIB).await;
    upper.set_data_len(BLOCK + MIB + 3 * 512);
    upper.open(vec![]).await.unwrap();
}

#[tokio::test]
async fn open_refuses_a_hybrid_index_that_maps_two_sectors_to_one() {
    for (second, shared) in [
        (SegmentMapping::new(16, 8, 12, false, 0), 12),
        (SegmentMapping::new(16, 8, 8, true, 0), 8),
        (SegmentMapping::new(16, 2, 14, true, 0), 14),
    ] {
        let upper = Upper::created(RwLayout::HybridLogStructured, MIB).await;
        upper.set_data_len(2 * BLOCK + 4096);
        upper.write_records(&[SegmentMapping::new(0, 8, 8, false, 0), second]);
        refused_open(
            &upper,
            &format!(
                "the index file maps two sectors of the disk to sector {shared} of the data file"
            ),
        )
        .await;
    }
}

/// Only live mappings are held apart, and only in a hybrid upper.
#[tokio::test]
async fn open_takes_ranges_that_only_replaced_or_appended_mappings_share() {
    // A record that a later one replaces, whole or in part, shares nothing.
    let upper = Upper::created(RwLayout::HybridLogStructured, MIB).await;
    upper.set_data_len(4 * BLOCK);
    upper.write_records(&[
        SegmentMapping::new(0, 8, 8, false, 0),
        SegmentMapping::new(0, 8, 16, false, 0),
        SegmentMapping::new(32, 8, 8, false, 0),
        SegmentMapping::new(36, 4, 24, false, 0),
        // Backed zeros over the middle of a mapping keep the sectors they cover.
        SegmentMapping::new(2, 4, 18, true, 0),
    ]);
    upper.open(vec![]).await.unwrap();

    // A log-structured upper never writes in place.
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    upper.set_data_len(2 * BLOCK);
    upper.write_records(&[
        SegmentMapping::new(0, 8, 8, false, 0),
        SegmentMapping::new(16, 8, 8, false, 0),
    ]);
    upper.open(vec![]).await.unwrap();
}

#[tokio::test]
async fn open_takes_what_a_hybrid_upper_wrote_over_data_and_zeros() {
    let upper = Upper::new();
    let file = create_file_rw(upper.info(RwLayout::HybridLogStructured, MIB))
        .await
        .unwrap();
    file.write_at(0, &pattern(16384, 1)).await.unwrap();
    file.write_at(4096, &[0u8; 4096]).await.unwrap();
    file.write_at(8192, &[0u8; 4096]).await.unwrap();
    file.write_at(4096, &pattern(8192, 2)).await.unwrap();
    file.write_at(0, &[0u8; 8192]).await.unwrap();
    file.write_at(512, &pattern(1024, 4)).await.unwrap();
    file.write_at(32768, &pattern(4096, 3)).await.unwrap();
    let before = file.read_at(0, 65536).await.unwrap();
    drop(file);

    let file = upper.open(vec![]).await.unwrap();
    assert_eq!(file.read_at(0, 65536).await.unwrap(), before);
}

#[tokio::test]
async fn seek_data_ends_at_the_virtual_size() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    upper.set_data_len(4 * BLOCK);
    upper.write_records(&[SegmentMapping::new(2040, 16, 8, false, 0)]);
    let file = upper.open(vec![]).await.unwrap();

    for end in [MIB + BLOCK, u64::MAX] {
        let mut segments = Vec::new();
        assert_eq!(file.seek_data(0, end, &mut segments).await.unwrap(), 1);
        assert_eq!(segments, [Segment::new(2040, 8)]);
    }
    let mut segments = Vec::new();
    assert_eq!(
        file.seek_data(MIB, u64::MAX, &mut segments).await.unwrap(),
        0
    );
}

/// A data file that, while `fail` is set, writes the first sector and then fails.
struct TornData {
    inner: Arc<LocalFile>,
    fail: AtomicBool,
}

#[async_trait]
impl VirtualFile for TornData {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        if self.fail.load(Ordering::Acquire) {
            self.inner.write_at(offset, &data[..512]).await?;
            bail!("the data write fails");
        }
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.inner.truncate(size).await
    }
}

#[tokio::test]
async fn a_failed_data_write_leaves_no_append_digest() {
    let upper = Upper::new();
    let data = Arc::new(TornData {
        inner: upper.data.clone(),
        fail: AtomicBool::new(false),
    });
    let info = LayerInfo::new(data.clone(), Some(upper.index.clone()), MIB);
    let file = create_file_rw(info).await.unwrap();
    file.write_at(0, &pattern(4096, 70)).await.unwrap();
    assert!(file.append_digest().await.is_some());

    data.fail.store(true, Ordering::Release);
    let err = refused(file.write_at(8192, &pattern(4096, 71)).await);
    assert_message(&err, "the data write fails");
    assert_eq!(file.append_digest().await, None);
}

/// A file of an upper that the test can stop before or after a write, and make fail.
struct Gate {
    inner: Arc<LocalFile>,
    stops_before_a_write: AtomicBool,
    stops_after_a_write: AtomicBool,
    stopped: Notify,
    go_on: Notify,
    reads_fail: AtomicBool,
    /// The writes that are still taken. The next one fails.
    writes_left: AtomicUsize,
}

impl Gate {
    fn new(inner: &Arc<LocalFile>) -> Arc<Self> {
        Arc::new(Self {
            inner: inner.clone(),
            stops_before_a_write: AtomicBool::new(false),
            stops_after_a_write: AtomicBool::new(false),
            stopped: Notify::new(),
            go_on: Notify::new(),
            reads_fail: AtomicBool::new(false),
            writes_left: AtomicUsize::new(usize::MAX),
        })
    }

    async fn stop(&self) {
        self.stopped.notify_one();
        self.go_on.notified().await;
    }
}

/// Waits for `event`, and fails the test after 10 seconds.
async fn told(event: &Notify, what: &str) {
    tokio::time::timeout(Duration::from_secs(10), event.notified())
        .await
        .expect(what);
}

#[async_trait]
impl VirtualFile for Gate {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        if self.reads_fail.load(Ordering::SeqCst) {
            bail!("the disk refused the read");
        }
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        if self.stops_before_a_write.swap(false, Ordering::SeqCst) {
            self.stop().await;
        }
        let left = self.writes_left.load(Ordering::SeqCst);
        if left == 0 {
            bail!("the disk refused the write");
        }
        self.writes_left.store(left - 1, Ordering::SeqCst);
        let written = self.inner.write_at(offset, data).await?;
        if self.stops_after_a_write.swap(false, Ordering::SeqCst) {
            self.stop().await;
        }
        Ok(written)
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

const WRITTEN_BACK: &str =
    "create: another create made this pair first; its data header is written back";

/// The arguments of a `create` of the files of `upper` through `data` and `index`.
fn info_through(
    data: Arc<dyn VirtualFile>,
    index: Arc<dyn VirtualFile>,
    layout: RwLayout,
    virtual_size: u64,
) -> LayerInfo {
    let mut info = LayerInfo::new(data, Some(index), virtual_size);
    info.rw_layout = layout;
    info.uuid = Uuid::from_u128(0xa);
    info
}

async fn read_back(file: &LSMTFile, what: &[u8]) {
    let bytes = file.read_at(8192, what.len()).await.unwrap();
    assert!(bytes[..] == *what, "the acknowledged bytes");
}

/// The first create has looked at both files and has not written its header when the second
/// makes the pair and takes a write. The first is refused, and the second loses nothing.
#[tokio::test]
async fn a_create_that_comes_late_leaves_the_pair_of_the_first_that_ended() {
    for (number, layout) in LAYOUTS.into_iter().enumerate() {
        // The late call with the arguments of the other, then with a layout, a size and a
        // uuid of its own.
        for differs in [false, true] {
            let upper = Upper::new();
            let data = Gate::new(&upper.data);
            data.stops_before_a_write.store(true, Ordering::SeqCst);
            let info = upper.info(layout, MIB);
            let mut late = info_through(data.clone(), upper.index.clone(), layout, MIB);
            late.uuid = info.uuid;
            if differs {
                late.rw_layout = LAYOUTS[(number + 1) % LAYOUTS.len()];
                late.virtual_size = 2 * MIB;
                late.uuid = Uuid::from_u128(0xa);
            }
            let written = pattern(4096, number);
            let second = async {
                told(&data.stopped, "the first header write").await;
                let file = create_file_rw(info).await.unwrap();
                file.write_at(8192, &written).await.unwrap();
                let block = upper.data.read_at(0, BLOCK as usize).await.unwrap();
                let len = fs::metadata(upper.data_path()).unwrap().len();
                data.go_on.notify_one();
                (file, block, len)
            };
            let (first, (file, block, len)) = tokio::join!(create_file_rw(late), second);

            // What the second call made and wrote is looked at before the words of the refusal.
            let err = refused(first);
            assert_eq!(
                fs::metadata(upper.data_path()).unwrap().len(),
                len,
                "{layout:?}"
            );
            let after = upper.data.read_at(0, BLOCK as usize).await.unwrap();
            assert!(after == block, "{layout:?}: the header block");
            read_back(&file, &written).await;
            drop(file);
            read_back(&upper.open(vec![]).await.unwrap(), &written).await;
            assert_message(&err, WRITTEN_BACK);
        }
    }
}

/// The first create goes on when the second has written its index header and has not
/// returned.
#[tokio::test]
async fn a_create_that_comes_between_the_headers_and_the_end_of_another_is_refused() {
    for layout in LAYOUTS {
        let upper = Upper::new();
        let data = Gate::new(&upper.data);
        data.stops_before_a_write.store(true, Ordering::SeqCst);
        let index = Gate::new(&upper.index);
        index.stops_after_a_write.store(true, Ordering::SeqCst);
        let late = info_through(data.clone(), upper.index.clone(), layout, 2 * MIB);
        let mut info = upper.info(layout, MIB);
        info.findex = Some(index.clone());
        let ended = Notify::new();

        let first = async {
            let result = create_file_rw(late).await;
            ended.notify_one();
            result
        };
        let second = async {
            told(&data.stopped, "the first header write").await;
            create_file_rw(info).await
        };
        let turns = async {
            told(&index.stopped, "the second index header").await;
            data.go_on.notify_one();
            told(&ended, "the end of the first call").await;
            index.go_on.notify_one();
        };
        let (first, second, ()) = tokio::join!(first, second, turns);

        let err = refused(first);
        let file = second.unwrap();
        let written = pattern(4096, 3);
        file.write_at(8192, &written).await.unwrap();
        read_back(&file, &written).await;
        drop(file);
        read_back(&upper.open(vec![]).await.unwrap(), &written).await;
        assert_message(&err, WRITTEN_BACK);
    }
}

/// Where the late call cannot read the index header, or cannot write the header back, it
/// cuts nothing. The pair has its header in the data file then, and does not open.
#[tokio::test]
async fn a_late_create_that_cannot_mend_the_header_cuts_nothing() {
    for (read_fails, message) in [
        (
            true,
            "create: the index file is not empty, and its first block is not read: the disk \
             refused the read",
        ),
        (
            false,
            "create: another create made this pair first, and its data header is not written \
             back: the disk refused the write",
        ),
    ] {
        let upper = Upper::new();
        let data = Gate::new(&upper.data);
        data.stops_before_a_write.store(true, Ordering::SeqCst);
        let index = Gate::new(&upper.index);
        let late = info_through(data.clone(), index.clone(), RwLayout::LogStructured, MIB);
        let second = async {
            told(&data.stopped, "the first header write").await;
            let file = create_file_rw(upper.info(RwLayout::LogStructured, MIB))
                .await
                .unwrap();
            file.write_at(8192, &pattern(4096, 5)).await.unwrap();
            let before = fs::read(upper.data_path()).unwrap();
            if read_fails {
                index.reads_fail.store(true, Ordering::SeqCst);
            } else {
                // The header of the late call is taken, and the write back fails.
                data.writes_left.store(1, Ordering::SeqCst);
            }
            data.go_on.notify_one();
            before
        };
        let (first, before) = tokio::join!(create_file_rw(late), second);

        assert_message(&refused(first), message);
        let after = fs::read(upper.data_path()).unwrap();
        assert_eq!(after.len(), before.len());
        assert!(after[BLOCK as usize..] == before[BLOCK as usize..]);
        refused(upper.open(vec![]).await);
    }
}
