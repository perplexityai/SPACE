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
use std::sync::atomic::{AtomicBool, Ordering};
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
async fn create_refuses_one_empty_file_as_both_files_and_leaves_it_empty() {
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
                "create: the data file and the index file are one file",
            );
            assert_eq!(fs::metadata(upper.data_path()).unwrap().len(), 0);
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
