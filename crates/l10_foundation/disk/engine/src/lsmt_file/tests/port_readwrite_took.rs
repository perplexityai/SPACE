//! Tests of `took_write`, which is not in the source: whether a write file has taken a
//! write, also one before it was opened.

use super::port_readonly::write_layer;
use super::port_readwrite_open::{BLOCK, MIB, Upper, refused};
use super::port_readwrite_write::{LAYOUTS, data_len, pattern};
use super::sealed::open_file_ro;
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{LSMTFile, RwLayout, create_file_rw, stack_files_unchecked};
use crate::lsmt_index::format::NO_PHYSICAL_OFFSET;
use crate::lsmt_index::index::SegmentMapping;
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::FutureExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tempfile::TempDir;
use uuid::Uuid;

const LEN: usize = 4096;

/// A data file that takes no byte and returns an error once it is told to.
struct Full {
    file: Arc<LocalFile>,
    full: AtomicBool,
}

#[async_trait]
impl VirtualFile for Full {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.file.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        if self.full.load(Ordering::SeqCst) {
            bail!("the file is full");
        }
        self.file.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.file.size().await
    }
}

#[tokio::test]
async fn a_new_write_file_has_taken_no_write_until_its_first_one() {
    for layout in LAYOUTS {
        let upper = Upper::new();
        let file = create_file_rw(upper.info(layout, MIB)).await.unwrap();
        assert!(!file.took_write(), "{layout:?}");
        file.write_at(0, &pattern(LEN, 1)).await.unwrap();
        assert!(file.took_write(), "{layout:?}");
    }
}

#[tokio::test]
async fn an_opened_write_file_counts_the_writes_from_before_the_open() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        file.write_at(0, &pattern(LEN, 1)).await.unwrap();
        drop(file);
        let file = upper.open(vec![]).await.unwrap();
        assert!(file.took_write(), "{layout:?}");
    }
}

/// The files of a sparse upper cannot tell, so it answers `true`.
#[tokio::test]
async fn an_untouched_write_file_that_is_opened_says_so_unless_it_is_sparse() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        assert_eq!(file.took_write(), layout == RwLayout::Sparse, "{layout:?}");
    }
}

#[tokio::test]
async fn a_record_in_the_index_file_counts_as_a_write() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let upper = Upper::created(layout, MIB).await;
        upper.write_records(&[SegmentMapping::new(8, 8, NO_PHYSICAL_OFFSET, true, 0)]);
        let file = upper.open(vec![]).await.unwrap();
        assert_eq!(data_len(&upper), BLOCK, "{layout:?}");
        assert!(file.took_write(), "{layout:?}");
    }
}

/// The call is dropped before its task has run, so before any call on a file.
#[tokio::test]
async fn a_write_counts_when_it_is_taken_and_not_when_it_is_done() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let upper = Upper::new();
        let file = create_file_rw(upper.info(layout, MIB)).await.unwrap();
        assert!(file.write_at(0, &pattern(LEN, 1)).now_or_never().is_none());
        assert_eq!(data_len(&upper), BLOCK, "{layout:?}");
        assert!(file.took_write(), "{layout:?}");
    }
}

/// The failed write leaves nothing in the files, so only the object that took it, and
/// the one that `stack_files` makes of it, can tell.
#[tokio::test]
async fn a_write_that_fails_in_the_file_counts_also_on_the_stacked_file() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let data = Arc::new(Full {
        file: upper.data.clone(),
        full: AtomicBool::new(false),
    });
    let file = LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![])
        .await
        .unwrap();
    assert!(!file.took_write());
    data.full.store(true, Ordering::SeqCst);
    refused(file.write_at(0, &pattern(LEN, 1)).await);
    assert_eq!(data_len(&upper), BLOCK);
    assert!(file.took_write());

    let dir = TempDir::new().unwrap();
    let layer = write_layer(&dir, "layer", MIB, &[(0, 1)], Uuid::now_v7(), None);
    let lower = open_file_ro(layer).await.unwrap();
    let stacked = stack_files_unchecked(file, &lower).await.unwrap();
    assert!(stacked.took_write());
}

/// Data that no record names, as a write leaves that is cut off before its record.
#[tokio::test]
async fn data_past_the_header_block_counts_as_a_write_with_no_record() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let upper = Upper::created(layout, MIB).await;
        upper.data.truncate(2 * BLOCK).await.unwrap();
        let file = upper.open(vec![]).await.unwrap();
        assert_eq!(data_len(&upper), 2 * BLOCK, "{layout:?}");
        let index = std::fs::metadata(upper.index_path()).unwrap();
        assert_eq!(index.len(), BLOCK + 16, "{layout:?}");
        assert!(file.took_write(), "{layout:?}");
    }
}
