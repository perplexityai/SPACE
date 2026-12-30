//! Tests of three limits that the ported source does not have or that no other test holds:
//! a sealed file in the sparse layout is not opened for writes, a panic in the task of a
//! write is a panic of its caller, and the preallocation chunk size has a top.

use super::port_readwrite_open::{BLOCK, MIB, Upper, assert_message};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::Result;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{RwLayout, create_file_rw, open_file_rw};
use crate::lsmt_index::format::HeaderTrailer;
use async_trait::async_trait;
use bytes::Bytes;
use std::fs;
use std::io::Write;
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use zerocopy::{FromBytes, IntoBytes};

/// A sealed file in the sparse layout, with and without its index file.
#[tokio::test]
async fn a_sealed_sparse_file_is_not_opened_for_writes() {
    for has_index in [true, false] {
        let upper = Upper::new();
        let mut info = upper.info(RwLayout::Sparse, MIB);
        if !has_index {
            info.findex = None;
        }
        let index = info.findex.clone();
        let file = create_file_rw(info).await.unwrap();
        file.write_at(0, &[7; 4096]).await.unwrap();
        drop(file);

        // The trailer block of a sealed file, after the last block of the disk.
        let path = upper.data_path();
        let mut block = fs::read(&path).unwrap();
        block.truncate(BLOCK as usize);
        let (head, _) = block.split_at_mut(size_of::<HeaderTrailer>());
        let mut trailer = HeaderTrailer::read_from_bytes(head).unwrap();
        trailer.set_trailer();
        trailer.set_sealed();
        head.copy_from_slice(trailer.as_bytes());
        let mut data = fs::OpenOptions::new().append(true).open(&path).unwrap();
        data.write_all(&block).unwrap();

        match open_file_rw(upper.data.clone(), index).await {
            Ok(file) => {
                let taken = file.write_at(0, &[9; 4096]).await.is_ok();
                let byte = fs::read(&path).unwrap()[BLOCK as usize];
                panic!("SEALED LAYER OPEN: write taken {taken}, byte 7 is now {byte}");
            }
            Err(err) => {
                assert_message(&err, "Cannot open a Sealed LSMT file in RW mode.");
            }
        }
    }
}

/// A data file that panics in its next write when `panics` is set.
struct Panicking {
    inner: Arc<LocalFile>,
    panics: AtomicBool,
}

#[async_trait]
impl VirtualFile for Panicking {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        if self.panics.swap(false, Ordering::SeqCst) {
            panic!("the planned panic of the file");
        }
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }
}

/// A panic in the task of a write is a panic of the caller, as in the source,
/// and the range of the write is given back.
#[tokio::test]
async fn a_panic_in_a_write_task_reaches_the_caller() {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let data = Arc::new(Panicking {
        inner: upper.data.clone(),
        panics: AtomicBool::new(false),
    });
    let index = upper.index.clone();
    let file = open_file_rw(data.clone(), Some(index)).await.unwrap();
    let file = Arc::new(file);
    data.panics.store(true, Ordering::SeqCst);
    let writer = file.clone();
    let task = tokio::spawn(async move { writer.write_at(0, &[1; 4096]).await });
    let panicked = task.await.is_err_and(|err| err.is_panic());
    assert!(panicked, "NO PANIC: the caller did not see it");
    file.write_at(0, &[2; 4096]).await.unwrap();
    assert_eq!(file.read_at(0, 4096).await.unwrap(), [2; 4096][..]);
}

/// The getter shows the size that is kept, also in a build with no overflow checks.
#[tokio::test]
async fn a_chunk_size_above_the_top_is_cut_to_it() {
    let top = 1 << 30;
    let upper = Upper::created(RwLayout::HybridLogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    for (size, stored) in [
        (top - 1, top - 1),
        (top, top),
        (top + 1, top),
        (u64::MAX, top),
    ] {
        file.set_prealloc_chunk_size(size);
        assert_eq!(file.get_prealloc_chunk_size(), stored, "TOP: {size}");
    }
}
