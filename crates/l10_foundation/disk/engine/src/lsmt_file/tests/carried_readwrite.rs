// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L32-39 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L110-159 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L200-272 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L570-583 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L585-637 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L638-662 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L665-681 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L682-697 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L794-862 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L1125-1205 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L1336-1360 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L1361-1418 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L1475-1492 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L1494-1538 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L1540-1607 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L1608-1641 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L1676-1702 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L1739-1767 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L2325-2456 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L2537-2627 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L2673-2685 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L2702-2789 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L2859-2876 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L2961-3033 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L3184-3202 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L3610-3706 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L3707-3749 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L3848-3904 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L3952-4012 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L4013-4046 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L5048-5077 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! Upstream tests of the read-write file that call only what is in this crate, with the
//! helpers of the source that they call. The three tests of direct I/O take their directory
//! from `disk_tempdir` and call the probe `direct_io_is_refused` first.

use super::port_readwrite_open::until_waits;
use super::sealed::{layer_of, open_files_ro};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{FileError, Result};
use crate::lsmt_file::helper::*;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::readonly::LSMTReadOnlyFile;
use crate::lsmt_file::readwrite::LSMTFile;
use crate::lsmt_file::stack::{create_file_rw, open_file_rw, stack_files_unchecked};
#[cfg(target_os = "linux")]
use crate::lsmt_file::tests::port_sync::buffer_records;
use crate::lsmt_file::tests::probe::direct_io_is_refused;
use crate::lsmt_file::types::*;
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer};
use crate::lsmt_index::index::ReadOnlyIndex;
use async_trait::async_trait;
use bytes::Bytes;
use pplx_space_test_env::disk_tempdir;
use rand::{RngExt, SeedableRng, rngs::StdRng};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use tempfile::TempDir;
use tokio::sync::{Mutex as TokioMutex, Notify};
use uuid::Uuid;

fn assert_err_contains(err: &FileError, needle: &str) {
    let message = err.to_string();
    assert!(
        message.contains(needle),
        "expected error containing `{needle}`, got `{message}`"
    );
}

struct CountingSizeFile {
    inner: Arc<dyn VirtualFile>,
    size_calls: std::sync::atomic::AtomicUsize,
    sync_calls: std::sync::atomic::AtomicUsize,
    seek_calls: AtomicUsize,
    write_limit: AtomicUsize,
}

impl CountingSizeFile {
    fn new(inner: Arc<dyn VirtualFile>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            size_calls: std::sync::atomic::AtomicUsize::new(0),
            sync_calls: std::sync::atomic::AtomicUsize::new(0),
            seek_calls: AtomicUsize::new(0),
            write_limit: AtomicUsize::new(usize::MAX),
        })
    }

    fn reset_size_calls(&self) {
        self.size_calls
            .store(0, std::sync::atomic::Ordering::Relaxed);
    }

    fn size_calls(&self) -> usize {
        self.size_calls.load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[async_trait]
impl VirtualFile for CountingSizeFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.inner.read_at_into(offset, dst).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        let len = data
            .len()
            .min(self.write_limit.load(AtomicOrdering::Relaxed));
        self.inner.write_at(offset, &data[..len]).await
    }

    async fn write_bytes_at(&self, offset: u64, data: Bytes) -> Result<usize> {
        self.inner.write_bytes_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.size_calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.size().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.inner.truncate(size).await
    }

    async fn sync(&self) -> Result<()> {
        self.sync_calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.sync().await
    }

    async fn discard(&self, offset: u64, len: u64) -> Result<()> {
        self.inner.discard(offset, len).await
    }

    async fn seek_data(&self, offset: u64) -> Result<Option<u64>> {
        self.seek_calls.fetch_add(1, AtomicOrdering::Relaxed);
        self.inner.seek_data(offset).await
    }

    async fn seek_hole(&self, offset: u64) -> Result<Option<u64>> {
        self.seek_calls.fetch_add(1, AtomicOrdering::Relaxed);
        self.inner.seek_hole(offset).await
    }
}

async fn create_lsmt_env(dir: &TempDir, vsize: u64) -> (Arc<LocalFile>, Arc<LocalFile>, LSMTFile) {
    let data_path = dir.path().join("data.lsmt");
    let index_path = dir.path().join("index.lsmt");

    let data_file = Arc::new(LocalFile::new(&data_path).expect("create data file"));
    let index_file = Arc::new(LocalFile::new(&index_path).expect("create index file"));

    let lsmt = LSMTFile::create(data_file.clone(), Some(index_file.clone()), vsize, false)
        .await
        .expect("create LSMTFile failed");

    (data_file, index_file, lsmt)
}

async fn open_lsmt_env(
    data_file: Arc<LocalFile>,
    index_file: Arc<LocalFile>,
    lower_layers: Vec<Arc<dyn VirtualFile>>,
) -> Result<LSMTFile> {
    LSMTFile::open(data_file, Some(index_file), None, lower_layers).await
}

async fn assert_unsealed_upper_headers_and_reopen(
    data_file: Arc<LocalFile>,
    index_file: Arc<LocalFile>,
) {
    let data: Arc<dyn VirtualFile> = data_file.clone();
    let index: Arc<dyn VirtualFile> = index_file.clone();
    let data_header = verify_ht(&data, false, data.size().await.unwrap())
        .await
        .unwrap();
    let index_header = verify_ht(&index, false, index.size().await.unwrap())
        .await
        .unwrap();

    assert_eq!(data_header.index_offset.get(), 0);
    assert_eq!(index_header.index_offset.get(), HeaderTrailer::SPACE);
    open_file_rw(data_file, Some(index_file))
        .await
        .expect("reopen unsealed upper");
}

#[tokio::test]
async fn created_log_and_hybrid_uppers_use_compatible_index_offset() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let dir = TempDir::new().unwrap();
        let data_file = Arc::new(LocalFile::new(dir.path().join("upper.data")).unwrap());
        let index_file = Arc::new(LocalFile::new(dir.path().join("upper.index")).unwrap());
        let mut args = LayerInfo::new(data_file.clone(), Some(index_file.clone()), 8192);
        args.rw_layout = layout;
        create_file_rw(args).await.unwrap();

        assert_unsealed_upper_headers_and_reopen(data_file, index_file).await;
    }
}

#[cfg(target_os = "linux")]
async fn create_sparse_lsmt_env(dir: &TempDir, vsize: u64) -> (Arc<LocalFile>, LSMTFile) {
    let data_path = dir.path().join("sparse-data.lsmt");
    let data_file = Arc::new(LocalFile::new(&data_path).expect("create sparse data file"));

    let lsmt = LSMTFile::create(data_file.clone(), None, vsize, true)
        .await
        .expect("create sparse LSMTFile failed");

    (data_file, lsmt)
}

// With an index file: without one, a sparse upper takes no lower layer.

async fn create_hybrid_lsmt_env(
    dir: &TempDir,
    vsize: u64,
) -> (Arc<LocalFile>, Arc<LocalFile>, LSMTFile) {
    let data_path = dir.path().join("hybrid-data.lsmt");
    let index_path = dir.path().join("hybrid-index.lsmt");

    let data_file = Arc::new(LocalFile::new(&data_path).expect("create hybrid data file"));
    let index_file = Arc::new(LocalFile::new(&index_path).expect("create hybrid index file"));

    let mut args = LayerInfo::new(data_file.clone(), Some(index_file.clone()), vsize);
    args.rw_layout = RwLayout::HybridLogStructured;
    let lsmt = create_file_rw(args)
        .await
        .expect("create hybrid LSMTFile failed");

    (data_file, index_file, lsmt)
}

async fn create_blocking_hybrid_lsmt_env(
    dir: &TempDir,
    vsize: u64,
    writes_before_block: usize,
) -> (Arc<BlockingWriteFile>, Arc<LocalFile>, LSMTFile) {
    let data_path = dir.path().join("hybrid-blocking-data.lsmt");
    let index_path = dir.path().join("hybrid-blocking-index.lsmt");

    let local_data: Arc<dyn VirtualFile> = Arc::new(LocalFile::new(&data_path).unwrap());
    let data_file = BlockingWriteFile::new(local_data, writes_before_block);
    let index_file = Arc::new(LocalFile::new(&index_path).unwrap());
    let mut args = LayerInfo::new(
        data_file.clone() as Arc<dyn VirtualFile>,
        Some(index_file.clone()),
        vsize,
    );
    args.rw_layout = RwLayout::HybridLogStructured;
    let lsmt = create_file_rw(args).await.unwrap();

    (data_file, index_file, lsmt)
}

async fn create_sealed_layer(
    dir: &TempDir,
    name: &str,
    vsize: u64,
    writes: &[(u64, u8)],
) -> Arc<LocalFile> {
    let data = Arc::new(
        LocalFile::new(dir.path().join(format!("{name}.data"))).expect("create layer data"),
    );
    let index = Arc::new(
        LocalFile::new(dir.path().join(format!("{name}.index"))).expect("create layer index"),
    );
    let layer = LSMTFile::create(data.clone(), Some(index), vsize, false)
        .await
        .expect("create layer");
    for (offset, byte) in writes {
        layer
            .write_at(*offset, &[*byte; 4096])
            .await
            .expect("write layer data");
    }
    layer.close_seal().await.expect("seal layer");
    drop(layer);
    data
}

#[cfg(target_os = "linux")]
async fn open_sparse_lsmt_env(
    data_file: Arc<LocalFile>,
    lower_layers: Vec<Arc<dyn VirtualFile>>,
) -> Result<LSMTFile> {
    LSMTFile::open(data_file, None, None, lower_layers).await
}

async fn open_hybrid_lsmt_env(
    data_file: Arc<LocalFile>,
    index_file: Arc<LocalFile>,
    lower_index: Option<Arc<ReadOnlyIndex>>,
    lower_layers: Vec<Arc<dyn VirtualFile>>,
) -> Result<LSMTFile> {
    LSMTFile::open(data_file, Some(index_file), lower_index, lower_layers).await
}

struct BlockingWriteFile {
    inner: Arc<dyn VirtualFile>,
    write_count: AtomicUsize,
    writes_before_block: TokioMutex<usize>,
    write_started: Notify,
    release_write: Notify,
}

impl BlockingWriteFile {
    fn new(inner: Arc<dyn VirtualFile>, writes_before_block: usize) -> Arc<Self> {
        Arc::new(Self {
            inner,
            write_count: AtomicUsize::new(0),
            writes_before_block: TokioMutex::new(writes_before_block),
            write_started: Notify::new(),
            release_write: Notify::new(),
        })
    }

    async fn wait_for_blocked_write(&self) {
        self.write_started.notified().await;
    }

    fn release_blocked_write(&self) {
        self.release_write.notify_waiters();
    }
}

#[async_trait]
impl VirtualFile for BlockingWriteFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.inner.read_at_into(offset, dst).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.write_count.fetch_add(1, AtomicOrdering::AcqRel);
        let should_block = {
            let mut remaining = self.writes_before_block.lock().await;
            if *remaining == 0 {
                false
            } else {
                *remaining -= 1;
                *remaining == 0
            }
        };
        if should_block {
            self.write_started.notify_waiters();
            self.release_write.notified().await;
        }
        self.inner.write_at(offset, data).await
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

#[tokio::test]
async fn test_create_open() {
    let temp_dir = TempDir::new().unwrap();
    let vsize = 64 * 1024 * 1024;

    let (f_data, f_index, _) = create_lsmt_env(&temp_dir, vsize).await;

    let lsmt2 = open_lsmt_env(f_data, f_index, vec![]).await.unwrap();
    assert_eq!(lsmt2.size().await.unwrap(), vsize);
}

// Sparse LSMT files are rejected where the filesystem does not guarantee
// that unwritten regions read back as holes; see
// `sys::sparse_extents_are_reliable`. Lift this together with that gate.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn test_sparse_rw() {
    let temp_dir = TempDir::new().unwrap();
    let vsize = 64 * 1024 * 1024;
    let (f_data, lsmt) = create_sparse_lsmt_env(&temp_dir, vsize).await;

    let ops: Vec<(u64, u64)> = vec![
        (5, 5),
        (10, 10),
        (20, 10),
        (100, 10),
        (130944 / 512, 128 / 512),
    ];

    let mut rng = StdRng::seed_from_u64(42);

    for (blk_offset, blk_len) in &ops {
        let offset = *blk_offset * 512;
        let len = *blk_len * 512;
        let mut buf = vec![0u8; len as usize];
        rng.fill(&mut buf[..]);
        buf.fill(0xAA);

        lsmt.write_at(offset, &buf).await.expect("write failed");
    }

    drop(lsmt);
    let lsmt2 = open_sparse_lsmt_env(f_data, vec![]).await.unwrap();

    for (blk_offset, blk_len) in &ops {
        let offset = *blk_offset * 512;
        let len = *blk_len * 512;

        let read_bytes = lsmt2
            .read_at(offset, len as usize)
            .await
            .expect("read failed");
        assert_eq!(read_bytes.len(), len as usize);
        for b in read_bytes {
            assert_eq!(b, 0xAA, "Data mismatch at offset {}", offset);
        }
    }

    let hole_offset = 4 * 512;
    let hole_data = lsmt2
        .read_at(hole_offset, 512)
        .await
        .expect("read hole failed");
    for b in hole_data {
        assert_eq!(b, 0, "Hole should be zero");
    }
}

#[tokio::test]
async fn test_hybrid_reopen_detects_file_type() {
    let temp_dir = TempDir::new().unwrap();
    let (f_data, f_index, lsmt) = create_hybrid_lsmt_env(&temp_dir, 1024 * 1024).await;
    assert_eq!(lsmt.file_type(), LSMTFileType::HybridReadWrite);
    drop(lsmt);

    let reopened = open_hybrid_lsmt_env(f_data, f_index, None, vec![])
        .await
        .unwrap();
    assert_eq!(reopened.file_type(), LSMTFileType::HybridReadWrite);
}

#[tokio::test]
async fn test_open_rejects_sparse_and_hybrid_header() {
    let temp_dir = TempDir::new().unwrap();
    let data = Arc::new(LocalFile::new(temp_dir.path().join("invalid-rw.data")).unwrap());
    let index = Arc::new(LocalFile::new(temp_dir.path().join("invalid-rw.index")).unwrap());

    let mut header = rw_header(
        1024 * 1024,
        RwLayout::HybridLogStructured,
        Uuid::now_v7(),
        None,
        None,
    )
    .unwrap();
    header.set_sparse_rw();
    write_header_block(&(data.clone() as Arc<dyn VirtualFile>), &header)
        .await
        .unwrap();

    let err = match open_file_rw(data, Some(index)).await {
        Ok(_) => panic!("conflicting sparse/hybrid flags should fail"),
        Err(err) => err,
    };
    assert_err_contains(&err, "sparse and hybrid flags are both set");
}

#[tokio::test]
async fn test_hybrid_overwrite_existing_upper_block_in_place() {
    let temp_dir = TempDir::new().unwrap();
    let (f_data, f_index, lsmt) = create_hybrid_lsmt_env(&temp_dir, 1024 * 1024).await;

    let first = vec![0x11; 4096];
    let second = vec![0x22; 4096];
    lsmt.write_at(0, &first).await.unwrap();
    lsmt.sync().await.unwrap();
    let data_size_after_first = f_data.size().await.unwrap();
    let index_size_after_first = f_index.size().await.unwrap();

    lsmt.write_at(0, &second).await.unwrap();
    lsmt.sync().await.unwrap();

    assert_eq!(
        f_data.size().await.unwrap(),
        data_size_after_first,
        "hybrid overwrite should not append data"
    );
    assert_eq!(
        f_index.size().await.unwrap(),
        index_size_after_first,
        "hybrid overwrite should not append index mappings"
    );
    let got = lsmt.read_at(0, 4096).await.unwrap();
    assert_eq!(got.as_ref(), second.as_slice());
}

#[tokio::test]
async fn test_hybrid_mixed_write_in_place_and_append() {
    let temp_dir = TempDir::new().unwrap();
    let (f_data, f_index, lsmt) = create_hybrid_lsmt_env(&temp_dir, 1024 * 1024).await;

    let initial = vec![0x10; 4096];
    lsmt.write_at(0, &initial).await.unwrap();
    lsmt.sync().await.unwrap();
    let data_size_after_first = f_data.size().await.unwrap();
    let index_size_after_first = f_index.size().await.unwrap();

    let mixed = vec![0x33; 8192];
    lsmt.write_at(0, &mixed).await.unwrap();
    lsmt.sync().await.unwrap();

    assert_eq!(
        f_data.size().await.unwrap(),
        data_size_after_first + 4096,
        "only the new upper gap should be appended"
    );
    assert_eq!(
        f_index.size().await.unwrap(),
        index_size_after_first + 2 * size_of::<DiskSegmentMapping>() as u64,
        "only the appended gap should add an index mapping"
    );
    let got = lsmt.read_at(0, 8192).await.unwrap();
    assert_eq!(got.as_ref(), mixed.as_slice());
}

#[tokio::test]
async fn test_hybrid_reopen_preserves_in_place_update() {
    let temp_dir = TempDir::new().unwrap();
    let (f_data, f_index, lsmt) = create_hybrid_lsmt_env(&temp_dir, 1024 * 1024).await;

    let first = vec![0x44; 4096];
    let second = vec![0x55; 4096];
    lsmt.write_at(4096, &first).await.unwrap();
    lsmt.write_at(4096, &second).await.unwrap();
    lsmt.sync().await.unwrap();
    drop(lsmt);

    let reopened = open_hybrid_lsmt_env(f_data, f_index, None, vec![])
        .await
        .unwrap();
    let got = reopened.read_at(4096, 4096).await.unwrap();
    assert_eq!(got.as_ref(), second.as_slice());
}

#[tokio::test]
async fn test_upper_reopen_repairs_a_torn_index_tail_before_appending() {
    for hybrid in [false, true] {
        let temp_dir = TempDir::new().unwrap();
        let (data, index, upper) = if hybrid {
            create_hybrid_lsmt_env(&temp_dir, 1024 * 1024).await
        } else {
            create_lsmt_env(&temp_dir, 1024 * 1024).await
        };
        let first = [0x44; 4096];
        let second = [0x55; 4096];
        upper.write_at(0, &first).await.unwrap();
        drop(upper);

        let whole = index.size().await.unwrap();
        index.write_at(whole, &[0xff]).await.unwrap();
        let reopened = open_lsmt_env(data.clone(), index.clone(), vec![])
            .await
            .unwrap();
        assert_eq!(index.size().await.unwrap(), whole);
        assert_eq!(reopened.read_at(0, first.len()).await.unwrap(), &first[..]);
        reopened.write_at(4096, &second).await.unwrap();
        drop(reopened);

        let reopened = open_lsmt_env(data, index, vec![]).await.unwrap();
        assert_eq!(
            reopened.read_at(4096, second.len()).await.unwrap(),
            &second[..]
        );
    }
}

#[tokio::test]
async fn test_upper_reopen_rejects_an_index_shorter_than_its_header() {
    let temp_dir = TempDir::new().unwrap();
    let (data, index, upper) = create_lsmt_env(&temp_dir, 1024 * 1024).await;
    drop(upper);
    index.truncate(HEADER_SIZE - 1).await.unwrap();

    let Err(err) = open_lsmt_env(data, index.clone(), vec![]).await else {
        panic!("an index shorter than its header was accepted");
    };
    assert_err_contains(&err, "index file is smaller than its header");
    assert_eq!(index.size().await.unwrap(), HEADER_SIZE - 1);
}

#[tokio::test]
async fn test_hybrid_read_waits_for_in_place_write() {
    let temp_dir = TempDir::new().unwrap();
    let (data_file, _index_file, lsmt) =
        create_blocking_hybrid_lsmt_env(&temp_dir, 1024 * 1024, 3).await;
    let lsmt = Arc::new(lsmt);

    let first = vec![0x11; 4096];
    lsmt.write_at(0, &first).await.unwrap();

    let writer = lsmt.clone();
    let write_task = tokio::spawn(async move {
        writer.write_at(0, &[0x22; 4096]).await.unwrap();
    });
    data_file.wait_for_blocked_write().await;

    let reader = lsmt.clone();
    let waits = lsmt.waits();
    let read_task = tokio::spawn(async move { reader.read_at(0, 4096).await.unwrap() });
    until_waits(&lsmt, waits, || read_task.is_finished()).await;
    assert!(
        !read_task.is_finished(),
        "hybrid read completed during in-place write"
    );

    data_file.release_blocked_write();
    write_task.await.unwrap();

    let got = read_task.await.unwrap();
    assert_eq!(got.as_ref(), &[0x22; 4096]);
}

#[tokio::test]
async fn test_hybrid_concurrent_in_place_writes_are_serialized() {
    let temp_dir = TempDir::new().unwrap();
    let (data_file, f_index, lsmt) =
        create_blocking_hybrid_lsmt_env(&temp_dir, 1024 * 1024, 3).await;
    let lsmt = Arc::new(lsmt);

    lsmt.write_at(0, &[0x10; 4096]).await.unwrap();
    let data_size_after_first = data_file.size().await.unwrap();
    let index_size_after_first = f_index.size().await.unwrap();

    let first_writer = lsmt.clone();
    let first_task = tokio::spawn(async move {
        first_writer.write_at(0, &[0x20; 4096]).await.unwrap();
    });
    data_file.wait_for_blocked_write().await;

    let second_writer = lsmt.clone();
    let waits = lsmt.waits();
    let second_task = tokio::spawn(async move {
        second_writer.write_at(0, &[0x30; 4096]).await.unwrap();
    });
    until_waits(&lsmt, waits, || second_task.is_finished()).await;
    assert!(
        !second_task.is_finished(),
        "second in-place write completed while first write held the lock"
    );

    data_file.release_blocked_write();
    first_task.await.unwrap();
    second_task.await.unwrap();

    assert_eq!(data_file.size().await.unwrap(), data_size_after_first);
    assert_eq!(f_index.size().await.unwrap(), index_size_after_first);
    let got = lsmt.read_at(0, 4096).await.unwrap();
    assert_eq!(got.as_ref(), &[0x30; 4096]);
}

async fn create_counting_log_lsmt_env(
    dir: &TempDir,
    vsize: u64,
) -> (Arc<CountingSizeFile>, Arc<CountingSizeFile>, LSMTFile) {
    let data_file: Arc<dyn VirtualFile> =
        Arc::new(LocalFile::new(dir.path().join("count-log-data.lsmt")).unwrap());
    let index_file: Arc<dyn VirtualFile> =
        Arc::new(LocalFile::new(dir.path().join("count-log-index.lsmt")).unwrap());
    let counted_data = CountingSizeFile::new(data_file);
    let counted_index = CountingSizeFile::new(index_file);
    let lsmt = LSMTFile::create(
        counted_data.clone() as Arc<dyn VirtualFile>,
        Some(counted_index.clone() as Arc<dyn VirtualFile>),
        vsize,
        false,
    )
    .await
    .unwrap();
    counted_data.reset_size_calls();
    counted_index.reset_size_calls();
    (counted_data, counted_index, lsmt)
}

async fn create_counting_hybrid_lsmt_env(
    dir: &TempDir,
    vsize: u64,
) -> (Arc<CountingSizeFile>, Arc<CountingSizeFile>, LSMTFile) {
    let data_file: Arc<dyn VirtualFile> =
        Arc::new(LocalFile::new(dir.path().join("count-hybrid-data.lsmt")).unwrap());
    let index_file: Arc<dyn VirtualFile> =
        Arc::new(LocalFile::new(dir.path().join("count-hybrid-index.lsmt")).unwrap());
    let counted_data = CountingSizeFile::new(data_file);
    let counted_index = CountingSizeFile::new(index_file);
    let mut args = LayerInfo::new(
        counted_data.clone() as Arc<dyn VirtualFile>,
        Some(counted_index.clone() as Arc<dyn VirtualFile>),
        vsize,
    );
    args.rw_layout = RwLayout::HybridLogStructured;
    let lsmt = create_file_rw(args).await.unwrap();
    counted_data.reset_size_calls();
    counted_index.reset_size_calls();
    (counted_data, counted_index, lsmt)
}

fn assert_no_size_calls(data: &CountingSizeFile, index: &CountingSizeFile) {
    assert_eq!(
        data.size_calls(),
        0,
        "rw data size() should not be in the write hot path"
    );
    assert_eq!(
        index.size_calls(),
        0,
        "rw index size() should not be in the write hot path"
    );
}

#[tokio::test]
async fn test_hybrid_concurrent_append_writes_are_serialized_and_persist() {
    let temp_dir = TempDir::new().unwrap();
    let (f_data, f_index, lsmt) = create_hybrid_lsmt_env(&temp_dir, 1024 * 1024).await;
    let lsmt = Arc::new(lsmt);
    let data_size_before = f_data.size().await.unwrap();
    let index_size_before = f_index.size().await.unwrap();

    let mut tasks = Vec::new();
    for i in 0..8u64 {
        let writer = lsmt.clone();
        tasks.push(tokio::spawn(async move {
            let byte = 0x40 + i as u8;
            writer
                .write_at(i * 4096, &[byte; 4096])
                .await
                .expect("hybrid append write");
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    lsmt.sync().await.unwrap();

    assert_eq!(f_data.size().await.unwrap(), data_size_before + 8 * 4096);
    assert_eq!(
        f_index.size().await.unwrap(),
        index_size_before + 9 * size_of::<DiskSegmentMapping>() as u64
    );
    for i in 0..8u64 {
        let got = lsmt.read_at(i * 4096, 4096).await.unwrap();
        assert_eq!(got.as_ref(), &[0x40 + i as u8; 4096]);
    }
}

#[tokio::test]
async fn test_hybrid_lower_cow_first_write_appends() {
    let temp_dir = TempDir::new().unwrap();
    let vsize = 1024 * 1024;
    let base_data = create_sealed_layer(&temp_dir, "hybrid-base", vsize, &[(0, 0x66)]).await;
    let base_ro_index = load_base_index(base_data.clone()).await;
    let (f_data, f_index, upper) = create_hybrid_lsmt_env(&temp_dir, vsize).await;
    let stacked = LSMTFile::open(
        f_data.clone(),
        Some(f_index.clone()),
        Some(Arc::new(base_ro_index)),
        vec![base_data.clone() as Arc<dyn VirtualFile>],
    )
    .await
    .unwrap();

    let before = f_data.size().await.unwrap();
    let update = vec![0x77; 4096];
    stacked.write_at(0, &update).await.unwrap();
    stacked.sync().await.unwrap();
    assert_eq!(f_data.size().await.unwrap(), before + 4096);
    let got = stacked.read_at(0, 4096).await.unwrap();
    assert_eq!(got.as_ref(), update.as_slice());
    let base_got = base_data.read_at(HEADER_SIZE, 4096).await.unwrap();
    assert_eq!(base_got.as_ref(), &[0x66; 4096]);
    drop(upper);
}

#[tokio::test]
async fn test_hybrid_lower_cow_write_survives_reopen() {
    let temp_dir = TempDir::new().unwrap();
    let vsize = 1024 * 1024;
    let base_data = create_sealed_layer(&temp_dir, "hybrid-reopen-base", vsize, &[(0, 0x66)]).await;
    let base_ro_index = load_base_index(base_data.clone()).await;
    let (f_data, f_index, _upper) = create_hybrid_lsmt_env(&temp_dir, vsize).await;
    let stacked = LSMTFile::open(
        f_data.clone(),
        Some(f_index.clone()),
        Some(Arc::new(base_ro_index)),
        vec![base_data.clone() as Arc<dyn VirtualFile>],
    )
    .await
    .unwrap();

    let update = vec![0x77; 4096];
    stacked.write_at(0, &update).await.unwrap();
    stacked.sync().await.unwrap();
    drop(stacked);

    let reopened = open_hybrid_lsmt_env(f_data, f_index, None, vec![])
        .await
        .unwrap();
    let got = reopened.read_at(0, 4096).await.unwrap();
    assert_eq!(got.as_ref(), update.as_slice());
    let base_got = base_data.read_at(HEADER_SIZE, 4096).await.unwrap();
    assert_eq!(base_got.as_ref(), &[0x66; 4096]);
}

#[tokio::test]
async fn test_log_write_hot_path_avoids_size_calls() {
    let temp_dir = TempDir::new().unwrap();
    let (data, index, lsmt) = create_counting_log_lsmt_env(&temp_dir, 1024 * 1024).await;

    lsmt.write_at(0, &[0xA5; 4096]).await.unwrap();

    assert_no_size_calls(&data, &index);
}

#[tokio::test]
async fn test_hybrid_first_append_hot_path_avoids_size_calls() {
    let temp_dir = TempDir::new().unwrap();
    let (data, index, lsmt) = create_counting_hybrid_lsmt_env(&temp_dir, 1024 * 1024).await;

    lsmt.write_at(0, &[0xB6; 4096]).await.unwrap();

    assert_no_size_calls(&data, &index);
}

#[tokio::test]
async fn test_hybrid_mixed_write_hot_path_avoids_size_calls() {
    let temp_dir = TempDir::new().unwrap();
    let (data, index, lsmt) = create_counting_hybrid_lsmt_env(&temp_dir, 1024 * 1024).await;

    lsmt.write_at(0, &[0xC7; 4096]).await.unwrap();
    data.reset_size_calls();
    index.reset_size_calls();
    lsmt.write_at(0, &[0xD8; 8192]).await.unwrap();

    assert_no_size_calls(&data, &index);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn test_log_index_group_commit_flush_avoids_size_calls() {
    let temp_dir = TempDir::new().unwrap();
    let (data, index, lsmt) = create_counting_log_lsmt_env(&temp_dir, 1024 * 1024).await;
    buffer_records(&lsmt, size_of::<DiskSegmentMapping>() * 4);

    lsmt.write_at(0, &[0xE9; 4096]).await.unwrap();
    lsmt.write_at(4096, &[0xEA; 4096]).await.unwrap();
    lsmt.sync().await.unwrap();

    assert_no_size_calls(&data, &index);
}

#[tokio::test]
async fn test_log_append_cursor_survives_reopen() {
    let temp_dir = TempDir::new().unwrap();
    let data_path = temp_dir.path().join("reopen-count-log-data.lsmt");
    let index_path = temp_dir.path().join("reopen-count-log-index.lsmt");

    {
        let data_file = Arc::new(LocalFile::new(&data_path).expect("create log data file"));
        let index_file = Arc::new(LocalFile::new(&index_path).expect("create log index file"));
        let lsmt = LSMTFile::create(data_file, Some(index_file), 1024 * 1024, false)
            .await
            .expect("create log LSMTFile");

        lsmt.write_at(0, &[0xA1; 4096]).await.unwrap();
        lsmt.write_at(4096, &[0xA2; 4096]).await.unwrap();
        lsmt.sync().await.unwrap();
    }

    let data_file: Arc<dyn VirtualFile> =
        Arc::new(LocalFile::open_rw(&data_path, false).expect("reopen log data file"));
    let index_file: Arc<dyn VirtualFile> =
        Arc::new(LocalFile::open_rw(&index_path, false).expect("reopen log index file"));
    let counted_data = CountingSizeFile::new(data_file);
    let counted_index = CountingSizeFile::new(index_file);
    let lsmt = LSMTFile::open(
        counted_data.clone() as Arc<dyn VirtualFile>,
        Some(counted_index.clone() as Arc<dyn VirtualFile>),
        None,
        vec![],
    )
    .await
    .expect("open log LSMTFile");

    counted_data.reset_size_calls();
    counted_index.reset_size_calls();

    lsmt.write_at(8192, &[0xA3; 4096]).await.unwrap();

    assert_no_size_calls(&counted_data, &counted_index);
    assert_eq!(lsmt.read_at(0, 4096).await.unwrap()[0], 0xA1);
    assert_eq!(lsmt.read_at(4096, 4096).await.unwrap()[0], 0xA2);
    assert_eq!(lsmt.read_at(8192, 4096).await.unwrap()[0], 0xA3);
}

#[tokio::test]
async fn test_hybrid_append_cursor_survives_reopen() {
    let temp_dir = TempDir::new().unwrap();
    let data_path = temp_dir.path().join("reopen-count-hybrid-data.lsmt");
    let index_path = temp_dir.path().join("reopen-count-hybrid-index.lsmt");

    {
        let data_file = Arc::new(LocalFile::new(&data_path).expect("create hybrid data file"));
        let index_file = Arc::new(LocalFile::new(&index_path).expect("create hybrid index file"));
        let mut args = LayerInfo::new(data_file, Some(index_file), 1024 * 1024);
        args.rw_layout = RwLayout::HybridLogStructured;
        let lsmt = create_file_rw(args).await.expect("create hybrid LSMTFile");

        lsmt.write_at(0, &[0xB1; 4096]).await.unwrap();
        lsmt.write_at(4096, &[0xB2; 4096]).await.unwrap();
        lsmt.write_at(0, &[0xB3; 4096]).await.unwrap();
        lsmt.sync().await.unwrap();
    }

    let data_file: Arc<dyn VirtualFile> =
        Arc::new(LocalFile::open_rw(&data_path, false).expect("reopen hybrid data file"));
    let index_file: Arc<dyn VirtualFile> =
        Arc::new(LocalFile::open_rw(&index_path, false).expect("reopen hybrid index file"));
    let counted_data = CountingSizeFile::new(data_file);
    let counted_index = CountingSizeFile::new(index_file);
    let lsmt = LSMTFile::open(
        counted_data.clone() as Arc<dyn VirtualFile>,
        Some(counted_index.clone() as Arc<dyn VirtualFile>),
        None,
        vec![],
    )
    .await
    .expect("open hybrid LSMTFile");

    counted_data.reset_size_calls();
    counted_index.reset_size_calls();

    lsmt.write_at(8192, &[0xB4; 4096]).await.unwrap();

    assert_no_size_calls(&counted_data, &counted_index);
    assert_eq!(lsmt.read_at(0, 4096).await.unwrap()[0], 0xB3);
    assert_eq!(lsmt.read_at(4096, 4096).await.unwrap()[0], 0xB2);
    assert_eq!(lsmt.read_at(8192, 4096).await.unwrap()[0], 0xB4);
}

#[tokio::test]
async fn test_rand_rw_correctness() {
    let temp_dir = TempDir::new().unwrap();
    let vsize = 16 * 1024 * 1024;
    let (_f_data, _f_index, lsmt) = create_lsmt_env(&temp_dir, vsize).await;

    let mut rng = StdRng::seed_from_u64(12345);
    let mut shadow_mem = vec![0u8; vsize as usize];

    for _ in 0..50 {
        let offset = rng.random_range(0..vsize / 512) * 512;
        let len = (rng.random_range(1_u32..10) * 512) as usize;
        if offset + len as u64 > vsize {
            continue;
        }

        let mut buf = vec![0u8; len];
        rng.fill(&mut buf[..]);

        shadow_mem[offset as usize..offset as usize + len].copy_from_slice(&buf);
        lsmt.write_at(offset, &buf).await.unwrap();
    }

    for i in 0..50 {
        let offset = rng.random_range(0..vsize / 512) * 512;
        let len = 512;
        if offset + len as u64 > vsize {
            continue;
        }

        let lsmt_data = lsmt.read_at(offset, len).await.unwrap();
        let shadow_data = &shadow_mem[offset as usize..offset as usize + len];

        assert_eq!(
            &lsmt_data[..],
            shadow_data,
            "Mismatch at iter {}, offset {}",
            i,
            offset
        );
    }
}

#[tokio::test]
async fn test_large_write_chunking() {
    let temp_dir = TempDir::new().unwrap();
    let vsize = 32 * 1024 * 1024; // 32MB
    let (_f_data, _f_index, lsmt) = create_lsmt_env(&temp_dir, vsize).await;

    let write_size = 10 * 1024 * 1024; // 一次性写入 10MB
    let mut large_data = vec![0xDD; write_size];

    large_data[0] = 0xAA;
    large_data[write_size - 1] = 0xBB;

    let written = lsmt.write_at(1024 * 1024, &large_data).await.unwrap();
    assert_eq!(written, write_size);

    {
        let idx = lsmt.index.read().await;
        assert!(
            idx.upper_len() >= 3,
            "Large write should be chunked into multiple mappings"
        );
    }

    let read_back = lsmt.read_at(1024 * 1024, write_size).await.unwrap();
    assert_eq!(read_back.len(), write_size);
    assert_eq!(read_back[0], 0xAA);
    assert_eq!(read_back[write_size - 1], 0xBB);
    assert!(read_back[1..write_size - 1].iter().all(|&b| b == 0xDD));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn test_sparse_factory_without_index() {
    let temp_dir = TempDir::new().unwrap();
    let data = Arc::new(LocalFile::new(temp_dir.path().join("sparse.data")).unwrap());

    let mut args = LayerInfo::new(data.clone(), None, 8 * 1024 * 1024);
    args.rw_layout = RwLayout::Sparse;
    let lsmt = create_file_rw(args).await.unwrap();

    let payload = vec![0x5A; 4096];
    lsmt.write_at(4096, &payload).await.unwrap();
    drop(lsmt);

    let reopened = open_file_rw(data.clone(), None).await.unwrap();
    let out = reopened.read_at(4096, 4096).await.unwrap();
    assert_eq!(&out[..], &payload[..]);
}

/// Helper: assert read_at and read_at_into return the same data.
async fn assert_read_at_into_matches(file: &dyn VirtualFile, offset: u64, len: usize) {
    let bytes_result = file.read_at(offset, len).await.expect("read_at failed");
    let mut into_buf = vec![0u8; len];
    let n = file
        .read_at_into(offset, &mut into_buf)
        .await
        .expect("read_at_into failed");
    assert_eq!(
        n,
        bytes_result.len(),
        "read_at_into length mismatch at offset={offset} len={len}"
    );
    assert_eq!(
        &into_buf[..n],
        &bytes_result[..],
        "read_at_into data mismatch at offset={offset} len={len}"
    );
}

#[tokio::test]
async fn test_lsmt_read_at_into_all_holes() {
    let temp_dir = TempDir::new().unwrap();
    let vsize = 64 * 1024u64;
    let (_, _, lsmt) = create_lsmt_env(&temp_dir, vsize).await;

    // Read from a region with no writes — should be all zeros.
    assert_read_at_into_matches(&lsmt, 0, 4096).await;
    assert_read_at_into_matches(&lsmt, 512, 512).await;
    assert_read_at_into_matches(&lsmt, 0, vsize as usize).await;
}

#[tokio::test]
async fn test_lsmt_read_at_into_single_write() {
    let temp_dir = TempDir::new().unwrap();
    let vsize = 64 * 1024u64;
    let (_, _, lsmt) = create_lsmt_env(&temp_dir, vsize).await;

    let data = vec![0xAA; 4096];
    lsmt.write_at(4096, &data).await.unwrap();

    // Exact read on written region
    assert_read_at_into_matches(&lsmt, 4096, 4096).await;
    // Read spanning hole + data
    assert_read_at_into_matches(&lsmt, 0, 8192).await;
    // Read spanning data + hole
    assert_read_at_into_matches(&lsmt, 4096, 8192).await;
}

#[tokio::test]
async fn test_lsmt_read_at_into_multiple_writes() {
    let temp_dir = TempDir::new().unwrap();
    let vsize = 64 * 1024u64;
    let (_, _, lsmt) = create_lsmt_env(&temp_dir, vsize).await;

    // Write several non-contiguous regions
    let data_a = vec![0xAA; 512];
    let data_b = vec![0xBB; 1024];
    let data_c = vec![0xCC; 4096];
    lsmt.write_at(512, &data_a).await.unwrap();
    lsmt.write_at(2048, &data_b).await.unwrap();
    lsmt.write_at(8192, &data_c).await.unwrap();

    // Read spanning all three writes with holes in between
    assert_read_at_into_matches(&lsmt, 0, 16384).await;
    // Read individual segments
    assert_read_at_into_matches(&lsmt, 512, 512).await;
    assert_read_at_into_matches(&lsmt, 2048, 1024).await;
    assert_read_at_into_matches(&lsmt, 8192, 4096).await;
}

#[tokio::test]
async fn test_lsmt_read_at_into_beyond_eof() {
    let temp_dir = TempDir::new().unwrap();
    let vsize = 4096u64;
    let (_, _, lsmt) = create_lsmt_env(&temp_dir, vsize).await;

    // Read beyond virtual size — should return 0 bytes
    let mut buf = vec![0xFFu8; 512];
    let n = lsmt.read_at_into(vsize, &mut buf).await.unwrap();
    assert_eq!(n, 0);

    // Read straddling the end
    assert_read_at_into_matches(&lsmt, 0, vsize as usize + 512).await;
}

#[tokio::test]
async fn test_lsmt_read_at_into_empty_buffer() {
    let temp_dir = TempDir::new().unwrap();
    let vsize = 4096u64;
    let (_, _, lsmt) = create_lsmt_env(&temp_dir, vsize).await;

    let mut buf = [];
    let n = lsmt.read_at_into(0, &mut buf).await.unwrap();
    assert_eq!(n, 0);
}

#[tokio::test]
async fn test_read_partial_block() {
    let dir = TempDir::new().unwrap();
    let (_, _, lsmt) = create_lsmt_env(&dir, 16384).await;

    let data = vec![0xAB; 4096];
    lsmt.write_at(0, &data).await.unwrap();

    let mut buf = vec![0u8; 512];
    lsmt.read_at_into(512, &mut buf).await.unwrap();
    assert_eq!(buf[0], 0xAB);
}

#[tokio::test]
async fn test_write_multiple_blocks() {
    let dir = TempDir::new().unwrap();
    let (_, _, lsmt) = create_lsmt_env(&dir, 16384).await;

    let data = vec![0xCD; 8192];
    lsmt.write_at(0, &data).await.unwrap();

    let mut buf = vec![0u8; 8192];
    lsmt.read_at_into(0, &mut buf).await.unwrap();
    assert_eq!(buf, data);
}

#[tokio::test]
async fn test_read_at_vsize_boundary() {
    let dir = TempDir::new().unwrap();
    let (_, _, lsmt) = create_lsmt_env(&dir, 4096).await;

    let mut buf = vec![0u8; 512];
    let n = lsmt.read_at_into(4096, &mut buf).await.unwrap();
    assert_eq!(n, 0);
}

#[tokio::test]
async fn test_lsmt_size() {
    let dir = TempDir::new().unwrap();
    let (_, _, lsmt) = create_lsmt_env(&dir, 8192).await;
    assert_eq!(lsmt.size().await.unwrap(), 8192);
}

// Sparse LSMT files are rejected where the filesystem does not guarantee
// that unwritten regions read back as holes; see
// `sys::sparse_extents_are_reliable`. Lift this together with that gate.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn test_sparse_write_read() {
    let dir = TempDir::new().unwrap();
    let (_, lsmt) = create_sparse_lsmt_env(&dir, 16384).await;
    lsmt.write_at(4096, &[0xAA; 512]).await.unwrap();
    let mut buf = vec![0u8; 512];
    lsmt.read_at_into(4096, &mut buf).await.unwrap();
    assert_eq!(buf[0], 0xAA);
}

/// Create an LSMTFile whose data file is O_DIRECT; index file stays buffered.
async fn create_lsmt_env_direct_io(
    dir: &TempDir,
    vsize: u64,
) -> (Arc<LocalFile>, Arc<LocalFile>, LSMTFile) {
    let data_path = dir.path().join("data.lsmt");
    let index_path = dir.path().join("index.lsmt");

    let data_file = Arc::new(
        LocalFile::builder()
            .direct_io(true)
            .truncate(true)
            .open(&data_path)
            .expect("create direct-io data file"),
    );
    // Index file stays buffered — direct-IO is only for the data file.
    let index_file = Arc::new(LocalFile::new(&index_path).expect("create buffered index file"));

    let lsmt = LSMTFile::create(data_file.clone(), Some(index_file.clone()), vsize, false)
        .await
        .expect("create direct-io LSMTFile failed");

    (data_file, index_file, lsmt)
}

/// `LSMTFile::create` must succeed when the data file is O_DIRECT and the
/// resulting file must be re-openable with the correct virtual size.
#[tokio::test]
async fn test_direct_io_create_open() {
    let temp = disk_tempdir().unwrap();
    if direct_io_is_refused("test_direct_io_create_open", temp.path()) {
        return;
    }
    let vsize = 64 * 1024 * 1024u64;

    let (f_data, f_index, lsmt) = create_lsmt_env_direct_io(&temp, vsize).await;
    assert_eq!(lsmt.size().await.unwrap(), vsize);
    drop(lsmt);

    // Re-open; `open` calls `read_at_into` on the data file which goes
    // through `read_direct_at` for O_DIRECT files.
    let lsmt2 = LSMTFile::open(f_data, Some(f_index), None, vec![])
        .await
        .expect("re-open direct-io LSMTFile");
    assert_eq!(lsmt2.size().await.unwrap(), vsize);
}

/// Write one aligned block via `LSMTFile::write_at` on a direct-IO data
/// file and read it back through `LSMTFile`.  This exercises
/// `write_internal` → `LocalFile::write_direct_at` for actual data blocks.
#[tokio::test]
async fn test_direct_io_write_and_read() {
    let temp = disk_tempdir().unwrap();
    if direct_io_is_refused("test_direct_io_write_and_read", temp.path()) {
        return;
    }
    let vsize = 64 * 1024 * 1024u64;

    let (_f_data, _f_index, lsmt) = create_lsmt_env_direct_io(&temp, vsize).await;

    let pattern = vec![0xAB_u8; 512];
    lsmt.write_at(0, &pattern).await.expect("direct-io write");

    let got = lsmt.read_at(0, 512).await.expect("direct-io read");
    assert_eq!(got.as_ref(), pattern.as_slice());
}

#[tokio::test]
async fn test_hybrid_disjoint_writes_run_concurrently_without_index_lock() {
    let temp_dir = TempDir::new().unwrap();
    let (data_file, _index_file, lsmt) =
        create_blocking_hybrid_lsmt_env(&temp_dir, 1024 * 1024, 2).await;
    let lsmt = Arc::new(lsmt);

    let first_writer = lsmt.clone();
    let first_task = tokio::spawn(async move {
        first_writer.write_at(0, &[0xA1; 4096]).await.unwrap();
    });
    data_file.wait_for_blocked_write().await;

    let second_writer = lsmt.clone();
    tokio::time::timeout(std::time::Duration::from_secs(2), async move {
        second_writer.write_at(4096, &[0xB2; 4096]).await.unwrap();
    })
    .await
    .expect("disjoint hybrid write should not wait for blocked sibling write");

    data_file.release_blocked_write();
    first_task.await.unwrap();

    assert_eq!(lsmt.read_at(0, 4096).await.unwrap().as_ref(), &[0xA1; 4096]);
    assert_eq!(
        lsmt.read_at(4096, 4096).await.unwrap().as_ref(),
        &[0xB2; 4096]
    );
}

async fn load_base_index(data_file: Arc<LocalFile>) -> ReadOnlyIndex {
    let size = data_file.size().await.unwrap();
    let trailer = verify_ht(&(data_file.clone() as Arc<dyn VirtualFile>), true, size)
        .await
        .unwrap();

    let mappings = load_index_and_reset_tags(
        &(data_file as Arc<dyn VirtualFile>),
        trailer.index_offset.get(),
        trailer.index_size.get() as usize,
    )
    .await
    .expect("Failed to load mappings");

    ReadOnlyIndex::new(mappings).unwrap()
}

/// [`create_sparse_lsmt_env`] with an index file: a sparse upper without one takes no
/// lower layer.
#[cfg(target_os = "linux")]
async fn create_indexed_sparse_lsmt_env(dir: &TempDir, vsize: u64) -> (Arc<LocalFile>, LSMTFile) {
    let data_path = dir.path().join("sparse-data.lsmt");
    let data_file = Arc::new(LocalFile::new(&data_path).expect("create sparse data file"));
    let index_path = dir.path().join("sparse-index.lsmt");
    let index_file = Arc::new(LocalFile::new(&index_path).expect("create sparse index file"));

    let lsmt = LSMTFile::create(data_file.clone(), Some(index_file), vsize, true)
        .await
        .expect("create sparse LSMTFile failed");

    (data_file, lsmt)
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn test_sparse_restack_twice_preserves_lower_chain() {
    let temp_dir = TempDir::new().unwrap();
    let vsize = 64 * 1024u64;

    let (base_data, base_lsmt) = create_sparse_lsmt_env(&temp_dir, vsize).await;
    let base_payload = vec![0xA1; 4096];
    base_lsmt.write_at(0, &base_payload).await.unwrap();
    base_lsmt.close_seal().await.unwrap();
    drop(base_lsmt);

    let lower0_files: Vec<Arc<dyn VirtualFile>> = vec![base_data.clone() as Arc<dyn VirtualFile>];
    let lower0 = open_files_ro(&lower0_files).await.unwrap();

    let upper1_dir = TempDir::new().unwrap();
    let (upper1_data, upper1_lsmt) = create_indexed_sparse_lsmt_env(&upper1_dir, vsize).await;
    let stacked1 = stack_files_unchecked(upper1_lsmt, &lower0).await.unwrap();
    let payload1 = vec![0xB2; 4096];
    stacked1.write_at(4096, &payload1).await.unwrap();
    let (sealed1, _) = stacked1.close_seal_and_reopen().await.unwrap();
    let layer1 = sealed1
        .get_lower_files()
        .into_iter()
        .next()
        .expect("sealed sparse upper should expose file");
    drop(upper1_data);

    let lower1_files: Vec<Arc<dyn VirtualFile>> =
        vec![base_data.clone() as Arc<dyn VirtualFile>, layer1.clone()];
    let lower1 = open_files_ro(&lower1_files).await.unwrap();

    let upper2_dir = TempDir::new().unwrap();
    let (_upper2_data, upper2_lsmt) = create_indexed_sparse_lsmt_env(&upper2_dir, vsize).await;
    let stacked2 = stack_files_unchecked(upper2_lsmt, &lower1).await.unwrap();
    let payload2 = vec![0xC3; 4096];
    stacked2.write_at(8192, &payload2).await.unwrap();
    let (sealed2, _) = stacked2.close_seal_and_reopen().await.unwrap();
    let layer2 = sealed2
        .get_lower_files()
        .into_iter()
        .next()
        .expect("second sealed sparse upper should expose file");

    let lower2_files: Vec<Arc<dyn VirtualFile>> =
        vec![base_data as Arc<dyn VirtualFile>, layer1, layer2];
    let lower2 = open_files_ro(&lower2_files).await.unwrap();

    let upper3_dir = TempDir::new().unwrap();
    let (_upper3_data, upper3_lsmt) = create_indexed_sparse_lsmt_env(&upper3_dir, vsize).await;
    let stacked3 = stack_files_unchecked(upper3_lsmt, &lower2).await.unwrap();
    assert_eq!(stacked3.file_type(), LSMTFileType::SparseReadWrite);

    let got0 = stacked3.read_at(0, 4096).await.unwrap();
    assert_eq!(got0.as_ref(), base_payload.as_slice());
    let got4k = stacked3.read_at(4096, 4096).await.unwrap();
    assert_eq!(got4k.as_ref(), payload1.as_slice());
    let got8k = stacked3.read_at(8192, 4096).await.unwrap();
    assert_eq!(got8k.as_ref(), payload2.as_slice());

    let payload3 = vec![0xD4; 4096];
    stacked3.write_at(12288, &payload3).await.unwrap();
    let got12k = stacked3.read_at(12288, 4096).await.unwrap();
    assert_eq!(got12k.as_ref(), payload3.as_slice());
}

#[tokio::test]
async fn test_close_seal() {
    let temp_dir = TempDir::new().unwrap();
    let (f_data, f_index, lsmt) = create_lsmt_env(&temp_dir, 1024 * 1024).await;

    lsmt.write_at(0, &[1u8; 512]).await.unwrap();

    lsmt.close_seal().await.unwrap();

    let data_size = f_data.size().await.unwrap();
    assert!(data_size > 4096);

    let result = open_lsmt_env(f_data, f_index, vec![]).await;
    assert!(
        result.is_err(),
        "Should forbid opening sealed file in RW mode"
    );
}

#[tokio::test]
async fn test_close_seal_and_reopen_returns_readable_lower() {
    let temp_dir = TempDir::new().unwrap();
    let (f_data, _f_index, lsmt) = create_lsmt_env(&temp_dir, 1024 * 1024).await;

    let payload = vec![0x4d; 4096];
    lsmt.write_at(0, &payload).await.unwrap();

    let (reopened, _) = lsmt.close_seal_and_reopen().await.unwrap();

    let got = reopened.read_at(0, payload.len()).await.unwrap();
    assert_eq!(got.as_ref(), payload.as_slice());

    let sealed = LSMTReadOnlyFile::open(layer_of(f_data).await)
        .await
        .unwrap();
    let got_from_disk = sealed.read_at(0, payload.len()).await.unwrap();
    assert_eq!(got_from_disk.as_ref(), payload.as_slice());
}

#[tokio::test]
async fn test_close_seal_onto_lowers_keeps_metadata_whole_or_empty() {
    let vsize = 64 * 1024u64;
    let lower_dir = TempDir::new().unwrap();
    let lower: Arc<dyn VirtualFile> =
        create_sealed_layer(&lower_dir, "lower", vsize, &[(0, 0x11)]).await;
    let lower_stack = open_files_ro(std::slice::from_ref(&lower)).await.unwrap();

    // Through stack_files the lowers carry their metadata, and so does every
    // restacked stack: one entry per layer.
    let stacked_dir = TempDir::new().unwrap();
    let (_, _, upper) = create_lsmt_env(&stacked_dir, vsize).await;
    let stacked = stack_files_unchecked(upper, &lower_stack).await.unwrap();
    let (restacked, _) = stacked.close_seal_onto_lowers().await.unwrap();
    assert_eq!(restacked.layers.len(), 2);

    // Lowers passed to open directly have none. The restacked stack must not
    // carry the sealed layer's entry alone, or every later restack of it would
    // keep a partial list.
    let direct_dir = TempDir::new().unwrap();
    let (data, index, upper) = create_lsmt_env(&direct_dir, vsize).await;
    drop(upper);
    let direct = LSMTFile::open(data, Some(index), lower_stack.index_view(), vec![lower])
        .await
        .unwrap();
    let (restacked, _) = direct.close_seal_onto_lowers().await.unwrap();
    assert_eq!(restacked.layers.len(), 2);
}

#[tokio::test]
async fn test_prevent_rw_open_on_sealed() {
    let temp_dir = TempDir::new().unwrap();
    let vsize = 1024 * 1024;
    let (f_data, f_index, lsmt) = create_lsmt_env(&temp_dir, vsize).await;

    lsmt.write_at(0, &[0xCC; 512]).await.unwrap();

    lsmt.close_seal().await.unwrap();

    let rw_reopen_result =
        LSMTFile::open(f_data.clone(), Some(f_index.clone()), None, vec![]).await;

    assert!(
        rw_reopen_result.is_err(),
        "Should forbid opening a sealed file in RW mode"
    );
}

#[tokio::test]
async fn test_lsmt_readonly_read_at_into() {
    // Create and seal a base layer with some data
    let base_dir = TempDir::new().unwrap();
    let vsize = 64 * 1024u64;
    let (f_data, _f_index, lsmt) = create_lsmt_env(&base_dir, vsize).await;

    let data_a = vec![0xAA; 4096];
    let data_b = vec![0xBB; 512];
    lsmt.write_at(0, &data_a).await.unwrap();
    lsmt.write_at(8192, &data_b).await.unwrap();
    lsmt.close_seal().await.unwrap();
    drop(lsmt);

    let base_ro_index = load_base_index(f_data.clone()).await;

    // Create a proper upper LSMT layer (in a separate dir to avoid name collision)
    let upper_dir = TempDir::new().unwrap();
    let (upper_data, upper_index, upper_lsmt) = create_lsmt_env(&upper_dir, vsize).await;
    drop(upper_lsmt);

    let stacked = LSMTFile::open(
        upper_data,
        Some(upper_index),
        Some(Arc::new(base_ro_index)),
        vec![f_data],
    )
    .await
    .unwrap();

    // Reads go through the base (LSMTReadOnlyFile) layer
    assert_read_at_into_matches(&stacked, 0, 4096).await;
    assert_read_at_into_matches(&stacked, 8192, 512).await;
    assert_read_at_into_matches(&stacked, 0, 16384).await;
    // Hole
    assert_read_at_into_matches(&stacked, 4096, 4096).await;

    // The bytes themselves: the two calls above can agree on wrong ones.
    let mut expected = vec![0u8; 16384];
    expected[..4096].copy_from_slice(&data_a);
    expected[8192..8704].copy_from_slice(&data_b);
    assert_eq!(&stacked.read_at(0, 4096).await.unwrap()[..], &data_a[..]);
    assert_eq!(&stacked.read_at(8192, 512).await.unwrap()[..], &data_b[..]);
    assert_eq!(&stacked.read_at(0, 16384).await.unwrap()[..], &expected[..]);
    assert_eq!(
        &stacked.read_at(4096, 4096).await.unwrap()[..],
        &[0u8; 4096]
    );
}

/// Write several blocks, then call `close_seal`.  The seal writes the index
/// and a 4096-byte trailer to the O_DIRECT data file — both already
/// 512-aligned — and must succeed.  Afterwards, attempting to re-open the
/// sealed file in RW mode must fail (sealed guard), confirming the trailer
/// was written and readable via the direct-IO path.
#[tokio::test]
async fn test_direct_io_close_seal() {
    let temp = disk_tempdir().unwrap();
    if direct_io_is_refused("test_direct_io_close_seal", temp.path()) {
        return;
    }
    let vsize = 64 * 1024 * 1024u64;

    let (f_data, f_index, lsmt) = create_lsmt_env_direct_io(&temp, vsize).await;

    // Write a few 512-byte blocks at different offsets.
    lsmt.write_at(0, &vec![0x11_u8; 512])
        .await
        .expect("write block 0");
    lsmt.write_at(512, &vec![0x22_u8; 512])
        .await
        .expect("write block 1");
    lsmt.write_at(4096, &vec![0x33_u8; 512])
        .await
        .expect("write block 2");

    lsmt.close_seal()
        .await
        .expect("close_seal on direct-io file");
    drop(lsmt);

    // The sealed file must be rejected when re-opened in RW mode.
    match LSMTFile::open(f_data, Some(f_index), None, vec![]).await {
        Err(e) => assert_err_contains(&e, "Cannot open a Sealed LSMT file in RW mode"),
        Ok(_) => panic!("sealed file must not open in RW mode"),
    }
}
