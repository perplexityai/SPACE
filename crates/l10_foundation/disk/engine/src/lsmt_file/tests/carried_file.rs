// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L32-39 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L423-445 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L863-1123 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L5145-5161 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! Upstream tests of the file layer that call only what is in this crate: the helper
//! `assert_err_contains`, the test of `RwLayout::ensure_supported`, the 11 tests of
//! `create_mappings_from_sparse` with their file type `SparseMemoryFile`, and the test of
//! `start_writeback` on a `LocalFile`. Four things differ: the helper takes a `FileError`, the
//! test of `ensure_supported` names the platform module by its path in this crate, and the
//! last test takes its directory from `disk_tempdir` and calls the probe
//! `direct_io_is_refused` before its open with direct I/O.

#[cfg(target_os = "linux")]
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::create_mappings_from_sparse;
use crate::lsmt_file::error::{FileError, Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
#[cfg(target_os = "linux")]
use crate::lsmt_file::tests::probe::direct_io_is_refused;
use crate::lsmt_file::types::*;
use crate::lsmt_index::index::Segment;
use async_trait::async_trait;
use bytes::Bytes;
#[cfg(target_os = "linux")]
use pplx_space_test_env::disk_tempdir;
use std::sync::Arc;

fn assert_err_contains(err: &FileError, needle: &str) {
    let message = err.to_string();
    assert!(
        message.contains(needle),
        "expected error containing `{needle}`, got `{message}`"
    );
}

/// The layout guard tracks the extent capability exactly: both log-structured
/// layouts are always available, and sparse is available precisely when extent
/// maps can be trusted.
///
/// This runs on every target. The sparse tests further down are compiled only on
/// Linux because they need a filesystem that really reports holes, which would
/// otherwise leave the *rejecting* half of this behaviour — the entire point of
/// the guard — untested exactly where it takes effect.
#[test]
fn ensure_supported_tracks_the_extent_capability() {
    RwLayout::LogStructured
        .ensure_supported()
        .expect("a log-structured upper is portable");
    RwLayout::HybridLogStructured
        .ensure_supported()
        .expect("a hybrid upper is portable");
    assert_eq!(
        RwLayout::Sparse.ensure_supported().is_ok(),
        crate::lsmt_file::sys::sparse_extents_are_reliable(),
        "sparse must be accepted exactly where extent maps are trustworthy"
    );
}

// ---------------------------------------------------------------------------
// SparseMemoryFile — mock VirtualFile with configurable data/hole layout
// Used by create_mappings_from_sparse unit tests.
// ---------------------------------------------------------------------------

/// A mock [`VirtualFile`] that simulates a sparse file.
///
/// `data_ranges` is a sorted, non-overlapping list of `(start, end)` byte
/// ranges where data is present. Everything outside those ranges is a hole.
/// All offsets and lengths must be multiples of [`ALIGNMENT`] (512 bytes).
struct SparseMemoryFile {
    size: u64,
    /// Sorted, non-overlapping `[start, end)` byte ranges that contain data.
    data_ranges: Vec<(u64, u64)>,
}

impl SparseMemoryFile {
    fn new(size: u64, data_ranges: Vec<(u64, u64)>) -> Arc<Self> {
        Arc::new(Self { size, data_ranges })
    }
}

#[async_trait]
impl VirtualFile for SparseMemoryFile {
    async fn read_at(&self, _offset: u64, _len: usize) -> Result<Bytes> {
        bail!("read_at not needed");
    }

    async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
        bail!("write_at not needed");
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.size)
    }

    /// Returns the start of the first data range that begins at or after
    /// `offset`. Returns `ENXIO` when no such range exists.
    async fn seek_data(&self, offset: u64) -> Result<Option<u64>> {
        for &(start, end) in &self.data_ranges {
            if end > offset {
                // The range overlaps with [offset, ..); data starts at
                // max(start, offset) but the OS lseek(SEEK_DATA) contract
                // returns the start of the region that contains `offset`,
                // which may be before `offset` if we are already inside a
                // data range.
                return Ok(Some(start.max(offset)));
            }
        }
        Ok(None)
    }

    /// Returns the start of the first hole at or after `offset`.
    /// If the file ends with data (no trailing hole) returns `self.size`.
    async fn seek_hole(&self, offset: u64) -> Result<Option<u64>> {
        for &(start, end) in &self.data_ranges {
            if start <= offset && offset < end {
                // `offset` is inside this data range; the next hole begins
                // at the end of this range.
                return Ok(Some(end));
            }
            if start > offset {
                // `offset` is already in a hole before this data range.
                return Ok(Some(offset));
            }
        }
        // `offset` is past all data ranges — it is already in a hole
        // (or at EOF). Return `offset` itself (or self.size, whichever is
        // smaller, matching typical lseek(SEEK_HOLE) semantics).
        Ok(Some(offset.min(self.size)))
    }
}

// ---------------------------------------------------------------------------
// create_mappings_from_sparse unit tests
// ---------------------------------------------------------------------------

/// File smaller than start_offset → empty result.
#[tokio::test]
async fn test_create_mappings_from_sparse_empty_file() {
    // File size (512) < start_offset (HEADER_SIZE = 4096)
    let file: Arc<dyn VirtualFile> = SparseMemoryFile::new(512, vec![]);
    let result = create_mappings_from_sparse(&file, HEADER_SIZE)
        .await
        .unwrap();
    assert!(result.is_empty());
}

/// File with no data regions at all → empty result.
#[tokio::test]
async fn test_create_mappings_from_sparse_no_data_regions() {
    // 8 KiB file, entirely holes, start_offset = 0
    let file: Arc<dyn VirtualFile> = SparseMemoryFile::new(8 * 1024, vec![]);
    let result = create_mappings_from_sparse(&file, 0).await.unwrap();
    assert!(result.is_empty());
}

/// A single contiguous data region starting exactly at start_offset.
#[tokio::test]
async fn test_create_mappings_from_sparse_single_region_at_start() {
    // Data: [4096, 8192) with start_offset = 4096 (HEADER_SIZE)
    // logical = (4096 - 4096) / 512 = 0
    // physical = 4096 / 512 = 8
    // blocks = (8192 - 4096) / 512 = 8
    let file: Arc<dyn VirtualFile> = SparseMemoryFile::new(8192, vec![(HEADER_SIZE, 8192)]);
    let result = create_mappings_from_sparse(&file, HEADER_SIZE)
        .await
        .unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].offset(), 0); // logical block 0
    assert_eq!(result[0].moffset, 8); // physical block 8 (4096 / 512)
    assert_eq!(result[0].length(), 8); // 8 blocks
    assert!(!result[0].zeroed);
}

/// Multiple disjoint data regions, both after start_offset.
#[tokio::test]
async fn test_create_mappings_from_sparse_multiple_disjoint_regions() {
    // Data: [4096, 8192) and [16384, 20480), start_offset = 4096
    // Region 1: logical=0, physical=8, length=8
    // Region 2: logical=(16384-4096)/512=24, physical=16384/512=32, length=8
    let file: Arc<dyn VirtualFile> =
        SparseMemoryFile::new(32768, vec![(4096, 8192), (16384, 20480)]);
    let result = create_mappings_from_sparse(&file, HEADER_SIZE)
        .await
        .unwrap();
    assert_eq!(result.len(), 2);

    assert_eq!(result[0].offset(), 0);
    assert_eq!(result[0].moffset, 8);
    assert_eq!(result[0].length(), 8);

    assert_eq!(result[1].offset(), 24); // (16384 - 4096) / 512
    assert_eq!(result[1].moffset, 32); // 16384 / 512
    assert_eq!(result[1].length(), 8); // (20480 - 16384) / 512
}

/// Data entirely before start_offset → empty result.
#[tokio::test]
async fn test_create_mappings_from_sparse_data_only_before_start_offset() {
    // Data: [0, 4096), start_offset = 4096
    // The data range ends at start_offset, so seek_data(4096) returns ENXIO.
    let file: Arc<dyn VirtualFile> = SparseMemoryFile::new(8192, vec![(0, 4096)]);
    let result = create_mappings_from_sparse(&file, HEADER_SIZE)
        .await
        .unwrap();
    assert!(result.is_empty());
}

/// Data range spans across start_offset (starts before, ends after).
/// The portion before start_offset must be skipped; the portion after
/// becomes logical block 0.
#[tokio::test]
async fn test_create_mappings_from_sparse_data_spanning_start_offset() {
    // Data: [2048, 8192), start_offset = 4096
    // seek_data(4096) returns max(2048, 4096) = 4096 (inside the range)
    // seek_hole(4096) returns end of range = 8192
    // begin=4096 is NOT < start_offset, so we fall through to mapping:
    //   logical = (4096 - 4096) / 512 = 0
    //   physical = 4096 / 512 = 8
    //   blocks   = (8192 - 4096) / 512 = 8
    let file: Arc<dyn VirtualFile> = SparseMemoryFile::new(8192, vec![(2048, 8192)]);
    let result = create_mappings_from_sparse(&file, HEADER_SIZE)
        .await
        .unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].offset(), 0);
    assert_eq!(result[0].moffset, 8);
    assert_eq!(result[0].length(), 8);
}

/// start_offset = 0: physical and logical offsets are identical.
#[tokio::test]
async fn test_create_mappings_from_sparse_start_offset_zero() {
    // Data: [0, 4096), start_offset = 0
    // logical = (0 - 0) / 512 = 0
    // physical = 0 / 512 = 0
    // blocks = (4096 - 0) / 512 = 8
    let file: Arc<dyn VirtualFile> = SparseMemoryFile::new(8192, vec![(0, 4096)]);
    let result = create_mappings_from_sparse(&file, 0).await.unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].offset(), 0);
    assert_eq!(result[0].moffset, 0);
    assert_eq!(result[0].length(), 8);
}

/// Unaligned start_offset must be rejected with InvalidInput.
#[tokio::test]
async fn test_create_mappings_from_sparse_unaligned_start_offset_rejected() {
    let file: Arc<dyn VirtualFile> = SparseMemoryFile::new(8192, vec![(0, 8192)]);
    let err = create_mappings_from_sparse(&file, 100).await.unwrap_err();
    assert_err_contains(&err, "must be aligned");
}

/// A data region whose size exceeds Segment::MAX_LENGTH blocks must be
/// split into multiple SegmentMappings.
#[tokio::test]
async fn test_create_mappings_from_sparse_large_region_split() {
    // MAX_LENGTH = (1 << 14) - 1 = 16383 blocks = 16383 * 512 = ~8 MB
    // Use a region of MAX_LENGTH + 10 blocks to force a split.
    let max_blocks = Segment::MAX_LENGTH as u64;
    let extra_blocks = 10u64;
    let total_blocks = max_blocks + extra_blocks;
    let region_size = total_blocks * ALIGNMENT;
    let file_size = HEADER_SIZE + region_size;
    let data_range = (HEADER_SIZE, file_size);

    let file: Arc<dyn VirtualFile> = SparseMemoryFile::new(file_size, vec![data_range]);
    let result = create_mappings_from_sparse(&file, HEADER_SIZE)
        .await
        .unwrap();

    // Expect exactly 2 mappings: one of MAX_LENGTH blocks, one of extra_blocks.
    assert_eq!(result.len(), 2, "large region should split into 2 mappings");

    assert_eq!(result[0].offset(), 0);
    assert_eq!(result[0].moffset, HEADER_SIZE / ALIGNMENT);
    assert_eq!(result[0].length(), Segment::MAX_LENGTH);

    assert_eq!(result[1].offset(), max_blocks);
    assert_eq!(result[1].moffset, HEADER_SIZE / ALIGNMENT + max_blocks);
    assert_eq!(result[1].length(), extra_blocks as u32);
}

/// Two adjacent data ranges (no hole between them) are reported as separate
/// mappings since each seek_data/seek_hole call returns them individually.
#[tokio::test]
async fn test_create_mappings_from_sparse_adjacent_regions() {
    // Data: [0, 4096) and [4096, 8192) — adjacent, no gap.
    // The mock's seek_hole(0) returns 4096 (end of first range), so the
    // loop iterates twice and produces two mappings.
    let file: Arc<dyn VirtualFile> = SparseMemoryFile::new(8192, vec![(0, 4096), (4096, 8192)]);
    let result = create_mappings_from_sparse(&file, 0).await.unwrap();
    assert_eq!(result.len(), 2);

    assert_eq!(result[0].offset(), 0);
    assert_eq!(result[0].moffset, 0);
    assert_eq!(result[0].length(), 8);

    assert_eq!(result[1].offset(), 8);
    assert_eq!(result[1].moffset, 8);
    assert_eq!(result[1].length(), 8);
}

/// Non-zero start_offset shifts logical offsets correctly relative to
/// physical ones.
#[tokio::test]
async fn test_create_mappings_from_sparse_logical_physical_offset_relationship() {
    // Data: [8192, 12288), start_offset = 4096
    // logical = (8192 - 4096) / 512 = 8
    // physical = 8192 / 512 = 16
    // blocks = (12288 - 8192) / 512 = 8
    let file: Arc<dyn VirtualFile> = SparseMemoryFile::new(16384, vec![(8192, 12288)]);
    let result = create_mappings_from_sparse(&file, HEADER_SIZE)
        .await
        .unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].offset(), 8); // logical block 8
    assert_eq!(result[0].moffset, 16); // physical block 16
    assert_eq!(result[0].length(), 8);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn test_local_file_start_writeback_buffered_vs_direct() {
    let temp_dir = disk_tempdir().unwrap();
    let path = temp_dir.path().join("wb.data");
    let buffered = LocalFile::new(&path).unwrap();
    buffered.write_at(0, &[0xAB; 8192]).await.unwrap();
    assert!(buffered.start_writeback(0, 8192).await.unwrap());

    if direct_io_is_refused(
        "test_local_file_start_writeback_buffered_vs_direct",
        temp_dir.path(),
    ) {
        return;
    }
    let direct = LocalFile::builder()
        .create(false)
        .direct_io(true)
        .open(&path)
        .unwrap();
    assert!(!direct.start_writeback(0, 8192).await.unwrap());
}
