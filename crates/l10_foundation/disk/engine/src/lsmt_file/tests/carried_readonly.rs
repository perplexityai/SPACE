// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L32-39 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L231-244 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L584-595 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L638-662 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L682-697 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L699-733 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L1261-1334 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L2240-2320 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L3524-3608 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L3610-3628 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L3707-3846 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L4747-4816 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L4818-4890 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L4892-4961 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L4963-5046 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! Upstream tests of the read-only layer file, with the helpers of the source that they
//! call. `create_lsmt_env`, `create_sparse_lsmt_env` and `create_sealed_layer` are copies:
//! `carried_readwrite.rs` has the same three helpers of the source.

use super::port_readonly::chain;
use super::port_readwrite_open::Upper;
use super::sealed::{open_file_ro, open_files_ro};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{FileError, Result, bail};
use crate::lsmt_file::helper::*;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::readonly::LSMTReadOnlyFile;
use crate::lsmt_file::readwrite::LSMTFile;
use crate::lsmt_file::stack::{create_file_rw, stack_files, stack_files_unchecked};
use crate::lsmt_file::types::*;
use crate::lsmt_index::format::{DiskSegmentMapping, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::{ReadOnlyIndex, SegmentMapping};
use async_trait::async_trait;
use bytes::Bytes;
use std::sync::Arc;
use tempfile::TempDir;
use uuid::Uuid;
use zerocopy::IntoBytes;
use zerocopy::little_endian::U64;

fn assert_err_contains(err: &FileError, needle: &str) {
    let message = err.to_string();
    assert!(
        message.contains(needle),
        "expected error containing `{needle}`, got `{message}`"
    );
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

// Only used by the Linux-gated sparse tests.
#[cfg(target_os = "linux")]
async fn create_sparse_lsmt_env(
    dir: &TempDir,
    vsize: u64,
) -> (Arc<LocalFile>, Arc<LocalFile>, LSMTFile) {
    let data_path = dir.path().join("sparse-data.lsmt");
    let data_file = Arc::new(LocalFile::new(&data_path).expect("create sparse data file"));

    // With an index file: a sparse upper without one takes no lower layer.
    let index_path = dir.path().join("sparse-index.lsmt");
    let index_file = Arc::new(LocalFile::new(&index_path).expect("create sparse index file"));
    let lsmt = LSMTFile::create(data_file.clone(), Some(index_file.clone()), vsize, true)
        .await
        .expect("create sparse LSMTFile failed");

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

#[derive(Debug)]
struct ShortReadFile {
    data: Vec<u8>,
    trim: usize,
}

impl ShortReadFile {
    fn new(data: Vec<u8>, trim: usize) -> Self {
        Self { data, trim }
    }
}

#[async_trait]
impl VirtualFile for ShortReadFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let offset = offset as usize;
        if offset >= self.data.len() {
            return Ok(Bytes::new());
        }
        let end = self.data.len().min(offset + len);
        let mut out = self.data[offset..end].to_vec();
        if out.len() > self.trim {
            out.truncate(out.len() - self.trim);
        }
        Ok(Bytes::from(out))
    }

    async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
        bail!("write unsupported");
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.data.len() as u64)
    }
}

#[tokio::test]
async fn test_readonly_load_normalizes_legacy_zero_offsets() {
    let temp_dir = TempDir::new().unwrap();
    let base = create_sealed_layer(&temp_dir, "zero-base", 8192, &[(0, 0xAA)]).await;
    let top: Arc<dyn VirtualFile> =
        create_sealed_layer(&temp_dir, "zero-top", 8192, &[(0, 0xBB)]).await;
    let trailer = verify_ht(&top, true, top.size().await.unwrap())
        .await
        .unwrap();
    // Legacy lower zero offsets have no meaning, even when they look like a
    // physical address. Replace the sole data record with a legacy zero.
    let legacy_zero = SegmentMapping::new(0, 8, 12345, true, 0);
    top.write_at(
        trailer.index_offset.get(),
        DiskSegmentMapping::from_memory(&legacy_zero)
            .unwrap()
            .as_bytes(),
    )
    .await
    .unwrap();
    let disk_before = top
        .read_at(0, top.size().await.unwrap() as usize)
        .await
        .unwrap();
    for lower in [
        open_file_ro(top.clone()).await.unwrap(),
        open_files_ro(&[base as Arc<dyn VirtualFile>, top.clone()])
            .await
            .unwrap(),
    ] {
        let view = lower.index_view().unwrap();
        assert!(
            view.mappings()
                .iter()
                .filter(|m| m.zeroed)
                .all(|m| m.moffset == NO_PHYSICAL_OFFSET)
        );
        assert_eq!(lower.read_at(512, 1024).await.unwrap().as_ref(), &[0; 1024]);
    }
    assert_eq!(
        top.read_at(0, disk_before.len()).await.unwrap(),
        disk_before,
        "normalizing a lower index must not modify its file"
    );
}

#[tokio::test]
async fn test_readonly_open_rejects_index_outside_file() {
    let temp_dir = TempDir::new().unwrap();
    for (case, index_size) in [u64::MAX, (1 << 60) + 1, 1 << 42].into_iter().enumerate() {
        let layer: Arc<dyn VirtualFile> =
            create_sealed_layer(&temp_dir, &format!("bad-index-{case}"), 8192, &[(0, 0xAA)]).await;
        let trailer_offset = layer.size().await.unwrap() - HEADER_SIZE;
        let mut trailer = verify_ht(&layer, true, layer.size().await.unwrap())
            .await
            .unwrap();
        trailer.index_size = U64::new(index_size);
        layer
            .write_at(trailer_offset, trailer.as_bytes())
            .await
            .unwrap();

        for result in [
            open_file_ro(layer.clone()).await.map(|_| ()),
            open_files_ro(std::slice::from_ref(&layer))
                .await
                .map(|_| ()),
        ] {
            let err = chain(&result.expect_err("index outside the file must be rejected"));
            assert!(
                err.contains("index range exceeds file size")
                    || err.contains("index size overflow"),
                "{err}"
            );
        }
    }
}

// Sparse LSMT files are rejected where the filesystem does not guarantee
// that unwritten regions read back as holes; see
// `sys::sparse_extents_are_reliable`. Lift this together with that gate.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn test_stack_files_with_sparse_upper_and_sparse_lower() {
    let temp_dir = TempDir::new().unwrap();
    let vsize = 10 * 1024 * 1024;

    let (base_data, _, base_lsmt) = create_sparse_lsmt_env(&temp_dir, vsize).await;
    let base_content = vec![0xBB; 4096];
    base_lsmt.write_at(4096, &base_content).await.unwrap();
    base_lsmt.close_seal().await.unwrap();
    drop(base_lsmt);

    let base_ro = open_file_ro(base_data).await.unwrap();

    let upper_dir = TempDir::new().unwrap();
    let (upper_data, upper_index, upper_lsmt) = create_sparse_lsmt_env(&upper_dir, vsize).await;
    drop(upper_lsmt);

    let lsmt_stacked = LSMTFile::open(
        upper_data,
        Some(upper_index),
        base_ro.index_view.clone(),
        base_ro.layers.clone(),
    )
    .await
    .expect("stack sparse open failed");

    let read_base = lsmt_stacked.read_at(4096, 4096).await.unwrap();
    assert_eq!(read_base[0], 0xBB, "Should read from sparse base layer");

    let upper_content = vec![0xCC; 4096];
    lsmt_stacked.write_at(4096, &upper_content).await.unwrap();
    let read_overlay = lsmt_stacked.read_at(4096, 4096).await.unwrap();
    assert_eq!(read_overlay[0], 0xCC, "Should read from sparse upper layer");
    assert_eq!(lsmt_stacked.file_type(), LSMTFileType::SparseReadWrite);
}

// Sparse LSMT files are rejected where the filesystem does not guarantee
// that unwritten regions read back as holes; see
// `sys::sparse_extents_are_reliable`. Lift this together with that gate.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn test_stack_files_with_sparse_upper_and_multiple_sparse_lowers() {
    let base_dir = TempDir::new().unwrap();
    let mid_dir = TempDir::new().unwrap();
    let vsize = 10 * 1024 * 1024;

    let (base_data, _, base_lsmt) = create_sparse_lsmt_env(&base_dir, vsize).await;
    base_lsmt.write_at(0, &vec![0xAA; 4096]).await.unwrap();
    base_lsmt.write_at(12288, &vec![0xAB; 4096]).await.unwrap();
    base_lsmt.close_seal().await.unwrap();
    drop(base_lsmt);

    let (mid_data, _, mid_lsmt) = create_sparse_lsmt_env(&mid_dir, vsize).await;
    mid_lsmt.write_at(0, &vec![0xBB; 4096]).await.unwrap();
    mid_lsmt.write_at(4096, &vec![0xBC; 4096]).await.unwrap();
    mid_lsmt.close_seal().await.unwrap();
    drop(mid_lsmt);

    let lower_files: Vec<Arc<dyn VirtualFile>> = vec![
        base_data.clone() as Arc<dyn VirtualFile>,
        mid_data.clone() as Arc<dyn VirtualFile>,
    ];
    let lower = open_files_ro(&lower_files).await.unwrap();

    let upper_dir = TempDir::new().unwrap();
    let (_, _, upper_lsmt) = create_sparse_lsmt_env(&upper_dir, vsize).await;

    let stacked = stack_files_unchecked(upper_lsmt, &lower).await.unwrap();
    assert_eq!(stacked.file_type(), LSMTFileType::SparseReadWrite);

    let got0 = stacked.read_at(0, 4096).await.unwrap();
    assert_eq!(got0.as_ref(), vec![0xBB; 4096].as_slice());
    let got4k = stacked.read_at(4096, 4096).await.unwrap();
    assert_eq!(got4k.as_ref(), vec![0xBC; 4096].as_slice());
    let got12k = stacked.read_at(12288, 4096).await.unwrap();
    assert_eq!(got12k.as_ref(), vec![0xAB; 4096].as_slice());
}

#[tokio::test]
async fn test_open_files_ro_uses_topmost_nonzero_vsize() {
    let temp_dir = TempDir::new().unwrap();
    let base_data = Arc::new(LocalFile::new(temp_dir.path().join("base.data")).unwrap());
    let base_index = Arc::new(LocalFile::new(temp_dir.path().join("base.index")).unwrap());
    let base = LSMTFile::create(base_data.clone(), Some(base_index), 2 * 1024 * 1024, false)
        .await
        .unwrap();
    base.close_seal().await.unwrap();
    drop(base);

    let mid_data = Arc::new(LocalFile::new(temp_dir.path().join("mid.data")).unwrap());
    let mid_index = Arc::new(LocalFile::new(temp_dir.path().join("mid.index")).unwrap());
    let mid = LSMTFile::create(mid_data.clone(), Some(mid_index), 4 * 1024 * 1024, false)
        .await
        .unwrap();
    mid.close_seal().await.unwrap();
    drop(mid);

    let top_data = Arc::new(LocalFile::new(temp_dir.path().join("top.data")).unwrap());
    let top_index = Arc::new(LocalFile::new(temp_dir.path().join("top.index")).unwrap());
    let top = LSMTFile::create(top_data.clone(), Some(top_index), 0, false)
        .await
        .unwrap();
    top.close_seal().await.unwrap();
    drop(top);

    let lower = open_files_ro(&[base_data, mid_data, top_data])
        .await
        .unwrap();
    assert_eq!(lower.size().await.unwrap(), 4 * 1024 * 1024);
}

#[tokio::test]
async fn test_stack_files_check_order_detects_uuid_chain_mismatch() {
    let temp_dir = TempDir::new().unwrap();
    let vsize = 4 * 1024 * 1024;

    let base_uuid = Uuid::now_v7();
    let mid_uuid = Uuid::now_v7();
    let top_uuid = Uuid::now_v7();
    let wrong_parent = Uuid::now_v7();
    let base_data = Arc::new(LocalFile::new(temp_dir.path().join("chain.base.data")).unwrap());
    let base_index = Arc::new(LocalFile::new(temp_dir.path().join("chain.base.index")).unwrap());
    let mut base_args = LayerInfo::new(base_data.clone(), Some(base_index), vsize);
    base_args.uuid = base_uuid;
    let base = create_file_rw(base_args).await.unwrap();
    base.write_at(4096, &[0xA5; 4096]).await.unwrap();
    base.close_seal().await.unwrap();
    drop(base);

    let mid_data = Arc::new(LocalFile::new(temp_dir.path().join("chain.mid.data")).unwrap());
    let mid_index = Arc::new(LocalFile::new(temp_dir.path().join("chain.mid.index")).unwrap());
    let mut mid_args = LayerInfo::new(mid_data.clone(), Some(mid_index), vsize);
    mid_args.uuid = mid_uuid;
    mid_args.parent_uuid = Some(wrong_parent);
    let mid = create_file_rw(mid_args).await.unwrap();
    mid.write_at(4096, &[0xA5; 4096]).await.unwrap();
    mid.close_seal().await.unwrap();
    drop(mid);

    let top_data = Arc::new(LocalFile::new(temp_dir.path().join("chain.top.data")).unwrap());
    let top_index = Arc::new(LocalFile::new(temp_dir.path().join("chain.top.index")).unwrap());
    let mut top_args = LayerInfo::new(top_data.clone(), Some(top_index), vsize);
    top_args.uuid = top_uuid;
    top_args.parent_uuid = Some(mid_uuid);
    let top = create_file_rw(top_args).await.unwrap();
    top.write_at(4096, &[0xA5; 4096]).await.unwrap();
    top.close_seal().await.unwrap();
    drop(top);

    let base = base_data;
    let mid = mid_data;
    let top = top_data;
    let lower = open_files_ro(&[base, mid, top]).await.unwrap();

    // The write file names the newest lower layer, so only the lower chain is wrong.
    let upper = Upper::created_over(RwLayout::LogStructured, vsize, top_uuid).await;
    let upper = upper.open(vec![]).await.unwrap();

    let Err(err) = stack_files(upper, &lower).await else {
        panic!("check_order should reject UUID mismatch");
    };
    assert_eq!(
        err.to_string(),
        format!("parent uuid mismatch at layer 2: got {base_uuid}, expected {wrong_parent}")
    );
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

    // Create a raw file that serves as the base layer's data
    let raw_base_path = base_dir.path().join("base.raw");
    let raw_base_file = Arc::new(LocalFile::new(&raw_base_path).unwrap());
    raw_base_file.write_at(0, &data_a).await.unwrap();
    raw_base_file.write_at(8192, &data_b).await.unwrap();

    // Create a proper upper LSMT layer (in a separate dir to avoid name collision)
    let upper_dir = TempDir::new().unwrap();
    let (upper_data, upper_index, upper_lsmt) = create_lsmt_env(&upper_dir, vsize).await;
    drop(upper_lsmt);

    let stacked = LSMTFile::open(
        upper_data,
        Some(upper_index),
        Some(Arc::new(base_ro_index)),
        vec![raw_base_file],
    )
    .await
    .unwrap();

    // Reads go through the base (LSMTReadOnlyFile) layer
    assert_read_at_into_matches(&stacked, 0, 4096).await;
    assert_read_at_into_matches(&stacked, 8192, 512).await;
    assert_read_at_into_matches(&stacked, 0, 16384).await;
    // Hole
    assert_read_at_into_matches(&stacked, 4096, 4096).await;
}

async fn open_mapped_read_stacks(
    mapped_data_len: usize,
    trim: usize,
) -> (LSMTReadOnlyFile, LSMTFile) {
    let base_dir = TempDir::new().unwrap();
    let vsize = 64 * 1024u64;
    let (f_data, _f_index, lsmt) = create_lsmt_env(&base_dir, vsize).await;

    let data = vec![0xEE; 4096];
    lsmt.write_at(0, &data).await.unwrap();
    lsmt.close_seal().await.unwrap();
    drop(lsmt);

    let base_ro_index = Arc::new(load_base_index(f_data.clone()).await);
    let opened_readonly = open_files_ro(&[f_data.clone() as Arc<dyn VirtualFile>])
        .await
        .unwrap();
    let merged_ro_index = opened_readonly.index_view().unwrap();
    let mapping = base_ro_index
        .iter()
        .next()
        .expect("test layer should contain a mapped extent");
    let physical_offset = (mapping.moffset * ALIGNMENT) as usize;
    let mut layer_data = vec![0u8; physical_offset];
    layer_data.extend(mapped_pattern(mapped_data_len));
    let layer: Arc<dyn VirtualFile> = Arc::new(ShortReadFile::new(layer_data, trim));
    let readonly = LSMTReadOnlyFile::from_merged_layers(
        vec![layer.clone()],
        merged_ro_index,
        vsize,
        vec![Uuid::nil()],
        vec![None],
        vec![None],
        LSMTFileType::ReadOnly,
    );

    let upper_dir = TempDir::new().unwrap();
    let (upper_data, upper_index, upper_lsmt) = create_lsmt_env(&upper_dir, vsize).await;
    drop(upper_lsmt);

    let writable = LSMTFile::open(
        upper_data,
        Some(upper_index),
        Some(base_ro_index),
        vec![layer],
    )
    .await
    .unwrap();

    (readonly, writable)
}

fn mapped_pattern(len: usize) -> Vec<u8> {
    (0..len).map(|index| (index % 251) as u8).collect()
}

async fn assert_mapped_read_equals(file: &dyn VirtualFile, expected: &[u8]) {
    let data = file
        .read_at(0, expected.len())
        .await
        .expect("mapped read_at");
    assert_eq!(data.as_ref(), expected);

    let mut dst = vec![0u8; expected.len()];
    let n = file
        .read_at_into(0, &mut dst)
        .await
        .expect("mapped read_at_into");
    assert_eq!(n, expected.len());
    assert_eq!(dst, expected);
}

async fn assert_truncated_mapped_read_fails(file: &dyn VirtualFile) {
    let err = file.read_at(0, 4096).await.unwrap_err();
    assert_err_contains(&err, "unexpected EOF");

    let mut dst = vec![0u8; 4096];
    let err = file.read_at_into(0, &mut dst).await.unwrap_err();
    assert_err_contains(&err, "unexpected EOF");
}

#[tokio::test]
async fn test_lsmt_retries_short_mapped_reads() {
    let expected = mapped_pattern(4096);
    let (readonly, writable) = open_mapped_read_stacks(4096, 128).await;

    assert_mapped_read_equals(&readonly, &expected).await;
    assert_mapped_read_equals(&writable, &expected).await;
}

#[tokio::test]
async fn test_lsmt_rejects_truncated_mapped_reads() {
    let (readonly, writable) = open_mapped_read_stacks(4096 - 128, 0).await;

    assert_truncated_mapped_read_fails(&readonly).await;
    assert_truncated_mapped_read_fails(&writable).await;
}

#[tokio::test]
async fn test_readonly_read_coalesces_physically_contiguous_same_layer_segments() {
    struct CountingMemFile {
        data: Vec<u8>,
        read_calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl VirtualFile for CountingMemFile {
        async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
            let mut dst = vec![0u8; len];
            let n = self.read_at_into(offset, &mut dst).await?;
            dst.truncate(n);
            Ok(Bytes::from(dst))
        }

        async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
            self.read_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let start = offset as usize;
            let end = (start + dst.len()).min(self.data.len());
            let n = end.saturating_sub(start);
            dst[..n].copy_from_slice(&self.data[start..start + n]);
            Ok(n)
        }

        async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
            bail!("read-only")
        }

        async fn size(&self) -> Result<u64> {
            Ok(self.data.len() as u64)
        }
    }

    let mut backing = vec![0u8; 32 * 1024];
    for (idx, chunk) in backing.chunks_mut(4096).enumerate() {
        chunk.fill((idx as u8).wrapping_add(0x10));
    }
    let layer = Arc::new(CountingMemFile {
        data: backing.clone(),
        read_calls: std::sync::atomic::AtomicUsize::new(0),
    });

    // Four logically and physically contiguous 4 KiB segments on layer 0.
    let mappings = vec![
        SegmentMapping::new(0, 8, 8, false, 0),
        SegmentMapping::new(8, 8, 16, false, 0),
        SegmentMapping::new(16, 8, 24, false, 0),
        SegmentMapping::new(24, 8, 32, false, 0),
    ];
    let ro = LSMTReadOnlyFile::from_merged_layers(
        vec![layer.clone()],
        Arc::new(ReadOnlyIndex::new(mappings).unwrap()),
        16 * 1024,
        vec![Uuid::nil()],
        vec![None],
        vec![None],
        LSMTFileType::ReadOnly,
    );

    let mut out = vec![0u8; 16 * 1024];
    let n = ro.read_at_into(0, &mut out).await.unwrap();
    assert_eq!(n, 16 * 1024);
    assert_eq!(out, backing[4096..20480]);
    assert_eq!(
        layer.read_calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "physically contiguous same-layer segments should coalesce into a single read"
    );
}

#[tokio::test]
async fn test_readonly_read_executes_disjoint_segments_concurrently_with_holes_and_zeros() {
    struct BarrierMemFile {
        fill: u8,
        barrier: Arc<tokio::sync::Barrier>,
    }

    #[async_trait::async_trait]
    impl VirtualFile for BarrierMemFile {
        async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
            let mut dst = vec![0u8; len];
            let n = self.read_at_into(offset, &mut dst).await?;
            dst.truncate(n);
            Ok(Bytes::from(dst))
        }

        async fn read_at_into(&self, _offset: u64, dst: &mut [u8]) -> Result<usize> {
            // Sequential execution across layers would deadlock on this 2-party barrier.
            tokio::time::timeout(std::time::Duration::from_secs(2), self.barrier.wait())
                .await
                .map_err(|_| FileError::msg("timed out waiting for concurrent segment read"))?;
            dst.fill(self.fill);
            Ok(dst.len())
        }

        async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
            bail!("read-only")
        }

        async fn size(&self) -> Result<u64> {
            Ok(64 * 1024)
        }
    }

    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let layer0: Arc<dyn VirtualFile> = Arc::new(BarrierMemFile {
        fill: 0xAA,
        barrier: barrier.clone(),
    });
    let layer1: Arc<dyn VirtualFile> = Arc::new(BarrierMemFile {
        fill: 0xBB,
        barrier,
    });

    // Layout across 20 KiB:
    //   [0..4K)   layer 0 (0xAA)
    //   [4K..8K)  logical hole (0x00)
    //   [8K..12K) zeroed mapping (0x00)
    //   [12K..16K) layer 1 (0xBB)
    //   [16K..20K) trailing hole (0x00)
    let mappings = vec![
        SegmentMapping::new(0, 8, 0, false, 0),
        SegmentMapping::new(16, 8, NO_PHYSICAL_OFFSET, true, 0),
        SegmentMapping::new(24, 8, 8, false, 1),
    ];
    let ro = LSMTReadOnlyFile::from_merged_layers(
        vec![layer0, layer1],
        Arc::new(ReadOnlyIndex::new(mappings).unwrap()),
        20 * 1024,
        vec![Uuid::nil(), Uuid::nil()],
        vec![None, None],
        vec![None, None],
        LSMTFileType::ReadOnly,
    );

    let mut out = vec![0xFFu8; 20 * 1024];
    let n = ro.read_at_into(0, &mut out).await.unwrap();
    assert_eq!(n, 20 * 1024);
    assert_eq!(&out[0..4096], &[0xAA; 4096]);
    assert_eq!(&out[4096..8192], &[0x00; 4096]);
    assert_eq!(&out[8192..12288], &[0x00; 4096]);
    assert_eq!(&out[12288..16384], &[0xBB; 4096]);
    assert_eq!(&out[16384..20480], &[0x00; 4096]);
}

#[tokio::test]
async fn test_readonly_read_waits_for_all_inflight_segments_before_returning_error() {
    struct ErrorAndDelayedFile {
        fail: bool,
        failed: Arc<tokio::sync::Notify>,
        completed: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait::async_trait]
    impl VirtualFile for ErrorAndDelayedFile {
        async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
            let mut dst = vec![0u8; len];
            let n = self.read_at_into(offset, &mut dst).await?;
            dst.truncate(n);
            Ok(Bytes::from(dst))
        }

        async fn read_at_into(&self, _offset: u64, dst: &mut [u8]) -> Result<usize> {
            if self.fail {
                self.failed.notify_one();
                bail!("injected segment read error");
            }
            // Ends after the other read has failed, and not in the same poll.
            self.failed.notified().await;
            tokio::task::yield_now().await;
            dst.fill(0x5A);
            self.completed
                .store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(dst.len())
        }

        async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
            bail!("read-only")
        }

        async fn size(&self) -> Result<u64> {
            Ok(64 * 1024)
        }
    }

    let sibling_completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let failed = Arc::new(tokio::sync::Notify::new());
    let failing_layer: Arc<dyn VirtualFile> = Arc::new(ErrorAndDelayedFile {
        fail: true,
        failed: failed.clone(),
        completed: sibling_completed.clone(),
    });
    let delayed_layer: Arc<dyn VirtualFile> = Arc::new(ErrorAndDelayedFile {
        fail: false,
        failed,
        completed: sibling_completed.clone(),
    });

    let mappings = vec![
        SegmentMapping::new(0, 8, 0, false, 0),
        SegmentMapping::new(8, 8, 0, false, 1),
    ];
    let ro = LSMTReadOnlyFile::from_merged_layers(
        vec![failing_layer, delayed_layer],
        Arc::new(ReadOnlyIndex::new(mappings).unwrap()),
        8192,
        vec![Uuid::nil(), Uuid::nil()],
        vec![None, None],
        vec![None, None],
        LSMTFileType::ReadOnly,
    );

    let mut out = vec![0u8; 8192];
    let err = ro.read_at_into(0, &mut out).await.unwrap_err();
    assert!(
        err.to_string().contains("injected segment read error"),
        "unexpected error: {}",
        chain(&err)
    );
    assert!(
        sibling_completed.load(std::sync::atomic::Ordering::SeqCst),
        "sibling read must finish before read_at_into returns an error"
    );
}

#[tokio::test]
async fn test_readonly_read_caps_in_flight_segment_concurrency() {
    struct InflightTrackingFile {
        current: Arc<std::sync::atomic::AtomicUsize>,
        peak: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl VirtualFile for InflightTrackingFile {
        async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
            let mut dst = vec![0u8; len];
            let n = self.read_at_into(offset, &mut dst).await?;
            dst.truncate(n);
            Ok(Bytes::from(dst))
        }

        async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
            let active = self
                .current
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1;
            self.peak
                .fetch_max(active, std::sync::atomic::Ordering::SeqCst);
            // The reads that are started together are all counted before one ends.
            tokio::task::yield_now().await;
            dst.fill(((offset / 4096) & 0xff) as u8);
            self.current
                .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            Ok(dst.len())
        }

        async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
            bail!("read-only")
        }

        async fn size(&self) -> Result<u64> {
            Ok(4 * 1024 * 1024)
        }
    }

    let current = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let peak = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let layer: Arc<dyn VirtualFile> = Arc::new(InflightTrackingFile {
        current: current.clone(),
        peak: peak.clone(),
    });

    // 69 non-contiguous 4 KiB segments (8 full batches of 8 + 5 remainder)
    // using reversed physical offsets so they cannot coalesce.
    let seg_count = 69usize;
    let mappings: Vec<SegmentMapping> = (0..seg_count)
        .map(|i| {
            let logical_blk = (i * 8) as u64;
            let phys_blk = ((seg_count - i) * 16) as u64;
            SegmentMapping::new(logical_blk, 8, phys_blk, false, 0)
        })
        .collect();
    let total_bytes = seg_count * 4096;
    let ro = LSMTReadOnlyFile::from_merged_layers(
        vec![layer],
        Arc::new(ReadOnlyIndex::new(mappings).unwrap()),
        total_bytes as u64,
        vec![Uuid::nil()],
        vec![None],
        vec![None],
        LSMTFileType::ReadOnly,
    );

    let mut out = vec![0u8; total_bytes];
    let n = ro.read_at_into(0, &mut out).await.unwrap();
    assert_eq!(n, total_bytes);
    for i in 0..seg_count {
        let expected = (((seg_count - i) * 2) & 0xff) as u8;
        assert_eq!(&out[i * 4096..(i + 1) * 4096], &[expected; 4096]);
    }
    let observed_peak = peak.load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        observed_peak >= 2,
        "expected concurrent reads within a batch, peak={observed_peak}"
    );
    assert!(
        observed_peak <= 8,
        "in-flight segment reads exceeded cap: peak={observed_peak}"
    );
    assert_eq!(current.load(std::sync::atomic::Ordering::SeqCst), 0);
}
