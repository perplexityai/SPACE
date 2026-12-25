// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L32-39 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L231-272 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L570-583 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L597-615 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L673-681 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L1193-1205 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L1336-1360 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/tests.rs L1526-1538 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! Upstream tests of the read-write file that call only what is in this crate, with the
//! helpers of the source that they call. The four tests are of `create` and `open`.

use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{FileError, Result};
use crate::lsmt_file::helper::*;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::readwrite::LSMTFile;
use crate::lsmt_file::stack::{create_file_rw, open_file_rw};
use crate::lsmt_file::types::*;
use crate::lsmt_index::format::HeaderTrailer;
use crate::lsmt_index::index::ReadOnlyIndex;
use std::sync::Arc;
use tempfile::TempDir;
use uuid::Uuid;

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

async fn open_hybrid_lsmt_env(
    data_file: Arc<LocalFile>,
    index_file: Arc<LocalFile>,
    lower_index: Option<Arc<ReadOnlyIndex>>,
    lower_layers: Vec<Arc<dyn VirtualFile>>,
) -> Result<LSMTFile> {
    LSMTFile::open(data_file, Some(index_file), lower_index, lower_layers).await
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
