// Ported from AgentENV storage/overlaybd/src/backend/local.rs L873-1089 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use super::*;
use crate::lsmt_file::aligned_buffer::AlignedBuffer;
use crate::lsmt_file::tests::probe::direct_io_is_refused;
use pplx_space_test_env::disk_tempdir;
use tempfile::{NamedTempFile, TempDir};

/// Open a fresh O_DIRECT file at `path` (truncated).
fn open_direct_io_file(path: impl AsRef<std::path::Path>) -> LocalFile {
    LocalFile::builder()
        .direct_io(true)
        .truncate(true)
        .open(path)
        .expect("open direct-io file")
}

#[tokio::test]
async fn test_local_file_write_at_preserves_offset_semantics() {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("offset.bin");
    let file = LocalFile::new(&path).expect("create local file");

    file.write_at(4096, &[0x22; 512])
        .await
        .expect("write high offset");
    file.write_at(0, &[0x11; 512])
        .await
        .expect("write low offset");
    file.sync().await.expect("sync local file");

    let head = file.read_at(0, 512).await.expect("read head");
    assert_eq!(head.as_ref(), &[0x11; 512]);

    let tail = file.read_at(4096, 512).await.expect("read tail");
    assert_eq!(tail.as_ref(), &[0x22; 512]);

    let meta = std::fs::metadata(&path).expect("stat written file");
    assert!(
        meta.len() >= 4096 + 512,
        "file size should include the higher-offset write"
    );
}

#[tokio::test]
async fn test_local_file_small_buffered_write_at() {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("small-write-at.bin");
    let file = LocalFile::new(&path).expect("create local file");

    let payload = vec![0x5A; BUFFERED_PWRITE_FAST_PATH_MAX];
    let written = file
        .write_at(128, &payload)
        .await
        .expect("small buffered write_at");
    assert_eq!(written, payload.len());

    let got = file.read_at(128, payload.len()).await.expect("read back");
    assert_eq!(got.as_ref(), payload.as_slice());
}

#[tokio::test]
async fn test_local_file_small_buffered_write_bytes_at() {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("small-write-bytes-at.bin");
    let file = LocalFile::new(&path).expect("create local file");

    let payload = Bytes::from(vec![0x6B; 257]);
    let written = file
        .write_bytes_at(64, payload.clone())
        .await
        .expect("small buffered write_bytes_at");
    assert_eq!(written, payload.len());

    let got = file.read_at(64, payload.len()).await.expect("read back");
    assert_eq!(got.as_ref(), payload.as_ref());
}

#[tokio::test]
async fn test_local_file_large_buffered_write_at() {
    let temp = TempDir::new().expect("tempdir");
    let path = temp.path().join("large-write-at.bin");
    let file = LocalFile::new(&path).expect("create local file");

    let payload = vec![0x7C; BUFFERED_PWRITE_FAST_PATH_MAX + 1];
    let written = file
        .write_at(0, &payload)
        .await
        .expect("large buffered write_at");
    assert_eq!(written, payload.len());

    let got = file.read_at(0, payload.len()).await.expect("read back");
    assert_eq!(got.as_ref(), payload.as_slice());
}

/// A 512-byte-aligned buffer pointer takes the fast path (no copy inside
/// `write_direct_at`).  We verify the data round-trips correctly.
#[tokio::test]
async fn test_write_direct_at_aligned_ptr_fast_path() {
    let temp = disk_tempdir().expect("tempdir");
    if direct_io_is_refused("test_write_direct_at_aligned_ptr_fast_path", temp.path()) {
        return;
    }
    let path = temp.path().join("aligned.bin");
    let file = open_direct_io_file(&path);

    // AlignedBuffer guarantees a 512-byte-aligned pointer — fast path.
    let mut wbuf = AlignedBuffer::new(512, DIRECT_IO_ALIGNMENT).expect("alloc");
    wbuf.as_mut().fill(0xAB);
    file.write_at(0, wbuf.as_ref())
        .await
        .expect("aligned write");

    let got = file.read_at(0, 512).await.expect("read back");
    assert_eq!(got.as_ref(), &[0xAB_u8; 512]);
}

/// An unaligned buffer pointer triggers the bounce-buffer copy path inside
/// `write_at_sync`.  `write_at` copies the bytes into an aligned buffer first,
/// so the buffer goes in through `write_bytes_at`, which hands it on as it
/// is.  We synthesise a guaranteed-unaligned pointer by
/// allocating a 513-byte `AlignedBuffer` (512-aligned base) and using
/// `into_sub_range(1..513)` — the resulting slice starts at base+1, which
/// is never a multiple of 512.
#[tokio::test]
async fn test_write_direct_at_unaligned_ptr_bounce() {
    let temp = disk_tempdir().expect("tempdir");
    if direct_io_is_refused("test_write_direct_at_unaligned_ptr_bounce", temp.path()) {
        return;
    }
    let path = temp.path().join("bounce.bin");
    let file = open_direct_io_file(&path);

    // Allocate 513 bytes with 512-byte alignment.  The base pointer is
    // aligned, but sub_range(1..513) shifts it by one byte — guaranteed unaligned.
    let mut wbuf = AlignedBuffer::new(513, DIRECT_IO_ALIGNMENT).expect("alloc 513-byte buffer");
    wbuf.as_mut().fill(0xCD);
    let unaligned = wbuf.into_sub_range(1..513).expect("sub-range");
    assert_ne!(
        unaligned.as_ref().as_ptr() as usize % DIRECT_IO_ALIGNMENT,
        0,
        "pointer must be unaligned for this test to be meaningful"
    );

    file.write_bytes_at(0, Bytes::from_owner(unaligned))
        .await
        .expect("unaligned-ptr write via bounce buffer");

    let got = file.read_at(0, 512).await.expect("read back");
    assert_eq!(got.as_ref(), &[0xCD_u8; 512]);
}

/// `write_at` on a direct-IO file must reject an offset that is not a
/// multiple of 512.
#[tokio::test]
async fn test_write_direct_at_unaligned_offset_rejected() {
    let temp = disk_tempdir().expect("tempdir");
    if direct_io_is_refused(
        "test_write_direct_at_unaligned_offset_rejected",
        temp.path(),
    ) {
        return;
    }
    let path = temp.path().join("bad_offset.bin");
    let file = open_direct_io_file(&path);

    let err = file
        .write_at(1, &[0u8; 512])
        .await
        .expect_err("unaligned offset must be rejected");
    let msg = format!("{err}");
    assert!(
        msg.contains("not aligned"),
        "error should mention alignment, got: {msg}"
    );
}

/// `write_at` on a direct-IO file must reject a buffer whose length is not
/// a multiple of 512.
#[tokio::test]
async fn test_write_direct_at_unaligned_len_rejected() {
    let temp = disk_tempdir().expect("tempdir");
    if direct_io_is_refused("test_write_direct_at_unaligned_len_rejected", temp.path()) {
        return;
    }
    let path = temp.path().join("bad_len.bin");
    let file = open_direct_io_file(&path);

    let err = file
        .write_at(0, &[0u8; 100])
        .await
        .expect_err("unaligned length must be rejected");
    let msg = format!("{err}");
    assert!(
        msg.contains("not aligned"),
        "error should mention alignment, got: {msg}"
    );
}

/// `write_bytes_at` on a direct-IO file dispatches through the same
/// `write_direct_at` path and must round-trip correctly.
#[tokio::test]
async fn test_write_bytes_at_direct_io() {
    let temp = disk_tempdir().expect("tempdir");
    if direct_io_is_refused("test_write_bytes_at_direct_io", temp.path()) {
        return;
    }
    let path = temp.path().join("bytes_at.bin");
    let file = open_direct_io_file(&path);

    let data = bytes::Bytes::from(vec![0xBB_u8; 512]);
    file.write_bytes_at(0, data).await.expect("write_bytes_at");

    let got = file.read_at(0, 512).await.expect("read back");
    assert_eq!(got.as_ref(), &[0xBB_u8; 512]);
}

#[tokio::test]
async fn test_local_file_read_empty() {
    let tmp = NamedTempFile::new().expect("create temp");
    let path = tmp.path().to_path_buf();
    drop(tmp);

    let file = LocalFile::new(&path).unwrap();
    let data = file.read_at(0, 100).await.unwrap();
    assert_eq!(data.len(), 0);
}

#[tokio::test]
async fn test_local_file_sync() {
    let tmp = NamedTempFile::new().expect("create temp");
    let path = tmp.path().to_path_buf();
    drop(tmp);

    let file = LocalFile::new(&path).unwrap();
    file.write_at(0, &[0xAA; 512]).await.unwrap();
    file.sync().await.unwrap();

    let data = file.read_at(0, 512).await.unwrap();
    assert_eq!(data.as_ref(), &[0xAA; 512]);
}

/// The cut to length 0 comes after the setup of direct I/O only where the caller asks for
/// `truncate` and for `direct_io`: this test gives the decision each of its four rows.
#[test]
fn the_truncate_comes_after_the_direct_io_setup_only_with_direct_io() {
    let after_setup = truncate_after_direct_io_setup;
    assert!(!after_setup(false, false), "no truncate, buffered");
    assert!(!after_setup(false, true), "no truncate, direct I/O");
    assert!(!after_setup(true, false), "truncate, buffered");
    assert!(after_setup(true, true), "truncate, direct I/O");
}

#[test]
fn a_refused_reservation_is_not_reserved_and_a_full_disk_still_fails() {
    let refused = |errno| super::reserved(Err(crate::lsmt_file::sys::SysError::Errno(errno)));
    assert!(matches!(refused(nix::errno::Errno::EPERM), Ok(false)));
    let full = refused(nix::errno::Errno::ENOSPC);
    assert!(matches!(
        full,
        Err(crate::lsmt_file::sys::SysError::Errno(
            nix::errno::Errno::ENOSPC
        ))
    ));
}
