// Ported from AgentENV storage/overlaybd/src/sys/release_space.rs L183-286 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use super::*;
use std::fs::File;
use std::os::fd::AsFd;
use std::os::unix::fs::{FileExt, MetadataExt};

/// A file of `len` bytes, fully written so every block is allocated.
fn written_file(len: usize) -> (tempfile::TempDir, File) {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let file = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(dir.path().join("release.bin"))
        .expect("create file");
    file.write_all_at(&vec![0xAB_u8; len], 0).expect("fill");
    file.sync_all().expect("sync");
    (dir, file)
}

#[test]
fn zero_length_is_a_noop() {
    let (_dir, file) = written_file(4096);
    release_space_hint(file.as_fd(), 0, 0).expect("zero length must succeed");
    assert_eq!(file.metadata().expect("stat").len(), 4096);
}

/// A range that runs past `u64::MAX` is refused instead of being clamped to
/// something well-formed. Both offsets below also sit within a block of
/// `u64::MAX`, where rounding the offset up to the next block boundary
/// overflows on its own — unchecked that panics in debug and wraps to 0 in
/// release, which would release from the start of the file.
#[test]
fn an_overflowing_range_is_refused() {
    let (_dir, file) = written_file(4096);
    for (offset, len) in [(u64::MAX, 1), (u64::MAX - 16, 4096)] {
        let err = release_space_hint(file.as_fd(), offset, len)
            .expect_err("a range past u64::MAX must be refused");
        assert!(
            !err.is_unsupported(),
            "expected an errno, got {err} for offset={offset} len={len}"
        );
    }
    assert_eq!(
        file.metadata().expect("stat").len(),
        4096,
        "a refused call must not touch the file"
    );
}

/// A range too small to cover a whole block releases nothing and still
/// succeeds — that is the point of the "hint" in the name. Contents are
/// deliberately not asserted: Linux zeroes such a range as a side effect of
/// `fallocate` while macOS leaves it untouched, and this interface promises
/// neither.
#[test]
fn sub_block_range_succeeds_without_changing_file_size() {
    let (_dir, file) = written_file(4096);
    release_space_hint(file.as_fd(), 13, 499).expect("sub-block range must succeed");
    assert_eq!(
        file.metadata().expect("stat").len(),
        4096,
        "logical size must be preserved"
    );
}

/// The whole point: an aligned range covering entire blocks actually returns
/// storage, while the file keeps its logical size.
#[test]
fn aligned_whole_file_range_releases_storage() {
    let len = 64 * 1024;
    let (_dir, file) = written_file(len);
    let blocks_before = file.metadata().expect("stat").blocks();
    assert!(blocks_before > 0, "a fully written file must have blocks");

    release_space_hint(file.as_fd(), 0, len as u64).expect("aligned range must succeed");
    file.sync_all().expect("sync");

    let meta = file.metadata().expect("stat");
    assert_eq!(meta.len(), len as u64, "logical size must be preserved");
    assert!(
        meta.blocks() < blocks_before,
        "storage should be released: {} -> {} blocks",
        blocks_before,
        meta.blocks()
    );
}

/// Releasing an interior range leaves the surrounding data alone.
#[test]
fn aligned_interior_range_keeps_surrounding_data() {
    let len = 16 * 1024;
    let (_dir, file) = written_file(len);

    release_space_hint(file.as_fd(), 4096, 4096).expect("interior range must succeed");

    let mut head = [0u8; 16];
    file.read_exact_at(&mut head, 0).expect("read head");
    assert_eq!(head, [0xAB; 16], "data before the range must survive");

    let mut tail = [0u8; 16];
    file.read_exact_at(&mut tail, 8192).expect("read tail");
    assert_eq!(tail, [0xAB; 16], "data after the range must survive");
}
