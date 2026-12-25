//! Tests of `AppendDigestTracker` of `types.rs`, which keeps the SHA-256 of the bytes that are
//! appended to a data file. The source has no test that calls only it. The tests read the
//! digest with `AppendDigestTracker::digest`, a function that only the tests have. The expected
//! digests are from `sha256sum` of the same bytes.

use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{FileError, FileErrorKind, Result};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::types::AppendDigestTracker;
use std::error::Error;
use std::fmt::Write;
use std::fs;
use std::sync::Arc;
use tempfile::TempDir;

/// SHA-256 of 4096 zero bytes.
const DIGEST_OF_A_ZERO_BLOCK: &str =
    "ad7facb2586fc6e966c004d7d1d16b024f5805ff7cb47c7a85dabd8b48892ca7";
/// SHA-256 of `header_block()`.
const DIGEST_OF_THE_HEADER: &str =
    "d67c656e01756650d77717b0839985a056ec28ffe174601d690fc407a2ceffca";
/// SHA-256 of `header_block()` and `first_piece()`.
const DIGEST_WITH_THE_FIRST_PIECE: &str =
    "9c6df3230cbc3cf6ea652242463cfa839f4a094f941c1f84474de441f921de1e";
/// SHA-256 of `header_block()`, `first_piece()` and `second_piece()`.
const DIGEST_WITH_THE_TWO_PIECES: &str =
    "864a0f2424015de0d6d3b12b84dab2631bc6f17041ce7f91b36a691c6675028b";

/// 4096 bytes: byte `i` is `i % 251`.
fn header_block() -> Vec<u8> {
    (0..4096_u32)
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect()
}

/// 512 bytes: byte `i` is `(7 * i + 3) % 256`.
fn first_piece() -> Vec<u8> {
    (0..512_u32)
        .map(|i| u8::try_from((7 * i + 3) % 256).unwrap())
        .collect()
}

/// 1024 bytes: byte `i` is `(13 * i + 5) % 256`.
fn second_piece() -> Vec<u8> {
    (0..1024_u32)
        .map(|i| u8::try_from((13 * i + 5) % 256).unwrap())
        .collect()
}

/// The digest of the bytes that the tracker has taken, as 64 hexadecimal digits. The tracker
/// stays as it is.
fn digest_of(tracker: &AppendDigestTracker) -> String {
    let mut text = String::new();
    for byte in tracker.digest() {
        write!(text, "{byte:02x}").unwrap();
    }
    text
}

/// A tracker that starts from a file with these bytes.
async fn tracker_of(bytes: &[u8]) -> Result<AppendDigestTracker> {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("upper.data");
    fs::write(&path, bytes).unwrap();
    let file: Arc<dyn VirtualFile> = Arc::new(LocalFile::open_ro(&path).unwrap());
    AppendDigestTracker::from_header(&file).await
}

fn assert_message(err: &FileError, text: &str) {
    assert_eq!(err.to_string(), text);
    assert_eq!(err.kind(), FileErrorKind::Other);
    assert!(err.source().is_none());
}

/// A new tracker has taken the first 4096 bytes of the file and no more, and the next offset
/// is 4096.
#[tokio::test]
async fn from_header_hashes_the_header_block_with_sha_256() {
    let tracker = tracker_of(&[0_u8; 4096]).await.unwrap();
    assert_eq!(digest_of(&tracker), DIGEST_OF_A_ZERO_BLOCK);
    assert_eq!(tracker.offset, 4096);

    let mut bytes = header_block();
    bytes.extend_from_slice(&first_piece());
    let tracker = tracker_of(&bytes).await.unwrap();
    assert_eq!(digest_of(&tracker), DIGEST_OF_THE_HEADER);
    assert_eq!(tracker.offset, 4096);
}

#[tokio::test]
async fn from_header_refuses_a_file_of_less_than_one_block() {
    let Err(err) = tracker_of(&[0_u8; 4095]).await else {
        panic!("a file of 4095 bytes gave a tracker");
    };
    assert_message(
        &err,
        "short read while initializing append digest tracker: expected 4096, got 4095",
    );
}

/// Each piece that is given at the next offset goes into the digest, and the next offset
/// moves by its length. The digest is that of the file as far as it is written.
#[tokio::test]
async fn absorb_adds_the_bytes_in_the_order_of_the_file() {
    let mut tracker = tracker_of(&header_block()).await.unwrap();
    tracker.absorb(4096, &first_piece()).unwrap();
    assert_eq!(digest_of(&tracker), DIGEST_WITH_THE_FIRST_PIECE);
    assert_eq!(tracker.offset, 4096 + 512);

    tracker.absorb(4096 + 512, &second_piece()).unwrap();
    assert_eq!(digest_of(&tracker), DIGEST_WITH_THE_TWO_PIECES);
    assert_eq!(tracker.offset, 4096 + 512 + 1024);
}

/// A piece without bytes changes nothing, at any offset.
#[tokio::test]
async fn absorb_takes_an_empty_piece_at_any_offset() {
    let mut tracker = tracker_of(&header_block()).await.unwrap();
    for offset in [0, 4096, 5000, u64::MAX] {
        tracker.absorb(offset, &[]).unwrap();
        assert_eq!(digest_of(&tracker), DIGEST_OF_THE_HEADER);
        assert_eq!(tracker.offset, 4096);
    }
}

/// A piece at another offset than the next one is refused, and the tracker stays as it was:
/// the piece at the next offset then gives the digest of the file.
#[tokio::test]
async fn absorb_refuses_a_piece_that_is_not_at_the_next_offset() {
    let mut tracker = tracker_of(&header_block()).await.unwrap();
    for (offset, text) in [
        (
            4097,
            "append digest tracker saw out-of-order write at 4097, expected 4096",
        ),
        (
            4095,
            "append digest tracker saw out-of-order write at 4095, expected 4096",
        ),
        (
            0,
            "append digest tracker saw out-of-order write at 0, expected 4096",
        ),
    ] {
        let err = tracker.absorb(offset, &second_piece()).unwrap_err();
        assert_message(&err, text);
        assert_eq!(digest_of(&tracker), DIGEST_OF_THE_HEADER);
        assert_eq!(tracker.offset, 4096);
    }
    tracker.absorb(4096, &first_piece()).unwrap();
    assert_eq!(digest_of(&tracker), DIGEST_WITH_THE_FIRST_PIECE);
}

/// A next offset past `u64::MAX` is refused, and the offset stays.
#[tokio::test]
async fn absorb_refuses_a_next_offset_past_the_largest_offset() {
    let mut tracker = tracker_of(&header_block()).await.unwrap();
    tracker.offset = u64::MAX - 1;
    tracker.absorb(u64::MAX - 1, &[1]).unwrap();
    assert_eq!(tracker.offset, u64::MAX);

    let err = tracker.absorb(u64::MAX, &[1]).unwrap_err();
    assert_message(&err, "append digest size overflow");
    assert_eq!(tracker.offset, u64::MAX);
}
