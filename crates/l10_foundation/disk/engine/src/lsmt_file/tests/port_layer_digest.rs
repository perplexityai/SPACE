//! Tests of `meta_sha256`.

use super::port_readonly::write_layer;
use super::port_readwrite_open::{MIB, Upper, assert_message, refused};
use super::port_readwrite_write::{LAYOUTS, pattern};
use super::sealed::{open_file_ro};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::Result;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{meta_sha256};
use async_trait::async_trait;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tempfile::TempDir;
use uuid::Uuid;

const BLOCK: usize = 4096;
/// Where the trailer block holds the index offset: after 8 and 16 bytes of magic, and a
/// size and flags of 4 bytes each.
const INDEX_OFFSET_AT: usize = 32;

/// The digest, from the bytes of the whole file and the place of its index.
fn expected(bytes: &[u8], index_offset: usize) -> String {
    let mut hasher = Sha256::new();
    hasher.update(&bytes[..BLOCK]);
    hasher.update(&bytes[index_offset..]);
    hex::encode(hasher.finalize())
}

/// A sealed layer of two blocks of data, so that its index is at the fourth block of the
/// file, and the bytes of its file.
async fn layer(dir: &TempDir) -> (Arc<dyn VirtualFile>, Vec<u8>) {
    let writes = [(0, 1), (8192, 2)];
    let file = write_layer(dir, "layer", MIB, &writes, Uuid::from_u128(1), None);
    let bytes = whole(file.as_ref()).await;
    (file, bytes)
}

const INDEX_AT: usize = 3 * BLOCK;

async fn whole(file: &dyn VirtualFile) -> Vec<u8> {
    let size = usize::try_from(file.size().await.unwrap()).unwrap();
    file.read_at(0, size).await.unwrap().to_vec()
}

async fn file_of(dir: &TempDir, name: &str, bytes: &[u8]) -> Arc<dyn VirtualFile> {
    let file = Arc::new(LocalFile::new(dir.path().join(name)).unwrap());
    file.write_at(0, bytes).await.unwrap();
    file
}

#[tokio::test]
async fn meta_sha256_is_the_digest_of_the_header_and_of_all_from_the_index_on() {
    let dir = TempDir::new().unwrap();
    let (file, bytes) = layer(&dir).await;

    let got = meta_sha256(&file).await.unwrap();

    assert_eq!(got, expected(&bytes, INDEX_AT));
    assert_eq!(got.len(), 64);
    assert!(got.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f')));
}

#[tokio::test]
async fn meta_sha256_changes_with_the_metadata_and_not_with_the_data() {
    let dir = TempDir::new().unwrap();
    let (file, bytes) = layer(&dir).await;
    let first = meta_sha256(&file).await.unwrap();

    let mut data = bytes.clone();
    data[BLOCK..INDEX_AT].fill(9);
    let same = file_of(&dir, "data", &data).await;
    assert_eq!(meta_sha256(&same).await.unwrap(), first);

    // The last byte of the header block, the first of the index and the last of the file.
    for (name, at) in [
        ("header", BLOCK - 1),
        ("index", INDEX_AT),
        ("end", bytes.len() - 1),
    ] {
        let mut changed = bytes.clone();
        changed[at] ^= 1;
        let other = file_of(&dir, name, &changed).await;
        assert_ne!(meta_sha256(&other).await.unwrap(), first, "{name}");
    }
}

#[tokio::test]
async fn meta_sha256_of_a_layer_that_close_seal_made_is_that_of_its_file() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        file.write_at(0, &pattern(BLOCK, 1)).await.unwrap();
        file.close_seal().await.unwrap();
        let sealed: Arc<dyn VirtualFile> = upper.data.clone();
        let bytes = whole(sealed.as_ref()).await;
        let opened = open_file_ro(sealed.clone()).await.unwrap();
        assert_eq!(opened.get_lower_files().len(), 1);
        let trailer = &bytes[bytes.len() - BLOCK..];
        let at = u64::from_le_bytes(trailer[INDEX_OFFSET_AT..][..8].try_into().unwrap());

        assert_eq!(
            meta_sha256(&sealed).await.unwrap(),
            expected(&bytes, usize::try_from(at).unwrap()),
            "{layout:?}"
        );
    }
}

#[tokio::test]
async fn meta_sha256_takes_metadata_of_more_than_one_read() {
    let dir = TempDir::new().unwrap();
    let (_, bytes) = layer(&dir).await;
    // Bytes before the trailer block are padding of the index.
    let (body, trailer) = bytes.split_at(bytes.len() - BLOCK);
    let mut long = body.to_vec();
    long.extend(pattern(3 * (1 << 20), 5));
    long.extend_from_slice(trailer);
    let file = file_of(&dir, "long", &long).await;

    assert_eq!(meta_sha256(&file).await.unwrap(), expected(&long, INDEX_AT));
}

#[tokio::test]
async fn meta_sha256_refuses_a_file_that_is_not_sealed() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, MIB).await;
        let file = upper.open(vec![]).await.unwrap();
        file.write_at(0, &pattern(BLOCK, 1)).await.unwrap();
        file.write_at(4096, &pattern(BLOCK, 2)).await.unwrap();
        let unsealed: Arc<dyn VirtualFile> = upper.data.clone();

        assert_message(
            &refused(meta_sha256(&unsealed).await),
            "trailer magic, trailer type, file type or sealedness doesn't match",
        );
    }
}

#[tokio::test]
async fn meta_sha256_refuses_a_file_that_is_no_layer() {
    let dir = TempDir::new().unwrap();
    let (_, bytes) = layer(&dir).await;

    let small = file_of(&dir, "small", &bytes[..2 * BLOCK - 1]).await;
    assert_message(
        &refused(meta_sha256(&small).await),
        "meta_sha256: a file of 8191 bytes is too small for a sealed layer",
    );

    let mut no_header = bytes.clone();
    no_header[0] ^= 1;
    let no_header = file_of(&dir, "no-header", &no_header).await;
    assert_message(
        &refused(meta_sha256(&no_header).await),
        "meta_sha256: the first block is not a header",
    );

    let trailer_at = bytes.len() - BLOCK;
    let writes = [(0, 1), (8192, 2)];
    let other = write_layer(&dir, "other", MIB, &writes, Uuid::from_u128(2), None);
    let mut mixed = bytes.clone();
    mixed[trailer_at..].copy_from_slice(&whole(other.as_ref()).await[trailer_at..]);
    let mixed = file_of(&dir, "mixed", &mixed).await;
    assert_message(
        &refused(meta_sha256(&mixed).await),
        "the trailer has another id than the header",
    );
    for (name, offset) in [("in-header", BLOCK - 1), ("in-trailer", trailer_at + 1)] {
        let mut wrong = bytes.clone();
        wrong[trailer_at + INDEX_OFFSET_AT..][..8].copy_from_slice(&(offset as u64).to_le_bytes());
        let file = file_of(&dir, name, &wrong).await;
        assert_message(
            &refused(meta_sha256(&file).await),
            &format!(
                "meta_sha256: the index offset {offset} is outside a file of {} bytes",
                bytes.len()
            ),
        );
    }
}

/// Gives one byte less than asked for by a read at `at`.
struct Short {
    inner: Arc<dyn VirtualFile>,
    at: u64,
}

#[async_trait]
impl VirtualFile for Short {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let len = if offset == self.at { len - 1 } else { len };
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }
}

#[tokio::test]
async fn meta_sha256_refuses_a_short_read() {
    let dir = TempDir::new().unwrap();
    let (inner, bytes) = layer(&dir).await;
    let tail = bytes.len() - INDEX_AT;

    for (at, message) in [
        (
            0,
            "meta_sha256: a read at 0 gave 4095 of 4096 bytes".to_string(),
        ),
        (
            INDEX_AT as u64,
            format!(
                "meta_sha256: a read at {INDEX_AT} gave {} of {tail} bytes",
                tail - 1
            ),
        ),
    ] {
        let file: Arc<dyn VirtualFile> = Arc::new(Short {
            inner: inner.clone(),
            at,
        });
        assert_message(&refused(meta_sha256(&file).await), &message);
    }
}
