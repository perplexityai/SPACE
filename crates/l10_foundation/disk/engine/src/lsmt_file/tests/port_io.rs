//! Tests of the `VirtualFile` defaults, of the direct strategies and of `read_exact`. The
//! source has no test in these files.

use crate::lsmt_file::error::{FileError, FileErrorKind, Result};
use crate::lsmt_file::io::vfile_io::{DirectRead, DirectWrite, FileReader, FileWriter, read_exact};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use async_trait::async_trait;
use bytes::Bytes;
use std::error::Error;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

const DIGITS: &[u8] = b"0123456789";

/// A file that has only the three required methods, so every other call is a default.
struct TestFile {
    data: Bytes,
    /// The most bytes that one `read_at` gives; `None` gives all the bytes from the offset on,
    /// also more than the caller asked for.
    chunk: Option<usize>,
    reads: AtomicUsize,
    writes: Mutex<Vec<(u64, Vec<u8>)>>,
}

impl TestFile {
    fn new(chunk: Option<usize>) -> Self {
        Self {
            data: Bytes::from_static(DIGITS),
            chunk,
            reads: AtomicUsize::new(0),
            writes: Mutex::new(Vec::new()),
        }
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::Relaxed)
    }

    fn writes(&self) -> Vec<(u64, Vec<u8>)> {
        self.writes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

#[async_trait]
impl VirtualFile for TestFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let start = usize::try_from(offset)
            .unwrap_or(usize::MAX)
            .min(self.data.len());
        let left = self.data.len() - start;
        let n = self.chunk.map_or(left, |chunk| len.min(chunk).min(left));
        Ok(self.data.slice(start..start + n))
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.writes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((offset, data.to_vec()));
        Ok(data.len())
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.data.len() as u64)
    }
}

fn assert_refused(err: &FileError, text: &str) {
    assert_eq!(err.to_string(), text);
    assert_eq!(err.kind(), FileErrorKind::Other);
    assert!(err.source().is_none());
}

fn assert_send<T: Send>(value: T) -> T {
    value
}

#[tokio::test]
async fn read_at_into_copies_what_read_at_gives() {
    let file = TestFile::new(Some(4));
    let mut dst = [0xEE_u8; 8];
    assert_eq!(file.read_at_into(2, &mut dst).await.unwrap(), 4);
    assert_eq!(&dst[..4], b"2345");
    assert_eq!(&dst[4..], [0xEE_u8; 4]);
    assert_eq!(file.reads(), 1);
}

#[tokio::test]
async fn read_at_into_keeps_to_the_buffer_when_read_at_gives_more() {
    let file = TestFile::new(None);
    let mut dst = [0_u8; 4];
    assert_eq!(file.read_at_into(1, &mut dst).await.unwrap(), 4);
    assert_eq!(&dst, b"1234");
}

#[tokio::test]
async fn read_at_into_of_an_empty_buffer_does_not_read() {
    let file = TestFile::new(Some(4));
    assert_eq!(file.read_at_into(2, &mut []).await.unwrap(), 0);
    assert_eq!(file.reads(), 0);
}

#[tokio::test]
async fn write_bytes_at_passes_the_bytes_to_write_at() {
    let file = TestFile::new(Some(4));
    let written = file.write_bytes_at(7, Bytes::from_static(b"abc")).await;
    assert_eq!(written.unwrap(), 3);
    assert_eq!(file.writes(), [(7, b"abc".to_vec())]);
}

#[tokio::test]
async fn the_defaults_of_a_file_without_these_abilities() {
    let file: Arc<dyn VirtualFile> = Arc::new(TestFile::new(Some(4)));
    assert_eq!(file.size().await.unwrap(), 10);
    assert!(file.as_any().is_none());
    assert!(!file.preallocate(0, 4096).await.unwrap());
    assert!(!file.start_writeback(0, 4096).await.unwrap());
    file.evict_range(0, 4096).await.unwrap();
    file.evict_all().await.unwrap();
    assert!(file.into_blocking_read().is_none());
}

#[tokio::test]
async fn the_defaults_that_refuse_name_the_call() {
    let file = TestFile::new(Some(4));
    assert_refused(
        &file.truncate(0).await.unwrap_err(),
        "truncate is not supported",
    );
    assert_refused(&file.sync().await.unwrap_err(), "sync is not supported");
    assert_refused(
        &file.seek_data(0).await.unwrap_err(),
        "seek_data is not supported",
    );
    assert_refused(
        &file.seek_hole(0).await.unwrap_err(),
        "seek_hole is not supported",
    );
    assert_refused(
        &file.discard(0, 4096).await.unwrap_err(),
        "discard is not supported",
    );
    assert_refused(
        &file.fgetxattr("user.a").await.unwrap_err(),
        "fgetxattr is not supported",
    );
    assert_refused(
        &file.flistxattr().await.unwrap_err(),
        "flistxattr is not supported",
    );
    assert_refused(
        &file.fsetxattr("user.a", b"1", 0).await.unwrap_err(),
        "fsetxattr is not supported",
    );
    assert_refused(
        &file.fremovexattr("user.a").await.unwrap_err(),
        "fremovexattr is not supported",
    );
}

/// The direct strategies call the plain methods, and their futures are `Send`: a caller may
/// spawn them on a runtime with more than one thread.
#[tokio::test]
async fn the_direct_strategies_call_the_plain_methods() {
    let file = TestFile::new(Some(4));
    let mut dst = [0_u8; 3];
    let read = assert_send(DirectRead.read(&file, 2, &mut dst)).await;
    assert_eq!(read.unwrap(), 3);
    assert_eq!(&dst, b"234");

    let bytes = assert_send(DirectRead.read_bytes(&file, 5, 2)).await;
    assert_eq!(bytes.unwrap(), Bytes::from_static(b"56"));

    let written = assert_send(DirectWrite.write(&file, 9, b"xy")).await;
    assert_eq!(written.unwrap(), 2);
    assert_eq!(file.writes(), [(9, b"xy".to_vec())]);
}

#[tokio::test]
async fn read_exact_loops_over_short_reads() {
    let file = TestFile::new(Some(3));
    let mut dst = [0_u8; 8];
    assert_send(read_exact(&DirectRead, &file, 1, &mut dst))
        .await
        .unwrap();
    assert_eq!(&dst, b"12345678");
    assert_eq!(file.reads(), 3);
}

#[tokio::test]
async fn read_exact_of_an_empty_buffer_does_not_read() {
    let file = TestFile::new(Some(3));
    read_exact(&DirectRead, &file, 1, &mut []).await.unwrap();
    assert_eq!(file.reads(), 0);
}

#[tokio::test]
async fn read_exact_fails_where_the_file_ends() {
    let file = TestFile::new(Some(3));
    let mut dst = [0xEE_u8; 8];
    let err = read_exact(&DirectRead, &file, 6, &mut dst)
        .await
        .unwrap_err();
    assert_refused(&err, "unexpected EOF: still need 4 byte(s)");
    assert_eq!(&dst[..4], b"6789");
    assert_eq!(&dst[4..], [0xEE_u8; 4]);
}

/// A reader that reports `0` bytes per call as read, whatever the length of the buffer is,
/// and does not touch the file.
struct Reports(usize);

impl FileReader for Reports {
    fn read<'a>(
        &'a self,
        _file: &'a dyn VirtualFile,
        _offset: u64,
        _dst: &'a mut [u8],
    ) -> impl Future<Output = Result<usize>> + 'a {
        std::future::ready(Ok(self.0))
    }

    fn read_bytes<'a>(
        &'a self,
        _file: &'a dyn VirtualFile,
        _offset: u64,
        _len: usize,
    ) -> impl Future<Output = Result<Bytes>> + 'a {
        std::future::ready(Ok(Bytes::new()))
    }
}

/// The offset after the last byte read must fit in a `u64`, also when that byte is the last
/// one wanted.
#[tokio::test]
async fn read_exact_refuses_an_offset_above_u64() {
    let file = TestFile::new(Some(3));
    let mut dst = [0_u8; 4];
    read_exact(&Reports(2), &file, u64::MAX - 4, &mut dst)
        .await
        .unwrap();

    let err = read_exact(&Reports(2), &file, u64::MAX - 3, &mut dst)
        .await
        .unwrap_err();
    assert_refused(&err, "offset overflow");
}

/// Not in the ported source, which panics in `split_at_mut`: a count above the length of
/// the buffer is an error, in the first call and in a later one. A count equal to the length
/// is taken.
#[tokio::test]
async fn read_exact_refuses_a_reader_that_reports_more_bytes_than_the_buffer_holds() {
    let file = TestFile::new(Some(3));
    let mut dst = [0_u8; 4];
    read_exact(&Reports(4), &file, 0, &mut dst).await.unwrap();

    let err = read_exact(&Reports(5), &file, 0, &mut dst)
        .await
        .unwrap_err();
    assert_refused(&err, "reader reported 5 byte(s) for a buffer of 4 byte(s)");

    // The first call leaves one byte to read, and the second reports three.
    let err = read_exact(&Reports(3), &file, 0, &mut dst)
        .await
        .unwrap_err();
    assert_refused(&err, "reader reported 3 byte(s) for a buffer of 1 byte(s)");
}
