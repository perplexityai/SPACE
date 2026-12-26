//! The mode that a `LocalFile` keeps, and its buffered read loop. The tests build the value or
//! call a private function, so they are in this module.

use super::*;
use crate::lsmt_file::error::FileErrorKind;
use pplx_space_test_env::disk_tempdir;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll, Waker};

/// One poll with no runtime: a call that goes to the blocking pool panics here.
fn refused<T: std::fmt::Debug>(
    mut call: Pin<Box<dyn Future<Output = Result<T>> + Send + '_>>,
    op: &str,
    path: &Path,
) {
    let mut context = TaskContext::from_waker(Waker::noop());
    let Poll::Ready(Err(err)) = call.as_mut().poll(&mut context) else {
        panic!("{op} must be refused at once");
    };
    assert_eq!(
        err.to_string(),
        format!(
            "LocalFile {op} refused: {} was not opened for writing",
            path.display()
        )
    );
    assert_eq!(
        err.kind(),
        FileErrorKind::Io(std::io::ErrorKind::PermissionDenied)
    );
}

/// A read-only `LocalFile` over a descriptor that can write, as an open of `/dev/fd/N` on
/// macOS would give it. Linux opens `/proc/self/fd/N` anew with the access that is asked
/// for, so an open cannot make this value here.
#[test]
fn a_read_only_file_refuses_each_change_also_over_a_descriptor_that_can_write() {
    let dir = disk_tempdir().unwrap();
    let path = dir.path().join("kept.bin");
    std::fs::write(&path, [7; 4096]).unwrap();
    for direct_io in [false, true] {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let local = LocalFile {
            inner: Arc::new(LocalFileInner {
                path: path.clone(),
                file,
                direct_io,
                writable: false,
                pool_writes: PoolWrites::default(),
                write_calls: std::sync::atomic::AtomicU64::new(0),
            }),
        };
        // Offsets and lengths that a direct write would refuse for their alignment.
        refused(local.write_at(1, b"x"), "write_at", &path);
        refused(local.write_at(0, b""), "write_at", &path);
        refused(
            local.write_bytes_at(1, Bytes::from_static(b"x")),
            "write_bytes_at",
            &path,
        );
        refused(local.truncate(0), "truncate", &path);
        refused(local.discard(0, 4096), "discard", &path);
        refused(local.preallocate(0, 8192), "preallocate", &path);
        assert_eq!(local.write_calls(), 0);
        assert_eq!(std::fs::read(&path).unwrap(), [7; 4096]);
    }
}

/// A source whose reads give at most 4000 bytes, a count that ends inside a sector.
struct ShortReads(Vec<u8>);

impl FileExt for ShortReads {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
        let at = usize::try_from(offset)
            .map_err(std::io::Error::other)?
            .min(self.0.len());
        let count = buf.len().min(self.0.len() - at).min(4000);
        buf[..count].copy_from_slice(&self.0[at..at + count]);
        Ok(count)
    }

    fn write_at(&self, _buf: &[u8], _offset: u64) -> std::io::Result<usize> {
        unreachable!("the test only reads")
    }
}

/// A buffered read goes on after a short count that ends inside a sector.
#[test]
fn a_buffered_read_goes_on_after_a_count_that_ends_inside_a_sector() {
    let source = ShortReads((0..=250_u8).cycle().take(64 * 1024).collect());
    let mut first = vec![0; 64 * 1024];
    let short = source.read_at(&mut first, 0).unwrap();
    assert!(
        short < first.len() && !short.is_multiple_of(DIRECT_IO_ALIGNMENT),
        "the first count, {short}, is not a short one that ends inside a sector"
    );
    let mut got = vec![0; first.len()];
    let count = LocalFileInner::read_into_at(&source, 0, &mut got).unwrap();
    assert_eq!(count, first.len());
    assert_eq!(got[..short], first[..short]);
    assert_eq!(got, source.0);
}
