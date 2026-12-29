//! The two seeks of `LocalFile` on the blocking pool. No test here sleeps or measures time.
//! The pool of a runtime has one thread, and a task that waits for a message holds it, so a
//! call that waits for the pool is `Pending`.

use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use nix::errno::Errno;
use pplx_space_test_env::disk_tempdir;
use std::fs;
use std::future::Future;
use std::os::fd::AsRawFd;
use std::path::Path;
use std::pin::Pin;
use std::sync::mpsc::{Sender, channel};
use std::task::{Context, Poll, Waker};
use tokio::runtime::{Builder, Runtime};

const CHUNK: u64 = 64 * 1024;
type Answer = crate::lsmt_file::error::Result<Option<u64>>;

fn one_pool_thread() -> Runtime {
    Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap()
}

/// Declare the sender after the runtime: a panic then frees the thread first.
fn hold(runtime: &Runtime) -> Sender<()> {
    let (release, released) = channel::<()>();
    drop(runtime.spawn_blocking(move || released.recv().is_ok()));
    release
}

fn poll_once<F: Future + ?Sized>(call: Pin<&mut F>) -> Poll<F::Output> {
    call.poll(&mut Context::from_waker(Waker::noop()))
}

/// 16 chunks, with data in the chunks 4 and 9 only.
fn sparse(path: &Path) -> LocalFile {
    use std::os::unix::fs::FileExt;
    let file = fs::File::create(path).unwrap();
    file.set_len(16 * CHUNK).unwrap();
    for chunk in [4, 9] {
        file.write_all_at(&[chunk as u8; CHUNK as usize], chunk * CHUNK)
            .unwrap();
    }
    file.sync_all().unwrap();
    LocalFile::open_rw(path, false).unwrap()
}

/// What the kernel answers on a descriptor of our own.
fn kernel(file: &fs::File, offset: u64, whence: libc::c_int) -> Option<u64> {
    // SAFETY: the descriptor is open for the whole call, and `lseek` reads scalars only.
    let at = unsafe { libc::lseek(file.as_raw_fd(), offset as libc::off_t, whence) };
    if at < 0 {
        assert_eq!(Errno::last(), Errno::ENXIO);
        return None;
    }
    Some(at.cast_unsigned())
}

fn set_errno(value: libc::c_int) {
    // SAFETY: the call takes nothing and returns the location of errno of this thread.
    let errno = unsafe { libc::__errno_location() };
    // SAFETY: the location is valid for the whole life of this thread.
    unsafe { *errno = value };
}

/// How many descriptors of this process are open on `path`.
fn open_on(path: &Path) -> usize {
    fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|entry| fs::read_link(entry.ok()?.path()).ok())
        .filter(|target| target == path)
        .count()
}

/// Both seeks wait for the blocking pool and give what `lseek` gives.
#[test]
fn both_seeks_wait_for_the_pool_and_give_the_kernels_answer() {
    let dir = disk_tempdir().unwrap();
    let path = dir.path().join("seek.bin");
    let file = sparse(&path);
    let own = fs::File::open(&path).unwrap();
    assert_eq!(
        kernel(&own, 0, libc::SEEK_DATA),
        Some(4 * CHUNK),
        "this file system must report holes"
    );
    let runtime = one_pool_thread();
    let _context = runtime.enter();
    let release = hold(&runtime);
    let mut data = file.seek_data(0);
    let mut hole = file.seek_hole(4 * CHUNK);
    let first = poll_once(data.as_mut());
    assert!(first.is_pending(), "seek_data did not wait: {first:?}");
    let first = poll_once(hole.as_mut());
    assert!(first.is_pending(), "seek_hole did not wait: {first:?}");
    assert_eq!(runtime.metrics().num_alive_tasks(), 0);
    release.send(()).unwrap();
    assert_eq!(runtime.block_on(data).unwrap(), Some(4 * CHUNK));
    assert_eq!(runtime.block_on(hole).unwrap(), Some(5 * CHUNK));
    for offset in (0..=17).flat_map(|chunk| [chunk * CHUNK, chunk * CHUNK + 5]) {
        assert_eq!(
            runtime.block_on(file.seek_data(offset)).unwrap(),
            kernel(&own, offset, libc::SEEK_DATA),
            "data from {offset}"
        );
        assert_eq!(
            runtime.block_on(file.seek_hole(offset)).unwrap(),
            kernel(&own, offset, libc::SEEK_HOLE),
            "hole from {offset}"
        );
    }
}

/// Polls to the end, with `errno` set on this thread before each poll.
fn with_errno(mut call: Pin<Box<dyn Future<Output = Answer> + Send + '_>>, value: i32) -> Answer {
    // A seek takes microseconds; the limit only ends a test whose call never answers.
    for _ in 0..10_000_000 {
        set_errno(value);
        if let Poll::Ready(answer) = poll_once(call.as_mut()) {
            return answer;
        }
        std::thread::yield_now();
    }
    panic!("the seek gave no answer")
}

/// `errno` is of one thread. The answer is that of the thread that made the call: a lost ENXIO is a false error, and a false ENXIO is a scan that ends early.
#[test]
fn the_errno_is_that_of_the_thread_that_made_the_seek() {
    let dir = disk_tempdir().unwrap();
    let file = sparse(&dir.path().join("errno.bin"));
    let (reader, _writer) = std::io::pipe().unwrap();
    let pipe = LocalFile::open_ro(format!("/proc/self/fd/{}", reader.as_raw_fd())).unwrap();
    let runtime = one_pool_thread();
    let _context = runtime.enter();
    for _ in 0..50 {
        assert_eq!(
            with_errno(file.seek_data(10 * CHUNK), libc::EIO).unwrap(),
            None
        );
        assert_eq!(
            with_errno(file.seek_hole(16 * CHUNK), libc::EIO).unwrap(),
            None
        );
        for call in [pipe.seek_data(0), pipe.seek_hole(0)] {
            let err = with_errno(call, libc::ENXIO).expect_err("a pipe has no extents");
            assert_eq!(err.to_string(), Errno::ESPIPE.to_string());
        }
    }
}

/// The future and the file are dropped while the seek waits. The seek keeps its file
/// open until it ran, so it never works on a descriptor that was given to another file.
#[test]
fn a_dropped_seek_keeps_its_own_file_open_and_changes_nothing() {
    let dir = disk_tempdir().unwrap();
    let path = fs::canonicalize(dir.path()).unwrap().join("dropped.bin");
    let file = sparse(&path);
    let bytes = fs::read(&path).unwrap();
    let runtime = one_pool_thread();
    let context = runtime.enter();
    let release = hold(&runtime);
    let mut data = file.seek_data(0);
    let mut hole = file.seek_hole(0);
    assert!(poll_once(data.as_mut()).is_pending());
    assert!(poll_once(hole.as_mut()).is_pending());
    drop(data);
    drop(hole);
    drop(file);
    assert_eq!(open_on(&path), 1, "the waiting seek must own the file");
    release.send(()).unwrap();
    drop(context);
    drop(runtime);
    assert_eq!(open_on(&path), 0, "the file stays open after the seek");
    assert_eq!(fs::read(&path).unwrap(), bytes);
}
