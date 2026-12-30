//! Tests that `LocalFile::write_at` and `LocalFile::read_at_into` run their system call on
//! the blocking pool of the Tokio runtime and not on the calling thread, for a buffered file
//! and for direct I/O.
//!
//! How a test sees the thread: its runtime has a blocking pool of one thread, and the test
//! gives that thread a task that waits for a message (`hold_the_pool`). While the thread is
//! held, the test polls the call once by hand, under the context of that runtime, and checks
//! two things. The poll is `Pending`, and for a write the file is as it was: a call that runs
//! on the calling thread is `Ready` at that poll. And the runtime has no task of its own
//! (`assert_no_task_of_the_runtime`): a call that runs as a task of the runtime, and so on a
//! thread of the runtime, is `Pending` too, but it is a task there; a call that waits for the
//! pool is not. Then the test sends the message, and the call ends on the pool.
//!
//! A short call must wait for the pool as a long one does. So the test of the buffered write
//! and the two tests of the read also start, while the thread is held, a call of each length
//! from 1 to 64 bytes (`SMALL_MAX`), each on a range of its own. The future of a read borrows
//! its buffer: those two tests drop the futures of a first round to see that no read has
//! written its buffer, and the reads of a second round run to their end.
//!
//! No test sleeps or measures time, and a failed assertion cannot hang a test. The runtime
//! waits for its pool threads when it is dropped. The sender is declared after the runtime,
//! so a panic drops the sender first; the held task then ends, and the runtime finds no
//! thread that is busy.
//!
//! The tests of direct I/O take their directory from `pplx_space_test_env::disk_tempdir` and
//! call the probe `direct_io_is_refused` before they open their direct file, as those of
//! `port_local.rs` do. `a_dropped_write_at_still_writes_its_own_copy` runs its buffered half
//! before the probe.

use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{FileErrorKind, Result};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::tests::probe::direct_io_is_refused;
use pplx_space_test_env::disk_tempdir;
use std::error::Error;
use std::fs;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::pin::Pin;
use std::sync::mpsc::{Sender, channel};
use std::task::{Context, Poll, Waker};
use tokio::runtime::{Builder, Runtime};

const SECTOR: usize = 512;
const NOT_ON_THE_POOL: &str = "the call ended while the only pool thread was held";
const A_TASK_OF_THE_RUNTIME: &str =
    "the call must be a task of the blocking pool, not a task of the runtime";

/// The longest of the short calls: a test starts a call of each length from 1 to this one
/// while the pool is held.
const SMALL_MAX: usize = 64;

/// What `read_at_into` and `write_at` return.
type Call<'a> = Pin<Box<dyn Future<Output = Result<usize>> + Send + 'a>>;

/// `len` bytes that differ from their neighbours and are not zero.
fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8 + 1).collect()
}

/// A file opened for direct I/O, in a directory whose filesystem takes the open: the test
/// calls `direct_io_is_refused` first.
fn open_direct(path: &Path) -> LocalFile {
    LocalFile::builder()
        .direct_io(true)
        .open(path)
        .unwrap_or_else(|err| panic!("open {} for direct I/O: {err}", path.display()))
}

/// A runtime on the thread of the test whose blocking pool has one thread.
pub(super) fn runtime_with_one_pool_thread() -> Runtime {
    Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap()
}

/// Gives the only pool thread of `runtime` a task that ends when the returned sender gets a
/// message or is dropped. The pool runs its tasks in the order in which they come, so until
/// then no other pool task of the runtime runs.
#[must_use = "the pool is held only while the sender lives"]
pub(super) fn hold_the_pool(runtime: &Runtime) -> Sender<()> {
    let (release, released) = channel::<()>();
    drop(runtime.spawn_blocking(move || released.recv().is_ok()));
    release
}

/// One poll of `call` with a waker that does nothing.
fn poll_once<F: Future + ?Sized>(call: Pin<&mut F>) -> Poll<F::Output> {
    call.poll(&mut Context::from_waker(Waker::noop()))
}

/// The runtime of a test spawns no task of its own, so a task that is alive there is the
/// call that was polled, running as a task of the runtime. A task of the blocking pool is
/// not counted.
fn assert_no_task_of_the_runtime(runtime: &Runtime) {
    assert_eq!(
        runtime.metrics().num_alive_tasks(),
        0,
        "{A_TASK_OF_THE_RUNTIME}"
    );
}

/// Polls once each of `calls`, which stand in the order of their lengths, from 1 byte. The
/// caller holds the pool, so a call that is not `Pending` did not wait for it.
fn assert_each_waits_for_the_pool<F: Future + ?Sized>(calls: &mut [Pin<Box<F>>], call: &str) {
    for (len, future) in (1..).zip(calls) {
        assert!(
            poll_once(future.as_mut()).is_pending(),
            "a {call} of {len} bytes ended while the pool was held"
        );
    }
}

/// A buffer of each length from 1 to `SMALL_MAX`, filled with 0xFF, which is no byte of
/// `pattern`.
fn small_buffers() -> Vec<Vec<u8>> {
    (1..=SMALL_MAX).map(|len| vec![0xFF_u8; len]).collect()
}

/// The offset of the short read of `len` bytes: each length reads a range of its own.
fn small_read_offset(len: usize) -> usize {
    11 * len
}

/// A `read_at_into` of `file` into each of `dsts`, from the offset of its length. No future
/// is polled here.
fn start_the_small_reads<'a>(file: &'a LocalFile, dsts: &'a mut [Vec<u8>]) -> Vec<Call<'a>> {
    dsts.iter_mut()
        .map(|dst| file.read_at_into(small_read_offset(dst.len()) as u64, dst))
        .collect()
}

/// Each of `dsts` is as `small_buffers` made it.
fn assert_no_small_read_wrote(dsts: &[Vec<u8>]) {
    for dst in dsts {
        assert!(
            dst.iter().all(|byte| *byte == 0xFF),
            "a read of {} bytes wrote its buffer while the pool was held",
            dst.len()
        );
    }
}

/// Each of `dsts` has the bytes of `data`, which are those of the file, from the offset of
/// its length.
fn assert_the_small_reads_gave(dsts: &[Vec<u8>], data: &[u8]) {
    for dst in dsts {
        let (at, len) = (small_read_offset(dst.len()), dst.len());
        assert_eq!(dst[..], data[at..at + len], "the read of {len} bytes");
    }
}

#[test]
fn a_buffered_write_at_waits_for_the_blocking_pool() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("buffered-write.bin");
    let file = LocalFile::new(&path).unwrap();
    let data = pattern(3000);
    // The short write of `len` bytes has a range of its own, after the 3000 bytes.
    let small_offset = |len: usize| 4000 + 100 * len;
    let runtime = runtime_with_one_pool_thread();
    let _context = runtime.enter();
    let release = hold_the_pool(&runtime);

    // An empty write needs no pool.
    let empty = poll_once(file.write_at(7, &[]).as_mut());
    assert!(matches!(empty, Poll::Ready(Ok(0))), "{empty:?}");

    let mut write = file.write_at(100, &data);
    assert!(poll_once(write.as_mut()).is_pending(), "{NOT_ON_THE_POOL}");
    assert_no_task_of_the_runtime(&runtime);
    assert_eq!(file.write_calls(), 0);
    assert_eq!(fs::metadata(&path).unwrap().len(), 0);
    // A write of each length from 1 to 64 bytes waits for the pool too.
    let mut small: Vec<_> = (1..=SMALL_MAX)
        .map(|len| file.write_at(small_offset(len) as u64, &data[len..2 * len]))
        .collect();
    assert_each_waits_for_the_pool(&mut small, "write");
    assert_no_task_of_the_runtime(&runtime);
    assert_eq!(file.write_calls(), 0);
    assert_eq!(fs::metadata(&path).unwrap().len(), 0);

    release.send(()).unwrap();
    assert_eq!(runtime.block_on(write).unwrap(), 3000);
    for (len, small_write) in (1..=SMALL_MAX).zip(small) {
        let written = runtime.block_on(small_write).unwrap();
        assert_eq!(written, len, "a write of {len} bytes");
    }
    assert_eq!(file.write_calls(), 1 + SMALL_MAX as u64);
    let written = fs::read(&path).unwrap();
    assert_eq!(written.len(), small_offset(SMALL_MAX) + SMALL_MAX);
    assert_eq!(written[100..3100], data[..]);
    for len in 1..=SMALL_MAX {
        let at = small_offset(len);
        assert_eq!(
            written[at..at + len],
            data[len..2 * len],
            "the write of {len} bytes"
        );
    }
}

#[test]
fn a_buffered_read_at_into_waits_for_the_blocking_pool() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("buffered-read.bin");
    let data = pattern(1000);
    fs::write(&path, &data).unwrap();
    let file = LocalFile::open_ro(&path).unwrap();
    let runtime = runtime_with_one_pool_thread();
    let _context = runtime.enter();
    let release = hold_the_pool(&runtime);

    // An empty read needs no pool.
    let empty = poll_once(file.read_at_into(7, &mut []).as_mut());
    assert!(matches!(empty, Poll::Ready(Ok(0))), "{empty:?}");

    // The range ends 400 bytes past the end of the file.
    let mut dst = [0xFF_u8; 500];
    let mut read = file.read_at_into(900, &mut dst);
    assert!(poll_once(read.as_mut()).is_pending(), "{NOT_ON_THE_POOL}");
    assert_no_task_of_the_runtime(&runtime);
    // A read of each length from 1 to 64 bytes waits for the pool too, and it has not
    // written its buffer. The futures borrow the buffers, so they are dropped before the
    // test looks at the buffers, and the reads are then started again.
    let mut small = small_buffers();
    let mut reads = start_the_small_reads(&file, &mut small);
    assert_each_waits_for_the_pool(&mut reads, "read");
    assert_no_task_of_the_runtime(&runtime);
    drop(reads);
    assert_no_small_read_wrote(&small);
    let mut reads = start_the_small_reads(&file, &mut small);
    assert_each_waits_for_the_pool(&mut reads, "read");
    assert_no_task_of_the_runtime(&runtime);

    release.send(()).unwrap();
    assert_eq!(runtime.block_on(read).unwrap(), 100);
    assert_eq!(dst[..100], data[900..]);
    assert_eq!(dst[100..], [0xFF_u8; 400]);
    for (len, small_read) in (1..=SMALL_MAX).zip(reads) {
        let read = runtime.block_on(small_read).unwrap();
        assert_eq!(read, len, "a read of {len} bytes");
    }
    assert_the_small_reads_gave(&small, &data);

    let mut whole = vec![0_u8; 1000];
    let read = runtime.block_on(file.read_at_into(0, &mut whole));
    assert_eq!(read.unwrap(), 1000);
    assert_eq!(whole, data);
    // The range starts and ends inside the file.
    let mut inside = [0_u8; 300];
    let read = runtime.block_on(file.read_at_into(100, &mut inside));
    assert_eq!(read.unwrap(), 300);
    assert_eq!(inside[..], data[100..400]);
    let read = runtime.block_on(file.read_at_into(1000, &mut dst));
    assert_eq!(read.unwrap(), 0);
    assert_eq!(dst[100..], [0xFF_u8; 400]);
}

/// The buffer of the caller is not at an aligned address, so the bytes reach the file only
/// through the aligned copy. A write whose offset or length is not a multiple of the sector
/// is refused on the calling thread, with the texts of `write_at_sync`: it is `Ready` while
/// the pool is held.
#[test]
fn a_direct_write_at_waits_for_the_blocking_pool() {
    let dir = disk_tempdir().unwrap();
    let test = "a_direct_write_at_waits_for_the_blocking_pool";
    if direct_io_is_refused(test, dir.path()) {
        return;
    }
    let path = dir.path().join("direct-write.bin");
    let file = open_direct(&path);
    let data = pattern(3 * SECTOR);
    let start = usize::from((data.as_ptr() as usize).is_multiple_of(SECTOR));
    let sectors = &data[start..start + 2 * SECTOR];
    assert!(!(sectors.as_ptr() as usize).is_multiple_of(SECTOR));
    let runtime = runtime_with_one_pool_thread();
    let _context = runtime.enter();
    let release = hold_the_pool(&runtime);

    let empty = poll_once(file.write_at(1, &[]).as_mut());
    assert!(matches!(empty, Poll::Ready(Ok(0))), "{empty:?}");
    let refused = [
        (
            poll_once(file.write_at(1, sectors).as_mut()),
            "write_at_sync: offset 1 is not aligned to 512",
        ),
        (
            poll_once(file.write_at(0, &sectors[..100]).as_mut()),
            "write_at_sync: buf len 100 is not aligned to 512",
        ),
        (
            poll_once(file.write_at(256, &sectors[..100]).as_mut()),
            "write_at_sync: offset 256 is not aligned to 512",
        ),
    ];
    for (poll, text) in refused {
        let Poll::Ready(Err(err)) = poll else {
            panic!("{text}: {poll:?}");
        };
        assert_eq!(err.to_string(), text);
        assert_eq!(err.kind(), FileErrorKind::Other, "{text}");
    }

    let mut write = file.write_at(512, sectors);
    assert!(poll_once(write.as_mut()).is_pending(), "{NOT_ON_THE_POOL}");
    assert_no_task_of_the_runtime(&runtime);
    assert_eq!(file.write_calls(), 0);
    assert_eq!(fs::metadata(&path).unwrap().len(), 0);

    release.send(()).unwrap();
    assert_eq!(runtime.block_on(write).unwrap(), 2 * SECTOR);
    assert_eq!(file.write_calls(), 1);
    assert_eq!(fs::read(&path).unwrap()[SECTOR..], sectors[..]);
}

/// The ranges start and end inside a sector, and the size of the file is not a multiple of
/// the sector.
#[test]
fn a_direct_read_at_into_waits_for_the_blocking_pool() {
    let dir = disk_tempdir().unwrap();
    let test = "a_direct_read_at_into_waits_for_the_blocking_pool";
    if direct_io_is_refused(test, dir.path()) {
        return;
    }
    let path = dir.path().join("direct-read.bin");
    let size = 3 * SECTOR + 100;
    let data = pattern(size);
    fs::write(&path, &data).unwrap();
    let file = open_direct(&path);
    let runtime = runtime_with_one_pool_thread();
    let _context = runtime.enter();
    let release = hold_the_pool(&runtime);

    let empty = poll_once(file.read_at_into(1, &mut []).as_mut());
    assert!(matches!(empty, Poll::Ready(Ok(0))), "{empty:?}");

    // The range ends 864 bytes past the end of the file.
    let mut dst = [0xFF_u8; 1000];
    let mut read = file.read_at_into(1500, &mut dst);
    assert!(poll_once(read.as_mut()).is_pending(), "{NOT_ON_THE_POOL}");
    assert_no_task_of_the_runtime(&runtime);
    // A read of each length from 1 to 64 bytes waits for the pool too, and it has not
    // written its buffer; see the test of the buffered read. The ranges start inside a
    // sector, and some of them cross the end of the first sector.
    let mut small = small_buffers();
    let mut reads = start_the_small_reads(&file, &mut small);
    assert_each_waits_for_the_pool(&mut reads, "read");
    assert_no_task_of_the_runtime(&runtime);
    drop(reads);
    assert_no_small_read_wrote(&small);
    let mut reads = start_the_small_reads(&file, &mut small);
    assert_each_waits_for_the_pool(&mut reads, "read");
    assert_no_task_of_the_runtime(&runtime);

    release.send(()).unwrap();
    assert_eq!(runtime.block_on(read).unwrap(), 136);
    assert_eq!(dst[..136], data[1500..]);
    assert_eq!(dst[136..], [0xFF_u8; 864]);
    for (len, small_read) in (1..=SMALL_MAX).zip(reads) {
        let read = runtime.block_on(small_read).unwrap();
        assert_eq!(read, len, "a read of {len} bytes");
    }
    assert_the_small_reads_gave(&small, &data);

    let mut inside = [0_u8; 1000];
    let read = runtime.block_on(file.read_at_into(100, &mut inside));
    assert_eq!(read.unwrap(), 1000);
    assert_eq!(inside[..], data[100..1100]);
    let read = runtime.block_on(file.read_at_into(size as u64, &mut dst));
    assert_eq!(read.unwrap(), 0);
    assert_eq!(dst[136..], [0xFF_u8; 864]);
}

/// Polls a `write_at` of `file` once while the pool is held, drops the future, and changes
/// the buffer of the caller. The runtime lives on, so the write still reaches the file, with
/// the bytes that the buffer had at the call.
fn assert_a_dropped_write_lands(file: &LocalFile) {
    let first = pattern(2 * SECTOR);
    let mut buf = first.clone();
    let runtime = runtime_with_one_pool_thread();
    let _context = runtime.enter();
    let release = hold_the_pool(&runtime);

    let mut write = file.write_at(0, &buf);
    assert!(poll_once(write.as_mut()).is_pending(), "{NOT_ON_THE_POOL}");
    assert_no_task_of_the_runtime(&runtime);
    drop(write);
    buf.fill(0);
    assert_eq!(file.write_calls(), 0);

    release.send(()).unwrap();
    // The pool has one thread and runs its tasks in order: this call ends after the write.
    runtime.block_on(file.sync()).unwrap();
    assert_eq!(file.write_calls(), 1);
    assert_eq!(fs::read(file.path()).unwrap(), first);
}

/// While the runtime lives, dropping the future of a `write_at` that has reached the pool
/// does not stop the write, and the pool task writes its own copy of the bytes: what the
/// caller does with its buffer after the drop does not reach the file. The buffered file is
/// checked before the probe.
#[test]
fn a_dropped_write_at_still_writes_its_own_copy() {
    let dir = disk_tempdir().unwrap();
    let buffered = LocalFile::new(dir.path().join("dropped-buffered.bin")).unwrap();
    assert_a_dropped_write_lands(&buffered);

    let test = "a_dropped_write_at_still_writes_its_own_copy";
    if direct_io_is_refused(test, dir.path()) {
        return;
    }
    let direct = open_direct(&dir.path().join("dropped-direct.bin"));
    assert_a_dropped_write_lands(&direct);
}

/// On a runtime that is shut down the two calls return the error that names the call, as
/// the other calls that run on the pool do, and nothing reaches the file.
#[test]
fn write_at_and_read_at_into_on_a_runtime_that_is_shut_down_name_the_call() {
    let dir = tempfile::tempdir().unwrap();
    let file = LocalFile::new(dir.path().join("stopped.bin")).unwrap();
    let stopped = Builder::new_current_thread().build().unwrap();
    let handle = stopped.handle().clone();
    drop(stopped);

    let runtime = Builder::new_current_thread().build().unwrap();
    let mut dst = [0_u8; 16];
    let failures = runtime.block_on(async {
        let _stopped = handle.enter();
        [
            ("write_at", file.write_at(0, b"1").await.err()),
            ("read_at_into", file.read_at_into(0, &mut dst).await.err()),
        ]
    });
    for (call, err) in failures {
        let err = err.unwrap_or_else(|| panic!("{call} must fail on a runtime that is shut down"));
        let text = err.to_string();
        let start = format!("LocalFile {call} join blocking task failed: ");
        assert!(text.starts_with(&start), "{call}: {text}");
        assert_eq!(err.kind(), FileErrorKind::Other, "{call}");
        assert!(err.source().is_none(), "{call}");
    }
    assert_eq!(file.write_calls(), 0);
    assert_eq!(fs::metadata(file.path()).unwrap().len(), 0);
}

/// Where no runtime is entered the two calls panic in `tokio::task::spawn_blocking`, as the
/// other calls that run on the pool do. An empty call returns before the pool, so it needs
/// no runtime.
#[test]
fn write_at_and_read_at_into_without_a_runtime_panic_as_the_other_pool_calls() {
    let dir = tempfile::tempdir().unwrap();
    let file = LocalFile::new(dir.path().join("no-runtime.bin")).unwrap();

    let empty = poll_once(file.write_at(0, &[]).as_mut());
    assert!(matches!(empty, Poll::Ready(Ok(0))), "{empty:?}");
    let empty = poll_once(file.read_at_into(0, &mut []).as_mut());
    assert!(matches!(empty, Poll::Ready(Ok(0))), "{empty:?}");

    let mut dst = [0_u8; 16];
    let write = catch_unwind(AssertUnwindSafe(|| {
        poll_once(file.write_at(0, b"1").as_mut()).is_ready()
    }));
    let read = catch_unwind(AssertUnwindSafe(|| {
        poll_once(file.read_at_into(0, &mut dst).as_mut()).is_ready()
    }));
    for (call, outcome) in [("write_at", write), ("read_at_into", read)] {
        let Err(payload) = outcome else {
            panic!("{call} must panic where no runtime is entered");
        };
        let text = payload.downcast_ref::<String>().map(String::as_str);
        let text = text.or_else(|| payload.downcast_ref::<&str>().copied());
        let text = text.unwrap_or("a panic that carries no text");
        assert!(
            text.contains("there is no reactor running"),
            "{call}: {text}"
        );
    }
    assert_eq!(file.write_calls(), 0);
    assert_eq!(fs::metadata(file.path()).unwrap().len(), 0);
}
