//! Tests that ask the kernel for a real io_uring. Where the kernel or the
//! sandbox refuses a ring they fail with the text of `REFUSED`: they do not skip.
#![cfg(target_os = "linux")]

use std::fs::File;
use std::io::ErrorKind;
use std::os::fd::AsRawFd;

use pplx_space_io_ring::{AsyncIoRing, AsyncIoRingBuilder};

const REFUSED: &str = "real_ring: the ring was refused. This test needs a kernel and a \
    sandbox that allow io_uring; it does not skip. The refused call and its errno";

fn entries(ring: &AsyncIoRing) -> (u32, u32) {
    let ring = ring.borrow();
    (ring.params().sq_entries(), ring.params().cq_entries())
}

/// Every value at the builder's limit, but for the file table: the kernel
/// bounds that one by the open-files limit of the process too, so the test
/// asks for 16 and the builder's own test holds the limit of 8192.
#[test]
fn real_ring_builder_accepts_every_limit() {
    let at_limit = AsyncIoRingBuilder::new()
        .sqe_entries(4096)
        .cqe_entries(8192);
    let sparse = at_limit.nr_sparse_buffer(4096).nr_sparse_file(16);
    let ring: AsyncIoRing = sparse.build().expect(REFUSED);
    assert_eq!(entries(&ring), (4096, 8192));

    let files: Vec<File> = (0..64)
        .map(|_| File::open("/dev/null").expect("open /dev/null"))
        .collect();
    let fds: Vec<_> = files.iter().map(AsRawFd::as_raw_fd).collect();
    {
        // The kernel has both tables: the file table takes an fd in its last
        // slot and in no slot after it, and there is a buffer table to remove.
        let ring = ring.borrow();
        let submitter = ring.submitter();
        assert_eq!(submitter.register_files_update(15, &fds[..1]).ok(), Some(1));
        let past_the_end = submitter.register_files_update(16, &fds[..1]);
        assert_eq!(
            past_the_end.err().map(|err| err.kind()),
            Some(ErrorKind::InvalidInput)
        );
        submitter
            .unregister_buffers()
            .expect("the ring has a buffer table");
    }

    let with_fds: AsyncIoRing = AsyncIoRingBuilder::new()
        .set_fds(&fds)
        .build()
        .expect(REFUSED);
    let registered = with_fds.borrow().submitter().unregister_files();
    registered.expect("the 64 fds are registered");
}

/// The text of a refused `build()` and the errno that its source holds.
fn build_refusal(built: Result<AsyncIoRing, impl std::error::Error>) -> (String, Option<i32>) {
    let refused = built.err().expect("the kernel refuses this ring");
    let source = refused.source();
    let errno = source.and_then(|source| source.downcast_ref::<std::io::Error>());
    let errno = errno.and_then(std::io::Error::raw_os_error);
    (refused.to_string(), errno)
}

/// A refusal by the kernel keeps the text of the refused call and the errno:
/// an fd that is not open is refused with EBADF (9).
#[test]
fn real_ring_kernel_refusal_keeps_the_call_and_the_errno() {
    let built = AsyncIoRingBuilder::new().set_fds(&[i32::MAX]).build();
    assert_eq!(build_refusal(built), ("register_files".to_owned(), Some(9)));
}

/// Linux refuses a completion queue of 0 entries with EINVAL (22).
/// Read: io_uring/io_uring.c v6.1:3431, v6.12:3541, v6.18:3749.
#[test]
fn real_ring_create_io_uring_refuses_zero_cqe_entries() {
    let built = AsyncIoRingBuilder::new().cqe_entries(0).build();
    let want = ("create io uring".to_owned(), Some(22));
    assert_eq!(build_refusal(built), want);
}

/// Linux refuses a sparse table of 0 entries with EINVAL (22).
/// Read: io_uring/rsrc.c v6.1:636, v6.12:520, v6.18:407.
#[test]
fn real_ring_register_buffers_sparse_refuses_zero_buffers() {
    let built = AsyncIoRingBuilder::new().nr_sparse_buffer(0).build();
    let want = ("register_buffers_sparse".to_owned(), Some(22));
    assert_eq!(build_refusal(built), want);
}

/// The same lines of Linux refuse a sparse file table of 0 entries.
#[test]
fn real_ring_register_files_sparse_refuses_zero_files() {
    let built = AsyncIoRingBuilder::new().nr_sparse_file(0).build();
    let want = ("register_files_sparse".to_owned(), Some(22));
    assert_eq!(build_refusal(built), want);
}

/// `build()` registers the files before the sparse buffer table: the fd that
/// is not open is refused, and the buffer table of 0 is not reached.
#[test]
fn real_ring_files_are_registered_before_sparse_buffers() {
    let builder = AsyncIoRingBuilder::new().set_fds(&[i32::MAX]);
    let built = builder.nr_sparse_buffer(0).build();
    assert_eq!(build_refusal(built), ("register_files".to_owned(), Some(9)));
}

/// `build()` registers the sparse buffer table before the sparse file table:
/// with both at 0 the buffer table is the one refused.
#[test]
fn real_ring_sparse_buffers_are_registered_before_sparse_files() {
    let builder = AsyncIoRingBuilder::new().nr_sparse_buffer(0);
    let built = builder.nr_sparse_file(0).build();
    let want = ("register_buffers_sparse".to_owned(), Some(22));
    assert_eq!(build_refusal(built), want);
}

#[test]
fn real_ring_default_sizes_are_128_and_128() {
    let ring: AsyncIoRing = AsyncIoRingBuilder::new().build().expect(REFUSED);
    assert_eq!(entries(&ring), (128, 128));
}
