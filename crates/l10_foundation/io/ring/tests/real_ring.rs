// Ported from AgentENV storage/util/src/io_ring/uring.rs L510-553 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
// The ported test is real_ring_failed_buffer_registration_releases_its_index; the other
// tests of this file are new.
//! Tests that ask the kernel for a real io_uring. Where the kernel or the
//! sandbox refuses a ring they fail with the text of `REFUSED`: they do not skip.
#![cfg(target_os = "linux")]

use std::fs::File;
use std::io::{self, ErrorKind};
use std::os::fd::AsRawFd;

use pplx_space_io_ring::{AsyncIoRing, AsyncIoRingBuilder, Error};

const REFUSED: &str = "real_ring: the ring was refused. This test needs a kernel and a \
    sandbox that allow io_uring; it does not skip. The refused call and its errno";

/// The text of a refusal, and its errno if the kernel made it.
fn refusal<T>(result: Result<T, Error>) -> Option<(String, Option<i32>)> {
    let err = result.err()?;
    let errno = match &err {
        Error::Kernel(_, source) => source.raw_os_error(),
        _ => None,
    };
    Some((err.to_string(), errno))
}

fn refused(text: &str, errno: Option<i32>) -> Option<(String, Option<i32>)> {
    Some((text.to_owned(), errno))
}

fn dev_null() -> File {
    File::open("/dev/null").expect("open /dev/null")
}

/// A buffer of 4096 bytes from a Vec is not page-aligned, so it can lie on
/// two pages. The kernel counts pinned pages for the user, so the three tests
/// that register one can need six pages of locked memory at the same time.
fn page_buffer() -> Vec<u8> {
    vec![0; 4096]
}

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

    let files: Vec<File> = (0..64).map(|_| dev_null()).collect();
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

/// Upstream's test, with the errno in each failure text. It reserves
/// 1 GiB + 4096 of address space and touches none of it. For the last
/// registration see `page_buffer`.
#[test]
fn real_ring_failed_buffer_registration_releases_its_index() {
    // Declared before the ring, so that it outlives the ring on every path.
    let mut good = page_buffer();
    let builder = AsyncIoRingBuilder::new().sqe_entries(8).cqe_entries(16);
    let ring: AsyncIoRing = builder.nr_sparse_buffer(1).build().expect(REFUSED);

    // io_uring rejects buffers over 1 GiB with EFAULT before pinning them.
    // The mapping is valid memory that is never touched.
    let len = (1 << 30) + 4096;
    let (prot, flags) = (
        libc::PROT_READ | libc::PROT_WRITE,
        libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE,
    );
    // SAFETY: a new anonymous mapping at an address that the kernel chooses
    // changes no memory that the process has.
    let map = unsafe { libc::mmap(std::ptr::null_mut(), len, prot, flags, -1, 0) };
    let mmap_error = io::Error::last_os_error();
    assert_ne!(map, libc::MAP_FAILED, "mmap of 1 GiB + 4096: {mmap_error}");
    // SAFETY: `map` is `len` bytes of readable and writable memory, zero when
    // read, that nothing else refers to, and it lives until the munmap below.
    let too_large = unsafe { std::slice::from_raw_parts_mut(map.cast::<u8>(), len) };
    // SAFETY: the mapping stays until the munmap below. The line before the
    // munmap passes only if this call was refused, and a refused call
    // registers nothing.
    let over_size = unsafe { ring.register_buffer(too_large) };
    assert_eq!(
        refusal(over_size),
        refused("register buffers", Some(libc::EFAULT))
    );
    // SAFETY: `map` and `len` are those of the mmap above, and `too_large`
    // is not used after this line.
    unsafe { libc::munmap(map, len) };

    // The only slot is free again.
    // SAFETY: `good` is declared before `ring`, so it outlives the ring.
    let registered = unsafe { ring.register_buffer(&mut good) };
    assert_eq!(registered.expect("register a buffer of 4096 bytes"), 0);
    ring.unregister_buffer(0).expect("unregister buffer");
}

#[test]
fn real_ring_failed_fd_registration_releases_its_index() {
    let ring: AsyncIoRing = AsyncIoRingBuilder::new()
        .nr_sparse_file(1)
        .build()
        .expect(REFUSED);

    // No process has an open fd with this number.
    let bad_fd = refusal(ring.register_fd(i32::MAX));
    assert_eq!(bad_fd, refused("register fds", Some(libc::EBADF)));

    // The only slot is free again.
    assert_eq!(ring.register_fd(dev_null()).expect("register /dev/null"), 0);
    ring.unregister_fd_sync(0).expect("unregister index 0");
}

#[test]
fn real_ring_full_file_table_fails_until_a_slot_is_released() {
    let ring: AsyncIoRing = AsyncIoRingBuilder::new()
        .nr_sparse_file(2)
        .build()
        .expect(REFUSED);
    let full = refused("try to register too many files for io uring", None);
    let null = dev_null();
    let fd = null.as_raw_fd();

    assert_eq!(ring.register_fd(fd).expect("register fd"), 0);
    assert_eq!(ring.register_fd(fd).expect("register fd"), 1);
    assert_eq!(refusal(ring.register_fd(fd)), full);
    assert_eq!(refusal(ring.register_fd(fd)), full);

    // The two failed calls took no index: 2 is not in use.
    let unused = refused("try to unregister an unused file with id 2", None);
    assert_eq!(refusal(ring.unregister_fd_sync(2)), unused);

    ring.unregister_fd_sync(0).expect("unregister index 0");
    assert_eq!(ring.register_fd(fd).expect("register fd"), 0);
    assert_eq!(refusal(ring.register_fd(fd)), full);
}

#[test]
fn real_ring_full_buffer_table_fails_until_an_index_is_released() {
    // Declared before the ring, so that it outlives the ring on every path.
    let mut buf = page_buffer();
    let ring: AsyncIoRing = AsyncIoRingBuilder::new()
        .nr_sparse_buffer(2)
        .build()
        .expect(REFUSED);
    let full = refused("io uring try to register too many buffers", None);

    assert_eq!(ring.occupy_sparse_buffer_index().expect("occupy"), 0);
    assert_eq!(ring.occupy_sparse_buffer_index().expect("occupy"), 1);
    assert_eq!(refusal(ring.occupy_sparse_buffer_index()), full);
    assert_eq!(refusal(ring.occupy_sparse_buffer_index()), full);

    // The two failed calls took no index: 2 is not in use.
    let unused = refused("try to release an unused buffer id 2", None);
    assert_eq!(refusal(ring.release_sparse_buffer_index(2)), unused);

    // A released index is the next one for a registration in the kernel.
    ring.release_sparse_buffer_index(1)
        .expect("release index 1");
    // SAFETY: `buf` is declared before `ring`, so it outlives the ring.
    let registered = unsafe { ring.register_buffer(&mut buf) };
    assert_eq!(registered.expect("register"), 1);
    assert_eq!(refusal(ring.occupy_sparse_buffer_index()), full);
    ring.unregister_buffer(1).expect("unregister buffer");
}

#[test]
fn real_ring_without_sparse_tables_refuses_each_registration() {
    // Declared before the ring, so that it outlives the ring on every path.
    let mut buf = [0u8; 8];
    let ring: AsyncIoRing = AsyncIoRingBuilder::new().build().expect(REFUSED);
    let no_buffers = refused("io uring does not support sparse buffer", None);
    let no_files = refused("io uring does not support sparse file", None);

    // SAFETY: `buf` is declared before `ring`, so it outlives the ring.
    let registered = unsafe { ring.register_buffer(&mut buf) };
    assert_eq!(refusal(registered), no_buffers);
    assert_eq!(refusal(ring.occupy_sparse_buffer_index()), no_buffers);
    assert_eq!(refusal(ring.register_fd(dev_null())), no_files);
}

/// The two tables as the kernel lists them in the fdinfo of the ring. This is
/// the kernel's debug text, not a fixed format, so it is compared whole.
fn kernel_tables(ring: &AsyncIoRing) -> String {
    let path = format!("/proc/self/fdinfo/{}", ring.borrow().as_raw_fd());
    let info = std::fs::read_to_string(path).expect("read the fdinfo of the ring");
    let tables = info
        .lines()
        .skip_while(|line| !line.starts_with("UserFiles"));
    let tables = tables.take_while(|line| !line.starts_with("PollList"));
    tables.collect::<Vec<_>>().join("\n")
}

/// The index tests cannot see a missing kernel call: the next registration
/// writes over the slot. The comparison was measured on Linux 6.12.94. It
/// fails, and does not skip, where the kernel prints no table lines.
#[test]
fn real_ring_unregister_empties_the_slot_in_the_kernel() {
    // Declared before the ring, so that it outlives the ring on every path:
    // the last line of the test leaves it registered.
    let mut buf = page_buffer();
    let builder = AsyncIoRingBuilder::new().nr_sparse_file(1);
    let ring: AsyncIoRing = builder.nr_sparse_buffer(1).build().expect(REFUSED);
    let empty = kernel_tables(&ring);
    assert!(empty.contains("UserBufs"), "fdinfo has no tables: {empty}");

    assert_eq!(ring.register_fd(dev_null()).expect("register fd"), 0);
    assert_ne!(kernel_tables(&ring), empty, "the file is in the list");
    ring.unregister_fd_sync(0).expect("unregister index 0");
    assert_eq!(kernel_tables(&ring), empty, "the file slot is empty again");

    // SAFETY: `buf` is declared before `ring`, so it outlives the ring.
    let registered = unsafe { ring.register_buffer(&mut buf) };
    assert_eq!(registered.expect("register buffer"), 0);
    assert_ne!(kernel_tables(&ring), empty, "the buffer is in the list");
    ring.unregister_buffer(0).expect("unregister buffer");
    assert_eq!(kernel_tables(&ring), empty, "the buffer slot is empty too");

    // Each index is free again in the crate too.
    assert_eq!(ring.register_fd(dev_null()).expect("register fd"), 0);
    // SAFETY: `buf` is declared before `ring`, so it outlives the ring, which
    // is dropped with this registration in it.
    let registered = unsafe { ring.register_buffer(&mut buf) };
    assert_eq!(registered.expect("register buffer"), 0);
}
