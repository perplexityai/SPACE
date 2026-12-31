// Ported from AgentENV storage/util/src/io_ring/uring.rs L510-553 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
// The ported test is real_ring_failed_buffer_registration_releases_its_index; the other
// tests of this file are new.
//! Tests that ask the kernel for a real io_uring. None of them skips where
//! the kernel or the sandbox refuses a ring. The tests that need a ring fail
//! there with the text of `REFUSED`. The tests that want a refusal by the
//! kernel fail there too: they compare the name of the refused call and its
//! errno, and the failure prints the errno that came. The two that want the
//! kernel to refuse the making of a ring make a default ring first, so that
//! a host which refuses every ring with the same errno does not pass them.

mod send;

use std::fs::File;
use std::io::{self, ErrorKind};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};

use crate::io_ring::{AsyncIoRing, AsyncIoRingBuilder, Error};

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

fn dev_zero() -> File {
    File::open("/dev/zero").expect("open /dev/zero")
}

/// The fd of a ring: an open fd that the kernel refuses to put into a file
/// table, with EBADF (9). An fd that is not open cannot be given to the
/// crate, which takes borrowed fds only.
/// Read: io_uring/rsrc.c v6.1:492 and :994, v6.12:383 and :736, v6.18:268 and :586.
fn ring_fd(ring: &AsyncIoRing) -> BorrowedFd<'_> {
    let raw = ring.borrow().as_raw_fd();
    // SAFETY: the ring owns this fd and closes it only when the ring is
    // destroyed. Each test that calls this keeps the ring to its last line
    // and does not put another ring in its place.
    unsafe { BorrowedFd::borrow_raw(raw) }
}

/// A buffer of 4096 bytes from a Vec is not page-aligned, so it can lie on
/// two pages. The kernel counts pinned pages for the user, so the four tests
/// that register buffers can need ten pages of locked memory at the same
/// time: three of them register one such buffer, and one registers this
/// buffer and a smaller one.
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
/// It opens 64 files, so it needs a limit of open files above 64.
#[test]
fn real_ring_builder_accepts_every_limit() {
    let at_limit = AsyncIoRingBuilder::new()
        .sqe_entries(4096)
        .cqe_entries(8192);
    let sparse = at_limit.nr_sparse_buffer(4096).nr_sparse_file(16);
    let ring: AsyncIoRing = sparse.build().expect(REFUSED);
    assert_eq!(entries(&ring), (4096, 8192));

    let files: Vec<File> = (0..64).map(|_| dev_null()).collect();
    let fds: Vec<_> = files.iter().map(AsFd::as_fd).collect();
    {
        // The kernel has both tables: the file table takes an fd in its last
        // slot and in no slot after it, and there is a buffer table to remove.
        let ring = ring.borrow();
        let submitter = ring.submitter();
        let raw = [fds[0].as_raw_fd()];
        assert_eq!(submitter.register_files_update(15, &raw).ok(), Some(1));
        let past_the_end = submitter.register_files_update(16, &raw);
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
/// the fd of a ring is refused with EBADF (9).
#[test]
fn real_ring_kernel_refusal_keeps_the_call_and_the_errno() {
    let other: AsyncIoRing = AsyncIoRingBuilder::new().build().expect(REFUSED);
    let fds = [ring_fd(&other)];
    let built = AsyncIoRingBuilder::new().set_fds(&fds).build();
    assert_eq!(build_refusal(built), ("register_files".to_owned(), Some(9)));
}

/// Linux refuses a completion queue of 0 entries with EINVAL (22).
/// Read: io_uring/io_uring.c v6.1:3431, v6.12:3541, v6.18:3749.
#[test]
fn real_ring_create_io_uring_refuses_zero_cqe_entries() {
    let _ring: AsyncIoRing = AsyncIoRingBuilder::new().build().expect(REFUSED);
    let built = AsyncIoRingBuilder::new().cqe_entries(0).build();
    let want = ("create io uring".to_owned(), Some(22));
    assert_eq!(build_refusal(built), want);
}

/// Linux refuses a completion queue that is smaller than the submission
/// queue with EINVAL (22): the default is 128 completion entries, and 129
/// submission entries are 256 after the kernel has rounded them up.
/// Read: io_uring/io_uring.c v6.1:3439, v6.12:3549, v6.18:3757.
#[test]
fn real_ring_create_io_uring_refuses_fewer_cqe_than_sqe_entries() {
    let _ring: AsyncIoRing = AsyncIoRingBuilder::new().build().expect(REFUSED);
    let built = AsyncIoRingBuilder::new().sqe_entries(129).build();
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

/// `build()` registers the files before the sparse buffer table: the fd of a
/// ring is refused, and the buffer table of 0 is not reached.
#[test]
fn real_ring_files_are_registered_before_sparse_buffers() {
    let other: AsyncIoRing = AsyncIoRingBuilder::new().build().expect(REFUSED);
    let fds = [ring_fd(&other)];
    let builder = AsyncIoRingBuilder::new().set_fds(&fds);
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

    // The kernel puts no ring into a file table, also not into its own.
    let bad_fd = refusal(ring.register_fd(ring_fd(&ring)));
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
    let fd = null.as_fd();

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
/// writes over the slot. The comparison was measured on one kernel. It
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

/// The lines of one table in the fdinfo of the ring, without the line that
/// names the table. A table line starts with a space; the next name does not.
fn kernel_table(ring: &AsyncIoRing, name: &str) -> Vec<String> {
    let all = kernel_tables(ring);
    let after = all.lines().skip_while(|line| !line.starts_with(name));
    let lines = after.skip(1).take_while(|line| line.starts_with(' '));
    lines.map(str::to_owned).collect()
}

/// True if the table has a line for `slot` that ends with `end`. The kernel
/// prints the slot number in five columns, then a colon and a space.
fn slot_ends_with(table: &[String], slot: u32, end: &str) -> bool {
    let start = format!("{slot:5}: ");
    let mut lines = table.iter();
    lines.any(|line| line.starts_with(&start) && line.ends_with(end))
}

/// An index of the crate is the slot of the same number in the kernel, also
/// above 0. A file is registered at index 1 while index 0 holds another
/// file, and the kernel's own list is read for both slots: a file line ends
/// with the name of the file. Then index 1 is unregistered alone, and then
/// index 0 alone. Like the test above, this one fails where the kernel
/// prints no table lines.
#[test]
fn real_ring_file_index_1_is_slot_1_in_the_kernel() {
    let builder = AsyncIoRingBuilder::new().nr_sparse_file(2);
    let ring: AsyncIoRing = builder.build().expect(REFUSED);
    let zero = File::open("/dev/zero").expect("open /dev/zero");

    assert_eq!(ring.register_fd(dev_null()).expect("register fd"), 0);
    assert_eq!(ring.register_fd(zero.as_fd()).expect("register fd"), 1);
    let files = kernel_table(&ring, "UserFiles");
    assert!(slot_ends_with(&files, 0, "null"), "slot 0: {files:?}");
    assert!(slot_ends_with(&files, 1, "zero"), "slot 1: {files:?}");

    ring.unregister_fd_sync(1).expect("unregister index 1");
    let files = kernel_table(&ring, "UserFiles");
    assert!(slot_ends_with(&files, 0, "null"), "slot 0 stays: {files:?}");
    assert!(
        !slot_ends_with(&files, 1, "zero"),
        "slot 1 is empty: {files:?}"
    );

    // The free index is 1 again. Now index 0 is the one that goes.
    assert_eq!(ring.register_fd(zero.as_fd()).expect("register fd"), 1);
    ring.unregister_fd_sync(0).expect("unregister index 0");
    let files = kernel_table(&ring, "UserFiles");
    assert!(
        !slot_ends_with(&files, 0, "null"),
        "slot 0 is empty: {files:?}"
    );
    assert!(slot_ends_with(&files, 1, "zero"), "slot 1 stays: {files:?}");
}

/// The same for the buffer table: a buffer line of the kernel's list ends
/// with the length of the buffer, and the two buffers differ in length.
#[test]
fn real_ring_buffer_index_1_is_slot_1_in_the_kernel() {
    // Declared before the ring, so that they outlive the ring on every path:
    // the last line of the test leaves the second one registered.
    let (mut first, mut second) = (page_buffer(), vec![0u8; 2048]);
    let builder = AsyncIoRingBuilder::new().nr_sparse_buffer(2);
    let ring: AsyncIoRing = builder.build().expect(REFUSED);

    // SAFETY: `first` is declared before `ring`, so it outlives the ring.
    let registered = unsafe { ring.register_buffer(&mut first) };
    assert_eq!(registered.expect("register buffer"), 0);
    // SAFETY: `second` is declared before `ring`, so it outlives the ring.
    let registered = unsafe { ring.register_buffer(&mut second) };
    assert_eq!(registered.expect("register buffer"), 1);
    let buffers = kernel_table(&ring, "UserBufs");
    assert!(slot_ends_with(&buffers, 0, "/4096"), "slot 0: {buffers:?}");
    assert!(slot_ends_with(&buffers, 1, "/2048"), "slot 1: {buffers:?}");

    ring.unregister_buffer(1).expect("unregister index 1");
    let buffers = kernel_table(&ring, "UserBufs");
    assert!(
        slot_ends_with(&buffers, 0, "/4096"),
        "slot 0 stays: {buffers:?}"
    );
    assert!(
        !slot_ends_with(&buffers, 1, "/2048"),
        "slot 1 is empty: {buffers:?}"
    );

    // The free index is 1 again. Now index 0 is the one that goes.
    // SAFETY: `second` is declared before `ring`, so it outlives the ring.
    let registered = unsafe { ring.register_buffer(&mut second) };
    assert_eq!(registered.expect("register buffer"), 1);
    ring.unregister_buffer(0).expect("unregister index 0");
    let buffers = kernel_table(&ring, "UserBufs");
    assert!(
        !slot_ends_with(&buffers, 0, "/4096"),
        "slot 0 is empty: {buffers:?}"
    );
    assert!(
        slot_ends_with(&buffers, 1, "/2048"),
        "slot 1 stays: {buffers:?}"
    );
}

/// Fd N of the list of `set_fds` is slot N of the kernel's table, and the
/// caller may close the fds after `build()`. The two files differ, and a file
/// line of the kernel's list ends with the name of the file.
#[test]
fn real_ring_set_fds_puts_fd_n_into_slot_n() {
    let (null, zero) = (dev_null(), dev_zero());
    let fds = [null.as_fd(), zero.as_fd()];
    let ring: AsyncIoRing = AsyncIoRingBuilder::new()
        .set_fds(&fds)
        .build()
        .expect(REFUSED);
    drop(null);
    drop(zero);

    let files = kernel_table(&ring, "UserFiles");
    assert_eq!(files.len(), 2, "the table has two slots: {files:?}");
    assert!(slot_ends_with(&files, 0, "null"), "slot 0: {files:?}");
    assert!(slot_ends_with(&files, 1, "zero"), "slot 1: {files:?}");
}

/// Each of the four registration calls panics if it gets to its kernel call
/// while the ring is mutably borrowed. A call that the index table refuses
/// does not get there, and does not panic. A registration that panicked gives
/// its index back; an unregistration that panicked keeps it in use.
#[test]
fn real_ring_a_held_borrow_mut_panics_and_frees_only_a_new_index() {
    // Declared before the ring, so that it outlives the ring on every path.
    let mut buf = [0u8; 8];
    let builder = AsyncIoRingBuilder::new().nr_sparse_file(1);
    let ring: AsyncIoRing = builder.nr_sparse_buffer(1).build().expect(REFUSED);
    let files_full = refused("try to register too many files for io uring", None);
    let buffers_full = refused("io uring try to register too many buffers", None);

    // Each table has one slot. A registration that panics leaves it free: the
    // two after the panics get index 0.
    let held = ring.ring.borrow_mut();
    let call = std::panic::AssertUnwindSafe(|| ring.register_fd(dev_null()).ok());
    let panicked = std::panic::catch_unwind(call).is_err();
    assert!(panicked, "register_fd under a held borrow_mut: no panic");
    // SAFETY: `buf` is declared before `ring`, so it outlives the ring.
    let call = std::panic::AssertUnwindSafe(|| unsafe { ring.register_buffer(&mut buf) }.ok());
    let panicked = std::panic::catch_unwind(call).is_err();
    assert!(
        panicked,
        "register_buffer under a held borrow_mut: no panic"
    );
    drop(held);
    assert_eq!(ring.register_fd(dev_null()).ok(), Some(0));
    // SAFETY: `buf` is declared before `ring`, so it outlives the ring.
    assert_eq!(unsafe { ring.register_buffer(&mut buf) }.ok(), Some(0));
    let held = ring.ring.borrow_mut();

    // Each table has one slot and its index is in use, so these calls are
    // refused by the index tables, with the ring still mutably borrowed.
    assert_eq!(refusal(ring.register_fd(dev_null())), files_full);
    assert_eq!(refusal(ring.occupy_sparse_buffer_index()), buffers_full);
    let unused = refused("try to unregister an unused file with id 5", None);
    assert_eq!(refusal(ring.unregister_fd_sync(5)), unused);
    let unused = refused("try to unregister an unused buffer with id 5", None);
    assert_eq!(refusal(ring.unregister_buffer(5)), unused);

    // Index 0 is in use, so its unregistrations get to the kernel call.
    let call = std::panic::AssertUnwindSafe(|| ring.unregister_fd_sync(0).ok());
    let panicked = std::panic::catch_unwind(call).is_err();
    assert!(
        panicked,
        "unregister_fd_sync under a held borrow_mut: no panic"
    );
    let call = std::panic::AssertUnwindSafe(|| ring.unregister_buffer(0).ok());
    let panicked = std::panic::catch_unwind(call).is_err();
    assert!(
        panicked,
        "unregister_buffer under a held borrow_mut: no panic"
    );
    drop(held);

    assert_eq!(refusal(ring.register_fd(dev_null())), files_full);
    assert_eq!(refusal(ring.occupy_sparse_buffer_index()), buffers_full);
}

/// A clone is the same ring with the same two index tables: an index that is
/// taken through one is taken for the other, and an index that is given back
/// through one is free for the other.
#[test]
fn real_ring_a_clone_shares_the_tables() {
    let builder = AsyncIoRingBuilder::new().nr_sparse_file(1);
    let ring: AsyncIoRing = builder.nr_sparse_buffer(1).build().expect(REFUSED);
    let clone = ring.clone();
    let files_full = refused("try to register too many files for io uring", None);
    let buffers_full = refused("io uring try to register too many buffers", None);

    assert_eq!(ring.register_fd(dev_null()).expect("register fd"), 0);
    assert_eq!(refusal(clone.register_fd(dev_null())), files_full);
    clone
        .unregister_fd_sync(0)
        .expect("the clone unregisters index 0");
    assert_eq!(clone.register_fd(dev_null()).expect("register fd"), 0);
    assert_eq!(refusal(ring.register_fd(dev_null())), files_full);

    assert_eq!(ring.occupy_sparse_buffer_index().expect("occupy"), 0);
    assert_eq!(refusal(clone.occupy_sparse_buffer_index()), buffers_full);
    clone
        .release_sparse_buffer_index(0)
        .expect("the clone releases index 0");
    assert_eq!(clone.occupy_sparse_buffer_index().expect("occupy"), 0);
    assert_eq!(refusal(ring.occupy_sparse_buffer_index()), buffers_full);
}

/// `build()` asks for `IORING_SETUP_SINGLE_ISSUER`: the kernel then takes the
/// entries of the ring from one thread only.
#[test]
fn real_ring_single_issuer_is_set() {
    let ring: AsyncIoRing = AsyncIoRingBuilder::new().build().expect(REFUSED);
    let single_issuer = ring.borrow().params().is_setup_single_issuer();
    assert!(single_issuer, "IORING_SETUP_SINGLE_ISSUER is not set");
}
