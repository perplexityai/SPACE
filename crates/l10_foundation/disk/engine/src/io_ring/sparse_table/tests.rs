//! Tests of the index rules of a sparse table. None of them makes a ring: the
//! kernel call is a closure that the test writes.

use std::io;

use super::{BUFFERS, FILES, SparseTable};
use crate::io_ring::error::Error;

fn ok(_idx: u32) -> io::Result<()> {
    Ok(())
}

fn refused() -> io::Error {
    io::Error::from_raw_os_error(libc::EBADF)
}

/// The errno under a kernel error; `None` for a success or another error.
fn errno<T>(result: Result<T, Error>) -> Option<i32> {
    match result {
        Err(Error::Kernel(_, source)) => source.raw_os_error(),
        _ => None,
    }
}

/// The text of the error; empty for a success.
fn text<T>(result: Result<T, Error>) -> String {
    result.err().map_or_else(String::new, |err| err.to_string())
}

/// A table of `slots` indexes with every index taken.
fn full_table(slots: u32) -> SparseTable {
    let table = SparseTable::new(Some(slots), &FILES);
    for idx in 0..slots {
        assert_eq!(table.register(ok).ok(), Some(idx));
    }
    table
}

/// Upstream took one more id in each failed call, and then accepted a release
/// of an id at or over the table size.
#[test]
fn a_full_table_fails_every_time() {
    let table = full_table(2);
    for _ in 0..50 {
        assert!(matches!(table.register(ok), Err(Error::TableFull(_))));
        assert!(matches!(table.occupy(), Err(Error::TableFull(_))));
    }
    assert!(matches!(table.release(2), Err(Error::UnusedIndex(_, 2))));
    let unregistered = table.unregister(2, || Ok(()));
    assert!(matches!(unregistered, Err(Error::UnusedIndex(_, 2))));
}

#[test]
fn the_first_take_after_a_release_succeeds() {
    let table = full_table(2);
    assert!(matches!(table.occupy(), Err(Error::TableFull(_))));
    table.release(0).expect("index 0 is in use");
    assert_eq!(table.occupy().ok(), Some(0));
    assert!(matches!(table.occupy(), Err(Error::TableFull(_))));
}

/// Upstream's `register_fd` returned on a failed update and kept the index.
#[test]
fn a_failed_update_gives_the_index_back() {
    let table = SparseTable::new(Some(1), &FILES);
    assert_eq!(errno(table.register(|_| Err(refused()))), Some(libc::EBADF));
    assert_eq!(table.register(ok).ok(), Some(0));
}

/// A panic of the update comes before the kernel call, so nothing holds the
/// slot. The table has one slot: a lost index would make it full.
#[test]
fn a_panic_in_the_update_gives_the_index_back() {
    let table = SparseTable::new(Some(1), &FILES);
    let call = std::panic::AssertUnwindSafe(|| table.register(|_| panic!("before the call")).ok());
    std::panic::catch_unwind(call).unwrap_err();
    assert_eq!(table.register(ok).ok(), Some(0));
}

#[test]
fn the_update_sees_the_index_it_will_get() {
    let table = SparseTable::new(Some(4), &BUFFERS);
    let mut seen = Vec::new();
    for expected in 0..3 {
        let update = |idx| {
            seen.push(idx);
            Ok(())
        };
        assert_eq!(table.register(update).ok(), Some(expected));
    }
    assert_eq!(seen, [0, 1, 2]);
}

#[test]
fn a_release_of_an_index_never_handed_out_fails_and_changes_nothing() {
    let table = SparseTable::new(Some(2), &BUFFERS);
    for idx in [0, 7] {
        assert!(matches!(table.release(idx), Err(Error::UnusedIndex(_, i)) if i == idx));
        let unregistered = table.unregister(idx, || panic!("no kernel call for an unused index"));
        assert!(matches!(unregistered, Err(Error::UnusedIndex(_, i)) if i == idx));
    }
    assert_eq!(table.occupy().ok(), Some(0));
    assert_eq!(table.occupy().ok(), Some(1));
    assert!(matches!(table.occupy(), Err(Error::TableFull(_))));
}

#[test]
fn a_double_release_fails_the_second_time() {
    let table = SparseTable::new(Some(2), &BUFFERS);
    assert_eq!(table.occupy().ok(), Some(0));
    table.release(0).expect("index 0 is in use");
    assert!(matches!(table.release(0), Err(Error::UnusedIndex(_, 0))));
    assert_eq!(table.occupy().ok(), Some(0));
    assert_eq!(table.occupy().ok(), Some(1));
}

/// As upstream: when the kernel refuses to remove an entry, the index stays in use.
#[test]
fn a_failed_unregister_keeps_the_index() {
    let table = full_table(1);
    assert_eq!(
        errno(table.unregister(0, || Err(refused()))),
        Some(libc::EBADF)
    );
    assert!(matches!(table.register(ok), Err(Error::TableFull(_))));
    table
        .unregister(0, || Ok(()))
        .expect("index 0 is still in use");
    assert_eq!(table.register(ok).ok(), Some(0));
}

#[test]
fn no_table_fails_before_any_id_is_taken() {
    let table = SparseTable::new(None, &BUFFERS);
    let registered = table.register(|_| panic!("no kernel call without a table"));
    assert!(matches!(registered, Err(Error::NoSparseTable(_))));
    assert!(matches!(table.occupy(), Err(Error::NoSparseTable(_))));
    assert!(table.ids.is_free(0));
}

/// The twelve texts of upstream's six registration functions, in the order of
/// the calls that make them: 13 cases, since two calls give the first text.
/// Two of them (a refused unregister) cannot be reached through a healthy
/// ring, so they are held here.
#[test]
fn each_registration_error_keeps_upstream_text() {
    let (no_buffers, no_files) = (
        SparseTable::new(None, &BUFFERS),
        SparseTable::new(None, &FILES),
    );
    let (buffers, files) = (
        SparseTable::new(Some(1), &BUFFERS),
        SparseTable::new(Some(1), &FILES),
    );
    let cases = [
        (
            text(no_buffers.register(ok)),
            "io uring does not support sparse buffer",
        ),
        (
            text(no_buffers.occupy()),
            "io uring does not support sparse buffer",
        ),
        (
            text(no_files.register(ok)),
            "io uring does not support sparse file",
        ),
        (
            text(buffers.register(|_| Err(refused()))),
            "register buffers",
        ),
        (text(files.register(|_| Err(refused()))), "register fds"),
        (
            text(buffers.release(0)),
            "try to release an unused buffer id 0",
        ),
        (
            text(buffers.unregister(0, || Ok(()))),
            "try to unregister an unused buffer with id 0",
        ),
        (
            text(files.unregister(0, || Ok(()))),
            "try to unregister an unused file with id 0",
        ),
        (text(buffers.occupy()), ""),
        (text(files.register(ok)), ""),
        (
            text(buffers.register(ok)),
            "try to register too many buffers for io uring",
        ),
        (
            text(buffers.occupy()),
            "io uring try to register too many buffers",
        ),
        (
            text(files.register(ok)),
            "try to register too many files for io uring",
        ),
        (
            text(buffers.unregister(0, || Err(refused()))),
            "unregister buffer",
        ),
        (
            text(files.unregister(0, || Err(refused()))),
            "unregister_fd_sync",
        ),
    ];
    for (got, want) in cases {
        assert_eq!(got, want);
    }
}
