//! Tests of the builder's limits and of `user_data`. None of them makes a
//! ring: `build` checks the values before it asks the kernel for anything.
//! The tests that make one are in `real_ring`.

mod real_ring;
mod ring_future;
mod send_entry;

use std::fs::File;
use std::os::fd::AsFd;

use io_uring::opcode::Nop;
use io_uring::squeue::{Entry, Entry128};

use super::{AsyncIoRingBuilder, AsyncIoRingSQE, Error};

#[test]
fn the_builder_rejects_each_value_over_its_limit() {
    let new = AsyncIoRingBuilder::<Entry>::new;
    let null = File::open("/dev/null").expect("open /dev/null");
    let fds = [null.as_fd(); 65];
    let cases = [
        (new().sqe_entries(4097), "too much sqe entries"),
        (new().cqe_entries(8193), "too much cqe entries"),
        (new().set_fds(&fds), "try to register too much fds"),
        (new().nr_sparse_buffer(4097), "too large nr_sparse_buffer"),
        (new().nr_sparse_file(8193), "too large nr_sparse_file"),
        (
            new().set_fds(&fds[..1]).nr_sparse_file(1),
            "cannot set both fds and nr_sparse_file",
        ),
    ];
    for (builder, want) in cases {
        let refused = builder.build().err().map(|err| err.to_string());
        assert_eq!(refused.as_deref(), Some(want));
    }
}

/// Both values are over their limits, so the text shows which check came
/// first. `InvalidConfig` is the builder's own refusal; the kernel's is
/// `Kernel`. The test does not count system calls, so it does not show
/// that `build` asked the kernel for nothing before it refused.
#[test]
fn both_queues_over_their_limits_give_the_sqe_entries_refusal() {
    let both = AsyncIoRingBuilder::<Entry>::new()
        .sqe_entries(4097)
        .cqe_entries(8193);
    let refused = both.build().err();
    assert!(
        matches!(refused, Some(Error::InvalidConfig("too much sqe entries"))),
        "got {refused:?}"
    );
}

/// 65 fds and 4097 sparse buffers are both over their limits, so the text
/// shows which check came first.
#[test]
fn too_many_fds_are_refused_before_too_many_sparse_buffers() {
    let null = File::open("/dev/null").expect("open /dev/null");
    let fds = [null.as_fd(); 65];
    let both = AsyncIoRingBuilder::<Entry>::new()
        .set_fds(&fds)
        .nr_sparse_buffer(4097);
    let refused = both.build().err().map(|err| err.to_string());
    assert_eq!(refused.as_deref(), Some("try to register too much fds"));
}

/// A file table of 8193 is over its limit and also conflicts with the fds:
/// the limit is checked first.
#[test]
fn a_file_table_over_its_limit_is_refused_before_the_conflict_with_fds() {
    let null = File::open("/dev/null").expect("open /dev/null");
    let fds = [null.as_fd(); 1];
    let both = AsyncIoRingBuilder::<Entry>::new()
        .set_fds(&fds)
        .nr_sparse_file(8193);
    let refused = both.build().err().map(|err| err.to_string());
    assert_eq!(refused.as_deref(), Some("too large nr_sparse_file"));
}

/// The kernel is not asked here: a file table of 8192 also needs a soft
/// open-files limit of 8192 or more, which a test runner may not have.
#[test]
fn the_builder_accepts_each_value_at_its_limit() {
    let null = File::open("/dev/null").expect("open /dev/null");
    let fds = [null.as_fd(); 64];
    let new = || {
        AsyncIoRingBuilder::<Entry>::new()
            .sqe_entries(4096)
            .cqe_entries(8192)
    };
    let sparse = new().nr_sparse_buffer(4096).nr_sparse_file(8192);
    sparse.check().expect("each value is at its limit");
    new().set_fds(&fds).check().expect("64 fds is the limit");
}

#[test]
fn user_data_of_the_trait_sets_the_value_of_each_entry_kind() {
    let small: Entry = Nop::new().build();
    let large: Entry128 = Nop::new().build().into();
    assert_eq!(AsyncIoRingSQE::user_data(small, 7).get_user_data(), 7);
    assert_eq!(AsyncIoRingSQE::user_data(large, 7).get_user_data(), 7);
}
