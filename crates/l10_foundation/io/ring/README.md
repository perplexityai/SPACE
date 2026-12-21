# pplx-space-io-ring

Building blocks for I/O through Linux io_uring. Today the crate holds the id allocator that hands out the index of a registered buffer or file, and a ring (Linux only): its builder, and the registration of buffers and files in its sparse tables. The ring does not send anything yet.

## Source

Parts of this crate are ported from AgentENV (MIT License, Copyright (c) 2026 AgentENV).

- Source: https://github.com/kvcache-ai/AgentENV
- Pin: 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
- Each file with ported code names its source path, lines and commit in the comment at its top.
- License text: LICENSE-AgentENV.txt in this directory.

Fetch the source at the pin:

    git init agentenv && cd agentenv
    git fetch --depth 1 https://github.com/kvcache-ai/AgentENV.git 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
    git checkout FETCH_HEAD

Compare a ported file with its source, from the root of this repository, with the checkout beside it:

    diff ../agentenv/storage/util/src/id_allocator.rs crates/l10_foundation/io/ring/src/id_allocator.rs
    diff ../agentenv/storage/util/src/io_ring/uring.rs crates/l10_foundation/io/ring/src/uring.rs

## Changes from upstream

- `id_allocator.rs`: upstream calls `lock().unwrap()` in four places (L74, L89, L100 and L105 of its file), which the workspace lint `unwrap_used` refuses. The port takes a poisoned lock as it is. With upstream, a panic while the lock is held makes every later call panic. With the port, the next caller gets the answer it would have had. The reason it is safe: in a build without `cfg(test)`, the code under the lock has no panic of its own. Upstream's `allocate` adds 1 to a `u32` without a check, so at `u32::MAX` a build with overflow checks (debug, test) panics and a release build wraps to 0. The port compiles `allocate` and its private helper `pop_free_id` for the tests only (`#[cfg(test)]`): `allocate` has no caller outside the two test files, and the two tables use `allocate_below`, which returns `None` at its limit before the add. In a test build that overflow is the one panic under the lock, and it comes before the write, so the state stays whole.
- `id_allocator.rs`: the four upstream tests move from the inline test module to `src/id_allocator/tests/carried.rs`, because the repository keeps unit tests in sibling files. The test bodies are the same; the import of the allocator and the indentation change.
- `id_allocator.rs`: the comment on `occupy_idx` (upstream L68-L70) said that the function panics when the id is not free. The code does not panic: it returns and changes nothing. The comment now says what the code does. Only the comment changes.
- `id_allocator.rs`: the call in `recycle` is on four lines, because `unwrap_or_else(PoisonError::into_inner)` is longer than upstream's `unwrap()`; in the carried tests rustfmt (edition 2024) puts the names of one import in another order.
- `uring.rs`: only the trait `AsyncIoRingSQE`, the builder, `AsyncIoRing`, its registration functions and its `Deref` are ported; the rest of the file is not in the crate yet.
- `uring.rs`: `AsyncIoRing` has its fields `ring` and `inner`. The struct `AsyncIoRingInner` (upstream L238, L241-250, filled in `build()` at L218-224) is in another form: it holds one `SparseTable` for buffers and one for files in place of upstream's two allocators and two sizes. Not carried: the field `future_data_store` (L237, filled at L217) and the counter `inflight` (L242-243, filled at L219).
- `uring.rs`: an error is the typed `Error` of this crate in place of `anyhow`. The texts are upstream's. A refusal by the kernel keeps the `io::Error` as its source, so a caller can read the errno.
- `uring.rs`: the builder checks its limits in one function before it asks the kernel for a ring. The limits and their order are upstream's.
- `uring.rs`: the doc comments of `sqe_entries`, `cqe_entries` and `nr_sparse_file` name the builder's limit first: 4096, 8192 and 8192. For the two queues the kernel's bound that upstream named stays as a second fact: 32768 and 65536, read at Linux v6.12. For the file table, in place of upstream's `1 << 20`, the comment names another bound of the kernel: Linux 6.12 refuses a file table larger than the soft open-files limit of the process with EMFILE. No test of this crate holds the kernel's bounds.
- `uring.rs`: the doc comment of `AsyncIoRing` has its `Deref` target as code. rustdoc read upstream's text as an HTML tag that is not closed.
- `uring.rs`, with no change in behaviour: two comments on the kernel's limits (`1 << 14` buffers, `1 << 20` files) are not carried, the casts are written with their type (`as u32`), one local `submitter` stands in place of three calls, and the imports are in the order of the 2024 edition. Of upstream's imports (L1-14), those that this part has no use for are not carried: `anyhow`, `slab::Slab`, `Cell`, `BorrowedFd`, tokio's `AsyncFd`, `IoUringSubmitter` and `IoUringSubmitterBox`. `ReloadableIDAllocator` is imported in `sparse_table.rs`.
- `uring.rs`: a registration on a full table takes no index. Upstream took the next id and then compared it with the size of the table, so each failed call lost an id, and a later release of that id was accepted. `ReloadableIDAllocator::allocate_below` is new for this.
- `uring.rs`: `register_fd` gives its index back if the kernel refuses the fd. Upstream did this for buffers and not for files.
- `uring.rs`: `register_buffer` is an `unsafe fn`. Upstream's is safe, and the `io-uring` call under it is not: the memory of the buffer has to stay valid until it is unregistered or the ring is destroyed, and the borrow of the buffer ends when the function returns. That is now the caller's contract, in the `# Safety` section of the function. In `src/uring/tests/real_ring.rs` each call is in an `unsafe` block; in 5 of the 6 calls the buffer is declared before its ring, so that it outlives the ring; the sixth passes mapped memory that the kernel refuses, and the ported test checks the refusal before it unmaps the memory.
- `sparse_table.rs` is new: it holds the index rules and the error texts of the two tables. It makes no kernel call: the caller gives the call as a closure, so the rules have tests that need no ring.
- `error.rs`: three new variants, `NoSparseTable`, `TableFull` and `UnusedIndex`. The texts are upstream's.
- Upstream's test in `uring.rs` is in `src/uring/tests/real_ring.rs`, with the errno in each failure text.
- `uring.rs`: the doc comments of the registration functions link to `register_buffer` and `register_fd`. Upstream's links named `register_buffers` and `register_fds`, which the file does not have. `UBLK_F_AUTO_BUF_REG` is code text and not a link into `ublk_sys`, which is not a dependency of this crate.
- `uring.rs`, with no change in behaviour: each `unsafe` block has a SAFETY comment, the pointer cast of the buffer is written `.cast()`, and the `iovec` is made before the kernel call.

## Package version

The crate uses the package `io-uring` at 0.7.17; upstream's lock file has 0.7.11.
