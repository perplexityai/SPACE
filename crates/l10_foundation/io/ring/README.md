# pplx-space-io-ring

Building blocks for I/O through Linux io_uring. Today the crate holds the id allocator that hands out the index of a registered buffer or file, and the builder that sets up a ring (Linux only). The ring does not register or send anything yet.

## Source

Parts of this crate are ported from AgentENV (MIT License, Copyright (c) 2026 AgentENV).

- Source: https://github.com/kvcache-ai/AgentENV
- Pin: 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
- Each ported file names its source path on its first line.
- License text: LICENSE-AgentENV.txt in this directory.

Fetch the source at the pin:

    git init agentenv && cd agentenv
    git fetch --depth 1 https://github.com/kvcache-ai/AgentENV.git 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
    git checkout FETCH_HEAD

Compare a ported file with its source, from the root of this repository, with the checkout beside it:

    diff ../agentenv/storage/util/src/id_allocator.rs crates/l10_foundation/io/ring/src/id_allocator.rs
    diff ../agentenv/storage/util/src/io_ring/uring.rs crates/l10_foundation/io/ring/src/uring.rs

## Changes from upstream

- `uring.rs`: only the trait `AsyncIoRingSQE`, the builder, `AsyncIoRing` and its `Deref` are ported; the rest of the file is not in the crate yet.
- `uring.rs`: `AsyncIoRing` has only its field `ring`. Its fields `future_data_store` and `inner` (upstream L237-238), the struct `AsyncIoRingInner` (L241-250) and the lines of `build()` that fill them (L217-224) are not carried, so the values of `nr_sparse_buffer` and `nr_sparse_file` are not kept after `build()`.
- `uring.rs`: an error is the typed `Error` of this crate in place of `anyhow`. The texts are upstream's. A refusal by the kernel keeps the `io::Error` as its source, so a caller can read the errno.
- `uring.rs`: the builder checks its limits in one function before it asks the kernel for a ring. The limits and their order are upstream's.
- `uring.rs`: the doc comments of `sqe_entries`, `cqe_entries` and `nr_sparse_file` name the builder's limit first: 4096, 8192 and 8192. For the two queues the kernel's bound that upstream named stays as a second fact: 32768 and 65536, read at Linux v6.12. For the file table, in place of upstream's `1 << 20`, the comment names another bound of the kernel: Linux 6.12 refuses a file table larger than the soft open-files limit of the process with EMFILE. No test of this crate holds the kernel's bounds.
- `uring.rs`: the doc comment of `AsyncIoRing` has its `Deref` target as code. rustdoc read upstream's text as an HTML tag that is not closed.
- `uring.rs`, with no change in behaviour: two comments on the kernel's limits (`1 << 14` buffers, `1 << 20` files) are not carried, the casts are written with their type (`as u32`), one local `submitter` stands in place of three calls, and the imports are in the order of the 2024 edition. Of upstream's imports (L1-14), those that this part has no use for are not carried: `anyhow`, `slab::Slab`, `Cell`, `AsRawFd`, `BorrowedFd`, tokio's `AsyncFd`, `IoUringSubmitter`, `IoUringSubmitterBox` and `ReloadableIDAllocator`.
