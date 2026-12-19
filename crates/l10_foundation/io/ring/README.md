# pplx-space-io-ring

Building blocks for I/O through Linux io_uring. Today the crate holds only the id allocator that hands out the index of a registered buffer or file; the ring itself is not in the crate yet.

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
