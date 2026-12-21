# pplx-space-lsmt-index

The on-disk layer file format and the in-memory segment index of an LSMT (log-structured merge tree) block image. The crate does no I/O.

## Source

Parts of this crate are ported from AgentENV (MIT License, Copyright (c) 2026 AgentENV).

- Source: https://github.com/kvcache-ai/AgentENV
- Pin: 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
- Each ported file names its source path on its first line.
- Differs from the ported source by two checks. The first: a backed mapping must keep every sector below the "no backing" marker: `moffset + length <= NO_PHYSICAL_OFFSET`. `DiskSegmentMapping::to_memory` refuses a data record that does not, and `ReadOnlyIndex::new` and `MutableIndex::insert` refuse a mapping that does not, with `IndexError::PhysicalRangePastMarker`. A zeroed mapping is the exception in `ReadOnlyIndex::new`: it first sets the physical offset of every zeroed mapping to `NO_PHYSICAL_OFFSET`, as the source does, and so accepts one that `MutableIndex::insert`, which keeps that offset, refuses. The source at the pin has no such check (`format.rs` lines 46-58, `index.rs` lines 106-112, 195-207 and 538-586).
- The second check: `ReadOnlyIndex::new` refuses, with `IndexError::InvalidMappingList` and the position in the list, a mapping that has length 0, that starts before the end of the mapping before it, or whose end is past `u64::MAX`. The source accepts such a list, and its `lookup` then misses sectors that are mapped. A loader must drop the zero-length padding records of an index block before it calls `new`, as the source's loader does. `ReadOnlyIndex::merge` and `ReadOnlyIndex::stack_onto` are as they were: they take their list from a `MutableIndex` and do not call `new`.
- Not ported: lines 292-525 of `storage/overlaybd/src/lsmt/index.rs` (the linearized tree index: `BptConfig`, `LinearizedBptree`, `IndexLBPT`) and its test at lines 1067-1100. Reason: no caller in the upstream file layer.
- License text: LICENSE-AgentENV.txt in this directory; for the ported code the crate manifest declares `Apache-2.0 AND MIT`.

Fetch the source at the pin:

    git init agentenv && cd agentenv
    git fetch --depth 1 https://github.com/kvcache-ai/AgentENV.git 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
    git checkout FETCH_HEAD

Compare each ported file with its source at the pin. Run this from this directory; it needs `git`,
`curl`, `sed` and network access, ignores whitespace and prints the insertions and deletions per file:

    re='^// Ported from AgentENV ([^ ]+)( L([0-9]+)-([0-9]+))? at ([0-9a-f]{40})$'; t=$(mktemp)
    for f in $(grep -rlE "$re" src | sort); do
      grep -E "$re" "$f" | while read -r line; do
        src=$(sed -E "s#$re#\1#" <<<"$line"); a=$(sed -E "s#$re#\3#" <<<"$line")
        b=$(sed -E "s#$re#\4#" <<<"$line"); sha=$(sed -E "s#$re#\5#" <<<"$line")
        curl -fsSL "https://raw.githubusercontent.com/kvcache-ai/AgentENV/$sha/$src" | sed -n "${a:-1},${b:-\$}p"
      done > "$t"
      echo "== $f"; git diff --no-index -w --shortstat "$t" "$f"
    done; rm -f "$t"

Replace `--shortstat` with `-p` to print the full difference.
