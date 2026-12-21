# pplx-space-lsmt-file

Parts of the file layer of an LSMT (log-structured merge tree) block image. The crate holds one part so far: `sys`, the calls that differ by platform: starting writeback of a file range, direct I/O, dropping a file range from the page cache, releasing the storage of a file range, and whether unwritten ranges are reported as holes.

## Source

Parts of this crate are ported from AgentENV (MIT License, Copyright (c) 2026 AgentENV).

- Source: https://github.com/kvcache-ai/AgentENV
- Pin: 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
- Each ported file names its source path on its first line.
- License text: LICENSE-AgentENV.txt in this directory; for the ported code the crate manifest declares `Apache-2.0 AND MIT`.

## Changes from upstream

Each line that the compare command below prints is one of these items. An item names the check or the rule of this repository that forces it, where one does. Line numbers are those of the source file at the pin.

1. Header. Each ported file starts with three comment lines: its source path, the pin and the license.
2. `SysError` derives its error impls (`sys.rs`). The type derives `Display` and `Error` with `thiserror`, with the two texts of the source. The source writes the two impls by hand and imports `std::fmt` for them (`storage/overlaybd/src/sys/mod.rs` lines 17-18, 48 and 73-85; the two `#[error]` lines stand before lines 56 and 58). The hand-written `impl Error` is forced out by `bazel/rust_error_policy_test.py`, which refuses it in a library crate. The hand-written `Display` passes every check of this repository; it is derived because the hard rules of `docs/rust/error-handling.md` say not to hand-roll it. As in the source, the type has no `source()`.
3. One doc line of `SysError` (`sys.rs`, line 47) says "a boxed error" where the source names `anyhow::Error`. Forced by the same test, which refuses that name on every line of a library source.
4. Files that are left out on purpose (`sys.rs`). The `mod` and `pub use` lines of `fs_space`, `reserve_space` and `xattr` are left out with their files (lines 22, 26, 28, 31, 35 and 37-39). Each file lands with the change that ports its first caller. The callers in the source at the pin: `fs_space` is called at `storage/overlaybd/src/backend/cache/full_file_cache/cache_pool.rs:576`; `reserve_space` at `storage/overlaybd/src/backend/cache/full_file_cache/cache_entry.rs:461` and `preallocate_extending` at `storage/overlaybd/src/backend/local.rs:783`; of `xattr.rs`, `fgetxattr`, `flistxattr`, `fsetxattr` and `fremovexattr` at `storage/overlaybd/src/backend/local.rs:851`, `:855`, `:860` and `:866`, `getxattr`, `listxattr`, `setxattr` and `removexattr` at `storage/overlaybd/src/backend/cache/cached_fs.rs:230`, `:236`, `:243` and `:251`, and `setxattr`, `getxattr` and `removexattr` in a test at `storage/overlaybd/src/backend/cache/tests.rs:1769`, `:1783` and `:1786`.
5. `sync_mapped_file` and `sync_directory` are left out (`sys.rs`, line 30, where the `pub use` line keeps `start_writeback` only; `file_sync.rs`, the lines named here). `sync_mapped_file` (lines 6-7, 10-28, 60, 64-71, 97-99, 103-116, 126-127 and 130-133): the function, its three platform arms, and the imports that only it uses, `storage_util::MMapRegion` and `AsRawFd` in the macOS arm. Forced by the build: it takes a `storage_util::MMapRegion`, and that crate is not in this repository. Its caller in the source is `storage/overlaybd/src/backend/cache/full_file_cache/cache_entry.rs:738`. `sync_directory` (lines 3 and 34-54): the function, its arm for other platforms, and the import that only it uses, `std::fs::File`. Left out on purpose; it lands with the change that ports its first caller, `storage/overlaybd/src/backend/cache/full_file_cache/cache_entry.rs:572` in the source.
6. Import order (`page_cache.rs`, line 26; `release_space.rs`, lines 69 and 97). Each of these `use` lists is in the order that `rustfmt` gives. Forced by `cargo fmt --check`.
7. The doc comment of `to_off_t` (`sys.rs`, lines 90-91) says that the function refuses any value above `i64::MAX` on every target. The source says that the error is "only reachable on targets with a 32-bit `off_t`". That is not so: on x86_64 any `u64` above `i64::MAX` reaches it, and the tests of this crate do. The code is the same.
8. The tests of `release_space.rs` are in a file of their own. The source has them in the file, in `#[cfg(test)] mod tests { … }` (lines 181-287). Here the file ends with the declaration `#[cfg(test)] mod tests;`, and the body (lines 183-286) is `src/sys/release_space/tests.rs`, four columns to the left; the module path and the five test names are the same. For this the compare command prints one added line, `mod tests;`; lines 182 and 287, `mod tests {` and its closing brace, are in neither range. Forced by a written rule of this repository, "Test placement" in `docs/rust/space-conventions.md`: "A src file never carries an inline `#[cfg(test)] mod tests { … }` body; it carries only the declaration, and the body moves to a file named after the module".

One difference is not in a ported file, so the compare command does not print it: `sys` is a public module here, and in the source it is private to its crate. Nothing in this crate calls `sys` yet, and a private module without a caller does not pass a build with warnings denied. It becomes private again when its callers are in this crate.

The tests in `src/tests` are new, and `lib.rs` declares them; no ported file is changed for them. The tests of the source are those of `release_space.rs` (item 8).

A note on `sparse_extents_are_reliable` (`sys/sparse.rs`), which is carried as it is: `true` means that a block with no extent is reported as a hole; bytes that were never written inside a block that has an extent are reported as data.

The arms for macOS and for other platforms are carried as they are. The tests run on Linux only, and the CI of this repository does not build for macOS. The macOS arms were compiled only by a check that is run by hand and is not part of the CI, `cargo check` and `cargo clippy` for the target `aarch64-apple-darwin`; the arms for other platforms were not compiled.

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
