# pplx-space-lsmt-file

Parts of the file layer of an LSMT (log-structured merge tree) block image. The crate holds three parts so far. `sys` has the calls that differ by platform: starting writeback of a file range, direct I/O, dropping a file range from the page cache, releasing the storage of a file range, and whether unwritten ranges are reported as holes. `aligned_buffer` has `AlignedBuffer`, a heap buffer whose address is aligned, as direct I/O needs. `error` has `FileError`, the error type of the crate.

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
6. Import order (`page_cache.rs`, line 26; `release_space.rs`, lines 69 and 97; `aligned_buffer.rs`, line 1). Each of these `use` lists is in the order that `rustfmt` gives. Forced by `cargo fmt --check`.
7. The doc comment of `to_off_t` (`sys.rs`, lines 90-91) says that the function refuses any value above `i64::MAX` on every target. The source says that the error is "only reachable on targets with a 32-bit `off_t`". That is not so: on x86_64 any `u64` above `i64::MAX` reaches it, and the tests of this crate do. The code is the same.
8. The tests of `release_space.rs` are in a file of their own. The source has them in the file, in `#[cfg(test)] mod tests { … }` (lines 181-287). Here the file ends with the declaration `#[cfg(test)] mod tests;`, and the body (lines 183-286) is `src/sys/release_space/tests.rs`, four columns to the left; the module path and the five test names are the same. For this the compare command prints one added line, `mod tests;`; lines 182 and 287, `mod tests {` and its closing brace, are in neither range. Forced by a written rule of this repository, "Test placement" in `docs/rust/space-conventions.md`: "A src file never carries an inline `#[cfg(test)] mod tests { … }` body; it carries only the declaration, and the body moves to a file named after the module".
9. The attribute `allow(dead_code)` is left out twice (`aligned_buffer.rs`, lines 49 and 55, on `len` and `is_empty`). Forced by a written rule of this repository: the hard rules of `docs/rust/error-handling.md` do not allow that attribute. Both functions are public, so nothing warns without the attribute.
10. Comments and blocks of the unsafe code (`aligned_buffer.rs`, lines 38, 78, 84-86 and 105). Each of the four `unsafe` blocks has a `// SAFETY:` comment, and the block of `as_ref` and the block of `as_mut` are two blocks each, one for the pointer offset and one for the slice. Forced by `cargo clippy` with warnings denied: the workspace lints `undocumented_unsafe_blocks` and `multiple_unsafe_ops_per_block`. The calls and their arguments are the same.
11. The tests of `aligned_buffer.rs` are in a file of their own, by the rule of item 8. The source has them in `#[cfg(test)] mod tests { … }` (lines 112-170). Here the declaration `#[cfg(test)] mod tests;` stands in the file, and the body (lines 114-169) is `src/aligned_buffer/tests.rs`, four columns to the left; the module path and the five test names are the same. Lines 113 and 170, `mod tests {` and its closing brace, are in neither range.
12. Two lines of those tests (`aligned_buffer.rs`, lines 158 and 162): `assert!(….is_err())` is `….unwrap_err()`. Forced by `cargo clippy` with warnings denied: the workspace lint `assertions_on_result_states`. Both forms fail the test when the call returns `Ok`.
13. One more declaration at the end of `aligned_buffer.rs`: `#[cfg(test)] mod port_tests;`. The tests in `src/aligned_buffer/port_tests.rs` are new. They are a child of the module because one of them sets a private field.
14. A new buffer is zeroed (`aligned_buffer.rs`, lines 1 and 38). `AlignedBuffer::new` calls `alloc_zeroed` where the source calls `alloc`, and the import list names it. This is a fix of the source, and no check of this repository forces it. In the source `new` does not initialise the bytes, and `as_ref`, a safe function, gives them out as `&[u8]`: safe code can read memory that was never written, which is undefined behaviour. For a caller the difference is that the bytes it did not write read as zero; a caller that writes the buffer before it reads it sees no difference. The `// SAFETY:` comments of item 10 say that the bytes are initialised. The test `a_new_buffer_reads_as_zeros` in `src/aligned_buffer/port_tests.rs` checks it with a test allocator whose memory is not zero.

Two differences are not in a ported file, so the compare command does not print them. `sys` is a public module here, and in the source it is private to its crate. Nothing in this crate calls `sys` yet, and a private module without a caller does not pass a build with warnings denied. It becomes private again when its callers are in this crate. `AlignedBuffer` is in the public module `aligned_buffer` of this crate; in the source it is in another crate, `storage-util`, which also exports the name at its root.

The tests in `src/tests` are new, and `lib.rs` declares them; no ported file is changed for them. The tests of the source are those of `release_space.rs` (item 8) and of `aligned_buffer.rs` (item 11).

`error.rs` is not ported. The source passes its errors up as `anyhow::Error`, and `bazel/rust_error_policy_test.py` refuses that type in a library crate. `FileError` is the type that takes its place in the changes that follow; nothing uses it yet. One difference for a caller: `{:#}` prints the error and not the chain of its causes, which `anyhow` prints; `source()` gives the causes.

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
