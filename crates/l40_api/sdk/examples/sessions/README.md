# Isolated order sessions

Can a worker reuse one compiled component without sharing a cart or an
access grant between customers? This example runs the same sequence of
orders in [Rust](rust/guest.rs), [JavaScript](worker.js) and
[Python](worker.py). Each guest implements [one interface](worker.wit).
The [host](../../src/tests/sessions.rs) sends JSON requests and checks every
reply against the expected turn number, result and cart.

## Run all three guests

Use a macOS or Linux checkout with the repository's Rust toolchain,
Python 3.11 or later, uv, Node.js and pnpm. The first build needs access
to the package registries. Install the Rust target once with
`rustup target add wasm32-unknown-unknown`, then run from the repository root:

```sh
python3 crates/l40_api/sdk/examples/sessions/run.py
```

The runner builds the components and a release-mode SDK test binary.
Each guest runs in a fresh host process. Look for three verified HTTPS
requests and zero live sessions at the end of each run.

| Session | Cart | First quote | After revoking A |
|---|---|---:|---:|
| A | 2 apples | 250 cents | 403 |
| B | 3 pears | 675 cents | 675 cents |
| C | 2 apples | 403 | 403 |

The host grants A and B access to a loopback price catalog. C starts
without a grant. Counting requests at the server verifies that denied
calls never reach it. After deleting A, the host checks that its old
handle fails and a replacement starts with an empty cart.

Rust uses the SDK defaults. QuickJS needs three linear memories and the
packaged Python interpreter needs 38 core instances. Python gets 12 million
fuel units for startup on macOS and in the copy-on-write control; calls
retain the 10 million default. These overrides exist only in test builds.
Both interpreters stub WASI. The example runs handlers, not a web server,
and exposes no filesystem or general socket access.

## Compare residency on Linux

Allow more than 4 GiB of free memory plus build headroom. The benchmark
reads `/proc/self/smaps_rollup` and runs the demos first. To use the release
settings from the [session RFC](../../../../../docs/space/rfcs/2026-12-31-embedded-wasm-sessions.md):

```sh
CARGO_PROFILE_RELEASE_LTO=false CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 \
  python3 crates/l40_api/sdk/examples/sessions/run.py --bench
```

- **Density:** Create 300 sessions serially. Each receives 11 local adds
  and a quote over a fresh TLS connection. Python also loads and rechecks
  a unique 64 KiB field per session. Compare `prepared`, `live300`,
  `quoted`, `state64k` and `deleted`.
- **Bounded:** Load state first, serve 15 Python sessions, delete them
  and repeat for 20 groups. Compare the largest `wave` sample with
  `state64k`. The `create + load64k` timer starts with the input in memory.
- **Copy:** Repeat Python density with Wasmtime initial-memory
  copy-on-write disabled. The [native control](native.py) runs the same
  [session logic](session.py) as ordinary objects in one interpreter with
  a local price stub. It measures neither isolation nor TLS.

Add `--small-pages` to repeat each guest's density run with transparent
huge pages disabled for that process only. This requires a C compiler.
Compare PSS in KiB, which apportions shared pages, and check the swap
and anonymous huge-page counts. Discard runs with nonzero swap because
PSS excludes pages swapped out. These are process samples at phase
boundaries, not peak memory or a test of 300 concurrent requests.
