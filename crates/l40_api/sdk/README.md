# Embedded SPACE SDK

Run a Wasm component inside a trusted Rust application. This prototype does
not start a daemon or contact a SPACE cluster. A sandbox has private guest
state but shares the application's process and failure domain. Use a separate
process or VM when the workload requires crash or process-wide OOM isolation.

Only code compiled into the component runs under its policy. The SDK cannot
wrap a native process or intercept calls made by the embedding application.
Keep credentials in the host. Give each session its own sandbox and keep
the shared `Space` client private: anyone with the client can list and open
every sandbox it owns.

## Run a session

The application chooses a trusted component and a fixed endpoint. A sandbox
starts with no access unless the host supplies a grant. This example assumes
a Tokio runtime with timers and I/O enabled.

```rust
use pplx_space_sdk::{Policy, Space, Template};

let space = Space::embedded().build()?;
let prepared = space.prepare(Template::wasm("worker.wasm")).await?;
let grant = Policy::allow_get("https://example.org/status")?;
let sandbox = space.create(&prepared).policy(grant).await?;
let result = sandbox.invoke(b"status").await;
sandbox.delete().await;
let response = result?;
```

For a runnable echo component, run `cargo test -p pplx-space-sdk --doc`.
The [test component](src/tests.rs) also exercises the optional host import:

```wit
package example:worker;

world worker {
    import get: func() -> result<list<u8>, u16>;
    export invoke: func(input: list<u8>) -> list<u8>;
}
```

No other imports are linked. The host makes a GET to the configured HTTPS
URL and returns the body on success. Errors carry a status code: 403 for a
missing grant, 413 for an oversized body, 502 for transport failure, or the
upstream non-success status. The guest cannot set a destination, headers or
credentials. The host must vet the URL and its DNS environment. Do not take
an endpoint directly from an untrusted request. Proxies, redirects, retries
and connection reuse are disabled.

## Lifetime and enforcement

Prepare once and share the artifact within one client. Preparation hashes
the bytes, so changing the content at a path changes the cache key. The
client caches eight compiled components by default. Caller-held artifacts
and live stores can outlive eviction. Compilation runs on blocking workers
with two admission slots; use trusted, bounded artifacts (up to 32 MiB).
Guest execution budgets do not cover compilation or total process RSS.

The registry owns up to 64 live sandboxes by default. `space.get(id)` and
`space.list()` only inspect that registry. Dropping a handle does not end a
session. Call `delete().await` to stop it and invalidate other handles. No
state survives process exit. A trap, execution timeout, oversized guest
result or cancellation after entry retires the instance. Do not blindly
retry an invocation that may have performed an external operation.

Each instance runs one call and admits one waiter. Excess work returns
`Busy`. Defaults are one 64 MiB linear memory, 10 million fuel units and a
five-second deadline per initialization or call, excluding queue time.
Invocation input, output and each response body are limited to 1 MiB. The
output check happens after lifting from guest memory. Use `Limits` to tune
memory, fuel and deadline at creation.

The creation grant is the ceiling. To revoke, await
`sandbox.update_policy(Policy::default())`. Only the original endpoint can
be granted again. The returned revision is installed, not merely accepted.
Each GET checks the current revision, including calls from a queued
invocation. A pending send holds a read lease through response headers,
bounded by a two-second HTTP timeout. A body already in flight may finish
after revocation. Tracing records sandbox ID, revision, operation, decision
and reason without the URL or payload.

Revisions count local changes, not versions from an external policy source.
Applying an older grant after revocation can restore access. If the host
refreshes policy asynchronously, serialize updates per sandbox and reject
stale source versions before calling `update_policy`.

Run `cargo test --locked -p pplx-space-sdk` for the lifecycle, resource and
policy tests. The revocation test uses a loopback TLS server with an
ephemeral certificate and counts requests at the receiving end.

## Compare Rust, JavaScript and Python

Run the [session example](examples/sessions/README.md) from the repository
root with the Rust `wasm32-unknown-unknown` target, Python 3, uv, Node.js
and pnpm installed:

```sh
python3 crates/l40_api/sdk/examples/sessions/run.py
```

Each guest keeps three carts separate while the host revokes one session's
access to a local HTTPS catalog. The interpreter guests use test-only
limits. On Linux, add `--bench` to compare the cost of keeping 300 sessions
resident with serving the same number in groups of 15. The copy-on-write
control alone needs more than 4 GiB of free memory.

## Measure a minimal component

On macOS or Linux with `ps`, run the opt-in test by itself:

```sh
SPACE_SDK_BENCH=1 cargo test --release --locked -p pplx-space-sdk --lib \
  tests::measure::embedded_cost -- --exact --ignored --nocapture
```

Record the CPU, OS and Rust toolchain with the output. The harness times
uncached preparation on fresh clients (excluding engine construction),
creation from prepared code, the first call and repeated calls. RSS is a
process snapshot before, during and after 64 live instances, including
allocator retention. It is not a per-guest memory guarantee.

The same synthetic counter runs with and without a GET at concurrency one
and eight. The loopback case includes a new TLS connection, a serial test
server and a one-byte response. It measures that complete path, not the
cost of the authorization check alone.
