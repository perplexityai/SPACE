# Isolating sessions in a long-running worker

**Status: proposal.** A worker should prepare a Wasm component once and
create a private instance for each session it is actively serving. The
application owns durable session state. SPACE owns the live instance and
checks its grants when the guest calls the host.

An agent worker may serve hundreds of conversations while only a few have
work ready. Keeping an interpreter alive for each idle conversation ties
memory use to the size of the backlog. In a synthetic Python workload,
holding 300 sessions with 64 KiB of state each took 1,004 MiB. When the
worker processed them in groups of 15, no group exceeded 365 MiB at the
sampling points. Creating an instance and loading its state from memory
took 0.42 ms at the median. The cost that could change this decision is
restoring real application state.

## Decisions requested

1. Bound the number of live instances separately from the number of
   logical sessions. Start with explicit deletion when work ends. Add an
   idle cache only if restoring state proves expensive.
2. Put session-specific logic inside the component. Keep scheduling,
   authentication, persistence and access to external resources in the
   trusted host.
3. Keep the current resource limits until the SDK can account for a
   component's aggregate memory use. The interpreter experiments below
   do not justify raising defaults for every guest.

## Where the isolation boundary goes

Consider a tool service that handles requests in one event loop. Today,
two handlers can reach the same module globals, credentials and client
objects. Allocating a new request object does not restrict what a handler
can access. Running a complete web server per session would duplicate
the server and its connection management.

Instead, the service keeps its HTTP routes and dispatches the operation
to a component. A connector can build a request in the guest while the
host owns the destination and credentials. For an agent, the guest can
choose the next tool and update conversation state. The host must
authorize any resulting action, including actions it takes in response
to guest output. Otherwise a guest can bypass a restricted import simply
by asking the caller to perform the same operation.

### One worker, many sessions

1. **Prepare at startup.** The host selects a trusted artifact and calls
   `Space::prepare` once per version. Share the resulting `Prepared` handle
   within that client. Keep tenant data, credentials, live connections
   and per-session randomness out of the initial image.
2. **Admit work.** The scheduler claims a session, loads its last committed
   state and resolves the grant from authenticated identity. Call
   `space.create(&prepared).policy(grant).await`. If capacity is exhausted,
   leave work queued rather than running it outside the sandbox.
3. **Run the session.** Pass state and inputs to `sandbox.invoke`. Reuse
   the same instance across related calls while the session is active.
   The guest can retain private state between calls. It cannot select a
   different session's grant.
4. **Checkpoint and release.** The guest returns application state through
   its output protocol. The host validates and commits that state before
   acknowledging work. Arrange for `sandbox.delete().await` on completion,
   failure and cancellation. Dropping a handle leaves the registry entry
   alive. Never hand a used instance to another session.

The application must prevent concurrent owners from committing conflicting
updates. A worker crash loses guest memory. Resume from a committed
checkpoint with a fresh grant, and reconcile external side effects before
retrying. Deleting a sandbox cannot undo a request already sent.

### What the worker actually shares

Preparation shares compiled code. Each creation still constructs a
Wasmtime store and instantiates the component. Packaging an interpreter
can move imports and other common initialization into the artifact.
`prepare` does not capture a running application or clone an arbitrary
Python heap.

On Linux, [Wasmtime can map eligible initial memory pages copy-on-write](https://docs.rs/wasmtime/52.0.1/wasmtime/struct.Config.html#method.memory_init_cow).
Instances can read the same physical pages until they write to them.
Initialization code, allocator activity and mutations can all make pages
private. A large read-only image can therefore be cheap to share, while
a small input that touches many objects can be expensive.

## What the SDK enforces

The [Rust SDK](../../../crates/l40_api/sdk/README.md) exposes byte-oriented
invocation and one optional import: a GET to a fixed HTTPS endpoint chosen
by the host. The default is no access. Initializers have no network grant.
The [policy implementation](../../../crates/l40_api/sdk/src/policy.rs)
checks each GET against the current grant, bounded by the creation grant.
Revocation waits for pending sends to reach response headers. A response
body already in flight may still arrive. The host must reject stale policy
updates so an older decision cannot restore revoked access.

In each language, sessions A and B could fetch prices and C
could not. After revoking A, only B could fetch prices. The loopback TLS
server counted exactly three requests across the two rounds. The carts
remained independent, a deleted handle failed and a replacement started
with an empty cart.

General egress and file access are proposals. A file operation would need
a host-owned, session-scoped root, explicit rights and enforcement when
the operation occurs. A guest-supplied path alone conveys no authority.
The current SDK links no filesystem or general socket imports. It cannot
mediate code still running in the host. Workloads requiring a separate
process failure domain or a full OS should use a stronger boundary such
as a microVM.

## What the experiment shows

The same order assistant ran as compiled Rust, JavaScript in QuickJS and
Python in a packaged interpreter. It decoded JSON, updated a cart and
computed a quote from a host-supplied price list. The native control ran
the same Python session logic in ordinary objects in one interpreter.
It gives a lower bound for local work, not a comparison with a deployed
web service.

| Implementation | Prepare once | Create | First add | Later add | HTTPS quote |
|---|---:|---:|---:|---:|---:|
| Rust | 81 ms | 26 µs | 6 µs | 1.4 µs | 278 µs |
| JavaScript | 1.03 s | 53 µs | 58 µs | 11.7 µs | 302 µs |
| Python | 5.10 s | 189 µs | 184 µs | 8.5 µs | 365 µs |
| Native Python | — | 0.08 µs | 1.7 µs | 1.6 µs | — |

Preparation includes reading and compiling the component in a fresh
process. It excludes building the artifact. A later local Python call
cost about 7 µs more than the native control. A quote included a fresh
loopback TLS connection, so its latency cannot isolate the policy check.
The native control used a stub for prices.

### Sharing helps, but residency determines the budget

The table reports total process proportional set size (PSS) in MiB.
The live-session columns follow local turns. The last column follows
a quote and a distinct 64 KiB ASCII state field per Python session.
For native Python, the prepared column is the interpreter baseline.

| Configuration | Prepared | 15 live | 100 live | 300 live | 300 with state |
|---|---:|---:|---:|---:|---:|
| Rust | 17 | 18 | 158 | 563 | — |
| JavaScript | 64 | 67 | 190 | 629 | — |
| Python | 334 | 354 | 444 | 906 | 1,004 |
| Python, copy-on-write off | 331 | 516 | 1,656 | 4,255 | 4,263 |
| Native Python | 17 | — | 17 | 17 | 36 |

Copy-on-write saved 3,259 MiB (76%) at 300 stateful Python sessions.
Native Python still used far less memory than isolated instances.
After deleting all 300 Python instances, the Wasm process retained
467 MiB, including prepared code and allocator memory. An empty registry
does not mean memory has returned to its startup level.

In a separate run the worker loaded state first, served 15 sessions,
deleted them and repeated for 20 groups. The first group used 363 MiB
and the last used 363 MiB, compared with 335 MiB prepared. Creation plus
the first state-loading invocation took 419 µs p50 and 548 µs p95. These
times exclude storage reads, policy resolution and queueing. The two
experiments differ in operation order and measure residency, not 300
simultaneous requests.

### Page size changes the result

The test VM used 4 KiB base pages with transparent huge pages set to
`always`. Disabling huge pages only for the benchmark process changed
PSS after 300 local sessions from 563 to 26 MiB for Rust, 629 to 124 MiB
for JavaScript and 906 to 628 MiB for Python. The default Rust process
reported 538 MiB in anonymous huge pages. Dividing a single run's PSS by
the session count would give a misleading estimate for another kernel.

## Evidence limits and next test

The original measurements used the SDK at `5fddb0cd25ee`. The test
raised client capacity from 64 to 300. Rust ran with the
default guest limits. QuickJS needed three linear memories instead of one.
Python needed 38 core instances instead of 16. These are internal Wasm
resources within one sandbox. The no-sharing control also raised Python
startup fuel from 10 to 12 million; the call budget stayed at 10 million.
The [runtime](../../../crates/l40_api/sdk/src/runtime.rs) limits bytes
per memory, so increasing the memory count alone would weaken the bound.

The interpreter builds stubbed WASI. This demonstrates the selected
handlers, not compatibility with arbitrary Python packages, Node.js APIs
or a complete framework. The [session example](../../../crates/l40_api/sdk/examples/sessions/README.md)
now includes all three guests and the native control. Its interpreter
overrides are confined to the test binary.

The next comparison should replay a representative agent turn and a
connector request through both the native service and the isolated
handler on the target kernel. Include checkpoint reads and writes,
policy refresh, cancellation and retries. Measure CPU per completed
request, tail latency, peak cgroup memory and memory after repeated
create/delete cycles. Keep the bounded design unless restoring state
accounts for enough of the latency budget to justify retaining idle
instances.

### Measurement method

To repeat the comparison on Linux, run from the repository root with
more than 4 GiB free and the example's build tools installed:

```sh
CARGO_PROFILE_RELEASE_LTO=false CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 \
  python3 crates/l40_api/sdk/examples/sessions/run.py --bench --small-pages
```

The host was an Apple M5 Max running an ARM64 Linux 7.0.14 VM with 18
vCPUs. The release build used Rust 1.100.1, Wasmtime 52.0.1, four Tokio
worker threads, 16 codegen units and no LTO. The guests used
`wit-bindgen` 0.57.1, `componentize-qjs` 0.4.5 and `componentize-py` 0.26.0.
The native control used CPython 3.11.2.

Each configuration ran in three fresh processes. Tables report medians
across runs; latency cells use each run's p50. Each density run created
300 instances serially, performed one first and ten further adds per
instance, then issued 300 sequential quotes. The Python test checked
each retained field's ID and length. PSS came from Linux
`/proc/self/smaps_rollup` at phase boundaries. It apportions shared pages:
at 300 local Python sessions RSS was 2,323 MiB for 906 MiB PSS. Neither
sample measures peak memory during compilation or execution.
