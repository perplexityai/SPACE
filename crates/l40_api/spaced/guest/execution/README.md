# Guest execution service

`pplx-space-spaced-guest-execution` owns the guest daemon's process and filesystem
implementation. `pplx-space-spaced-guest-server` is its production consumer and
delegates through the existing generated `Process` and `Filesystem` service
contracts. Requests, responses, streams and failures retain their protobuf/Tonic
representation. The daemon owns guest readiness, listeners, host communication,
cgroup initialization and the overall shutdown deadline.

The guest bridge and worker schemas live in `pplx-space-spaced-guest-protocol`.
This service is distinct from `execution/common`, which describes portable
sandbox runtimes and execution metadata.

## Embedding without the guest daemon

An authorized Unix caller can construct one `ExecutionService` per isolation
boundary with `ExecutionService::with_config`. Keep that instance across
transport reconnects: a new instance has no record of the old commands.
This path needs no guest server, listener, SSH setup or guest provisioning.
It still uses the generated traits in
`pplx_space_spaced_guest_protocol::proto::bridge_guest` and Tonic messages.

| Caller needs | In-process call | What the caller still owns |
| --- | --- | --- |
| Account and launch defaults | `launch_defaults` or `discover` | Authorize the account and choose the shell and arguments. The embedding supplies platform capabilities. |
| A command and its output | `Process::start`, then `Process::connect_process` with the original process ID and journal cursor | Persist the handle and delivery cursor. Per-stream byte offsets are not reconnect cursors. A missing record is not permission to launch again. |
| File-only browsing | `filesystem_service()`, then `Filesystem::stat_info` with `resolve` or `Filesystem::walk` | Check `resolved`, consume the terminal walk summary and enforce access at open time. A resolved name is not an authorization token. |
| A streamed upload with permissions | `write_file` with `write_opener(open, Some(mode))` | Select a supported mode and replacement semantics. Appending cannot set a new mode. |

The caller authenticates requests and supplies isolation for both children
and file operations. Direct file access uses the embedding process's rights;
restricting a child alone does not restrict its parent. Linux restricted
mode requires identity workers. Close admission with `close` and await
`drain` when retiring the instance, not on a client disconnect.

## Offline macOS commands

For a single approved workspace, construct `SeatbeltPolicy::new` on a blocking
thread with the project, read-only directories and exact executable paths.
Pass it to `ExecutionService::with_mac_launcher` with the current account.
Use the canonical project directory as cwd, a canonical absolute program,
and `clean_env: true`. The service supplies login defaults. It rejects extra
environment entries, alternate accounts, background mode, PTYs and attached
commands. Omitting the launcher selects ordinary **unconfined** execution.

The profile grants project writes, input reads, system runtime access and
execution of the named programs. It grants no network access. A shell can
interpret arbitrary code within those rights. The caller must authorize the
command, keep granted paths stable and exclude sensitive or overlapping
resources before constructing the policy. Use a new instance when grants
change. Existing children retain their old profile.

The start event means the system wrapper spawned, not that the requested
program ran. Consume stderr and the terminal event even after a successful
start. Never retry a wrapper failure directly. Do not expose the direct
filesystem service as a confined file API. This mode neither owns detached
descendants after shutdown nor mediates network destinations.

## Rust API compatibility

This embedding API is experimental and has no Rust source-compatibility promise
across revisions. Independent consumers must pin a revision and adapt when
upgrading, including configuration literals and exhaustive error matches. The
[service versioning policy](../../../../../docs/versioning.md) does not cover Rust
crate APIs. A stable external API, including supported configuration construction
and error evolution, requires a separate crate-level policy before stabilization.

## Optional Linux confinement

Set `ExecutionServiceConfig::confinement` to `ConfinementMode::Fixed(profile)`
for a local profile or `HostManaged` to wait for the host. The default
is `Disabled`, which preserves existing behavior.
An empty profile denies launches and file reads and writes. Both enforcement
levels require restricted non-root identities and a matching worker. Older
workers reject the new launch modes.

Both modes use [the policy decision crate](../../../../l10_foundation/policy/decision)
for explicit requests. It checks the initial executable and absolute
file paths, including every batch entry and both sides of a rename, before
dispatch. A denied path leaves earlier entries untouched. The check is lexical:
the worker must still enforce the open or mutation. A later filesystem error
does not roll back a batch. The daemon supplies allowlists only; the library's
`AskUser` decision is not an approval or a way to prompt from the guest.

| Launcher policy | Landlock ABI 3 or newer | Missing, disabled or older Landlock |
| --- | --- | --- |
| `--confine` (default `LandlockPolicy::Required`) | Landlock | Refuse startup |
| `--confine --best-effort` (`LandlockPolicy::BestEffort`) | Landlock | Warn and use RPC checks only |

Check `ExecutionService::confinement_state()` for `Disabled`, `Pending` or
`Active(level)`. Invalid grants, permission errors, and failures to
create, populate or enter a supported ruleset never trigger a downgrade.
Restart on an upgraded kernel to pick up the stronger enforcement.

**RPC-only is not a boundary for untrusted code.** It checks the initial
executable and account, plus read, upload and batch-write requests. Once an
allowed interpreter starts, its own file access and child launches are governed
by ordinary OS permissions. Use required mode when that distinction matters.
RPC-only file requests require absolute paths without `..` or symlinks. The
worker uses Linux `openat2` and pins write parents through `/proc/self/fd`.
RPC-only writes require a writable parent directory: appends may create a
file and overwrites may rename a temporary sibling. An exact file grant
alone permits reads but cannot authorize those directory changes.
Protect grant roots, mount topology and executable paths throughout the
service lifetime. Mkdir, remove and rename are refused in this mode.

- Use absolute paths that exist at startup. Grants are additive: a read-only
  child cannot narrow a writable parent. Protect the guest filesystem, grant
  roots and symlink targets during startup and on restart. Landlock binds
  grants to objects, not future replacements at the same path.
- Grant reads for executables, shared libraries and runtime data. Grant
  execution separately for programs and their ELF or script interpreters.
  Use `execute` (`--execute`) for exact regular files. Use `execute_roots`
  (`--execute-root`) for a file or an entire directory, including programs
  added later. Supply the real path: executable roots reject symlink components.
  A writable executable tree lets its writers supply new programs. In RPC-only
  mode the child rejects symlinks on a tree-authorized path before exec.
  This check and exec are separate: keep the tree immutable. Only a separately
  named exact program may use a trusted alias. Use required mode for untrusted workloads.
  Initial launches require an absolute path, with no PATH search. Under Landlock descendants
  inherit kernel restrictions, not the launcher's string comparison.
- File contents and mutations go through confined workers. Metadata, listing,
  watch creation and change tracking are unavailable under this profile, as
  are attached helper processes such as SFTP. Login shells need their own
  execute grant. The supervisor does not enter the ruleset.

This trusts the guest kernel, daemon, worker and launcher. It does not confine
unrelated services, revoke open descriptors, hide all metadata, filter network
traffic or authorize code interpreted by an allowed program. A loader or
interpreter can run code it can read; keep executable inputs and libraries
outside writable trees. Changing a profile requires replacing the service
and draining old workloads. Existing processes cannot acquire new grants.

### Launching a confined guest daemon

Only a trusted guest launcher should supply the following arguments. For
example, on an x86-64 glibc image with a pre-created writable workspace:

```sh
spaced-svc --confine \
  --read-only /bin/sh --read-only /lib --read-only /lib64 \
  --read-write /work \
  --execute /bin/sh --execute /lib64/ld-linux-x86-64.so.2
```

Adapt the runtime paths to the image. This example grants a shell, not an
allowlist of shell commands. The launcher fixes the account to
`default_operation_user` (`user` in the daemon). Process starts, attached
shells and file operations cannot switch to another account. The guest
account database supplies its UID, primary group and supplementary groups;
protect it for the service lifetime.

Check the running kernel before opting in. The catalog's x86-64 Linux
6.18.44 image supports the required ABI; Linux 6.1.155 does not, even with
Landlock enabled. Keep the flags on rollback: an unsupported daemon must
reject them rather than serve unconfined. Removing the flags explicitly
disables confinement. No template or execution environment opts in by default.

### Configuring a sandbox from spaced-host

Start the Linux daemon with `--require-confinement` instead of `--confine`.
Readiness allows the control connection; process starts and file access stay
closed until the trusted host calls `SpacedHostClient::configure_confined_guest`
with a profile and a nonzero generation. This mode requires disabled SSH and
privilege elevation. Disable any live SSH grant in a separate access update
before installation. Access-only reconciliation can confirm those disabled
settings independently, but cannot install a profile or unlock execution.
Retry installation with the same profile and profile generation, even if
the manager has since advanced its access generation.
Recreate the sandbox to change its ceiling. Reapply after a daemon restart;
do not reuse the old acknowledgement.

Set `StartProcessOptions::confinement` to a `LaunchConfinement` with the
returned acknowledgement and optional narrower profile. Use the same
`start_process_stream_with_options` call for every launch. Both profiles
must explicitly set `allow_rpc_only` to accept a guest without Landlock.
A stale generation, a different daemon or an unexpected level fails the
launch. Wire grants must be within the sandbox grants for the requested
operation. The daemon retains one descriptor per managed grant (at most 256).
Exact grants reuse the installed object. Descendants resolve beneath that
descriptor without following symlinks. Keep the same idempotency key and
ordered limits on retries.

Only enable per-launch limits on routes whose minimum versions preserve
`StartRequest.confinement` across every hop, including the manager and host.
The same prerequisite applies to `execute_roots` on both configuration and
launch. Older peers can silently discard those grants, narrowing access;
the acknowledgement does not echo individual grants. The host checks guest
support on the dispatch connection; this cannot detect an older host.
Disable confined traffic before rolling back to an incompatible version.
Starts without limits and standalone file operations use the sandbox
ceiling. Keep file, control and reconnect access away from narrower callers.

### Cloud sandbox configuration

Native create accepts an immutable `guest_config.confinement`. For example,
this fragment permits reading and launching `/opt/tool` and writing under
`/work`. On a Landlock guest, add the program's runtime dependencies,
including read and execute grants for any script interpreter or ELF loader.

```json
{
  "guest_config": {
    "confinement": {
      "read_only": ["/input", "/usr/lib", "/opt/tool"],
      "read_write": ["/work"],
      "execute": ["/opt/tool"],
      "minimum_level": "rpc_only"
    }
  }
}
```

Native read grants do not imply execution. Use `execute_roots` for executable
trees. Omitting the profile preserves ordinary behavior; an empty profile
grants nothing. SSH and elevation stay off. Recreate the sandbox to change
the profile. Normal boot selection applies: a warm pool member, a template
base snapshot or a cold boot can all supply a managed guest. A disk fork of
an existing tenant sandbox is not a template base snapshot and is unsupported.

`minimum_level` describes coverage, not the kernel mechanism. The default,
`rpc_only`, permits checks of the initial executable and spaced's file RPCs.
A permitted shell or interpreter can still run other programs and modify
files outside the grants at this level. Use `process_tree` to require
filesystem enforcement on descendants too. Neither mode filters arguments.
The Linux guest uses Landlock whenever available, even for the lower minimum.
Only an unsupported probe permits fallback, never an invalid path or an
installation error. A strict guest stays closed if enforcement is unavailable.

Start, resume and restore do not wait for a confinement RPC. A resident guest
keeps its installed profile. A new daemon refuses process and file requests
until the manager delivers the profile through reconciliation or replay.
VM activation can therefore precede the first successful command. Inspect
`GET /v1/sandboxes/{id}/guest-config` for `confinement_level` (`rpc_only` or
`process_tree`). This reports the last matching acknowledgement, not a live lease.
Neither a running VM nor an access-only `applied` response proves installation.
Maintenance can finish before first delivery. In that case the managed daemon
still refuses launches and file requests until desired-state reconciliation
installs the profile.
For narrower launches verify the current daemon acknowledgement as described
above.

Stop submissions with a formerly unknown `confinement` key and drain queued
creates before upgrading admission or workers. Record their outcomes: even
a completed request can fail to replay after parsing or fingerprint changes.
Recover the original operation or sandbox before retrying with a new key.
Deploy compatible control planes, managers, hosts and guests first. Older
consumers may ignore the profile. Qualify a dedicated Linux guest on
Firecracker or Cloud Hypervisor by template name and full
digest only if every environment twin uses `--require-confinement` across boot,
restart, restore and guest update. Placement can select another twin of the
same build, so new twins must meet that contract before becoming eligible.
Cloud Hypervisor needs an explicit catalog binding to a Linux guest.
Windows and macOS have no confinement backend, including RPC-only mode.
The flag requires host configuration, not Landlock. Before enabling a build,
replace any older donors and base snapshots. Capture them in managed mode
before the first profile is installed, never from a tenant sandbox. Reserve
these builds for requests with a profile: a managed guest without one stays
closed.

Set the same `SPACE_CONFINEMENT_TEMPLATE_BUILDS` list on create executors
first, then on admission workers. Missing admission configuration skips warm
reservations. Missing executor configuration rejects even a reserved create.
To roll back, stop new confined creates, drain queued requests and retire
confined sandboxes before downgrading any component.

### Narrowing a launch in an embedded service

Call `ExecutionService::restrict_launch` off the async runtime with a second
complete allowlist, including runtime dependencies. The resulting
`LaunchRestriction` cannot start a process. Pass it to the same service's
`start_restricted` to check both executable lists and assign a process ID.
The child enters both Landlock rulesets. Sibling permissions are unchanged.

Allocate keys service-wide and reuse the same restriction and key for
retries. Detached output beyond each
record's guaranteed share competes for the service's byte budget. Keep a
reader attached for lossless delivery; a lagged cursor is not a reason to
rerun a command. Use separate services for independent resource budgets.

Without a configured base, construction fails. An RPC-only base requires
explicit best effort on the launch too: only initial admission is narrowed,
not what the program can do once started. Check `confinement_level()`.
Grant paths must be trusted when preparing either profile. This handle
exposes no filesystem, attach or control methods. Standalone file requests
still use the service profile; do not give restricted callers the service
or its file handle.

## Guest process requirements

- Linux identity workers require `ExecutionServiceConfig::worker_executable`.
  Select a trusted native ELF artifact with `WorkerExecutable::open(absolute_path)`;
  the service never infers the hosting application's executable. The opened inode
  stays pinned across path replacement. The caller must protect its contents,
  loader and libraries; file validation and the protocol handshake do not establish
  trust. The caller needs read access for ELF inspection as well as execute
  permission at launch; execute-only files are insufficient without a read-access
  override. Scripts are unsupported. Linux `/proc` must be mounted.
- The daemon explicitly selects its running executable and dispatches worker mode
  before application initialization. Other hosts can build the dedicated worker
  with `cargo build -p pplx-space-spaced-guest-worker` and select the resulting
  `spaced-filesystem-worker` binary. It runs worker mode only and requires an
  execution service's inherited channel and identity configuration.
  The standalone build has telemetry disabled by default. Add `--features otel`
  (or `--features datadog`) when building the worker to enable its exporters.
  Host features and forwarded environment variables cannot enable exporters in
  a separately built worker that lacks them.
- Execution and daemon constructors return typed errors. Missing worker
  configuration fails construction; incompatible worker protocols fail startup
  without dispatching filesystem operations. IdentityWorkers on non-Linux returns
  an error; Direct remains the non-Linux default. The daemon validates its
  executable during construction: an unreadable or invalid `/proc/self/exe`
  intentionally fails startup before readiness, rather than deferring that
  failure to the first filesystem request.
- Linux identity workers require the daemon's privilege to install the requested
  OS account's groups and IDs; an unprivileged worker host is unsupported. Direct mode
  runs filesystem syscalls with the daemon's credentials; its `user` selects path
  interpretation and ownership handling, not impersonation. Neither mode creates
  a filesystem sandbox. The daemon runs inside the guest's isolation boundary.
- Linux execution services default to `IdentityPolicy::Restricted`. This requires
  identity workers and a root launcher with effective `CAP_SETUID` and `CAP_SETGID`;
  Direct mode and insufficient launcher privileges fail construction. This
  preflight checks current authority; securebits, capability bounding sets and
  executable attributes may remove required authority across exec, in which case
  worker startup fails closed before serving operations.
  Command children and filesystem workers install the account's real, effective,
  saved and filesystem IDs and supplementary groups. They clear effective,
  permitted, inheritable and ambient capabilities and set `no_new_privs`, preventing
  set-ID and file-capability executables from granting additional authority.
  Accounts resolving to UID 0 are rejected with `FailedPrecondition` for both
  process and filesystem calls: root retains ownership and signal authority even
  without capabilities. Primary and supplementary groups, including GID 0, are
  preserved: callers must provision accounts whose group-based access is appropriate
  for the workload. Process children enter their working directory only after the
  drop, enforcing the account's access to every ancestor. The capability
  bounding set is retained as a ceiling; it grants no active capabilities.
  Only child credentials change, before worker threads or command exec. Custom
  entrypoints must dispatch worker mode before starting threads; restricted
  workers reject startup if another thread already exists.
- By default the daemon selects `IdentityPolicy::Guest`, retaining its existing
  account switching, root authority and executable privilege semantics.
  On Linux, `--confine` selects `IdentityPolicy::Restricted` instead. Other
  platforms retain Guest/Direct defaults. Restricted is a Linux-only policy;
  neither policy restricts reachable paths or replaces caller-provided isolation.
  Changing policy requires constructing a new execution service. Use a worker
  built with the same library: older worker protocols are rejected before dispatch.
- Native callers can use `launch_defaults` for an authorized account's home,
  default working directory and login shell. These are account facts, not a
  check that the executable exists or that a launch is permitted.
- Native callers use the generated `Process` trait and the owned, cloneable
  `FilesystemHandle` returned by `filesystem_service()`, which implements the
  generated `Filesystem` trait and has an inherent `write_file`. Unary calls
  check the existing protobuf message-size limits. Payload-bearing calls share
  the same weighted capacity with gRPC; filesystem mutations retain admission
  through owned execution and cleanup, including after caller cancellation.
  Native callers remain responsible for allocations made before calling the service.
  Oversized messages return `OutOfRange`; exhausted payload capacity returns
  `ResourceExhausted`. Use `pplx_space_common_grpc::is_refused_before_start`
  to identify refusal before execution rather than parsing error messages.
  An error without that marker does not establish that retrying is safe.
  [Payload metrics](../../../../l10_foundation/grpc/metrics/src/payload.rs) distinguish transport and
  handler admission decisions and measure slots retained after observed
  cancellation until their final release. Handler acquisition includes normal
  native calls; it must not be treated as evidence of a lost transport permit.
- The daemon registers `filesystem_grpc_service()` and `process_grpc_service()`
  to retain predecode protection. Handlers reuse that admission without charging
  twice. Native calls cannot install predecode protection retroactively.
- Native uploads use `ExecutionService::write_file` with
  `Request<impl Stream<Item = Result<WriteRequest, Status>> + Send>`, or the same
  method on `FilesystemHandle`. Both use the same service state.
  The stream starts with `Open`, then yields `Data` messages using the existing
  protobuf types. It shares gRPC's upload path, admission, per-message size checks
  and bounded relay. Admission precedes the first poll; EOF completes the write.
  Input errors and dropped callers use the same cancellation and partial-write
  semantics as gRPC. Borrowed streams and streams without `Unpin` are supported.
  Each native wait for input, including `Open`, has a 30-second idle timeout,
  configurable through `ExecutionServiceConfig::native_upload_idle_timeout`.
  Zero gives pending input no grace period; it does not disable the timeout.
  Config struct literals must supply this field or use `..Default::default()`.
  Expiry returns `DeadlineExceeded` and cancels the upload. Execution backpressure
  is not input idle time; gRPC retains its existing transport behavior. Callers
  can additionally bound total upload duration with `tokio::time::timeout`.
  Cancellation can retain capacity until cleanup settles and does not undo append
  effects or establish that a fresh-key retry is safe.
  After an upload reserves its idempotency key, a stalled upload also blocks
  retries for the same user and key. Each admitted retry holds its own payload
  slot while waiting, for up to the retention window.
- `configure_process_env(EnvMap)` replaces defaults for future process starts;
  request entries override them and `clean_env` skips them. Below both, a
  pty-backed process starts with `TERM=xterm-256color` and `LANG=C.UTF-8`,
  which `clean_env` keeps, as it keeps `PATH`, `HOME` and the account's names.
  Running processes retain their environment. `EnvMap` already enforces the
  shared key/value, entry-count and total-byte [limits](../../../../l10_foundation/env/map/src/contract.rs).
  Native callers can use `EnvMap::try_from` to reject invalid maps. The daemon
  retains its wire adapter's sanitization of invalid entries before configuration.
  Native `StartRequest.env` still uses `parse_env`: invalid entries are dropped
  with a warning, rather than rejecting the start. This deliberately preserves
  the generated `Process` contract for both native and gRPC callers; transport
  selection does not change environment semantics. Callers requiring rejection
  should validate with `EnvMap::try_from` before constructing `StartRequest.env`
  (use `pplx_space_spaced_guest_protocol::proto_env` to convert the validated map).
- `close()` closes admission across existing clones and filesystem handles without
  cancelling admitted work. Every new process, filesystem and environment call
  returns a refused `Unavailable`; transport admission retains its earlier
  rejections. `cancel()` closes admission and requests cancellation immediately.
  Caller token cancellation has the same effect, but the service owns a child
  token: neither method nor drain cancels the caller's token.
- `drain()` closes admission and waits up to ten seconds; `drain_with_timeout`
  accepts another duration. Success means admitted operations, physical I/O,
  worker startup/retirement, watch teardown and command supervisors have settled,
  and owned filesystem workers have been reaped. Long-lived filesystem `watch`
  streams have no natural completion: worker-backed streams end with recoverable
  `Unavailable` at close; Direct streams end quietly during drain or cancellation.
  A caller must continue polling or drop its admitted futures and consume or drop
  its read/list/process output streams; otherwise graceful drain
  can wait for their input or backpressure. Send required input, close stdin and
  send any signals before closing admission: `send_input`, `close_stdin` and
  `send_signal` are all refused afterward.
- Expiry requests cancellation and returns `IncompleteExecutionDrain`. It bounds
  waiting, not OS completion, and does not prove that effects have stopped. Keep
  the Tokio runtime alive and call drain again; concurrent and repeated drains
  observe retained ownership. Dropping a drain future keeps admission closed,
  without implicitly cancelling work. Dropping service handles or the runtime is
  not a substitute for successful drain.
- Cancellation ends interrupted read/list streams with `Unavailable` after any
  buffered results, including when the output queue is full. Partial output is
  not successful completion. Graceful close allows admitted reads and lists to
  finish. Worker watches retire with recoverable `Unavailable` at close or
  cancellation, so downstream SSE/WebSocket consumers can reconnect. Direct
  watches retire quietly during drain or cancellation. A read/list/relay producer
  that exits without reporting completion ends its stream with `Internal`.
- Cancellation wakes uploads awaiting `Open` or subsequent input. Request
  cancellation gives supervised filesystem mutations `cancellation_grace` before
  terminating stalled identity workers. Service/parent cancellation, including
  drain-deadline expiry, can terminate workers immediately without that grace;
  outcomes may be unknown. Direct execution waits for outstanding I/O, which may
  outlast any deadline. Already-admitted same-key retries can still wait for the
  owner or the retry retention deadline;
  closure does not directly wake them. Cancellation does not undo effects or make
  a fresh-key retry safe. Successful drain implies neither flush nor persistence.
- The daemon still cancels its own token before draining and retains its overall
  shutdown deadline. Wire schemas, identity policy and process exit semantics are
  unchanged; interrupted streams now report failure instead of successful EOF.
  Admission-only close is for hosts that choose a graceful wait before requesting
  cancellation.
- Linux PTY descriptors are created with close-on-exec atomically. Other Unix
  targets serialize PTY allocation and workload spawning through
  `pplx_space_pty::PTY_INHERITANCE_LOCK`; a spawner that does not hold it does
  not participate in that coordination.
- Process supervision tracks command leaders and their output. Termination uses
  process groups while supervision is active. Background descendants that close
  or redirect inherited output can outlive a completed leader; draining this
  service does not establish that every descendant has exited.
- A completed process stays connectable for 15 minutes after it exits, so a
  client that reattaches still reads its exit, and the process list includes it
  with its exit when asked to (`include_exited`); by default it lists running
  processes only. A list request can name one `process_id`. The window is
  measured on the guest's monotonic clock, so time the sandbox spends suspended
  does not count. Starts beyond the 128-record limit evict the oldest completed
  records first, which can end it early. By default the record drops output
  and environment after the start replay window (60 seconds). A service with
  `OutputRetention::ExitRecord` keeps bounded output with the exit instead.
  Set `SPACE_SPACED_RETAIN_OUTPUT_WITH_EXIT=1` on the standalone Unix guest
  service to select this policy. Check `Discover.output_retention` before
  relying on a longer window. This is an age limit, not reserved capacity.
  It still drops the environment after 60 seconds. Long-lived journals can
  hold shared capacity longer; the per-record floor and total byte cap do
  not change. A missing cursor range still reports a gap. It closes its stdin and terminal
  descriptors when the process exits; a write still in flight then closes them
  when it returns. A caller-assigned process id stays in use for the whole
  window, even when its record is evicted early: a start that reuses it is
  refused as `process-replay-expired`. The daemon remembers 4,096
  evictions, then forgets the one whose process completed first. Records
  and evicted ids live in daemon memory and do not survive a daemon restart.

This crate retains the running daemon contract. Embedders must provide isolation,
authorization, account provisioning, final descendant teardown and a Tokio runtime
with I/O, timers and process support alive through drain. Reap only your own
child PIDs (for example, with `std::process::Child::wait`), never library-owned
children or `waitpid(-1, ...)`. A caller notification-only
`SIGCHLD` handler may be installed before Tokio initializes signal handling;
Tokio chains it, and callers may also subscribe with `tokio::signal`. Keep that
handler arrangement intact while the service or its cleanup is alive. Replacing
it, ignoring or blocking `SIGCHLD`, or setting `SA_NOCLDWAIT` is unsupported.
Tokio's process-wide handler may outlive the service; signal-handler neutrality
is not promised. The Linux profile requires real identity workers and non-root
workload accounts. This is not a standalone isolation boundary or a portability
guarantee.

The Linux `embedding` integration in the worker app uses the execution crate
without the guest server. It covers a separate worker artifact, atomic path
replacement, account-specific writes, idempotency, process output, failed startup,
cancelled callers, graceful/repeated drain and worker reaping. It checks child
IDs/groups and capability sets with and without a PTY, set-ID/file-capability privilege suppression,
root-account and launcher rejection, working-directory traversal, late worker
entrypoint rejection, and unchanged authority on every surviving host thread.
It also checks real cgroup v2 placement for workloads and identity workers,
PTY/placement/worker descriptors during repeated concurrent worker and PTY
startup, and caller ownership of unrelated children through drain. Placement
handles must be opened atomically close-on-exec; `ExecutionCgroups::new` neither
validates nor changes their flags. The probe checks that precondition, a
preinstalled SIGCHLD notification handler, a Tokio signal subscriber, and
PID-specific caller reaping. A redirected descendant survives drain, then exits
when the caller tears down its workload cgroup.

Before any library work, the single-threaded test host marks launcher-inherited
descriptors above stderr close-on-exec, keeping them usable in the host. Child
probes still inspect every inherited descriptor without an allowlist, so newly
leaked library descriptors remain visible.

The concurrent descriptor check samples unrelated execs during 16 startup
rounds. It detects leaks only when an exec overlaps the inheritable window; it
does not guarantee a spawn in each round or detection of microsecond
open-then-fcntl races. Local negative controls widened the PTY and worker-socket
windows to 50 ms to verify detection, not to measure detection rates for shorter
windows.

Run it as root in a disposable container with a private cgroup v2 namespace
(`--privileged --cgroupns private`) and a writable `/sys/fs/cgroup`. Explicitly
set `SPACE_TEST_EXECUTION_PRIVATE_CGROUP_NS=1` to authorize creation and
cleanup of a test-owned subtree; the test never moves the host or kills the root
cgroup. These prerequisites apply to the whole `embedding` test, including its
existing identity suite. The environment also needs a provisioned `nobody` account,
`CAP_NET_RAW` and `CAP_SETFCAP`, and a writable filesystem that supports executable
set-ID and file capabilities (not `nosuid`), using
`cargo test -p pplx-space-spaced-guest-worker --test embedding`.
CI assigns it to the privileged test group. Library regressions also hold account
lookup and filesystem syscalls open across cancellation, assert incomplete drain,
and then release them to observe completion. They cover every closed entrypoint,
borrowed uploads and output backpressure. Kind/Firecracker covers the daemon
integration separately; privileged container tests do not replace it. Other Linux
architectures and downstream packaging require their own acceptance evidence.
The placement unit test uses kernel-authenticated sender credentials on the
placement write and an executable that cannot be loaded: placement must happen
in the forked child before exec can fail. The real cgroup probe additionally
verifies membership by start publication and inherited descendant membership.
These checks cover placement and caller teardown, not resource limits or
a complete sandbox isolation policy.

The proposed support profile, ownership contract, and implementation acceptance
criteria are in the [embedding RFC](../../../../../docs/space/rfcs/2026-10-06-guest-execution-embedding.md).
It is a proposal; the requirements above describe current behavior.
