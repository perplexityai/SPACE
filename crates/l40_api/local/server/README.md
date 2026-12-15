# Local SPACE deployment

`space-local-svc` hosts one local SPACE deployment. Run it directly and control
it with the one-shot `space-local` CLI, or bundle it with an application that
launches it on demand. Both clients use the same private Unix socket. No GUI
or machine-wide service installation is required. On macOS, launchd owns each
active VM or execution supervisor. A newly created Seatbelt workspace has no job.
The executable is in `crates/l50_app/local/svc`, with transport and orchestration
in `crates/l40_api/local/server` and persistence in `crates/l30_storage/local/store`.

## Running and packaging

### Standalone service and CLI on macOS

From the checkout root, build both executables:

```sh
cargo build --locked -p pplx-space-local-svc -p pplx-space-local-cli -p pplx-space-ssh-cli
```

To run Seatbelt and libkrun on one socket on Apple silicon, first build the VM
bundle as described below. Then launch the foreground service in terminal 1:

```sh
mkdir -p -m 700 "$HOME/.space-local/mixed"
# Install once. The build requires a new destination.
bash scripts/local/libkrun/build.sh "$HOME/.space-local/mixed/libkrun"
target/debug/space-local-svc --socket "$HOME/.space-local/mixed/api.sock"
```

In terminal 2, from the same checkout, point the CLI at that service. Both
sandboxes appear in the same inventory. The template selects the runtime:

```sh
export SPACE_LOCAL_SOCKET="$HOME/.space-local/mixed/api.sock"
cli() { target/debug/space-local "$@"; }
cli runtimes
host=$(cli create --template host:default)
vm=$(cli create --template linux:local)
cli list                     # host: ready, vm: created
cli exec "$host" -- /bin/sleep 10 &  # No start; other execs can run concurrently
cli get "$host"               # Managed commands, their host PIDs and argv
cli start "$vm"
cli get --path "$host"        # Host workspace directory
cli get --path "$vm"          # Private rootfs.ext4 disk file, not a mounted directory
cli exec "$host" -- uname -s  # Darwin
cli exec "$vm" -- uname -s    # Linux
target/debug/space-ssh "$vm"  # Interactive Linux login; exit to return to the Mac
target/debug/space-ssh "$vm" 'id -u; pwd'
cli stop "$vm"
cli get "$vm"
cli start "$vm"
cli delete "$vm"
cli delete "$host"
```

Bare CLI create prepares the workspace or VM disk without starting a worker.
For a new Seatbelt workspace, exec starts or reuses one supervisor; start, stop
and create --autostart are unsupported. The workspace remains `ready` while
idle or active. A libkrun sandbox requires start (or create --autostart) before
exec; stop shuts down the VM but retains its disk. Delete removes either kind
of workspace. Ctrl-C shuts
down only the foreground controller. Restart it with the same state directory,
socket directory and enabled backends to reconnect to running sandboxes. Each
sandbox keeps its original runtime regardless of the ordering in `--runtimes`.
To launch from Cargo, substitute `cargo run -p pplx-space-local-svc --` and
`cargo run -q -p pplx-space-local-cli --` for the corresponding binary paths.

`list` shows a `HOST_PID` for an explicit-start sandbox when the controller
can verify it. For libkrun this is `space-libkrun-vm`, not its launchd wrapper
or guest PID 1. Legacy explicit-start Seatbelt rows still show their worker.
New exec-on-demand Seatbelt workspaces always show a dash: no host process
represents the sandbox itself.
Like sbxmgr, inventory is one row per sandbox. `STATE` describes lifecycle;
`HEALTH` independently summarizes host supervision. A running VM with a
restarting gateway shows `running  degraded` with the original VM PID. A VM
started without a NIC can be healthy. A ready Seatbelt workspace needs no
resident worker: its health is `-` until a worker registers. Use the sandbox
ID for lifecycle operations; PIDs are diagnostic snapshots.

`health <id>` shows aggregate health and the host component table without
enumerating guest commands. `get <id>` includes the same table, then lists
managed executions separately. For libkrun, the component rows are `worker`,
`libkrun`, and `net-gateway`. A gateway is `ready` only after the supervisor
grants it the NIC; `restarting` has no ready PID; `not configured` means this
activation never requested a gateway. These are host observations, not an
end-to-end network or guest probe. Local health has no probe history or traffic
counters. Inspection never starts a worker.

The worker replays its current report on adoption and sends changes thereafter.
Legacy workers still register on the original lease socket; new workers also
fall back to it with older controllers. A missing report shows `unknown`,
not healthy, disabled, or zero. No database migration or guest update is
needed to expose these observations.

`get` reports the metadata, activation mode and a point-in-time list of running
SPACE-managed commands: SPACE process ID, argv, and host PID (Seatbelt) or guest
PID (libkrun). It does not enumerate arbitrary descendants. Activity is `idle`
for a verified empty snapshot, `active` for a nonempty snapshot and `unknown`
when the service cannot inspect the worker. Neither inspect nor attach starts a
worker or VM. `get --path` skips process collection, prints only the absolute
storage path and exits unsuccessfully if the service does not report one.
The service derives it from its state directory, not its socket. Use `exec`
to browse the VM's guest filesystem; do not mount or modify a running VM's disk.

Exec passes arguments literally. Use `-- /bin/sh -c '...'` for shell syntax;
use `--stdin` before `--` to send up to 128 KiB of input. Exec does not
allocate a terminal. It forwards stdout/stderr and returns the sandbox
command's exit code (124 for a timeout or 128 + signal).

The CLI prints the process ID to stderr before dispatch. If the controller
exits, restart it and run `cli attach "$id" "$process_id" --cursor N` using
the cursor printed by the disconnected CLI. Omit the cursor to replay from
the beginning, if still retained. Attach never re-executes the command.
Cursors count output records, not bytes. Replay and exit results live in
the worker's bounded journal, not SQLite. They do not survive sandbox stop,
worker death or journal expiry; a missing process or stale cursor is an error.
An on-demand workspace becomes idle as soon as its last command exits, but its
supervisor stays available for retained output and exit receipts. Once no
dispatch, admitted work, or retained record remains, it exits on its next
five-second idle check. A later exec starts a fresh generation.
If the controller dies during initial stdin delivery, delivery is uncertain
and attach will not resend it. The default and maximum timeout remain 30 s.

Mutations wait for
the durable operation to finish and print the sandbox ID on success. Set
`--idempotency-key KEY` to replay the same request after an interrupted call;
an automatically generated key is printed to stderr before dispatch.

### Runtime bundle

On Apple silicon, install a trusted bundle once in the private deployment's
`libkrun/` directory (for example, pass `"$HOME/.space-local/mixed/libkrun"`
as the output of `scripts/local/libkrun/build.sh`). Then start the service
with just `--socket "$HOME/.space-local/mixed/api.sock"`: it offers Seatbelt
and the installed libkrun adapter. The service never searches the shell's
current directory or PATH for VM binaries. Without an installed bundle the
default stays Seatbelt only; an explicit `--libkrun-bundle` retains its
previous libkrun-only default. Explicit runtime lists still take precedence.
An explicit `--runtime` must match the template. Each runtime is probed independently. An unavailable runtime is
reported with a reason and never substituted with another isolation class.
If a saved sandbox requires a runtime omitted from the configuration, startup
refuses before reconciliation; re-enable its runtime to reopen the deployment.
No OpenShell, Docker daemon or machine-wide daemon is involved.

Build the development bundle on macOS Tahoe/arm64 with
`bash scripts/local/libkrun/build.sh` from the repository root. It requires
Xcode command line tools, Homebrew, e2fsprogs, Rust 1.99.1 with
`aarch64-unknown-linux-musl`, and an `aarch64-linux-musl` C/C++ cross-toolchain.
The script stages hash-pinned Homebrew bottles privately (no global libkrun
install), exports a digest-pinned Linux/arm64 Python image, installs this
checkout's `spaced-svc`, and creates a 1 GiB raw ext4 template. The helper is
ad-hoc signed for Hypervisor.framework. This is a trusted local developer
bundle, not a production runtime-manager catalog release or a notarized app.

Each sandbox receives an APFS clone of the template as its only writable disk;
the bundle and instance directory must be on the same clone-capable volume.
No host directories are attached. The process client reaches
the existing guest bridge via a private Unix-to-vsock mapping; file and shell
operations run as Linux user 2000 in `/workspace`. Each helper holds its disk
lock until the VM exits. The VM job, not the API controller, owns the helper's
lifetime pipe. Closing it on stop requests a guest sync and shutdown;
a wedged guest is forcibly stopped after a deadline and is not reported as a
clean stop. Stop/start preserves disk, not memory. Delete removes the instance.
Snapshot, suspend/restore, template selection and cluster placement are not
implemented in this local adapter.

### Operator SSH

With `SPACE_LOCAL_SOCKET` set, `space-ssh <sandbox-id> [command]` asks
the controller for the running activation's private SSH-only Unix socket.
The activation worker dials TCP port 22 on a dedicated point-to-point virtio-net
link. Guest OpenSSH listens only on that link (`169.254.0.25:22`), not on
the workload NIC or a Mac TCP port. A gateway crash or replacement does not
interrupt an existing session or prevent a new login. A controller outage
prevents new endpoint lookups; established sessions continue within worker grace.

Each newly prepared disk has a distinct login identity and pinned Ed25519 host
key. Only the login public key and the guest's host key enter the VM on a small
read-only seed disk. SSH authenticates as `user` (UID 2000); passwords, root
login, and forwarding are disabled. Seatbelt has no SSH server, and a lookup
never starts a stopped VM. Unset `SPACE_LOCAL_SOCKET` for the cloud CLI.

Use a new disk with the new bundle; retain the matching bundle to restart older
disks. No disk is upgraded in place. The two vsock directions are exclusively
the spaced bridge (guest to host 5001, host to guest 5002). The worker signals
guest power-down on a one-way virtio console port, including if its own lifetime
pipe closes. Guest lifecycle requests cannot override the local operator.

### Sandbox and template egress policy on macOS

On Apple silicon, the workload virtio-net device connects over
a private Unix datagram socketpair to its own host-side `space-netgtw-svc`.
The launchd worker supervises the VM helper and gateway as siblings. It owns the
gateway endpoint, but does not forward packets while the gateway is healthy.
The gateway opens
host TCP or UDP sockets only for admitted destinations. It does not create a
host interface, use a system-wide packet filter, or enable libkrun's implicit
socket networking. Operator SSH is not a service-port publication and does not
go through this gateway. The standalone CLI does not yet publish arbitrary guest ports.

Build a fresh bundle and use a disk created from its template. Existing disks
are not upgraded in place: older guest images lack the link setup in PID 1.
The bundle build never overwrites an existing bundle.

```sh
# Using the running service and cli() from the example above:
vm=$(cli create --template linux:local --autostart)
cli network-policy "$vm"                    # template; default deny
cli network-policy "$vm" --set open         # full sandbox override
cli network-policy "$vm" --file scripts/local/libkrun/egress.domains.json  # only example.com
cli network-policy "$vm" --clear            # follow the live default again
cli network-policy --template linux:local --file scripts/local/libkrun/egress.example.json
```

Use `create --network-policy open|close` or `create --network-policy-file FILE`
for an override that takes effect before
the first packet. A service lacking this RPC rejects it; the CLI never retries
it as an ordinary create. `--file` installs the policy value, not a file to watch.

- **Scope:** A sandbox override replaces the template policy; clearing it resumes
  inheritance. SQLite commits the desired policy before the API returns. A live
  worker checks its sandbox revision every 500 ms. On change or a failed read it
  drops its old gateway and flows, then reopens the NIC only with a validated
  snapshot. This can briefly interrupt egress even on a loosening; the guest and
  running commands continue. Read `network-policy <id>` to compare desired and
  applied revisions; an unconfirmed revision is not a success receipt. Template
  revisions describe template edits, not acknowledgments by all its sandboxes.
- **Enforcement:** IPv4 TCP and UDP, IP, CIDR, exact and wildcard domain rules, platform
  guardrails, plus local restrictions on private, loopback, link-local, shared,
  multicast and host-owned addresses. UDP/443 is dropped. Port forwarding,
  guest ingress, IPv6, ICMP forwarding and IP fragments are not supported.
- **DNS:** The guest uses `1.1.1.1` and `8.8.8.8`. On TCP/UDP port 53 these
  are served by the gateway's reserved resolver, not forwarded as raw packets.
  Resolution requires both address admission and the resolver's query policy.
  For a native default-deny allowlist include the resolver IPs as well as the
  domain. Allowing the resolvers does not allow unrelated names. A lookups
  require host access to DNS-over-TLS; AAAA returns no data for an allowed name.
- **Domain binding:** Use `{"domain":"example.com"}` for an exact name or
  `{"wildcard_domain":"*.example.com"}` for subdomains (not the apex).
  Explicit domain denies win at DNS. When a connection depends on a domain
  allow, the gateway requires its own DNS evidence for the IP and checks
  TLS SNI or each plaintext HTTP/1.1 request authority. A domain allow does
  not authorize raw UDP or opaque TCP. Like native cloud policy, a separate
  IP/CIDR or default allow grants address access independently: use default
  deny without broad address grants for a hostname allowlist.
- **Failure:** TLS interception, exemptions and credentials are
  rejected before admission. Loss of the gateway cuts egress without
  switching to NAT. The worker reaps the old gateway and retries with
  exponential backoff (100 ms to 5 s). It reads the current effective policy
  even while detached, discards queued guest packets, then grants access
  to the same NIC. Existing connections do not survive; new flows can open.
  VM exit stops the gateway. Worker exit closes separate lifetime channels to
  both children. The worker never restarts the VM on its own.

Use a matching worker, VM helper and gateway for a new networked activation.
For a network-capable SSH bundle, domain enforcement is a host-only update:
use the rebuilt controller and start the VM with a bundle containing the
rebuilt `space-netgtw-svc`. Changing the controller's bundle path alone does
not move a running worker. An old address-only gateway refuses a domain policy
and will not acknowledge its revision.
Old stream-only bundles cannot use supervised networking; they fail startup
rather than boot without enforcement. Pre-migration disks are not converted.
An already running legacy gateway keeps its previous policy and does not
acknowledge these updates. After stopping a legacy VM its next start is
offline; create a new disk from a network-capable bundle for managed egress.
An old service-wide policy flag is rejected, never imported or applied to
unrelated sandboxes. For downgrade, stop the jobs using the upgraded service
and restore an offline pre-upgrade backup; do not attach an old controller
to a live or migrated deployment.

Run `python3 scripts/local/libkrun/test-network.py target/local-libkrun-supervised`
to exercise the real service, CLI and VM without Internet access after the
build. Add `--online` to verify HTTPS to example.com, ordinary UDP to
time.cloudflare.com and positive A responses through the reserved resolver.

To exercise a real guest lifecycle, set `SPACE_TEST_LIBKRUN_BUNDLE` to the
absolute bundle directory and run `cargo test -p pplx-space-local-svc --test
seatbelt mixed_runtime_private_disk_lifecycle`. For Seatbelt alone:

```sh
mkdir -m 700 /tmp/space-local-demo
cargo run -p pplx-space-local-svc -- --socket /tmp/space-local-demo/api.sock
```

Use `--state-directory <directory>` to keep durable state in application data
while placing the socket in a shorter private path (macOS limits UDS path
length). Both directories must already exist, belong to the current user, and
have no group/other permissions. Their ancestors must be trusted by the app.
The socket has mode `0600`. One controller owns both its state and socket
directories; competing launches fail after a bounded wait. To use an existing
GUI deployment, point the CLI at its socket. Do not start a second service on
that path. For an independent service, use separate private directories.

An app can launch the bundled binary with `--parent-lifetime` and keep its stdin
pipe open. Closing that pipe, including on app death, shuts the service down.
In a foreground terminal, one Ctrl-C requests a graceful shutdown. SIGTERM to
the controller PID does the same. Neither signal is forwarded to sandbox jobs.
The controller bootstraps a private non-login-item plist on start. launchd owns
the Seatbelt worker or libkrun wrapper independently of the controller, without
terminal file descriptors or automatic respawn. Stop or delete explicitly
drains and unregisters the job. Logout and reboot are not continuity boundaries
supported by this implementation. There is no installation, automatic
machine-wide discovery, or cross-application sharing. Permissions separate OS
users; they do not authenticate mutually hostile apps running as one user.

### Controller absence on macOS

New Seatbelt and libkrun activations run for up to **10 minutes of awake time**
without their controller before they begin stopping. Set this on the service,
for example `--controller-grace 10m` (or `5s` for a local test). It is captured
at start, not changed by a controller restart. An idle, attached sandbox never
expires under this policy. The exec deadline is independent.

Under the deployment lock, the controller authorizes each persisted activation
on a private host-only socket. The worker starts its timer at launch, clears
it only after a generation-specific handshake, and rearms it on disconnect.
Ctrl+C, SIGTERM and SIGKILL of the controller therefore have the same policy.
A controller that hangs with its connection open is not considered absent.
The timer excludes Mac sleep. Returning after the worker starts draining
cannot reverse the decision. Stop and delete still take effect immediately.

While detached, the libkrun worker still replaces a dead gateway; gateway
activity never renews controller registration. On expiry or explicit stop it
forbids new gateway attempts, closes the gateway lifetime channel and requests
guest shutdown. It waits for both children, including an unready replacement,
before issuing a clean receipt. Seatbelt drains its supervised processes.
The job records its activation ID
and exit reason only after clean shutdown. On return, the controller verifies
the worker is no longer running, replays a durable stop, and unregisters the
inactive job. `list` shows `stopped` after reconciliation; files remain on
disk, but commands, their in-memory output and VM memory do not. A forced
or unconfirmed exit is `failed`, not a clean stop. This stop/failure lifecycle
applies to explicit-start sandboxes. For an exec-on-demand workspace, recovery
retires the dead generation without changing `ready`; the next exec can start
a new supervisor, but attach cannot resurrect its old commands.
Pre-grace workers retain their original behavior until explicitly stopped and
started. A controller without grace support cannot renew new workers.

## Reuse and lifecycle

The local API follows the public API's identifiers, lifecycle vocabulary and
operation pattern: persist admission, return an operation, then converge it.
The SQLite adapter owns `local_sandboxes` and `local_operations`; existing cloud
and worker databases and protobufs are unchanged. One bounded controller queue
serializes local lifecycle transitions. Failures finish the operation as failed
and remain inspectable. A new idempotency key admits a retry; replaying an old
key returns the original operation, including its failure.

Each worker reuses `spaced`'s `ExecutionService` for process IDs, stdin, output,
timeouts, supervision and shutdown. A trusted command-launch hook applies the
Seatbelt policy. The local adapter does not expose the worker's filesystem or
management RPCs. It does not instantiate the cluster router, scheduler or
PostgreSQL control plane. The node sandbox-manager owns cluster VMs. The local
controller owns Seatbelt processes and/or libkrun VMs in its state directory.

| RPC | Current behavior |
| --- | --- |
| CreateSandbox | Prepares storage. Exec-on-demand returns ready without a worker. Explicit-start returns created, or running with autostart. Omitting both fields preserves legacy create-and-start. |
| GetSandbox | Lifecycle, activation mode, runtime and host storage path. Optional process snapshot; never activates a runtime. |
| ListSandboxes | Last recorded lifecycle state and runtime for every non-deleted sandbox on this deployment, ordered by sandbox ID. Does not probe or start workers. |
| StopSandbox | Explicit-start only. Drains the worker and commands, retaining workspace files. |
| StartSandbox | Explicit-start only. Boots a fresh activation for the retained workspace. |
| DeleteSandbox | Drains the worker and removes its workspace; retains operation history for replay |
| GetOperation | Reads durable admission/completion and any failure |
| Exec | Argument vector, workspace-relative cwd, filtered environment, bounded stdin; streamed stdout/stderr and exit outcome |
| ConnectExec | Reads retained output and the original exit result for a named process on the current activation; never runs a command |
| ListRuntimes | Reports each configured runtime and isolation class, with independent probe results |

On restart, the controller reconciles admitted lifecycle operations. For a
previously running sandbox, it checks the persisted activation ID against its
launchd job and uses that activation's socket; it does not boot a replacement.
Created and stopped sandboxes stay inactive. If the job is gone without a
matching clean expiry receipt, or if an old
database recorded `running` without an activation ID, the sandbox becomes
`failed`. Use `space-local start <sandbox-id>` for a fresh activation on the
retained storage. A restart is not evidence that an in-flight command failed;
use attach rather than retrying exec.

Upgrade the service and CLI together. Existing sandbox rows keep their explicit-start
contract, even if stopped before the upgrade. The new CLI checks runtime capabilities
before prepare-only create or reattachable exec rather than silently using
an older service's semantics. Old binaries can still call the new service:
omitting autostart means create-and-start and omitting the process ID retains
legacy disconnect behavior. For a rollback, stop explicit-start jobs and drain
on-demand workspaces (delete them after backing up any files) with the new service
first and restore a pre-upgrade copy of the deployment database; do not assume
an older service can open the migrated database or manage launchd jobs.

## Seatbelt policy and limits

The macOS backend uses `sandbox-exec` with the fixed policy in `src/seatbelt.sb`.
It allows workspace reads/writes and selected read-only system/toolchain paths,
file metadata and limited device access. Networking, Mach services and other
host file contents are denied. Commands receive a cleared environment with
workspace HOME/TMPDIR and a fixed PATH. `python3` selects Apple Command Line
Tools Python; install those tools to use it.

Exec accepts at most 128 KiB stdin and a 1–30000 ms deadline. Each stream retains
32 KiB output, draining excess and reporting `output_truncated`. Process limits
are CPU 5 seconds (6 hard), file size 4 MiB, 128 descriptors, and no core dumps.
Cancellation, timeout, shutdown and ordinary leader exit terminate its process
group. Partial output precedes the terminal result, including timeouts.

This is a prototype host-process backend. It has no aggregate memory, disk or
process-count quota. Descendants that deliberately leave the process group can
outlive group cleanup, while retaining Seatbelt restrictions. Killing a worker
itself forcibly can bypass its drain; an unexpected worker exit loses its
managed execution state. It is not a multi-tenant VM security boundary. Linux builds expose
the API but report Seatbelt unavailable and refuse creation; bubblewrap is not
implemented and there is no unconfined fallback.

## Client and future backends

```rust,ignore
use pplx_space_local_client::{LocalClient, UnixSocketPath, proto};

let socket = UnixSocketPath::parse("/tmp/space-local-demo/api.sock")?;
let client = LocalClient::connect(&socket).await?;
let created = client.api().create_sandbox(proto::CreateSandboxRequest {
    activation_mode: proto::ActivationMode::ExecOnDemand.into(),
    autostart: Some(false),
    runtime: "seatbelt".into(),
    template: "host:default".into(),
    idempotency_key: "my-workspace".into(),
}).await?.into_inner();
// Poll GetOperation before Exec. Reuse the mutation key for transport retries.
```

`client.api()` shares the connection and exposes generated gRPC methods. Neither
connection nor exec retries commands automatically. Cloud command sessions have
separate creation and attachment; this local exec API does not yet provide a
unified local/cloud SDK, credential injection,
mounts, forking, idle lifecycle or remote VM management.

Keep isolation class separate from runtime identity:

| Class | Examples |
| --- | --- |
| `host_process` | Seatbelt, bubblewrap, Windows ProcessContainer |
| `hardware_vm` | Firecracker, Cloud Hypervisor, libkrun |
| `application_kernel` | gVisor |
| `language_runtime` | Wasmtime |

Next, extract the sandbox lifecycle backend boundary around this controller and
node sandbox-manager's existing VM responsibilities. Runtime-manager discovery
can supply managed VM inventory without importing installation and node
publication into desktop startup. Add bubblewrap with verified namespace and
cleanup prerequisites; advertise only capabilities that each adapter implements.

## Validation

`cargo test -p pplx-space-local-svc --test seatbelt` runs the real macOS service
through its SDK: lifecycle, replay, confinement, stdin, output bounds, timeout,
disconnect and descendant cleanup, controller death and recovery. Store tests
cover transactional admission, failure and durable replay. Transport tests cover
private directory enforcement, ownership, socket reuse and streaming. These
checks need permission to bind UDS and launch Seatbelt processes.
