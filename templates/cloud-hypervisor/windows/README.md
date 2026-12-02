# Windows firmware and disk inputs

The `ch-54.0-windows-uefi` environment is an explicit, x86-64-only development
candidate. It is excluded from the default execution policy. It carries pinned
EDK2 firmware, Hyper-V enlightenments and the Cloud Hypervisor 54.0.1 snapshot
format. It has no Linux kernel or initramfs. Images with the native spaced agent
support resident pause/resume, persisted suspend/restore and automatic pause/suspend.

The standalone path persists and validates the guest image contract,
supplies slot-scoped DHCP, and waits for either the native guest agent or a
declared TCP service according to the image contract. Stop requests ACPI shutdown and waits up to 120 seconds from
the durable cleanup job before forcing cleanup. Stop completion records the
observed outcome in the existing sandbox event stream.

This is a development environment, not a fleet default or a qualified Windows
release. Export and cluster distribution remain refused. Automatic warm-pool
refill prefers eligible Firecracker builds, then eligible CH builds. CH pool
builds need a current bound environment and a native agent qualified for memory
lifecycle. Agentless images remain cold-only.
Agentless images refuse guest APIs; images provisioned with native spaced can
use the standalone operator process/file path described below. Managed tenant
API and ECW admission remain disabled. Unexpected VMM-exit recovery remains a separate
[acceptance dependency](https://github.com/perplexityai/SPACE/issues/953).

Before producing version-4 templates, deploy the reader guard that checks
metadata and manifest schemas before cache expansion or filesystem operations.
Older execution readers reject version 4, but older template registration and
raw import paths can expand a disk before performing that check. Do not roll
readers back past the guard release while these templates are present. Initial
Windows imports must stay local to an upgraded standalone node. Keep fleet
publication and distribution disabled until destination capability checks exist.

## Firmware

The firmware is the x86-64 `CLOUDHV.fd` from
[Cloud Hypervisor EDK2 ch-97eeb7b09](https://github.com/cloud-hypervisor/edk2/releases/tag/ch-97eeb7b09):

- Size: 4,194,304 bytes.
- SHA-256: `dc2fc8f0e43b96712d9fccc52a3a590769606412b3e1bc911d217addd3bef624`.
- Component kind: `firmware`; role: `firmware`; format: `edk2-fd`.

Stage the verified download as
`firmware-ch-97eeb7b09--dc2fc8f0e43b/image` below the configured runtime-manager
boot-artifact feed (`--boot-artifacts-source <absolute-directory>`).
The feed supplies bytes, not trust: runtime-manager and
node-manager independently verify the catalog pin through the existing
component installation path.

```sh
space-rtmgr components install --kind firmware ch-97eeb7b09 \
  sha256:dc2fc8f0e43b96712d9fccc52a3a590769606412b3e1bc911d217addd3bef624
```

Firmware is passed to Cloud Hypervisor's `payload.firmware`, and is linked into
the contained launch root as `firmware.fd`. It never occupies the kernel role.

## Prepared guest disk

Start with a privately prepared Windows Server Core evaluation disk for
functional testing. Follow the upstream
[Windows image preparation instructions](https://github.com/cloud-hypervisor/cloud-hypervisor/blob/v54.0/docs/windows.md):
use a GPT/UEFI raw disk, install the VirtIO block and network drivers, and enable
SAC and RDP with NLA enabled. Keep the adapter on DHCP, set the power-button
action to shut down, and disable shutdown-event-tracker prompts. Set `RealTimeIsUniversal` (DWORD) to `1` under
`HKLM\SYSTEM\CurrentControlSet\Control\TimeZoneInformation` because the VMM
presents a UTC hardware clock. Include the VirtIO socket driver for a future guest agent. Provision
credentials outside this repository; do not publish installed evaluation disks.

A firmware guest declares an explicit image contract in version-4 template
metadata and manifests. The initial agent-absent shape is:

```json
{
  "guest_image": {
    "version": 1,
    "disk": "opaque_raw_disk",
    "network": "slot_dhcp_v1",
    "agent": "absent",
    "readiness": { "kind": "tcp_service", "port": 3389 }
  }
}
```

The complete documents also require an exact execution-environment binding.
TCP readiness is not evidence of guest-agent support. An image with an agent
can declare `{"kind":"agent"}` when that combination is qualified; the contract
does not equate a particular OS with permanent absence of an agent.

The existing `rootfs.ext4` artifact filename remains the storage locator. Its
name does not determine the disk format. Opaque disks are copied and hashed as
bytes. Growth extends only the backing file; the guest must grow its own
partition/filesystem. Shrinking, host filesystem repair and recipe builds are
refused. Manifest/metadata disagreement is rejected before disk expansion.

## Local operator workflow

Deploy the schema guard first, then the firmware-capable runtime supervisor
before node-manager, sandbox-manager and template-manager. The supervisor also
resolves compiled environment references; updating only the managers leaves
Windows launches failing with `unknown compiled environment reference`, even
when node-manager successfully resolves the environment and registration works.
Validate a complete launch through the supervisor before declaring the node ready.

After deploying those components, add
`ch-54.0-windows-uefi` to the node's explicit allowlist while keeping its existing
default. Resolve its catalog reference through `space-nodemgr environment
--reference <reference>` and use the acknowledged execution metadata in the
version-4 image documents. Installing firmware alone does not allow execution.

Prepare the raw disk and metadata under a `build.importing.*` directory beneath
the template's cache directory, with the existing template-manager ownership.
Register it through the local operator command:

```sh
space-tmplmgr register --template windows-evaluation \
  --staging-dir build.importing.windows
space-sbxmgr create --template windows-evaluation --content-hash <digest> \
  --environment <reference> --auto-lifecycle-off
space-sbxmgr start <sandbox-id> --memory 4096 --blocking --ready-timeout-secs 120
```

Use the full sandbox UUID for operator channels:

```sh
sudo space-nodemgr guest-channel <sandbox-uuid>
sudo space-nodemgr guest-channel <sandbox-uuid> --port 3389 --listen 3390
```

The first command forwards the serial console. The second accepts one connection
on node loopback; reach it through an authenticated SSH local forward. RDP still
requires Windows credentials. Neither channel exposes the VMM control socket.
Use the deployment's client TLS environment when required by its node RPC setup.

`space-sbxmgr stop <id>` and `start` preserve the opaque system disk. Poll
`space-sbxmgr list` until stopped before starting again. The blocking Stop RPC
can time out before the 120-second guest shutdown budget; its durable cleanup
continues after that response.
For native SSH, enable Windows OpenSSH in the guest, provision an authorized
operator public key, and trust the guest's host key through the authenticated
console. Configure the caller's OpenSSH `Host space-<full-sandbox-uuid>` entry
with its `IdentityFile` and verified host key (or a `HostKeyAlias` for an
existing trusted entry). Then use `space-ssh <sandbox-id>`; Windows defaults to
`Administrator`, and `--user` and `--identity-file` override the login settings.
The CLI uses the execution-fenced node channel on port 22 and requires host-key
verification. It does not change Linux guest SSH or inject Linux environment
variables into Windows. Native SSH requires OpenSSH running in the guest; it
does not provide SPACE's guest-agent APIs.

SPACE command/file APIs still require a guest agent and intentionally refuse
this image, including while stopped. They must not wake it first.

## Contract and recovery boundaries

Agent availability is an explicit `agent` field, independent of readiness.
`GuestProfile` resolves the image contract against the compiled boot contract;
node-manager repeats that validation before disk mutation. DHCP follows the
network contract, and disk expansion follows the disk contract. Schema 4 is a
reader version, not a mutually exclusive feature marker: later fields must
compose with existing ones, and readers reject fields they cannot preserve.
The unpublished development contract must be recreated with the explicit agent
field; it must not be silently reinterpreted on an existing development database.

| Situation | Result and progress owner |
| --- | --- |
| Unsupported document schema | Template reader refuses before expansion or injection. |
| Old node receives the new environment | Exact environment resolution refuses before preparing the disk. |
| Old sandbox-manager omits the image contract | Node-manager rejects the default disk/network contract for UEFI before disk work. |
| Probe capacity is busy | Readiness retries within its activation deadline; operator channels have a separate budget. |
| Manager restarts while DHCP is needed | The 30-second reconciler reads durable image intent and recreates the fenced responder. |
| Execution is superseded | DHCP stops and operator channels close; stale requests cannot attach to the replacement. |
| ACPI shutdown fails or exceeds its persisted budget | Cleanup forcibly releases the runtime and reports an unclean outcome; the disk remains available for start. |

There are no firmware capability-discovery RPCs. Safe rollout depends on the
reader guard, exact environment admission and durable metadata validation, not
on a feature bit. Drain firmware guests before rolling back to readers that do
not support their metadata. The migration follows the runtime-upgrades migration;
never rename a migration after production deployment.


## Native spaced readiness development

Build with an explicit Cargo target and a matching cross-toolchain:

```sh
cargo build --locked --release --target x86_64-pc-windows-gnu \
  -p pplx-space-spaced-guest-svc -p pplx-space-spaced-guest-cli \
  --bin spaced-svc --bin spaced --no-default-features
```

Use a MinGW-w64 linker for Windows GNU or a native Windows MSVC toolchain for
`x86_64-pc-windows-msvc`. Linux builds use `x86_64-unknown-linux-musl` or
`aarch64-unknown-linux-musl` with the corresponding musl toolchain.
`protoc` runs on the build host, not the guest target; install its includes
there or set `PROTOC` and `PROTOC_INCLUDE`. Native tests remain separate from
cross-compilation. The Windows backend uses the
same guest bridge protocol as Linux. It runs under the Windows service manager
and bridges synchronous VirtIO socket calls onto bounded async streams; it
cannot use Tokio's Windows TCP socket selector for this provider.

Install the signed VirtIO socket driver and its Winsock provider first. In the
private guest, run `install-spaced.ps1 -Executable <path-to-spaced-svc.exe>` as
Administrator. The service depends on `VirtioSocket`, accepts only host CID 2,
and reports Running only after its listener binds. Startup failures are also
written to the Windows Application event log. `spaced-svc.exe --console` runs
the same backend in the foreground for diagnostics.

For this development stage, the version-4 image contract may declare
`"agent":"spaced"` and `"readiness":{"kind":"agent"}`, retaining the opaque
disk and slot DHCP settings. Node-manager derives the host's Windows agent
policy from the recorded execution and image contract. Guest claims cannot
widen that policy. Deploy the matching node-manager and spaced-host before
starting this image; older peers refuse it. Before exposing process/file-enabled
images to tenant APIs, also deploy the API and data-plane path/metadata changes:
older relays reject Windows paths or present legacy POSIX metadata. Keep these
images standalone and operator-only until that rollout is complete.

The native backend supports process and file operations when image preparation
runs `install-spaced.ps1 -Executable <binary> -EnableOperations`. This provisions
a regular local `user` account with a random credential in the SYSTEM/admin-only
service directory. Existing accounts are never silently adopted. Without this
configuration the guest advertises no process or file capabilities. The trusted
host policy intersects the guest's operation list with the Windows image policy.

Processes run in session 0 with that account's loaded profile and environment,
not as SYSTEM or in the RDP desktop. Direct `.exe` argv uses MSVC quoting;
`.bat`/`.cmd`, PTYs and signals other than SIGKILL are refused. Standard input,
EOF, stdout/stderr, exit codes, timeout and SIGKILL are supported. Malformed
signal numbers return invalid argument; valid unsupported signals return the
typed capability refusal.
A suspended child joins a non-breakaway, kill-on-close Job Object before running.
Termination covers processes in that job, not work delegated to other services.
Output retention is budgeted from guest RAM (1/64, clamped to 16–64 MiB),
including event storage and allocation headroom, across at most 512 records.
Each record retains 16–64 KiB of output; a cursor older than that window
returns `PROCESS_OUTPUT_LAGGED` instead of silently skipping output.
The primary reader applies backpressure; disconnecting it releases the
producer and leaves bounded replay. A valid reattachment can reclaim backpressure. After process exit, output drains for up to
one second so a stalled reader cannot hold cleanup indefinitely. Completed records
expire after 15 minutes or earlier under the 512-record bound. Lost Start replies
reattach by idempotency key while the record is retained.

Files use Windows local-drive paths and the same account's ACLs. Relative paths
start at its profile directory. UNC/device namespaces, alternate data streams,
and DOS device aliases are refused. Read, write, append, stat, list, mkdir,
rename and remove are supported; watches are not. Writes replace through a
same-directory temporary file; append requires an idempotency key. Mutation
completed outcomes are retained for 15 minutes, with at most 16,384 records
and 16 MiB of retained keys. Pending or uncertain outcomes remain recorded
and are never automatically replayed. Limits are 16 MiB per write/batch,
eight active filesystem workers and four uploads. Spaced-host file relays carry
Windows metadata. Managed Windows admission and public API/ECW exposure remain
separate work; these operator checks do not qualify those surfaces.

The native guest implements volume flush and UTC synchronization through the
existing bridge RPCs for component qualification. Flush enumerates local fixed
volumes, including those without drive letters, and retains its single worker
permit across RPC cancellation until the OS call finishes. This flush is not
VSS or application quiescence. UTC synchronization validates the host timestamp
and reports a failed clock update explicitly. Flush and resume are advertised
independently of the optional process/file account and admitted by the host's
Windows profile. Stop continues to use ACPI shutdown. Agentless images refuse
manual and automatic memory lifecycle before changing lifecycle state. Do not publish an
evaluation disk or its provisioned credentials with this source.

The `node.windows_agent_readiness` typed smoke checks the pinned image contract,
then creates a sandbox, waits for agent readiness, stops it, cold-starts a new
execution and deletes it. Provision OpenSSH for this smoke: its unauthenticated
banner through the fenced node channel proves DHCP networking on both boots.
It uses the same explicit standalone-worker opt-in
as `node.windows_sandbox_lifecycle`. It passed on an x86-64 Linux/KVM worker
with Cloud Hypervisor 54 and a Windows Server 2025 evaluation image. This is
readiness and cold-lifecycle evidence, not process/file or memory-restore evidence.

The native transport probes nonblocking accept, read and write after every bounded
readiness wait, including timeout and `WSAEINVAL` from the readiness query:
missed viosock notifications must not strand pending connections or buffered
bytes. Without those progress checks, resume or
repeated connections can stall until their deadlines. Component qualification exercised
three pause/resume and three snapshot/restore cycles, each followed by 64 fresh
connections, volume flush and UTC synchronization, while preserving a live
process, its in-memory nonce and an advancing counter.

`node.windows_memory_lifecycle` exercises manual and automatic dormancy through
SPACE on an explicitly selected standalone worker. It checks resident execution
identity, replacement execution after restore, live guest memory, network access
and process/file APIs. The matrix passed on Linux/KVM with Cloud Hypervisor 54
and Windows Server 2025: three resident cycles, three persisted cycles, and
automatic pause/suspend followed by wake. Build its `windows_operations` probe from the same revision
as the services. Install those service builds and rebuild the Windows template
with the updated agent. The Windows environment reference changes when snapshot
support is added; register the rebuilt image against that exact definition.
Before replacing services, stop and retire Windows sandboxes and template
builds recorded against the previous definition while the old services still
support graceful ACPI shutdown. Do not relabel an older image's execution
metadata. Disable pool refill during rolling upgrades; deploy node-manager,
sandbox-manager and spaced-host before template-manager and re-enable pools
only with current images and services. Before rollback, retire new Windows
bindings that the older catalog cannot execute. Follow the CH Linux allowlist
rollback instructions in [execution environments](../../../docs/execution-environments.md).

Run the current `install-spaced.ps1` when updating the image. Copying only the
executable does not apply the service dependency and failure-recovery settings.

`node.windows_base_memory` builds a base snapshot and restores independent
siblings, then fills and claims snapshot-seeded and cold-seeded pools. It checks
live process continuity, separate guest-generated nonces, disk independence,
and native process/file operations. Windows base preparation uses agent
readiness and volume flushing; the Linux systemd app observer does not apply.

Memory cloning retains the image's machine identity and provisioned local
account, as cold creation from that image does. It does not provision a unique
Windows account or generalize a domain-joined installation for each sandbox.
Cloud Hypervisor provides a
[VM Generation Counter on restore](https://github.com/cloud-hypervisor/cloud-hypervisor/blob/v54.0/docs/snapshot_restore.md#vm-generation-id); image
qualification must include its Windows driver and application-specific clone
requirements. The standalone evaluation-image tests do not qualify domain-joined
workloads or application-owned random generators.

Record both the `viosock.sys` driver and Winsock-provider versions when
qualifying an image. The upstream
[transmit-counter leak fix](https://github.com/virtio-win/kvm-guest-drivers-windows/pull/1627)
addresses nonblocking sends becoming permanently unavailable after queued writes
are cancelled or cleaned up. Check whether the tested driver contains it; this
is separate from the missed readiness notifications addressed by spaced.

For component diagnosis on a disposable Windows VM, the existing
`windows_readiness <vsock-socket> <vmm-pid> <vmm-uid>` example opens 64 fresh
connections and checks readiness and legacy-host refusal. Add `--lifecycle`
to flush volumes and synchronize the guest clock on each connection. Run it
before capture and after each restore with the current VMM identity. It verifies
the peer before connecting and does not enable platform lifecycle admission.
Repeated restore qualification must also verify a live process and memory marker,
persisted file contents, guest time, and networking without restarting spaced or
the VirtIO socket driver. A successful probe alone does not establish those facts.

The `windows_operations` Rust example exercises the guest bridge directly or
spaced-host (`--host` / `--sandbox`): regular identity, separate output streams,
stdin/EOF, exit status, replay, job timeout/descendant cleanup, file CRUD,
Windows metadata, append retries and denial of the service credential path.
`node.windows_agent_operations` runs it against a managed sandbox before and
after cold restart, then deletes the sandbox. Set
`SPACE_SMOKE_WINDOWS_OPERATIONS_PROBE` to the built example's absolute path on
the worker. This is an operator-only host API check; it does not bypass the
API route-token requirement on sandbox-manager's tenant process endpoints.
Public and ECW Windows path/metadata changes are deferred to managed Windows
admission and its end-to-end tests.
Live public-API coverage also requires a managed-Windows admission and routing
path: current guest-image admission refuses these images on control-plane-managed
nodes. The standalone operator probe does not qualify that path. Retain it until
a public-API scenario has passed against an authorized Windows test deployment;
do not remove the admission restriction merely to run the scenario.


## Guest backend organization

`pplx-space-spaced-guest-server` contains explicit Linux, Windows and macOS
backends. Linux and macOS reuse Unix execution/service code; Windows owns its
native SCM and Job Object implementations in the same crate, and its VirtIO
socket listener is the `pplx-space-windows-vsock` crate. Cargo
target dependencies keep Unix service dependencies out of Windows builds and
Windows APIs out of Unix builds. The service entry point selects the current
OS backend explicitly. macOS retains its development/test capabilities; it is
not a qualified sandbox guest image.

## Guest update recovery

The experimental Windows backend implements the same manager-owned guest
update RPCs, version ordering, execution fences and host SQLite receipts as
Linux. It requires a 0.8.2-or-newer `windows-scm-two-slot-v1` guest;
legacy Windows services remain usable and refuse maintenance RPCs. Capable
images are eligible for default-on node-local automatic guest updates when the
node has a matching Windows bundle. `SPACE_GUEST_AUTO_UPDATE=0` disables new
automatic admissions on that node. See [guest updates](../../../docs/spaced-upgrades.md)
for policy, qualification and manager commands.

Build the service and CLI together, then write their descriptor beside the two
executables. Supply the clean source revision, actual build timestamp, workspace
release and guest-update marker used for that build:

```sh
python3 scripts/build/agent-bundle.py "$BUNDLE_DIRECTORY" \
  --platform windows --arch x86_64 \
  --revision "$SOURCE_REVISION" --built-at "$BUILT_AT" \
  --version "$WORKSPACE_VERSION" \
  --guest-update-required-since "$GUEST_UPDATE_REQUIRED_SINCE"
```

`SOURCE_REVISION` is the full lowercase commit hash; `BUILT_AT` is a UTC RFC3339
timestamp ending in `Z`; optional fractional seconds have at most nine digits
and no trailing zeroes. Both version values are stable SemVer releases, and the
marker cannot be newer than the workspace version. The logical service/CLI roles
and schema-1 canonical hashing stay unchanged. Image
preparation runs `install-spaced.ps1 -Bundle <directory> -EnableOperations` as
Administrator, with `recover-spaced.ps1` beside the installer. `-EnableOperations`
is required for update-capable images because the candidate self-test validates
filesystem access through the provisioned workload account. The directory
must contain `artifact.json`, `spaced-svc.exe` and `spaced.exe`. This is image
assembly, not a way to reset update history in a running guest. Remove the
assembly inputs before capturing the image. The qualified layout requires
`C:\ProgramData` and `C:\Windows` on the system drive.

For manager-owned guest updates, build the image with a 0.8.2-or-newer bundle
and the documented recovery tasks, ACLs, slots and workload account. The node
matches guest-reported version and recovery contract to its trusted Windows
image profile and installed target catalog. No template metadata edit or digest
allowlist is required. Custom image changes that damage recovery may require
manual repair; a reported version does not verify the installed SCM setup.

The workload Job Object lives in a private namespace whose boundary and ACL
require SYSTEM. A pre-existing job is refused rather than adopted. Tenant
processes cannot squat on the service namespace or open its termination handle.

Only slots A and B contain agent bundles. Selectors are bounded regular files
under `C:\ProgramData\SPACE\agent`, protected by SYSTEM/Administrators ACLs.
Journal writes precede selector replacement; NTFS rename uses write-through
and successful transitions flush the local volume. Reparse points are refused.
Inactive-slot replacement refuses mapped executables and open payload handles.
The volume flush deliberately covers NTFS namespace durability as well as file
contents. It runs under the journal lock, so heavy writes elsewhere on the guest
volume can delay both transitions and queued status reads.

SCM runs the selected `spaced-svc.exe` directly. Recovery reconciles its executable
path with journal authority on each invocation, writing only when the complete
command differs; a non-trial daemon refuses to
serve unless its executable is the committed slot. There is no separate launcher
binary and no permanently running old agent. Two SYSTEM scheduled tasks invoke
the committed agent's short `--recover-update` mode:

- `SPACE-Guest-Recovery` runs at boot and after an SCM failure. The service is
  demand-started, so the selector runs before every boot start. Arm and restart
  also request this task after persisting intent. Recovery can terminate the
  outgoing daemon before its RPC response is flushed; the host reconciles the
  durable receipt instead of assuming a lost response means the request failed.
- `SPACE-Guest-Expiry` runs every minute with `--expired-only`, recovering armed
  work, expired trials, stuck startup and stopped services. It retries failed
  starts even after the journal has settled. For an administrative service stop
  that must persist, disable both recovery tasks and SCM failure actions first.

The template-owned PowerShell entry point pins the committed executable while
holding the journal lock, releases that lock, invokes recovery and closes the
pin. This closes the read-selector/slot-reuse race without retaining a third
copy. Its CLI, paths and journal interpretation are permanent seed ABI, just
as Linux's selector entry point is. Changes require qualification against the
previous committed release; incompatible behavior requires a new contract.

Recovery checks current durable authority under the same disk lock as Commit.
A late task does not roll back a committed candidate. It terminates the old
service and its nested workload Job Objects, waits for their processes to
exit, selects once, updates SCM's executable path and starts the next daemon.
Startup records bind a 30-second monotonic deadline to the PID and process
creation identity, including administrative starts. Repeated observations and
SCM checkpoint/wait-hint reports cannot extend it. If a process hangs before
registering its start, recovery establishes the bound on its first observation;
that exceptional path can add one expiry interval. SCM Running publication
uses the journal lock too, so expiry cannot act on an earlier StartPending
observation after readiness wins. Commit opens trial workload admission only
after SCM readiness succeeds. Daemon journal operations retry lock contention
for at most two seconds before returning Busy; only acquisition is retried, not
trial adoption, self-test or commit side effects. Recovery retains its separate
five-second lock-acquisition bound. A durable commit followed by a startup hang
restarts the committed release. An uncommitted trial selects the fallback.

The expiry cadence adds up to one minute before recovery begins. Each task has
a 60-second execution limit and bounded retries; the manager retains its
210-second activation budget, not a claimed 40-second Windows bound. A task
execution limit alone does not kill a candidate: recovery explicitly terminates
and reaps its workload job. Failures stay visible in Task Scheduler history and
manager status. An unreadable journal is retried without replacing authority;
malformed metadata on a stopped or startup-expired daemon falls back through
the verified committed selector.

The boot UUID lives in a volatile registry key and survives service restarts.
The per-boot clock is `GetTickCount64`; recovery records the independent startup
deadline before asking SCM to start. A cold boot creates a fresh UUID. CH memory
restore retains guest kernel state, so the host's execution fence and restore
configuration remain necessary. Qualification must cover pause, restore and
fork; a successful native unit test does not establish those VM guarantees.

The shared maintenance gate counts process/file RPCs, open streams, retained
processes, live filesystem idempotency records and nested workload jobs. Force
terminates them; it never replays interrupted work. Environment configuration
uses Windows case-insensitive keys and accepts an empty map. Existing Windows
image policy still governs customer-visible capabilities: guest update does not
add PTYs, file watches or Linux loopback forwarding. Nonempty forwarding requests
are explicitly refused instead of silently discarded.

For image qualification, exercise committed crash recovery, failed candidate
exec/self-test, missing and late confirmation, a fully hung candidate, durable
commit before READY, boot interruption, force with descendants, two-slot reuse,
and CH lifecycle restoration. Keep the template outside production admission
until this matrix and the manager-driven canary pass.

`node.windows_guest_update` is the manager-driven canary. Use the standalone
node fixture above with `SPACE_SMOKE_NODE_RECOVERY=firmware-lifecycle`, a pinned
updater-capable image, and an installed policy selecting a newer Windows bundle.
It checks idle commit, repeated apply without restart, busy deferral, forced
termination of a parent and its child, checkpoint admission, pause/resume,
suspend/restore and cold-boot persistence. It creates and deletes its own VM.
Recovery fault injection and explicit rollback/slot-reuse qualification remain
additional checks; the canary does not replace them.

`node.windows_guest_recovery` qualifies local failure recovery in a separate,
newly created VM. It copies committed bytes into the inactive slot, injects a
synthetic armed journal attempt, suspends all candidate threads, and checks that
the installed periodic task rolls back and later restarts a stopped service with
a settled journal. This is local recovery evidence, not manager authorization
coverage. The scenario deletes its VM even on failure. Set
`SPACE_SMOKE_WINDOWS_ADMIN_SSH_CONFIG` to a local SSH config with a
`windows-recovery` entry specifying Administrator, its identity file, and the
pinned template host key. The fixture supplies the proxy through the node's
`guest-channel` API for its owned sandbox; it never copies the private key to
the worker or guest. The ordinary manager canary does not require this access.
Complete pending Windows servicing and reboots before capturing the test image.
An OS-initiated reboot during a scenario invalidates its execution evidence and
can replace the attested vsock endpoint; it is not an agent recovery result.
