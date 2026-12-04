# Execution environment identities

[Documentation](../README.md)

An execution environment binds a runtime, its host requirements, a guest
platform, boot inputs, isolation semantics, and an adapter compatibility profile.
Its reference is the SHA-256 of that complete definition. An artifact digest
identifies bytes; an environment reference identifies a particular combination
of bytes and execution requirements. Neither reference implies that those bytes
are installed, usable, or approved for execution on a node.

The original schema-1 contract describes the compiled **E0** definition: Linux/x86_64 host,
KVM, Firecracker 1.15.1, Linux/x86_64 guest, kernel 6.1.155, a hardware VM boundary,
and Firecracker snapshot format 9.0.0. The runtime digest covers the pinned
Firecracker and jailer binaries, not their download archive.

The implementation includes domain types, protobuf messages, a versioned JSON
codec, and explicit seed/build binding. E0 remains the default. Designated nodes
can select other approved compiled bindings through the regular APIs when the node execution policy allows them;
installation alone never authorizes selection. Cluster policy tables and fleet
selection are separate operations.

## Ownership and extension boundaries

| Concept | Meaning and owner |
|---|---|
| `HostPlatform` | Host OS family plus architecture. Policy cohorts must use both. Linux, Windows and macOS are distinguishable identities, not claims that this build implements their execution adapters. |
| `GuestPlatform` | Existing guest OS family plus architecture. It is independent of the host. Distribution/release, image provenance and mutable boot state remain template/sandbox concerns. |
| `RuntimeBinding` | A tagged provider reference. Schema 1 implements only `ManagedRelease`, with an exact binary digest and host target. A host facility must get a distinct provider when its adapter is implemented; it must not be represented by an invented installable artifact. |
| `BootProfile` | Schema 2 uses `ArtifactsV1`: a versioned boot contract identifier and immutable inputs with unique roles, kinds, formats, versions and digests. It does not prescribe a kernel, a particular guest OS, or executable filenames. Schema 1 retains `LinuxDirectV1`. Template rootfs and mutable per-VM state keep their existing owners. |
| Backend, payload layout, isolation | Backend and isolation describe mechanisms rather than runtime brands. Schema 2 uses `CatalogReleaseV1`: the trusted catalog owns binary roles and file layout, including single-binary releases. Download packaging and local paths are not wire contracts. The Firecracker layout remains only for schema-1 compatibility. Unknown/unspecified enum values are unsupported. |
| `ExecutionCompatibilityProfile` | Schema 2 uses `RuntimeV1`: an immutable machine/device contract identifier and an optional `StateFormatIdentity`. Absence explicitly means no memory-state contract; presence is a format requirement, not permission to restore. Schema 1 retains `FirecrackerSnapshotV1`. Approved replacements and per-operation capabilities remain catalog/adapter policy. |

Schema 1 describes the existing SPACE Firecracker direct-boot adapter. Its
command-line construction and device configuration remain adapter-owned; CPU,
memory, disks, and guest userspace remain workload/template inputs. Any future
environment-selectable boot or device configuration must participate in the
profile identity before it can affect execution. Schema-2 contracts are data:
adding a runtime that uses the existing managed-artifact mechanisms requires no
runtime-specific protobuf arm. Its adapter implements the boot and machine
contracts, and its catalog qualifies exact artifacts. A genuinely new shared
concept, such as a host-provided runtime facility, still requires its own model;
it must not masquerade as a managed release with invented artifacts.

Contract identifiers are bounded validated identifiers (for example a versioned
adapter ABI name), not free-form JSON, filenames or executable commands. New
semantics require a new contract identifier and therefore a new environment
reference. Adding a qualified replacement does not change an existing contract.
Readers preserve unsupported contracts as descriptions; execution admission
requires a reference in the node's trusted catalog and an implementing adapter.
No generic parser infers support from a name or matches arbitrary state versions.

Structural decoding and execution approval are separate:

1. `EnvironmentDescriptor::try_from` requires complete fields and consistent
   host target and profiles, rejecting mixed schema-1/schema-2 profiles and
   duplicate boot roles. The legacy profile remains Firecracker/Linux-specific;
   the schema-2 envelope is runtime-neutral. Structural acceptance does not
   certify a host/guest combination or implement its named contracts.
2. `EnvironmentDefinition` computes the content reference. Wire/document readers
   recompute it and reject a mismatched claimed reference.
3. The compiled environment catalog resolves qualified definitions. A
   well-formed candidate descriptor or approved downloadable artifact does not
   expand that set. This protocol extension adds no new qualified environments,
   installable artifacts or execution adapters.
4. Execution consumers must separately verify node usability and allowed
   selection. No caller may turn successful decoding into execution permission.

No source URL, cache/vendor path, environment variable, operator label, observed
health, enforcement mode, or installation job revision is part of this identity.
Local source/path configuration cannot become a second selection authority.

## Runtime-neutral encoding and rollout

Firecracker catalog definitions and decoded legacy definitions normalize to the
same generic boot and compatibility profiles used by other managed runtimes.
The Firecracker builder consumes these profiles; it no longer depends on a
Firecracker-specific protobuf profile. Runtime adapters still implement their
own boot and machine contracts.

Representation and identity versions are separate. `schema_version` describes
the wire representation; `identity_schema_version` describes the canonical
bytes hashed by the reference (zero retains the historical rule of using the
wire version). Existing Firecracker definitions use generic schema-2 transport
with identity version 1. The decoder accepts this combination only when every
generic requirement maps exactly to the original Firecracker contract. It
rejects extra artifacts, changed roles/formats/contracts, missing state format,
and incompatible host/guest/runtime combinations. New definitions use identity
version 2. Neither encoding conversion nor deployment changes persisted
references, selection policy, template hashes, or snapshot provenance.

The immutable old representation is retained privately at the codec boundary
for canonical hashing and stored schema-1 JSON. Consumers see generic profiles.
Historical records that omitted component formats keep their original binding
checks; native schema-2 identities require the declared formats.

The environment gRPC protocol accepts and emits only generic schema 2. Retired
profile and selection fields are removed, including their reservation declarations;
live field numbers and enum values are unchanged.
ResolveExecutionEnvironment callers continue advertising schema 2: transitional
nodes use that capability to return generic definitions during a rolling
upgrade. Nodes reject clients advertising less than 2. No legacy environment
response, reader, or Firecracker-specific environment protobuf message remains.
Selection acknowledgements and persist-before-activation rules are unchanged.

Deployment prerequisite: node-manager, builder, sandbox-manager and operator CLI
readers must first run the transitional migration that understands generic
transport with historical identities. Include rollback images in this gate.
Both deployment orders between that transitional version and this removal are
supported; jumping from a pre-migration version is not. A later rollback to a
pre-migration reader requires restoring the transitional server first.

The historical canonical/JSON reader remains because persisted references still
need it; it is not a legacy gRPC API. Runtime control also uses only the generic
launch, VM-state, capture and restore routes; the old routes and fallbacks are gone.

Schema-2 artifacts are canonicalized by unique role. Every artifact's kind,
version, digest and format, both contract identifiers, and the presence/value of
memory state participate in native schema-2 identity. A kernel-free boot profile
is representable; its adapter still has to implement it. Synthetic round-trip
and canonical fixtures exercise the wire shape without qualifying a runtime.

## Persisted-state provenance and restore compatibility

Snapshot metadata records the producing runtime, guest platform, environment
binding when present, and `StateFormatIdentity { format, version }`. This applies
to sandbox snapshots and template base snapshots. The state format identifies
the persisted VM state, independently of the runtime's release version. The
compiled Firecracker catalog currently maps 1.15.1 to format 9.0.0 and 1.17.0 to
12.0.0; those releases cannot load each other's state under the current adapter.

Producer provenance and loader compatibility are separate facts. Preserve the
snapshot's original producer when a compatible loader is selected; record the
runtime that actually executes the restored VM separately. A memory restore
resumes the snapshotted guest kernel. Selecting another guest kernel requires a
cold boot, even if another VMM can read the memory-state format.

Today, bound snapshots require their exact qualified environment. The legacy
Firecracker loader predicate in
[`runtime_inventory.rs`](../crates/l40_api/node/runtime/core/src/runtime_inventory.rs)
requires the same format name and major version, with the snapshot's minor
version no greater than the loader's; patch versions do not affect that check.
Passing this predicate alone does not authorize cross-environment restore.
CPU features, host/KVM requirements, device configuration and attached resources
also constrain restoration, as described in
[Firecracker's snapshot compatibility documentation](https://github.com/firecracker-microvm/firecracker/blob/v1.17.0/docs/snapshotting/versioning.md#snapshot-compatibility).

Keep `StateFormatIdentity` as a format identity. Its version is an identifier;
SemVer interpretation belongs to the Firecracker adapter, not generic SQL or
protobuf consumers. A future adapter may require an opaque version, a machine
and device profile, an explicit compatibility set, or an exact build pair. It
may have no memory-state support. Equal version strings across providers do not
establish compatibility. Add the concrete profile and evidence with that
adapter's first restore consumer, without changing existing format meanings.

## Disk images and boot compatibility

Disk compatibility is independent of persisted VM-state compatibility. SPACE's
current `rootfs.ext4` is a raw block image containing an ext4 filesystem;
Firecracker exposes the block device, while the guest kernel interprets ext4.
The filesystem must be supported by that kernel, as described in
[Firecracker's rootfs setup](https://github.com/firecracker-microvm/firecracker/blob/v1.17.0/docs/rootfs-and-kernel-setup.md).
An ext4 feature can also constrain guest kernels and host tools that check,
mount or resize the image; unknown incompatible features cannot simply be
ignored. See the [ext4 feature rules](https://docs.kernel.org/filesystems/ext4/super.html).
Neither the filename nor a VMM release number proves bootability across all
future kernels and adapters.

The first consumer of richer disk metadata must distinguish these requirements:

| Requirement | Meaning and owner |
|---|---|
| Representation | Raw block image, a versioned disk container, or a filesystem tree. Template/image metadata owns the representation and required container features; the consuming adapter reports what it can attach. |
| Dependencies | Backing images and other required disk resources must retain resolvable identities and lifetimes. A digest of the top-level container alone does not establish a complete disk. |
| Layout and filesystem | Whole-device filesystem versus partitioned disk, filesystem types and required feature flags. Image metadata owns requirements; guest kernels and any host-side image tools must support the operations they perform. |
| Boot and guest requirements | Guest OS/architecture, direct-kernel versus firmware boot, required devices and guest drivers. The template/image owns guest requirements; the environment and adapter supply compatible boot and device semantics. |
| Packaging | Compression and transfer encoding remain separate from the representation presented to the VM. Unpacking an image does not establish runtime compatibility. |

Guest distribution/release, such as Ubuntu 22.04, belongs to the image or recipe
identity in addition to the guest OS family. Mutable per-VM boot state belongs
to the sandbox or its state artifacts, not immutable runtime installation.
Runtime-manager provisions runtime components; template/image owners describe
disk requirements, and execution admission matches them to adapter capabilities.
Prefer those requirements over a growing image-level allowlist of VMM versions.

These distinctions do not allocate new disk schema variants. Keep existing
`ArtifactComponentMetadata.format` and manifest fields unchanged; introduce a
versioned representation with its first implemented consumer and migration.
Do not reinterpret an old field or add guessed disk/container variants to E0's
canonical definition.

## Requirements for environment observations and admission

The next environment inventory and placement implementation must:

- Distinguish installation, verified usability, execution approval and qualified
  operation support. Report snapshot creation and loading independently, including
  the writer format and supported loader profiles. The legacy inventory's
  `can_create`/`can_load` projection is not sufficient environment-level evidence.
- Preserve producer metadata through snapshot publication, upload, restore and
  template base-snapshot paths. Keep the snapshot's disk dependencies associated
  with its memory state; a compatible state loader does not prove disk usability.
- Apply the same adapter compatibility rules at placement and node admission.
  Direct placement's current major-only state-format comparison is insufficient
  evidence where node admission also checks minor versions. Preserve the legacy
  projection for old readers during migration; do not use it to admit new
  environment-selected work.
- Treat unknown profiles, absent operation support and stale observations as
  insufficient evidence. Node admission must recheck usability because published
  observations are not reservations. An incompatible request must not silently
  choose another environment or degrade restore into cold boot.
- Keep cross-environment restore disabled until a separate qualified change
  covers loader selection, CPU/host/device constraints, disk dependencies,
  producer-versus-loader recording and mixed-version rejection tests. Include
  compatible, incompatible, missing-evidence and unsupported-operation cases.

This is guidance for the owning implementations. It adds no policy tables,
protobuf fields, configuration variables or execution behavior. Concrete disk
profiles and other runtime adapters remain separate changes with real consumers.

### Inventory collection evidence

`PublishNodeState.execution_observation` distinguishes successful collection
(including an empty inventory) from an unavailable node-manager. An omitted
observation with no legacy inventory means this publication did not sample
execution inventory. It neither clears nor refreshes the previous observation.

The cluster records `execution_inventory_status` and
`execution_inventory_received_at` on `node_status_snapshots` in the same
transaction as the runtime/component projection. Both are NULL until a report
is received; unrelated publications preserve them. A complete empty inventory
clears that projection. Unavailable collection retains the last artifact rows
for diagnostics but marks the observation unavailable. Legacy-only reports
replace the old projection and record `legacy`, including after a node-ctl
rollback; they do not establish support for the observation protocol.

New publishers may duplicate a complete inventory in the legacy field for old
cluster readers. New readers reject disagreement between the two fields,
unavailable reports carrying an inventory, and unknown or missing outcomes.
These are protocol errors: the whole request is rejected with `InvalidArgument`
rather than acknowledging contradictory evidence as a collection failure.
Readers supporting the observation envelope serialize replacements by locking
the registered node, including when the inventory is empty. Artifact writes
still precede the status upsert, preserving the lock order of legacy readers.
A failed publication rolls back both the observation and its artifact
projection, together with other writes in that request.

`execution_inventory_received_at` is control-plane receipt time, not a node
sampling timestamp or an environment readiness attestation. Inventory receipt
does not establish host prerequisites, operation compatibility, or freshness of
particular bytes.
Placement acts on these columns only while the environment placement gate is
`on`; `shadow` only counts by them (see "Placing work by environment"
below). Deploy the migration
and cluster readers before node publishers; older readers ignore the new field.
During a mixed cluster-reader rollout, old readers can update artifact rows
without updating observation receipts. Neither strict rejection nor an
unavailable observation is a placement quarantine.

Node-ctl samples on the node-status facet's periodic reconciliation.
Cluster-role nodes omit the sample. The shared node-manager channel is reused;
connection readiness plus inventory RPC share a five-second budget.
Failure, an unsupported RPC, or timeout publishes an
unavailable observation; it does not abort publication of the remaining node
status. The next node-status publication, a periodic tick, a dirty node-status
sync or a retry of a publish that could not reach internal-api, samples again
rather than replaying a cached inventory. Other facets omit the observation,
leaving its receipt unchanged.
A successful collection populates both the report and the identical legacy
inventory so old cluster readers retain their existing behavior.

Execution collection accompanies only the node-status facet. Sandbox and
template censuses run as separate outbound publications and can also refresh
node status; an execution protocol error does not reject those separate
requests. Failed publications remain reconciliation errors. One whose connect
to internal-api failed, or whose connection was lost, is retried within
seconds with a new sample. One internal-api answered with an error of any
code, a rejected protocol error included, or whose stream internal-api reset,
waits for the next periodic tick, which retries with a new sample. A
persistent protocol defect needs a publisher fix, not a successful
acknowledgement of the rejected report.

The inventory polling period (60 seconds by default) isn't itself a heartbeat
freshness guarantee. The node-status freshness window is derived from the
node's reported poll interval with margin: two intervals plus 30 seconds,
150 seconds by default and never more than 10 minutes, so a node that publishes
only on its tick doesn't read stale between ticks. node-ctl caps its poll
interval at 285 seconds, the longest whose two ticks plus slack fit in the
10-minute cap. A publication that reports no interval keeps the node's stored
window. First-boot artifact staging may exceed the five-second collection
budget and legitimately report unavailable until a later sample succeeds; the
previous artifact rows remain in place.

Repeated complete samples advance the collection receipt without replacing
unchanged runtime, guest, state-format or component rows. Reconciliation deletes
missing entries, inserts new ones and updates changed flags; a capability can
also be revoked on a retained runtime. Duplicate entries are combined within
the current sample, never with flags from an older sample. Unchanged artifact
row timestamps stay unchanged, so use the receipt to diagnose collection age.
This still issues one separate status publication per tick and performs scoped
database reconciliation; it avoids full inventory rewrites, not all database
work. Keeping this publication separate isolates protocol errors from censuses.

## Canonical identity and stored representation

The schema-1 canonical encoding is defined by
[`canonical_descriptor`](../crates/l20_domain/execution/common/src/environment.rs)
and the independent [E0 golden vector](../proto/execution/v1/fixtures/e0.canonical).
It uses UTF-8 ASCII text, a domain separator, schema version, fixed field order,
canonical scalar spellings, and a final LF. Identifiers exclude delimiters and
newlines; digests use lowercase `sha256:` plus 64 hex digits. Schema 1 has named
runtime and kernel slots, not unordered artifact arrays. A future collection
needs an explicit ordering/duplicate rule in its new schema.

Hash the exact canonical bytes with SHA-256. E0's reference is:

```text
sha256:3168c96b5719ce62543ae53e6641a4eb80416a9f01e5585f6f76c3c70111fa0b
```

The [JSON fixture](../proto/execution/v1/fixtures/e0.json) is the versioned stored
representation: `{schema_version, reference, descriptor}`. JSON ordering and
whitespace do not affect identity. The stored codec requires canonical scalar
spellings, rejects duplicate/unknown fields (including nested legacy types), and
verifies the reference on every load. Protobuf conversion validates required
messages, enums and oneofs, rejects noncanonical digest spellings, and checks the
same reference. JSON/protobuf serialization bytes are never hashed.

The first owning policy store must persist the immutable definition and reference
consistently and check them on load. It must use forward migrations and preserve
authoritative execution records and retained jobs. This change defines that
document boundary without adding unused SQL tables or modifying applied
migrations. Document round-trip tests establish codec compatibility, not a claim
that a database backfill or end-to-end rollout has been exercised.

## Rollout and unknown data

Existing `ExecutionMetadata`, inventory messages, and enum field numbers retain
their wire and JSON meanings. They are not evidence of environment support and
cannot be converted into an approved environment merely from a version string.
Legacy-to-E0 attribution must be implemented by the binding consumer under the
stock-image compatibility rules; missing or ambiguous evidence must not become
an inferred Linux/E0 binding.

New environment consumers require positive evidence that the peer supports both
the schema and the qualified environment reference. The builder now requires
`ResolveExecutionEnvironment` to return a checked definition and matching bound
execution metadata; `Unimplemented`, missing fields, and conflicting evidence
fail the build. Sandbox-manager requires a bound prepare request to receive the
same reference before persisting the response or launching. An old node-manager
that drops the field cannot acknowledge a bound request.

Protobuf readers normally discard unknown fields. Therefore **any new required
meaning**, including a new field or provider/profile arm, requires a new
environment schema version. Readers reject unknown/zero schema versions, unknown
enums, and absent/unknown required oneofs. A sender cannot rely on an old reader
to notice an extra field under schema 1. Additive transport compatibility does
not substitute for explicit capability negotiation. Do not infer support from
successful protobuf decoding or the old installation projection.

Tests cover frozen legacy metadata wire bytes, E0 wire/document round trips,
reference mismatches, missing/unknown values, unsupported combinations, and
catalog rejection of well-formed but unqualified candidates. Binding tests also
cover missing peer acknowledgement, contradictory execution observations,
manifest publication, SQLite JSON round trips, and PostgreSQL write-once storage. A real Linux/KVM build,
publish, pull and boot remains the deployment acceptance test.

## Seed/build binding and deployment

`ResolveExecutionEnvironment` is a read-only node-local RPC with the node-status
peer allowlist. An omitted reference requests compiled E0; an explicit reference
must resolve to an admitted compiled definition. Node-manager requires Linux and a
non-overlapping managed-store layout, verifies that binding through the execution inventory,
and returns the definition with matching execution observations. Prototype layouts
that retain unverified external execution cannot produce this binding. The RPC
is an observation, not a reservation or an activation operation; prepare and
launch resolve again. E0 artifacts remain protected from removal.

The builder distinguishes verified bindings from legacy execution before resolution:

- An explicit scratch request resolves exactly its admitted environment; any
  recipe kernel pin must agree. Without a selection, unpinned Linux/x86_64 scratch
  builds resolve E0, while custom-kernel recipes and ARM scratch builds retain
  their unbound contract and supplied kernel pin. Neither path scans for
  the newest runtime, and inherited selector variables are overwritten. Binding
  changes only the execution/schema fields, preserving seed image provenance.
- Derived builds require readable base and actual sandbox execution metadata.
  An explicit or inherited environment reference must resolve and match both observations.
  Unbound bases remain unbound; missing kernel identity is not silently attributed
  to E0. Kind's bootstrap seed records the actual staged kernel digest so new
  seeds carry complete evidence. Missing execution metadata still fails closed.

Resolver errors never downgrade a bound build to legacy execution. Constructing
an image records its target; it is not evidence of a successful VM boot.

New bound `metadata.json` and `manifest.json` use schema 3 and carry
`execution.environment`. Schema 2 remains the unbound shape. A schema/binding
mismatch fails validation; the old schema-2 reader rejects schema 3. The
reference survives normalization, immutable manifest publication, the execution
JSON stored by template-manager and the control plane, worker preparation, and
sandbox metadata. No table migration or backfill is required. The reference is
not a substitute for binary verification or an arbitrary execution permission.
A same-rootfs registration cannot add, remove or replace the retained manifest's
binding by refreshing metadata; it fails before changing the existing release.
A template-manager registration bound to another environment's cache partition
is a separate node-local build instead (see "Template caches per environment").
Control-plane registration likewise rejects contradictory execution metadata
before changing tags or storage locations. Identical retries and metadata-free
tag updates preserve the original evidence; a NULL record may be filled once.

Deploy the new control-plane, template-manager, sandbox-manager and node-manager
readers before enabling builds with the new builder. Until readers are upgraded,
new builds or bound-template consumption may fail closed; existing unbound
workloads retain their previous execution behavior. Production qualification
covers only Linux/x86_64 E0; ARM builders continue producing unbound templates.
A legacy base needs complete matching evidence before opting into a binding.
Do not strip a binding to make a template load on an old reader.

For rollback, stop producing bound releases and use retained schema-2 releases
with the old services. Keep compatible readers while bound templates or their
sandbox/snapshot records remain in use: older JSON/protobuf readers outside the
template schema gate can discard the new field. This change does not claim
fleet-wide capability placement or snapshot-version negotiation. Explicit environment selection adds local admission; cluster-wide provisioning
follows separately. Installing 1.17.0 still does not select it.

## Bounded audit of existing contracts

This audit concerns the six boundaries touched by the environment-contract and
provisioning work. It is based on the repository schema and readers/writers,
not inspection of live deployment versions. The owning implementation must
establish deployed migration/peer versions before a cutover. None of the
deferred replacements below authorizes destructive resets or reinterpretation
of existing data.

| Existing boundary | Disposition and target semantics | Owner and delivery | Compatibility/removal criterion |
|---|---|---|---|
| `RuntimeIdentity`, `RuntimeInstallation`, `NodeExecutionInventory`; PostgreSQL `node_runtime_installations` keyed by `(node_id, runtime, runtime_version)` and its dependent projections | **Keep** release metadata. **Replace with first consumer** its use as sufficient environment capability: observations need complete environment reference plus host/usability evidence. This PR adds the separate definition/reference, not a renamed installation row. | Execution-common owns definitions; node-ctl publication and cluster storage own the later provisioning projection; placement migration follows publication. | Preserve old inventory for old readers during rollout. New admission requires new evidence. Remove the old admission dependency only after every reader migrates; old release diagnostics may remain useful. |
| `GuestOperatingSystem`, `GuestPlatform`, `ArtifactComponentKind` | **Keep** their current meanings. **Replace now** missing host identity with separate `HostPlatform`; do not infer host OS from guest OS. | Execution-spec/execution-common, this contract. Template owner adds distribution/release with its first guest-image consumer. | Additive messages preserve old guest fields and enum numbers. There is no guest-field migration/removal in this change. |
| Runtime-manager `AvailableArtifact.architecture` and `ExecutionArtifact.architecture` | **Keep** legacy architecture evidence; it is not a full target or placement requirement. **Replace now** in new descriptors with explicit host target for runtime bytes and guest platform for the direct-boot kernel. | Execution-common owns descriptor targets now; runtime-manager owns richer diagnostic target fields with the first additional installer/target. | Do not silently change the old strings' meaning. Retire their placement use when consumers use typed targets; keep diagnostic evidence as needed. |
| `ExecutionMetadata`, node `requested_execution`, string runtime selectors and CLI `--runtime fc` | **Keep** current adapter selection/recorded metadata. **Replace with first consumer** as complete selection authority: explicit environment references and actual resolved execution metadata through seed/build, then benchmark launch. | Template/build and node-manager owners: E0 binding is implemented here; explicit selection uses the compiled catalog and deployment admission. | Validate legacy aliases and reject contradictory old/new selectors at the consuming boundary. Unbound legacy paths remain unchanged until stock-image attribution is implemented; removal requires migrated writers/readers and durable records. |
| Runtime-manager SQLite `operation_results`, shared `jobs`, `InstallOperation` JSON and dedupe | **Keep** `install_kernel`, `uninstall_kernel`, `install_release`, `uninstall_release` as accurate existing operations. Environment policy does not change their identity or replay semantics. | Runtime-manager owns the first new operation kind and any versioned payload migration. | Preserve retained-job decode/replay and `(action, artifact identity)` dedupe; policy revision is correlation only. Verify deployed migration level before evolution. The historical prototype reset is not a future migration strategy. |
| Firecracker paths, sources, local catalog JSON and POSIX protection configuration | **Keep** inside the Linux/Firecracker installer/store adapter. Portable policy references approved environments, not paths or arbitrary hashes. New identity has no ENV selection authority. | Node-manager/runtime-manager own adapter configuration; provisioning/source integration owns managed-store/bootstrap precedence. | Existing configuration keeps its semantics in this PR. The first replacement must define precedence and remove old knobs only after bootstrap, restart and rollback consumers migrate. |

Schema anchors:
[`PostgreSQL baseline`](../db/postgres/20261002070625_baseline.up.sql),
[`runtime-manager artifact operations`](../db/runtime-manager/20261012064915_artifact_operations.up.sql),
[`durable operation payloads`](../crates/l40_api/node/runtime/manager/server/src/installs/operations.rs),
[`execution protocol`](../proto/execution/v1/execution.proto), and
[`artifact diagnostics protocol`](../proto/node/runtime/manager/v1/manager.proto).

The artifact catalog's kernel/runtime-line association is source/compatibility
evidence, not a new kernel identity. Benchmark admission must validate exact
pairs without relabeling or duplicating the 6.1.155 pin. Lifecycle portability,
host-provided runtimes, firmware boot, guest release metadata and richer snapshot
compatibility remain owned by their first real adapter/guest consumer. These
follow-ups do not block this contract slice or expand it into a whole-platform
schema redesign.

## Explicit environment selection

### Execution artifact integrity

Artifact identity, execution approval and host integrity enforcement are separate
properties. The supervisor's `VerifiedRuntimeLaunch` input names a complete
environment and requires authenticated, immutable runtime and boot sources.
It contains no host paths or filesystem mechanism. An adapter must reject unknown
integrity requirements; a signature check alone does not establish immutability.
Host and guest platforms retain their independent meanings.

On Linux hosts supporting the fixed fs-verity profile, node-manager creates
root-owned execution copies of the approved Firecracker, jailer and guest kernel
under the cache's `managed` namespace. The durable artifact store remains on its
existing filesystem. Initial copies are checked against their content SHA-256;
cache files are sealed and measured against independently pinned verity digests.
The profile uses SHA-256, 4096-byte blocks and no salt. Verity digests are separate
catalog metadata: E0 and the other environment references do not change.

Managed runtime and kernel directories use `<version>--<12 hex digits>`, where
that suffix is a SHA-256 prefix used only as a locator. Catalog pins, execution
identities and verification retain full digests. An existing directory whose
bytes do not match the requested full pins is refused; a prefix collision never
overwrites or adopts another artifact. Removal also checks the full digest.
The same naming rule applies to the execution cache. Upgrade the supervisor
first: it accepts both full-digest and compact locators before node-manager or
runtime-manager can publish compact names. Historical installs require no rename;
readers and removal retain full-digest support and verification. Before rolling
back to a supervisor that accepts only full-digest names, drain executions using
compact artifacts and restore compatible full-digest installations. Baked E0
paths are unchanged.

Existing cache files are sealed in place. Node-manager warms the cache in tracked
background work at startup; inventory consumers await the same serialized discovery,
while unrelated lifecycle RPCs can serve. For missing copies, source presence is
checked first. A read-only fs-verity measurement ioctl on the existing cache
parent (or its nearest existing ancestor) selects the filesystem backend before
sealed-layout checks or namespace creation. No probe files or directories are
created. Definitive API support or absence is memoized per device within one
inventory rebuild; I/O and permission failures are not cached as unsupported.
Unsupported filesystems retain the previous source-specific SHA-256 checks and
do not acquire the sealed cache's additional layout requirements. Managed source
protection remains mandatory in either backend. Once sealed execution is selected,
file-level refusals, including unsupported parameters or a signature-policy
refusal, never authorize legacy fallback. Existing sealed copies are measured
without rehashing their entire contents or issuing fsyncs. An empty protected
cache directory, including a release with only an empty `bin/` remaining, is
republished. Existing files, symlinks and unexpected entries are retained for
operator repair. Baked kernel sources retain the execution cache's sticky-parent
protection; durable store checks stay strict. Both verification and sealed staging
require a source image to be named `vmlinux.bin` when reading that source;
another filename receives an explicit layout error. Reusing a complete sealed
cache copy does not consult the unused source's filename.

Cache publication and cache recovery have distinct outcomes:

| Observed cache state | Admission and recovery |
| --- | --- |
| Missing target, valid source | Copy while checking SHA-256 and size, seal, then compare the compiled verity measurement. Fresh publication under the namespace lock needs no second SHA-256 pass. |
| Valid unsealed file | Check its size and SHA-256 through the opened descriptor before sealing that inode. Existing readers and hard links retain it. |
| Corrupt or truncated unsealed file | Refuse the binding without enabling verity. The file remains mutable for repair from an approved source; a changed file invalidates inventory. |
| Correct sealed file | Measure and reuse it without rehashing content. The original source need not remain present. |
| Wrong sealed measurement or unsafe ownership | Refuse the binding. Repair requires replacing the invalid copy or correcting its protection; there is no legacy downgrade. |
| Empty planned directory skeleton | Reclaim and republish it. Partial files, links and unexpected entries are retained for explicit repair. |
| Transient staging I/O | Retain the failure and retry discovery on an inventory query after the backoff, or earlier when watched paths change. |

Equivalent baked kernel labels are alternatives for one artifact identity. A
verified copy produces one usable component without an unavailable entry. Only
exhausting the alternatives records a single failure; a transient alternative
keeps the binding eligible for retry. Managed copies remain authoritative and
are never bypassed by trying baked alternatives.

A failed binding is not advertised as usable. Repeated permanent refusals need
operator repair; retrying a sandbox request alone does not repair cache contents.
There are no mutable verification receipts. A mismatch withdraws the affected
binding and never authorizes another copy with different bytes.

Node-manager supplies locations through the Firecracker adapter's existing binary
path fields. The portable `VerifiedRuntimeLaunch` envelope remains independent of
host paths and mechanisms. The supervisor validates that both locations name the
compiled release layout, checks the same full directory ancestry as staging, and
authenticates bytes against its own cached catalog. No shared location pointer or independent
supervisor environment-variable setting is needed.

Resolution carries the selected environment and each boot component's integrity
into launch preparation. Compiled protected boots reject missing component
protection. Historical unbound custom-kernel execution remains a deliberate legacy
path, with a warning sampled once per minute per process and a
`node_mgr.execution.legacy_source_launch` counter for every successful launch; it does
not claim complete-environment integrity. Adoption of a resident VM skips cold-launch
integrity admission and does not count as a legacy launch. The supervisor validates
request identity and the persisted execution fence before adoption; it consults the
current catalog and source layout only when spawning a new process. An unknown
catalog reference therefore blocks a new launch without blocking recovery of an
already resident execution. Adoption acknowledges the request contract, not the
resident process's artifact identity. An empty node reports
absent artifacts rather than failed verification.
At launch, runtime-supervisor opens and measures the jailer, then executes that
same descriptor. It also authenticates the Firecracker source in the protected
cache. The stock jailer then copies Firecracker by path; the acknowledgement
does not attest the copied bytes, and path replacement by host root is outside
this guarantee. Explicitly tagged protected-launch admission refusals preserve their
`InvalidArgument` or `FailedPrecondition` status through node-manager and occur
before recording a CPU launch budget or spawning a process. Transient errors
opening, measuring or inspecting sources retain retryable `Internal` status and
carry no admission-refusal tag. Other supervisor failures keep the previous `Internal` mapping. The upstream
jailer retains its independent per-VM executable copy and isolation behavior. Node-manager authenticates the kernel descriptor and links
that inode into the jail. Stacked rootfs, memory and encrypted-snapshot directory
binds are drained by the same bounded cleanup operation for launch recovery and
teardown. Final-component symlinks are inspected without following them and
removed as links. Device teardown and recursive jail removal only follow a successful
drain; an unmount failure, exhausted cleanup budget or failed device teardown
preserves the remaining artifacts and cleanup evidence. Launch refuses reuse,
and teardown returns an error before releasing cleanup ownership. Each attempt
allows at most 32 unmount calls. If all 32 detach mounts, a subsequent attempt
confirms that the path is clear or continues draining it. Durable teardown jobs
retry with backoff.
A start request may need retrying; persistent unmount failures need operator
inspection and repair. Failed cleanup must not permit reuse of an old executable.
Mutable rootfs and snapshot artifacts are outside this sealing contract.

The privileged Rust CI lane runs the sealing and authenticated-link tests on its
disposable btrfs filesystem (`SPACE_NOCOW_TEST_BTRFS_DIR`). With
`SPACE_CI_REQUIRE_TEST_PRIVILEGE` enabled, missing privilege, a missing fixture,
or unsupported fs-verity fails these tests rather than skipping the assertions.

These protections trust the host kernel, node-manager, supervisor and namespace
ownership. They do not establish supply-chain provenance, attest an adopted
running VM, or defend against host-root compromise. Containment and slot-UID
cleanup remain necessary even when source artifacts are sealed.

Deploy supervisor readers before node-manager writers on capable hosts. Verified
requests omit the legacy sandbox ID, so an old supervisor rejects
them before spawning; successful replies acknowledge the environment reference.
Legacy supervisor requests remain accepted with their existing protection. Unsupported
host kernels or filesystems emit an explicit warning and retain SHA-256-verified
legacy execution without claiming the new integrity guarantee. Integrity failures
on a supported backend do not take this fallback. Staging resource or I/O failures
also leave the affected binding unavailable instead of downgrading it. Transient
failures, including disk exhaustion and I/O errors, permit rediscovery on subsequent
inventory requests after a ten-second backoff. Unsafe directories require repair;
changes to any execution-cache ancestor invalidate the observation. Fleet-wide
mandatory enforcement requires a separate capability/admission rollout.

Commissioning must check the running host kernel's `CONFIG_FS_VERITY` and the
execution-cache filesystem, including the loopback cache used without NVMe.
Before rollout, inspect the complete configured cache path with `namei -l` on a
canary of each image type; a symlinked or writable non-sticky ancestor is refused.
Node-manager must retain `CAP_DAC_READ_SEARCH`: linking the authenticated kernel
uses [`linkat(AT_EMPTY_PATH)`](https://man7.org/linux/man-pages/man2/linkat.2.html).
Sealing a kernel binary cannot enable fs-verity in the host running SPACE.
Keep host filesystem and kernel support while sealed cache files remain in use;
reverting a node service does not unseal those files.
Measure warm-cache and cold-cache launches independently; no activation-latency
guarantee follows from the digest ioctl's constant-time behavior alone.

To author additional trusted measurements, first authenticate the artifact's
existing SHA-256, then use `fsverity digest --hash-alg sha256 --block-size 4096`
with no salt. Source/signing changes must preserve existing environment identities
or introduce separately qualified environments. See the
[Linux fs-verity documentation](https://docs.kernel.org/filesystems/fsverity.html).

### Selection and lifecycle

The compiled execution catalog approves complete runtime, kernel and
compatibility bindings independently of downloadable artifact pins. It includes
three Linux/x86_64 bindings: E0 (Firecracker 1.15.1 / Linux 6.1.155),
Firecracker 1.17.0 / Linux 6.1.155, and Firecracker 1.17.0 / Linux 6.18.44.
The 1.17.0 / 6.18.44 binding has reference:

```text
sha256:959f1181ac69f0dde7125fbc81be6fcd75b64e9e06e7a393f067b96eb6fb2ac4
```

The 1.17.0 / 6.1.155 binding has reference:

```text
sha256:6e97c03b2523af6cc7b8e67bcde3fd89cf756c1958b10c24472aeadd68a32e0a
```

Installation does not select an environment. Node-manager loads an explicit
allowed/default policy at startup. Absent settings retain E0 and historical
unbound contracts; `SPACE_ENV` is not an admission signal. Compiled names resolve
to complete references, while `legacy` separately permits historical contracts.
The policy is rechecked on exact prepare and launch admission.

Artifacts belonging to compiled bindings are removal-protected independently of
deployment mode, installation state and service restarts. Retiring a binding will
require reference-aware fleet and node guards. Keep compatible readers while
bound templates and sandbox records remain. Removing execution permission is not
a workload retirement or artifact deletion operation.

Node-manager verifies each environment's release and kernel from the managed
store and stages its kernel into the execution cache. Cache loss triggers
reconstruction. Missing or corrupt non-default artifacts cannot replace or
withdraw E0. Each compiled binding records its qualified lifecycle support; the
1.17.0 / 6.18.44 and 1.17.0 / 6.1.155 bindings support cold execution and
same-environment memory snapshots. Cross-environment restore requires a
qualified compatible loader; each snapshot retains its original producer binding.
The 6.1.155 kernel keeps its existing artifact identity when paired with 1.17.0.
Non-default snapshot capture carries an environment reference alongside the
sandbox identity on `CaptureVmState`. The serving node verifies the running
sandbox's metadata and resolves its exact binding for restore before capture.
This enforces qualification even if the node restarts between a preflight and
the mutation. During the bridge rollout, fallback to an older route preserves
the bound identity and refuses peers that cannot honor it. After removal of the
legacy routes, all peers and rollback images must meet the rollout gate below.
Retain qualified node versions while their snapshots exist: downgrading a loader
is not a retirement operation.

`StartBuild` and `Create` accept an additive environment input. It contains the
reference and recipe or template; the environment determines the runtime. Legacy
recipe/template/runtime fields are mutually exclusive with that input. An old
builder sees no required recipe; an old sandbox manager sees no required runtime.
Both reject before doing work, including after a capability preflight followed
by a service restart. `GetExecutionCapabilities.environment_selection` advertises
understanding of this protocol, **not support for every environment**. Successful
selected responses must acknowledge the exact reference. Clients never retry a
missing acknowledgement as an unselected request. A preflight on an old service
returns a retryable availability error; rejection after a reconnect remains an
explicit error, with no fallback. A timeout after submission is ambiguous: inspect
the returned job/sandbox identity if available before retrying.

Roll out readers first: node-manager, template-manager, sandbox-manager, then
builder and operator clients. Ordinary unselected E0 traffic continues during
mixed versions. Submit non-default work only after compatible readers are
deployed on the target nodes with the requested policy. Work sent early fails explicitly; it does
not require a cluster-wide outage. A queued selected build retains its reference
in a versioned job payload. A downgraded worker cannot decode that payload as an
ordinary build and silently substitute E0; such work must be inspected/resubmitted
after upgrading, not treated as successful.

A selected cold-boot consumer must match the template's guest, runtime family
and kernel digest. Its runtime version may differ from the template producer.
The template's stored metadata is never relabelled. Create saves the selected
execution with the sandbox and cleanup intent before acknowledging success.
First Start, service restarts and later cold starts retain that exact consumer.
Disk metadata records its producer; it cannot override the saved selection, and
conflicting guest or kernel inputs fail. Snapshot producer evidence stays in the
snapshot manifest, independently of the sandbox's current consumer.

### Admin system-template builds

`POST /admin/api/v1/system-templates/{template}/builds` accepts an optional
`environment` digest. Older API servers reject the new field because system
build requests deny unknown fields. Clients omit it entirely when selecting
the bundled recipe, retaining compatibility with those servers.
`GET /admin/api/v1/system-template-environments` lists
qualified runtime/kernel pairs and their immutable references; qualification does
not imply installation or admission on a particular builder.

After choosing an admitted pair from that catalog:

```bash
space-admin-cli template build seed --environment "$ENV_REF" --async
```

No `latest` tag moves unless `--publish-tag latest` is supplied. Selecting a pair
makes its kernel authoritative instead of the bundled seed recipe's kernel pin.
This builds seed independently of any other template. Promotion is a separate
tag assignment and does not require another template to exist.

The API forwards the fail-closed environment wire arm and requires an
acknowledgement. If the gateway does not acknowledge selection, inspect the
recorded job before retrying. Idempotency fingerprints include the pair, so a
key cannot be reused for a different runtime/kernel selection.

Unpinned scratch builds use the configured default, refusing when it is unusable.
Derived builds and new node-local cold sandboxes prefer the bound source when
allowed and usable. Only a revoked or unavailable source permits fallback to the
newest allowed qualified consumer with the same kernel. Adding an allowed binding
therefore does not upgrade a usable source or contaminate an exact benchmark arm.
Explicit requests never fall back. Existing sandbox stop/start retains its saved
consumer. After a failed restore that saved consumer may be the newly selected
loader; its kernel identity is unchanged and cold admission rechecks policy.
Unselected cluster-directed work, new pool members and warm creates persist the
template's exact binding instead. A warm start restores through a consumer that the node
selects from the base snapshot's producer, so it can differ from that binding,
and Start refuses a base snapshot recorded under another environment, or one
without provenance for a non-default binding. Pool
adoption and clones keep the donor's own binding. Adoption passes over a donor
whose binding the node refuses, leaving it in the pool, and takes the next one
it admits, looking at a build's oldest 32 donors; with none, or when concurrent
adoptions take the rest, Create boots without the pool. A clone also carries its
donor's snapshot producer record (`snapshot/runtime.json`), so its first warm
start restores through a consumer selected from the donor's producer, not the
initial environment. Before Create persists such a
sandbox or adopts a pool donor, and before a clone, the serving node must
resolve that non-default binding exactly.

Retained instance directories grant sandbox-manager traversal without group write.
Normal Start repairs old traversal permissions through node-manager before choosing
an execution source; inspection errors never imply an absent disk. If an interrupted
Start has no runtime and retained-rootfs inspection fails during startup recovery,
only that row is deferred, with a warning; sibling recovery and service admission
continue. Database failures still fail startup admission. The row stays Starting
until an operator repairs the reported filesystem condition and restarts
sandbox-manager to rerun startup recovery. This case has no periodic recovery owner.

For an approved traversal-permission repair, run the following on the affected node
with an updated node-manager. Set `space_checkout` to a matching SPACE source tree
and `sandbox_id` to the full UUID from the warning. Node-manager has no reflection
service, so `grpcurl` needs the explicit proto and its imports. The RPC pins the
existing instance directory and sets its group and traversal mode; a bare
`chmod 2710` does not repair the group.

```bash
space_checkout=/path/to/SPACE
sandbox_id='<full-sandbox-uuid>'
sudo grpcurl -plaintext -unix -max-time 30 \
  -import-path "$space_checkout/proto" -proto node/v1/node.proto \
  -d "{\"sandbox_id\":\"$sandbox_id\"}" \
  /space/run/node-manager/node-manager.sock \
  space.node.v1.NodeManager/PrepareSandboxArtifactDir &&
  sudo systemctl restart space-sbxmgr.service &&
  sudo /space/bin/space-sbxmgr list
```

This uses the standard systemd unit; use the deployment's equivalent restart on
other installations. Only restart after the RPC succeeds. Verify that the row
recovers to Stopped, its retained `instance/rootfs.ext4` is present, and a later
Start preserves its recorded execution binding. If the RPC fails, inspect that
error before restarting. It repairs permissions on a valid directory, not a
regular-file instance, symlink loop, or storage I/O fault; those conditions need
filesystem repair without discarding the retained disk or rewriting its binding.

Unbound derived builds and custom kernel recipes retain their legacy contracts
while the default-enabled `legacy` permission remains present.
Every resolved build, including E0, sends its exact selected environment to Create
so inventory changes cannot cause reselection. Selected and non-default bindings
may use cluster-owned identities and snapshots at create; non-default bindings
may also fill and adopt pools and boot from base snapshots. Paths that capture or load
memory require a binding qualified for memory state. A non-default base snapshot
boots warm only under the environment that captured it; otherwise Create boots
cold. Pool donors are matched by build rather than by binding, so every member
of a build is created with the build's own binding: selected Create can't create pool
members, and a pool clone saves its donor's binding. Selected Create always
boots cold: it never adopts a donor, and it never boots from a base snapshot,
whose warm start restores through whichever loader the node selects. A
requested-ID retry with a selection reuses the existing sandbox only if its saved
binding is the selected one. Because the response acknowledges that environment,
such a retry also needs the node to still admit it; an unselected retry reuses the
row without asking.
Later snapshot and suspend operations still check memory-state qualification
independently.

During mixed versions, an old resolver's missing selection acknowledgement keeps
the pre-existing exact source contract. Scratch builds use ordinary default
resolution, including during rollout. Other errors never cause fallback. A new
non-default binding requires all its readers on the target node to be upgraded;
older sandbox-managers reject cross-binding Create
before execution. Roll out node-manager, then sandbox-manager, then builders.
Managed non-default bindings are omitted from the legacy cluster placement
projection. Historical external runtime and kernel installations remain available
to legacy execution and placement. Fleet placement for complete environments,
policy distribution, cross-environment snapshot compatibility and mixed-environment pools are later
integrations. Use the node-local clients for explicit non-default selection.

See the [runtime benchmark procedure](../scripts/benchmarks/README.md#runtime-environment-benchmark)
for building distinct templates and checking the identities that actually ran.

### Restore inputs

A memory snapshot retains the identity of its guest kernel, but restoring it does
not read a boot kernel image. Node-manager verifies the runtime independently of
boot-component availability. A missing or damaged local kernel therefore blocks
cold boots using that kernel, without preventing restore through an otherwise
usable, approved runtime. Restore never substitutes a local default kernel into
the snapshot's execution evidence. Pause/resume also keeps the resident kernel.

### Execution policy and compatible resolution

Scratch builds call `ResolveExecutionEnvironment` without a reference to resolve
the configured default, then validate the verified runtime and guest locally.
Cold boots from recorded execution and snapshot restores use compatible-selection
requests. The resolver acknowledges the intent and returns a complete verified
consumer. Callers persist the exact result before effects; prepare and launch
recheck eligibility. Old resolvers
without the acknowledgement retain the previous exact contract during rollout,
never authorize an unacknowledged upgrade.

Node-manager reads two startup settings:

```text
SPACE_ALLOWED_EXECUTION_ENVIRONMENTS=e0,legacy
SPACE_DEFAULT_EXECUTION_ENVIRONMENT=e0
```

On x86_64, absent settings mean `e0,legacy` and default `e0`. Compiled names
include `e0`, `fc-1.17.0-linux-6.1.155`, `fc-1.17.0-linux-6.18.44`, and
`ch-54.0-linux-7.2.8`.
`legacy` is a separate permission for unbound historical contracts, not an
environment reference or a selectable default on x86_64. The default must be
allowed. Surrounding whitespace is ignored. Empty, duplicate or unknown names
fail startup. Compiled names resolve to immutable references and cannot approve arbitrary downloads or unqualified
pairs. On aarch64, where the initial Firecracker contract has no compiled
environment descriptor, absent settings mean `legacy` for both settings: builders
and activations retain the existing unbound initial contract. That default report
has no compiled references or default and has `legacy_unbound_allowed=true`.
The compiled `ch-54.0-linux-7.2.8` name can be explicitly allowed on x86-64.
ARM64 release and kernel pins remain installable for qualification tooling, but
no ARM64 CH environment is admitted until its execution qualification passes.
Installing artifacts alone does not add an environment to the effective policy.

The configured default is used only for work without source or exact selection.
A bound source prefers its exact environment, then compatible fallback if it is
revoked, absent or permanently unavailable. A transient exact-source failure
returns the existing retryable inventory error (`Internal`) without choosing or
persisting a new consumer.
Cold fallback preserves the guest kernel; restore fallback
also requires the same compiled state-format profile and qualified memory-state
support. CPU, memory and device checks remain in the restore path. Firecracker
1.17 cannot load E0 format 9 snapshots. Ordering of fallback candidates belongs
to the runtime adapter, and never assembles unqualified runtime/kernel pairs.

Bound activations always require an allowed compiled environment. Unbound
metadata that exactly identifies a compiled contract also obeys its eligibility;
other historical contracts require `legacy`. Existing inventory validation,
custom-kernel matching and the ban on unbound managed non-default runtimes still
apply. A historical restore retains its kernel provenance without requiring a
boot image. Removing `legacy` deliberately disables custom unbound contracts;
audit templates, sandboxes and stored snapshots before doing so. Removing a
compiled environment can strand its bound work without a compatible consumer.
A runtime/kernel incident affecting unbound work also requires removing `legacy`;
revoking a compiled pair alone cannot classify every historical custom contract.
Neither permission affects artifact retention or rewrites producer metadata.

Successful fallback decisions emit a warning with source and consumer references
and increment `node_mgr.execution.consumer_fallback`. This counts resolver
attempts, including retries, rather than completed launches. Transient exact-source
errors follow the existing inventory refresh backoff and the caller's activation
retry/deadline; selection itself does not wait or write a consumer.

Cluster desired policy (below) adds restrictions within these node settings;
the node settings stay the upper bound on what a node may execute.
Until placement consumes environment eligibility and fresh usability evidence,
keep allowed/default policy uniform within each role/host-platform cohort and
verify that builder outputs work on every worker cohort that may receive them.
Keep shared fleet defaults at E0. Sandbox-manager's create validation
(`validate_environment_create`) doesn't refuse a cluster-owned create because
its Firecracker binding isn't the default. It refuses a cluster-owned Cloud
Hypervisor binding, and memory-state operations (pools, snapshots, a
base-snapshot boot) for a binding that must boot cold. Before the row is
persisted, it asks the serving node to admit the exact binding
(`admit_exact_execution`), so a template built bound to another Firecracker
environment runs it on any node whose policy allows it. Publish no named tag for such a template
until that environment is meant for shared fleet use, and create from it by
digest, as `local.selected_environment_survives_suspend_and_cross_node_restore`
does.

`GetExecutionInventory` reports resolved references and the separate legacy permission.
Node-ctl forwards it through periodic publication; the cluster records it with
its own database receipt time in node status, and the admin node response exposes
both. Older cluster writers can refresh inventory without refreshing policy; use
`policy_received_at` to assess policy freshness independently.
Missing, invalid, future-schema or failed policy observations withhold policy
evidence. An unrelated publication does not renew it. Policy is not proof of
installation or usability, and reporting does not implement placement gating.
Deploy the additive migration and cluster readers before node publishers. Inspect
cohort drift and collection freshness before enabling workloads. Upgrades no longer
infer permission from `SPACE_ENV`: absent settings revoke non-E0 bindings even on
Kind and development nodes. Before upgrading a deployment that needs those existing
bindings, configure its explicit allowlist while keeping the default at E0. Do not
expand every development deployment's policy merely because of its name.

### Environment observations

`GetExecutionInventory` also returns `environments`, which says what the node's
build certifies and which environments the node can cold boot:

- `known` lists every environment in the build's compiled catalog for the host
  architecture, whatever its policy. Each entry carries its full generic
  (schema 2) definition, so a reader can check the reference against the
  descriptor. It also carries the runtime release's sort key and the
  environment's certified upgrade and memory edges, from
  `CompiledEnvironment::upgrade_targets` and `memory_targets`. "Selecting a
  restore consumer" below describes which upgrade edges are certified. No
  memory edge is certified yet, so none is published.
- `usable_environments` lists the known environments this node can cold boot:
  node-manager's startup policy allows the environment, and a new cold boot
  resolves to it from verified artifacts under its own reference. Cluster
  policy only narrows the startup policy, so applying it, and judging freshness,
  is the reader's job. Unverified external copies with matching versions don't
  count, and a node on the prototype overlapping layout reports nothing usable.
  The field is evidence, not a reservation, and it doesn't cover restore
  readiness.

A sort key is the runtime driver's ordering in portable form, compared
element-wise within one runtime kind. Firecracker and Cloud Hypervisor use
`[major, minor, patch]` for plain releases, reading Cloud Hypervisor's
`major.minor` labels as patch zero. Neither publishes a key for a pre-release or
build suffix, or for a part that doesn't fit a Postgres `INT`. `RuntimeInstallation.version_sort_key`
carries the same key for each runtime the inventory publishes.

A node built before these fields omits `environments`, which means unknown,
never an empty catalog. An empty observation is a node whose build certifies
nothing for its architecture. Cluster readers built before the fields drop them
from the legacy and complete inventories alike, so their agreement check still
holds. `EnvironmentObservation::try_from` rejects the whole observation for an
unknown schema, a schema-1 definition, a reference that doesn't match its
descriptor, a repeated known or usable entry, a repeated or self edge, a usable
or edge reference outside `known`, a memory edge without an upgrade edge, or an
out-of-range sort key.

### Recording environment observations

The cluster API records the observation from each complete inventory in the
publication's transaction (`crates/l40_api/internal/api/server/src/environment_observation.rs`):

- `node_status_snapshots.known_environment_refs` gets every known
  environment, and `usable_environment_refs` the usable ones that aren't
  retired, even where a copy still verifies on the node. Both arrays share
  `environment_refs_received_at`.
- A complete inventory without an observation, from an old node build, or with
  one that fails to decode sets the arrays and their receipt to NULL and
  withdraws the node's certifications, so the node has no environment
  evidence. The decoder rejects the whole observation when any entry fails,
  including an entry of a kind the reader doesn't know, so roll cluster-api
  readers out before nodes that publish a new entry kind.
- An unavailable or legacy report, or a publication with no execution
  observation, leaves the arrays alone. Older cluster-api writers don't write
  them either. Their receipt then stops advancing, so a reader that judges the
  arrays by `environment_refs_received_at` sees them age out.

Each node's certification of each known environment, its sort key and edges,
is kept in `node_environment_certifications`, and the catalog row is
aggregated from those rows. An edge counts while every node whose build knows
both of its ends certifies it; a build that doesn't know the target abstains.
So a fleet with several architectures or builds keeps every edge that the
builds able to judge agree on, and an edge comes back once a node that vetoed
it upgrades. The catalog row's identity comes from the definition (runtime
alias, runtime version, kernel version, state format), so the upgrade decision
can match unbound records against it. Its sort key is the one from the last
node whose certifications changed. A definition without a kernel or a
state format gets no row, and so is in no recipe.

A publication recomputes the aggregate only when its node's certifications
change, under a transaction-scoped advisory lock, so a steady fleet's
publications write nothing to the catalog. A publication only tries the lock.
When another node's change or the cluster controller's periodic recompute
(below) holds it, the publication records the arrays but changes no
certification or catalog row, withdrawals included, and the node's next
complete inventory tries again; until then its new build's environments have
no catalog rows and are in no recipe. Same-node publications serialize on the
node row lock first, so those are the only two holders.

A node's rows stay until a publication records a complete inventory without a
valid observation, or until the node is deleted. A node that stops publishing
but stays registered keeps voting until then. Deleting a node removes its rows
without recomputing the edges it voted on, so the cluster controller recomputes
every certified environment's edges every five minutes
(`environment_edge_recompute`), under the same lock. A tick that finds the
lock held, or fails, leaves the correction to the next one, so an edge vetoed
only by a deleted node comes back on the first tick that gets the lock and
completes. An environment no node certifies any more keeps its last edges, so
its sandboxes keep their upgrade paths.

Withdrawing a node's votes can widen edges as well as narrow them: a node that
vetoed an edge and then publishes an observation cluster-api can't decode
stops vetoing it until it decodes again. That's another reason to roll
cluster-api readers out before nodes that publish a new entry kind.

Every complete inventory also samples
`internal_api.runtime_provisioning.recipe_environments`, the size of the
recipe that node would be assigned, whether or not recipes are served, tagged
`catalog:known` or `catalog:full` for a node with no known set. node-ctl
refuses a recipe over 32 environments whole, so alert on the fleet maximum
approaching 32, and retire environments before it's reached. Only complete
inventories are sampled: a node whose reports are all legacy or unavailable
produces no sample, and with no known set its recipe is the whole unretired
catalog, which can pass 32 while the sampled maximum stays below it. Cover
those nodes separately before relying on the alert, for example by checking the
unretired catalog's size against the limit.

Cluster-api replicas built before this writer serve the whole unretired
catalog, every architecture and build included, to every node in the cohort.
Keep `SPACE_INTERNAL_API_RUNTIME_PROVISIONING_RECIPE_ENABLED` off until every
replica runs this build.

### Placing work by environment

`SPACE_ENVIRONMENT_PLACEMENT_GATE` (`off`, `shadow` or `on`; `off` by default)
decides whether placement reads what nodes publish. Work is bound when
its record names an environment in `execution_metadata.environment`. For a
create or a warm-pool adoption that's the binding of the build each
candidate holds, from its own inventory row, or the template release's when
the row names none. One content hash can be cached bound to several
environments (see "Template caches per environment"). Node-ctl publishes one
build per template, its legacy-partition build when it has one, and Direct's
create names no environment, so a node whose legacy-partition build is the
digest runs the build its row reports. A node whose published build of the
template is another one keeps no row for the digest once its next full
inventory publish prunes it; one holding the digest
only in two or more other partitions, and no other build of the template,
publishes one of them, which needn't be the one its create resolves.

A pull-on-create candidate that holds the digest is gated the same way, by
its own row's binding, else the release's; a row that names a binding wins
over one that doesn't, then the exact spelling of the digest. A candidate
that holds nothing takes the release's binding, else the one every holder
whose row names a binding reports, and none when they disagree. For a
restore it's the checkpoint's.
Unbound work keeps today's placement in every mode.

A node's published environments are evidence only while all of these hold,
as `pplx_space_node_status_store::environment_evidence` defines them:

- its latest execution inventory report is `complete`;
- its snapshot is fresh by `stale_after`;
- its environment arrays were received within the node's freshness window,
  `stale_after - observed_at`.

For each candidate node and bound piece of work, the gate asks
`environment_refusal` (in the same store, built from the same conditions)
whether the node's snapshot is evidence listing the work's environment in
`usable_environment_refs`, and if not, why not:

| Reason | The node's snapshot |
|---|---|
| `no_evidence` | is missing, has no inventory report, or comes from a build that publishes no environments |
| `incomplete` | has a latest inventory report that isn't `complete` |
| `stale` | is past `stale_after`, or has arrays older than the freshness window |
| `environment_not_usable` | is evidence that doesn't list the environment |

- `off` places as before: the mode is a bound parameter, and with it off
  each clause the gate adds to a candidate statement is either TRUE or
  reduces to the check it extends.
- `shadow` places exactly as `off`, and reports what `on` would refuse (see
  "Environment placement shadow" in [observability.md](observability.md)).
- `on` places bound work only on a node whose snapshot it doesn't refuse,
  E0 work included, so a node without evidence takes no bound work. The
  environment match replaces the state-format major-version comparison for a
  base-snapshot create or a restore, so a format 12 environment can place on
  nodes whose legacy inventory lists only format 9. It also replaces the
  legacy runtime and guest projections (`node_runtime_installations`,
  `node_runtime_guests`), and for a create or a warm-pool adoption the
  legacy kernel check, since a node publishes a managed environment's kernel
  only in its evidence, not in `node_artifact_components`. Every other
  component the build records is still checked. The last-known create
  fallback, which tolerates a missing or stale snapshot, places bound work
  only on a node with evidence. When it refuses every node holding the
  template, a create that names a build and needs neither a base snapshot
  nor a pool goes on to the pull-on-create candidates, which a node with
  evidence can take. A create no holder was refused for fails as it does
  `off`.

Run a cluster in `shadow` until its would-refuse count stays at zero, then
switch to `on`. A non-zero count names the nodes and reasons `on` would turn
away; nodes on a build that publishes no environments count as `no_evidence`
until they're upgraded. The count covers only what `on` takes away. It can't
show the nodes `on` adds: one with evidence for the work's environment but
no matching state format, runtime installation, guest or kernel row, where
the environment match replaces that legacy check, and, when `on` refuses
every ready holder, a holder only the last-known fallback returns or a node
the create then pulls onto.

`node_certifies_upgrade` in `pplx-space-runtime-environment-catalog-store` is
the companion check for upgrades, which no placement path calls yet: a
catalog edge `A -> B` can stand while a node's build abstained on it because
it doesn't know `B`, so a caller choosing a node to run that upgrade on has
to require the node's own certification row for `A` to list `B`.

#### On Kubernetes

kube-scheduler places sandbox pods, so the evidence reaches it as Node
labels. node-ctl labels its own Node with
`space.pplx.net/env-<algorithm>-<digest prefix>=usable` (`environment_label_key`:
`sha256-` and the digest's first 52 hex digits, to fit a label name) for each
environment in its latest complete
inventory's `usable_environments`, by server-side apply under its own field
manager, so a label it stops sending is removed. A complete inventory with no
valid observation removes them all; an unavailable one changes nothing. A
chart that fences node-ctl's Node writes has to allow the
`space.pplx.net/env-` label prefix, as the Kind chart's `nodeFence` does, or
the fence refuses every apply and no node carries a label.

While the gate evaluates, each bound pod records its environment in the
`space.pplx.net/environment` annotation: the template build's binding for a
create, a warm-pool pod or a materialized on-demand pod (its release's, or
when the release records none, the one every node holding the build that
names a binding reports, as for a Direct pull-on-create), the source snapshot's for a fork, which
boots that snapshot's disk artifact, the checkpoint's for a suspended
sandbox's restore, and, for a stopped sandbox's start, its current disk
artifact's. A drain's stopped re-placement takes its pinned disk artifact's.
A disk's record outlives the node it was written on, and the execution the
sandbox last published stands in only when the disk records none. A
`runtime-upgrade` pod, a start's or a resume's (see "Booting an upgrade in its
pod"), records the upgrade's target instead, which is what its shim boots: the
environment the sandbox moves off may no longer execute, and the node needn't
publish it. With the
gate `on`, the pod also requires its environment's label in every node-affinity term, so a node without it can't
take the pod, and a pre-bound restore pod is refused by kubelet. With the
gate `on`, a binding that can't be read or doesn't parse fails the pod build
before any pod exists, and on the warm pool it stops that config from growing
until the next tick and reports the config as failing. In `shadow` it's logged
and the pod places as with `off`.
A restore pinned to its source node skips kube-scheduler, and kubelet's
refusal there is terminal for a restore whose bytes are on that node, so with
the gate `on` it's refused before any pod exists, as a conflict, when the Node
reflector shows the source node not publishing the environment. A node the reflector doesn't
have keeps the pin, with kubelet as the backstop. A start's or resume's
upgrade checks the node it's pinned to for the upgrade's target when it's
decided, before the activation claims the execution: once a claimed
materialization renders an upgrade, a failure can't show that no pod carrying
it runs, so a resume refused then would stay `restoring`.
With the gate `on`, a create adopts a warm pod only from a node that publishes
the environment of the pod's build: a warm pod built while the gate was off
carries no requirement, and a node can lose its label under a pod it already
runs. The pod must also have booted that environment: it must carry
`space.pplx.net/environment-required: "true"` and name the environment in
`space.pplx.net/environment`. A node's labels say where a pod may run, not what
its worker booted, and a pod warmed before the gate went `on` booted what the
worker boots with the gate off. A refused slot leaves the pool, and the warm
pool replaces it with a pod that requires both. The create tries the next slot,
and a create that finds none misses the pool as it would otherwise: it boots
cold, or, with `boot_mode=pool`, gets a 503. A pod that booted the environment
on a node the Node reflector doesn't have isn't refused: its slot goes back to
the pool as `ready`, so a cache miss doesn't replace it.

The labels say what node-ctl last observed, not how fresh that is: a node
whose node-ctl stops reconciling keeps its labels. They also don't drop
retired environments, which the cluster filters out of
`usable_environment_refs` only.

With the gate `on`, a bound pod also carries
`space.pplx.net/environment-required: "true"`, and the shim's cold create
sends the pod's environment to sandbox-manager as
`CreateRequest.required_environment`, with no runtime: the create takes it
from the required build's binding. The shim first checks that sandbox-manager
serves the `create-required-environment` capability and fails the create as
unavailable if it doesn't. An older sandbox-manager that the create reaches
anyway, after a rollback between the check and the create, drops the field
and refuses a create without a runtime, so it never boots its preferred build.
A shim that predates the annotation ignores it and boots as with `off`, so
enabling `on` on Kubernetes needs every worker's shim from this release first,
and rolling the shim, sandbox-manager or template-manager back below it needs
the gate back at `shadow` first. Sandbox-manager asks
template-manager for that environment's build of the digest only
(`GetTemplateRequest.environment_required`), and refuses the create unless the
build it gets is bound to that environment's partition: a node holding a
digest under E0 and E1 boots the E1 build for an E1 pod, and an E0 pod boots
the legacy-partition build, which unbound builds share. A node holding the
digest only under another environment pulls the release, which its manifest
places. A release that lands in another partition leaves the lookup
`NOT_FOUND`. One that lands in the legacy partition while it holds an adopted
build bound to another environment leaves it `FAILED_PRECONDITION` ("Template
caches per environment" below). Either way the create fails rather than boot
the build that's there. An
older template-manager answers with its preferred build, which the
partition check refuses. The
sandbox runs the build's own binding, which the node admits first when it
isn't E0's, never a compatible consumer selected on the node. It always boots
cold: never from a base snapshot or a warm-pool donor, which could load under
another environment. A restore, fork or stopped start
pod boots through Start, not Create, and doesn't send it. In `shadow` the
annotation is absent and the create names no environment.

On Kubernetes, `on` runs with resume-time runtime upgrades on or off: a
`runtime-upgrade` pod requires its upgrade's target, which is what it boots.
It has no fleet-wide fallback and no E0 exemption. If every node lacks the
labels at once, as on a new cluster or after node-managers roll out an
observation this node-ctl can't decode, kube-scheduler can place no new bound
pod, E0 included, and every restore pinned to its source node is refused: by
the API before its pod exists when the Node reflector has the node, and by
kubelet otherwise. A pod kubelet refuses fails, and neither census gauge
counts a failed pod, so the census misses those restores. Pods already
running keep running and count as `no_evidence` in
`environment_placement.running_pods`, and the pods held back count as
`no_evidence` in `environment_placement.pending_pods` (see "Environment
placement shadow" in [observability.md](observability.md)). Switching the
gate to `shadow` stops new pods from requiring the label.

The Kind smoke `local.environment_placement_gate_on_places_bound_pods` turns
the gate `on` on a bench and checks this against kube-scheduler. A create bound
to an environment no worker publishes is refused as unschedulable, an E0-bound
create runs E0, and the first create runs once the workers publish its
environment.

#### Not covered

On Kubernetes, `on` needs every worker on a shim that reads
`space.pplx.net/environment-required`, since an older shim ignores it.
`shadow` runs: it records, labels and counts without changing placement. It
also refuses a memory-edge restore, as `on` does (below).

The gate doesn't yet:

- gate a Kubernetes pod whose release records no binding while the nodes
  holding its build report different ones. Direct gates each candidate by its
  own inventory row, but a pod requires one label, so with no agreed binding
  it places as unbound work;
- read the cluster's execution policy or exclude a node lagging a narrowing
  policy change;
- admit a restore whose checkpoint loads under another environment through a
  memory edge. It requires the producer to be usable, which is all a restore
  can use until a memory edge is certified. On Kubernetes such a pod would
  boot under the default while recording and requiring the producer, so
  while the gate is `shadow` or `on` and resume-time runtime upgrades are on,
  the API refuses that restore with `Unsupported` (501) before any pod. With
  resume-time upgrades off the API doesn't decide the move, so it doesn't
  refuse it either. The release that certifies a memory
  edge has to make that pod require the default first.
- distinguish restore readiness from cold-boot usability. A node lists an
  environment as usable when it can cold boot it, which a restore doesn't
  need: per "Restore inputs" above, a node whose local kernel image is
  missing or damaged can still load a checkpoint. With the gate on, such a
  node takes no bound restore; the checkpoint restores on another node with
  evidence from durable storage, or, if it's held only on that node, waits
  until the kernel is repaired. Shadow counts these candidates under their
  own reason, `restore_not_cold_bootable`, so a soak shows how often `on`
  would hold one back. The remote restore statement returns a random sample
  of its candidates, which is what shadow counts, while `on` refuses before
  sampling.
- impose a binding on a pull to a node that holds nothing when the release
  records none and the holders that report one disagree. Such a pull places
  as `off` would, and shadow can't count it.

Node admission rechecks every placement, since published evidence isn't a
reservation.

### Cluster desired policy

Cluster policy lives in the control-plane tables `runtime_environment_policy`
and `runtime_environment_states`. Services read and write them only through
`pplx-space-runtime-environment-policy-store`. The exceptions are the direct SQL
a cluster administrator runs to reset the policy before rolling back its
migration, and the `ON DELETE SET NULL` cascade that clears a deleted user from
the audit columns. Each environment with a state is
`allowed`, `deprecated` or `blocked`; the first two execute. The policy row names
the cluster default, the legacy permission and a generation that every store
write raises. The store keeps the default `allowed`, replaces it but never clears it,
and refuses a block while the cluster has no default.

Operators change the policy through the admin API under
`/admin/api/v1/runtime-environments`, or `space-admin-cli runtime env`: `PUT .../default` sets the default, `PUT .../{environment}/state` sets a state, and `PUT .../{environment}/memory` (`space-admin-cli runtime env memory <env> retire|unretire [--strand]`) retires or unretires a `deprecated` environment's checkpoint memory, each with a required reason recorded with the caller. All three write through the store, so store refusals (such as blocking the default or promoting a memory-retired environment back to `allowed` or default before unretiring its memory) return 409 naming the rule. Retiring checkpoint memory requires Kubernetes (501 on Direct; `unretire` still clears an existing flag), `SPACE_MEMORY_DROP_ENABLED` (503 when off, or on any memory write pre-migration), `DISK_PINNED_RESTORE_SUPPORTED` (`false` in this build so `retire` answers 409 until disk-pinned suspended cold boot lands), a cluster default with a certified `upgrade_edges` entry from the retiring environment (`PUT .../default` likewise refuses targets missing a certified edge from any `deprecated`/`blocked` memory-retired environment unless `strand: true` waives it), `deprecated` state, zero bound in-use template releases (`template_releases_in_use`), and full restore-time memory-drop coverage over attributed runnable sandboxes plus zero unattributed runnable sandboxes or unattributed in-use template releases unless `strand: true` (`--strand`) waives unattributed work (`uncovered` reports `not_kubernetes`, `encrypted`, `node_held`, `unpinned_or_not_ready` and `unattributed`). Each policy write invalidates the receiving API replica's runtime policy cache immediately, every Kubernetes restore refreshes that cache from Postgres after claiming its restore lease (unlocked on unconfigured or bound-`allowed` paths and under `FOR KEY SHARE` on `runtime_environment_policy` when a `deprecated` or `memory_retired` environment can apply, so concurrent `retire` calls serialize cleanly without blocking ordinary `allowed` restores), and memory history (`memory_retired`, `memory_last_change`) stays separate from state-change columns. The API also checks a write that stops
an environment executing: blocking stops the blocked environment, and the first
default stops every environment with no state, along with any whose state
doesn't execute (a block only direct SQL can leave without a default). Such a
write needs `strand: true` while sandboxes, or template releases still in use,
are bound to an environment it stops, or while any sandbox has no environment
binding, an unreadable one, or no binding record. Unbound legacy sandboxes count
because they execute as the environment they match, which only a node can
resolve, and a sandbox with no observation from its node may be bound to one
that stops. A release is in use while creates by tag run it, or an enabled
pool config pins it, which keeps creating slots. Where creates boot the twin
they resolve to ([Resolving creates to template
twins](#resolving-creates-to-template-twins)), a tag keeps in use the release
its build resolves to, which may be a twin, not the tagged release; anywhere
else, or when no release of the build qualifies, the tagged digest's original
release, whichever spelling the tag sits on. Until no API image that predates
that rule can serve or be rolled back to, the tagged release counts there too,
since such an image creates from it. The reverse doesn't hold while API
images are mixed, in a rollout or a partial rollback: an older image's guard
counts only the tagged release, so a block or default change it serves can stop
the environment of a digest original that newer images create from by tag.
Make those writes only while every API replica runs the same image. That's
not enough for a block an older image already allowed: before this rule
serves, check that no environment that's blocked, or stopped by the default,
holds the digest original of a tagged digest whose tag sits on the other
spelling's release, and allow that environment or retag the digest original
first, since creates by that tag will run it. An
in-use release counts when it's bound to an environment that stops, or when its
environment can't be told, since new creates from it may run there. A superseded
release doesn't count: it strands work only through the sandboxes made from it,
which do count. Nor do sandboxes that can't run again: `deleting` ones, and
failed ones with no evidence the repair loop reads as live
(an observation with a non-failed status, a pid or a node assignment, or an
execution still active or holding a pod IP) that the repair loop, which runs
only on Kubernetes, has nothing to revert to. Later defaults stop nothing, and
nor does blocking an environment that already doesn't execute, so neither is
checked, unless another policy write lands while the block waits for the lock.
A block also needs `strand: true` while an unfinished template runtime upgrade
campaign moves releases off the environment, since it would stop the releases
the campaign hasn't given a twin on its target yet; that refusal carries the
same `at_risk` report when work is bound to the environment too. It skips an
environment that already doesn't execute in the same way. A block checks a
campaign's source, not its target. The first default needs `strand: true` the
same way while such a campaign moves an environment it stops. A campaign waits
for its target to be the default, so the way through is recording a state for
the source first: `allowed` or `deprecated` keeps it executing. It reads each
environment it stops that has template releases or an unfinished template
campaign under the lock a campaign start for it takes, so no campaign can
start on one before the default commits. A campaign on any other environment
had no release to move when the default read them; one started there after
that read, on a release registered after it, isn't caught. Both refusals name
the campaign.
Both writes take an optional `If-Match: <generation>` (`--if-generation` in the
CLI) and answer 412 without changing anything unless the policy is still at
that generation, so an operator writing from a stale read can't undo another's
change, such as re-allowing an environment that was just blocked. A write
that commits also queues a reconcile on every worker and builder node, except a
Direct node without a live registration, so they apply it within trigger latency
(see "Node runtime provisioning").
`GET .../nodes` compares each node's published policy with the cluster's, a page
of 100 nodes at a time, and `GET .../population` counts sandboxes and template
releases per environment binding. Node status reports the generation each node
applied and whether it's current, but judges conformance by content, so a node
behind on generation still conforms when nothing it would change has changed.

Cluster API serves the policy in the `execution_policy` field of
`GetNodeRuntimeDesiredState` when `SPACE_INTERNAL_API_RUNTIME_DESIRED_STATE_ENABLED`
is truthy. It's off by default, and the field is then absent, so nodes keep their
startup settings. An unset default or legacy permission in a served policy
likewise leaves the node's configured value in place. A policy that can't be read
fails the whole call rather than coming back absent, since absence would send a
node back to its startup settings. The setting is read per cluster API replica at
startup, so while it changes, or during a rolling deploy that changes it, some
replicas serve the field and others don't. Rolling the cluster API back to a
binary without the field has the same effect. Nodes apply the field, so a
missing field sends a node back to its startup settings and lifts any cluster
block: while replicas disagree, a node alternates between the two on each pass.
Turning the setting off, or rolling the cluster API back, lifts every block
for as long as it lasts. Lift blocks deliberately, or keep the cluster API
serving the field, rather than relying on either.
Node-manager combines the policy with its own settings by these rules, so policy
narrows what a node allows, and may pick its default among the environments
left, but never widens it:

- **Allowed set.** With no cluster default, state rows narrow nothing: the node
  keeps its configured allowlist. Since the store refuses a block without a
  default, those rows are normally `allowed` or `deprecated`; only direct SQL
  can leave a block behind. Once the cluster has a default, the node
  executes the intersection of its configured allowlist and the policy's
  executing set. A reference the node doesn't compile or allow is ignored. An
  environment with no state then doesn't execute, just like a blocked one, so
  setting the first default narrows every node to the environments that have
  a state. Mark the environments nodes must keep `allowed` before setting it.
- **Default.** The node adopts the cluster default when it's in that
  intersection and its artifacts are installed and verified, by the same
  inventory resolution a new cold boot uses. Otherwise it keeps its configured
  default if that's still in the intersection, and has no compiled default if
  it isn't: a request for the default is then refused rather than run on an
  environment the cluster removed or one this node can't verify. Unbound work
  that matches an environment still in the intersection keeps running. The refusal is logged,
  returned to node-ctl as the `ApplyExecutionPolicy` outcome
  (`not_allowed` or `unusable`), and visible as a published default that
  differs from the cluster's at the same applied generation. Install the
  environment, through the recipe, before making it the default.
- **Legacy permission.** The node allows unbound historical contracts only when
  both its own setting and the cluster's allow them. The cluster can revoke
  `legacy`, never grant it.
- **aarch64.** No compiled environment qualifies, so the intersection is empty
  and the node has no compiled default whatever the cluster says. Only the
  legacy permission applies, and the cluster can revoke it.

**How nodes apply it.** Node-ctl's runtime-provisioning facet forwards the
`execution_policy` of every `GetNodeRuntimeDesiredState` response to
node-manager's `ApplyExecutionPolicy`, on each periodic tick and each trigger,
before that pass's installations so a block doesn't wait for them. An absent
field, or an older cluster API answering `Unimplemented`, is forwarded as no
policy, and node-manager returns to its startup settings. A failed fetch
forwards nothing and keeps the applied policy. Older node-managers answer
`Unimplemented`, which node-ctl logs and tolerates; they keep enforcing their
startup settings. Node-manager authorizes only root and node-ctl. It refuses no
policy for what it names, since a refusal would leave a block unenforced. It
ignores executing references it can't parse, repeats and ones it doesn't
compile, treats the default as executing whether listed or not, refuses an
unparsable default as not allowed while still narrowing, and, like the
cluster's store, caps no count of references. Applying has its own 10-second
budget. Within it, node-manager waits at most 1 second for the previous
application's record write and bounds its check of the default at 3 seconds. A
slow first inventory discovery refuses a default not yet verified for that
pass, while a slow or retryable check keeps one already verified, so a rescan
can't flap it. A verdict restored from the record counts until a check this
process completes says otherwise. A block is enforced within those 4 seconds of
the call arriving. A hung write leaves the new policy enforced but not
persisted, with an `Unavailable` error, rather than cancelling the whole
application. Applications take effect in arrival order: one that finishes after
a later arrival has enforced its policy is dropped with `Aborted`, so a slow
call can't swap an older policy back in.

Node-manager enforces the narrowed policy for every admission decision: exact
and compatible resolution, launches, preparations and restores. Each re-reads
the policy for its last check, after any inventory discovery or metadata read,
and launches and preparations after their lifecycle permit and sandbox lock, so
a policy applied while it waited still gates it. Later steps, such as the jail
setup after a launch's check, aren't re-checked. A request that passed that
check before an application returned can still complete; a block doesn't recall
it. A restore's state load follows its launch's admission: the launch
re-checks, and the load into the VM it created doesn't. Captures are the
exception: they execute nothing, and the restore a capture feeds is narrowed at
admission, so a capture obeys the node's startup settings, not the cluster
policy, even while the record is unreadable. A blocked environment's VMs can
still be suspended and drained, and restore selection resumes them on an
allowed compatible environment. It's enforced on the resolved environment, so
unbound work matching a removed compiled environment is refused too. Inventory
discovery and artifact publication keep using the startup settings, the
ceiling, so narrowing never needs a rescan. Node-manager persists the received
cluster policy, with whether its default was verified, in
`/space/run/node-manager/execution-policy.json`, through pinned descriptors
that never follow a link, and on restart narrows it against that process's
startup settings before serving. A restart reuses the recorded verdict on the
default; the next application checks it again.

It swaps a new policy in before persisting it, so a failed write doesn't delay
a block in the running process; the failure is returned and the write retried
on the next application. A restart before that retry succeeds restores the
previous record, which may not carry the block, until node-ctl next applies
the policy.

An unreadable record (corrupt, a link, an unknown record schema, or larger than
8 MiB, twice node-manager's 4 MiB gRPC request bound, so any accepted policy
fits) fails closed: node-manager admits no new work, with no allowed
environment, no default and no `legacy`, until node-ctl next applies the
policy, so a damaged file can never lift a cluster block. An application
carrying no policy, such as from a cluster that stopped serving the field,
reopens the node on its startup settings. Running VMs are untouched, and can
still be captured. The next application replaces the file, or removes it if the
cluster serves no policy. While the cluster API is unreachable no application
arrives, so the node stays closed. Node-manager logs the error and reports
`node_mgr.execution.policy_record_unreadable` as 1 on every inventory read, and
the published observation carries `cluster_policy_unreadable` (below) whenever
inventory discovery succeeds; a node whose discovery fails publishes no policy
at all.

The record outlives the process that wrote it, so whatever stops node-ctl
applying leaves node-manager on its last record across restarts: node-ctl
rolled back to a build that doesn't call `ApplyExecutionPolicy`, the facet's
sync disabled, or a node whose role skips the facet. A node-manager rolled
back to a build without this RPC ignores the record and enforces its startup
settings; rolled forward again, it restores that record until the next
application. A build rolled back under a record with fields it doesn't know
treats the record as unreadable and fails closed until the next application.
A node-ctl rolled back to a build without the observation's new fields drops
them when it forwards the inventory, so the cluster withholds that node's
schema 2 policy evidence as malformed.

A changed enforced policy marks node status dirty, so node-ctl republishes it.
The published `ExecutionPolicyObservation` then has `schema_version` 2 and
either `applied_generation`, possibly with allowed environments and no
default, or `cluster_policy_unreadable` with nothing allowed. A node
reporting an unreadable cluster policy has no usable policy evidence, and
placement should avoid it once placement reads node policy. Nothing reads the
flag yet: reporting doesn't gate placement, so such a node keeps receiving work
it refuses with `FailedPrecondition` until node-ctl reapplies the policy. A startup-only node keeps publishing schema 1 with
neither, which the control plane treats as running its startup policy. Deploy
cluster readers that accept schema 2, the cluster API and the admin API, before
node-managers that apply a policy: an older reader withholds schema 2 policy
evidence as a future schema.

Apply each response in full, and never skip one because of its generation.
Rolling the schema back and reapplying it restarts the generation at 0. A node
that accepted only higher generations would then ignore changes until the
generation passed the last value it saw, and one that skipped equal generations
could keep a different policy that happened to share a number. The generation
orders and identifies policy versions only within one schema lifetime. `updated_at`
on either table isn't policy history: deleting a user changes it through the
`ON DELETE SET NULL` cascade.

### Resolving creates to template twins

A template release can have *twins*: other `template_releases` rows with the
same template name and hash, each bound to another environment in
`execution_metadata`. A create by tag, digest or digest prefix finds the build
as before, then runs one of its releases, picked in this order:

1. the release bound to the cluster default;
2. else a twin in an `allowed` environment, the one whose catalog entry
   (`runtime_environments.version_sort_key`) sorts highest;
3. else a twin in a `deprecated` environment, the same way;
4. else the original.

A release in a `blocked` environment is never picked, nor a twin in an
environment with no policy state. An unbound release counts as the initial
environment's. When nothing qualifies, the create keeps the release its tag or
digest names, as before twins, and the node's policy decides. So with E1 twins
in place, moving the default to E2 keeps creates on a build's E1 twin until its
E2 twin exists, as long as E1 still sorts highest among the build's twins in
`allowed` environments; an `allowed` E3 twin that sorts higher takes them.

One definition of that order
(`pplx_space_template_release_store::resolved_release_sql`) serves create
resolution, pod placement, pool claims, the warm-pool autoscaler and the block
check above. It applies only where creates boot the twin they resolve to: a
Kubernetes substrate with the placement gate `on`
(`Substrate::boots_template_twins`). The API and the cluster controller each read the gate
(`SPACE_ENVIRONMENT_PLACEMENT_GATE`, [configuration.md](configuration.md)):
creates and pool claims follow the API's, and the warm-pool autoscaler the
controller's, so set it the same on both. Anywhere else all of them keep the
release a tag or digest names, whose build the worker boots, so twins left
from an earlier configuration don't take its creates or its pools.

A Kubernetes pod of the create renders the release its build resolves to when
the pod is built, which may differ from the create's if a twin, the default or
a state changes between the two reads. It requires that environment while the
placement gate is `on`, and a pool claim takes only that release's slots. The
Direct substrate still places and boots on the original's binding: its worker
boots the build a create without an environment preference resolves. The
warm-pool autoscaler credits a build's demand and its retained slot to the same
release, so when resolution picks a twin its pools move there and the
original's autoscaled pools retire. The original's manual pools stay enabled
for a rollback that resolves the original. A twin takes nothing while
resolution still picks the original, as it does while the original is bound to
the default. Once resolution picks a twin, creates claim only its pools, which
start empty, so a template with a warm pool boots cold until the twin's pool
fills. For a template with no enabled warm-pool policy, a fallthrough cold
create of a twin with no enabled plaintext pool config of its own takes its
shape, disk size and disk I/O limits from the original's, so the operator's
shape survives a twin that got no copy. With a policy, the policy shapes it, as
for any release without a config. An operator's upsert of a release's manual
pool config through the admin API changes the config of the twin creates pick
too, since creates claim that twin's slots. Like the original's, the twin's
config becomes operator-managed, so the autoscaler stops adjusting it, and it
takes the original's disk size and disk I/O limits. The response reports the
original's. The upsert reaches only the twin resolution picks when it runs: a
twin picked later, after the default moves, gets no copy. An upsert that names
a twin's release (`template_release_id`, which the admin console sends when it
edits or detaches an existing pool) changes exactly that twin's config, so an
edit of an earlier twin's pool stays on that twin after the default moves. An
upsert of an original, named or resolved, also reaches the twin creates pick;
only an original's upsert reaches a twin. Disabling an
original's config by its id (`DELETE /admin/api/v1/warm-pools/{pool_id}`)
disables the config for the same shape on every one of its twins, whether or not
creates boot twins, so an earlier twin's operator-managed config doesn't keep
warming slots; retiring an original's config through
`POST /admin/api/v1/warm-pools/{pool_id}:retire` (`warm-pool retire <uuid>`)
disables only that config row so active twins keep warming while the older
environment's release drains; disabling a twin's config changes only that
config, though without an enabled policy or another enabled plaintext config on
the twin, fallthrough cold creates take an enabled plaintext config on the
original while one remains, or fall back to the template build's shape once
neither release has an enabled plaintext config. An autoscaler-owned config
that's disabled while an enabled policy still selects its release is enabled
again on the autoscaler's next pass.

### Template runtime upgrade campaigns

A template campaign gives each release on its source a *twin*: a second
`template_releases` row with the same template name and hash, bound to the
campaign's target in `execution_metadata`. A release recorded without an
environment counts as the initial environment's, since nodes cache unbound and
initial-bound builds in the same legacy partition. The twin shares its
original's artifacts and storage locations and has no tags. Its own
`metadata.json` is the original's with the target's execution metadata, under
`<build>/environments/<target>/metadata.json` beside the build's shared one,
which isn't rewritten. Template-manager reads it when it pulls a twin's
build, binding the build's shared `manifest.json` to the twin's document: the
shared manifest keeps the source's execution metadata, and template-manager
refuses a build whose manifest and metadata disagree. Template-manager's
`GetCapabilities` answers `reads_twin_metadata: true`, and node-ctl reports
that answer in its status (`reads_twin_metadata`); a template-manager that
predates the RPC reports `false`, and one that doesn't answer reports
nothing. A template campaign holds until every worker reports `true`, as
below. The cluster controller reads the shared
document and writes the twin's with its own object-storage credentials; the
EKS module
grants its role read access to builds' `metadata.json` and `manifest.json`,
and write access only to `environments/*/metadata.json` keys
(`infra/space/aws/eks/modules/space/cluster_controller_pod_identity.tf`). Each
operator-managed (`manual`), plaintext Kubernetes warm pool
config of the original is copied to the twin. The autoscaler moves
autoscaler-owned pools itself ([Resolving creates to template
twins](#resolving-creates-to-template-twins)).

The driver holds every template campaign unless the cluster's pods boot the
environment a twin is bound to (`twins_not_booted`): only a Kubernetes pod
with the environment placement gate `on` requires its work's environment, and
otherwise a create resolved to a twin still boots its build's legacy
partition. A campaign that completed there would have moved nothing, and the
environment block check would pass on it. The campaign read reports this hold
(`held: {reason: "twins_not_booted", detail}`). It also holds a campaign until its target
is the cluster default (`target_not_default`), the target is a compiled environment
(`target_not_compiled`), for a compiled source, the catalog certifies the
edge from it (`edge_not_certified`), and every worker reads a twin's own
metadata (`nodes_dont_read_twins`). That last hold counts each of the
substrate's live workers, draining or not and whatever environments it lists,
whose node status isn't current evidence of its environments (no snapshot, or
an incomplete or stale one) or whose node-ctl `reads_twin_metadata` isn't
`true`: node-ctl's labels decide where a create lands, and a draining node can
still admit pods. On Kubernetes, worker rows absent from the node reflector are
checked with a bounded `GET /api/v1/nodes/{name}` and omitted only when the API
server confirms `404 NotFound`; a cold node reflector, a worker row missing
`node_k8s.k8s_node_name`, or a failed or timed-out `Node` lookup still holds. A
substrate with no live worker registered holds too, since a
node that joins later takes creates whatever it supports; a node that runs
pods before its `nodes` row exists isn't seen at all. A node from before that
report never sends it, so a fleet mid-rollout holds until its last old worker
is replaced or removed. The campaign read reports this hold too
(`held: {reason: "nodes_dont_read_twins", detail}`), and the cluster
controller logs it with up to five of the holding workers' ids. A twin's
commit checks the workers again and releases its item if one doesn't report
it. That narrows the window between the plan and the commit but doesn't close
it: the check takes no lock on node registration or status, so a change that
commits after it isn't seen. Neither check reaches twins already made: if a worker's
template-manager is rolled back after twins exist, creates resolved to a twin
can still land there. Moving the default back makes the release bound to the
new default win resolution, and that's the original only when the original is
bound to it: where an earlier campaign made twins, the previous default's
release may itself be a twin, so moving the default doesn't recover from a
reader rollback. Twins made earlier would sit unresolved: a release
bound to the default comes first, and until the default moves, that's each
build's original when the original is on the default. Once the default moves,
a template's creates move as its twin appears, at the campaign's pace.

For each item, the driver:

1. skips a release that's gone or whose template is being deleted;
2. ends done when the release is already in the target's partition, or the
   build already has a release there under either spelling of its hash;
3. skips a release that's no longer on the source, and fails one whose
   storage locations carry an owner-scoped encryption sidecar, which a twin
   can't share yet. That release is still the campaign's to move, so it
   counts against the failure budget rather than letting the campaign
   complete without it;
4. reads the build's `metadata.json` from the first of its storage locations
   that serves it;
5. checks that the build cold boots under the target and that the target
   runs its guest image. A build recording no execution metadata in its
   release or its `metadata.json` is checked against its `manifest.json`'s,
   which template-manager reads first; a manifest the schema refuses fails.
   Only a build recording none in any of the three is taken as the initial
   environment's, and only when its image is x86_64, its architecture
   resolved as template-manager resolves it; any other fails. Its
   `manifest.json` comes from the location that served `metadata.json`, else
   the first other location that has it;
6. then makes its base's twin first, for a derived template, however deep
   its lineage. The base is `base_resolved` in that `metadata.json`
   (`<template>@<hash>`). The lease takes pending items in id order, so a
   derived item that waited for its base's item could hold the base back.
   Instead it makes the base's twin, and the base's own item then ends done.
   A base that is its own ancestor fails the item. One item can therefore
   commit several twins, and a canary's single item moves its lineage up to
   the first base that already has a twin: the canary limits items, not
   twins. The checks come first so
   that a derived build the target can't run fails without moving its base,
   whose twin would take the base's creates as soon as it committed;
7. writes the twin's `metadata.json` beside the build in each storage
   location that still serves the build's own `metadata.json` and
   `manifest.json`, which every pull reads, and takes the write, then inserts
   the twin with only those locations,
   after rechecking under the policy row's share lock that the target is
   still the cluster default (a default that moved while the item was in
   flight returns it to pending without spending an attempt, and the plan
   then holds the campaign),
   in one transaction holding the template's row lock, which release
   registration's lock conflicts with. Once nodes read the twin's document, a
   pull from a location the write missed would find the source's, so the
   twin keeps only the locations it reached;
8. copies the manual, plaintext pool configs of every original of the build
   on the campaign's source, under either hash spelling, to the twin in that
   same transaction: a twin bound to the default wins resolution as soon as
   it commits, so it never commits without them. Creates of both spellings
   resolve to the one twin, and the other spelling's item finds it and ends
   done, so the copy takes both originals' configs at the insert; for a shape
   both configure, the newer original's settings win. A manual config the twin
   already has for a shape is kept; one the autoscaler made for it first
   takes the original's manual settings. An operator's pool-config disable or
   single-config retire for the template, and an upsert where creates boot
   twins (the only case an upsert changes a twin), take the template's row lock
   first, so a cascading disable or an original upsert either lands before the
   copy reads the original's configs or sees the committed twin and changes its
   config too, while a single-config retire serializes after an in-flight copy
   before retiring only the named config. A `DELETE` disable of an original
   release's config disables that shape across every twin, whereas an original
   upsert (when creates boot twins) mirrors only to the single twin creates
   currently resolve to; an upsert named by a twin's release ID changes only
   that twin's config, so after a later campaign, name the newest twin's
   release ID to change its pool.
   The original's configs stay enabled, so a rollback that moves the default
   back finds its pools warm; until an operator retires them with
   `POST /admin/api/v1/warm-pools/{pool_id}:retire` (`warm-pool retire <uuid>`),
   each copied pool warms slots for both releases, and only the twin's are
   claimed.

A pass reads the releases on the source as it pages through them. A release
registered on the source behind the cursor, by a builder that hasn't adopted
the new default, is found by the next pass, as long as the current one leased
work. Only a pass that leased nothing completes the campaign, so a release
registered behind that final pass's cursor isn't moved. If a completed
campaign leaves source releases that have no twin on the target, start
another once builders have converged.

While `idx_template_releases_template_name_hash_unique` still stands, no
release can have a twin: the insert does nothing, and the item fails saying
so, which counts against the failure budget. A release without storage
locations that already holds the build's slot in the target's partition keeps
the twin out the same way, and the item fails naming that release.

### Selecting a restore consumer

The snapshot manifest retains original runtime, kernel and state-format identity.
After claiming activation ownership, sandbox-manager saves the selected loader in
the sandbox row before preparing files or allocating a slot. Prepare and Launch
receive that exact consumer. A failed attempt can leave it recorded; cleanup
retains the checkpoint and a later restore attempt resolves again from producer
evidence. A subsequent snapshot describes the runtime that actually ran.

Pause/resume keeps the resident VM. This policy change does not kill running VMs
or add isolated resume refusal: incident-driven stopping, resource reclamation and
resume revocation must ship together. Stop and delete remain available. Operators
must stop affected resident VMs when revoking execution during an incident.

An incompatible-state upgrade requires explicit memory-loss consent, activation
fencing and a preserved matching disk/checkpoint pair. Keep the old pair until
the new cold boot is verified; a failed cold boot must not mutate the only
rollback disk. Retention is not permission to restore a revoked runtime. Retire
the checkpoint through a durable lifecycle operation before later object garbage
collection, never by deleting S3 vmstate and editing lifecycle rows. "Upgrading a
sandbox's runtime" below is that operation for a sandbox with a local disk.

Moving an existing sandbox to another runtime with the same kernel by cold boot
discards its memory, so it needs everything above whether or not the state
format changes; E0 → Firecracker 1.17.0 / Linux 6.1.155 also changes it, from
9.0.0 to 12.0.0. The compiled catalog records which of these same-kernel
cold-boot moves are certified, as upgrade edges. `CERTIFIED_UPGRADE_EDGES` in
`crates/l40_api/execution/catalog/src/catalog/environment.rs` lists them, and
`CompiledEnvironment::upgrade_targets` exposes each environment's targets.
Listing a pair is the certification decision. An edge must change the runtime,
and its target must pass the environment-level cold-boot source check
(`check_cold_boot_source`): the same runtime kind, guest platform and a single
boot component with the same kernel bytes. The state format may differ,
because a cold boot loads no memory. A kernel upgrade has no edge and needs its
own qualification. If any listed edge breaks these rules, names an unknown
environment or repeats, the catalog withdraws every edge, logs a warning and
keeps every environment; tests reject such a table before it ships. Two edges
are certified: E0 → Firecracker 1.17.0 / Linux 6.1.155, and its reverse for an
upgrade drill. No edge reaches or leaves 1.17.0 / 6.18.44, whose kernel
differs. The runtime upgrade below follows only certified edges. Compatible
cold-boot selection for a new sandbox or build, described above, uses the same
check and doesn't consult edges. An edge doesn't replace the consent, fencing and preserved pair above,
doesn't move work, and doesn't permit a restore: it carries no memory and
doesn't qualify a loader.

Memory compatibility has no single authority yet. Restore fallback admits a
candidate that supports memory state and has an equal compatibility profile
(`selection.rs`), while published memory edges come from
`CompiledEnvironment::memory_targets`, which certifies none. Equal profiles are
a prerequisite, not qualification. Cross-environment restore planning needs one
directed rule that both admission and publication use, covering adapter
qualification and the platform and boot constraints, with same-environment
restore still allowed.

### Upgrading a sandbox's runtime

Sandbox-manager's internal `UpgradeRuntime` moves a stopped or suspended sandbox
to another environment by cold boot. Files survive; memory and processes don't.
Root, a local operator and node-api may call it. A request names a caller-chosen
operation id, the target reference, the operator authorization it runs under, the
blocking cold `Start` to run, and whether the sandbox ends started or stopped.

1. **Fence.** One transaction checks that the sandbox is stopped or suspended,
   that no cleanup or other upgrade owns it, and that the authorization accepts
   memory loss when the sandbox is suspended. It then inserts a
   `sandbox_runtime_upgrades` row recording the authorization, the previous
   consumer and the suspend artifact the sandbox pins. The row is inserted under
   the sandbox's artifact lock, which snapshot rollback, warm start and
   checkpoint restore hold while they check for it, so none of them can slip in
   between the check and the fence. The insert is refused if the sandbox's
   state, pin or saved consumer changed since it was inspected. Until the boot
   is verified or the old pair is back, the activation claim refuses every
   other cold start and restore with a retryable `Unavailable`. Artifact
   backup, snapshot rollback and snapshot deletion refuse too, and a warm start
   or checkpoint restore refuses before it stages anything into the checkpoint
   directory. Until the old checkpoint is retired, warm start, checkpoint
   restore and snapshot rollback (which can restage the checkpoint) keep
   refusing. Only the upgrade's own boot, once its consumer is saved, passes
   the fence.
2. **Preserve.** Node-manager takes a read-only btrfs snapshot of the instance
   subvolume under the internal `d-operation-runtime-upgrade-<operation>` name,
   which users can't list, delete or roll back to. It holds the rootfs, and for an
   encrypted sandbox `cow.luks` and the suspend volume. The sandbox's
   `metadata.json`, the disk's record of its execution, sits outside the
   subvolume and the boot rewrites it, so sandbox-manager keeps its bytes beside
   it. The checkpoint directory isn't touched. An unencrypted sandbox without
   its local rootfs is refused before the fence: a cold start would boot a
   fresh template clone. An encrypted sandbox's writes are all in `cow.luks`,
   over a read-only origin cloned from its template, so it's refused without
   a non-empty regular `cow.luks` with one link, which node-manager's restore
   of a copy without the rootfs requires. A rootfs that is there must also be
   a non-empty regular file with one link, which the restore of any copy
   requires (node-manager opens no hard-linked file as a disk), and
   without one the sandbox is refused only when its row records no template
   digest. Without the rootfs the copy holds the COW alone, which
   node-manager's instance restore accepts, and the cold start clones the
   origin, as a restore staged on another node does.
3. **Select the consumer.** The move must follow a certified upgrade edge from
   the environment the sandbox last ran under: its checkpoint's producer when
   suspended, otherwise its saved consumer. Unbound metadata counts as the
   compiled environment it satisfies, and a stock E0 snapshot from before boot
   components were recorded counts as E0; anything else has no edge and is
   refused before the fence. The target must also keep the disk's runtime kind,
   guest platform and components, kernel included. Its runtime version and snapshot
   format may differ: a cold start loads no memory, and neither sandbox-manager's
   disk binding nor node-manager's cold-boot admission compares state formats.
   The target is saved as the sandbox's consumer in the same transaction that
   moves the row to `booting`. The boot is the ordinary cold start, which reads
   the target from that saved consumer, so the target is saved before the boot
   rather than when it's verified. The checkpoint's producer evidence isn't
   rewritten.
   From the fence until the boot is verified, the State RPC that node-ctl
   publishes from reports the previous consumer instead (the one a rollback
   restores, which for a sandbox with no saved consumer is its disk's
   execution), or no execution if that doesn't decode: a failed boot's
   cleanup stops the sandbox with the target still saved, and the control
   plane reads a stopped sandbox published under the target as an upgrade
   that reached it.
4. **Boot.** The ordinary blocking cold start runs as the caller. It reads the
   saved consumer, and guest readiness verifies the boot: the transaction that
   marks the sandbox started also records the upgrade verified, so a later
   stop or suspend can never make a verified boot look interrupted. On
   Kubernetes the boot's route identity, a new execution in the upgrade's pod,
   replaces the teardown proof the sandbox's stop kept (the old execution's
   generation and pod UID), as any cold start's does, provided it's a newer
   execution.
5. **Settle.** After a verified boot, the old checkpoint is retired and the
   preserved copy deleted. Then a request to end stopped stops the execution the
   boot started, never a later one, and only while it's started or paused: the
   stop's cleanup claim checks that state and execution under the fence every
   activation claims under. The row becomes
   `retired`, the record of the authorization; when the sandbox's row is
   deleted, it's kept as an `upgraded` outcome in
   `sandbox_runtime_upgrade_outcomes`, which outlives the sandbox's row. A
   retired upgrade never touches the sandbox's lifecycle again, so replaying
   it can't stop a later execution.
   A stopped sandbox can still hold the checkpoint of a suspend before its
   stop, which a warm start would load over the disk the boot wrote, so that
   checkpoint is retired too. Retirement goes by identity, under the artifact
   lock: it takes a delete lease on the pinned suspend artifact, or for any
   other checkpoint matches the directory's device, inode and birth time
   (change time where the filesystem records no birth time), so a newer
   checkpoint at the same path is never taken. A directory catalogued since is retired through its catalog row.
   Bytes several rows claim are left, as the reaper leaves them, and the upgrade
   stays `verified`, refusing warm start and restore, until the conflict
   clears: the sandbox's next suspend replaces every older suspend row, or an
   operator resolves it. A request to end stopped retires before it stops, so
   its boot keeps running, and the suspend holds below refuse its suspend: the
   conflict then clears once the boot's execution ends, by a `Stop` or
   otherwise, and a later execution suspends, or an operator resolves it. Moving the bytes off the checkpoint path is the
   durable retirement: a catalogued checkpoint goes to the snapshot reaper's GC
   staging, an uncatalogued one to the suspend-garbage lane, and each lane's
   sweep deletes what the immediate reclaim leaves. An encrypted sandbox's next suspend writes a fresh suspend
   volume, as after any cold start. The checkpoint's remote copy is the
   cluster's to retire. A failed boot waits for its cleanup to return the
   sandbox to its old state, or to stopped if auto-lifecycle stopped a
   suspended sandbox meanwhile, restores the preserved copy over the instance
   without touching any other snapshot, puts the kept `metadata.json` back,
   restores the previous consumer (for a
   sandbox that had none, the execution its disk records, which its next cold
   start would bind anyway) and releases the fence. The sandbox is then restorable
   on its old environment.

A retry with the same operation id resumes from the row: an interrupted upgrade
rolls back, and a verified one finishes its retirement. A rolled-back upgrade
leaves no row; its failure stays in `sandbox_runtime_upgrade_outcomes`, as does
an upgrade that found the sandbox already on its target, for
`GetRuntimeUpgrade` below. Both tables record the attempt each upgrade ran
as: the request's opaque `attempt_id`, or an id the node generates for a
request that names none. The node returns a generated id only in a successful
response. A caller that needs retry finality after a failed request must send
its own `attempt_id` on the first request. An unfiltered `GetRuntimeUpgrade`
names the operation's latest attempt, which can be a later one, so a retry
under that id would replay another attempt's outcome. On Kubernetes the shim
sends kubelet's pod UID (`io.kubernetes.pod.uid`, or
`io.kubernetes.cri.sandbox-uid` without it), never the control plane's
`space.pplx.net/pod-uid` annotation, which a replacement pod could carry over:
kubelet retries one pod's create under its UID and gives a replacement pod a
new one, so a pod's retries are one attempt and a new pod is a new attempt.
The shim also names that UID as the start's route identity pod UID, whatever
`space.pplx.net/pod-uid` says, so the attempt and the pod sandbox-manager
judges ownership against are the same pod, and it fails the create when the
two kubelet annotations name different pods or the pod carries neither. It
also fails the create when the answer names an attempt other than its own,
before it runs the execution or leaves a stopped placeholder. A
CLI or SDK generates one and reuses it on retries. Sandbox-manager never reads
the attempt id as a pod: it's opaque, and the only pod facts it reads are the
start's route identity, in the guard below that keeps a VM's pod from being
settled on.

The api owns operation ids: it derives one from the sandbox, the activation,
the cause, the move and what the upgrade boots (the checkpoint for a restore,
the recorded execution for a start; `EnvironmentMove::operation_id` in
`crates/l40_api/substrate/core/src/runtime_upgrade.rs`). A retry of
the same decision keeps the operation id, under a new attempt when it's a new
pod, and a sandbox that moved since gets a new operation id from its next
decision.

Attempt finality is off by default: `SPACE_SBXMGR_RUNTIME_UPGRADE_ATTEMPT_FINALITY_ENABLED`
turns it on. The switch decides which attempts acquire finality, not which
recorded finality is honored. Off, sandbox-manager makes no new outcome final
for an attempt: it records no final rollback or refusal (no `refused` outcome
and no refused activation), and an upgrade it begins or finds already on
target, and a rollback it runs, names no attempt, then or after the switch is
turned on, so that attempt's retry is decided again.
Neither RPC names an attempt in a new answer (no `attempt_id` in an
`UpgradeRuntime` response or a report, and no `refused_attempt_id`), as a node
that predates attempt ids doesn't. What it recorded as final while the switch
was on stays final: a retry of that attempt still gets its outcome back,
`GetRuntimeUpgrade` still answers that attempt from it, and the operation id
still names the request it recorded. Turning the switch off stops new
finality; it doesn't release an attempt a caller may already have settled on.
That holds only for retries that still name the attempt: a request with no
`attempt_id` runs as a new attempt, switch on or off, so a shim rolled back to
one that sends none releases every final outcome its pods' retries would have
met (see "Booting an upgrade in its pod" below for the rollout order). The rest of this
section describes finality on.

A rollback is final for its attempt. A retry with the same attempt id gets the
recorded failure back with `FailedPrecondition` and never fences or boots
again; only a new attempt starts over. The rollback records the attempt's
final outcome in the transaction that makes it reportable, before its disk
discard runs, so a discard that fails and a copy eviction that then deletes
the sandbox's row can't let a retry of an attempt a caller already read as
rolled back run again. A request that's refused before it
fences anything for a reason no retry changes (the edge isn't certified, the
checkpoint isn't the decided one, consent is missing, a stopped or suspended
unencrypted sandbox's local rootfs is missing or its runtime metadata doesn't
parse) is
recorded the same way, as a `refused` outcome for that attempt, final for it
as a rollback is. Refusals from the stale-copy eviction and the staging that
run before the upgrade aren't recorded, even one whose code says this node
can't stage the start: both belong to the restore path, whose refusals depend
on copies and transfers the upgrade doesn't own, some of which clear on their
own (a canonical root another stage still publishes, say), so a retry of the
same attempt evicts and stages again. Recording is best effort: a write that
fails leaves a final refusal unrecorded. A refusal decided from the sandbox's
row is recorded only while the row is still as the refusal read it (its state,
local artifact, execution metadata and the activation it last recorded, which
every start replaces, so a start and stop in between count as a change), compared in the transaction that
records it, so a sandbox that moved since isn't left with a final answer it
no longer earns. A cleanup that owns the sandbox (a pending cleanup intent on
its row, an outstanding cleanup episode, or a cleanup-owned state) takes
precedence: it's checked before the checkpoint, the already-on-target check
and the disk are, and again in that transaction. The upgrade records the
refusal before it releases the sandbox's artifact lock, which staging the
sandbox again takes. So a cleanup admitted meanwhile is either still on the
row when the store checks, or, if it deleted the row, leaves no row to
match: the sandbox can't be staged again under the same columns until the
refusal is recorded. An already-on-target outcome gets the same
checks: it's recorded only while no cleanup owns the sandbox and its row is
still as the upgrade read it. So a disk the cleanup is
removing doesn't make the refusal final, and once the row is staged again a
retry of the same attempt inspects the new copy. A sandbox a cleanup owns
answers `UNAVAILABLE`, not `ALREADY_ON_TARGET`, until the cleanup is done.
Finality is decided once, where each refusal is made, as final or retryable
(`Refusal` in
`crates/l40_api/sbx/mgr/server/src/service/runtime_upgrade.rs`), and only a
final refusal is ever recorded. It isn't read from the refusal's gRPC code, so
every refusal answers the code it always did, and an error nothing classified
is retryable. A refusal before the fence that a retry may not repeat (the
sandbox isn't stopped or suspended yet, or its disk can't be inspected before
it is, a disk that can't be read, the sandbox changed while it was inspected,
a cleanup owns it, another upgrade fences it, node-manager failed or
restarted) isn't recorded, so a retry of the same attempt tries again. Nor is
one from finishing a staged checkpoint's disk: a checkpoint that can't be read
or pinned yet, an encrypted disk without a bootable `cow.luks` (the staged
checkpoint completion lays one down once its switch is on), a copy without its
rootfs while `SPACE_SBXMGR_STAGED_CHECKPOINT_DISK` is off or node-manager
doesn't advertise `staged_checkpoint_disk`, and a rootfs that's there but isn't
a non-empty regular file with one link. Of the disk's own refusals, only an
absent unencrypted rootfs, or runtime metadata that reads but doesn't parse or
validate, is final for a stopped or suspended sandbox's attempt, whichever read
finds it first: a suspended checkpoint's first read, finishing its staged disk,
or the inspection. After the fence there's no such refusal: a node-manager fault or restart mid-boot
ends in a rollback, final for its attempt like any other. A refusal replaces an earlier attempt's
rollback or refusal as the operation's outcome, so the report never gives a
newer attempt's refusal an older attempt's reason, but never an
already-on-target outcome, and it's recorded only while the node holds the
sandbox. A refusal that meets an already-on-target outcome (a stopped target's
attempt refused after the sandbox moved off the target, say) is still recorded
as its own attempt's final outcome, under the same checks, while the node
holds the sandbox and the operation has no live upgrade row; the report keeps the already-on-target outcome and the
attempt it names. The attempt that found the target keeps that answer, so a
refusal of its own retry isn't recorded beside it. A sandbox that moved off
the target and isn't stopped or suspended may still hold a VM for the
caller's pod, so that refusal is retryable and recorded for no attempt. Each attempt's final outcome also stays in
`sandbox_runtime_upgrade_attempt_outcomes`, one row per operation and attempt
id, which the finality check reads: a later attempt's outcome replaces the
earlier one in the report, but a delayed retry of the earlier attempt still
gets its own outcome back and never fences again. That finality survives
the sandbox row's deletion: the table declares no foreign key and keeps its
rows when the sandbox is deleted, so an attempt refused for a stale suspended
copy still gets its refusal back after a later attempt's eviction deleted the
row and the sandbox was staged again under the same id. `GetRuntimeUpgrade`
answers a caller that names that attempt and this sandbox from the same row,
though the operation's report went with the deleted sandbox row: a rollback
or refusal as its status, whatever report stands since, and a refused
activation as `refused_attempt_id` with `ABSENT`, while no report stands or a
later attempt's hasn't reached the target. Each of these rows also keeps what its operation asked
for (target environment, target state and authorization id, beside the sandbox),
so after the sandbox's row is gone the operation id still names that one
request: `UpgradeRuntime` refuses, with `InvalidArgument`, a request under
that operation id that names another sandbox, target or authorization id,
for any attempt. It compares only the authorization's id, not its `reason`
or `memory_loss`, so a request that changes only those isn't refused this way.
`GetRuntimeUpgrade` carries no target or authorization, so it
checks only the sandbox, and its report doesn't confirm a target or
authorization. It refuses a request that names another sandbox the same way
only when the request names an attempt. Without an attempt id it checks only
the operation's report, so once the sandbox's row is gone it answers another
sandbox with `ABSENT`, and that query can't confirm the sandbox. Both RPCs also
refuse a request that names another sandbox for that attempt with
`InvalidArgument`, and `UpgradeRuntime` checks that again when it replays the
attempt's outcome under the sandbox's upgrade lock, since that lock doesn't
serialize a request for another sandbox under the same operation id, and
`UpgradeRuntime` refuses a stopped target's request for an attempt whose
activation was refused the same way, as the operation's records did while
they stood. `SPACE_SBXMGR_RUNTIME_UPGRADE_RETENTION_SECS` (7 days by default;
`0`, `false`, `no`, `off`, or `disabled` turns pruning off) bounds how long idle
rows stay in `sandbox_runtime_upgrade_attempt_outcomes` and
`sandbox_runtime_upgrade_abandoned`: same-sandbox refusal or repeat-abandon hits
on `UpgradeRuntime`, a `Wake` carrying `runtime_upgrade`, and
`AbandonRuntimeUpgrade` refresh matching rows' `last_seen_at` without changing
`recorded_at` (`GetRuntimeUpgrade` stays read-only, and cross-sandbox calls
never refresh another sandbox's retention). After a 15-minute startup grace, the
recovery loop cursor-prunes rows whose `last_seen_at` (or `recorded_at` when
`NULL`) has aged past that window once neither the sandbox nor the operation
holds local state or the sandbox's upgrade lock; rows whose sandbox still has a
local `sandboxes` row remain on the node until the sandbox leaves it. Once a row
is pruned after the sandbox has left the node, a late call without `stage_from`
gets `NotFound`, while preventing a late call carrying `stage_from` past the
7-day window relies on the control plane having retired the operation and
dropped its checkpoint within that window. An upgraded or
already-on-target outcome is answered to any attempt, but for a started
target the attempt's start can still fail after it: the sandbox runs another
pod's execution, moved off the execution the start was decided on, or the
activation itself failed. The node records that refusal for the attempt
as an `activation_refused` outcome in the same table, only while the
operation's report is upgraded or already on target, and it's final for that attempt as a
rollback is: the attempt's retries get it back with `FailedPrecondition` and
never activate the sandbox, while a new attempt is answered afresh. Those are
the activation's final refusals. A sandbox another call is moving, or a start
claim another call won, is retryable and never recorded, and neither is a
refusal the upgrade itself retries before it reaches the target. The store
writes the record only while the sandbox's row is still the one the refusal
was decided from (its runtime label, state, execution and route identity), in
the same transaction, since a plain start, stop or suspend doesn't take the
upgrade lock: one that moved the sandbox meanwhile leaves the refusal
unrecorded, and the attempt's retry decides it again. Nothing is
recorded while another activation or stop is moving the sandbox, whichever pod
it runs for: it comes to rest on its own, and the attempt's retry is answered
afresh then. Nor is anything recorded for a start the operation claimed that
never began, admission or staging refusing it while the sandbox stayed at
rest on the execution the claim found: the operation runs that start again
for a retry. Nor is anything recorded while the sandbox may still hold the VM
of the pod the start's route
identity names: one running that pod's execution in any state but stopped or
suspended, and one an activation is creating, starting or restoring, or a
cleanup owns or left quarantined or failed, whichever pod its route identity
names, since an activation writes that identity only once it runs. A caller
that settled on the refusal would delete the pod and the VM with it. A retry
of an attempt whose rollback or refusal is already final gets that back and
records no refused activation, so it never replaces the later attempt a
caller waits on. An upgrade
that must end stopped leaves the sandbox as it finds it if the sandbox stopped,
suspended or started another execution first. A
sandbox-manager recovery loop settles unfinished upgrades at startup and every
minute without booting or stopping anything: it rolls back, or retires, and
leaves a sandbox it can't settle yet for the next pass. Each transition it,
or a caller's retry, makes names the sandbox whose upgrade lock it holds, and
changes nothing once the operation's row is another sandbox's, as when the
row was deleted and another sandbox began the same operation id: that
sandbox's own driver settles it. An upgrade that must end
stopped stays verified while its sandbox runs, until its caller's retry stops it
or the sandbox stops some other way. Deleting the sandbox deletes its live
upgrade row and its outcome, but keeps each attempt's final outcome; evicting
it removes the preserved copy with the rest of its local
presence, and the upgrade fails at its next claim.

### Booting an upgrade in its pod

On Kubernetes a sandbox's microVM launches in its pod's containerd shim at
container create, never from a Wake, so an upgrade has to boot there too. A
Wake carrying `runtime_upgrade` is refused with `FailedPrecondition`, before
anything is staged, fenced or booted, when its route identity or the
sandbox's local row names a Kubernetes pod; Direct keeps its Wake path. The
pod carries the upgrade instead. The control plane renders it for a start or
resume that decides an upgrade (below) and for a stopped sandbox's upgrade
that leaves it stopped.

- **Pod.** A restore pod's `space.pplx.net/checkpoint` is `runtime-upgrade`,
  and `space.pplx.net/runtime-upgrade-*` annotations carry the operation id,
  the target environment, the authorization's id, reason and memory-loss
  consent, the target state (`started` or `stopped`), and for a suspended
  source the local artifact of the checkpoint the upgrade was decided from
  (`PodRuntimeUpgrade` in `crates/l40_api/sandbox/pod/src/runtime_upgrade.rs`).
  The restore's storage URI and source node stay where they are.
- **Shim.** The shim builds the `Start` it would send, with the pod's
  namespace and route identity, as the blocking cold start the upgrade boots,
  and calls `UpgradeRuntime` with it. For a suspended source the storage URI
  and source node become `stage_from`. Any error fails the create; the shim
  never falls back to a `Start`, which would boot the environment the upgrade
  moves off. A started target attaches the execution the response returns. A
  stopped target runs a placeholder task with no microVM, the one a stopped
  materialization runs, so `Kill` and `Delete` never ask sandbox-manager to
  suspend or delete the stopped sandbox, and exec, pause, resume and
  checkpoint are refused.
- **`UpgradeRuntime`.** Under the sandbox's upgrade lock, a suspended sandbox
  absent from the node is staged from `stage_from` and left suspended, never
  launched; a stage interrupted after it adopted the row is resumed the same
  way. A suspended copy pinning another checkpoint is replaced first (see
  "Dispatch" under "Upgrading at resume and start"). A suspended
  sandbox is then upgraded only from the checkpoint
  `checkpoint_local_artifact_id` names, which the upgrade checks for the RPC
  and the Wake alike. For a started target the response always carries the
  running execution. A sandbox already on the target is activated in place: a
  stopped one cold-starts with the request's start and a suspended one
  restores its checkpoint, so the pod needs no second RPC. An operation
  starts the sandbox at most once: the start is claimed durably before it
  runs, with the node execution the sandbox has then, and a retry starts it
  again only while the sandbox is still at rest on that execution, as after a
  start refused before its activation claimed the sandbox. The activation's
  claim checks that execution too, so an ordinary start and stop in between
  is never undone. An operation answered with the execution already running
  records that answer instead, and a retry after a later stop never starts
  the sandbox. The node keeps that record as long as it
  keeps the sandbox. A sandbox already started, a replay of
  an upgrade that already finished, and a retry of an activation answer with
  the live execution only when its route identity names the same pod (pod UID
  and execution generation), or to a caller that isn't a pod (its route
  identity is Direct or absent and has no pod UID field), such as an
  operator upgrading a Direct sandbox, and are refused with
  `FailedPrecondition` otherwise. For a
  sandbox that's still started, that refusal is final for the attempt only
  when its row names another pod's UID; one that isn't started any more is
  the moved-off-the-execution refusal described above, recorded under the
  same checks. For a started sandbox, a pod caller (Kubernetes, or with a
  pod UID field) that names no pod UID, a row that names none, or
  the same pod at another execution generation leaves the owner unproven, and
  a retry decides it again. A stopped target already reached, or
  replayed, is answered only for a sandbox at rest; one that runs is refused,
  retryably, since it may stop again.
  A Wake replaying a retired upgrade is refused once the sandbox holds another
  checkpoint than the one the upgrade names, even one the target produced:
  the operation never activates it again, and the sandbox's next decision
  gets a new operation id (see the operation ids above). A replay never moves the
  sandbox, and a retry must name the
  sandbox, target and authorization the operation's recorded outcome names,
  as for a live row. An operation that found its sandbox on the target never
  boots it on a replay, for a stopped target as for a started one, and its
  replay holds only while the sandbox stays on that target: once it moves,
  the same operation id is refused. An
  operation id names one upgrade of one sandbox across both tables.
  `GetRuntimeUpgrade` reports the upgrade's outcome, not the pod's: read it
  with the pod's status.
- **`GetRuntimeUpgrade`.** The shim's response doesn't reach the control
  plane, which reads the outcome from this read-only RPC instead: absent, in
  progress (with its phase), upgraded, rolled back (with its failure),
  refused (with its failure) or already on target, with the attempt the
  reported outcome ran for (`attempt_id`). An upgraded or already-on-target
  report also names the latest attempt whose activation it refused, with that
  refusal (`refused_attempt_id`, `refused_attempt_failure`). A request that
  names an attempt (`attempt_id`) gets that attempt's own answer instead, from
  its own rows: its rollback or refusal, or `ABSENT` in place of another
  attempt's, and its own refused activation, never another attempt's (with
  `ABSENT` when it was kept from before the sandbox's row was deleted and no
  report that reached the target stands), so a later attempt never changes
  what the caller waiting on one reads. That holds for failures only: an
  attempt with no rollback or refusal of its own gets the operation's
  in-progress, upgraded or already-on-target report, whichever attempt it ran
  for, so a caller checks the returned `attempt_id` and
  `refused_attempt_id` before reading anything as its attempt's (see "Waiting
  on an attempt" below). A set
  `attempt_id` that `UpgradeRuntime` would refuse (empty, whitespace-only or
  over 256 bytes) is refused here too, with `INVALID_ARGUMENT`. Node-api
  forwards it on `WorkerApiInternal` only for a caller with the control-plane
  authority a policy write needs. It also reports `abandoned` once
  the operation is abandoned (below).
- **`AbandonRuntimeUpgrade`.** A pod that's gone doesn't prove its shim's
  `UpgradeRuntime` call is: one force-deleted mid-create can still have the
  call on its way to the node. So a caller that's about to capture the
  sandbox's disk first abandons the operation. Sandbox-manager takes the
  sandbox's upgrade lock, which an `UpgradeRuntime` holds for its whole call,
  so an upgrade running there finishes first. If the lock stays held for 5 s
  (`LOCK_WAIT`), the abandon answers `UNAVAILABLE` and the caller asks again.
  An unsettled operation whose target is `stopped` is settled first, as a
  retry of it would be: an interrupted one rolls back, and a verified boot
  retires what it superseded and then stops the execution it booted, if that
  execution is still running; a later execution is left alone. A rolled-back
  operation is already done with the sandbox for either target: its disk is
  restored, so it's abandoned as it stands, and the preserved copy it still
  owes deleting is left to recovery. A settling that fails answers its error
  and records nothing. An unsettled operation whose
  target is `started` answers `ABORTED`: it's left to its own retry or to the
  recovery loop, which runs every 60 s (`RECOVERY_INTERVAL`), and the caller
  asks again. Then the operation is recorded
  abandoned in `sandbox_runtime_upgrade_abandoned`, in that node's
  sandbox-manager database, and every later `UpgradeRuntime` for it that
  reaches that node, from any pod, is refused before it stages, fences or
  boots, under any attempt id or none. It's keyed by the operation id, so a
  retry from a shim that sends no `attempt_id` is refused too, and abandonment,
  unlike attempt finality, doesn't depend on the shim's place in the rollout
  order (see "Booting an upgrade in its pod"). The refusal is
  `FAILED_PRECONDITION`, or `INVALID_ARGUMENT` for one that names another
  sandbox, target, target state
  or authorization id than the operation's upgrade row or outcome, or another
  sandbox than the abandonment's. A call naming another sandbox than the
  abandonment's takes its own sandbox's lock, so it can pass its own check
  before the abandon lands. The writes it can still reach refuse the
  operation in the same statement or transaction, so it never fences, starts
  or records an outcome, though such a call may be answered with the first
  refusal it reaches rather than `INVALID_ARGUMENT`, and one carrying
  `stage_from` may still evict a stale copy of its own sandbox and stage it
  first.

  A Wake carrying an abandoned operation is refused with the same codes
  where the Wake would run the upgrade: before the
  upgrade of a stopped or suspended sandbox, including one already on the
  upgrade's target. A Wake for an absent sandbox checks before staging it
  too, but outside the upgrade lock, so one already past that check when the
  abandon lands still stages the checkpoint, and is then refused before the
  upgrade. A Wake that doesn't reach the upgrade (the sandbox is already
  started, paused or created) wakes it as a Wake without the upgrade would,
  which abandonment doesn't bar. Nor does abandonment wait for a Wake
  already past its check: once the upgrade answers that it found the sandbox
  on its target, or that the operation's upgrade had already retired, the
  Wake starts or restores the sandbox after the upgrade lock is released.
  None of this reaches a Kubernetes sandbox, which never takes an upgrade on
  a Wake, and abandonment is for a Kubernetes pod's operation.

  Abandoning an operation already abandoned, settled or never seen succeeds,
  and so does one for a sandbox the node doesn't hold, since a late call
  carrying `stage_from` would stage it; the record outlives the sandbox's
  row, and nothing prunes it. One recorded for another sandbox answers
  `INVALID_ARGUMENT`, to an abandon and to a `GetRuntimeUpgrade` alike,
  including one naming no attempt after the sandbox's row is gone, which would
  otherwise answer `ABSENT`.
  Node-api forwards it on `WorkerApiInternal` under the same authority as
  `GetRuntimeUpgrade`.

  Abandonment bars one operation, so a caller that issued several for the
  sandbox, as a retry under a new operation id does, abandons each before it
  captures the disk. The record is node-local: another node never reads it,
  so a call for the operation that reaches another node isn't refused on its
  account. A pod's shim calls only its own node's sandbox-manager, over the
  node-local socket, so abandoning on the pod's node covers that pod's late
  calls. A caller whose calls for the operation could reach more than one node
  abandons it on each of them before it captures the disk. An abandon bars
  later calls; it doesn't stop what the operation already started. A
  `started` target's retired boot keeps running the sandbox on the new
  runtime. For either target, once the abandon has
  settled the operation, nothing in it stops an ordinary Wake or start of the
  sandbox, and a Direct sandbox's Wake already past its check may still start
  or restore it (above). So a caller captures the disk only once the sandbox
  is at rest, whatever the operation's target.

A failed upgrade fails the pod's sandbox create, so the pod stays pending in
`ContainerCreating`, with no container ever ending, while kubelet retries the
create under the same pod UID, and so as the same attempt. Per-attempt
finality is what lets the control plane settle on it: **a rollback the api
settles on is final: no retry of that attempt can still upgrade the disk, and
the api's own retry gets a new pod, which is a new attempt.** A pod's attempt
is its UID. The control plane settles a rolled-back or refused report only
when its `attempt_id` names the pod it's waiting on, then deletes that pod
under its UID, so its own retry places a new one. A started target's upgraded
or already-on-target report settles the same way, retryably, when its
`refused_attempt_id` names that pod, and so does an absent report carrying a
refusal the node kept for that pod after the sandbox's row went; one naming
another attempt, or none, leaves the wait on the pod's container as before.

#### Waiting on an attempt

The Kubernetes api reads `GetRuntimeUpgrade` this way for a start's or
resume's upgrade pod ("Booting an upgrade in its pod" above). A control plane
waiting on attempt `A` of an operation (a pod whose UID is `A`) names `A` in
the request and acts on the first row that matches the answer. `Release A` means the attempt
is over and failed: delete the pod, and decide the sandbox's next move, which
a new pod runs as a new attempt. `Done` means the attempt succeeded. Anything
else waits, up to the caller's own deadline.

| Answer | Action |
| ------ | ------ |
| Any status with `refused_attempt_id` = `A` | Release `A`: its retries get the same refused activation and never activate the sandbox |
| `ROLLED_BACK` or `REFUSED` with `attempt_id` = `A` | Release `A`: its retries get the same failure and never fence again |
| `UPGRADED` or `ALREADY_ON_TARGET` | Done once the pod runs (a started target) or its create succeeded (a stopped one), since the report alone doesn't say `A`'s sandbox runs; until then, wait |
| `ROLLED_BACK` or `REFUSED` naming no attempt (finality off, or a node that predates attempt ids) | Wait: nothing in it is final for `A`, whose retry may still upgrade |
| `IN_PROGRESS` or `ABSENT` | Wait: the upgrade is still running, the node has recorded nothing for `A`, or it holds another attempt's failure |
| `INVALID_ARGUMENT` | Fix the request: the operation or attempt names another sandbox, or the attempt id is malformed |
| `INTERNAL`, `UNAVAILABLE` or any other RPC error | Wait and read again; never settle on an error |

`a_consumer_settles_an_attempt_only_on_its_own_final_answer` in
`crates/l40_api/sbx/mgr/server/src/service/runtime_upgrade/rpc/tests.rs`
drives a fake consumer through these answers against the node.

An operation's records live on the node that decided them, in its
sandbox-manager database: its outcome in `sandbox_runtime_upgrade_outcomes`,
each attempt's final outcome in `sandbox_runtime_upgrade_attempt_outcomes`,
and any abandonment in `sandbox_runtime_upgrade_abandoned`. None of the three
has a foreign key into `sandboxes`, so they survive the sandbox's deletion and
eviction (above). Sandbox-manager's retention pruner
(`SPACE_SBXMGR_RUNTIME_UPGRADE_RETENTION_SECS`, 7 days by default) deletes a
record only once the sandbox's row and the operation's live row are gone and
nothing has matched the record for the whole window. The row's deletion
counts as a match, so the window starts at the eviction. A pod is bound to one
node, so kubelet's retries of an attempt reach the node that holds its
records. Finality is per node: a Direct caller that reuses an attempt id on
another node gets a fresh decision there.

A retired upgrade's row stays in `sandbox_runtime_upgrades` while the
sandbox's row does, as a release before this one reads it. Deleting the
sandbox's row records it `upgraded` in `sandbox_runtime_upgrade_outcomes`
before the live row goes, and so does a `verified` row, whose boot already ran
the sandbox under the target. An already-on-target operation's claimed start
becomes `attach` once the start runs, and again when the sandbox's row is
deleted, because a staged copy can bring back the execution the claim
recorded; a claimed start that never began before the deletion isn't run by
a retry then either, and a new decision starts the sandbox. So the
at-most-once start holds
across a restage. Once the sandbox's row is removed and the sandbox staged on
the node again, a delayed retry of an operation that upgraded the sandbox, or
found it on its target and claimed its activation, stages nothing and is
answered from the outcome. An upgraded operation replays and never moves the
sandbox; an already-on-target one never starts it again. A Direct `Wake`
replaying an upgraded operation restores no suspended copy staged since, which
can only hold the checkpoint the upgrade retired.
`a_finished_upgrade_replayed_after_its_row_is_evicted_and_restaged_never_boots_again`
in `crates/l40_api/sbx/mgr/server/src/service/runtime_upgrade/retention/tests.rs`
replays one. Past the retention window, the
node decides such a retry afresh, so the window must outlast any create of a
deleted pod that can still reach the node.

After a verified boot to a `stopped` target, the sandbox runs the boot's
execution unfenced until the upgrade stops it, and a suspend there would
leave it suspended. So while such an upgrade fences the sandbox, or is
verified with its boot's execution still running, a due auto-suspend is held
like a non-actionable stage, and a user's `Suspend` and a teardown suspend
(`PrepareTeardownSuspend`'s drive) answer a retryable `UNAVAILABLE` under the
artifact lock, before anything is captured; the teardown drive is deferred and
asked again. Once the upgrade is verified, a stop ends the hold, whoever stops
the sandbox: the upgrade never stops a later execution, so a later one
suspends as usual even while the upgrade stays `verified`, and a checkpoint
conflict that keeps it there still clears on that suspend. While an upgrade
fences the sandbox, the State RPC publishes the execution a rollback restores,
not the target.

Only the control plane writes sandbox pods, and the annotations are the
upgrade's authorization: a principal that can create a sandbox pod can request
an upgrade, including one that discards a suspended sandbox's memory. The
node still refuses any move that isn't a certified edge from the environment
the sandbox ran under. The shim calls sandbox-manager as root, which
`UpgradeRuntime` allows.

The shim and sandbox-manager ship before the api renders the pod, and every
node's sandbox-manager must be from this release first: an older one ignores
`stage_from` and `checkpoint_local_artifact_id`, so it would upgrade whatever
copy of a suspended sandbox the node holds. A shim that
predates the checkpoint passes `runtime-upgrade` through as a `Start`
checkpoint, which sandbox-manager refuses for a local row in any state and for
a sandbox absent from the node, so the pod fails without booting anything. A
sandbox-manager that predates activation answers `ALREADY_ON_TARGET` with no
execution, and the shim fails the create. Node-manager ships no later than
sandbox-manager: an older node-manager refuses to restore an upgrade's
preserved copy that holds a staged encrypted checkpoint's COW and no rootfs,
so a failed cold boot of one would leave the upgrade unable to roll back, and
the sandbox fenced, until node-manager is updated. The same holds for a
rollback of node-manager. First stop new upgrades from starting on the node:
keep `SPACE_RUNTIME_UPGRADE_AT_ACTIVATION_ENABLED` off on the API and cluster
controller, the only switch that sends one today, or downgrade sandbox-manager
below this release, since an older one never preserves a copy without its
rootfs. Then downgrade node-manager only once every upgrade on the node that
preserved such a copy has settled, since the copy stays until a verified boot
deletes it.

Wherever upgrade requests can run, roll out sandbox-manager first, the shim
second and attempt finality last:

1. Every node's sandbox-manager from this release. One from before it that
   records attempt outcomes refuses, with `INVALID_ARGUMENT`, an unchanged
   retry under a stable `attempt_id` once the attempt rolled back and another
   operation moved the sandbox to the target; this release answers it
   `ALREADY_ON_TARGET` when the older build recorded that rollback. A rollback
   this release records with attempt finality on is final, and the retry gets
   its failure back. This shim sends a stable `attempt_id`, so it can't go
   first unless no upgrade request runs until both are out.
2. The shim from this release, which sends kubelet's pod UID as `attempt_id`.
   With an older shim each kubelet retry names no attempt and runs under a new
   generated id, so nothing is final for the pod.
3. `SPACE_SBXMGR_RUNTIME_UPGRADE_ATTEMPT_FINALITY_ENABLED` on.

Once the switch has been on, keep a shim that sends `attempt_id` until no retry
of an attempt with a final outcome can arrive, whether the switch is on or off:
until the node's kubelet has retired each such pod and no create of it is
still in flight, or an executor-side fence rejects a stale create. A pod
object that's gone doesn't show that, nor does either of the api's pod
deletes reporting `Deleted`: a forced delete removes the object without
waiting for kubelet to confirm the pod stopped (see "Waiting on an attempt"
above).
While a node's worker can't be reached to confirm it, defer the shim downgrade
there. Nothing in this release enforces it, the Kubernetes api included.
Rolling the shim back sooner releases the outcomes: the pod's next retry names
no attempt, runs as a new one and can fence and boot again
(`a_retry_naming_no_attempt_runs_again_after_its_pods_final_rollback`).
Honoring a final outcome takes both a sandbox-manager that reads it and a
shim that sends its id.

A sandbox-manager from this release applies the
`sandbox_runtime_upgrade_outcomes`, `sandbox_runtime_upgrade_attempt_id`,
`sandbox_runtime_upgrade_attempt_outcomes`,
`sandbox_runtime_upgrade_attempt_identity`,
`sandbox_runtime_upgrade_abandoned`,
`sandbox_runtime_upgrade_retention` and
`sandbox_runtime_upgrade_outcomes_outlive_sandbox` migrations at startup, and an older one,
from before SQLite rollbacks became image-only, refuses a database whose
migration history holds a version it doesn't bundle. So a rollback build
reverts the code but keeps those migrations, their files under
`db/sandbox-manager/` and their entries in the store's migration list, as
`db/README.md` requires of any binary rollback. A binary rollback keeps the
schema, so the down migrations' guards don't protect it. The older code never
reads the new tables or columns, so it ignores per-attempt finality, refused
activations and abandonment; it doesn't delete the attempt outcomes or
abandonments with their sandbox either, so those rows stay, unread. A binary
rollback to it therefore releases every attempt this release made final and
every operation abandoned here: a caller that settled on an attempt's rollback
may see that attempt's retry fence and boot again. It can't parse a
`refused` outcome: for an operation that recorded one, `GetRuntimeUpgrade`
answers `INTERNAL`, and so does an `UpgradeRuntime` once it reads the
operation's outcome. Only attempt finality writes `refused` outcomes and
refused activations, so with the switch off, its default, a node writes
neither, and a binary rollback parses every outcome this release wrote. Once the
switch has been on, a rollback has to plan for what it wrote: nothing drains
an attempt's retries first, so on the older binary a rolled-back or refused
attempt's retry fences and boots again, and an operation that recorded a
`refused` outcome answers `INTERNAL`. Turning the switch off again stops new
final outcomes but keeps the ones written, and this release keeps honoring
them with the switch off. So once a node has recorded a final outcome, roll
its binary back only to a release that honors recorded finality, as this one
does, not to one that predates it, whatever the switch says. The
release that added the attempt-outcome table (PR #2027 and PR #1754) sits
between the two: its store parses `refused`, so it doesn't answer
`INTERNAL`, but its upgrade never checks an attempt's final outcome before it
fences, so it releases every final attempt too. It
also loses a report this release would keep: this release records a rolled-back
attempt's outcome when the rollback starts, and that release's rollback finish
skips the operation's outcome for an attempt that already has one, then
deletes the rolled-back row. So a rollback whose disk discard hadn't finished
when the binary rolled back answers `GetRuntimeUpgrade` with no outcome, or
with an earlier attempt's. This read-only
query counts a node's final attempt outcomes; while it's nonzero, the node
needs such a release. The count holds only once nothing can add to it. While
the switch is on, an upgrade still running when the count is taken can record
a final rollback or refusal right after. The sandbox-manager reads the switch
when it starts, and every writer of a final outcome checks it, so restart the
node's sandbox-manager with the switch off first, then take the count, and
keep the switch off until the binary rollback is done:

```sql
SELECT COUNT(*) FROM sandbox_runtime_upgrade_attempt_outcomes
 WHERE target_environment IS NOT NULL;
```

A release before `sandbox_runtime_upgrade_outcomes_outlive_sandbox` runs on
its rebuilt table, since it deletes a sandbox's outcomes itself and never names
`last_seen_at`, but it can't parse an `upgraded` outcome. This release
writes one only when it deletes the row of a sandbox whose upgrade booted,
where the older release would have deleted every record of the operation.
So on that binary, a retry of such an operation over a copy already on its
target is decided afresh, as it was before this release: it overwrites the
`upgraded` outcome with `already_on_target`, and a later eviction on that
binary deletes the rewritten outcome with the sandbox's row, so rolling
forward again restores compatibility without reconstructing the lost
`upgraded` completion. Anywhere else that binary
reads the operation's report (`GetRuntimeUpgrade`, including for a named
attempt's recorded result, the stale-copy check, the
fence's check of a copy off the target, and the already-on-target
activation) it answers `INTERNAL`, which refuses rather than acts; a caller
waits on either. That binary has no pruner cursor on
`sandbox_runtime_upgrade_outcomes`, so an outcome whose sandbox row was already
deleted before rollback stays until that sandbox is staged and deleted again or
the node rolls forward; however, whenever the older binary deletes a sandbox
row — whether resident at rollback or restaged after it — its
`delete_sandbox_child_rows` deletes that sandbox's outcomes without refreshing
`last_seen_at` on `sandbox_runtime_upgrade_attempt_outcomes` or
`sandbox_runtime_upgrade_abandoned`, so an attempt outcome or abandonment older
than seven days can be pruned right after the row deletion, leaving delayed
retries unprotected for the seven-day window from deletion. To keep delayed
retries away from the rolled-back binary throughout that window — including for
sandbox deletions the older binary performs after rollback — turn
`SPACE_RUNTIME_UPGRADE_AT_ACTIVATION_ENABLED` off, stop direct `UpgradeRuntime`
calls (and `Wake` calls carrying `runtime_upgrade`), confirm the node's kubelet
has retired every upgrade pod with no `Create` or Direct `Wake` carrying
`runtime_upgrade` still in flight (see "Waiting on an attempt" above) before
rolling back, and keep upgrades off on the node
through the seven-day retention window after the older binary's last sandbox
deletion; rolling forward doesn't shorten that window, since it doesn't restore
outcomes the older binary already pruned. It doesn't know `detached_at` either, so an
outcome it rewrites for a copy staged since keeps the mark; after rolling
forward, the stale-copy check no longer defers to that operation's outcome,
and the other checks before an eviction (the fence, an unretired upgrade and
the backup proof) still apply. With
`SPACE_RUNTIME_UPGRADE_AT_ACTIVATION_ENABLED` off, its default, no control-plane
path runs an upgrade, though root, a local operator or node-api can still call
`UpgradeRuntime` directly. Once any upgrade on a node reaches `verified` or
`retired`, claims an `already_on_target` activation
(`activation_claimed_at IS NOT NULL`), or records an `upgraded` outcome when
its sandbox row is deleted — whether from the activation switch or a direct
`UpgradeRuntime` call — this release becomes the floor for an image-only
rollback, since the down migration's guard doesn't run on an image-only
rollback: rolled back past this release while such state exists, an older
binary deletes a live `verified` or `retired` upgrade or a claimed
`already_on_target` outcome with the sandbox's row and doesn't replay a
detached `upgraded` or claimed `already_on_target` outcome before `stage_from`,
so a delayed retry can restage, boot or start the sandbox again. Before an
image-only rollback past this release, stop upgrades and retire upgrade pods as
above and drain sandbox deletions on the node first so no upgrade advances or
claims an activation after the read, then check that both counts are zero (the
migration's down refuses while `outcome = 'upgraded'` is nonzero):

```sql
SELECT
  (SELECT COUNT(*) FROM sandbox_runtime_upgrade_outcomes
    WHERE outcome = 'upgraded' OR activation_claimed_at IS NOT NULL)
    AS replay_protected_outcomes,
  (SELECT COUNT(*) FROM sandbox_runtime_upgrades
    WHERE phase IN ('verified', 'retired'))
    AS live_upgraded_rows;
```

The attempt id columns are nullable, and every row written before them reads
as naming no attempt, which proves nothing to the control plane. The attempt id migration's down migration refuses while a
`refused` outcome is recorded, since an older release can't read one. The
attempt-outcomes migration's down migration refuses while any attempt's
outcome is recorded, since an older release reads only the operation's latest
outcome: it would let a delayed retry of an earlier attempt fence the sandbox
again, and a refused attempt's retry activate it. The attempt-identity
migration's down migration is narrower: it refuses only while a final attempt
outcome, one that records what its operation asked for, is recorded. Dropping
those columns makes every such outcome final for no attempt, so a retry of an
attempt its caller already gave up would run again. An outcome without them,
which a build from before the columns writes, doesn't block it. The abandoned
migration's down migration refuses while an abandoned operation is recorded,
since an older release would let a late call for it change a disk the control
plane has already captured. Idle retention
(`SPACE_SBXMGR_RUNTIME_UPGRADE_RETENTION_SECS`, 7 days by default) prunes
abandoned operations and attempt outcomes once they've gone unused past that
window with no local sandbox or operation state; rows whose sandbox remains on
the node aren't pruned, so long-lived sandboxes keep accumulating rows and
blocking those downs until the sandbox leaves the node or an operator deletes
them. The retention migration's down migration drops `last_seen_at` from both
tables without deleting rows, and re-applying `up` stamps a fresh `last_seen_at`
across surviving rows. Hits during an image-only rollback to a pre-retention
build on rows that already carry a non-`NULL` `last_seen_at` don't advance
`last_seen_at`, so rolling forward again measures their idle age from before the
rollback.

Before running a rollback build on a node that may have abandoned an
operation, stop every caller of `AbandonRuntimeUpgrade`, and confirm that no
`UpgradeRuntime`, and no Wake carrying `runtime_upgrade`, for an abandoned
operation can still reach the node: the rolled-back sandbox-manager never
reads `sandbox_runtime_upgrade_abandoned`, so such a call would stage, fence
and boot as if nothing were abandoned. A late `UpgradeRuntime` lives no
longer than the container create request it runs in. A Wake carrying the
upgrade comes from its own caller, so block or drain that caller's Wakes for
the operation too; a Wake without `runtime_upgrade` needs no block, since
abandonment never bars one. Keep the `sandbox_runtime_upgrade_abandoned` rows
through the rollback, and record a reviewed recovery plan before deleting any;
the down migration needs them gone, and nothing in this release enforces any
of this for you.

No caller in this repository invokes `AbandonRuntimeUpgrade` yet, so until
one does, no node records an abandoned operation, and rolling this release
back leaves nothing abandoned to honor. The release that adds a caller makes
this one its rollback floor: a node that ran it rolls back only to a release
that checks `sandbox_runtime_upgrade_abandoned`, as this one does, and the
abandoned migration's down migration refuses while any row is recorded.

A sandbox-manager that predates these fields returns no `attempt_id`,
`refused_attempt_id` or `abandoned`, and ignores a request's `attempt_id`,
answering the latest outcome. One that predates `AbandonRuntimeUpgrade`, or
sits behind a node-api that does, answers it `UNIMPLEMENTED`. A caller has to
treat a report that doesn't name its attempt, and an abandon that isn't OK,
as an outcome it can't confirm, so deploy sandbox-manager and node-api before
any control plane that relies on them. That's the sandbox-manager-first step of
the rollout order in "Booting an upgrade in its pod"; abandonment adds only that
its caller goes last, after node-api, and it has no switch of its own.

This release's control plane settles a rollback only on a report whose
`attempt_id` names its pod, so against a sandbox-manager that predates the
attempt id it never settles one: the wait runs to its deadline and keeps the
pod and its claim, as for any outcome it can't confirm. The same holds for a
refused create against a sandbox-manager that predates `refused_attempt_id`.

For a stopped sandbox's upgrade, a node whose sandbox-manager or node-api
predates `AbandonRuntimeUpgrade` keeps the owed backup and the drain's
stopped evacuation answering retryably for a sandbox an unfinished
stay-stopped upgrade left there, until the node rolls.

### Upgrading at resume and start

On Kubernetes, the control plane can decide a runtime upgrade when a stopped
sandbox starts or a suspended one resumes, before it dispatches the activation.
`SPACE_RUNTIME_UPGRADE_AT_ACTIVATION_ENABLED` turns it on; it's off by default,
and off, every start and restore proceeds as recorded. The decision lives in
`crates/l40_api/substrate/core/src/runtime_upgrade.rs`, and the
Kubernetes substrate runs it from its stopped-start path and from every
restore into the started lifecycle: user resumes, connect-time wakes and
started recovery. A drain's evacuation restore keeps the sandbox's
environment. Direct doesn't decide upgrades. Edges come only from
`runtime_environments`, which node publications populate (see "Recording
environment observations"), so until nodes on a build that publishes
observations have reported, every move off an environment that may not execute
is stranded.

1. **Evidence.** A resume reads the producer of the checkpoint it would load,
   which the restore plan already chose: the full `snapshots` row at the
   plan's storage URI, or, for a restore from the node's local copy, the
   snapshot of the sandbox's current local artifact. A start reads the
   execution the sandbox last published, from `sandbox_observed_states`; a
   publish that carried no execution is no evidence, and so is a same-node
   local restore with no `current_local_artifact_id` (a remote-storage restore
   still attributes from its `snapshots` row; node-side `UpgradeRuntime` still
   requires `local_artifact_id`, whereas control-plane restore-time memory drop
   requires a durable `current_local_artifact_id` pin). A record that names its environment is that
   environment. An unbound one is attributed as narrowly as the control
   plane can approach node-manager, which applies an environment's
   eligibility to unbound work only when the work matches that environment's
   definition exactly, boot-component digests included, and runs other
   unbound work as a historical contract while the cluster permits legacy
   unbound work. The catalog has no digests, so an unbound record counts only
   when its runtime, version, kernel and state format all match exactly one
   unretired row of `runtime_environments`; one that matches here but not on
   the node is refused there before the fence, for want of a certified
   edge. Runtime names compare by their `RuntimeKind` identifier: the node
   publishes the legacy `runtime` column of `sandbox_observed_states` and
   `snapshots` under the kind's alias (`fc`), and execution metadata and the
   catalog use the identifier (`firecracker`), so both sides are read into
   the identifier first. A record from before execution
   metadata counts as E0 (Firecracker 1.15.1 with format 9.0.0, the
   `INITIAL_FIRECRACKER_*` identity) only when the cluster disables legacy
   unbound work, and a kernel it names must match. A bound record on an
   `allowed` environment needs no catalog. When any environment has
   `memory_retired = true`, an unattributed restore is refused with 412 before
   pod creation; that refusal persists until the checkpoint can be attributed or
   no environment has retired memory (`PUT /admin/api/v1/runtime-environments/{env}/memory`
   `unretire` clears `memory_retired` while `deprecated`). Otherwise unattributed work
   activates as recorded, and the node's execution policy decides.
2. **Decision.** Every Kubernetes restore refreshes the runtime policy cache
   from Postgres after claiming its restore lease, reading unlocked first so
   unconfigured or bound-`allowed` checkpoints stay off the singleton policy
   lock and re-reading under `FOR KEY SHARE` on `runtime_environment_policy`
   when a `deprecated` or `memory_retired` environment can apply. With no cluster default, or on the default or an `allowed`
   environment, nothing moves. A suspended sandbox on a `deprecated` environment
   whose memory isn't retired restores where it is. When `memory_retired = true`
   (`deprecated` or `blocked`), `Restore` always evaluates the plan (even with
   `SPACE_RUNTIME_UPGRADE_AT_ACTIVATION_ENABLED` off), picking
   `DropMemoryAndColdBoot` (`drop_memory_and_cold_boot`, `cause = "memory_retired"`)
   with a certified upgrade edge or stranding with 412: on a restore holding a
   user restore lease, after waiting for any active offline campaign seal to
   clear before claiming the lease and before pod creation, the API or cluster
   controller projects a disk artifact in a detached 600 s task, re-checks
   `memory_retired` and the certified upgrade edge to the live default at
   commit, and re-pins under the restore lease, parking `suspended` with 503
   until disk-only cold boot lands (or 412 if structurally ineligible).
   Tokenless Kubernetes drain evacuation doesn't join the seal wait: a campaign
   seal requires a null evacuation marker, so a drain claim on such a row
   returns `EvacuationClaimLost` (409, treated as a deferral) both while sealed
   and after unsealing; a marked evacuation defers with 503 if a seal is active
   and refuses with 412 before disk copy starts once unsealed. Otherwise the target is
   the default, along the edges `runtime_environments` records for the
   sandbox's environment:
   - a resume with a memory edge restores as usual, and the node's
     restore-consumer selection loads the checkpoint under the default. On
     Kubernetes, while the environment placement gate is `shadow` or `on`,
     it's refused instead (see the gate's gaps); this decision only runs
     while resume-time runtime upgrades are on;
   - an upgrade edge runs the runtime upgrade above instead, for a stopped
     sandbox, or for a suspended one whose environment an operator blocked;
     memory is discarded only under that block;
   - a stopped sandbox on a `deprecated` environment with no edge starts
     where it is, since that environment still executes. So does a user's
     start of one with an edge on Kubernetes while the environment placement
     gate is `on`, when the node holding its disk doesn't publish the
     default: the start is pinned to that node, which couldn't take the
     upgrade's pod;
   - anything else is stranded: the activation is refused with
     `FailedPrecondition` (412) naming both environments, and the restore
     claim is released, so the sandbox resumes once an operator allows its
     environment or certifies an edge.

   An environment with no state counts as not executing once the cluster has a
   default, as it does on nodes, but it isn't an operator's consent to lose
   memory: setting the first default leaves every other environment without a
   state. A suspended sandbox there with no memory edge is stranded, which
   allowing the environment undoes. The policy is read through a 5-second
   cache, and a resume that would discard memory decides again on the
   uncached policy first.
3. **Dispatch.** The activation's pod boots the upgrade ("Booting an upgrade
   in its pod" above): a restore pod with the `runtime-upgrade` checkpoint and
   target state `started`, placed as the start or resume would be. Its
   annotations name the target, an operation id derived from the sandbox, the
   move, its cause and the checkpoint or execution being moved (so every
   retry names the same upgrade under the same authorization), the
   authorization and, for a resume, the local artifact of the checkpoint the
   decision read. The authorization is the environment's state,
   `runtime-environment-<blocked|unlisted|deprecated>:<environment>`, and it
   accepts memory loss only for a suspended sandbox whose environment is
   `blocked`. A restore pod placed away from the node holding the checkpoint
   carries its storage URI, from which the node stages it first; a re-drive
   of an unschedulable source-pinned pod carries the same upgrade. Only a
   start or resume pod can carry one: a pod of any other kind is built
   without it, and the wait below refuses a pod that doesn't carry the
   operation. A start of a still-`stopped` sandbox that finds an earlier
   start's pod carrying an upgrade it didn't decide (the policy or the
   sandbox's record changed in between) replaces that pod rather than
   booting under its target; a start that decided the same upgrade reuses
   it, and one deciding after the node published the sandbox under the
   target decides afresh and replaces the pod if its decision differs. Once the sandbox has left `stopped`, its upgraded pod is its running
   pod, and a materialization that renders no upgrade, such as an access,
   keeps it. A `restoring` sandbox's pod carrying an upgrade is kept whatever
   a later resume renders, since that upgrade may have retired the checkpoint
   the resume read. The resume settles on the upgrade that pod carries
   instead: a rollback or refusal the node recorded for the pod (or, once the
   resume owns the attempt, a call that never began) deletes it,
   clearing the way for a retry that isn't refused, and an outcome on the
   target goes on to the Wake. That includes a pod an earlier activation created
   and failed to record, which it keeps since the pod's shim may be booting
   the upgrade: with the execution still `creating` and no pod recorded, the
   pod at its name counts, confirmed from the API first, while its annotations
   name the execution's generation, even if it has started deleting. The node
   doesn't read the control plane's policy, so kubelet's retries of that pod
   can boot the upgrade even after a later decision strands the sandbox, and
   deletion doesn't prove its shim's create returned. The resume settles the
   kept pod's upgrade before anything its own decision renders, unless the
   decision renders that same operation, and whether it refused, renders no
   upgrade or renders another. That upgrade only settles the kept pod: the
   pod is kept whatever its phase, failed or being deleted included, it isn't
   re-driven, and no new pod is placed for the upgrade, since the node takes
   a new pod as a new attempt the decision didn't authorize, and a plain
   replacement could restore from a checkpoint the upgrade retired. A resume
   that finds the kept pod gone answers retryably and keeps the restore
   `restoring`, since that pod may have booted the upgrade.
4. **Outcome.** Before the activation's Wake, the control plane reads the
   operation from the pod's node with `GetRuntimeUpgrade`, through that node's
   node-api, by node name, since a pod whose create failed has no address.
   The read names the pod's attempt (`GetRuntimeUpgradeRequest.attempt_id`,
   the UID the shim names its attempt by: the pod at the name or, once it's
   gone, the one the wait knew), so a node from this release answers that
   attempt's own rollback or refusal, and absent in place of another
   attempt's, carrying a refused create it kept for the pod after the
   sandbox's row went; a node that predates the field answers the operation's
   latest outcome, and the wait still settles only on a report naming its
   pod. The report is the upgrade's outcome on the node, not the
   pod's, so it's read with the pod's status. That rule is for a rollback
   or refusal: an upgraded or already-on-target report settles on the pod's
   own state, whichever attempt it names. Upgraded or already on the target continues to
   the Wake once the pod's container runs; the Wake carries no upgrade and
   only acknowledges the route the pod's execution runs under. Upgraded or
   already on the target once the pod's container has terminated (or started
   in a failed pod), or once the pod's node has abandoned the operation, means
   no create of the pod can still start the sandbox without leaving its
   container running, which refuses the activation with a retryable 503 before
   any Wake; a gone pod or a failed pod whose container never started or
   terminated doesn't prove its create returned, so without a recorded refusal
   naming it or an abandonment on its node, it waits like one in progress and
   keeps the attempt. A resume isn't put
   back to `suspended` then: the node booted the sandbox on the target and
   retired the checkpoint the resume read, which may exist nowhere else. The
   restore stays `restoring` on its node, the node stops the sandbox once the
   pod's runtime has ended, keeping its disk, and its publication of the
   sandbox `stopped` converges the row to `stopped` there. A rollback, or a
   refusal before anything was fenced, that names this pod's UID refuses it
   the same way and leaves the sandbox on its old environment, whatever the
   pod's containers show: the pod stays pending in its create, and the node
   answers kubelet's retries of it with the same outcome. The node keeps
   that outcome for the pod even after a later pod's attempt replaces it in
   the report, so a delayed retry from the earlier pod never fences again.
   It records only a refusal a retry can't change (`FAILED_PRECONDITION` or
   `INVALID_ARGUMENT`); a transient one (the sandbox isn't stopped or
   suspended yet, cleanup owns it, another operation fences it, a
   node-manager or staging failure) stays unrecorded,
   so kubelet's retry from the same pod tries again, and the report, still
   the earlier pod's or absent, never settles this pod: the wait runs to its
   deadline and keeps the pod. A recorded refusal answers
   `FailedPrecondition` (412) rather than 503, as a stranded sandbox does: a
   retry decides the same operation from the same inputs, and the node
   refuses it until what it checked changes. The activation
   deletes that pod under its UID and gives up its attempt, so its retry
   places a new pod. A retry after a rollback boots the upgrade again: the
   operation id is derived from the same inputs on every retry, but the node
   takes a new pod's request as a new attempt, which may succeed. Until that
   pod's shim reaches the node, the node still reports the earlier pod's
   rollback, which never settles the retry. Nor does a rollback that names
   no pod, from a sandbox-manager that predates the pod UID: the wait fails
   closed. A rollback or refusal naming another pod, or none, on an operation
   the node has since abandoned settles as not started, when the report
   comes from the node the pod is bound to or, for a pod that's gone, the
   node a look saw it bound to: the node refuses every later call for it
   before it records anything, and abandons the operation for itself only.
   An operation the node never recorded and has since abandoned settles as
   not started on the same terms, whatever the pod shows. Apart from that, a rollback or refusal settles only for
   the pod it names, as follows. With no pod there at all, a rollback or refusal settles only when
   it names the pod the wait last saw, or the one the execution recorded, so
   a pod force-deleted mid-create never settles on an earlier pod's outcome. An operation the node never recorded
   settles only once the pod's container has terminated (confirmed by an uncached read on an owned `restoring` wait): the shim's call
   has returned by then. A pod phase marked failed (an eviction of a pending
   pod, say) proves no such thing, so it waits. A pod that's gone proves no such thing, since it can be
   deleted while its create's call is still on its way to the node, so unless an owned `restoring` wait already confirmed that same pod UID's terminated container uncached before deleting it, that
   case waits like one in progress, and so does a pod that's gone with no
   node recorded for it, unless the pod never existed. A rollback or refusal (and, for an owned `restoring` wait, a call that never began)
   settles only once the wait deletes its pod under its UID, or, when that
   delete fails or doesn't answer, once an uncached read shows that same pod
   still at the name and not being deleted, which leaves it for the retry's
   wait to delete: a
   delete that finds another pod at the name, or no pod, means the read was
   of a pod the API has replaced or no longer has, so the wait reads again. On every look
   the wait reads the execution that owns the pod's name: a pod being
   deleted, or one that isn't the pod the execution recorded (an earlier
   attempt's pod a cache still holds under the same name and operation),
   settles nothing, and the execution's recorded pod outranks the one the
   wait saw. A gone pod with no execution left owning its name settles
   nothing either. An activation that joined another attempt's claim can't
   see that attempt's create, so no pod at the name settles nothing for it
   while the execution records no pod. Once the joiner's wait has seen the
   pod the execution records and an uncached read finds no pod, the pod is
   gone: the owner creates a pod only after a materialization clears the
   recorded pod, so nothing runs for the upgrade there, and the joiner
   settles as for a gone pod. A recorded pod the joiner never saw settles
   nothing: an attempt that settled deletes its pod and gives itself up with
   the pod's UID still recorded, the next attempt claims the execution with
   that record standing until its own materialization clears it, and the
   node keeps reporting the earlier pod's outcome until the new pod's shim
   reaches it. A rollback or refusal that
   settles a restore's upgrade gives up the restore's attempt only after the
   cleanup. A restore that claimed the sandbox from `suspended` reverts it
   first, since that revert retires the restore's execution only while it
   still carries the attempt; one that took over a `restoring` sandbox leaves
   it `restoring`. An
   operation still in progress, a pod whose create hasn't returned, a report
   that doesn't name the pod, or a node that can't be read runs out the
   activation's readiness budget and answers its retryable timeout. Each look
   at the outcome (a read of the pod, from the cache or, on a miss, uncached,
   again uncached when the cached pod isn't the one the execution records,
   and for a joiner uncached until the wait has seen the pod's UID there,
   then from the cache while it holds that UID, so a cache still holding an
   earlier attempt's pod never passes for its owner's; a Postgres read of its
   execution; then the
   `GetRuntimeUpgrade` read, including any dial it needs) gets the time left
   to that budget's deadline, at least one second, so an API server,
   database or node that never answers holds each look at most a second past
   it. The delete of a settled pod gets the later of that deadline and one
   second from its start, and a read confirming the pod after a delete that
   fails or doesn't answer gets one second more. A restore gives its attempt
   up after the activation's outer budget. A pod's materialization that fails after it
   created, or kept, a pod carrying the operation (recording the pod's node,
   say) is treated the same way, since the pod's shim may be running the
   upgrade: a restore keeps the sandbox `restoring` and its pod rather than
   reverting to `suspended`, and a start keeps its attempt's claim until the
   lease ends. A retry names the same operation, which the node
   refuses for a new pod once anything has started the sandbox since, until
   the node publishes the sandbox under the target and the decision no longer
   moves it; an already-on-target operation whose start was refused before
   its activation claimed the sandbox may start it on a retry. The same holds
   for a resume whose upgraded pod died before its restore completed: every
   resume derives the same operation id from the checkpoint's metadata, and
   the node refuses the replacement pod.
   A suspended sandbox's checkpoint on the node is booted only if it's the
   one the upgrade was decided from: the pod names that checkpoint's local
   artifact, and the row must pin it, as it does on the checkpoint's source
   node and after staging, so the check holds across retries. An upgrade of a
   suspended sandbox that names no checkpoint is refused. A stale copy, a
   suspended row pinning another checkpoint, is refused with
   `FailedPrecondition` on the Wake, which carries only a Direct sandbox's
   upgrade, and left alone. For a Kubernetes sandbox's `UpgradeRuntime` with
   `stage_from`, it's replaced: if the pinned artifact is proven backed up, by
   its local backup marker or the cluster's exact-artifact readiness check as
   eviction proves it, sandbox-manager evicts the copy through the eviction
   executor, stages the named checkpoint in its place and upgrades that.
   An unproven copy may be the only one of something, so it's refused with
   `FailedPrecondition` before any node work, as is an unpinned one, one the
   named checkpoint wasn't captured after (the decision is stale, and staging
   it would roll the sandbox back). Which checkpoint is
   newer isn't read from the checkpoint ids, whose order depends on the clocks
   of the nodes that minted them, nor from which backup registered last, since
   a re-upload registers an old checkpoint again. A backup registration
   records the generation of the execution that captured the bytes
   (`snapshots.generation`) when the node has evidence it's the capture's
   own: the running execution just took the capture, the record the
   capturing teardown published with it names it, or an earlier upload of
   the same bytes recorded it so
   (`BeginArtifactBackupRequest.execution_generation_names_capture`). While
   the catalog retains a backup of an artifact that records a generation,
   every later backup of that artifact inherits it, whatever its own
   registration says, so a re-upload keeps its capture's place; if no
   generation-bearing backup of that artifact remains, the next backup uses
   its submitted generation or records none. A
   generation the node only infers fences the registration but records
   nothing: one from a teardown still running when it re-uploads an
   unrecorded capture, or one startup recovery recorded. A teardown that
   crashed before publishing leaves the previous capture in the canonical
   directory, and recovery adopts it under the active teardown's generation,
   so its record fences without ordering, as do records written before the
   two were told apart. Recovery keeps a record the capturing teardown wrote
   for the same capture and generation before the node went down. After proving the copy's backup ready the
   node asks cluster-api whether the named checkpoint's ready backup was
   captured by a later execution than the copy's (`BackupReadinessQuery`'s
   `captured_after`). Only a yes replaces the copy. A backup that records no
   capture generation answers no, as do backups registered before
   generations were recorded: those copies are refused, as every copy pinning
   another checkpoint was before replacement existed. A Direct sandbox's
   captures run under no execution generation, so its copy is refused that
   way without the cluster being asked. The eviction's claim is taken under
   the sandbox's artifact lock, without waiting for it: a backup being
   admitted holds it off, and one admitted behind it finds the row on its
   way out and backs up nothing. The eviction deletes every local artifact
   of the sandbox, so each other one without a backup stamp, a named
   snapshot say, is first proven backed through the cluster and stamped, and
   the copy stays while any isn't; the claim re-checks that none is left
   unstamped. A request whose
   stage would be refused for its form or its route identity, whose
   generation the row already retained, or whose authorization doesn't
   accept memory loss, deletes nothing; the upgrade's
   edge check reads the staged checkpoint, so it runs after the stage. A
   row that rolled back an activation keeps that activation's claim open, and
   the claim is how each later attempt of it is asked whether its execution
   was retired; removing the row closes it, and a retry after that would go
   unasked. So a request retrying that activation deletes nothing, and the
   copy is refused as it was before replacement existed, until a new
   activation replaces it. A copy
   another upgrade still fences or owes a retirement is left to that upgrade
   with a retryable 503, one with an artifact upload pending, running or cancelling is
   refused as retryable until the upload settles (when that upload is the
   pin's own backup, the pin isn't proven yet, and it's refused as unproven
   until the backup lands), and a sandbox the
   operation already ran on (it upgraded, rolled back or found the target)
   is left to that record; an operation only refused before it fenced
   anything never touched the copy, so a later attempt's eviction goes ahead,
   and the refused attempt's own retries are still answered with its
   refusal, which the eviction's delete of the row keeps.
   The check reads the operation's latest outcome, which a later attempt's
   refusal can replace, so after one an earlier rollback doesn't hold the
   copy back. Once the
   copy is gone the sandbox is absent, so a retry stages it as it would any
   absent sandbox; the eviction's claim re-asserts the row's activation
   generations rather than its `updated_at`, which is kept in whole seconds;
   a cleanup that fails after the eviction's claim leaves the
   row's cleanup failed, with its delete intent kept, until the cleanup
   machinery finishes it.

   With `SPACE_SBXMGR_STAGED_CHECKPOINT_DISK` on, before reading the disk the
   upgrade finishes the parts of a staged checkpoint a restore would finish at
   launch, since it boots the disk cold instead
   (`service/runtime_upgrade/staged_disk.rs`), under the same artifact lock it
   fences under. It first checks what it can refuse without touching the node:
   a suspended sandbox already on its target, an operation that already found
   its target, an uncertified edge from the checkpoint's producer, and an
   authorization that doesn't accept memory loss, and then a cleanup that owns
   the sandbox, which the fence refuses again in its own transaction. It then
   requires the row's
   pin to name the checkpoint, as an encrypted full suspend checkpoint of this
   sandbox written over the template the row names, even when `metadata.json`
   and the instance COW are both there already. Node-manager does the writes
   as root through one idempotent call, `MaterializeStagedCheckpointDisk`,
   since a launched instance belongs to the VM owner. It creates the
   `instance/` subvolume when absent and always copies the checkpoint's
   non-empty `cow.luks` over whatever the instance holds, as a restore does,
   refusing an empty one, so the disk the upgrade preserves is the pinned
   checkpoint's. It keeps a `metadata.json` already there and otherwise writes
   the one sandbox-manager built from the checkpoint's producer, with the same
   writer `PrepareSandbox` uses. Before it writes anything it checks that the
   staged `snapshot.json` names the sandbox, the pinned artifact and the
   template, and it answers with that checkpoint and which parts it wrote and
   which it kept; sandbox-manager requires the answer to name the pinned
   checkpoint and the COW to be written, so every attempt, from the pod's `UpgradeRuntime` or a Direct Wake,
   finishes whatever an earlier one left missing. The cold start clones the
   rootfs origin from the template.

   Sandbox-manager asks node-manager's `GetCloneCapabilities` for
   `staged_checkpoint_disk` on every call and refuses with
   `FailedPrecondition` before fencing when it's absent, so a new
   sandbox-manager next to an older node-manager changes nothing on the node.
   Roll node-manager out first, then turn the switch on. To roll back, turn
   the switch off, let the upgrades it started finish, and only then downgrade
   node-manager. With the switch off, an upgrade of an encrypted copy without
   its `rootfs.ext4` is refused before it fences, as it was before the switch
   existed, so a copy an earlier upgrade finished starts no new upgrade.

   A cold start of an encrypted sandbox whose instance has no `cow.luks` while
   its checkpoint has one is refused with `FailedPrecondition` whether the
   switch is on or off: node-manager would format a fresh COW and boot the
   guest without its writes. With the switch on, a cold start of a suspended
   encrypted sandbox, as the upgrade boots it, hands node-manager the COW of
   the checkpoint the row pins to lay over whatever the instance holds, as a
   restore does, since a suspended sandbox's checkpoint is its disk; any other
   checkpoint, or a row that pins none, is refused. So is a pinned checkpoint
   whose `cow.luks` isn't a non-empty regular file with one link, with
   `FailedPrecondition` before node-manager is asked, since node-manager
   replaces the instance's COW with the one it's handed. Node-manager also
   refuses to lay an empty COW, for a restore too, and keeps the instance's.
   Off, the instance's own COW is opened as before.

**A start whose decided upgrade didn't take effect never reports it as
done: the sandbox runs on its old environment and the upgrade stays visibly
not done.** A start's success says the sandbox runs, not that it moved.
Nothing the control plane records for a start names the target as reached:
not the start's operation, and not the plain pod and execution of a start
that fell back. The upgrade's record is the environment the node publishes
the sandbox under, which `GET /runtime-environments/population` counts and
the next decision reads, together with the node's outcome for the pod
(`GetRuntimeUpgrade`). A campaign reads those, not the start's result. The
node never publishes a fenced sandbox under the target, so a rollback or a
refusal leaves it published on its old environment: the start is refused,
retryably for a rollback and with a 412 for a refusal the node recorded, and
its retry decides the same upgrade again. A start falls back
to a plain start only when its decision changes, say an operator allowed the
old environment meanwhile, and the sandbox then runs and is published there.

While an upgrade holds the sandbox, other activations get the retryable 503
the restore and activation leases already give, and a Wake that meets the
node's fence is retried to its deadline and answers a retryable 503. The
decision is counted by `runtime_upgrade.activation.decision`.

### Upgrading a stopped sandbox without starting it

`SubstrateAdapter::upgrade_stopped_runtime` moves a stopped sandbox to the
cluster default and leaves it stopped, for a caller such as an upgrade
campaign that shouldn't start anything. It takes the start-time decision
above, whatever `SPACE_RUNTIME_UPGRADE_AT_ACTIVATION_ENABLED` says, so it
reads the same evidence and refuses a stranded sandbox with the same 412. Its
operation id is its own, not the one a start of the sandbox would name: a node
refuses an operation id reused for another target state, so a start after a
stopped upgrade rolled back runs its own upgrade instead of being refused.
Nothing in SPACE calls it yet. A test cluster can trigger it through
`POST /debug/sandbox/{sandbox_id}/upgrade-stopped-runtime` on the admin
surface, which exists only while the `SPACE_ADMIN_RUNTIME_UPGRADE_TEST_HOOK_ENABLED`
test hook is on. Like every test hook it's read only by binaries built with the
`test-hooks` feature, as the Kind images are, so release images never mount the
route. Direct returns `Unsupported`
(its gap table has the row).

On Kubernetes
(`crates/l40_api/substrate/kubernetes/src/adapter/stopped_runtime_upgrade.rs`):

1. **Claim.** An activation attempt targeting `stopped` on the sandbox's
   execution. Only a drain's re-placement of an evacuated stopped sandbox
   claims that target too, and it claims it on a `restoring` row.
   Activation-completion receipts project only a `created`, `started` or
   `paused` target, so the claim never moves the row, and a user start meets
   it like any activation's claim. An activation-rollback receipt for the
   claim's attempt, which the node publishes when the upgrade's boot fails,
   retires the execution but leaves the sandbox placed on its node, as the
   upgrade's own retire does. A sandbox on encrypted volumes is refused with
   `FailedPrecondition` (412) before anything is claimed: its stopped disk
   has no artifact the platform can use, so the backup the upgrade owes
   could never be a real one. A sandbox that isn't `stopped` is refused
   with `Conflict` (409), except one a drain's re-placement holds
   `restoring` while it moves the disk, which answers a retryable 503, as
   does one a drain's stopped evacuation has claimed (see below). Once
   the decision chooses an upgrade, a stopped sandbox whose disk is on no
   node (only in object storage) is refused with `FailedPrecondition` (412)
   before anything is placed, and so is one whose disk node isn't a
   registered node or is outside the sandbox node selector, since no retry
   changes either. The disk node also has to be the disk pin: the node
   `active_node_id` names, mapped through `node_k8s`, with no other
   re-placement target chosen. A disk node named only by the newest
   execution that ran on one, a placement node with no Kubernetes
   registration, or a re-placement's chosen target is refused with 412,
   since an attempt that ends before persisting its pod can be backed up
   only on the pinned node. A disk node that can't take work now (not Ready, cordoned,
   placement-blocked, or with no free network slot) answers a retryable 503,
   and so does a Node or pod reflector that hasn't synced. A retry that will
   reuse the pod an earlier attempt left on the node, one carrying the
   recorded operation, needs no new network slot, so that pod's own isn't
   counted against the node.
2. **Record** the upgrade (operation, target and authorization) on the
   claimed execution in `sandbox_k8s_executions`, in the claim's own
   transaction, before any pod is created and while the row is still
   `stopped`, so a retry repeats exactly that upgrade, and an attempt that
   ends right after its claim never leaves a `stopped` claim without its
   record. An execution that replaces it while its pod is placed, because
   the pod it found had failed, was deleting or didn't carry the operation,
   records the same upgrade in its own claim's transaction. The record is
   what marks the claim as the upgrade's: any other activation that claims
   the execution clears it, and a drain's re-placement doesn't join an
   attempt that carries one.
3. **Place** the sandbox's pod on the node checked above, pinned by
   `spec.nodeName`, never resolved again or re-driven to another node: no
   other node holds the disk. The pod carries the
   `runtime-upgrade` checkpoint and target state `stopped`. Its shim boots the
   disk under the target and stops it again, then runs a placeholder task
   with no microVM; or the node rolls back to the old environment and the
   create fails. A pod already at the execution's name that doesn't carry
   the operation, such as one a crashed start left, is replaced under a new
   generation, as for any activation whose pod renders an upgrade.
4. **Wait** for the node's `GetRuntimeUpgrade` to settle, as in "Outcome"
   above, and, for an upgrade that reached the target, until the node has
   published the sandbox stopped under it. The
   pod is a placeholder, so the publication, not the pod's status, says the
   sandbox ended at rest; a node that finds the sandbox on the target but
   running refuses the pod's create and never publishes it stopped. Each read
   of the publication gets the time left to the wait's deadline, at least
   one second, as a look at the outcome does. The publication wait follows
   the outcome's, each with its own one-second floor, so a look at the
   outcome and then a read of the publication that each hang near the
   deadline can hold the wait about two seconds past it, still inside the
   five seconds the readiness budget keeps past that deadline. That bound is
   the wait's only: the backup enqueue, the pod delete and the database
   writes of the steps below run after the wait, each under its own RPC or
   database bound, so the operation can return later than the caller's
   timeout by their duration.
5. **Back up** the upgraded disk: enqueue the current-instance disk backup
   the stop path enqueues, so the backup that replaces the durable copy is
   of the environment the node published. The enqueue goes to the disk node
   the pod is pinned to, by name, not through the pod: the node settles the
   upgrade inside the shim's pod-sandbox create, before kubelet posts the
   pod's address. It settles once the sandbox's cleanup returns, but
   node-manager's network-slot reset after that cleanup still holds the
   sandbox's host-mutation claim for a moment, and node-manager refuses the
   backup's disk snapshot with `Unavailable` while it does. Sandbox-manager
   passes that code through, and the operation asks again every 250 ms until
   the wait's deadline. A refusal that outlasts the deadline, or any other
   failure, answers a retryable 503 and keeps the execution.
6. **Retire** the execution: delete the pod under its UID and forget its
   tracking, guarded by generation and attempt. An execution that changed in
   between, or a pod delete that fails, keeps the execution, and the
   operation answers a retryable 503. An execution whose pod name doesn't
   parse can't be retired by any retry: it's kept for an operator, and the
   operation answers `Failed`, whether the upgrade reached the target or
   rolled back. The retire leaves the sandbox's placement alone, on every
   outcome: `active_node_id` still names the node holding the disk, as after
   an ordinary stop. Node drain finds a node's stopped sandboxes only through
   that column, so after any stay-stopped upgrade the drain still lists the
   sandbox, waits for it and evacuates its disk.

A rollback, or an operation the node refused before it began, retires the
execution without a backup; the sandbox stays stopped on its old
environment. As for a start, a rollback or refusal settles only when the
node's report names the pod's UID, and the wait deletes that pod. A refusal
the node recorded answers `FailedPrecondition` (412), since the node refuses
the upgrade until what it checked changes; a rollback, and an operation that
never began, answer a retryable 503. Each decision names a fresh operation id,
which its claim records on the execution in the same transaction, before
any pod carries it; a retry that takes the execution over reads the
operation back from there, and a retry after the execution was retired (a
rollback or refusal retires it) is a new decision under a new operation.
Either way the retry places a new pod, which the node takes as a new
attempt, so it boots the upgrade again and may succeed. While retiring a rollback's execution fails, the
operation keeps the execution and its pod, expires the claim's lease and
answers 503, and the retry that takes them over reads the operation from the
node again before it retires. A backup that wasn't enqueued is kept the same
way. Anything else (an outcome not yet settled, a report that doesn't name
the pod, a node that can't be read, a publication that hasn't landed) may
leave the node working, so the operation keeps the pod, the execution and
its claim's lease, and answers a retryable error. Until the lease ends, a
start, a drain's re-placement or a retry is refused rather than taking the
execution mid-upgrade; a retry after it ends re-drives the upgrade.

A retry that finds the execution an earlier attempt left takes it over with
an activation attempt of its own before it reads what was recorded, so
nothing can be recorded between the two; a start that moved the sandbox on
or another attempt that replaced the claim keeps the execution, and the
retry answers a retryable 503. The takeover's claim ends as soon as that
read returns, whatever it found or however it failed: it's expired with the
record kept, or given up when nothing is recorded, so a failed read never
leaves a live claim refusing starts and retries until its lease runs out. It
places the recorded upgrade again, whatever
the policy says now, and reads the same operation, so the node finishes,
replays or rolls back what it may have begun. A pod at the execution's name
that doesn't carry the operation is never read as its outcome. One that
carries it, under an execution still `creating` because the earlier attempt
ended between creating the pod and persisting it, is that attempt's pod: the
retry records its UID, address and node, which places the sandbox on that
node again, as the node's publication needs. With no pod at that name, the
earlier attempt ended before its create was sent, and the retry, which holds
the claim, creates the pod there: claims and takeovers refresh the execution,
so it never ages into a stale create, and waiting for one would leave every
retry with no pod to read. A create the earlier attempt still had in flight
conflicts with it, and the retry reads the pod it left. A claim targeting
`stopped` with nothing recorded is a drain re-placement's, whose pod holds
the sandbox's re-placed copy: while its lease runs, the operation answers a
retryable 503 and leaves it to the drain. Once the lease has ended, the
operation claims the execution as any activation may claim one whose lease
ended, and replaces that pod, which doesn't carry the upgrade.

A user start that comes first, once the claim's lease has ended, never
reuses the placeholder pod such an attempt left: it runs no microVM, and a
Wake through it carries no network namespace to launch one. The start
deletes the pod and replaces the execution with its own, as it replaces any
stale pod. That holds for an attempt that ended between creating its pod
and persisting it, leaving the execution `creating`, once the replica's pod
cache has the pod; the same rule keeps a drain's re-placement from taking
such a placeholder for the re-placed copy, and an upgrade from reading a
crashed start's unpersisted pod as its outcome. The recorded upgrade goes with the replaced execution, so the
sandbox starts under whatever the start's own decision chooses, and a later
upgrade of the stopped sandbox decides afresh. A start that reuses an
execution without a pod clears the recorded upgrade when it claims it. Only a retry of the same
operation reuses the pod. Before any activation other than the upgrade's
retry claims such an execution, a start or a drain's re-placement, it
enqueues the disk backup the upgrade may still owe, through the node holding
the disk; claiming clears the record, the only trace of that debt. The
backup counts as owed whenever the record is there, whether or not the node
has published the upgrade's result: an upgrade whose publication is late or
lost may have changed the disk all the same, and one that never booted costs
a backup of the unchanged disk. The node is the one the execution names, or,
for an attempt that ended before persisting its pod, the node the sandbox's
placement record pins its disk to (`active_node_id`, with no other
re-placement target chosen), and only when that node registered a
Kubernetes node name. Execution history and a re-placement's target never
stand in for it: they could name a node without the upgraded disk, whose
backup would clear the record while the durable copy is still the
pre-upgrade disk. A node that refuses that enqueue with
`Unavailable` is asked again for up to two seconds. While the enqueue fails,
the activation claims nothing. A cause no retry changes answers
`FailedPrecondition` (412) with its reason: neither the execution nor the
placement names a registered node holding the disk, the node holding it is
gone, or sandbox-manager refuses the enqueue as
`NotFound`, `FailedPrecondition` or `InvalidArgument`. A sandbox the node
hasn't stopped yet, such as a kubelet-retried boot of the upgrade pod that's
still running, is no such cause: sandbox-manager answers it `Aborted`, and
like any other failure it answers a retryable 503. That check runs before
the claim, outside the sandbox row's lock, and skips a claim whose lease still runs, so the claim
decides again under the lock: if it would clear a record and the activation
enqueued no backup for that operation (the lease ended in between), it's
refused with a retryable 503 and the record stays; the retry's check
enqueues the backup first.

A create claim that records the upgrade is never retired by the generic
cleanup of a create that fails before its pod exists (a prior-generation pod
sweep that runs out of budget, say): a retry copies the record onto the
generation it mints, so that claim may be the only trace of the debt. It
keeps its record with its lease ended, and the next activation enqueues the
owed backup first. The same holds for the cleanup of a stale pod found after
a create whose answer was lost (one that committed, then read back terminal
or deleting): that execution goes back to `creating` with the deleted pod
forgotten, record kept, and the attempt answers a retryable 503 rather than
read an outcome from a pod it deleted.

Before it touches the upgrade's pod or operation, which a retry of the
upgrade reuses, the operation takes the expired claim over in one fenced
update (same generation and attempt, lease ended) and gives it a live lease
of its own, so a retry, a drain or another activation that comes meanwhile
sees a claim in flight and refuses; every early answer ends that lease again,
so the next attempt retries at once. The upgrade's pod may still be pending
in its create, which kubelet keeps retrying, and a retry that booted the upgrade after the capture would leave
the durable copy older than the disk once the claim clears the record. So
before the enqueue the operation deletes that pod by its UID and answers a
retryable 503 until the API server no longer has it. A pod that's gone
doesn't prove its shim's `UpgradeRuntime` call is: one force-deleted
mid-create can still have the call on its way to the node. So the operation
then asks the disk node to abandon the upgrade's operation
(`AbandonRuntimeUpgrade`, through node-api) and answers a retryable 503
until it has. A node that refuses the request as invalid (it records the
operation for another sandbox, or an id doesn't parse) gets
`FailedPrecondition` (412) instead, since no retry changes that: an
operation recorded for another sandbox stays refused until an operator
repairs the node's record or deletes the sandbox.
Sandbox-manager takes the sandbox's upgrade lock, which an `UpgradeRuntime`
holds for its whole call, waiting up to five seconds (`LOCK_WAIT`) for it:
an upgrade running there finishes first, or the abandon answers
`UNAVAILABLE`. The control plane waits ten seconds for the answer
(`ABANDON_TIMEOUT`), the lock wait and the settle below included. An
answer that doesn't come in time is retryable the same way, though the node
may still finish and record the abandonment, and the operation's next
attempt asks again. A stay-stopped operation that hasn't settled is settled
there first, as a retry of it would be (an interrupted one rolls back, and a
verified boot stops the sandbox and retires what it superseded), since its
pod, whose kubelet retries would do that, may already be gone. A
started-target operation that hasn't settled answers `ABORTED`, since
settling it would start the sandbox. Once nothing is left unsettled
(a settle that fails answers its error and records nothing), sandbox-manager
records the operation abandoned, after which every
call for it, from any pod, is refused with `FAILED_PRECONDITION` before it
stages, fences or boots. `GetRuntimeUpgrade` reports the abandonment
(`abandoned`), and a wait that reads an operation the node never recorded
as abandoned settles it as not started: it never began there and never
will. A rollback or refusal the node recorded for an abandoned operation
settles the pod it names as that outcome, and any other pod's wait as not
started, since a retry's new pod is refused before the node records
anything for it. So a retry of the upgrade whose execution still records an abandoned
operation (the owed backup's enqueue or retire failed after the abandon)
settles and retires the execution instead of running out its deadline. An
abandoned operation stays refused for good, which is why each stay-stopped
decision names a fresh operation (see the retry rule above): the next
decision after an abandonment isn't the abandoned one. Sandbox-manager's own
recovery of an interrupted upgrade boot can't race the capture either: it
rolls the disk back while the upgrade's row still fences the sandbox, and
the backup checks that fence under the artifact lock. Once the backup is
enqueued, the upgrade's execution is retired with the sandbox's placement
kept, fenced on the generation and attempt the check read, so the
activation mints an execution and a pod of its own rather than waiting on
the gone pod as a create still in flight. An execution that changed hands
meanwhile, say to a retry of the upgrade that may boot again after the
capture, is left alone and the activation answers a retryable 503: the
retry names the same operation, so the older capture must not clear its
record.

How long the 412 holds depends on its cause. With no node holding the disk,
a node that's gone, or a sandbox-manager that holds no such sandbox, no
copy of the upgraded disk is reachable, and it holds until the sandbox is
gone: an operator's way out is to delete the sandbox. A sandbox-manager that
refuses the backup for its sandbox's state (failed, quarantined or being
deleted), for missing local files or for missing backup configuration keeps
refusing until an operator repairs that or deletes the sandbox. There's no
override that lets a start proceed without the
backup, since the durable copy may be the pre-upgrade disk and the start
would then run on, and later back up, a disk the copy doesn't describe.

Letting a start proceed from the durable copy when the disk node is gone
for good isn't covered: it would need the stop path to enqueue, and
confirm, a stopped-disk backup first, and an ordinary Kubernetes stop
enqueues no disk backup today. The API's stop sends only the in-VM stop or
kill (`run_stop_or_kill` in
`crates/l40_api/api/src/controllers/sandbox/lifecycle.rs`), and
sandbox-manager's `Stop` stops the runtime without capturing anything
(`crates/l40_api/sbx/mgr/server/src/service/grpc_core.rs`).

The claim also clears the sandbox's control-plane disk pin, in its own
transaction, as a start's boot clears it. The upgrade's boot may rewrite the
disk and a rollback's cleanup drops the node's pin, so a pin captured before
the upgrade (an earlier drain's, say) describes the disk on no outcome, and
nothing projects a stopped sandbox's node pin up: left set, a drain would
refuse the sandbox on every tick and a restart with no known source node
would select pre-upgrade bytes. With no pin, a drain takes the node's own.

A drain's stopped evacuation and the upgrade exclude each other under the
sandbox row's lock. The evacuation opens (sets its `stopped` marker) only
while no upgrade holds a live lease on the execution; it defers that
sandbox, retryably, and moves on to the rest of the node. A caller that
retries the upgrade back to back can hold a live lease on nearly every drain
tick and keep that one sandbox's evacuation deferred, though no other
sandbox's. Once the marker is
set, the upgrade's claim and its retry's takeover both refuse with a
retryable 503, for as long as the marker stays, which is past an `:undrain`
until the sandbox's lifecycle next changes: a later forced drain resumes the
evacuation on the artifact it minted, and the teardown releases the node only
while the node still pins that artifact, which any upgrade boot drops. An
upgrade whose lease ended when the evacuation opened is taken over by it.
Kubelet keeps retrying the upgrade pod's create after the lease ends, each
try a boot of the upgrade, since the node records no transient refusal, so
before it mints its backup the evacuation deletes that pod under its UID and
defers the sandbox until the API server no longer has it, rather than
waiting inside the tick. A pod that's gone doesn't prove its shim's
`UpgradeRuntime` call is, since a pod force-deleted mid-create can still have
the call on its way to the node, so the evacuation also defers until the
disk node has abandoned the operation (`AbandonRuntimeUpgrade`, see the owed
backup above). A node that refuses that abandon as invalid (it records the
operation for another sandbox, or can't parse its ids) is asked once per
controller process for that operation and then held: the sandbox stays
`stopped` and placed on it, so the node is neither drained nor terminated,
and `node_drain.stopped_evacuation` counts it as `upgrade_abandon_refused`.
The controller remembers the refusal in memory, so an operator who repairs the
node's record of the operation releases the node only once the controller
restarts or its leadership moves and the node is asked again; deleting the
sandbox releases it once the delete completes. An evacuation resumed with its backup already
durable runs the same check before its teardown. The teardown then retires
the upgrade's execution with the stop's, although it postdates the stop: the evacuation's
current-instance backup, durable before the teardown runs, is of the disk as
the upgrade left it, and stands in for the backup the upgrade owed
(`node_drain/store.rs`, `kubernetes/stopped_evacuation.rs`).

Before a fresh evacuation checks the node, the drain settles a stay-stopped
upgrade whose lease ended (`settle_expired_stopped_upgrade`), but only for a
row that's still a `stopped` resident of a node it's force-draining: a node
undrained since the listing keeps its upgrade untouched. A boot the
upgrade verified but never stopped leaves the node reporting the sandbox
running, the node check would defer on it on every tick, and the
leftover-upgrade step that settles it would never run. It reserves the
expired claim as the owed backup does, deletes the pod (deferring until it's
gone) and abandons the operation on the node (a refusal holds the node as
above), which stops a verified boot,
then ends the reservation's lease again, leaving the execution for the
evacuation to take over.

The claim, record, retire and re-drive live in the Kubernetes adapter rather
than in shared code above it, which the substrate rules count as debt; this
operation leaves that placement as it is.

When the node's cold boot of the upgrade fails, sandbox-manager's activation
cleanup returns the sandbox to `stopped` and publishes an activation-rollback
receipt for the generation and attempt the pod carries. While the upgrade's
claim still holds that attempt, the receipt retires the execution as
`replaced` and leaves the row `stopped` and placed on its node, unlike a
failed start of a stopped sandbox, which it unplaces: the stay-stopped
upgrade booted the disk where it lay, and the drain finds a stopped sandbox
only through its placement. It doesn't quarantine it. An upgrade that had read its execution
then reads the rollback from `GetRuntimeUpgrade`, deletes the pod at its
execution's name and answers a retryable 503: under the UID it read with the execution,
or, when the execution hadn't recorded one, under the UID of the pod there
that carries the operation. One the receipt beat to that read answers a retryable 503,
and its retry's create sweeps the earlier generation's pod before it places
its own.

The `orphaned_sandboxes`,
transient-lifecycle, `stuck_container_creating_gc` and
`orphaned_restore_pod_gc` loops all leave the claimed execution alone: the
first two never select a `stopped` row, the stuck-pod GC skips restore pods,
and the restore-pod GC keeps a pod at the active generation.

### Runtime upgrade campaigns

A campaign moves one kind of subject, template releases (`templates`) or
sandboxes (`sandboxes` and `sandbox_memory_drops`), off one execution environment and onto another, at a
pace an operator sets. Campaigns live in `runtime_upgrade_campaigns`, with one
row per subject in `runtime_upgrade_items`. The cluster controller's
`runtime_upgrade` loop drives them, and the admin API starts and steers them.
Both read `runtime_upgrade_campaigns.generation`, so the migration that adds it
(`20261118041622_runtime_upgrade_campaigns_generation`) has to be applied to a
cluster before a build with campaigns runs there, and stay applied for as long
as such a build may be rolled back to.

The loop is off unless `SPACE_RUNTIME_UPGRADE_RECONCILER_ENABLED` turns it on
([configuration.md](configuration.md)). Off, it reads and writes no campaign
table. What a kind's subjects are, and how one is upgraded, belong to that
kind's driver. Only template campaigns have one the controller runs
([Template runtime upgrade campaigns](#template-runtime-upgrade-campaigns)), so
the admin API refuses to start a valid sandbox campaign of either kind (409),
and the loop only reports one it finds; a campaign row of a kind from a newer
build is logged and skipped. The `sandboxes` driver is built but not registered
(it moves sandboxes through a node-side upgrade dispatcher that doesn't exist
yet), and `sandbox_memory_drops` has no cluster-controller driver yet.
Each tick the
loop also returns a finished campaign's in-flight items whose leases lapsed to
pending (see abort below), and for every unfinished campaign whose kind has a
driver, it:

1. returns items whose lease lapsed to pending, settles `sandbox_memory_drops`
   items whose `disk` projection already committed as `done` once their five
   leases are spent, or fails other items after five leases;
2. pauses the campaign once its failed items reach its failure budget;
3. asks the driver whether the campaign is held this tick, and whether what
   it finds moves or is stranded;
4. records one page of the driver's subjects on the source as pending items.
   Stranded subjects are recorded too, but not leased;
5. completes a rolling campaign on the tick a whole pass of subjects ends
   with no item pending or in flight, its failures under budget and the
   driver's plan moving (a stranded campaign stays open until its plan
   moves or an operator aborts it), when the
   pass also began with nothing open and leased nothing, so a subject
   skipped mid-pass is found again first. A canary none of whose items is
   done completes the same way. A subject that reaches the source behind the
   pass's cursor is left to a later campaign;
6. leases pending items within the campaign's pacing and hands each to the
   driver on its own task, renewing the lease while the driver works and
   failing the item past `SPACE_RUNTIME_UPGRADE_ITEM_DEADLINE_SECS`.

Steps 2 to 6 run only for a canary or rolling campaign. A paused campaign
gets step 1 alone, so it records no new items while it waits.

Pacing is `max_in_flight_per_cluster`, the wave size. A `sandboxes` item also
counts against `max_in_flight_per_node` on the node that last published its
sandbox, and is leased only while that node is reachable with fresh
environment evidence; until then it stays pending. A `sandboxes` item whose
sandbox no node has published counts against the cluster cap only and is
leased, so the driver can skip it instead of holding the campaign open. Items of
`templates` and `sandbox_memory_drops` campaigns run without calling a node and count against the cluster
cap only. A campaign that starts as a canary leases one item at a
time until one is done, then waits for a resume; one whose items all fail or
are skipped, under the budget, completes instead (step 5).

Every change to a campaign row raises its `generation` by one: an operator's
pause, resume or abort, and the loop's pause at the failure budget or its
completion. A trigger on the table does the raising, on any update that
changes a column other than `generation`, `updated_at` and the user columns.
Item progress doesn't touch the row.

#### Admin API and CLI

The routes are under `/admin/api/v1/runtime-upgrade-campaigns`, for a
managing-organization admin. `space-admin-cli runtime campaign` wraps them
(see the CLI README).

* `POST /runtime-upgrade-campaigns` starts a campaign from a kind, source,
  target, `canary_size` (`1`, the default, or `0` to start rolling; a canary
  is one subject, so nothing else is accepted),
  `max_in_flight_per_cluster`, `max_in_flight_per_node` (default 1),
  `failure_budget`, `include_running` (`sandboxes` campaigns only: also take
  running and paused sandboxes, as the `sandboxes` driver defines it; every
  other kind refuses it) and a
  required `reason`. An invalid request is refused (400) first. A valid one is
  refused (409) for a kind with no driver, and while an unfinished campaign of
  the same kind moves the same source.
* `POST /runtime-upgrade-campaigns/{id}:pause`, `:resume` and `:abort` take
  a required `reason`, which the audit log records, and an optional
  `If-Match` generation. A stale generation answers 412 and changes nothing.
  The phase check comes first: a change the campaign's phase doesn't allow
  answers 409 even when the generation is stale too.
* `GET /runtime-upgrade-campaigns` and `GET /runtime-upgrade-campaigns/{id}`
  report each campaign's phase, generation, items by phase and stranded
  count; a campaign of a kind this build doesn't know is skipped (`GET
  .../{id}` answers 404). For a sandbox campaign (`sandboxes` or
  `sandbox_memory_drops`), `stranded` is its pending items while the
  catalog certifies no upgrade edge from its source to its target, and 0
  once the campaign is finished. It's `null` for template campaigns.

A resume goes to `rolling` once any item is done. A campaign with no done
item goes back to `canary`, whichever phase it started in, since nothing has
shown the upgrade works yet. The failure budget counts every failed item, so
a campaign that paused itself at its budget would pause again on the next
tick. Resume refuses it (409) unless the request sets `retry_failed`, which
returns every failed item to pending with its attempts reset. Each item keeps
its last error until a new outcome replaces it, and the budget then counts
only new failures.

Abort ends a canary, rolling or paused campaign for good: `aborted` is final.
Nothing already upgraded is undone, and nothing leases the campaign's items
again. The source is free for a new campaign at once. Items in flight keep
their leases. A finished campaign's lease can't be renewed, so the worker
holding one drops its upgrade at its next renewal attempt, or at its local
lease deadline (a tenth short of the lease) if the database is out of reach,
before the lease lapses. The loop returns the item to pending once it does. An
upgrade that finishes before that renewal still records its outcome, which is
true of the subject. A lease never takes a subject another campaign holds in flight under a
live lease, so a new campaign for the same source upgrades such a subject
only after the aborted campaign's worker has stopped: one worker upgrades a
subject at a time.

Blocking an environment needs `strand: true` while an unfinished template
campaign moves its releases: a block mid-campaign stops the releases that
don't have a twin on the target yet. The refusal (409) names the campaign and,
when the block would also stop other work, reports it in `at_risk`, since
`strand: true` waives that check too. A block of an environment that already
doesn't execute (blocked, or with no state under a cluster default) stops
nothing new and needs no `strand`, unless another policy write lands while the
block waits for the lock; then both checks run in full.

### Node runtime provisioning

The whole-node `runtime-provisioning` facet reads
`ClusterApi.GetNodeRuntimeDesiredState` on each periodic inbound tick, even with
no installed artifacts or templates. The response optionally carries a
`RuntimeProvisioningRecipe` of immutable compiled environment references. The
recipe contains neither execution permissions/defaults nor arbitrary download URLs,
paths or artifact hashes; the response's separate `execution_policy` field
(see "Cluster desired policy") carries execution policy, which the facet hands
to node-manager, and installation never reads it. The cluster authenticates the registered node by the
existing origin check before answering.

While `SPACE_INTERNAL_API_RUNTIME_PROVISIONING_RECIPE_ENABLED` is on, the cluster
API assigns workers and builders in the provisioning cohort a recipe of the
environments in the `runtime_environments` catalog that aren't retired and that
the node's last complete inventory lists in `known_environment_refs`, read
through the catalog store in
`crates/l30_storage/runtime/environment/catalog/store`. A node that hasn't
reported a known set gets every unretired environment: NULL comes from a build
that predates observations, or from an observation that failed to decode. Each
row is an environment a node build has published as certified, and an operator
retires one by setting `retired_at`. Until a node on a current build publishes,
the catalog is empty, so an enabled cohort receives an empty recipe and
installs nothing. The recipe ignores execution policy: an environment
with no state, or a blocked one, stays installed, so a later policy change finds
it already in place. That's what lets a 0-day on an already-certified
environment be answered with a policy change rather than a download. An empty
catalog assigns an empty recipe. Cluster nodes run no microVMs and get no
recipe.

The recipe setting is separate from
`SPACE_INTERNAL_API_RUNTIME_DESIRED_STATE_ENABLED`, so installing environments
and enforcing the policy are enabled and rolled back independently. node-ctl
installs a recipe on every tick with no gate of its own, so the cohort is what
paces a cluster's first installs and bounds the blast radius of an install-path
bug, a checksum mismatch or an upstream outage. A node is in it when
`SPACE_INTERNAL_API_RUNTIME_PROVISIONING_CANARY_NODES` lists it, by the name it
reports or its node ID, or when a stable hash of its node ID falls below
`SPACE_INTERNAL_API_RUNTIME_PROVISIONING_PERCENT`. Every replica and binary
computes the same hash, so a node keeps its place as the percentage grows. Bring
a cluster on with canary nodes, then a small percentage, then 100. On Kind, the
`runtimeDesiredState` values of the `space-internal-api-local` chart set both
this cohort and the execution policy setting. A node that
leaves the cohort only stops receiving new installs: installs already submitted
to runtime-manager carry on, and nothing is removed. Each replica logs the
recipe setting and cohort it read at startup, and replicas can disagree while
they change, so a node admitted by the new values but not the old ones can get a
recipe on some calls and not others until the rollout finishes.

With the recipe setting off, or for a node outside the cohort, the response
carries no recipe, so this endpoint never implicitly commissions E0. Older cluster services
return `Unimplemented`, which node-ctl also treats as no recipe. Other fetch
errors remain visible failures, including a cluster execution policy the cluster
API can't read while `SPACE_INTERNAL_API_RUNTIME_DESIRED_STATE_ENABLED` is on,
which fails the whole call. A catalog it can't read only omits the recipe from
that response and logs the error, so a catalog problem never withholds the
policy served alongside it. The catalog read runs on its own pool of two
database connections with a 500 ms statement timeout, opened only while the
recipe setting is on, so a blocked `runtime_environments` read holds none of the
connections the policy and node authentication reads use. It can still delay the
response before the recipe is omitted: by at most the statement timeout while a
connection is free, and by up to the pool's acquire timeout
(`POSTGRES_POOL_ACQUIRE_TIMEOUT_SECS`, 5 s by default) more while both are busy.
Neither absence nor an empty recipe uninstalls anything. An absent recipe also
leaves a node's pending installs and their backoffs as they were; an empty one
clears them.

The catalog is cluster-wide, so a node whose build doesn't certify a listed
environment, an older build during a rollout or an aarch64 node, reports it as
unsupported and installs the rest. Its runtime-provisioning facet then reports an
error on every tick until the build certifies the environment or it's retired,
so expect that on such nodes before alerting on the facet.

A recipe lists at most 32 environments (`MAX_RECIPE_ENVIRONMENTS` in the node API
client). The limit counts every listed environment, including ones the node
can't run, such as another architecture's, so it applies to the whole unretired
catalog. While the catalog is over it, the cluster API omits the recipe, still
serves the policy, and logs an error on every call, so no node installs anything
new until environments are retired. Retire them before the catalog passes it.

A policy write through the admin API queues a whole-facet `runtime-provisioning`
ref and a reconcile trigger for every worker and builder node in the write's own
transaction, so a committed change reaches them within trigger latency, and a
refused write, or one rolled back because its enqueue failed, queues nothing. A
commit error is ambiguous: the write and its enqueue may still have landed. A
`runtime-provisioning` ref already queued on a node, even one backing off after
failures, is queued again as a new request and is due at once; one the node
holds a claim on runs again once the claim is released or goes stale. A Direct
node without a live registration isn't queued, and a node the trigger misses
still gets the change on its next periodic tick. The trigger carries the existing `node_updated` reason, because
a controller that decodes reasons strictly fails every claim batch holding a
`state_reconciliation_reason` value it doesn't know. Claims skip unknown values
from this change on, so a dedicated reason can follow once no controller you
could roll back to predates it. A catalog change still waits for the next
periodic tick; its writer is where the same enqueue belongs.

Node-ctl and the internal API read a queued `runtime-provisioning` ref only
from PR #900 on. An older node-ctl drops a claim holding one without
completing it, and an older internal API fails the claim, so the ref never
dead-letters and that node's cluster reconcile queue stalls until the ref is
gone; periodic passes still converge. Before the first policy write, run
node-ctl on every node and every internal API replica at a release from PR #900
on, and don't roll either back below it while such a ref is queued.

Node-ctl validates the complete recipe's size, reference syntax and uniqueness
before submitting work. It expands host-supported compiled environments into
distinct artifact identities; unsupported references are reported while supported
entries continue installing. An unsupported entry prevents reporting convergence,
but never authorizes unknown artifacts or changes execution selection.

Only valid, digest-matching managed copies satisfy installation intent. Positive
evidence remains useful when unrelated inventory roots have scan issues: uncertain
requirements go through idempotent installation, while an inventory RPC failure
retries on the next tick. Missing identities use the existing `InstallArtifact`
API with at most four simultaneous polling/submission calls. The entire pass has
a shared 30-second deadline; timeout errors identify the stage that exhausted it.

Accepted jobs are durable in rtmgr. Node-ctl remembers their IDs and polls them on
later ticks rather than submitting again. A job rtmgr no longer knows has expired
without an observed failure, so node-ctl submits it afresh at once. Pending downloads are normal progress,
not facet failures. Terminal failures and successful jobs whose bytes remain
unverified are reported, with five minutes of backoff before a fresh submission.
A success response gets one subsequent inventory pass to observe publication.
Transient submission RPC failures retry on the next pass without terminal-job
backoff; a lost acknowledgement rejoins an active job by identity.
rtmgr owns bounded transfer retries and job deadlines; node-ctl owns retries of
failed jobs for as long as the recipe requires the artifact. Persistent failures
remain visible during backoff and need source, node or recipe repair.

The job-ID memo is bounded by the current recipe and cleared for observed
installations or withdrawn intent. It is not persisted: after a node-ctl restart
or a lost reply, repeated submissions rejoin active rtmgr jobs. A restart can
therefore reset the node-ctl backoff. Replacing or withdrawing a recipe never
cancels accepted jobs; extra artifacts remain installed. No cached intent is
replayed when recipe lookup fails.

Structured progress logs distinguish installing from converged; the existing
facet status carries errors for failed operations and unsupported references.
Unsupported references are included in its `last_error`, published in
`PublishNodeState.node_status.node_ctl`; the facet has no per-element wire keys.
Facet success means a successful pass, not an environment-readiness or
recipe-revision attestation: it can also mean no recipe was assigned. Runtime
inventory and execution-policy observations continue through `PublishNodeState`;
node-manager remains the independent publication and execution authority. The
cluster must compare desired identities against fresh observations, not use the
facet's last-success time as proof that an environment can run. Recipe changes
never change the allowlist, default, placement or running sandboxes.

Node-ctl is authorized to read rtmgr and install approved artifacts, but not to
uninstall or cancel operations. Deploy the rtmgr peer authorization and node-ctl's
`space-rtmgrclients` supplementary group before assigning a recipe. Existing
node processes must restart after direct-host group membership changes. New
node-ctl against old rtmgr reports permission failures without claiming success.
New cluster endpoints and old node-ctl coexist because provisioning is not
mandatory until the policy producer explicitly requires it.

The control-plane integration owns recipe storage and admin mutations, cohort
selection, rollout/convergence tracking, and fresh environment-aware placement.
It must keep required installations separate from allowed/default execution
policy and retain compatibility checks at node admission. Retirement and garbage
collection require a separate reference-aware operation; recipe omission alone
never grants deletion authority.

### Template cache recovery

A template-manager build directory `{name}/{content_hash}` without a catalog row
isn't served: a pull doesn't adopt or write into it, and fails retryably
instead. A pull reads the release's binding before it picks a directory, so
it refuses only when the directory of that binding's partition exists or
can't be checked. A directory without a row in another partition of the
digest, such as a twin recovery keeps, doesn't block it, and the pull leaves
that directory alone. Such a directory is left when a read during startup recovery fails
in a way that can clear, when a permanently invalid build's base snapshots
or build directory can't be removed (its row goes, what's left stays), when
a stuck
eviction's repair or an eviction that couldn't remove its whole directory
drops the row over what's left, or when a pull stops before registering. Pulls, imports,
registration, background compression, `DeleteTemplateBuild`, eviction (the GC
tick's and `DeleteIdleTemplate`'s), the publish step of a base-snapshot
capture, startup recovery's per-directory check and the GC tick's check below
each hold the digest's one claim while they write or remove its directories
and rows, and `DeleteTemplate` holds one for the whole template, so no two of
them hold the same digest at once. A registration copies and hashes its rootfs
in staging before it claims, so it can overlap `DeleteTemplate`, and then
fails. An eviction holds the claim from before it marks a build `deleting`
until its row is gone, and doesn't wait for it: the GC tick leaves a build
whose digest someone holds for a later tick, and `DeleteIdleTemplate` keeps the
template and refuses with a retryable `ABORTED`. A base-snapshot capture runs
without the claim, since it takes minutes, then waits for it to publish: if
the build's row in its partition went meanwhile, or is still `deleting`, it
records no snapshot and removes the captured files. The publish runs in its
own task, so it finishes even when the capture's own timeout fires while it
waits. Startup recovery skips a
digest someone holds during its scan, then waits for each one and checks it if
the directory is still there.

Each template-cache GC tick runs startup recovery's check on a few build
directories without a row: a valid one gets its row back, a permanently invalid
one is removed, and one whose read still fails waits for a later tick. An
invalid build a sandbox still depends on isn't removed, as eviction and
`DeleteTemplateBuild` don't remove one either: the row of its partition goes
and its directories wait for a later check, as they do when sandbox-manager
can't be asked. Each startup recovery pass and each GC tick asks
sandbox-manager at most once, waiting up to 5 seconds, and applies that
answer, or its absence, to every directory it checks. Sandbox-manager names a build by template and content hash, so
a sandbox that depends on a digest keeps every partition's build of it.
Startup recovery's check follows the same rule, for every rejection, including
a directory whose binding disagrees with its partition. A restored build's base
snapshots are registered with its row, from its partition's snapshot directory
and in its partition; if they can't be read or recorded, the build is served
without them and each tick retries them until they register. Each tick takes up
to two directories, in name order from just after the last one it examined, so
with a stable set of N such directories every one is examined within `ceil(N /
2)` ticks, however many keep failing, as long as each check and each retry of
snapshot registration finishes within its wait. A check or retry still running
past its tick keeps one of two slots shared across ticks, and a tick starts a
check only while a slot is free; retries of snapshot registration, up to two a
tick, take those slots first. While checks and retries left running hold both
slots, no tick starts a check. With two checks and two
retries each waited on for up to 10 minutes, a tick on a slow disk can start its
eviction pass up to 40 minutes late. A create from such a build fails until a
check restores its row or removes it, or until `DeleteTemplateBuild`, which also
accepts a digest whose only trace is such a directory or a leftover
base-snapshot directory, removes it. As with a build that has a row,
`DeleteTemplateBuild` refuses while a pool references the template. The check
runs on the GC interval even with template-cache eviction disabled.


### Template caches per environment

A content hash names rootfs bytes, not an environment, so template-manager
caches one rootfs once per environment it's bound to. Each such build has its
own manifest, base snapshots, btrfs subvolume and `received_uuid`, and its own
rows in the build, component, base-snapshot and tag-pin tables, keyed by a
cache partition:

| Build | Partition key | Build directory |
|---|---|---|
| Unbound, or bound to the Linux/x86_64 initial environment (E0) | empty | `{name}/{content_hash}` |
| Bound to any other environment | its reference | `{name}/{content_hash}@{environment}` |

Base snapshots live under `{name}/snapshots/<build directory>/`. E0 shares the
legacy partition because it was the only environment nodes executed before
partitions existed: existing rows, directories and stamped `received_uuid`
values keep their identity, and the migration rebuilds the tables without moving
data. A build's binding is its manifest's execution metadata, else its
metadata's, which registration copies into the manifest. Registration, import
and pull file a build under the partition of that binding, and `upsert_build`
refuses a row whose partition disagrees with its binding, with one exception:
the legacy partition. A node that admitted another environment before
partitions existed holds that environment's builds in the legacy layout, often
under running and suspended sandboxes, and startup recovery adopts each one in
place. It stays at `{name}/{content_hash}`, filed in the legacy partition with
its row, base snapshots and stamped `received_uuid`, so a restore whose stream
names it as its parent finds it, and a rollback to a release without
partitions serves it unchanged. Its environment's lookups resolve it through
the legacy fallback, so nothing is pulled again. Recovery drops a
`{content_hash}@{environment}` directory, which only a release with partitions
creates, when its binding names another partition or is invalid for its
schema, and keeps one bound under a schema this release doesn't support yet,
as a transient rejection: its row goes and the directory stays for a release
that can read it.
If a build's base snapshots or directory can't be removed, its row goes and
what's left waits for the GC tick's check. While a sandbox depends on a digest
recovery would remove, such as a suspended sandbox whose restore names it as
its parent, or while sandbox-manager can't be asked, only its row goes: the
directory stays, without a row, until a GC tick's check finds nothing depends
on it.
Startup recovery never deletes an installed build over a read that can clear:
when reading its manifest or `metadata.json`, stating its files or hashing its
bootable artifact fails with such an I/O error, it drops the build's row, keeps
its directory, and logs a warning naming the build and the error. A missing file, invalid UTF-8 and a path of the
wrong type, a loop or an invalid name don't clear. A build without
`metadata.json`, or with an empty one, has no metadata, as registration
installs it; one that reads but doesn't parse can't prove its binding and is
removed, as a manifest that doesn't parse is. A permission error counts as
one that can clear: a deploy that can't read the cache would otherwise delete
every node's builds, including twins, which can't be pulled back. A pull
doesn't adopt or write into a build directory that has no row in the
partition its release lands in: it fails retryably and leaves the directory
alone. A directory without a row in another partition doesn't block it. Pulls, imports, registration,
`DeleteTemplateBuild` and the GC tick's check below all hold the digest's one
claim while they write or remove its directories and rows, so none of them
overlaps another; startup recovery skips a digest someone holds during its
scan, then waits for each holder and checks the dir if it's still there.
Leftover import, partition-probe and republish staging
directories are removed before template-manager's socket binds, while nothing
can own one, never once requests flow. Each template-cache GC tick runs
startup recovery's check on a few build directories without a row, whether
recovery dropped the row, a stuck eviction's repair did, or a pull stopped
before registering: a valid one gets its row back, a permanently invalid one
is removed, and one whose read still fails waits for a later tick. Each tick
takes two directories, in name order from just after the last one it examined,
so with N such directories every one is checked within `ceil(N / 2)` ticks,
however many keep failing, as long as each check and each retry of snapshot
registration finishes within its wait. A create from such a build fails until then, or
until `DeleteTemplateBuild`, which also accepts a digest whose only trace is
such a directory, removes it. The check runs on the GC interval even with
template-cache eviction disabled.

`TemplateRef.environment` is a preference: a lookup returns the build in
the selected environment's partition, else the legacy build, else any other
build of the digest. Absent, it prefers the legacy build, so
environment-unaware callers keep their behavior; E0 selects the legacy
partition. A lookup of a template's latest build that names an environment
returns the newest ready build bound to that environment's partition, however
old: for the legacy partition an unbound or initial-environment build, for
another partition a build in it or an adopted legacy-layout build bound to it.
With no such build on the node, or with no environment named, it returns the
newest build of any partition, as before partitions existed. New tie-breaks send same-date
builds to the larger content hash, and builds of one digest to the preferred
partition, then the legacy one. The caller checks the build it gets as a
compatible cold-boot source for the environment it runs under, which keeps
compatible selection working when the selected environment has no build of
its own. Sandbox-manager starts a sandbox preferring the build of its saved
binding's environment, and checks the disk and boot inputs against that
binding. A cache miss pulls the
release without a selector: the pull reads the release manifest and metadata
before choosing a directory and reuses those bytes. Responses echo the resolved
build's environment.
`GetTemplateRequest.environment_required` turns the preference into a
requirement, for a Kubernetes create the placement gate requires an
environment of: only a ready build bound to that environment's partition
answers, which is the build in that partition or an adopted legacy build bound
to it. It needs an exact digest and excludes `cached_only`. A node holding no
such build pulls the release even when another partition holds the digest,
since the pull's fast path then counts only a build bound to the required
partition. If the release's manifest places it in a partition that already
holds the digest's build bound to that partition, the pull writes nothing, and
the lookup is `NOT_FOUND`. If that partition is the legacy one and its build
is an adopted one bound to another environment, or one whose stored metadata
doesn't parse, which reads as unbound, the pull fails instead, and the lookup
is `FAILED_PRECONDITION` (fetch-error reason
`partition_held_by_another_environment`). The build stays.
A pull of a release bound to an environment has a flight per cache partition
and shares only a pull of the same partition. It waits out a claim, or any
pull of the digest whose partition its manifest decides, and then pulls again.
Pulls whose partition their manifest decides share one flight per digest and
wait out every partition's pull, so an environment-less pull waits for each
twin's. A required pull
that joins a flight whose owner found the digest cached in another partition
goes round again, and pulls as the owner when nobody else has started one.
`ListTemplates` reports each build's partition key in
`TemplateFullInfo.cache_partition`; a template-manager without partitions
leaves it unset.
Every partition of one digest holds the same rootfs bytes, but only a row says
a build directory holds them in full.
Node-manager's template subvolume RPCs carry a partitioned build in
`EnvironmentTemplateBuild` and leave the legacy `content_hash` empty, so an
older node-manager rejects them rather than acting on the legacy build.
`DeleteTemplateBuild` removes every partition of a cached hash that has a row,
a build directory or a base-snapshot directory, and rejects a selector. It
takes the digest's claim before touching anything: it refuses with a retryable
`ABORTED` while a pull, import, registration, eviction or GC check of the
digest holds it. While it runs, an import, registration or pull of the digest waits for it
to finish, so a
registration racing a delete either lands its build after the delete or holds
the delete off. The delete never reports success while the build is still
cached. It removes artifacts before rows, so one that fails between the two
leaves rows without their directories; a retry finishes it, and startup
recovery prunes rows whose artifacts are missing. Tag and release pins protect a digest in every partition, and a pull
is refused with a retryable error while any partition of its digest is being
evicted.

Base-snapshot reconciliation runs per partition: each partition's newest build
of a template gets its own snapshot. The legacy partition's newest build can be
an adopted one bound to another environment; another environment's partition
skips a row whose binding names a different partition. A build outside the legacy partition is
captured through sandbox-manager's environment create path, so it cold-boots
under its own environment, and a node that doesn't admit that environment
refuses the capture. A rebuilt legacy snapshot invalidates the template's pool
sandboxes, as before partitions. Another partition's snapshot invalidates only
the pool sandboxes that booted that partition's build, as each one's execution
reports it, and any whose partition can't be read.

Pool selection, described below for Cloud Hypervisor, looks at every partition.
Of the eligible builds it takes a Firecracker build first, then one in the
legacy partition, then the newest, so a template with an E0 Firecracker build
keeps booting it. Pool creates and clones reach sandbox-manager without an
environment, and its lookup of a digest returns the row with the lowest
partition key, legacy first. So of each digest's rows only that one can be a
pool's build, which keeps every lookup on the build the pool chose. A legacy
row can be one whatever its binding, since startup recovery adopts
legacy-layout builds in place; a row in another environment's partition whose
binding names a different partition never is. A refill records the use
on the chosen build in its own partition. With nothing cached, a refill names
no build, so sandbox-manager resolves and pulls the template's latest release
for the first member.

Deploy sandbox-manager, build-manager and node-ctl no later than
template-manager. A sandbox-manager that predates partitions reads and writes
only legacy directories: it publishes the base snapshot of any build bound to
another environment into the legacy snapshot directory, which for a twin
overwrites the legacy build's snapshot and otherwise leaves the capture
unrecorded, and its rootfs deltas and transfers miss builds outside the legacy
partition. The other way round, a new sandbox-manager publishes a capture under the
partition template-manager names, and under the legacy one when an older
template-manager names none, which is where that template-manager looks.
Node-manager can deploy in either order: an older one refuses partitioned
subvolume requests, and a pull into another environment's partition lands in a
plain directory, as on a host without btrfs. Sandbox-manager names a bound
sandbox's parent partition in the btrfs codec requests beside the legacy
`content_hash`, which an older node-manager resolves instead; for a sandbox
booted from another partition, its suspend then falls back to the Full codec
and its disk snapshots fail until node-manager upgrades and that build is a
subvolume (a build pulled while node-manager couldn't create subvolumes stays
a plain directory until it's re-pulled). A new node-manager's encodes take the
named partition's build or the legacy one, whichever the sandbox descends
from, and never another partition's: a restoring node holds one of those two
but may not hold a third, so a sandbox that booted any other build suspends
with the Full codec. Its receive also considers the digest's other cached
partitions, since an older stream may name one, and takes the candidate whose
stamped received UUID is the stream's parent, read from the stream's first
command; with none, the restore fails as a precondition instead of reaching
`btrfs receive` with the wrong parent. An older build-manager publishes
a build bound to another environment from the legacy directory, which no longer
holds it. An older node-ctl publishes a template's last listed build, which can
be a twin.

Roll back in the reverse order, template-manager before or together with the
others. A template-manager released while this migration was withdrawn, from
#1070 until #1075 bundled it again, reverses it at startup when every build,
tag pin and unfinished stamp job is in the legacy partition; `db/README.md`
describes the check and a read-only query that runs it. The check counts rows,
not directories, so before starting one, follow steps 1 to 3 below: stop
template-manager and sandbox-manager and keep the newer ones from restarting,
copy the database, run step 2's checks, and remove the directories step 3
lists. One from #1277 on also reverses the newer
`20261031050126_node_dirty_ref_revisions` at startup, along with this
migration, so rolling back to it needs no other database step. One from before
#1277 doesn't: it reverses this migration, then refuses a database that still
records `20261031050126`.
Before starting it, check that
`sqlite3 -readonly <db> "SELECT max(version) FROM _sqlx_migrations"` prints
`20261031050126` and that
`sqlite3 -readonly <db> "SELECT version FROM _space_common_schema_migrations WHERE version > 20260930000000"`
prints nothing, since `down` reverts the newest migration across both
histories; if the first prints `20261026220935`, skip this, and otherwise
stop. Then run `space-db-migrator template-manager --database-path <db> down`
once with a migrator that bundles `20261031050126`, that is from #1235 on,
such as the release you are rolling back from. It reverts only that migration.
A migrator without it, the target's own included, refuses the database instead
of running. The same run recovers a database on which such a
template-manager already started and refused that version. Then start the
older template-manager, and the older sandbox-manager after it, as in step 5.
If any build, tag pin or unfinished stamp job is outside the legacy partition,
a release from this interval refuses the database instead of reversing the
migration: use the procedure below.

A template-manager from #988 until #1070 bundles this migration, with the same
checksum, but not `20261031050126`. To roll back to one, stop template-manager,
keep the newer one from restarting until the older one starts (at startup it
re-applies the dirty-ref migration), copy the database with its `-wal` and
`-shm` files as step 2 describes, and run the same two checks: if
`max(version)` prints `20261031050126` and the common check prints nothing,
continue; if `max(version)` prints `20261026220935`, skip the `down`; and
otherwise stop. If it printed
`20261031050126`, run
`space-db-migrator template-manager --database-path <db> down` once with a
migrator from #1235 on, reverting only the dirty-ref migration. Nothing else is
needed: the target keeps this migration, so neither the partition-row check
nor the procedure below applies to it. A rollback to a release that predates this
migration needs the procedure below: such a template-manager refuses the
migrated database, and its migrator doesn't bundle the migration.

1. Stop template-manager on the node and keep the new version from restarting:
   at startup it re-applies the migration. Stop sandbox-manager too, and keep a
   new sandbox-manager stopped until the older template-manager is running:
   one can publish a `snapshots/{hash}@{environment}` directory after step 3,
   which the older template-manager's first startup would register under an
   invalid hash. Template-manager still rolls back before or with the others.
2. While it's stopped, copy the template-manager database with its `-wal` and
   `-shm` files. If the rollback fails, restore all three together and
   redeploy the new template-manager. The directories removed in step 3 aren't
   restored; their builds re-pull on demand, and twins of published releases
   must be rebuilt. A btrfs-send suspend or disk snapshot encoded against a
   `{hash}@{environment}` parent can't be restored once step 3 removes it: an
   older release never stamps that parent's received UUID, so rolling back
   loses such snapshots. Before removing anything, check the database's own history, since the
   migrator's `status` lists only migrations its catalog bundles and would
   omit a newer applied one:
   `sqlite3 -readonly <db> "SELECT max(version) FROM _sqlx_migrations"` must
   print `20261031050126`, or `20261026220935` if the node doesn't record the
   dirty-ref migration, and
   `sqlite3 -readonly <db> "SELECT version FROM _space_common_schema_migrations WHERE version > 20260930000000"`
   must print nothing. If either check fails, stop: this procedure doesn't
   cover that database, and no directory has been removed yet.
3. Under the template cache root (`TEMPLATE_DIR`), remove each
   `{name}/snapshots/{hash}@{environment}` directory, which the older
   template-manager would register as snapshot rows of an invalid hash, and
   delete each `{name}/{hash}@{environment}` build directory and each
   `{name}/{hash}@{environment}.replaced.{uuid}` directory a replaced build
   left behind; the older template-manager never sees or evicts them. On a
   btrfs host most are read-only subvolumes: delete a directory for which
   `btrfs subvolume show <dir>` succeeds with `btrfs subvolume delete <dir>`,
   and remove any other, a plain directory left on a host without btrfs or by a
   pull whose subvolume request failed, with `rm -rf <dir>`.
4. Run a migrator that bundles every migration step 2 found, such as the newer
   release's, last: once it commits, an older template-manager can open the
   database. Each `space-db-migrator template-manager --database-path <db> down`
   reverts only the newest applied migration, so run it once per migration,
   newest first. If step 2 printed `20261031050126`, run it once to revert the
   dirty-ref migration, keeping every outbox row, and check that `max(version)`
   now prints `20261026220935`; if it prints `20260930000000`, the partition
   migration is already reverted: go to step 5. Revert it here even for a
   target from #1277 on: `down` reaches the partition migration only after it.
   Then run it once to revert the partition migration. That run drops the rows
   of every environment partition and removes the migration's history row.
   Another run reaches the baseline, which is a rollback floor: it fails and
   changes nothing.
5. Start the older template-manager, then the older sandbox-manager.

Known limits until the cluster side carries partitions:

- The control plane gives a release an identity per template, hash and
  execution environment: a twin, bound to another environment, can be
  registered and resolved by environment once the old
  `(template_name, hash)` unique index is dropped. A server that predates
  the `environment` selector ignores it and answers with the tagged or
  original release, so a client that sends `environment` to
  `FindTemplateRelease`, `FindTemplateReleaseByHash` or
  `ListLatestTemplateReleases` must require `environment_applied` in the
  response before it uses the release or any storage location in it.
  Template-manager is the one client that sends it. An on-demand pull that
  requires an environment (`environment_required`, which takes an exact
  digest) names it on `FindTemplateReleaseByHash`; when a server ignores
  it, the pull drops that answer and asks again without a selector. It takes
  the second answer when its release is unbound, and the partition check
  decides, as before twins, or bound to the environment; one bound elsewhere
  isn't found. Environment prefetch
  (`SPACE_TEMPLATE_ENVIRONMENT_PREFETCH_ENABLED`) names it on tag lookups,
  `ListLatestTemplateReleases` and the digest lookups of the pulls it starts.
  To prefetch, an ignored selector makes the answer unknown, so it warms
  nothing. On a tag lookup or `ListLatestTemplateReleases`, it also holds that
  lookup's pins for up to 10 minutes after the lookup's last acknowledged
  answer (or after the prefetch loop started), then prunes them as before
  environments; an answer that says the template is org-specific drops its
  pins at once. The template campaign driver creates twins (see "Template
  runtime upgrade campaigns"), and once the old index is gone the build
  publisher can too:
  while a release has no storage location, a build of the same hash bound to
  another environment registers its execution metadata, and the registration
  inserts a twin when every tag it names is already on the hash (a twin
  writes no tags). An unbound or initial-environment build is a twin too
  when the hash's original is bound to another environment and no release
  under the original's spelling of the digest was recorded without
  execution metadata (one under the other spelling is never filled), so a
  tag it names that isn't on the hash yet refuses it.
  After that, recreating the old index fails, so an image rollback past the
  drop isn't possible. A twin's own `metadata.json`
  (`<build>/environments/<environment>/metadata.json`) is written only by the
  template campaign driver. Node
  inventory is still keyed by template and hash: node-ctl publishes a
  template's legacy-partition build, and another partition's only when it has
  none, so central inventory can't yet tell which nodes hold a twin's build.
  Node presence labels already carry a separate label for each partition's
  build. The warm pool reads that label when its pods require an environment;
  other readers still use the partition-less one.
- A twin's build shares its original's `manifest.json` and `metadata.json`
  keys, since object keys carry only template and hash, and template-manager's
  pull derives a build's cache partition and execution from those two
  objects. So the build publisher reads both first and, when one already
  exists, replaces it only if it names the same execution and guest image (a
  retry, or a rebuild in the same environment, whose manifest has to match
  its new rootfs). Otherwise, or when the stored object doesn't parse, it
  fails the publish before writing either. It creates an absent one with a
  conditional put (`If-None-Match: *`), and checks again if that finds one
  another publish created meanwhile, so a refusal never replaces a stored
  object, and two environments publishing one hash at once, a publisher
  using static object-store credentials, or a stale release lookup can't
  repoint the original's pulls at another environment. The publisher vends
  read and write access to read the stored objects back. The store has to
  honor conditional puts; AWS S3 does, and so does the versitygw release the
  Kind stack runs. A build-manager image that predates this check still puts
  unconditionally, so the guard holds only once every build-manager runs it.
  A publish from another environment that dies before registering leaves its
  `manifest.json`, `metadata.json` or both behind, and later publishes of that
  hash from other environments fail until both are removed. Remove them only
  after confirming that no release of the hash has a storage location and no
  publish of it is running; the retry of the interrupted publish completes
  without removing anything. Two publishes of one hash in the same
  environment can still interleave, as before, so one's manifest can end up
  beside the other's rootfs: the publisher doesn't serialize them.
- One rule picks a digest's original release, owned by
  `crates/l30_storage/template/release/original`: among the releases of a
  template whose hash spells the digest either way (`sha256:<hex>` or bare
  `<hex>`), each spelling's original is its earliest release by
  `(created_at, id)`, and the digest's original is the spelling original that
  owns a storage location, or the earlier one when both or neither do. The
  internal API's registration, tag writer, hash and tag lookups and listing,
  the API's create-by-digest, create-by-tag and placement lookups, the admin
  tag refusal and delete guard, the runtime environment in-use count, the
  warm-pool store's retention and demand reads, and
  `scripts/bootstrap-templates.sh` all interpolate that one predicate. Twin
  resolution (`resolved_release_sql`, above) breaks a tie between a build's
  releases under the two spellings with it too, so a create naming either
  spelling runs the release the warm pool warms. It still ranks the original
  tier by the build's earliest storage-owning release, twins included, so the
  two can differ when a twin owns a storage location its spelling's original
  lacks. A tag
  written before the rule can sit on the other spelling's original; tag
  lookups, the pool's `latest` preference and retention's publish time read
  it as a tag on the digest, so it resolves to the digest original. A manual
  pool config upserted before the rule can still name the other spelling's
  original and keeps warming it until it's disabled with
  `DELETE /admin/api/v1/warm-pools/{id}`. Upserting the same config again
  doesn't retire it: the upsert adds a config on the digest original and
  leaves the old one enabled. A rollback to an image that predates the rule
  half-strands a config the new API upserted on a bare digest original:
  old creates by digest resolve to its `sha256:` spelling and miss it, while
  old creates by a tag on the bare release still hit it. Disabling it and
  upserting again with the `sha256:` hash, which the old API matches
  exactly, swaps which of the two goes cold, so keep the one that carries
  the traffic. Mixed versions can
  still disagree: an image that predates the rule resolves a digest stored
  under both spellings as it did before (the API preferring the canonical
  spelling, the warm pool counting each spelling's original), so don't
  deploy the migration that drops the old index (below) until the internal
  API, the API and the cluster controller all run the shared rule and no
  rollback target predates it. Until the API
  and the cluster controller have both rolled, creates for such a digest can
  miss the warm pool in either order: an old controller ranks each spelling's
  original separately for retention and maps demand to the spelling a
  sandbox records.
- Migration `20261119015950` drops the old `(template_name, hash)` unique
  index. The migration job applies it on deploy, so don't deploy a release
  that contains it until every SPACE service image that's deployed on a
  cluster, or kept as a rollback target, registers twins without that index
  and runs the shared original-release rule above: api, worker,
  cluster-controller, data-plane and builder-bundle.
  `scripts/bootstrap-templates.sh` doesn't depend on the index: under the
  `templates` row lock it inserts a release only when the digest has none
  under either spelling, and puts the `latest` tag and the storage location
  on the digest's original. A
  checkout of the script from before that change still uses `ON CONFLICT
  (template_name, hash)`, which fails once the index is gone, after its
  template upsert has committed. Recreating the index isn't a rollback once a
  twin exists: the twin and its original share a template and hash, so the
  index build fails.
- `scripts/admin/prune_cluster_artifacts.py superseded-templates` ranks
  each digest once, by its first release under either spelling, and
  never selects a release that shares its template and digest, under either
  spelling, with another release, or whose storage location equals another
  release's or is a string prefix of it, either way round. While any storage
  location isn't an `s3://<bucket>/<key>` URI, it refuses to list anything,
  and `scan` and `verify` stop without a report: a bucket root such as
  `s3://bucket/`, or a malformed location such as `s3:`, would count as a
  prefix of every location in its bucket, or of every location. The internal
  API accepts a bucket-root location, so such a row has to be corrected in the
  database before any of the three runs. A twin shares its original's whole build prefix
  (rootfs, manifest and the shared `metadata.json`), so deleting either
  one's storage would delete a build the other still serves. The delete
  transaction locks the candidate's `templates` row in a mode that conflicts
  with the lock registration under that template takes, but not with
  foreign-key checks, and re-checks these rules under it, so no
  twin or other release of that template can appear before its row deletes
  commit. A registration under another template doesn't take that lock: one
  whose storage location falls under the candidate's prefix can commit while
  the check runs, and the check doesn't see it. The transaction also commits
  the row deletes before it deletes the storage, and nothing fences a prefix
  in between, so a registration of any template in that window that attaches
  a storage location under the pruned prefix loses its artifacts. These rules
  never prune an original that has a twin, the twin itself, or releases that
  share a storage prefix, however superseded they are, so their storage stays
  until a twin-aware rule exists. A run of the script from before these rules
  can delete an original whose first twin is registered meanwhile, so let any
  such run finish before dropping the index. Once twins exist, don't run a
  checkout from before these rules at all: it ranks twins as the newest
  releases, so it can select a superseded original and delete the build
  prefix its twin still serves.
- A restore of a btrfs-send stream needs the build its stream descends from.
  Its lookup prefers the snapshot's binding but falls back to another
  partition of the digest without pulling, so a node holding only another
  partition's build of that digest can't restore a stream whose parent it
  lacks, and nothing pulls that build for it: the restore keeps failing. Twins
  exist only where a node admits an environment besides the initial one.
- With `SPACE_TEMPLATE_ENVIRONMENT_PREFETCH_ENABLED` off, prefetch names no
  environment: it pulls without a selector, counts a build
  in any partition of a digest as cached, and its tag pins use the legacy
  partition key.

## Runtime control transport

Environment descriptors and runtime control have separate contracts. Generic
`LaunchRuntime`, `GetVmState`, `CaptureVmState` and `RestoreVmState` routes cover
supervisor process launch, resident state, capture and restore. State artifacts
are named by the qualified runtime profile; the wire format does not require a
Firecracker snapshot. The FC adapter requires exactly `machine-state` and
`memory`, and retains the existing path validation, execution fences, encrypted
volume ownership and restore admission.

`VmStateStorage.directory` and `VmStateStorage.encrypted_volume_mount` are a
narrow exception to node-manager's rule that new RPCs take domain identifiers
and derive host paths. These two fields preserve the existing snapshot storage
contract through the transport migration and remain after legacy routes retire.
They retain peer authorization, execution fences, sandbox-scoped canonical-root
validation, and pinned or otherwise authenticated filesystem handling. They do
not authorize arbitrary host paths or establish a precedent for new path fields.

Prepare/launch at node-manager, pause/resume, cleanup, resource updates, artifact
installation and guest reporting already use shared method shapes. Configuration
payloads remain adapter-owned. Diagnostic fields name the runtime process,
isolation root and outputs rather than a particular VMM. Their protobuf field
numbers and types are unchanged; generated clients and JSON field names use the
new runtime terminology. JSON consumers must regenerate with the migration.

The supervisor is a node-local host adapter interface. Its Linux isolation and
resource inputs describe the host, not the guest OS. An optional containment
executable supports jailer-based and direct VMM adapters; source locators cannot
supply trust or replace the requested execution identity. This does not claim a
Windows or macOS host adapter exists.

The preceding migration release serves both routes and moves FC clients onto the
generic methods. This release removes the old routes and all method fallbacks.
Deploy the migration across every participating service, finish in-flight work,
and update supported rollback images before deploying this release. A rollback
to an old caller requires restoring the migration server first; it is not a
supported mixed-version configuration after retirement. Removing protobuf
reservations does not renumber any live field or change stored identities.
Persisted environment JSON/canonical compatibility is independent and remains.

For the preceding bridge release only, measure the end-to-end VM-state probe
latency and timeout rate against nodes that have not yet been upgraded. That
release tries the generic RPC and then the legacy RPC within the same 500 ms
deadline; this cleanup release calls only the generic RPC. A bridge-release
peer-support cache must not be permanent: a reconnecting channel can reach an
upgraded node where the legacy RPC has been removed. If measurements justify a
cache, bound its lifetime and invalidate it when the legacy method is absent.

When retiring the legacy RPCs, update lifecycle-admission metric queries for
`method:LoadSnapshot` to `method:RestoreVmState`; during that rollout, include
both labels. This is the limiter's metric label, not a change to its capacity
settings. Keep the existing `LOAD_SNAPSHOT` configuration suffix so deployed
limits continue to apply. Generic snapshot RPC timing already uses the generic
method names during the bridge.

## Runtime adapter boundaries

Shared lifecycle code owns sandbox identity, durable activation intent, resource
ownership, selection and cleanup fences. It asks adapters to interpret a
cold-boot profile or resident state; cold-boot JSON belongs to those adapters.
The existing Firecracker restore configuration is still rendered in lifecycle
code. Snapshot support is never inferred from the presence of an executable.

The Linux direct-boot adapters currently render Firecracker and Cloud Hypervisor
configuration. They share validated resource inputs, but own their device model,
configuration keys and feature admission. Both adapters retain independent RX/TX
network buckets. Cloud Hypervisor is configured with one queue pair so additional
queues cannot multiply the assigned traffic budget.

Control is separate from process containment. The `RuntimeControl` interface does
not require a process, jailer or HTTP endpoint. A library-backed runtime can own a
runner and implement that interface without teaching sandbox lifecycle about its
implementation. Socket construction belongs to the standalone Linux adapters;
node-manager owns those host-capable control endpoints. Guest communication is a
separate channel.

Installing a release does not approve it for execution. The compiled
`ch-54.0-linux-7.2.8` environment pairs the x86-64 static Cloud Hypervisor 54.0
executable with its upstream 7.2.8+ ELF kernel with a PVH entry. SHA-256 and
fs-verity measurements are pinned independently. The binding includes the `cloud-hypervisor-snapshot` state format, version
`54.0.1`; cross-release replacement remains unqualified. Existing ARM64 unbound Firecracker defaults stay
unchanged; CH requires explicit policy permission and an exact environment.

Node-manager owns the CH control API and parses the supported boot device
model into a strict typed configuration before sending it. The child launcher
creates a root-owned, owner-only API listener and passes its descriptor to CH.
Each control connection verifies its peer PID against the registered runtime
and its pinned process lifetime; reconnects repeat that proof. Sandbox-manager receives only the separate
guest communication endpoint. The supervisor opens and authenticates the runtime,
then a fresh single-threaded launcher creates mount, network, IPC, UTS and PID
isolation, enters the VM cgroup, drops privilege, and executes the same authenticated
descriptor. The namespace runner reports the actual VMM PID for guest transport
peer authentication and reaps it on exit. An interrupted boot is cleaned through
the existing fenced sandbox teardown path; boot mutations are never replayed.

Local CH execution supports cold creation, start, stop, delete and resident
pause/resume, memory capture and restore through `ch-54.0-linux-7.2.8`.
The former development-only cold binding has been removed. The canonical name
now resolves to the existing snapshot-capable definition; remove the former
`-state-v1` name from allowlists (deduplicate if both names were listed). Recreate
cold-only development templates against the canonical definition rather than
relabeling their recorded provenance.

Before replacing the catalog, stop and retire sandboxes and template builds
recorded against the removed cold-only CH Linux binding and the previous
`ch-54.0-windows-uefi` definition. Stop Windows guests while the previous
services still recognize their binding and can request ACPI shutdown. Rebuild
and register Windows images with the current agent and definition.
The snapshot-capable CH Linux binding
keeps its reference when renamed; update its allowlist name with the binary
rollout. Old references are not migrated or aliased. Before rolling back, restore
or retire snapshots created against bindings absent from the older catalog and
disable their automatic dormancy policies. Reverting binaries alone does not
translate a recorded execution contract. On CH Linux rollback, restore the
`ch-54.0-linux-7.2.8-state-v1` name in the allowlist and configured default
alongside the binaries: the old canonical name selects the cold-only binding.
Disable pool refill intent before a rolling upgrade. Upgrade node-manager,
sandbox-manager, and spaced-host before template-manager, then re-enable pools
once all participants and Windows images are current. Upgrading template-manager
first can send CH/Linux clones through the older stale-memory clone path.

The environment stores a bounded, versioned machine-state document and a
RAM artifact alongside the rootfs through the existing snapshot pipeline. Restore
preserves guest device IDs, MAC and vsock CID while rebinding host network locators
and resource limits to the new execution. CH also requires its authenticated boot
artifact at restore (the Linux kernel or Windows UEFI firmware): configuration
validation and Landlock still reference it. RAM is restored into private memory
rather than a writable mapping of the shared snapshot. Same-environment
suspend/restore can use local checkpoints
or S3 materialization; producer identity and execution fences remain mandatory.

Encrypted checkpoints use the existing volume-manager and credential-provider
contract. Node-manager binds the opened encrypted volume into the contained
runtime's state workspace; provider state and RAM staging remain on that volume.
Capture stops the VMM and drains its encrypted bind before sealing. Restore
records guest RAM separately from host cgroup overhead, validates the decrypted
payload against that allocation, and copies RAM into the VMM's private memory.
Workers need the existing encrypted-volume prerequisites, including `cryptsetup`,
and a credential authority that can recover the sandbox's key after restart.
Older plaintext checkpoints can still derive RAM size from their memory file;
an encrypted checkpoint without a recorded guest allocation fails explicitly.

Upgrade all participating services before allowing these snapshot-capable environments.
Keep those versions available while their snapshots exist. Test repeated restore,
guest-agent readiness, network traffic and manager restart before enabling automatic
suspend/pause. Local base snapshots require the qualified state environment.
The x86-64 `ch-54.0-windows-uefi` binding also declares the CH snapshot format.
With the native spaced agent, it uses the same manual pause/resume,
suspend/restore, wake and automatic dormancy paths. Agentless Windows remains
cold-only. Windows image distribution and managed-tenant admission remain
separate limitations; see [Windows image preparation](../templates/cloud-hypervisor/windows/README.md).

Pool admission, shape defaults, snapshot checks and refill select the same
build from the template's ready builds across every template-cache partition.
Pool creates and clones reach sandbox-manager without an environment, and its
lookup of a content hash returns the row with the lowest partition key, so
only that row of each content hash is a candidate: a legacy-partition row
before any environment-partition twin. A legacy row is a candidate whatever
its binding, including a legacy-layout build that startup recovery adopted
from another environment; an environment-partition row is one only when it's
bound to that partition's environment. A content hash whose selected row
isn't pool-capable offers no build, even if a twin in another partition is.
A pool-capable build's runtime supports prewarmed pools and its guest profile
supports memory lifecycle; a bound build needs a catalog environment that
supports memory state. CH requires a current, bound, memory-capable environment and a
qualified guest agent; an unbound or agentless CH build is not a donor candidate.
Among the candidates, selection prefers a Firecracker build over any CH build,
then a legacy-partition build over an environment-partition one, even a newer
build of another content hash, then the latest recorded build date, then the
greatest content hash.
An existing pool can therefore continue using an older eligible build after an
agentless build is published. Name-only sandbox creation still resolves the
latest template build; pin the eligible content hash to claim that build's pool.
Template-wide base-snapshot policy follows the latest build its reconciler
prepares, independently of pool selection. Clones retain their donor's guest-image and execution contracts.
Before copying a paused donor, sandbox-manager captures its current memory so
the clone's disk and RAM describe the same point in time. This also supplies
the checkpoint for cold-booted pool donors; capture failure leaves no child.
Each clone performs this capture, including Firecracker clones. CH writes the
full guest RAM, increasing I/O and the time a donor remains locked. Pool cloning
uses a 20-minute RPC budget, longer than the node's 16-minute capture wait.
A capture wait expiry does not cancel the owned capture: node guards remain
held until it completes, so a retry cannot overwrite files still being written.
A permanently stalled provider requires runtime recovery; a caller timeout is
not evidence that the capture has stopped.
Base snapshots and pools require an agent qualified for memory lifecycle.
Windows capture waits for native agent readiness and flushes its volumes;
the Linux-only systemd app declaration and observer do not apply to Windows.
Ballooning, huge pages and live disk-I/O ceiling updates remain refused.
GPU assignment is not implemented.
Template finalization requires acknowledged Stop before copying the rootfs.
Future runtime adapters own their boot and control implementation; the shared
lifecycle retains selection, execution identity, resource fences and cleanup.

### Local x86-64 builder and worker exercise

ARM64 CH admission remains disabled until build, guest traffic, manager restart,
VMM crash and cleanup qualification passes on that host platform. Installing its
artifacts for upstream qualification does not enable SPACE execution.

Use an isolated Linux x86-64 KVM builder/worker with the same SPACE revision across
runtime-manager, supervisor, node-manager, sandbox-manager, template-manager and
build-manager. Deploy the protocol migration before removing old RPCs as described
above. CH authenticates the executable and boot kernel against its compiled catalog.
It uses fs-verity when supported. On unsupported hosts or filesystems, the
single-threaded launcher hashes the opened executable immediately before using
that descriptor with `execveat`; node-manager hashes and links the opened kernel
in its blocking launch work. Files and their ancestry must remain root-protected.
Unverified external sources are refused. A missing or wrong seal on a capable
filesystem is an error, not permission to fall back to SHA-256. When the
execution cache lacks verity, CH publication creates a fresh, SHA-verified
executable copy in the execution cache. Discovery and the launcher therefore inspect the same backend;
the request cannot select a weaker integrity check.

The SHA-256 path relies on immutable root-owned publication and the existing
host-root trust boundary. It re-reads the full executable and kernel at launch;
it does not provide fs-verity's continuous verification of storage reads.
Firecracker's existing unsupported-host behavior is unchanged. Upgrade the
supervisor before exercising CH through the updated node-manager: older
supervisors refuse unsealed sources before spawning. Verify the host can boot the
CH PCI device model before using it for workloads. Nested KVM availability alone does not prove working
virtio block, network or vsock interrupts.

Add `ch-54.0-linux-7.2.8` to the node-manager startup allowlist. The
configuration `SPACE_ALLOWED_EXECUTION_ENVIRONMENTS=e0,legacy,ch-54.0-linux-7.2.8`
keeps the existing E0 default. Leave `SPACE_DEFAULT_EXECUTION_ENVIRONMENT`
unset. Restart node-manager through the normal deployment mechanism. Installing
artifacts does not change either setting.

Use the canonical environment reference for `CH_ENV` throughout build, create
and persisted-state operations. The same binding supports cold boot and snapshots.

On that node, install and resolve the exact sources:

```sh
space-rtmgr runtimes install cloud-hypervisor-54.0
space-rtmgr kernels install '7.2.8+' --runtime cloud-hypervisor-54.0
# Set CH_ENV to the x86-64 reference from this build's compiled environment catalog.
: "${CH_ENV:?set the installed environment reference}"
space-nodemgr environment --reference "$CH_ENV"
```

Use the normal node-local build API with the recipes from this checkout. Copy the
recipes onto the builder when the checkout is on another machine. The builder
requires its normal seed inputs: containerd, guest `spaced` binaries and builder
SSH trust. Both recipes register their outputs through template-manager; no
metadata editing or database writes are involved.

```sh
space-buildmgr build --recipe templates/cloud-hypervisor/recipes/seed.toml \
  --id ch-seed --environment "$CH_ENV"
# Use the exact hash returned by the seed build; mutable tags require the cluster catalog.
CH_SEED_HASH='hash-returned-by-seed-build'
space-buildmgr build --recipe templates/cloud-hypervisor/recipes/smoke.toml \
  --id ch-smoke --base "ch-seed@$CH_SEED_HASH" --environment "$CH_ENV"
space-sbxmgr create --template ch-smoke --environment "$CH_ENV" \
  --autostart --blocking --auto-lifecycle-off
```

The derived build writes `/opt/space/ch-build-result` inside the guest. Verify that
file through the normal guest command transport, then stop and start the returned
sandbox UUID and verify it again. Delete the test sandbox through the CLI when
finished. A successful seed build alone is insufficient evidence: it constructs
the disk without booting a VM. Qualification requires the derived build and cold
sandbox readiness, including guest command transport and stop/start persistence.

Do not enable CH for fleet placement based on these local results. Environment
placement, multi-node qualification and additional lifecycle capabilities remain
separate admission requirements.

### Runtime exit and rollback

Periodic lifecycle recovery examines bounded batches every 60 seconds. A Started
sandbox whose recorded process has exited is admitted under its cleanup fence to
Stopping, then the durable cleanup worker converges it to Stopped while retaining
the disk. A missing identity, permission error or socket timeout is inconclusive,
not permission to stop another execution. Cleanup retries survive manager restart;
the bounded scan queues fairly for storage capacity without holding a sandbox
cleanup fence, and advances past executions already being cleaned. This recovery
also applies to fenced Firecracker executions; it is not a CH-only deployment
change. Include Firecracker crash recovery in the canary. The interval is not a
per-sandbox deadline on a large node. Live crash/restart qualification remains
required before general multi-tenant enablement.

The contained launcher publishes the child's PID before releasing it to exec,
so losing the supervisor reply cannot leave an executed VMM without registration.
It pivots into its minimal root and detaches the inherited host mount tree;
privileged device creation occurs only in a private root-controlled tmpfs.

Before rolling node-manager or template-manager back to a build without CH,
stop and drain all CH sandboxes and withdraw CH template use. Preserve the
upgraded supervisor when compact execution-cache paths exist. The SHA-256
fallback remains a distinct authenticated integrity mode on filesystems lacking
fs-verity; a capable filesystem with an invalid or missing seal still fails closed.
