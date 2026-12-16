# Configuration reference

[Documentation](../README.md)

Every `SPACE_*` environment variable listed here is a supported operator
setting. Variables that are not listed are not read by release binaries.
"Unset" means the built-in default applies. Variables marked **required** make
the service fail at startup when missing.

Settings that exist only so tests can shorten a timer or flip a scenario are
test hooks. They are read only by binaries built with the `test-hooks` Cargo
feature (`pplx-space-test-hooks/test-hooks`), which the local kind image
enables and release images never do. They are intentionally undocumented, and
`scripts/source_guards/env_test_hook_boundary.py` fails CI if code names a
variable listed here in a test-hook read, directly or through a string constant
from the same crate.

Secrets are passed as files: set the `*_PATH` variable to a mounted file. The
inline forms (`SPACE_ECW_CREDENTIAL_KEY`, `SPACE_ECW_CREDENTIAL_PREVIOUS_KEY`,
`SPACE_API_ROUTE_ED25519_SIGNING_KEY`, `SPACE_API_ROUTE_ED25519_VERIFICATION_BUNDLE`)
and `SPACE_CLUSTER_NODE_API_ENDPOINT` are deprecated and still read for one
release so directly provisioned hosts can upgrade in place.

## Reconcilers and kill switches

Each mutating loop has one `*_ENABLED` switch. Loops that are on by default
treat any value other than a truthy one as off, so a typo stops the loop
instead of leaving it running. The one exception is
`SPACE_PUBLIC_OPERATION_DISPATCHER_ENABLED`, which keeps the lenient parser
because disabling it by mistake would leave every create queued forever.

| Variable | Default | Notes |
| --- | --- | --- |
| `SPACE_FAILED_RESTORABLE_REPAIR_ENABLED` | on | Reverts failed restorable sandboxes. |
| `SPACE_STARTED_SANDBOX_REPAIR_ENABLED` | retired | Ignored. |
| `SPACE_FAILED_SANDBOX_CLEANUP_ENABLED` | on | Part of the transient lifecycle sweeper. |
| `SPACE_INTERNAL_API_DELETED_PARTITION_ENABLED` | on | |
| `SPACE_INTERNAL_API_DELETED_SUPPRESS_ABSOLUTE` | 500 | |
| `SPACE_KUBE_NODE_SYNC_ENABLED` | on | Also records the Kubernetes UID of each node running a node-api pod, builders included. Off, only an admin node listing (node-status refresh, reconcile or template listing) records a new or replaced builder's UID; until then the credential-manager authority refuses its callers and tenant template publication from it waits. Turning it off doesn't erase a recorded UID. |
| `SPACE_OBSERVED_PROJECTION_GC_ENABLED` | on | |
| `SPACE_PUBLIC_OPERATION_DISPATCHER_ENABLED` | on | Without it, create requests are accepted and never complete. |
| `SPACE_SNAPSHOT_STORAGE_SWEEPER_ENABLED` | on | Does nothing without `SPACE_SNAPSHOT_BUCKET`. |
| `SPACE_ORPHANED_SANDBOX_RECONCILER_ENABLED` | on | |
| `SPACE_API_RECONCILER_DRY_RUN` | true | The orphaned-sandbox reconciler classifies and logs only until set to false. |
| `SPACE_API_RECONCILER_MAX_CLASSIFICATIONS_PER_MINUTE` | 60 | A larger value clamps to 300; `0` or a non-number keeps the default. |
| `SPACE_API_RECONCILER_MAX_ACTIVE_QUARANTINES`, `SPACE_API_RECONCILER_MAX_NEW_QUARANTINES_PER_SWEEP`, `SPACE_API_RECONCILER_MAX_QUARANTINE_PERCENTAGE` | 50, 20, 25 | Safety ceilings; `0` stops new quarantines. A larger value clamps to 500, 200 and 75 respectively. |
| `SPACE_API_RECONCILER_LOST_IDLE_SECS` | 300 | How long, in seconds, the row of an orphaned sandbox that nothing can restart must have been quiet before the orphaned-sandbox reconciler gives it up as lost (`failed`): its last command, access and use, its last lifecycle change and its active execution's last update all at least this old. It is a settling time, not a retention period: a row with any of them recent stays as it is rather than being quarantined, and once it is quiet a later sweep can give it up, within `SPACE_API_RECONCILER_MAX_LOST_PER_MINUTE`. A value below 300 is raised to 300 and one above 31622400 clamps to it; `0` or a non-number keeps the default. |
| `SPACE_API_RECONCILER_MAX_LOST_PER_MINUTE` | 60 | How many sandboxes the orphaned-sandbox reconciler gives up as lost per minute, apart from `SPACE_API_RECONCILER_MAX_CLASSIFICATIONS_PER_MINUTE`. The limit is per tick, and ticks start a minute apart: a write counts against the tick that made it, so writes late in one tick and early in the next can fall within the same 60 seconds. While it has budget left, a tick keeps listing further batches for up to 45 seconds. A larger value clamps to 10000, and a non-number keeps the default. `0` turns the lost outcome off: such sandboxes are then quarantined as before, under the repeated-observation grace, `SPACE_API_RECONCILER_MAX_CLASSIFICATIONS_PER_MINUTE` and the quarantine ceilings. With a limit above `0`, dry-run and live alike report at most this many sandboxes a minute as lost, dry-run without writing, and count the rest as `lost_rate_limited`; the next sweep reaches them. |
| `SPACE_GONE_NODE_QUEUE_GC_ENABLED` | on | |
| `SPACE_GONE_NODE_QUEUE_GC_DRY_RUN` | true | |
| `SPACE_TRANSIENT_LIFECYCLE_SWEEPER_ENABLED` | off | |
| `SPACE_TRANSIENT_LIFECYCLE_SWEEPER_TICK_SECS` | 60 | |
| `SPACE_TRANSIENT_LIFECYCLE_SWEEPER_DEFAULT_AGE_SECS` | 600 | Age before a row in a transient lifecycle state is retired, unless a per-state age below applies. |
| `SPACE_TRANSIENT_LIFECYCLE_SWEEPER_CREATING_AGE_SECS`, `SPACE_TRANSIENT_LIFECYCLE_SWEEPER_RESTORING_AGE_SECS`, `SPACE_TRANSIENT_LIFECYCLE_SWEEPER_SUSPENDING_AGE_SECS`, `SPACE_TRANSIENT_LIFECYCLE_SWEEPER_CHECKPOINTING_AGE_SECS` | default age | Per-state override; `0` disables that state. A `creating` row is left alone while its create's 300 s activation lease is live and for one more `creating` age after it expires; a create still running past both is failed, unless its VM is alive and its pod became routable, which its node's activation-completion receipt finishes. The default 600 s is comfortably past a live create's remaining work. A longer age only delays the cleanup: the sweep acts by the lease plus the age plus a sweep tick after the crash. A `restoring` row likewise waits one `restoring` age past the later of its restore lease and the activation lease of the wake driving it (300 s). |
| `SPACE_TRANSIENT_LIFECYCLE_SWEEPER_COMMAND_READY_PENDING_ENABLED` | off | Runs the sweeper's deadline for a Kubernetes create that returned before its guest answered: a `started` row still marked not command-ready 900 s after it started is probed. A guest that reports ready has its marker cleared. One whose runtime is reachable but whose readiness call fails or takes longer than 10 s is failed and its pod deleted, as is one still unreachable 3600 s after it started. The node's activation-completion receipt and a sandbox's first data-plane call clear the marker of a guest that came up, so only a row with no such evidence stays marked. Independent of `SPACE_TRANSIENT_LIFECYCLE_SWEEPER_ENABLED`. `1`, `true`, `True` or `TRUE` turns it on; anything else keeps it off. |
| `SPACE_TRANSIENT_LIFECYCLE_SWEEPER_RESTORING_EPISODE_DEADLINE_SECS` | 1800 | Bounds a `restoring` episode that client retries keep alive. Each retry renews the restore lease and the wake's activation attempt, so the wait above never ends. Past this many seconds since the claim that started the episode, a Kubernetes row whose active execution has no pod IP may be reverted to `suspended` anyway, provided its pre-restore snapshot proves the revert safe and its node doesn't report the VM alive. The revert's cleanup then deletes the pending pod and frees its node slot, and the next wake restores fresh. A row whose pod has an IP has finished its snapshot load and keeps the ordinary guards. It takes effect only past the `restoring` age as well. `0` turns it off. |
| `SPACE_ABANDONED_RESTORE_RETIREMENT_ENABLED` | off | API, cluster controller and internal API: whether a failed restore's rollback (API) and the transient-lifecycle sweeper's revert of an aged `restoring` row retire the abandoned restore's execution and delete its pod, and whether applying a node's rollback receipt for a restore (internal API) retires its execution as `replaced`, so a capture of that runtime is refused. The internal API does that only for a row still `restoring`, not an evacuation restore, whose execution the restore created, and whose restore selection is proven to choose a durable pre-restore snapshot. Off, the API and the sweeper revert only the lifecycle, the sweeper's cleanup refuses a restore pod that came up after its check, and the internal API retires a rolled-back restore's execution as `suspended`. Turn it on only once every API and internal-API replica refuses to route to a `restoring` sandbox, and turn it off before rolling back to replicas that don't. `1`, `true`, `yes`, `on` or `enabled` turns it on; anything else keeps it off. |
| `SPACE_RESTORE_DISPATCH_FENCE_ENABLED` | off | API and cluster controller, Kubernetes only: whether a user restore records on its execution that it hasn't sent its Wake yet, renewing that record every 10 s while its process is alive and clearing it, after confirming it still holds the restore, just before it sends the Wake; and whether a re-drive takes over a `restoring` sandbox whose record has gone 30 s without a renewal. Off, an owner that dies after claiming its execution and before its Wake blocks every re-drive of that sandbox for the restore's five-minute ownership window; on, the re-drive's claim takes it over 30 s after the owner's last renewal, and the dispatcher's re-drive comes once the operation's claim goes stale. A takeover never overlaps a Wake: the owner's last check and the takeover take the sandbox row lock, so the owner either sends its Wake first, and the restore keeps the full window, or finds the restore taken and sends none. A restore whose own pod's runtime already activated, and whose node reported it before the owner's check, was not taken: the owner still sends its Wake. Replicas may disagree while it rolls out: a restore with no record, or one an older replica re-drove, keeps the full window. Needs the `20261118221450` Postgres migration. `1`, `true`, `yes`, `on` or `enabled` turns it on; anything else keeps it off. |
| `SPACE_RUNTIME_UPGRADE_AT_ACTIVATION_ENABLED` | off | API and cluster controller, Kubernetes only: whether starting a stopped sandbox or resuming a suspended one first decides a runtime upgrade from the cluster execution environment policy and the certified edges in `runtime_environments`, and runs it through the node's `UpgradeRuntime` instead of a plain start or restore. A sandbox whose environment may not execute and has no edge to the cluster default is refused as stranded (412). Off, every start and restore proceeds as recorded, except in two cases: first, two activations settle on an upgrade a pod already carries before anything else — a resume that takes over a restore an earlier one left unsettled, whose pod still carries an upgrade from while the flag was on, and a start or resume that joins an attempt whose pod a replica with the flag on rendered with one; second, a Kubernetes restore of a checkpoint whose environment has `memory_retired = true` (once no kept pod upgrade remains to settle) never restores that checkpoint's memory (refusing with 412 when no certified `upgrade_edges` entry reaches the current default; when a certified edge exists, a user restore drops checkpoint memory inline when `SPACE_MEMORY_DROP_ENABLED` is on or answers a retryable 503 when `SPACE_MEMORY_DROP_ENABLED` is off — parking a fresh unplaced restore back in `suspended`, or expiring the restore lease on a placed or redriven `restoring` row — whereas a tokenless node-drain evacuation restore carries no user restore lease and fails with `FailedPrecondition` before checking `SPACE_MEMORY_DROP_ENABLED` — backing off after reverting a fresh claim from `suspended` back to `suspended` rather than treating it as converging or expiring a user restore lease, while keeping an already-`restoring` marked evacuation in `restoring` until `unretire` or `delete` — so on a reverted `suspended` row a user restore or wake can take over and convert it once `SPACE_MEMORY_DROP_ENABLED` is on and the drained node's `node_k8s` row is gone, or an operator can `unretire` a `deprecated` environment so the drain can restore it as recorded). Set it the same on every API and cluster-controller replica, since either may drive an activation, and turn it on only once every one of them runs this release: an older replica that reads the flag sends the decided upgrade on the Wake, which sandbox-manager refuses for a Kubernetes route identity, so its activations that decide an upgrade fail. Give both node-api's policy-mutation trust, which reading an upgrade's outcome (`GetRuntimeUpgrade`) needs. A decided upgrade boots in the activation's pod, through its `runtime-upgrade` checkpoint, so turn the flag on only once every worker's shim and sandbox-manager are from this release. Don't turn it on anywhere until two follow-ups are deployed too: the control plane storing each dispatched upgrade, with the worker and attempt it went to, so a takeover reads that worker's outcome before it activates anything (PR #2558 and PR #2570, then the change that writes it), and the worker keeping a runtime upgrade's outcome for seven days past the sandbox's local row, so a delayed retry after the node restages the sandbox never boots it twice (PR #2625). The two fail differently: an older shim passes the checkpoint through as a plain start, which sandbox-manager refuses, so the pod fails without booting anything; an older sandbox-manager ignores `stage_from` and `checkpoint_local_artifact_id`, so it may upgrade whatever copy of a suspended sandbox the node holds (see "Booting an upgrade in its pod" in [execution-environments.md](execution-environments.md)). Node publications populate `runtime_environments`, so until nodes on a build that publishes environment observations have reported, every move off an environment that may not execute is refused as stranded. Before rolling the API or the cluster controller back to a release that predates booting the upgrade in the pod, turn the flag off on every replica and wait until every pod carrying `space.pplx.net/runtime-upgrade-operation-id` runs a `started` sandbox and no sandbox is `restoring`: turning it off doesn't settle a pod whose upgrade may have retired its checkpoint, and an older control plane reads none of those annotations, so it would replace a failed upgrade pod a `restoring` sandbox kept with a plain restore pod. An upgrade pod deleted while its upgrade may run, by an eviction or a forced delete, leaves no annotation to check while its sandbox is still `restoring`, and pod deletion or expiry of a start's five-minute activation-attempt lease doesn't prove the worker's create or `UpgradeRuntime` has finished: wait out that lease and confirm on affected workers that kubelet has retired every upgrade pod with no container create or unretired `sandbox_runtime_upgrades` row (`'fenced'`, `'preserved'`, `'booting'` or `'verified'`) still running before rolling back the control plane, and follow the separate shim and sandbox-manager rollback barriers in "Booting an upgrade in its pod" and "Waiting on an attempt" in [execution-environments.md](execution-environments.md) before downgrading workers (older shims drop pod-UID attempt identity and older sandbox-managers ignore persisted attempt finality, abandonment and detached outcomes). `1`, `true`, `yes`, `on` or `enabled` turns it on; anything else keeps it off. See "Upgrading at resume and start" in [execution-environments.md](execution-environments.md). |
| `SPACE_RUNTIME_UPGRADE_RECONCILER_ENABLED` | off | Cluster controller: whether the `runtime_upgrade` loop drives runtime upgrade campaigns (`runtime_upgrade_campaigns`), moving each campaign's subjects off its source environment, paced by its per-cluster and, for sandboxes, per-node caps, and paused at its failure budget. Only campaign kinds with a driver in the controller are driven: template campaigns, which hold unless creates boot a twin's environment (`twins_not_booted`) and every worker reports that its template-manager reads twin metadata (`nodes_dont_read_twins`). On, the loop only reports a sandbox campaign, and returns an aborted campaign's in-flight items whose leases lapsed to pending. Off, the loop reads and writes no campaign table. `1`, `true`, `yes`, `on` or `enabled` turns it on; anything else keeps it off. See "Runtime upgrade campaigns" in [execution-environments.md](execution-environments.md). |
| `SPACE_RUNTIME_UPGRADE_ITEM_DEADLINE_SECS` | 1800 | Cluster controller: how long one campaign item's upgrade may take, from its lease, from 900 to 86400; a shorter value is raised to 900, to leave room for an upgrade's boot, backup and cleanup. Past it the item fails, counting against its campaign's failure budget, and its lease is released. `0` or a non-number keeps the default. |
| `SPACE_RUNTIME_UPGRADE_CUSTOM_KERNEL_TWINS_ENABLED` | off | Cluster controller, Kubernetes with `SPACE_ENVIRONMENT_PLACEMENT_GATE=on` (Direct holds template campaigns at `twins_not_booted`): whether template runtime-upgrade campaigns may twin releases that pin a non-stock SHA-256 guest kernel onto target environments that allow pinned guest kernels (`E1`+). Off, a campaign item for a custom-kernel or derived release fails closed without writing twin metadata or a twin `template_releases` row and counts against the campaign's `failure_budget` — pausing the campaign once failures reach `failure_budget`, while failed items under `failure_budget` stay recorded as `failed` rather than `skipped` as stock-kernel items complete. Turn it on only after workers run `node-ctl` and `node-manager` builds that stage the custom guest kernel alongside the target runtime. Turning this flag off stops creating new custom-kernel twins, while already-committed `E1` twins stay bound and moving `default_environment_ref` back to `E0` doesn't stop creates from selecting an `allowed` `E1` twin for a build that has no release bound to `E0`: before moving `default_environment_ref` for a rollback, verify that every affected build resolves to a release the rollback target can run, and stop the rollback if any build still resolves to an `E1` twin. `1`, `true`, `yes`, `on` or `enabled` turns it on; anything else keeps it off. |
| `SPACE_FIREWALL_RULES_CONTROLLER_ENABLED` | off | Cluster controller: whether the elected replica runs the firewall rules rollout loop, which drives the unfinished rollout's canary and rolling steps and queues `FirewallRulesChanged` wakeups. Completing a rollout also moves every other live worker on the previous adopted revision, or with no assignment, to the new one, unless it's on it already, and wakes it, reviving a held trigger. The API queues them too, whatever this setting, when an abort moves the workers a rollout issued to back to the adopted revision. Off, it touches no table and the settings below aren't read. Every replica reads them at startup, before leader election: a value other than `1`, `true`, `yes`, `on`, `enabled` or their negatives, a timing that isn't a positive whole number, or a broken timing rule fails startup naming the setting; blank reads as unset. Their defaults suit test and experimental clusters; no production values are approved. Turn it on only where every reader and rollback target of the reconcile queue decodes `FirewallRulesChanged` and the control plane is disposable. Kind only: `infra/space/cluster` refuses it. |
| `SPACE_FIREWALL_RULES_CONTROLLER_TICK_SECS` | 5 | Seconds between ticks. |
| `SPACE_FIREWALL_RULES_CONTROLLER_LEASE_SECS` | 60 | How long a claim holds its targets, at most 3600. It should cover handling `ACTIVE_LIMIT` of them in turn. |
| `SPACE_FIREWALL_RULES_CONTROLLER_FIRST_CHECK_IN_SECS` | 30 | When an issued target's first check falls due. |
| `SPACE_FIREWALL_RULES_CONTROLLER_ACTIVE_LIMIT` | 2 | The targets a rolling rollout may have leased, or issued and not yet proved. |
| `SPACE_FIREWALL_RULES_CONTROLLER_REVISIT_IN_SECS` | 30 | How long after asking, waiting or retrying a check is next due. An ask, or a wait on an answer that can't settle the check yet (one still settling, or a verdict from a round asked before issuance or the rollout's last resume), falls due sooner if its round is to be asked again sooner. That round, asked t after issuance or the last resume, is asked again once it is t minus `FIRST_CHECK_IN_SECS` plus 10 s old, kept between 10 s and 160 s, so re-asks made when due double from 10 s; if it was asked past the attempt deadline, once it is 300 s old. |
| `SPACE_FIREWALL_RULES_CONTROLLER_ATTEMPT_DEADLINE_SECS` | 600 | Past this long after issuance, or the rollout's last resume, each re-ask charges an attempt, and so does each lease that finds the node's trigger held. |
| `SPACE_FIREWALL_RULES_CONTROLLER_MAX_ATTEMPTS` | 3 | Charged leases, lapsed ones included, after which an unproven target fails. |
| `SPACE_FIREWALL_RULES_CONTROLLER_PROOF_MAX_AGE_SECS` | 600 | How recently an answer's round must have been asked to count. Must exceed 300 plus `REVISIT_IN_SECS`. |
| `SPACE_FIREWALL_RULES_CONTROLLER_OFFLINE_SKIP_AFTER_SECS` | 0 | How long a rolling rollout's target may stay offline, never issued the revision, before completion skips it; `0` turns skipping off, and anything but a whole number from 0 to 86400 refuses to start. Offline is unreachable, or a status past its `stale_after`, counted from that `stale_after`, or from the node's registration if it never published one; a fenced or unregistered node's target is skipped as removed instead, as before. Only completion skips, judged at its read of the targets, and only a target never issued: one issued before its node went dark, and a canary, still hold the rollout until they prove, their node is removed, or an operator aborts. Completion skips none while more than a tenth of the rollout's targets (at least one) would be skipped as offline, or while fewer than half its registered, unfenced targets, done ones included, are online, which reads as a status outage rather than dead nodes; a node a drain hasn't fenced, or whose registration is kept in `deleted`, counts as registered. A target unissued and offline past the cutoff since before the rollout started, on a Kubernetes node whose Node object has since left the cluster controller's Node cache, is dormant: a replaced worker's leftover registration. Completion skips dormant targets outside both guards, which judge only the other targets, so leftover registrations from replaced workers can't hold every rollout; a partition, an API server or status outage, or a revision that cuts nodes off leaves the Node objects in place, so it makes no target dormant unless something later replaces those nodes and deletes their Nodes, at which point they are gone; and completion skips none as dormant until that cache has listed the Nodes, or while it lists none. A skipped target is left pending with a `last_error` saying it was skipped offline or dormant, counts in `Skipped`, and is moved to the rollout's revision and woken, so it applies it when it returns; the controller logs the counts, at `warn` when it skipped any as offline. A node that's down can miss that wakeup, which is dead-lettered after its deliveries fail; a dormant target's is dead-lettered at once, since its Node is missing from the Node cache, even for a worker that's back but that a lagging cache still misses. So turn this on only where every worker's node-ctl refetches its assignment on its own (`SPACE_NODECTL_FIREWALL_RULES_REFETCH_SECS` not `0`). The controller can't see that node-ctl setting, so it doesn't check it: with refetch off, a skipped worker whose last fetch came before completion moved it keeps its previous rules until node-ctl restarts or another wake reaches it. 600 is a reasonable value: past node-ctl's publication interval and a control-plane restart. |
| `SPACE_ENVIRONMENT_PLACEMENT_GATE` | off | API and cluster controller: `off`, `shadow` or `on`. `on` places work bound to an execution environment only on nodes whose published environments list it as usable, E0 work included; unbound work is never refused. On Direct that's fresh, complete evidence (and for create or warm-pool placement of work bound to an environment that allows pinned guest kernels, a pinned non-stock SHA-256 guest kernel must also appear in `node_artifact_components` on a worker that either lists the target environment itself in `usable_environment_refs`, or lists a sibling compiled environment sharing the same runtime release digest in `usable_environment_refs` while its published observation records the target environment as policy-allowed; Direct restore continues to require `usable_environment_refs`); on Kubernetes, a bound pod requires the node label node-ctl writes for its environment. `shadow` places as `off` and reports what `on` would refuse (`environment_placement.would_refuse` on Direct, `environment_placement.running_pods` on Kubernetes). On Kubernetes, a `runtime-upgrade` pod requires its upgrade's target, so `on` runs whether `SPACE_RUNTIME_UPGRADE_AT_ACTIVATION_ENABLED` is on or off. A value other than `off`, `shadow` or `on` fails startup. On Kubernetes, `on` also needs this release's node-ctl and template manager on every sandbox node: together they honor the `template-environment-write-*` node annotations through which the cluster controller asks nodes for a gated warm pool's build. Against an older node-ctl, no node pre-pulls a gated pool's build, so its pods pull at start. That node-ctl still publishes the partition presence labels bound pods prefer, but labels an adopted legacy build with the legacy partition rather than its binding's, so that build attracts pods requiring the initial environment rather than its own environment's. Set it the same on every API and cluster-controller replica, since either may place a create or a restore. Before rolling either back to a release that refuses `on` on Kubernetes, set `shadow` on every API and cluster-controller replica: an older replica fails startup with `on`, so a rollout under `maxUnavailable: 0` stalls. A release that refuses `on` only while `SPACE_RUNTIME_UPGRADE_AT_ACTIVATION_ENABLED` is on needs the same unless resume-time upgrades are off on every replica. See "Placing work by environment" in [execution-environments.md](execution-environments.md). |
| `SPACE_STUCK_SNAPSHOT_REAPER_ENABLED` | off | |
| `SPACE_MEMORY_DROP_ALLOW_ENDPOINT_OVERRIDES` | off | API and cluster controller: whether a memory drop (`SPACE_MEMORY_DROP_ENABLED`) or the restore-time memory-drop coverage check on `PUT /admin/api/v1/runtime-environments/{environment_ref}/memory` accepts a suspend artifact whose storage location overrides the object-store endpoint with an `https://` one (`endpoint=` in the location), as S3-compatible storage does. The drop signs its object requests with the API's or controller's credentials and sends them to that endpoint, and a node chose the location when it registered the backup, so off, `retire` treats such a sandbox as uncovered and a drop refuses such an artifact (`endpoint_override`). A plain `http://` endpoint needs `SPACE_MEMORY_DROP_ALLOW_PLAINTEXT_ENDPOINTS` instead. Turn it on only where every node that registers backups is trusted with the control plane's object-store credentials. Set it the same on every API and cluster-controller replica. `1`, `true`, `yes`, `on` or `enabled` turns it on; anything else keeps it off. |
| `SPACE_MEMORY_DROP_ALLOW_PLAINTEXT_ENDPOINTS` | off | API and cluster controller: whether a memory drop copies or `PUT /admin/api/v1/runtime-environments/{environment_ref}/memory` counts as covered a suspend artifact whose storage location names a plain `http://` endpoint, for local S3-compatible storage such as the Kind object store. On, the drop sends its signed object requests to that endpoint without TLS, so anything on the path can read them; use it only on a local or otherwise trusted network. Off, `retire` treats such a sandbox as uncovered and a drop refuses such an artifact (`plaintext_endpoint`). It allows `https://` endpoint overrides too, as `SPACE_MEMORY_DROP_ALLOW_ENDPOINT_OVERRIDES` does. Set it the same on every API and cluster-controller replica. `1`, `true`, `yes`, `on` or `enabled` turns it on; anything else keeps it off. |
| `SPACE_MEMORY_DROP_ENABLED` | off | API and cluster controller, Kubernetes only: whether `POST /admin/api/v1/sandboxes/{id}:drop-memory` (`space-admin-cli sandbox drop-memory`) drops a `suspended` sandbox's memory, whether `PUT /admin/api/v1/runtime-environments/{environment_ref}/memory` (`space-admin-cli runtime env memory`) accepts `action: "retire"` (`DISK_PINNED_RESTORE_SUPPORTED` is currently `false`, so `retire` still answers 409 until disk-pinned suspended cold boot lands; `unretire` remains available while the environment stays `deprecated`, even with this switch off), whether inline Kubernetes restore-time memory drop runs for `memory_retired` environments, and whether the API and cluster controller initialize their S3-backed `MemoryDrop` handles. Off, `:drop-memory` and `PUT .../memory` with `action: "retire"` answer 503, a user-owned inline restore of a memory-retired environment refuses with 412 when no certified `upgrade_edges` entry reaches the current default or answers a retryable 503 when a certified edge exists (parking a fresh unplaced restore back in `suspended`, or expiring the restore lease on a placed or redriven `restoring` row, whereas a tokenless node-drain evacuation restore carries no user restore lease and fails with `FailedPrecondition` before checking this switch — backing off after reverting a fresh claim from `suspended` back to `suspended` rather than treating it as converging or expiring a user restore lease, while keeping an already-`restoring` marked evacuation in `restoring` until `unretire` or `delete` — so on a reverted `suspended` row a user restore or wake can take over and convert it once this switch is on and the drained node's `node_k8s` row is gone, or an operator can `unretire` a `deprecated` environment), and a cluster controller with it off fails any drop operation it claims. On, the API checks eligibility and enqueues a `drop_sandbox_memory` operation, and the cluster controller (or an inline Kubernetes restore under its active restore lease, running in a detached background task bounded by 600 s so a short `ready_timeout` answers a retryable 503 `RestoreInFlight` without cancelling the conversion) stages an unowned `snapshot_storage_locations` row for the destination prefix, copies the suspend artifact's rootfs object server-side into a new disk artifact with its own version 2 `metadata.json`, then in one transaction registers that disk and repins the sandbox to it (refreshing the staged location on each lease renewal; `snapshot-storage-sweeper` marks unowned staged locations in `SPACE_SNAPSHOT_BUCKET` orphaned after an hour without renewal, and a restore-time drop re-verifies `memory_retired` and the certified upgrade edge to the live cluster default at commit so a concurrent `unretire` or uncertified default switch aborts the commit while keeping any newly staged prefix un-orphaned for a later retry on the same pin, or for `snapshot-storage-sweeper` to expire after an hour in `SPACE_SNAPSHOT_BUCKET` if the pin moves). For an offline drop the controller holds the sandbox's restore lease as a seal, renewed during the copy and lifted at the commit, without moving its lifecycle: while sealed, a restore, start or wake waits for the seal to clear (a live drop holds the seal until its copy ends, and a seal a dead drop left lapses within a minute), and a delete or fork of the sandbox answers a retryable error. A drop request for a sandbox another drop holds, or one a fork is running from, answers a retryable 503. The sandbox stays `suspended` with its lifecycle clock untouched, the disk snapshot carries its source full snapshot's timestamp, and its full suspend snapshot stays ready and attached, so an operator can repoint the sandbox back to it. Eligible means unplaced, unencrypted, pinned to a durable full suspend snapshot that's its newest full snapshot, with no queued or running fork, on a node that's gone: neither its target node nor the node its last pod ran on is registered. A sandbox a node still holds isn't eligible. The drop request answers 202 once the operation is enqueued, before the cluster controller reads the suspend artifact, so check the operation's result: a suspend artifact whose `metadata.json` isn't version 1 or 2, lacks a recorded rootfs size, or has other fields the projection can't vouch for (an unknown rootfs diff format, missing execution metadata including version 1 without execution data, another pin's artifact id), or whose location names an object-store endpoint `SPACE_MEMORY_DROP_ALLOW_ENDPOINT_OVERRIDES` or `SPACE_MEMORY_DROP_ALLOW_PLAINTEXT_ENDPOINTS` doesn't allow, fails the operation with a conflict naming the reason and leaves the sandbox as it was, and so does a full snapshot of another artifact registered during the copy that outranks the pinned one (`newer_full_snapshot`). An object-store failure retries. Restore, start and wake of a dropped sandbox answer a retryable 503 until a suspended sandbox can boot from a disk on a new node, and restore-source selection, failed-restore revert and the runtime population gate don't read a disk-pinned suspended sandbox yet, so leave the switch off until they do. Before the `20261124192451_runtime_environment_states_memory_retired` migration runs, policy reads treat every environment as `memory_retired = false` and any `PUT .../memory` write that reaches the store answers 503. Set it the same on every API and cluster-controller replica, and turn it on only once every replica runs this release and both the `20261124184807_sandboxes_keep_suspended_restore_lease` and `20261124192451_runtime_environment_states_memory_retired` migrations have been applied: an older API can't read `memory_retired` or the operation kind, an older cluster controller doesn't claim it, and without the restore-lease migration the database clears the restore lease on every write to a `suspended` row, the seal's own included, so no drop could hold one. Apply the migrations before the images, as the migrate Job does. Turning it back off doesn't change sandboxes already dropped. A rollback below this release lets a restore claim take a dropped sandbox, which then renders a full restore of a disk pin, so before rolling back, move any `blocked` memory-retired environment back to `deprecated`, unretire every memory-retired environment (`PUT /admin/api/v1/runtime-environments/{environment_ref}/memory` with `{"action": "unretire", ...}`), turn `SPACE_MEMORY_DROP_ENABLED` off on every API and cluster-controller replica so the API accepts no new drops and a cluster controller fails any already-queued drop it claims with `memory_drop_disabled` without sealing or copying (do this before rolling binaries back so an older controller without staged-location adoption never runs a drop against an unowned staged prefix), confirm that every already-running `drop_sandbox_memory` attempt and live suspended seal has finished or lapsed (`unretire` fences restore-time drops, whereas an in-flight offline drop commits under its seal without checking `memory_retired` and could otherwise re-pin a sandbox after your inventory), and only then take the rollback inventory and repoint each dropped sandbox to the newest ready full snapshot of its retained artifact or delete it (the operation's `retained_snapshot_id` names that snapshot as of the commit; a later backup of the same artifact can supersede it). A drop operation that finds the sandbox already dropped (a retry after its own commit, or a second request queued behind the first) succeeds with no controller response, so no `retained_snapshot_id` or artifact ids; for that sandbox, use its newest ready full snapshot whose location isn't orphaned, by timestamp and then id: the commit checked that it belonged to the retained artifact, and only a backup registered since can displace it. An older API also can't parse a `drop_sandbox_memory` operation record, so reading that operation, or listing a page of operations that includes it, fails there: before rolling the API back, wait until every such operation has finished and its record has been deleted, seven days after the request; the down migrations that drop `snapshots.written_off_node` and `runtime_environment_states.memory_retired` refuse while an unplaced sandbox is still pinned to a disk it marks or any environment is still marked `memory_retired`. Needs `s3:GetObject`, `s3:PutObject` and `s3:AbortMultipartUpload` on the snapshot bucket (a rootfs past the single-copy limit copies as a multipart upload), from the default AWS credential chain. `1`, `true`, `yes`, `on` or `enabled` turns it on; anything else keeps it off. |
| `SPACE_SUSPENDED_EXECUTION_REAPER_ENABLED` | off | Runs dry by default. |
| `SPACE_STUCK_CONTAINER_CREATING_GC_ENABLED` | off | |
| `SPACE_STUCK_CONTAINER_CREATING_GC_MAX_DELETES_PER_MINUTE` | built-in | |
| `SPACE_WARM_POOL_ORPHAN_GC_ENABLED` | off | Runs dry by default. |
| `SPACE_WARM_POOL_UNSCHEDULED_WARMING_TIMEOUT_SECS` | off | Cluster controller: turns on a shorter reap timeout, in seconds from 10 to 600, for unscheduled warm-pool slots that the scheduler marked `PodScheduled=False` with `reason=Unschedulable`; a shorter positive value clamps up to 10, a larger value clamps to 600, and unset, `0` or a non-number leaves it off (logging a warning on non-numeric values). Queued `Pending` pods without an `Unschedulable` verdict, scheduled booting pods, and warming rows not yet observed in the pod cache keep the full 600 s warming timeout. |
| `SPACE_ORPHANED_RESTORE_POD_GC_ENABLED` | off | |
| `SPACE_ORPHANED_RESTORE_POD_GC_TERMINAL_PODS` | off | Also deletes `Succeeded` or `Failed` sandbox pods outside the warm pool whose sandbox was deleted, or is `suspended` with no active execution: the pods an idle or timeout delete or suspend leaves behind. Takes effect only with `SPACE_ORPHANED_RESTORE_POD_GC_ENABLED`, and only reports while `SPACE_ORPHANED_RESTORE_POD_GC_DRY_RUN` is on. |
| `SPACE_ORPHANED_RESTORE_POD_GC_RUNNING_PODS` | off | Also deletes running or pending sandbox pods outside the warm pool whose sandbox row is gone, once they are older than `SPACE_ORPHANED_RESTORE_POD_GC_RUNNING_POD_MIN_AGE_SECS`: the pods a delete that never reached them leaves behind. Restore pods keep their own rules. Each tick then reads every sandbox pod in the cache. Takes effect only with `SPACE_ORPHANED_RESTORE_POD_GC_ENABLED`, and only reports while `SPACE_ORPHANED_RESTORE_POD_GC_DRY_RUN` is on. |
| `SPACE_ORPHANED_RESTORE_POD_GC_RUNNING_POD_MIN_AGE_SECS` | 900 | How old, by creation time, a running pod must be before `RUNNING_PODS` considers it; `THRESHOLD_SECS` applies on top. Seconds; a value above one day clamps to it, and `0` or a non-number keeps the default. |
| `SPACE_ORPHANED_RESTORE_POD_GC_DRY_RUN` | true | Classifies and reports orphaned restore pods without deleting them. Only `0`, `false`, `False` or `FALSE` turns it off; any other value keeps it on. |
| `SPACE_ORPHANED_RESTORE_POD_GC_INTERVAL_SECS`, `SPACE_ORPHANED_RESTORE_POD_GC_TICK_BUDGET_SECS` | 60, 45 | Tick cadence and per-tick time budget. A budget at or above the interval lets ticks run back to back. Seconds; a value above one day clamps to it, and `0` or a non-number keeps the default. |
| `SPACE_ORPHANED_RESTORE_POD_GC_THRESHOLD_SECS` | 300 | How long a pod must stay superseded before it's deleted. Seconds; a value above one day clamps to it, and `0` or a non-number keeps the default. |
| `SPACE_ORPHANED_RESTORE_POD_GC_MAX_DELETES_PER_MINUTE` | 60 | Orphans acted on per rolling minute. A larger value clamps to 600; `0` or a non-number keeps the default. To stop deletions, use `DRY_RUN` or `ENABLED`. |
| `SPACE_ORPHANED_RESTORE_POD_GC_BATCH_SIZE` | 500 | Sandbox rows looked up per query. A larger value clamps to 5000; `0` or a non-number keeps the default. |
| `SPACE_ORPHANED_RESTORE_POD_GC_TEARDOWN_STUCK_AFTER_SECS` | 300 | How long a pod may stay terminating before it's reported as a stuck teardown. Seconds; a value above one day clamps to it, and `0` or a non-number keeps the default. |
| `SPACE_RECONCILE_QUEUE_GC_ENABLED` | off | Needs AWS: it calls EC2 `DescribeInstances`, at `AWS_ENDPOINT_URL_EC2` when that is set. |
| `SPACE_ORPHANED_NODES_ENABLED` | off | Needs AWS. |
| `SPACE_ORPHANED_NODES_FORCED_DRAIN_ENABLED` | `false` | When on alongside `SPACE_ORPHANED_NODES_ENABLED`, `SPACE_NODE_DRAIN_ENABLED`, `SPACE_DRAINED_NODE_TERMINATOR_ENABLED` and `SPACE_NODE_DRAIN_TERMINATOR_KIND=aws` while `SPACE_DRAIN_V2_ENABLED` is off, lets `orphaned_nodes` start a v1 `forced` drain (`drain_engine IS NULL`) on an undrained, non-empty Kubernetes worker whose Node has been absent past the 10-minute grace, returns NotFound on a direct Node GET, and has a recorded `node_k8s.instance_id` listed `terminated` in EC2. Workers with `instance_id IS NULL` or an instance EC2 doesn't list stay parked. Has no effect while `SPACE_DRAIN_V2_ENABLED` is on, since v1's drain writers don't run then. Before turning `SPACE_DRAIN_V2_ENABLED` on, turn this off on `space-cluster-controller` (keeping `SPACE_DRAIN_V2_ENABLED` off there so v1's drain writers keep running) and wait until every controller replica running with it on has exited before checking for outstanding v1 drains (see `SPACE_DRAIN_V2_ENABLED`). |
| `SPACE_LOST_STARTED_SANDBOXES_ENABLED` | off | Marks a `started` sandbox `failed`, with `sandbox_lost` and `sandbox_failed` events, once its started recovery failed with no snapshot that restores it without a rollback and its node is gone. Gone means the node row is deleted, or all three of these agree: the Kubernetes Node has been absent from the controller's reflector for at least 10 minutes, EC2 has no live instance under the Node's name, and a direct Node GET returns NotFound. EC2 is looked up by private DNS name, so on a cluster whose Node names aren't EC2 private DNS names it finds nothing and only the two Kubernetes checks protect a live node. Wakes on a sandbox marked lost get the terminal-lifecycle rejection instead of retrying recovery. Needs AWS for the EC2 check. A registered node in any drain phase is left to the drain. |
| `SPACE_DRAIN_V2_ENABLED` | `false` | Lets `:drain {engine: v2, hold_seconds}` start a drain the node runs itself (API). The node is sealed against VM activations, every resident but a running or stopped sandbox is made durable elsewhere, and running sandboxes keep running until the drain's deadline, `hold_seconds` after its start; from then on the cluster controller asks the node to evacuate on every call, and it suspends them and makes them durable too. The deadline is read by the database clock on each tick, so while no controller calls the node it holds where it is. The cluster controller refuses to start with the flag on unless `SPACE_NODE_DRAIN_ENABLED`, since the node drain runs the v2 loop; set it on both. A v2 drain doesn't move a stopped sandbox, and never terminates a node that holds one: `:drain {engine: v2}` is refused with a `409` (`code` `drain_v2_stopped_sandboxes`, with the count) while the node's own preview lists a sandbox that is stopped (when the preview can't be read the drain starts unchecked); the API refuses a stop, a kill or a rollback without restart of a sandbox on a node with a v2 drain recorded, its cancel pending included, with a `503` and `Retry-After`, following the node's recorded drain rather than the flag; and a stopped sandbox that appears anyway (on Kubernetes, a stop that raced the API's check) is reported pending, so the drain never reaches `drained` and `:terminate` is refused. To clear one, delete the sandbox, or undrain the node, start the sandbox and drain again. With the flag on, v1 and v2 drains never run together: the API refuses every v1 `:drain` with a `409` (`code` `drain_v1_refused_while_v2_enabled`), and the cluster controller runs none of v1's drain writers (its node-drain loop and the drained-node terminator, and with them the restore of sandboxes a v1 drain evacuated); set the flag on the API and the controller alike. Turn it on only once every worker's node-api and sandbox-manager serve `DrainNode`, with `SPACE_ORPHANED_NODES_FORCED_DRAIN_ENABLED` off on `space-cluster-controller` and every controller replica that ran with it on already stopped (while `SPACE_DRAIN_V2_ENABLED` remains off on the controller so v1's drain writers keep running; running or dormant instances can differ in release or settings during a deployment, and an older or unrolled controller replica with `SPACE_ORPHANED_NODES_FORCED_DRAIN_ENABLED` on can still start a v1 `forced` drain after the check), with no node in a v1 drain (a `drain_phase` of `draining`, `drained` or `terminating` with no `drain_engine`, a `drained` node kept from termination included: undrain such a node, or `:terminate` a `drained` one, and wait until no such row remains) and no sandbox still waiting to be restored after one (none carries `evacuation_restore_target`). The same must hold before a cluster controller already running with it on is upgraded from a build that still ran v1's drain writers with the flag on. Turn `SPACE_DRAIN_V2_ENABLED` on in the API and turn `SPACE_ORPHANED_NODES_FORCED_DRAIN_ENABLED` off on the cluster controller first (keeping `SPACE_DRAIN_V2_ENABLED` off on the controller so v1's drain writers stay active), wait until every API replica runs with `SPACE_DRAIN_V2_ENABLED` on and every controller replica that ran with `SPACE_ORPHANED_NODES_FORCED_DRAIN_ENABLED` on has exited, verify no v1 drain or `evacuation_restore_target` remains, and only then turn `SPACE_DRAIN_V2_ENABLED` on in the cluster controller: an API replica with `SPACE_DRAIN_V2_ENABLED` off or a controller replica still running with `SPACE_ORPHANED_NODES_FORCED_DRAIN_ENABLED` on can start v1 drains, which a cluster controller with `SPACE_DRAIN_V2_ENABLED` on doesn't advance. While the cluster controller runs with it on, a v1 node's `:terminate` is still accepted but nothing finishes it: the node stays `terminating`, which `:undrain` doesn't accept. Turning it off starts v1's writers again when the cluster controller next starts. Before turning it off, undrain every v2 drain and let its cancel finish: off, the API accepts v1 drains again, which must not run beside a v2 one. A drain suspends a running sandbox the way an idle auto-pause does and restores nothing: a client brings it back as after an idle suspend, a native client with `:wake` (a sandbox whose policy doesn't wake on access, the native default, answers `409` `sandbox is suspended, not running` with a `wake` hint) and an ECW client with `connect`. The first release drains clean nodes only: a node whose preview lists a quarantined sandbox, one whose cleanup failed, or a phantom holder won't reach `:terminate`. The v2 loop runs wherever the node drain does, so a v2 drain started before the flag was turned off is still drained or cancelled. Once `:terminate` has moved a node to `terminating` and its fresh report is clean, the cluster controller releases the suspended rows still pinned to it whose wake it can prove restores the same capture elsewhere, and retires their executions on it, before the fence (a wake that loads the catalog's selection restores that capture; one that instead reuses the restore storage URI on the pod of an execution still active under another node's name, or under none, loads that URI); a drain alone releases none, so an undrain before `:terminate` leaves every pin and execution as it was, and one after `:terminate` restores none of those released (see [A v2 node drain that waits](troubleshooting.md#a-v2-node-drain-that-waits)). It terminates a node only with the `aws` terminator (`SPACE_NODE_DRAIN_TERMINATOR_KIND=aws`): after `:terminate`, which moves a `drained` node to `terminating` without asking it, the loop makes one fresh `DrainNode` call, and only on a report with nothing pending or blocked whose every finished sandbox no longer needs the node (a suspended one only once a user wake would restore exactly its reported artifact from the catalog, or another full capture, the same one both of a wake's selections load at a usable storage location, with the reported one durable too while the sandbox lives on another node with nothing active), and with nothing naming the node, fences the node's recorded instance (`drain_status.terminate_instance`). A failed or non-empty fresh report returns the node to `drained` with why in `drain_last_error`; a reference that still names the node keeps it `terminating`, with `terminate held: ...`, until it clears or the node is undrained. After the fence, while neither a dispatch nor a named termination observation for the fenced instance is recorded and EC2 lists the instance in a state other than `shutting-down` or `terminated`, it reads Auto Scaling's lifecycle of exactly that instance. On `InService` or `Standby` it asks Auto Scaling to terminate the instance, with the capacity decrement the drain requested, and records `dispatched_at` once accepted. On `Terminating`, `Terminating:Wait`, `Terminating:Proceed` or `Terminated` it records `dispatched_at` without sending. Any other lifecycle, an instance Auto Scaling doesn't list, or a failed read waits. A dispatch recorded without sending sends no decrement of its own, and the loop can't tell why Auto Scaling was already terminating the instance, so the group's desired capacity depends on what started the termination: an earlier request of this drain that was accepted with its answer lost carried the decrement the drain requested (`replace_after_terminate: false`); a scale-in had already lowered desired capacity; a replacement Auto Scaling started itself (after a failed health check, for example) keeps it, and the group may launch a new instance; another caller's termination request lowered it or not, as that caller chose. Only in the first was this drain's own decrement sent. Check the group's desired capacity before lowering it by hand. Once this generation records EC2's `terminated` for the exact fenced instance (`terminated_observed_at` and `terminated_observed_instance`), later answers cannot reopen dispatch. An unnamed legacy timestamp counts only when EC2 no longer lists the instance. Without `dispatched_at`, let-go requires a stale heartbeat and a Kubernetes Node that is either gone or names the fenced instance in its `providerID`. With `dispatched_at`, deletion requires the Node to be gone, a stale heartbeat, a matching registered instance and Kubernetes UID, and the same generation, fence, dispatch and termination record under lock. If a row or execution still names the node, the loop lets it go instead of deleting it; otherwise it deletes the row without a tombstone. With `kube-delete` or `noop`, the v2 loop makes no EC2 or Auto Scaling calls, writes no new fence and cannot learn of a new termination. A fence written under `aws` still blocks `:undrain`, and the same guarded cleanup can finish only if this generation already recorded `terminated` by name for that fence. An unfenced `terminating` node waits and can still be undrained. If a dead node cannot answer its drain or cancel and the loop lacks proof of termination, see the guarded manual let-go in [A v2 node drain that waits](troubleshooting.md#a-v2-node-drain-that-waits), which needs a cluster administrator's approval first. A v2 node whose heartbeat is stale and whose instance EC2 says is `terminated` outside the drain is let go: its drain columns are cleared, the trace goes to `drain_last_error`, and the gone-node loops handle it as any crashed node. A v2 drain is refused on a node whose EC2 instance isn't recorded, since the drain terminates and asks EC2 about that instance. Turn it on only once every API and cluster controller replica runs a version with drain v2 and that version is the rollback target: a cluster controller without drain v2 doesn't read `drain_engine`, and would drive a v2 drain as a v1 drain. Roll back below that version only with no v2 drain in flight. The read-only readiness check (`GET /admin/api/v1/nodes/{node_id}/drain-v2-preview` on a shared API host or `GET /v1/nodes/{node_id}/drain-v2-preview` on a dedicated admin host; in the console, Check v2 drain readiness) works with the flag off. A missing full node evidence receipt means UNKNOWN, never CLEAN. Evidence the API rejects because it can't establish readiness answers `200` with the verdict `unknown`, the typed reasons, and `reason` naming the first rejected code, which the legacy `blocked` list also names first, before the node's own entries, unless the API's final database read then fails, which answers that read's `500` or `503`. It comes from the node's receipt (incomplete orphan inventory coverage or invalid evidence) or from the control-plane snapshot (an invalid row or the node's Kubernetes name or UID not recorded). The API logs one warn line for each side whose evidence it rejected (`source=node` or `source=postgres`). A node that gives no usable evidence answers `503` with `refusals` and no `Retry-After`: `node_unreachable` (not reached, or no answer in time), `node_report_missing`, or `node_preview_failed` (the node failed the preview, its `orphan_inventory_incomplete` signal included). A failed preview carrying the node's `recheck_required` signal answers `409` with `node_preview_failed`, and a node busy with another preview `503` `node_busy` with `Retry-After`. The check never answers `502` or `504`, which an edge proxy in front of the console may replace with its own page. CLEAN is a dated check for blockers to starting a drain, not permission to terminate. See [A v2 node drain that waits](troubleshooting.md#a-v2-node-drain-that-waits). |
| `SPACE_DRAIN_V2_MAX_EVACUATING_NODES` | 4 | The most nodes v2 drains evacuate at once (API). A v2 drain's start takes one of these slots, under a lock every start takes, or is refused with a 409 (`code` `drain_v2_evacuation_cap`, with `Retry-After`). It keeps the slot for its whole drain, its hold included: while it is `draining`, and after an undrain until its cancel finishes on the node. To free one sooner, shorten a drain in flight with `:drain {engine: v2, hold_seconds: 0}`, or undrain one. A value from 1 to 1024; any other fails the API's start while drain v2 is on. |
| `SPACE_DRAIN_NODE_WINDOW` | 8 | On each sandbox worker, the most sandboxes v2 drain suspends and publications (an unpinned suspended sandbox's snapshot) may hold at once, each from its start until the upload of the pin it leaves ends (sandbox-manager). Paused VMs start first, then started ones, then the work that holds no VM (an unpinned suspended sandbox's snapshot publication, the retry of a pin's upload). Within each of those three, work whose last attempt in this drain failed starts after work with no recorded failure, so work that keeps failing fast can't take the last slot ahead of work with no recorded failure on every call. Ties go by sandbox id, failed work included: of two pieces of failed work in one tier, the one with the lower id can fail fast and take the slot again on every call. Work in an earlier tier that keeps failing also stays ahead of every later tier. A suspend starts only while the cache disk has room for the guest's memory above the floor disk admission keeps free. The rest wait, reported `pending`: `MOVING`, the reason naming the window slot or the disk room they wait for, except a held running sandbox's or a refused VM's pin upload, which waits under that sandbox's `HOLD` or `EXTERNAL` entry (whose reason says when that upload holds a window slot). A pinned artifact still without a durable copy holds a slot while its upload job is queued or running; once that job has failed, the drain's retry of the upload needs a slot again. Uploads of a sandbox's other artifacts (named snapshots, superseded ones) take none. With the idle auto-suspend scheduler's 8 beside it, 8 keeps those two callers' suspends below node-manager's default Filesystem lane limit of 20 arrivals; a value above 12, however large, which with the scheduler's 8 would pass that limit, is lowered to 12. Other callers share that lane (a caller's suspend or snapshot, snapshot rollbacks and restores, rootfs sends and receives, a sandbox instance's creation, a guest sync), so a burst of them can still fill it; a suspend the lane refuses is rolled back, and the drain starts it again on its next call, reporting the failure as the sandbox's pending reason. A non-positive value or a non-number keeps the default. |
| `SPACE_DRAIN_RETAIN_PAUSED_CAPTURE` | `false` | On sandbox-manager, record the original generation at publication for every plaintext Kubernetes node-local suspend, including explicit and idle requests. Drain, idle suspend and generation-owned teardown protect unresolved resident captures and can retry the same fenced artifact, not discard it. Enable only after all workers support the hold. Records survive disabling; see [rollout and rollback](troubleshooting.md#a-v2-node-drain-that-waits). |
| `SPACE_NODE_DRAIN_ENABLED` | off | |
| `SPACE_NODE_DRAIN_NODE_CENSUS_RESIDENCY` | off | |
| `SPACE_NODE_DRAIN_TERMINATION_BLOCKING_GATE` | off | Parks nodes that still hold stopped, created, deleting or quarantined residents in `draining` instead of advancing them to `drained`. |
| `SPACE_NODE_DRAIN_EVACUATE_STOPPED_RESIDENTS` | off | On a forced drain, publishes a resident `stopped` sandbox's disk to S3, waits for it to be durable, then releases the node (the node-local copy goes when the node terminates) and hands the sandbox to the restore sweep. Has no effect unless `SPACE_NODE_DRAIN_TERMINATION_BLOCKING_GATE` and `SPACE_NODE_DRAIN_REPLACE_STOPPED_EVACUATIONS` are also on. Encrypted `stopped` sandboxes aren't evacuated and keep their node. Turning it off stops new evacuations; ones already claimed, including a claim an `:undrain` left behind, still proceed when a forced drain next reaches them, but none releases its node while `SPACE_NODE_DRAIN_REPLACE_STOPPED_EVACUATIONS` is off. Until the sandbox is placed again, `start` doesn't run it: a forced drain's node-drain gate answers 409 while the drained node is still `draining`, `drained` or `terminating`, and a released sandbox that gets past the gate answers a retryable 503 until its re-placement settles. |
| `SPACE_NODE_DRAIN_POD_LESS_GIVEUP_STALE_SECS` | off | Turns on the pod-less give-up for forced drains, with this window in seconds; 600 is a reasonable value. A resident whose suspend finds no pod, once no pod or VM remains and its executions have shown no progress for the window, is reverted to `suspended` off the node when the draining node's own records show a local delete covering its newest generation, and a durable suspend snapshot that's unambiguously the newest can restore it. Database state alone never releases a resident, and an older generation's delete never covers a newer one, since missing pod history doesn't prove a generation never ran. One that can't be released is never failed: the node may still hold its last bytes, so it stays resident and parks the drain for an operator, counted in `node_drain.sandbox_no_pod` with the guard as `reason` (for example `no_restore_source`, `no_execution_row` or `node_pending`). That includes a started recovery that stalled before materializing its pod: the node never learned that generation, so no delete receipt can cover it and it isn't released; every pod-less resident of a node that can't be reached; and one whose node deleted it more than a week ago, once the node's delete receipt has expired. A value below 300 (the restore-ownership window) clamps up to it and one above a day clamps down. Unset, `0` or a non-number leaves it off, and such a resident is retried every tick and parks the drain. The [admin CLI runbook](../crates/l50_app/admin/cli/README.md#drain-parked-on-a-sandbox-with-no-pod) covers manual recovery. |
| `SPACE_NODE_DRAIN_REPLACE_STOPPED_EVACUATIONS` | off | Lets the restore sweep place an evacuated `stopped` sandbox on another node: it stages the sandbox's disk there and leaves it `stopped`, without booting a microVM. The containerd shim, sandbox-manager and node-manager on every sandbox worker must be from the release that adds this flag first: the shim must support the `stopped-materialization` pod checkpoint, sandbox-manager must refuse to stage a re-placement into an `instance/` no backup could snapshot, and node-manager must provide `BtrfsCreateSandboxInstance`; and the API and internal-api serving the environment must be from it too, since an older API lets a stopped start land on a node holding an older copy and an older internal-api promotes a re-placement before the drain confirms it; with an older shim the pod fails without staging or booting anything (the shim passes the checkpoint through and this sandbox-manager refuses it), so the re-placement never converges there. The re-placement is kept off the nodes the sandbox's earlier executions record, which may hold an older local copy (that record can miss a node; see `stopped_replacement_excluded_nodes`); with every worker excluded it waits `Unschedulable`, backing off, until a new node joins. Turning it off stops new re-placements and stops claimed evacuations from releasing their nodes, so a sandbox already released stays unplaced and its retries escalate; a re-placement already claimed still finishes. |
| `SPACE_NODE_DRAIN_FAIL_GONE_NODE_STOPPED_RESIDENTS` | off | Lets gone-node recovery on a `draining` or `drained` worker whose Kubernetes Node is gone and whose EC2 instance is confirmed terminated fail unbacked `stopped` residents (both unmarked `evacuation_restore_target IS NULL` rows and previously claimed `evacuation_restore_target = 'stopped'` rows) that hold no ready `full` or `disk` snapshot and no unsettled or cross-node `creating` disk upload. `stopped` residents holding any ready `full` or `disk` snapshot — including an older snapshot superseded by a later guest boot — are spared and stay parked on the node for an operator. Unmarked `created` residents (`evacuation_restore_target IS NULL`) hold no bytes on the worker and are released to `placement = 'unplaced'` when their worker is confirmed gone and no active execution is bound to another worker or running an in-flight start attempt. |
| `SPACE_NODE_DRAIN_TERMINATOR_KIND` | `aws` | `aws`, `kube-delete` or `noop`. Only `aws` lets v2 fence an instance, dispatch termination or learn that the instance is gone. Switching away from `aws` still permits guarded let-go or deletion if the current drain generation already recorded `terminated` for the exact fenced instance by name (see `SPACE_DRAIN_V2_ENABLED`). |
| `SPACE_DRAINED_NODE_TERMINATOR_ENABLED` | off | Forced off unless `SPACE_NODE_DRAIN_ENABLED`; not started while `SPACE_DRAIN_V2_ENABLED` is on. |
| `SPACE_CLUSTER_CONTROLLER_DRAIN_EVACUATION_COHORT_VALUE` | unset | Unset disables the rollout-cohort feature. |
| `SPACE_NODE_GROUP_LABELER_ENABLED`, `SPACE_NODE_GROUP_MIRROR_ENABLED` | off | |
| `SPACE_NODE_SERVICE_READINESS_ENABLED` | off | Label each sandbox worker Node `space.pplx.net/node-services-ready=false` while it lacks a non-terminating `Ready` node-ctl, volume-manager, sandbox-manager, node-manager, node-api, or template-manager pod, and `true` otherwise; on a fleet of 10 or more nodes, it labels every node `true` when more than half of the workers read not-ready. |
| `SPACE_SNAPSHOT_RETENTION_SWEEPER_ENABLED` | off | |
| `SPACE_SNAPSHOT_RETENTION_SWEEPER_DRY_RUN` | off | When on, the sweeper scans and reports what it would prune, but deletes nothing. Set it with `ENABLED` to observe a new environment before pruning. Accepts `true`/`1`/`yes`/`on` and their negations, ignoring case and surrounding spaces; any other value, empty included, keeps dry run on and logs a warning. |
| `SPACE_SNAPSHOT_RETENTION_SWEEPER_KEEP_N`, `SPACE_SNAPSHOT_RETENTION_SWEEPER_MAX_PER_TICK` | built-in | |
| `SPACE_IDLE_DELETE_DRY_RUN` | off | When on, the idle-delete reconciler counts and logs due sandboxes without enqueueing deletes. Uses the same safe-mode flag rules as `SPACE_SNAPSHOT_RETENTION_SWEEPER_DRY_RUN`. The reconciler runs only while the `space-idle-delete-enabled` feature flag is on for the cluster id; it deletes suspended sandboxes whose auto-lifecycle policy has an access-idle `delete` stage after an access-idle `suspend` stage, once the sandbox has stayed suspended for the delete stage's delay. Each delete is refused if the sandbox was restored or has work queued. Every API replica and operation dispatcher must run a release with the guarded delete before the flag is turned on. Turn the flag on with dry run first. Turning it off stops new deletes; ones already queued still run, each behind its guard. |
| `SPACE_IDLE_DELETE_MAX_PER_TICK` | 100 | Tops the `DeleteSandbox` operation queue (queued and running, across all callers) up to at most this count per tick, yielding to user deletes (ceiling 10,000). |
| `SPACE_ADMIN_AUDIT_RETENTION_GRACE_SECS` | 30 days | The retention loops themselves always run. |
| `SPACE_ADMIN_AUDIT_RETENTION_MAX_RECORDS` | 100,000 | Row cap applied regardless of age; raise it to keep more history (ceiling 10,000,000). |
| `SPACE_TEMPLATE_PUBLISH_RESERVED_NAMES` | empty | Extra template names reserved for operator publication, in addition to `seed` and `code-runtime`. |

## Sandbox placement and nodes

| Variable | Default | Notes |
| --- | --- | --- |
| `SPACE_NODE_ROLE` | `worker` | |
| `SPACE_NODE_ID` | file, then generated | |
| `SPACE_NODE_MANAGED_BY` | unset | Set explicitly on workers: `k8s` for Kubernetes, `space` for Direct. An unset worker authority cannot satisfy fresh admission. Requests cannot select the substrate. |
| `SPACE_SBXMGR_EXECUTION_ADMISSION_ENABLED` | off | On startup, require fresh cluster authorization for first and retried Kubernetes activations. Does not enable or disable drain cleanup. |
| `SPACE_K8S_NODE_NAME`, `SPACE_K8S_CONTROL_PLANE` | unset / off | |
| `SPACE_ALLOW_SANDBOX_PLACEMENT` | off | |
| `SPACE_SANDBOX_NODE_GROUP_PLACEMENT` | off | |
| `SPACE_SANDBOX_RESTORE_SOURCE_NODE_HARD_PIN` | off | Pin a restore to the snapshot's source node with a required node-affinity term. |
| `SPACE_SANDBOX_NODE_SERVICES_READY_AFFINITY` | off | Prefer nodes whose node-local services are ready for on-demand and restore pods, require `space.pplx.net/node-services-ready` not to be `false` on warm-pool slot pods, and evict unclaimed warm-pool slots off `NotReady` workers (kubelet `Ready != True` or `node-services-ready=false`), failing open when more than half of the eligible worker fleet or a pool config's candidate worker set reads not-ready; useful only where `SPACE_NODE_SERVICE_READINESS_ENABLED` is on. Turn this off before disabling `SPACE_NODE_SERVICE_READINESS_ENABLED`, since disabling the publisher leaves existing Node labels in place. |
| `SPACE_SANDBOX_NODE_SELECTOR_KEY`, `SPACE_SANDBOX_NODE_SELECTOR_VALUE` | `node.kubernetes.io/space-enabled`, `true` | Base node selector for sandbox pods and for the node-sync, node-group mirror and warm-pool loops; set both together. |
| `SPACE_SANDBOX_NODE_SELECTOR_LABELS` | empty | |
| `SPACE_SANDBOX_NAMESPACE` | `POD_NAMESPACE`, then `default` | Namespace of the sandbox pods. When it is not the node services' namespace, also set `SPACE_NODE_API_NAMESPACE`: without it and `POD_NAMESPACE`, the API looks for node-api pods here. |
| `SPACE_SANDBOX_POD_IMAGE` | `registry.k8s.io/pause:3.10` | |
| `SPACE_SANDBOX_FORK_ENABLED` | on | |
| `SPACE_SANDBOX_FORK_HARD_DEADLINE_SECS` | 240 | Positive integer seconds. |
| `SPACE_NODEMGR_NETWORK_POOL_MAX_SLOTS` | 300 | |
| `SPACE_NODEMGR_NETWORK_POOL_TARGET`, `SPACE_NODEMGR_NETWORK_POOL_RETAIN_READY`, `SPACE_NODEMGR_NETWORK_POOL_MIN_READY` | `min(max_slots, 100)`, `max_slots`, `min(max_slots, 32)` | Warm network slot pool sizes; set target and retained to `0` to keep the pool off. The pool only serves allocations that use the pool's own network namespace. |
| `SPACE_NODEMGR_SERVICE_PORT_INGRESS_ISOLATION` | auto | `shared_host` on Kubernetes, else `exclusive_host`. |
| `SPACE_NODEMGR_SANDBOX_CGROUP_MEMORY_MIB` | 8320 | Firecracker cgroup memory ceiling in MiB, including guest memory and host-process headroom. Precedence: `--sandbox-cgroup-memory-mib`, environment, `[sandbox_cgroup].memory_mib` in TOML, then default. Empty values are unset; invalid integers or values at or below the headroom fail startup. |
| `SPACE_NODEMGR_SANDBOX_CGROUP_PARENT_MEMORY_RESERVE_MIB` | 10% of host RAM | Host memory in MiB reserved outside the parent sandbox cgroup (`/sys/fs/cgroup/space/memory.max = floor_mib(MemTotal - reserve)`). Precedence: `--sandbox-cgroup-parent-memory-reserve-mib`, environment, `[sandbox_cgroup].parent_memory_reserve_mib` in TOML, then default. Explicit values must be at least 1024 MiB and leave at least 1 MiB for sandboxes. This is a kernel-enforced aggregate ceiling for all sandboxes; it does not stack on `[memory_admission].reserve_mib` (which checks launch-time `/proc/meminfo` availability plus existing Firecracker growth headroom, where host processes outside the parent cgroup are already counted in used memory) or on `SPACE_NODEMGR_SANDBOX_CGROUP_MEMORY_MIB` (the per-sandbox ceiling), and sits independently of any OS or kubelet reservations configured outside node-manager. Before rolling back to a release that predates this setting, remove `parent_memory_reserve_mib` from `[sandbox_cgroup]` in TOML because older releases reject unknown keys and fail to load the file; after removal, the older release uses its default reserve. |
| `SPACE_NODEMGR_ACTIVATE_RUNTIME_SUPERVISOR_ON_START` | off | |
| `SPACE_RUNTIME_SUPERVISOR_JAILER_START_TIMEOUT_MS` | 5000 | How long the runtime supervisor lets one Firecracker jailer run before it kills it and fails the launch; a positive integer. The supervisor reads it once at startup from the node's environment file, so a change takes effect at its next restart. A set value that is not a positive integer (such as `0` or `5s`) makes the supervisor exit at startup, and launches on that node fail until it is fixed. On a timeout, the error and the supervisor's warning report the elapsed time, the limit and up to the last 1 KiB of what the jailer wrote to stdout and stderr. When the launch names a console log (for example with node-manager's `SPACE_ENABLE_GUEST_CONSOLE_LOGS`), the jailer writes there, and they name that file instead. `runtime_supervisor.jailer.duration_ms` records every jailer run. |
| `SPACE_NODEMGR_BTRFS_BALANCE_ENABLED` | on | |
| `SPACE_NODEMGR_DISK_IO_RESERVATION_ENABLED` | off | |
| `SPACE_NODEMGR_DISK_IO_MAX_OPERATIONS_PER_SEC` | unset | Operator ceiling for each Firecracker root drive. Set a positive integer (for example `1000`) on node-manager and restart it. Applies to new boots, restores and running VMs, independently of saved assignments. See [guest disk I/O](space/design/guest-io.md#operator-ceiling). |
| `SPACE_NODEMGR_FIREWALL_RULES_SYNC_ENABLED` | off | Whether a worker's node-manager, on Linux, takes firewall rule assignments from node-ctl, applies them to every sandbox network namespace, and answers verification rounds under manager epoch 1. The first accepted assignment binds the node ID it names, recorded in `/space/run/node-manager/firewall-assignment.json`, and assignments for any other node ID are refused; to rebind, drain the worker or keep it out of launch service, stop node-manager, delete that file, restart it, then restart node-ctl so it delivers, and return the worker to launch service once that delivery is accepted; from the restart until that delivery is accepted, launches go unchecked, on whatever rules their slots last had, unless its record is in place but couldn't be made durable. On, once a worker has accepted an assignment, each pool slot that a create, a pooled reset, startup recovery or ready adoption makes ready gets that assignment installed and read back first (revalidation reads first and installs only on a mismatch), which adds that nft work; a slot whose nft install fails still becomes ready and reports `INSTALL_REFUSED`, and one whose install job panics becomes ready unverified and without `INSTALL_REFUSED`; either way, its launch reads the slot back and installs on a mismatch. One whose namespace can't be opened for the install isn't made ready until a retry reaches nft. While the record can't be read or isn't durable, a slot becomes ready with no install at all, and launches are refused. At startup, recovery reads the accepted ruleset back in each degraded idle slot it finds healthy, holding the slot meanwhile, and installs it on a mismatch before marking it Ready, unless that install job panics, as above. A sandbox start that finds every free slot held this way, as during create, reset or repair, is refused rather than waiting. It also gates every sandbox launch: each goes ahead only once its own slot reads back as matching it. Before the first acceptance, launches go ahead unchecked; a record that can't be read, one in place but not made durable, or an ended binding, refuses them. A launch doesn't wait for the node-wide pass to finish: it waits at most 30 s in all for an assignment being accepted and, if the pass is applying the launch's own slot at that moment, for that one slot's apply (the pass leaves a slot a launch holds until the end of its run), then reads its own slot back and, unless it already matches, installs the assignment there and reads it again, under nft's 2 × 5 s, 120 s and 2 × 5 s budgets, so the check can take about 170 s plus untimed slot-store and scheduling waits: longer than node-manager's 120 s request limit, which the launch's preparation also spends. A launch request that hits that limit first fails with `DEADLINE_EXCEEDED`, but node-manager still finishes the check and launches only on a match. An assignment being accepted behind a slow launch holds back every new launch on that worker until the delivery's deadline (node-ctl's 10 s, or up to 100 s when it carries a question), and a launch still behind it after 30 s is refused with "an acceptance is still running". Only a replay of the accepted assignment holds back no launch, and still reruns the node-wide pass if its last run had finished, or otherwise joins the run in progress, which doesn't recheck the slots it already reached; an older generation, the same generation with another revision, another node's assignment or one that doesn't decode takes the order as before, so queued behind a slow launch it holds back new launches and is then refused. Each refusal logs a warning and counts `node_mgr.firewall_rules.launch_refused`, tagged with its `reason`; compare it with the count of `node_mgr.lifecycle.handler_ms{method:LaunchSandbox}`. Only the runtime launch is checked: a restore's snapshot load and resume, and a standalone boot, run after it, so an assignment accepted in between reaches that guest only when the node-wide pass reaches its slot, as for any running guest; a resume un-pauses a guest that was checked on a slot that stays leased, and sidecars need no check, since the rules filter only traffic from the guest's tap. One restarting over a readable record reruns the node-wide pass from it and admits launches whose slot reads back as matching it, with no new delivery, even under a new node ID. A slot whose install nft refused, timed out, was killed or couldn't start reports `INSTALL_REFUSED` with nft's error until an install there verifies, or until a newer assignment generation is accepted, which forgets the error without one. Meanwhile a read that finds the slot matching reports it `VERIFIED`, and a later mismatching read reports the remembered error again. That memory is in-process only, so after a restart the slot's revalidation or the pass installs again and a repeated failure is reported anew. Before accepting a new generation, node-manager installs and reads back its ruleset in a fresh network namespace no sandbox uses, under one 5 s nft budget that starts after untimed scheduling and namespace creation, without holding up launches, and never accepts one that doesn't hold there, so the node keeps its accepted assignment and launches on it. That refusal is answered with nft's error, logged at warn and counted as `node_mgr.firewall_rules.assignment_trial` with `outcome:refused`; the check charges the item's attempt as "the node refused the install" with that error, the next round's delivery tries it again, as does node-ctl's refetch (see `SPACE_NODECTL_FIREWALL_RULES_REFETCH_SECS`), and the item fails once its attempts are spent. A trial that can't finish or tell is `outcome:untested` and refuses the delivery as unavailable, so node-ctl retries it, and an item whose rounds stay unanswered ends as no current proof at its attempt deadline. Replays and older generations aren't tried. Under a node-wide binding, node-manager then installs and reads it back in one idle Ready slot, under the same 5 s budget, while holding back new launches, and answers a refusal there as it does a trial's; one that can't tell or finds every idle slot held refuses the delivery as unavailable, and each try counts as an `assignment_trial` too. With no idle Ready slot, or a slot store that can't list them, the generation is accepted on the trial alone, so a ruleset only the pool's slots refuse still reaches the record. Only one slot is tried, so a refusal particular to another slot still shows only as that slot's `INSTALL_REFUSED`. A slot keeps what its try left until its next apply reads it back, so before the first acceptance a launch on it runs unchecked on that, even a ruleset that wasn't accepted. Before this is allowed outside Kind, the Internal API, cluster controller and node-ctl in the rollback floor must read that reason and a node's refusal: an older controller can't read a node's report that holds either, and leaves every later check of that node waiting until it rolls forward, and an older node-ctl drops nft's error, and drops a node's refusal so the Internal API refuses that report as malformed. To take the control plane back to a release that reads a slot's `INSTALL_REFUSED` but not a node's refusal, leave this on, so launches stay gated on each worker's accepted record, and turn `SPACE_NODECTL_FIREWALL_RULES_ENABLED` off on each worker and restart its node-ctl, which then fetches, syncs and reports nothing. Confirm each worker's node-ctl logged `firewall rules delivery` with `delivers` false, since one still delivering can store a refusal at any time. Wait 300 s, the firewall rules store's `REPORT_MAX_AGE`, after the last of those restarts, since a report sent before one can still be accepted while its round is pending and younger than that; meanwhile those workers' rounds go unanswered, so an item can end as no current proof. Then strip the stored node refusals with `UPDATE firewall_rules_node_observations SET accepted_report = accepted_report - 'install_refused' WHERE accepted_report ? 'install_refused'`, which that controller reads as an unsettled answer and asks again. Before downgrading, and again once every Internal API replica runs that release, confirm `SELECT count(*) FROM firewall_rules_node_observations WHERE accepted_report ? 'install_refused'` returns 0; if not, find the worker still delivering, turn it off, wait 300 s again and strip again. Turn node-ctl delivery back on only once every Internal API replica runs that release, which refuses a node's refusal as malformed instead of storing it. The strip repairs no slot's `INSTALL_REFUSED`, so a controller older than that reason still leaves those checks waiting. This setting also needs node-ctl delivery and Internal API enrollment for the same workers, or no assignment arrives and launches stay unchecked until the first acceptance. With those, a rollout issues its targets an assignment, and a worker registered after a start that has none is saved on the adopted revision, if there is one, by its first Fetch, and moved to the rollout's by its completion if it's live then. A record this release can't read, such as one a newer release wrote, refuses deliveries and launches until a release that can read it starts, or until the file is removed and node-ctl delivers again, which needs no node-manager restart; drain the worker or keep it out of launch service until that delivery is accepted; launches go unchecked once a delivery carrying an assignment reopens the store with none accepted; one whose record is in place but couldn't be made durable leaves the store unavailable, refusing launches until a later such delivery reopens it. node-ctl retries a refused delivery from a startup or wake pass after 1 s, doubling up to 60 s (a refetch's pass waits for the next refetch), and delivers at once when it restarts. Read at startup, which logs the value it read and its decision; an unrecognized value reads as off. |
| `SPACE_NODECTL_FIREWALL_RULES_REFETCH_SECS` | 300 | node-ctl on workers that deliver firewall rules (`SPACE_NODECTL_FIREWALL_RULES_ENABLED` on): how often, in seconds, it fetches its assignment again when no `FirewallRulesChanged` wake came, so an assignment whose wake was lost, or whose Sync was refused or never answered, still reaches node-manager without a restart. `0` turns it off; any other value is moved into 60..=86400; blank or unset is the default, and an unreadable value logs a warning and reads as the default. Each refetch is due its period, plus or minus 25% at random, after the last pass ended, so workers started together drift apart, and it runs only between passes, never alongside one: a wake during a refetch adds one more pass, as during any other. A refetch runs a wake's path, with one saving: when the fetched assignment (node ID, generation and revision) is the one node-manager last accepted from this node-ctl, it syncs nothing, unless a round about that generation is pending (one about another, as an abort leaves, isn't asked), when it sends that question alone, which doesn't rerun the node-wide pass; it takes node-manager's round-cache lock and, for a new round, waits for any running pass and then for other rounds' sweeps. So an unchanged, accepted refetch costs one Fetch on the Internal API (a few indexed reads, no writes) and no node-manager call. A ruleset node-manager refused is synced again by the first refetch at least 3600 s after the refusal, or sooner when a round about it is pending and still young enough to ask, since each Sync reruns node-manager's trial install; a wake still syncs it at once. Every refusal logs an error with nft's message, and node-manager counts each such trial as `node_mgr.firewall_rules.assignment_trial` with `outcome:refused`, so a worker that keeps refusing shows in both about once an hour, on its last accepted rules, until node-manager accepts or its assignment changes. A refetch whose Fetch, Sync or Report fails isn't retried: it logs a warning, and the next refetch, or a wake meanwhile, fetches again. node-ctl remembers node-manager's answer in memory only, from the Sync's reply; a Sync with no reply in time, or one that fails, forgets it, as does a question sent alone that gets no observation, so the next refetch syncs in full. Outside a round it can't see node-manager lose an assignment it accepted, as when its record is deleted, so restart node-ctl after that. A refetch that finds an assignment different from the last one synced logs it at info, since a wake should have delivered it. Keep it on wherever the cluster controller sets `SPACE_FIREWALL_RULES_CONTROLLER_OFFLINE_SKIP_AFTER_SECS`: completion moves a target it skips to the adopted revision, and a worker that misses that wake gets the revision only from a refetch or a restart. Read at startup and logged, as `refetch_secs`, with the `firewall rules delivery` line. |
| `SPACE_DISK_IO_SAFETY_MAX_OPERATIONS_PER_SEC`, `SPACE_DISK_IO_SAFETY_MAX_BANDWIDTH_MIB_PER_SEC` | unset | Set both or neither. Caps explicit warm-pool policy limits; unset, the cap is the platform default of 10,000 operations/s and 100 MiB/s. A value below the default leaves that dimension at the default. |
| `SPACE_NODE_DISK_ADMISSION_MIN_AVAILABLE_BYTES` | 50 GiB | Hard free-space floor. Lower it on small disks. Below it, or below 5% available, node-manager refuses every new cache allocation. Between that and 10% available it refuses only a sandbox preparation that clones a template rootfs (a new placement) and still prepares a sandbox whose rootfs is already on the node, since that copy may be the only one. |
| `SPACE_BUILDER_BLOB_MIN_AVAILABLE_BYTES` | 50 GiB | |
| `SPACE_NODE_API_UDS_PER_SANDBOX` | 64 | Per-sandbox node-api permits shared by streams and unary calls, `1..=2048` (the node-wide permit count). Process kill, signal and listing have 16 further permits of their own, which this setting does not change. Sandbox stop, kill and delete take no per-sandbox permit. |
| `SPACE_NODECTL_FIREWALL_RULES_ENABLED` | off | node-ctl on workers: whether it delivers firewall rules. On, it fetches the worker's assignment from the cluster API at startup, on each `FirewallRulesChanged` wake and, when no wake comes, every `SPACE_NODECTL_FIREWALL_RULES_REFETCH_SECS`, syncs it to node-manager, and reports node-manager's answer to a pending round. A pass whose Fetch or Sync gets an error, a refusal included, or no reply in time, or whose Report still fails after up to two resends, is fetched and synced again after 1 s, doubling up to 60 s, until each is answered; a wake retries at once. A retry asks a round, and reports it, only while the round leaves time to report: it stops once less than about 58 s of the round's 300 s window is left. The first such failure of a startup or wake pass logs a warning and repeats log at debug. A refetch's pass isn't retried: each failed refetch logs a warning, and the next refetch fetches again. Off, those wakes are ignored. Delivery alone installs no rules: node-manager refuses every Sync unless its build has the firewall rule binding (added in #2741) and `SPACE_NODEMGR_FIREWALL_RULES_SYNC_ENABLED` is on. Until then each worker with an assignment or a round to sync retries a startup or wake pass about once a minute, so turning node-manager's setting on takes effect within a minute without a wake; a failed refetch tries again only at the next refetch, so restart node-ctl for an immediate attempt. A builder or a cluster node never delivers; an unset `SPACE_NODE_ROLE` counts as a worker. Read at startup, which logs the value it read and its decision; an unrecognized value reads as off. If delivery stops unexpectedly, node-ctl exits so it's restarted, so a delivery that keeps failing that way keeps node-ctl restarting until this is turned off. |
| `SPACE_INTERNAL_API_VISIBILITY_CACHE_TTL_SECS`, `SPACE_INTERNAL_API_VISIBILITY_CACHE_STALE_CEILING_SECS` | built-in | Template visibility cache freshness and stale ceiling. |
| `SPACE_INTERNAL_API_RUNTIME_DESIRED_STATE_ENABLED` | off | Whether `GetNodeRuntimeDesiredState` serves the cluster execution environment policy. Off, it returns no policy, so nodes have no cluster restrictions to apply on top of `SPACE_ALLOWED_EXECUTION_ENVIRONMENTS` and `SPACE_DEFAULT_EXECUTION_ENVIRONMENT`. Read per replica at startup, which logs the value it read and its decision; an unrecognized value reads as off. See "Cluster desired policy" in [execution-environments.md](execution-environments.md). |
| `SPACE_INTERNAL_API_RUNTIME_PROVISIONING_RECIPE_ENABLED` | off | Whether `GetNodeRuntimeDesiredState` serves a provisioning recipe, separately from the execution policy. Off, no node gets one, so nodes install nothing on the cluster's behalf. On, workers and builders in the cohort set by the next two settings are asked to install the environments in `runtime_environments` that aren't retired and that the node's build reports it knows, or every unretired one for a node that hasn't reported a known set. Read per replica at startup, which logs the setting and cohort it read; an unrecognized value reads as off. See "Node runtime provisioning" in [execution-environments.md](execution-environments.md). |
| `SPACE_INTERNAL_API_RUNTIME_PROVISIONING_CANARY_NODES` | (empty) | Comma-separated nodes admitted to the recipe cohort whatever the percentage, each by the name the node reports (its Kubernetes node name on Kubernetes) or its node ID. Read only while the recipe setting is on. |
| `SPACE_INTERNAL_API_RUNTIME_PROVISIONING_PERCENT` | 0 | Whole percentage, 0 to 100, of nodes admitted to the recipe cohort by a stable hash of their node ID. Raising it keeps every node it already admitted. Read only while the recipe setting is on; any other value fails cluster API startup. |
| `SPACE_SBXMGR_ACTIVATION_ADMISSION_MAX_CONCURRENT` | 5 | |
| `SPACE_SBX_EVICT_ENABLED`, `SPACE_SBX_EVICT_ENGAGE_FRACTION`, `SPACE_SBX_EVICT_TARGET_FRACTION`, `SPACE_SBX_EVICT_MIN_IDLE_SECS` | off, 0.75, 0.70, 25 h | |
| `SPACE_SBX_EVICT_INTERVAL_SECS`, `SPACE_SBX_EVICT_MAX_PER_TICK`, `SPACE_SBX_EVICT_REUPLOAD_MAX_PER_TICK` | 600, 100, 5 | |
| `SPACE_SBXMGR_NETWORK_CREDENTIALS_ENABLED` | off | |
| `SPACE_SBXMGR_RUNTIME_UPGRADE_ATTEMPT_FINALITY_ENABLED` | off | Sandbox-manager: whether a runtime upgrade's rollback or final refusal is final for the attempt that ran it, so the attempt's retries get it back instead of fencing, booting or activating again, and whether `GetRuntimeUpgrade` answers a named attempt from its own records. It decides which attempts acquire finality, not which recorded finality is honored. Off, no new rollback or refusal is final for an attempt, its retries are decided again, and no new answer names an attempt, as a node that predates attempt ids answers; an attempt recorded as final while it was on stays final. Once it has been on, a binary rollback has to target a release that honors recorded finality and parses the `refused` outcomes it wrote. On Kubernetes, roll out in this order wherever upgrade requests can run: every node's sandbox-manager from this release first, then a shim that sends the pod's UID as `attempt_id` (this release's), and turn the switch on last. Sandbox-manager goes first because one from before this release that records attempt outcomes refuses, with `INVALID_ARGUMENT`, an unchanged retry under a stable `attempt_id` once the attempt rolled back and another operation moved the sandbox to the target, which this release answers `ALREADY_ON_TARGET`. If no upgrade request can run until both are out (the api renders no `runtime-upgrade` pod), the order doesn't matter. The shim goes before the switch because a sandbox-manager generates a new id for each request that names none, so with an older shim each kubelet retry is a new attempt, a rollback is final for no retry, and the pod's named report never matches. Callers keep their own deadline while any node still runs an older shim. Once the switch has been on, don't roll the shim back to one that sends no `attempt_id` while a retry of an attempt made final can still arrive, even after turning the switch off. That lasts until the node's kubelet has retired each pod whose attempt has a final outcome and no create of it is still in flight, or an executor-side fence rejects a stale create; neither a deleted pod object nor the api's delete reporting `Deleted` shows it, since a forced delete doesn't wait for kubelet to confirm the pod stopped. Defer the downgrade on a node whose worker can't be reached to confirm it. Otherwise a pod's next retry runs as a new attempt, so the rollback already final for the pod doesn't hold it back and it can fence and boot again. Honoring a final outcome takes both a sandbox-manager that reads it and a shim that still sends its id. Read at startup; `1`, `true`, `yes`, `on` or `enabled` turns it on, and an unrecognized value reads as off. See "Upgrading a sandbox's runtime" in [execution-environments.md](execution-environments.md). |
| `SPACE_SBXMGR_RUNTIME_UPGRADE_RETENTION_SECS` | 604800 (7 d) | Sandbox-manager: idle retention window in seconds for settled runtime-upgrade attempt outcomes (`sandbox_runtime_upgrade_attempt_outcomes`) and abandoned operations (`sandbox_runtime_upgrade_abandoned`). Writes stamp `last_seen_at`, and same-sandbox refusal or repeat-abandon hits on `UpgradeRuntime`, `Wake` carrying `runtime_upgrade`, and `AbandonRuntimeUpgrade` refresh matching rows without changing `recorded_at` (`GetRuntimeUpgrade` stays read-only). After a 15-minute startup grace, the recovery loop cursor-prunes rows whose `last_seen_at` (or `recorded_at` when `NULL`) is older than this window once neither the sandbox nor the operation holds local state or the sandbox's upgrade lock; rows whose sandbox remains on the node are never pruned. Set `0`, `false`, `no`, `off`, or `disabled` to disable pruning; unrecognized values warn and disable pruning. See "Upgrading a sandbox's runtime" in [execution-environments.md](execution-environments.md). |
| `SPACE_SBXMGR_STAGED_CHECKPOINT_DISK` | off | Whether a runtime upgrade, and a cold start, of a suspended encrypted sandbox finishes the disk of a checkpoint staged on another node by asking node-manager to lay its pinned checkpoint's `cow.luks` and `metadata.json` (`MaterializeStagedCheckpointDisk`). Needs a node-manager that reports `staged_checkpoint_disk` from `GetCloneCapabilities`; against one that doesn't, the upgrade is refused before it fences. Roll node-manager out before turning it on. To roll back, turn it off, let unfinished upgrades finish, then downgrade node-manager. Off, a cold start whose instance lacks the checkpoint's COW is refused, and so is a runtime upgrade of an encrypted copy without its `rootfs.ext4`. See "Upgrading at resume and start" in [execution-environments.md](execution-environments.md). |
| `SPACE_SNAPSHOT_KEY_PREFIX` | empty | Object key prefix for suspend snapshots; keeps clusters apart in a shared bucket. |
| `SPACE_CREDMGR_TOKEN_PATH` | `/var/run/space-auth/credmgr.token` | When set, the file is authoritative and an unreadable file is an error. |
| `SPACE_SBX_GC_ENABLED`, `SPACE_SBX_GC_ENGAGE_FRACTION` | off, 0.50 | |
| `SPACE_UDS_PEER_PROCESS_CHECK` | off | The peer uid check always applies. |
| `SPACE_ENABLE_GUEST_CONSOLE_LOGS` | off | Debug: attach the guest serial console and write `guest-console.log` per sandbox (node manager and sandbox manager). |
| `SPACE_FIRECRACKER_VENDOR_DIR`, `SPACE_FIRECRACKER_ASSET_DIR`, `SPACE_FIRECRACKER_KERNEL_ASSET_DIR` | built-in paths | Node-manager runtime asset locations. |
| `SPACE_SUSPEND_WAKE_ARBITRATION` | on | Kill switch: off lets a suspend that queued behind a concurrent wake through instead of rejecting it as superseded. |
| `SPACE_SUSPEND_DEFAULT_FORMAT` | `btrfs-send` | Set `full` to roll the suspend codec default back. |
| `SPACE_CLUSTER_CONTROLLER_LEADER_ELECTION_ENABLED` | on | Kill switch. On, the cluster controller contends for its leader Lease when it runs in a Kubernetes pod (`KUBERNETES_SERVICE_HOST` and `KUBERNETES_SERVICE_PORT` both set) or uses the Kubernetes substrate, and otherwise runs the reconcilers without a lease. Off runs them without a lease everywhere. Running without a lease is only safe with one replica. |

A node-local cleanup that owns a sandbox is not a lifecycle state. Sandbox
manager publishes it as `cleanup.state` (`REQUIRED` or `FAILED`) on `State`,
`List` and `ListBuildReferencingSandboxes`, beside the lifecycle the cleanup is
over (`STOPPING`, `DELETING` or `SUSPENDING`). The retired `CLEANUP_REQUIRED` and
`CLEANUP_FAILED` lifecycle values are reserved, and readers, the shim included,
treat them as unknown, so don't roll sandbox manager back to a release that can
publish them. Rolling sandbox manager back past the release that adds
`20261114020000` needs this image's down migrations run first: every release
before it predates image-only SQLite rollbacks and refuses a database whose
applied migrations it doesn't bundle.

## API, admission and limits

| Variable | Default | Notes |
| --- | --- | --- |
| `SPACE_API_CLIENT_CONCURRENCY_MODE` | `observe` | `off`, `observe` or `enforce`. |
| `SPACE_API_CLIENT_CONCURRENCY_MAX_PER_CLIENT` | 32 | |
| `SPACE_API_CLIENT_CONCURRENCY_KNOWN_CLIENTS` | empty | Comma-separated `X-Client-ID` values that get their own limiter bucket. These IDs, plus the keys of the runtime quota overrides, are also the only values the limiter and reconnect metrics report as `client_id`; any other caller is `unknown`, and an override-only caller past the per-process cap of 64 is `overflow`. The IDs `unknown`, `overflow` and `native`, in any case, are reserved, and an ID must be a valid Kubernetes label value. Listed here or as an override key, any other entry is ignored, and its caller shares the unspecified bucket. IDs that differ only in case keep separate buckets but share one `client_id` series, because Datadog lowercases tag values; startup warns about these and the ignored entries in this list, and the first request that matches an ignored override key warns about that key. |
| `SPACE_ACTIVATION_CLIENT_ATTRIBUTION_ENABLED` | off | API and cluster controller: whether SPACE records which client's activation created a sandbox's runtime. On Kubernetes, with it on, new sandbox and restore pods carry a `space.pplx.net/client-id` label when their activation has a client id (an activation with no client of its own on a sandbox with nothing recorded leaves its pod unlabeled), a warm-pool adoption patches the adopter's label onto the pod before it commits (one apiserver write per adopted create, up to three attempts while the apiserver throttles, all within 5 seconds; a pod that can't be labeled isn't adopted: a transient failure (throttling past the retries, a 408 or 5xx, a dropped connection, no answer within the bound) fails the create retryably. After throttling, which means the patch never ran, the slot goes back to the pool, or, for a create whose slot was claimed at admission, the claim is kept for the retry. After any other transient failure the patch may still land, so the slot is invalidated and its label removal is attempted by one more label write with the same retries and bound; a label that write can't remove stays until the stale-claim sweep deletes the pod. An admitted create keeps its claim instead, and any label that landed stays until its retry relabels the pod or the sweep deletes it. A slot whose create fails to commit after labeling loses its label the same way as an invalidated one. A permanent refusal invalidates the slot, and the create builds cold, or, for a `boot_mode=pool` create, fails with a retryable 503; an admitted create gets a retryable 503 and builds cold on a later retry, once the pool has collected the slot. The API needs `patch` on pods in the sandbox namespace: without it every adoption is refused, so turning this on without the permission drains the pool, and `boot_mode=pool` creates fail with 503s), and creates and pod tracking write `sandboxes.activating_client_id`. On Direct, with it on, creates write that record. On either substrate, with it on, an ECW resume also takes a slot under the per-client concurrency limit (`SPACE_API_CLIENT_CONCURRENCY_*`). Off, none of these happens on either substrate: no label, no patch, no record and no resume slot, so a deployment that already enforces the limiter sees no new resume 429s until it turns this on. A per-client live-sandbox cap counts nothing until it's on. Set it the same on the API and the cluster controller. `1`, `true`, `yes`, `on` or `enabled` turns it on; anything else keeps it off. See [Client attribution](ecw.md#client-attribution). |
| `SPACE_API_CLIENT_LIVE_CAP_PER_CLIENT` | unset | The most sandboxes with a live runtime one listed ECW client may hold. A listed client is one named in `SPACE_API_CLIENT_CONCURRENCY_KNOWN_CLIENTS` or in the quotas flag (in `live`, or in `overrides` while the concurrency limiter isn't `off`) while this variable is set. Unset or `0` means no cap. See "Live cap" below the table. |
| `SPACE_API_CLIENT_LIVE_CAP_UNKNOWN` | unset | The cap that every unlisted ECW client shares, including callers that send no valid `X-Client-ID`. Unset or `0` means no cap. Native `/v1` and admin calls are never capped as `native`; an implicit wake of a sandbox an ECW client activated, such as a native file read, counts against that client. |
| `SPACE_API_CLIENT_CLASSES` | empty | JSON map; invalid JSON fails startup. |
| `SPACE_CLUSTER_ACTIVATION_ADMISSION_ENABLED` | on | Fails open (with a warning) when `SPACE_REDIS_URL` is unset. |
| `SPACE_CLUSTER_ACTIVATION_ADMISSION_REFILL_RPS` | 60 | |
| `SPACE_CLUSTER_ACTIVATION_ADMISSION_SLOT_CHECK_ENABLED` | off | Kubernetes only. Set it on both `space-api` and `space-cluster-controller`: the API runs ECW creates and native creates it executes inline, and the cluster controller runs queued native creates. Independent of the cluster activation limiter: it runs with `SPACE_CLUSTER_ACTIVATION_ADMISSION_ENABLED` or the limiter flag off, and when the limiter's node-count probe fails, which fails open only the empty-cluster guard and the token bucket. Refuses a cold create (one whose warm-pool attempt missed, or that skips the pool because it names a node pool or restores a fork) with a retryable `503` and a `Retry-After` of 1 to 5 seconds when no start-eligible node has a free `space.pplx.net/network-slots` slot. The Kubernetes create path already refuses a create when its cached nodes are full, but only after the sandbox row and its create event are written, with no `Retry-After`, counting placement-blocked nodes as candidates while the SSD-headroom-tier affinity is on, and letting the create through when no node advertises slots. This check refuses before any of that, with the hint, over the same nodes the empty-cluster guard counts. A create that adopts a warm-pool sandbox reuses a pod that already holds its slot and isn't checked. A fork's new sandbox is created through the same path and is checked, though the fork executor retries a `503` every 2 seconds rather than after the hint. Nothing else is: a start of a `stopped` sandbox may be bound to the node its disk is on, a `created` sandbox may already have a pod, and a restore of a suspended sandbox, or a recovery or deferred charge the substrate makes itself, may reuse an existing pod or be bound to one node, which a cluster-wide count can't see. A node with no allocatable slot adds no headroom, since every sandbox pod requests one, so a cluster where no eligible node advertises slots refuses every cold create. A node that doesn't advertise the slot resource, or advertises zero, is also reported by the `cluster.sandbox_admission.slot_headroom` counter as `full_with_slotless_nodes` or `available_with_slotless_nodes`, so a node whose slot capacity node-ctl isn't advertising stays visible. Admits when the node or sandbox-pod cache hasn't finished its first list. With the limiter on, a cluster with no start-eligible node still answers the limiter's `429`; with it off, this check finds no free slot and answers `503`. Reads the API's node and sandbox-pod caches, so pods not yet bound to a node don't count, nor do pods being deleted, whose slots the scheduler keeps until they're gone, and creates can pass a nearly full cluster; taints and the requested node pool aren't read either, so a free slot on a tainted node, or in another pool, counts as headroom. An ECW create answers the `503` directly. A native create runs as an operation, which the cluster controller's dispatcher claims from the queue or, with `SPACE_NATIVE_INLINE_OPERATIONS_ENABLED` on and `create_sandbox` in `SPACE_NATIVE_INLINE_KINDS`, `space-api` runs inline through the same operation driver. Either way the refused attempt is recorded the same way, and the async create retries it after the hint against its transient-error budget: on a full cluster its 16 attempts spend 15 to 75 seconds waiting between them, against 75 at its flat 5-second retry, and it then fails with the `internal` error code and the `retry_attempts_exhausted` reason. Runs before the shared token bucket, so a refusal spends no token. Whether or not this is on, a restore, wake or data-plane access answers `503` with the same 1 to 5 second `Retry-After` when it reads a sandbox pod that kube-scheduler marks `Unschedulable` after the pod's execution has left `creating` or `recovering`, or after a restore's create claim has aged out, and a queued native lifecycle action, such as a start or restore, then retries after that hint instead of after 5 seconds, so its 16 attempts spend 15 to 75 seconds waiting between them, whatever made the pod unschedulable. While the execution is still `creating` or `recovering`, an unschedulable pod doesn't end the wait for its address: the wait runs to its deadline and answers the readiness timeout, so a restore, drain evacuation or started recovery keeps converging and can finish once a node can take the pod. A create whose pod is unschedulable rolls back its sandbox row and answers `503` without a hint, as before. |
| `SPACE_CLUSTER_ACTIVATION_ADMISSION_MAX_UNSCHEDULED_PODS` | unset | Kubernetes only. Set it on both `space-api` and `space-cluster-controller`. Unset, empty or `0` disables the gate; an invalid value logs a startup warning and leaves it disabled. When set to a positive integer `N`, refuses a cold create (the same `admit_cluster_cold_create` path `SPACE_CLUSTER_ACTIVATION_ADMISSION_SLOT_CHECK_ENABLED` gates, including fork restores that create a new sandbox; warm-pool adoptions, starts, wakes, restores of existing sandboxes, teardowns and existing-sandbox traffic aren't checked) with a retryable `503` and a `Retry-After` of 1 to 5 seconds when the sandbox namespace's reflector cache already holds at least `N` non-deleting, non-terminal pods with `spec.nodeName` unset, empty `spec.schedulingGates`, and no `PodScheduled=False` (`reason=Unschedulable`) condition, before inserting a `sandboxes` row, spending a Redis activation token or `POST`ing another pod to `kube-apiserver`. Synchronous ECW cold creates receive that `503` and `Retry-After` directly; native cold creates hit the gate inside operation execution (inline on `space-api` or claimed by `space-cluster-controller`), where the executor converts the refusal into a retry after `Retry-After` against its transient-error budget rather than returning `503` on the initial operation request (fork executors retry a `503` every 2 seconds). Pods held outside `kube-scheduler` by `spec.schedulingGates` or already evaluated and parked as `Unschedulable` — such as warm-pool refills waiting on node scale-up in a constrained pool or pinned restores waiting on their target node — aren't counted as scheduler queue backlog, so gated pods or one constrained pool don't shed cold creates targeting healthy pools. While at least `N` unscheduled pods are recorded and the pod watch is silent, each replica reconfirms unbound sandbox pods every 5 seconds with a bounded label-and-field-selector `LIST` (`spec.nodeName=`); an unconfirmed at-or-above-ceiling count becomes stale as soon as a reconfirmation `LIST` fails or 10 seconds pass since the last live watch event or successful reconfirmation, with staleness measured from that last confirmation timestamp rather than the `LIST` failure time. `SPACE_CLUSTER_ACTIVATION_ADMISSION_UNSCHEDULED_POD_MAX_STALE_SECS` bounds how long a trip is held once the snapshot becomes stale (after a watch error, a failed reconfirmation `LIST`, or that 10-second silent-stall expiry, so a failed 5-second reconfirmation already exceeds a 1-second stale limit), while fresh snapshots within the confirmation window keep rejecting. Independent of `SPACE_CLUSTER_ACTIVATION_ADMISSION_ENABLED` and `SPACE_CLUSTER_ACTIVATION_ADMISSION_SLOT_CHECK_ENABLED`; when those are also on, the empty-cluster `429` and `no_free_slot` `503` run first. Fails open while the sandbox-pod reflector hasn't completed its initial list (`pod_cache_cold`) and on the Direct substrate (`unsupported`). Emits `cluster.sandbox_admission.unscheduled_pods` (`bucket:sandbox_activation`) on cold creates that reach this check (after any empty-cluster `429` or `no_free_slot` `503` rejection) whenever the Kubernetes reflector snapshot is fresh (including when this variable is unset, so operators can baseline queue depth before choosing `N`), `cluster.sandbox_admission.unscheduled_pod_backlog` (`backlog:within_limit`, `over_limit`, `over_limit_stale`, `unsupported`, `pod_cache_cold` or `pod_cache_stale`) on every cold create that reaches it when enabled, and `cluster.sandbox_admission.rate.decision` (`decision:rejected`, `reason:unscheduled_pod_backlog`) on refusal. Safe to roll out or roll back across mixed replicas because no schema, wire format or operation payload changes. |
| `SPACE_CLUSTER_ACTIVATION_ADMISSION_UNSCHEDULED_POD_MAX_STALE_SECS` | 30 | Seconds the unscheduled-pod backlog gate holds an active trip (`count >= N`) across a sandbox-pod watch failure, failed reconfirmation `LIST`, or unconfirmed silent watch stall before failing open (for failed reconfirmation or silent-watch expiry, staleness is measured from the last live watch event or successful reconfirmation rather than the `LIST` failure time, so a failed 5-second reconfirmation already has at least 5 seconds of staleness). If the last confirmed count was below `N` when a stream error hit, routine watch reconnects fail open (`pod_cache_stale`). If the last confirmed snapshot was already at or above `N` when the watch stalled — such as when `kube-apiserver` throttles `LIST`/`WATCH` during the overload the gate is containing — cold creates keep shedding (`over_limit_stale`) for up to this window, then fail open (`pod_cache_stale`) so a permanently broken watch after the cluster recovers can't wedge cold creates indefinitely. `0` disables the stale-trip hold and fails open immediately once the snapshot goes stale; an invalid value logs a startup warning and keeps `30`. |
| `SPACE_PUBLIC_OPERATION_DISPATCHER_EXECUTION_CONCURRENCY` | 16 | Operations the dispatcher runs at once. A larger value clamps to 128; `0` or a non-number keeps the default without a warning. An execution holds its slot while it works; a cold Native create holds it until its sandbox's guest answers. On Kubernetes that is the pod's scheduling and start, which has its own readiness budget, then at most 5 s of waiting for the guest once the pod's proxy is reachable. A wake whose restore claim stays fenced by a stale owner retries in place for 2 s, then hands the slot back and is requeued instead (see the retry deferral switch below), so the cap counts active work. Among the operations the dispatcher claims, at most one per sandbox executes under a live claim at a time, across every controller replica, in request order; a stale claim on a sandbox is reclaimed before anything else there starts, and a delete waits for one running under a live claim, an earlier create, or the sandbox's earliest operation while that one is due, but not for other earlier work waiting out a retry backoff. Requesting a delete cancels the sandbox's earlier creates that are queued or waiting out a backoff, so the delete waits only for a create it could not cancel: one whose attempt was running, or whose claim had gone stale, when the delete arrived. That attempt finishes, and if it would retry, or the dispatcher hands the create back unrun, the create ends canceled instead, so a create never runs after its sandbox's delete. A create reclaimed while its earlier execution still runs in the same dispatcher is the exception: it is handed back unchanged, and the delete waits for its next attempt. Lifecycle paths outside the dispatcher (ECW pause, resume and connect, and reconcilers) are not serialized by this. Freed slots refill on the next 25 ms claim tick, at most 64 per tick. So throughput is roughly this divided by mean execution time, up to 2,560 operations a second. Executions draw on the cluster controller's `space_user` Postgres pool, which most other reconcilers share (`POSTGRES_POOL_MAX_CONNECTIONS`, default 25). Raising this adds contention for that pool, and an execution whose claim renewal or final status write can't get a connection within the pool's acquire timeout is abandoned and runs again once its claim goes stale, repeating any work it had already done. See [Sizing dispatcher execution concurrency](#sizing-dispatcher-execution-concurrency). |
| `SPACE_PUBLIC_OPERATION_DISPATCHER_TEARDOWN_RESERVED_SLOTS` | 2 | Of the execution slots above, how many only teardowns may use: sandbox deletes, including ECW kills, and Native `:kill`. Deletes and kills share this one reservation; neither has slots of its own. A teardown can then start while other work holds every other slot. Other work never takes a reserved slot, even while no teardown is waiting, because a teardown arriving later would otherwise wait for long-running work to finish. A teardown may also use any other free slot. At least one slot always stays open to other work, so the reservation is at most the slot count minus one. A value above 127 clamps to it, `0` turns the reservation off, and a non-number keeps the default. A delete still waits for an operation running on its sandbox and for an earlier create it could not cancel. While only reserved slots are free, a claim that finds no teardown to start makes the dispatcher wait 250 ms before claiming again, unless an execution finishes first, so a teardown requested then waits up to that long. |
| `SPACE_PUBLIC_OPERATION_DISPATCHER_OTHER_RESERVED_SLOTS` | 2 | While other work is waiting, teardowns leave free the last this-many free slots that other work may use, however many operations of either class are already running, so other work can start while teardowns hold every other slot. The slots kept are free ones, not a share of the pool: the teardown reservation is never among them. While no other work is waiting, teardowns may use these too; they finish quickly, so other work that arrives later waits only briefly. It never takes the slots owed to teardowns: what is left of their reservation or, with the reservation off, one free slot while no teardown is running, so other work cannot shut teardowns out. So it is at most the slot count minus the teardown reservation, or minus one with the reservation off. A value above 128 clamps to it, `0` turns it off, and a non-number keeps the default. |
| `SPACE_PUBLIC_OPERATION_DISPATCHER_ORG_SLOT_LIMIT` | 8 | The most execution slots one organization's operations other than teardowns may hold at once while another organization has such work waiting, counted across every controller replica. An organization is waiting while it has such work due and holds fewer slots than this, so organizations already at the limit do not hold each other to it, so one organization's slow or stuck work leaves slots for the others. Teardowns are not limited and do not count. Neither do operations the API runs itself as it creates them, such as a native create that claims a warm-pool sandbox at admission: they hold no dispatcher slot, so the limit bounds the slots an organization holds, not all of its concurrent work. While no other organization is waiting, the organization may go past it, up to the headroom below. A value above 128 clamps to it, `0` turns the limit off, and a non-number keeps the default. Operations past the limit wait in the queue. After a claim takes nothing because this limit holds back every due operation other than a teardown, which with organizations past their limit happens only while no more than the headroom below is free, the dispatcher waits 250 ms before claiming again, unless an execution finishes first, so work another organization submits meanwhile waits up to that long. Work held back only by earlier work on its sandbox, or by a row another transaction holds locked, does not slow the claims. |
| `SPACE_PUBLIC_OPERATION_DISPATCHER_ORG_SLOT_HEADROOM` | 2 | How many of the slots open to other work organizations past their limit leave free while no other organization is waiting, so another organization's work that arrives later can start without waiting for theirs to end. The slots left are free ones, counted at each claim, so slots other organizations already hold do not count toward it, and organizations past their limit at once share what is left: alone on an idle dispatcher, an organization still gets every slot open to other work but these, and two organizations both at their limit together get every free slot but these. `0` lets one organization use every such slot; a value at least the slot count minus the limit keeps the limit strict. A value above 128 clamps to it, and a non-number keeps the default. |
| `SPACE_PUBLIC_OPERATION_DISPATCHER_KEYED_CLAIM_ENABLED` | on | Kill switch for per-sandbox serialization. `0`, `false`, `False` or `FALSE` turns it off; `1`, `true`, `True` or `TRUE` keeps it on; any other value, including `off`, keeps the default (on). Off restores the unkeyed claim, in which nothing holds a delete back behind a create's running attempt: the delete can finish first, and the create, finding no active delete when its attempt ends, retries. A delete that finds no sandbox row is the exception: while a create of the sandbox is queued or running, the delete's execution waits for it instead of finishing, then deletes the sandbox if that create recorded one. Independent of retry deferral. |
| `SPACE_PUBLIC_OPERATION_DISPATCHER_RETRY_DEFERRAL_ENABLED` | on | Kill switch for retry deferral, with the same spellings as the keyed switch. On, an execution blocked on a fenced restore claim keeps retrying in its slot for 2 s, and one a node drain refuses for now is handed back at once; either is then requeued without spending an attempt, after the executor's hint (5 s, or the drain's 10 s) plus an equal-jittered eighth of the time since its first claim; that jittered term is capped at 60 s, so the longest delay is 65 s, or 70 s for a drain's refusal. Off, the fenced restore claim's wait stays in the execution's slot, and a drain's refusal for now is requeued as a transient retry, which spends an attempt, so the operation fails once its attempts run out, after about 2.5 minutes. A drain's refusal is for now when, under a v2 drain or a drain state this build doesn't know, the API's drain gate refuses a wake, start, restore, resume, resource update or rollback with restart of a sandbox that isn't stopped, or a pause or checkpoint of one once the node is drained or terminating; when it refuses those calls of a stopped sandbox while the node is being undrained or its drain state is one this build doesn't know; and when the API's wake paths find an activation refused by a sealed node whose drain is recorded. It is until the node is undrained, and is requeued as a transient retry that spends an attempt whichever the switch, when the drain gate refuses a stop, a kill or a rollback without restart, or those calls of a stopped sandbox under a v2 drain that isn't being undrained; when the API's wake paths find an activation refused by an orphaned seal ([troubleshooting](troubleshooting.md#a-v2-node-drain-that-waits)); and when a sealed node itself refuses a call the drain gate let through, such as a resume, a checkpoint or a rollback, which it refuses until it is unsealed. Whichever bound ends a drain's wait, the operation records `terminal_error_code` `service_unavailable` and `terminal_error.cause` `node_draining_v2`. A deferred operation of a kind with an age deadline keeps it. Every deferring operation is also bounded by a 36-minute window of wall-clock time from its first claim, so dispatcher downtime, backpressure requeues and earlier counted retries count toward it; past it, the operation fails with its `retry_attempts_exhausted` error, which then also carries `deferred_retry_window_ms` and `elapsed_since_first_claim_ms`. Independent of the keyed claim. `space-api` reads it too, for the operations it executes inline. |
| `SPACE_NATIVE_ORG_SANDBOX_LIMIT` | unset | Most live sandboxes one organization may hold when `POST /v1/sandboxes` admits a new create; unset or empty means no limit, and `0` fails startup. Counts every sandbox of the org, whoever owns it and whatever API created it, that is not `failed`, `quarantined` or `deleted`, plus the org's native creates still in flight without such a live row. A create at the limit gets `429` `quota_exceeded` with `retryable: false`, no `Retry-After`, and the message `organization sandbox limit of N reached`. A delay does not lift it: it lifts once a delete completes (a `deleting` sandbox still counts) or an in-flight create ends. Only native creates are checked; ECW, fork and admin creates are not limited, though their sandboxes count. Creates are serialized per org within twice a headroom below the limit (the headroom is a tenth of the limit, at least 64): a limit of 128 or less is exact, and above that the count exceeds the limit only if more than the headroom's worth of creates are admitted at the same moment, by at most that excess. A serialized create waits at most 2 s (or the application role's shorter `lock_timeout`) for each lock it takes, holding a database connection meanwhile, so a federated caller with both an org and a per-user limit can wait about 4 s; a longer wait, or a create whose count moves into the headroom while it waits, answers the retryable `503` `service_unavailable`. A non-integer or negative value fails startup. |
| `SPACE_NATIVE_ORG_SANDBOX_LIMIT_OVERRIDES` | unset | JSON object mapping organization IDs to their own limit, which takes precedence over `SPACE_NATIVE_ORG_SANDBOX_LIMIT` (for example `{"0190d5a4-2b4e-7c3e-8f00-000000000001": 50}`). Applies even when that variable is unset. An override of `0` refuses every native create of that org. Invalid JSON, a key that is not a UUID, a negative or non-integer value, or an organization listed twice fails startup. |
| `SPACE_NATIVE_SUBJECT_SANDBOX_LIMIT` | unset | Most live sandboxes each federated-identity subject may hold, counted the same way over the sandboxes it owns and the creates it requested, in addition to its organization's limit, and serialized the same way per subject. Local callers are not limited by it. A create at the limit gets the same `429` `quota_exceeded` with the message `sandbox limit of N per user reached`. `0`, a negative or a non-integer value fails startup. |
| `SPACE_NATIVE_CREATE_POOL_CLAIM_ENABLED` | off | Env master for claiming a ready warm-pool slot when `POST /v1/sandboxes` admits a create, under the `space-native-create-pool-claim` flag (falls back off). Every `space-cluster-controller` replica must understand claim-carrying create payloads before this is turned on. |
| `SPACE_IMPLICIT_WAKE_ACTIVITY_ENABLED` | off | API: whether the wake the system queues for a session records the session's activity (`command`, or `access` for a reattach to a process that already started or a file watch), so the cluster controller judges the sandbox's `auto_lifecycle.wake.on` by that activity when the wake runs. Off, every such wake runs by the command rule, as before this switch. Turn it on only once every `space-cluster-controller` replica runs a release that reads the activity, since older ones reject the wake's payload. Before rolling a controller back, turn it off and let the wakes queued with it finish. `1`, `true`, `yes`, `on` or `enabled` turns it on; anything else keeps it off. |
| `SPACE_ADMIN_CREATE_REQUESTED_BY_ENABLED` | on | API: whether an admin sandbox create records the administrator who submitted it in the create operation's payload, which the admin operations API returns as `requested_by_user_id`. On by default, so admin creates record the operator. The operation's `actor_user_id` stays the sandbox owner either way. Off, admin creates report no requester. Controllers before #1303 (`e083c944e`) reject the create's payload, and the API does not check their version. So turn it off when upgrading from a release before #1303, since the chart rolls the API and the controllers out together, and turn it on again once every `space-cluster-controller` replica runs this release. Also turn it off before rolling a controller back below #1303. A replica started with it on keeps sending the field until it exits, shutdown drain included, so wait until every such API replica has exited, then until the admin creates queued with the field have finished, and only then roll the controller back. `0`, `false`, `no`, `off` or `disabled`, in any case, turns it off; unset or anything else keeps it on. |
| `SPACE_NATIVE_CREATE_CLIENT_ATTRIBUTION_ENABLED` | off | API: whether a native create (`POST /v1/sandboxes`) records the caller's allowlisted `X-Client-ID` in the create operation's payload, so the `sandbox.api.*` metrics its executor emits, inline or on the cluster controller's dispatcher, carry that `client_id` instead of `unknown`. Off, native creates go in without it, as before this switch. Both the API and `space-cluster-controller` execute these creates, and older releases of either reject the create's payload, so turn it on only once every replica of both runs this release. Before rolling either back, turn it off. A replica started with it on keeps sending the field until it exits, shutdown drain included, so wait until every such API replica has exited, then until the native creates queued with the field have finished, and only then roll back. `1`, `true`, `yes`, `on` or `enabled` turns it on; anything else keeps it off. |
| `SPACE_FORK_PUBLIC_TARGET_ID_ENABLED` | off | API: whether a new fork operation records its source sandbox in `target_id` as `sbx_<uuid>`, the form every other sandbox operation records, instead of the bare UUID. Off, forks keep the bare UUID, as before this switch. Readers in this release match both forms, so the admin operations `target_id` filter and `GET /v1/sandboxes/{id}/lifecycle-events`, which carries the events of forks of the sandbox, answer the same either way. Older `space-api` and `space-cluster-controller` releases match a fork's source by the bare UUID alone, in the sandbox delete guard, snapshot retention and fork capture, and cannot see a fork recorded in the `sbx_` form. Turn it on only once every replica of both runs this release. Before rolling either back: turn it off on every `space-api` replica; wait for the fork requests those replicas were already admitting to finish; then wait until `SELECT operation_id, state, target_id FROM public_operations WHERE kind = 'fork_sandbox' AND state IN ('queued', 'running') AND target_id LIKE 'sbx\_%'` returns no rows. The admin operations list cannot stand in for it: it returns at most 250 operations, and two separate reads can miss a fork that moves between queued and running. Only then roll back. `1`, `true`, `yes`, `on` or `enabled` turns it on; anything else keeps it off. |
| `SPACE_NATIVE_HIDDEN_OPERATIONS_ORGS` | empty | Orgs that may use the native operations hidden by default, the ones `/openapi-full.json` marks `x-space-m1-status: incubating-hidden`: `*` for every org, or comma-separated SPACE org ids. `*` must stand alone, and an invalid entry or a value that is not valid Unicode fails startup. The org is the request's effective org, the one that owns the data. For an integration key that asserts a federated owner, that is the org SPACE materialized for the owner: its own id, listed by the admin API's `GET /admin/api/v1/orgs` as `Federated <issuer> org <upstream org id>` once the owner has made a request, not the upstream org id the integrator sends, and not the key's own org. For every other org a hidden route answers `404 not_found` and a hidden lifecycle action answers `400 invalid sandbox action`, exactly as a route or action that does not exist, unless the `space-native-hidden-operations` flag opens them. `/openapi.json` omits hidden operations for every caller; `/openapi-full.json` documents them and requires a native credential, which need not resolve an owner. |
| `SPACE_NATIVE_HIDDEN_OPERATIONS_FLAG_ENABLED` | on | Env master for the `space-native-hidden-operations` flag (subject: SPACE org id, attribute `operation_id`, falls back off). `off` (or `false`, `0`, `no`, `disabled`) closes every org the flag opened; orgs listed in `SPACE_NATIVE_HIDDEN_OPERATIONS_ORGS` stay open. Empty, `on`, `true`, `1`, `yes` or `enabled` keeps it on; any other value fails startup. |
| `SPACE_NATIVE_CREATE_INLINE_ENABLED` | on | Kill switch for running a native create that won an admission-time warm-pool claim inside the `POST /v1/sandboxes` request instead of leaving it queued for the dispatcher. Read only while admission-time claiming is on; off keeps those creates queued. The API then runs the create executor itself, so it needs the same create settings as `space-cluster-controller` (for example `SPACE_BYOK_VOLUME_ENCRYPTION` and `SPACE_PUBLIC_OPERATION_DISPATCHER_RETRY_DEFERRAL_ENABLED`). Shutdown waits for a create already running inline within the drain budget; one still running at exit goes stale and the dispatcher re-drives it. Once the API is draining, or when all its inline permits (`SPACE_NATIVE_INLINE_MAX_CONCURRENT`) are held, a create that wins a claim is left queued for the dispatcher. |
| `SPACE_NATIVE_CREATE_INLINE_WAIT_MS` | `2000` | How long the create request waits for that inline execution before answering. A create that finishes within the wait answers with its terminal record in the response's `operation` field, so the client need not poll. Past the wait the request answers without it and the execution continues in the background; a malformed value uses the default, and values above 30000 are capped. |
| `SPACE_NATIVE_INLINE_OPERATIONS_ENABLED` | off | `space-api`: env master for executing native lifecycle operations inline, in the API process that admitted them, instead of leaving them queued for `space-cluster-controller`, under the `space-native-inline-operations` flag (subject: SPACE org id; falls back on, so with no flag backend this master decides). It applies to the kinds in `SPACE_NATIVE_INLINE_KINDS`: a `POST /v1/sandboxes` create that takes no warm-pool slot, `POST /v1/sandboxes/{sandbox_id}:wake`, `:resume` and `:start`, and the wake the system queues for a command, a process session or a session attach on a sandbox at rest. A create is still held to its quota first, and a replay answers as before. Each still records its operation exactly as when off, and runs it inline only when admission claims it: nothing else for its sandbox is queued or running, the process has a permit free and is not draining, and the organization is under `SPACE_NATIVE_INLINE_ORG_LIMIT`. Otherwise the operation is queued for the dispatcher, behind that work. The route answers `202` without waiting for it, and the API needs the controller's execution settings (for example `SPACE_BYOK_VOLUME_ENCRYPTION`). If the API process dies mid-execution, the dispatcher re-drives the operation once its claim goes stale. Turn this on only once every `space-api` process, on every surface (admin included), runs a release that takes the per-sandbox queue lock when it inserts an operation, and turn it off before `SPACE_PUBLIC_OPERATION_DISPATCHER_KEYED_CLAIM_ENABLED`: an inline claim is sound only while every insert takes that lock and the dispatcher claims keyed. A caller's `:wake` never joins a system wake that is already running inline: it is queued behind it and completes as already done. A create that wins an admission-time warm-pool claim is not governed by this master, the kinds below or the flag: `SPACE_NATIVE_CREATE_INLINE_ENABLED` alone decides whether it runs inline, as before. At startup each `space-api` process logs `native inline execution configuration` with this master, the kinds, permits and organization limit below, its route-signing authority and the warm-pool create's switches, as they took effect. `operations.inline.admission` counts, by `path` and `reason`, each new create or wake the process could run inline: `env_off` when these switches (or, for a warm-pool create, `SPACE_NATIVE_CREATE_INLINE_ENABLED`) kept it from being offered, `flag_off` when the flag held its organization back, and `saturated`, `disabled`, `org_limit` and the others for one offered but left queued. |
| `SPACE_NATIVE_INLINE_KINDS` | empty | `space-api`: comma-separated operation kinds the master above enables inline. Only `create_sandbox`, `wake_sandbox`, `resume_sandbox` and `start_sandbox` can be named; any other value is ignored with a warning. `create_sandbox` governs cold creates only, never a warm-pool create (see the master above). Size the permits before listing a kind. An inline execution starts as soon as admission claims it and holds its permit for its whole first attempt, while the dispatcher starts at most its slots' worth and queues the rest; each sandbox-manager runs only `SPACE_SBXMGR_ACTIVATION_ADMISSION_MAX_CONCURRENT` (5) activations at once, and executions past that wait inside it, sharing its time. On a two-worker Kind bench at the default 128 permits per API process, 50 concurrent inline creates were 67% slower than the dispatcher at p50 (28% at p95) and 50 concurrent wakes 82% slower (62% at p95), though neither waited in the queue; with 6 permits per process, creates were back at parity. Keep `SPACE_NATIVE_INLINE_MAX_CONCURRENT` times the API processes near the workers' activation capacity (about 5 per worker). Inline creates are also outside the dispatcher's per-organization slot limit; `SPACE_NATIVE_INLINE_ORG_LIMIT` bounds them per organization (see the cost of its count in its row). |
| `SPACE_NATIVE_INLINE_MAX_CONCURRENT` | `128` | `space-api`: inline executions one API process runs at once, including warm-pool creates. A request that finds every permit held records its operation queued for the dispatcher. `0` turns all inline execution off; values above 1024 are capped and a malformed value keeps the default. A process without a route-signing authority executes nothing inline. |
| `SPACE_NATIVE_INLINE_ORG_LIMIT` | unset | `space-api`: the most operations other than teardowns one organization may have executing inline at once, across every API process, warm-pool creates included. Admission counts the organization's live inline claims in the transaction that records the operation, and records it queued for the dispatcher once the count reaches the limit. The limit is soft: admissions for one organization that commit at the same moment each count only claims committed before them, so together they can pass it by up to their number less one. Unset, empty or `0` sets no limit; a value that is not a number sets none, with a warning. Inline claims are not counted by `SPACE_PUBLIC_OPERATION_DISPATCHER_ORG_SLOT_LIMIT`, and dispatcher claims are not counted here. |
| `SPACE_REDIS_URL` | unset | |
| `SPACE_GRPC_CLIENT_MAX_CONNECTION_AGE_SECS` | off | |
| `SPACE_CLUSTER_API_ENDPOINT_DISCOVERY` | `off` | `off` or `kubernetes` (EndpointSlice per-RPC balancing for cluster-api clients; rollout gate). |
| `SPACE_PUBLIC_CURSOR_SECRET` | **required** | |
| `SPACE_DATA_PLANE_PUBLIC_URL` | empty | Empty yields relative URLs. |
| `SPACE_DATA_PLANE_INTERNAL_URL` | unset | `http://` origin of the data plane as the API reaches it. Enables streaming command creation (`Accept: text/event-stream`); unset answers those requests with the JSON handle. Streams relayed this way end when the API shuts down. |
| `SPACE_FEDERATED_GRANT_AUDIENCE`, `SPACE_FEDERATED_IDENTITY_ISSUER`, `SPACE_FEDERATED_REJECTED_SUBJECTS` | `credential-provider`, `space`, `[]` | |
| `SPACE_E2B_HOME_WORKDIR_TEMPLATES`, `SPACE_ECW_HOSTS` | `code-runtime`, none | E2B routes return 404 without hosts. |
| `SPACE_CLUSTER_ID` | unset | Required for route signing. |
| `SPACE_CREATE_COMMAND_READY_TIMEOUT_SECS`, `SPACE_CREATE_DATA_PLANE_READY_TIMEOUT_SECS` | built-in | Create-path waits for command and data-plane readiness. |
| `SPACE_DATA_PLANE_UPLOAD_ADMISSION` | off | Data plane: admit ECW `POST /files` uploads under the per-replica, per-org and per-sandbox limits below; rejected uploads get 429 with a jittered `Retry-After`. Accepts `true`/`1`/`yes`/`on` and their negations. Uploads to a sandbox whose route has no org id are refused with 500 while it's on, since admission is charged to the org. It and the limits below are ECW's alone: Native `files:write` and `files:write_batch` have their own switch, `SPACE_DATA_PLANE_NATIVE_UPLOAD_ADMISSION`. |
| `SPACE_DATA_PLANE_MAX_CONCURRENT_UPLOADS`, `SPACE_DATA_PLANE_MAX_IN_FLIGHT_UPLOAD_BYTES` | 64, 1 GiB | Per-replica upload slots and byte budget. Each upload reserves its declared `Content-Length` rounded up to a KiB, or its path's body limit (256 MiB, or 1 MiB for JSON) when none is declared, so the 1 GiB default fits four undeclared-length uploads at a time, from four different orgs at the default per-org share. A reservation is capped at the whole budget: a budget smaller than one upload admits uploads one at a time and is exceeded by that upload. Both must be non-zero. |
| `SPACE_DATA_PLANE_UPLOAD_ADMISSION_WAIT_MS` | 2000 | How long an HTTP/1.x upload waits for every slot and reservation, its sandbox's, its org's and the replica's, before the 429. HTTP/2 uploads don't wait: an HTTP/2 connection's streams share its flow control, so an upload left unread would hold back the others. They take what's free at once or get the 429. |
| `SPACE_DATA_PLANE_MAX_CONCURRENT_UPLOADS_PER_ORG`, `SPACE_DATA_PLANE_MAX_IN_FLIGHT_UPLOAD_BYTES_PER_ORG` | 16, 256 MiB | Each org's share of a replica's upload slots and byte budget, a quarter of the defaults above, so one org can't take the replica. Keyed by the sandbox's org, not the client. Reservations are made and capped as for the replica's budget, so an undeclared-length upload fills the default byte share, and every other upload from the org on the replica that reserves any bytes waits for it and gets 429 if the admission wait runs out first, or at once over HTTP/2. Uploads that declare `Content-Length` reserve only that, so several fit at once. Both must be non-zero. |
| `SPACE_DATA_PLANE_MAX_CONCURRENT_UPLOADS_PER_SANDBOX`, `SPACE_DATA_PLANE_MAX_IN_FLIGHT_UPLOAD_BYTES_PER_SANDBOX` | 4, 256 MiB | Each sandbox's share. The byte share fits one full-size upload, which an undeclared-length upload fills. Both must be non-zero. |
| `SPACE_DATA_PLANE_ORG_TRANSFER_BYTES_PER_SECOND`, `SPACE_DATA_PLANE_ORG_TRANSFER_BURST_BYTES` | 100000000, 1000000000 | Per-org token bucket on each replica for `POST /files` request bodies and `GET /files` response bodies together. An HTTP/1.x upload over the rate slows through TCP backpressure rather than failing, but one that arrives while its org owes more than the admission wait could sleep off gets 429 before it takes any permit, and an admitted one that meets more than 15 s of debt, which the org's other transfers can run up meanwhile, ends with 429 and frees its permits rather than hold them through the sleep, unless that frame is the last of a body that declared its length; bytes are counted as the data plane reads them, before the throttle holds a frame, so what crosses the wire can run ahead by about a frame per upload plus socket buffering. HTTP/2 uploads and downloads are never slowed, since their streams share an HTTP/2 connection's flow control with other requests (a download's with other sandboxes' calls on a pooled backend connection). Their bytes are charged to the bucket as they move, and a new one gets 429 while the org owes the bucket, which is most of the time while the org's HTTP/1.x uploads are being slowed. So the rate binds a download only as it starts: downloads started while the org owes nothing all run as fast as their clients read them, however many there are. An org's HTTP/2 uploads can run ahead of the rate by at most its in-flight byte share, or one upload's 256 MiB body limit if the share is smaller. Starting values for testing, not measured ones. The per-org buckets are a bounded cache, swept in the background at most once a minute, started by a transfer: unreferenced buckets that are full or have sat idle for 10 minutes are dropped, and when a new org would take a replica past 65,536 tracked orgs the fullest unreferenced ones go, at most once a second. The org's next transfer then starts from a full burst, whatever the dropped bucket still had or owed. The rate accepts `off`; every other value, the burst included, must be non-zero. Applies only with upload admission on. |
| `SPACE_DATA_PLANE_UPLOAD_MIN_BODY_BYTES_PER_SECOND`, `SPACE_DATA_PLANE_UPLOAD_MIN_BODY_RATE_WINDOW_MS` | 65536, 15000 | An admitted upload must deliver rate × window bytes in each consecutive window of time spent waiting on the client, or it ends with 408 and frees its permits. Time in the byte-rate bucket or spent spooling and writing to the guest doesn't count. At the defaults that's 960 KiB per 15 s, so an upload smaller than 960 KiB must finish before the pod has waited 15 s on its client in total. It applies to HTTP/1.x uploads only: an HTTP/2 upload shares its connection's flow control with other requests, so it isn't held to the floor; the time limit below bounds how long it holds its permits instead. The rate accepts `off`; every other value, the window included, must be non-zero. Applies only with upload admission on. |
| `SPACE_DATA_PLANE_UPLOAD_HTTP2_MAX_DURATION_MS` | 600000 | How long after admission an HTTP/2 upload may take to finish before it ends with 408 and frees its permits; a body whose declared length has all arrived gets 5 s more for its end, which an HTTP/2 client may send in a frame of its own. A time rather than a rate, so another stream's slowness on the connection can't trip it early: at the default a full-size 256 MiB upload has it at about 450 KB/s. Accepts `off`, which lets a stalled HTTP/2 upload hold its permits until its client gives up; otherwise it must be non-zero. Applies only with upload admission on. |
| `SPACE_DATA_PLANE_NATIVE_FILES` | `off` | Data plane: `serve` answers Native `files:*` under `/v1` and `/api/v1`, with each request authorized and prepared by the API's activation listener at `SPACE_INGRESS_ACTIVATION_ENDPOINT` (see [architecture](architecture.md#native-files-on-the-data-plane)); `off` leaves the routes unmounted. Any other value is refused at startup, and so is `serve` without that endpoint. The listener must admit the data plane's identity in `SPACE_CLUSTER_API_AUTH_ALLOWED_SERVICE_ACCOUNTS`, and the data plane must reach the sandbox runtimes the API grants. With it on, keep `SPACE_DATA_PLANE_SHUTDOWN_GRACE_SECS` at least the time a request may take to send its body, plus the 135 s it may wait for its sandbox to wake, plus its transfer time. |
| `SPACE_INGRESS_ACTIVATION_ENDPOINT`, `SPACE_INGRESS_ACTIVATION_TLS_SERVER_NAME` | unset | On the data plane with Native files served: the API's activation listener, an HTTPS URL, and optionally the name its certificate is checked against. The data plane calls it with its cluster-API credential (`SPACE_CLUSTER_API_TOKEN_PATH`). The internal API reads the same settings; see [internal RPC TLS](internal-rpc-tls.md#ingress-activation-delegation). |
| `SPACE_DATA_PLANE_NATIVE_UPLOAD_ADMISSION` | off | Data plane, with `SPACE_DATA_PLANE_NATIVE_FILES=serve`: admit Native `files:write` and `files:write_batch` under the per-replica, per-org and per-sandbox limits below, apart from ECW's upload admission and its budgets. A write is admitted after it is authorized and before its body is read: it takes a slot and reserves its declared `Content-Length`, or its route's body limit (about 22 MiB for a write) when it declares none, from its sandbox's, its org's and the replica's budgets. A refused write gets the Native `rate_limited` 429 with a `Retry-After` of 1 to 5 seconds, and counts in `data_plane.upload.rejected` with `surface:native`, beside ECW's `surface:ecw` refusals. ECW's org transfer rate, minimum body rate and HTTP/2 duration limit don't apply to Native writes. Accepts `true`/`1`/`yes`/`on` and their negations. |
| `SPACE_DATA_PLANE_MAX_CONCURRENT_NATIVE_UPLOADS`, `SPACE_DATA_PLANE_MAX_IN_FLIGHT_NATIVE_UPLOAD_BYTES` | 256, 1 GiB | Per-replica Native write slots and byte budget. A write's peak memory is about twice its reservation, since its read body and parsed base64 are alive together briefly, and so are the base64 and the decoded chunks, so the default byte budget can hold about 2 GiB, on top of ECW's uploads. Size the replica's memory limit for it, or lower the budget. Both must be non-zero. |
| `SPACE_DATA_PLANE_NATIVE_UPLOAD_ADMISSION_WAIT_MS` | 2000 | How long a Native write waits for every slot and reservation before the 429, as long as the guest queues a file operation that finds its slots busy. Over HTTP/1.x every write waits. Over HTTP/2 a write waits only if it declares a `Content-Length` of at most 64 KiB, a sixteenth of an HTTP/2 connection's 1 MiB receive window, so a burst of small writes past a sandbox's slots waits for them. A larger write, or one that declares no length, takes what's free at once, as ECW uploads do over HTTP/2: a waiting stream's unread body holds back the other streams on its connection, and a few large ones could hold back the very writes whose slots they wait for. `0` refuses at once whatever is not free. |
| `SPACE_DATA_PLANE_MAX_CONCURRENT_NATIVE_UPLOADS_PER_ORG`, `SPACE_DATA_PLANE_MAX_IN_FLIGHT_NATIVE_UPLOAD_BYTES_PER_ORG` | 64, 256 MiB | Each org's share of a replica's Native write slots and byte budget, a quarter of the defaults above, keyed by the sandbox's org. Both must be non-zero. |
| `SPACE_DATA_PLANE_MAX_CONCURRENT_NATIVE_UPLOADS_PER_SANDBOX`, `SPACE_DATA_PLANE_MAX_IN_FLIGHT_NATIVE_UPLOAD_BYTES_PER_SANDBOX` | 8, 256 MiB | Each sandbox's share: the 8 file operations its guest runs at once, and room for 8 full-size writes or batches. Both must be non-zero. |
| `SPACE_DATA_PLANE_SHUTDOWN_GRACE_SECS` | unset | Data plane: how long live streams keep running after SIGTERM before they're cancelled. Unset, they run until they end or the termination grace period kills the process; a second stop signal ends the drain either way, without waiting for a `Process.Start` that's still opening. Keep it plus 5 seconds within the pod's termination grace period minus its preStop delay. Values under 8 seconds, the stream-open budget, are rejected, so an ECW `Process.Start` already opening at SIGTERM can report itself. See [architecture](architecture.md) for what each stream kind sees. |

### Sizing dispatcher execution concurrency

`SPACE_PUBLIC_OPERATION_DISPATCHER_EXECUTION_CONCURRENCY` sets how many
operations the leading cluster-controller replica runs at once. Raising it is
a configuration change, but five limits bound what it buys, and the first two
have to change with it:

1. **The controller's Postgres pool.** Executions share the controller's
   `space_user` pool with most reconcilers. `POSTGRES_POOL_MAX_CONNECTIONS`
   (default 25) sizes it, and the controller's `space_creds` pool too; a query
   waits up to `POSTGRES_POOL_ACQUIRE_TIMEOUT_SECS` (default 5) for a free
   connection. An execution holds a connection only while one of its
   statements or transactions runs, but every execution renews its claim every
   20 s and writes its result when it ends, so the pool has to hold the
   executions' statements on top of what the reconcilers already use. Raise
   the pool with the concurrency, and confirm the headroom with the pool
   metrics below rather than by a fixed ratio.
2. **Postgres `max_connections`.** Every controller process opens both pools
   and one more connection for the node-drain listener, and the standby
   replica and a rolling-update surge pod can open as many. With a pool size
   of P, the controller can hold `(2 × P + 1) × (replicas + surge pods)`
   server connections: 153 at the default of 25 with two replicas and one
   surge pod, 387 at 64. The sum over every service has to stay below
   `max_connections`, less `superuser_reserved_connections` and the sessions
   operators open, so that a service runs out of its own pool before the
   server refuses it a connection. The Kind budget in
   `infra/space/kind/charts/space-postgres/values.yaml` is a worked example:
   it holds 1,328 of 1,400 connections, so a controller pool of 64 there
   (234 more) needs `max_connections` raised as well.
3. **Claim cost.** Each claim reads the whole due backlog under one
   cluster-wide advisory lock, and a tick that finds the lock held claims
   nothing, so claim cost grows with the backlog, not with the slot count.
   Freed slots refill on the next 25 ms tick, at most 64 per tick.
4. **Node activation admission.** Each sandbox-manager runs at most
   `SPACE_SBXMGR_ACTIVATION_ADMISSION_MAX_CONCURRENT` (5) activations at once,
   starting at most 5 a second after a burst of 10, and holds the rest up to
   30 s before refusing them. Slots beyond that many per worker node wait in
   the sandbox-manager rather than doing work.
5. **Cluster activation admission.** Every activation in the cluster draws on
   one Redis token bucket, 60 a second by default
   (`SPACE_CLUSTER_ACTIVATION_ADMISSION_REFILL_RPS`). An activation it refuses
   is requeued without spending a retry attempt.

The slot reservations do not grow with the concurrency. Teardowns keep their
reservation (`SPACE_PUBLIC_OPERATION_DISPATCHER_TEARDOWN_RESERVED_SLOTS`, 2),
and an organization alone leaves its headroom free
(`SPACE_PUBLIC_OPERATION_DISPATCHER_ORG_SLOT_HEADROOM`, 2), so one
organization on an idle dispatcher gets the concurrency less four: 12 of the
default 16. While another organization is waiting, each one is held to
`SPACE_PUBLIC_OPERATION_DISPATCHER_ORG_SLOT_LIMIT` (8) whatever the
concurrency, so raise that limit too if several organizations should share a
larger dispatcher.

**What pool starvation looks like.** A claim renewal or result write that
cannot get a connection within the acquire timeout fails, and the dispatcher
abandons the execution: it logs `public-operation-dispatcher execution
failed` with the pool timeout, records nothing, and drops the execution at its
next await point, though work a node already started keeps going. The
operation reads `running` until its claim goes stale, 60 s after its last
renewal. The dispatcher then reclaims it before anything else on its sandbox
starts and runs it again, repeating any work it had already done; the
operation's events show a second `claimed` event. Callers see no error, only an
operation that takes about a minute longer. `operations.stale_claim` counts a
related case, an execution that finished after its claim went stale and found
it already taken; it should stay at 0.

**Metrics to watch** while changing the concurrency or the pool:

| Metric | What it shows |
| --- | --- |
| `operations.dispatcher.in_flight` against `operations.dispatcher.capacity`, and `operations.dispatcher.other_in_flight` against `operations.dispatcher.other_capacity` | Slot use. The second pair at its capacity means work other than teardowns is waiting for a slot. |
| `operations.backlog.total.queued` and `operations.backlog.total.oldest_queued_age_seconds`, then `operations.backlog.queued` by `kind` | Operations waiting for a claim, and the oldest one's age. A count or age that keeps growing means the queue is not draining; see [Public operations backlog](observability.md#public-operations-backlog). |
| `operations.queue_wait_ms` (p50 and p95, by `kind`) | How long a claimable operation waited for a slot. A stale reclaim is not counted. |
| `operations.duration_ms` (p50, p95, p99, by `kind`, `state`, and `executor`) | End-to-end operation duration from creation to terminal completion (`created_at` to `completed_at` on the database clock), including queue wait and retries. For Native `wake_sandbox`, `state:succeeded` measures time-to-ready. For Native `create_sandbox`, fresh creates measure time-to-ready; a retry that finds an existing row can record `state:succeeded` before readiness is confirmed. |
| `db.pool.utilization`, `db.pool.connections_in_use` and `db.pool.acquire_total_ms` for the cluster controller, by `database_identity` | Pool headroom. `space_user` utilization near 1 and acquire times near the acquire timeout come before abandoned executions. |
| `operations.stale_claim` | Executions that finished after another claimant re-drove them. Should stay at 0. |
| `operations.requeued` (by `reason`) | `activation_backpressure` counts cluster admission refusals: past that point, more slots only queue behind the bucket. |
| `node.sandbox_admission.in_flight` and `node.sandbox_admission.queue_wait_ms` | Activations at the node limit, and how long they wait for it. |
| `cluster.sandbox_admission.rate.decision` | The cluster bucket's admissions and refusals. |

### Live cap

The live cap refuses an ECW activation that would give a client more sandboxes
with a live runtime than its cap: a create or fork, a connect or resume that
wakes a dormant sandbox, or a rebuild of a lost pod. The refusal is a `429`
with a `Retry-After` and a message naming the cap. It's checked before any
cluster activation token is spent wherever a new runtime is certain, and
otherwise where a pod is about to be created. A call that reaches a sandbox
whose runtime is still running is never refused.

On Kubernetes a client's count is the sandboxes whose live pods carry its
`space.pplx.net/client-id` label, plus admissions still in progress and, for
about half a minute, any admission that created (or may have created) a pod
the API's pod cache hasn't seen yet. Those are kept in Redis
(`SPACE_REDIS_URL`). The Direct substrate keeps no per-client inventory, so
the cap admits there. It counts only while
`SPACE_ACTIVATION_CLIENT_ATTRIBUTION_ENABLED` is on, since pods carry no
client label otherwise; with it off, every check admits. A Redis error, a cold
pod cache, or a missing Redis URL also admits. While the pod cache can't be
trusted (after a watch error, or during a re-list), the cap counts the recent
admissions alone, so the pods a stale cache still holds never cause a refusal;
recent admissions still can. Every decision is counted in
`sandbox.api.client_live_cap.decision`, tagged with the client key and the
reason, so a cap that can't see shows up as its own reason.

A pod counts until it ends or starts deleting. A paused sandbox keeps its
running pod and still counts. A stopped sandbox's pod ends with its VM, so
stopping, suspending or deleting a sandbox frees its place; so does the pod a
drain uses to re-place a stopped sandbox, which runs no VM. A terminating pod
doesn't count, so one left on a lost node doesn't hold its client's slot.

Pods count only once they carry the label. Pods created by an older release,
or while attribution was off, don't, and neither does a pod that later
replaces one of theirs without an ECW request: a sandbox with no recorded
activating client gets its client again only from an ECW create, fork,
connect or resume. Turn attribution on first; the cap undercounts each
client's older sandboxes until such an activation relabels them.

The cluster controller runs ECW operations it dispatches through its own
cap, so set the `SPACE_API_CLIENT_LIVE_CAP_*` variables, like the attribution
switch, the same on the API and the cluster controller. A component without
them doesn't cap, and emits no decision metric.

Per-client caps come from the `live` field of the client quotas flag, a map
from client id to cap (`unknown` sets the shared cap). The flag only tunes a
cap the environment enabled: a client's `live` entry applies only while the
matching variable above is set, and a `0` entry is ignored. Naming a client
in the flag moves it from the shared `unknown` cap to its own cap under the
per-client default, so it changes which cap applies. To cap only some clients,
set a high default and lower overrides. When the flag stops resolving, the
last valid value stands for ten minutes; after that the allowlist alone sets
which clients are listed. A client listed only in the flag then counts
under the shared `unknown` cap until the flag resolves again, so a long flag
outage can refuse unlisted clients that the shared cap no longer fits.

A client named in `SPACE_API_CLIENT_CONCURRENCY_KNOWN_CLIENTS` is a listed
client, so with only `SPACE_API_CLIENT_LIVE_CAP_UNKNOWN` set it has no live
cap.

## Templates and builds

Prefetch requires the catalog to confirm generic-only release resolution from the same database snapshot as its storage locations. Cached visibility alone does not authorize a download. Upgrade the catalog before template-manager; an older catalog cannot acknowledge this restriction, so prefetch pauses until it is upgraded. On-demand pulls retain their existing authorization.

| Variable | Default | Notes |
| --- | --- | --- |
| `SPACE_TEMPLATE_PREFETCH_ENABLED` | on | |
| `SPACE_TEMPLATE_PREFETCH_TAGS` | `seed:latest`, `code-runtime:latest` | |
| `SPACE_TEMPLATE_PREFETCH_VISIBILITY_ENFORCEMENT` | retired | Ignored; prefetch requires confirmed generic visibility. |
| `SPACE_TEMPLATE_ENVIRONMENT_PREFETCH_ENABLED` | off | Template-manager. On, prefetch also warms each tagged and latest release's twin for every environment the node can run, in that environment's cache partition. It reads the node's environments from node-manager's execution inventory. A template-manager that has never read them, from a node-manager that refuses or lacks it, warms as off, for 10 minutes from its first tick prunes no environment partition's tag pins and no release pins but an org-specific template's, and after that keeps only the legacy partition's tag pins. When reads fail after one succeeded, prefetch keeps using the last answer for 10 minutes and then treats the environments as unknown again; the 10 minutes for release pins count from the last read a tick made itself, not from when that tick finished its pulls or from a tick that used the last answer, and for a template's release pins from its own last latest-releases answer with the selector applied. Off, prefetch doesn't read them and behaves as before environments, and it drops any environment partition's tag pins a previous on left. Direct pools, lookups that name an environment, node partition labels and the environment placement gate's paths don't depend on it. Turn it on only once the release with environment selectors is deployed everywhere, the cluster API and every node's credential-manager included: a cluster API that predates selectors leaves them unapplied, so prefetch warms no twins and, 10 minutes after the last answer that knew what was bound, prunes release pins as before environments and drops each such lookup's own tag pin in its environment's partition. Another tag's pin there stays, as one whose lookup failed for another reason does; the environment partitions lose all their tag pins only once the node's environments are unknown too. An older credential-manager refuses a twin's `environments/<environment>/metadata.json`, so its pull fails. Template-manager reads it at startup, so turning it off takes a restart; the next prefetch tick then drops the environment partitions' tag pins. Dropping those pins doesn't free the twin builds already cached, though: eviction protects a pinned digest in every partition it's cached in, in both its planner and its execute-time recheck, so a twin stays while any pin names its digest, such as the original's legacy tag pin or a release pin within the latest-N window. The same holds for a node that stops running an environment with the switch on, and for a twin an on-demand lookup that requires its environment pulled. So each environment a node retires can leave one more copy of each pinned digest's rootfs that the cache budget can't reclaim. It's freed once no tag pin, release pin, live sandbox or warm pool names the digest, which happens when its tags move on and its release leaves the latest-N window, or by draining the node. Turn it off for at least one tick before rolling template-manager back to a release without it: an older one never prunes those tag pins. |
| `SPACE_TEMPLATE_CACHE_BUDGET_BYTES` | 100 GiB | 0 or an invalid value disables cache eviction; the GC tick still checks build directories without a catalog row ([Template cache recovery](execution-environments.md#template-cache-recovery)). |
| `SPACE_NODECTL_UNANSWERED_TEMPLATE_EVICT_AFTER_SECS` | 3600 | node-ctl on workers: how long the cluster must keep releasing a local template (present, held by the node, but with no sandbox, generic visibility or warm pool to justify it) before the worker deletes its copy. 0 or an invalid value turns these deletes off. |
| `SPACE_TEMPLATE_BUILD_DISK_MIB` | build-manager default | JSON. |
| `SPACE_TRUSTED_TEMPLATE_STORAGE_BUCKETS` | empty = any bucket | Set it on both the internal API and the cluster controller. The internal API checks a release's storage locations when the release registers. With the runtime upgrade loop on, the controller's template campaign driver uses only the storage locations the list admits. Empty on the controller, the driver refuses locations that override the endpoint, and the controller logs a warning at startup. |
| `SPACE_TEMPLATE_STORAGE_ALLOW_ENDPOINT_OVERRIDES` | off | Cluster controller, with `SPACE_TRUSTED_TEMPLATE_STORAGE_BUCKETS` empty: lets the template campaign driver use a storage location's `https://` endpoint override, for S3-compatible storage. A configured trusted list refuses every override regardless. |
| `SPACE_TEMPLATE_STORAGE_ALLOW_PLAINTEXT_ENDPOINTS` | off | Cluster controller: lets the template campaign driver use a storage location's plain `http://` endpoint, for local S3-compatible storage such as the Kind object store. Implies `SPACE_TEMPLATE_STORAGE_ALLOW_ENDPOINT_OVERRIDES`; a configured trusted list still refuses every override, and the controller logs a warning at startup. |
| `SPACE_TEMPLATE_PUBLISH_SYSTEM_SERVICE_ACCOUNTS`, `SPACE_TEMPLATE_PUBLISH_TENANT_SERVICE_ACCOUNTS` | empty | Startup error when the allowed set is empty. An account in both lists (build-manager) must present the grant issued for that system build by the API or a system-only operator; each grant authorizes one release. A tenant-list account must likewise present the grant the API issued before dispatching that organization's build of that template, from the builder node the grant is bound to; it authorizes one release. |
| `SPACE_BUILD_AUTH_SYSTEM_SERVICE_ACCOUNTS`, `SPACE_BUILD_AUTH_TENANT_SERVICE_ACCOUNTS` | empty | |
| `SPACE_TEMPLATE_PUBLICATION_TOKEN_PATH` | unset | Direct deployments only: dedicated publisher credential file shared by ClusterApi and build-manager. Never reuse the shared node token; incompatible with Kubernetes authentication. See below. |
| `SPACE_BUILD_MANAGER_ENDPOINT` | `127.0.0.1:9900` | |
| `SPACE_BUILD_MANAGER_TLS_SERVER_NAME` | from endpoint | |
| `SPACE_BUILD_MANAGER_AUTH_ALLOWED_SERVICE_ACCOUNTS` | empty | |
| `SPACE_BUILD_EXPORT_<NAME>` | unset = not exported | Opt a value into recipe `env_refs` as guest variable `NAME`; see [build environment exports](../templates/firecracker/seed/README.md#build-environment-exports). |
| `SPACE_BUILDER_ECR_REPOSITORIES` | unset | JSON. |
| `SPACE_UBUNTU_APT_MIRROR` | preserve base sources when building from an image or template; `https://archive.ubuntu.com/ubuntu` when creating a seed | An explicit value rewrites Ubuntu archive/security sources during the build. Without it, inherited sources keep their transport and trust requirements, including in builds derived from older or custom templates. |

Direct/systemd deployments can publish API-submitted template builds without
Kubernetes projected credentials. Generate a separate random publisher secret
(for example, 32 random bytes encoded as hex), install it in a protected file
readable only by the appropriate service identity, and set
`SPACE_TEMPLATE_PUBLICATION_TOKEN_PATH` on **ClusterApi and build-manager only**.
The file must contain 32–4096 visible ASCII bytes; surrounding whitespace is
trimmed. Both processes still require their normal shared node bearer and
internal RPC TLS configuration. Other node services must not receive the
publisher secret.

Build-manager attaches the dedicated proof only to template and release
registration. The shared node bearer alone cannot publish. Both tenant and
system publication require the corresponding **per-build grant** issued by the
API. A tenant grant must match the template, organization, and registered builder
at the connection’s source address; no Kubernetes identity is required. The
publisher credential cannot issue system grants itself, and
does not enable ungranted system builds from the operator CLI. Kubernetes
publication continues using projected tokens; combining Kubernetes auth with
the direct receiver credential fails startup.

Upgrade and configure ClusterApi first, then build-manager, before submitting
builds. Unconfigured receivers retain their existing rejection of static
publication; a sender upgrade alone cannot enable publication. Missing or
malformed configured files fail closed. The receiver loads its credential at
startup; the sender reads it on each registration attempt. To rotate it, pause
build submissions and drain publishing jobs, replace both files atomically,
restart ClusterApi, and resume. Removing the setting from both services disables
direct publication without changing previously published templates. Failed
builds must be resubmitted after configuration is corrected.

For direct `space-buildmgr build` calls without `--org-id`, configure
`SPACE_INTERNAL_API_ENDPOINT` and `SPACE_CLUSTER_API_TOKEN_PATH` in the CLI's
process. The projected token must identify an account in the system publication
list only. The CLI obtains a grant before submitting the build and sends it with
the job; build-manager's dual-authority credential cannot issue grants. Configure
`SPACE_BUILD_MANAGER_TOKEN_PATH` separately for permission to submit builds.
Direct operator builds may still use custom system template names. API system
builds remain limited to `seed` and `code-runtime` at the node gateway.

The grant follows the persisted build job through template and release
registration, expires after seven days, and is consumed only when the release
transaction commits. A failed API dispatch revokes only its own grant. Grants
left by failed direct submissions expire and are swept when a new grant is issued.
With no ClusterApi endpoint configured, the CLI retains local-only build behavior;
cluster publication requires the operator configuration above.

Pause system build submissions and drain older system jobs before rolling out
ClusterApi's grant enforcement. Apply the grant-table migration and role
bootstrap first, upgrade build-manager and the node-api gateway, then upgrade
the API and ClusterApi before resuming submissions. The gateway must understand
the new field to forward each build's grant. Resubmit any older queued system
jobs that could not be drained: jobs without a grant cannot publish through a
dual-authority account after the rollout. System-only deployment publishers
retain their existing publication authority.

Tenant builds follow the same pattern. Before dispatching an organization's
build, the API records a tenant publication grant naming the target template
and that organization, and sends it with `StartBuild`; it withdraws the grant if
dispatch fails and pins it to the accepting builder node from the response.
Build-manager forwards the grant to template and release registration.
ClusterApi accepts a tenant-list account's publication only with a grant that
names the requested template and organization and that covers the builder node
identified by freshly reviewed pod-bound node name and UID, matched against
live Kubernetes builder inventory. A builder whose registration has no
inventory UID yet cannot publish; build-manager retries until inventory
synchronization completes, within its bounded registration backoff. Updated build-managers also
retry publication failures explicitly marked as uncommitted database
contention; transport failures with an unknown commit outcome remain terminal.
Both build-manager and ClusterApi must be upgraded for these retries.
Standalone trusted deployments retain transport-address identity. A grant
covers any registered builder for one hour while unpinned, then only the pinned
builder for seven days. Release registration
consumes the grant in its transaction. Direct `space-buildmgr build --org-id`
submissions carry no grant, so their builds cannot publish to a cluster through
a tenant-list account; submit organization builds through the API.

Deploy tenant grant enforcement only after the preparation release has fully
rolled out to every API, ClusterApi, node-api gateway, and build-manager. That
release produces and forwards grants while still accepting grantless tenant
publication; the grant-table migration and role bootstrap must already be
applied. Do not skip directly from an older release to enforcement.

Drain or resubmit every tenant job accepted before preparation finished; an
older gateway or builder may have dropped its grant. Verify a newly submitted
tenant build retains the grant through dispatch and publication, and that
TokenReview returns the pod-bound node identity matched by builder inventory.
Direct tenant CLI submissions must move to the API before enforcement.

Once these prerequisites hold, enforcement may roll out through the normal
service order: existing preparation builders already carry grants and understand
safe retry responses. Roll application components back to the preparation
release if needed, retaining the additive schema. Remove enforcement from all
ClusterApi replicas before rolling grant producers or forwarders back further.

### Template balloon device

A template can opt its sandboxes into a Firecracker
[balloon device](https://github.com/firecracker-microvm/firecracker/blob/main/docs/ballooning.md)
through `balloon` in its recipe's `[metadata]`, which the build records in the
template's `metadata.json`:

```toml
[metadata]
memory_mib = 8192
# One of:
balloon = { mode = "inflate", amount_mib = 1024, deflate_on_oom = true }
balloon = { mode = "report" }  # free-page reporting
balloon = { mode = "hint" }    # free-page hinting
```

`stats_polling_interval_s` (default 0, off) enables balloon statistics in any
mode. `amount_mib` and `deflate_on_oom` are required for `inflate` and rejected
otherwise; `amount_mib` must be below the sandbox's memory. Unknown modes and
fields are rejected. Without `balloon`, the VM configuration is unchanged.

The device is rendered only when a sandbox cold-boots from the template build,
which includes creating the template's base snapshot. Sandboxes restored from a
snapshot keep the device that snapshot captured, so changing the setting takes
effect only after rebuilding the template and its base snapshot. The REST build
API accepts the same object under `recipe.build_config.balloon`, for example
`"build_config": {"balloon": {"mode": "report", "stats_polling_interval_s": 1}}`.
Omitting it leaves ballooning disabled for the resulting recipe-built template.

Hint mode also needs `balloon_hint_timeout_ms` (at most 30000) in the node's
`/space/etc/sandbox.toml`. Before each suspend snapshot, a VM whose balloon has
free-page hinting then runs one hinting pass bounded by this time; timeouts and
errors are logged and the snapshot proceeds. Unset, suspend makes no balloon
calls.


## Object storage and snapshots

| Variable | Default | Notes |
| --- | --- | --- |
| `SPACE_OBJECT_STORE_BUCKET`, `SPACE_OBJECT_STORE_REGION` | unset | Set together. |
| `SPACE_OBJECT_STORE_ENDPOINT` | AWS | A custom endpoint also turns on path-style addressing. |
| `SPACE_OBJECT_STORE_STATIC_ACCESS_KEY_ID`, `SPACE_OBJECT_STORE_STATIC_SECRET_ACCESS_KEY` | unset | Set both or neither. |
| `SPACE_OBJECT_STORE_MULTIPART_PART_SIZE_BYTES` | built-in | 8 MiB to 5 GiB. |
| `SPACE_OBJECT_STORE_MULTIPART_CONCURRENCY` | built-in | 1 to 64 in-flight parts. |
| `SPACE_OBJECT_STORE_DOWNLOAD_READER_CONCURRENCY`, `SPACE_OBJECT_STORE_DOWNLOAD_CHUNK_SIZE_BYTES`, `SPACE_OBJECT_STORE_DOWNLOAD_BUFFER_BUDGET_BYTES` | 8, 32 MiB, 2 GiB | Peak buffered memory is bounded by the budget; size it below the service's memory limit. |
| `SPACE_OBJECT_STORE_REQUEST_ATTEMPT_TIMEOUT_SECS`, `SPACE_OBJECT_STORE_BODY_UPLOAD_ATTEMPT_TIMEOUT_SECS`, `SPACE_OBJECT_STORE_SERVER_SIDE_ATTEMPT_TIMEOUT_SECS` | 10, 60, 30 | 5 to 21600. Bound one attempt of a get, head, or create/abort multipart call; of a put or part upload; and of a complete or copy. Raise the body-upload value with the part size. |
| `SPACE_OBJECT_STORE_REQUEST_OPERATION_TIMEOUT_SECS`, `SPACE_OBJECT_STORE_BODY_UPLOAD_OPERATION_TIMEOUT_SECS`, `SPACE_OBJECT_STORE_SERVER_SIDE_OPERATION_TIMEOUT_SECS` | 3 × attempt + 5 s | 5 to 86400. Bound the same calls across all three SDK attempts. |
| `SPACE_OBJECT_STORE_POOL_IDLE_TIMEOUT_SECS` | 3 | 1 to 90. How long an idle pooled connection stays eligible for reuse. Keep it below the endpoint's idle close; AWS S3 closes idle HTTPS connections after about 6 s. Applies to object-store transfers; the snapshot-storage sweepers and the kernel fetcher use the 3 s default. |
| `SPACE_OBJECT_STORE_STATIC_SESSION_TOKEN` | unset | Session token for temporary static credentials. |
| `SPACE_SNAPSHOT_BUCKET`, `SPACE_SNAPSHOT_REGION`, `SPACE_SNAPSHOT_ENDPOINT` | unset | Unset disables snapshot upload. Give the bucket an abort-incomplete-multipart lifecycle rule; uploads interrupted by process death otherwise keep their parts. |
| `SPACE_SNAPSHOT_STREAM_BTRFS_SEND` | on | Sandbox-manager retains a read-only source for each btrfs-send suspend and lets volume-manager stream the upload from it instead of writing `rootfs.btrfs-send`; `false` writes the send file. Defers only while volume-manager streams uploads under its own identity. See [snapshot upload streaming](snapshot-upload-streaming.md). |
| `SPACE_VOLUME_STREAM_PUSH_BUFFER_BUDGET_BYTES` | 1 GiB | Volume-manager streams eligible snapshot uploads with this shared part budget; `0` uploads through temporary files. Whole MiB, at least 64 MiB. See [snapshot upload streaming](snapshot-upload-streaming.md). |

### Local copies during a v2 drain

Only an explicitly requested, evacuating v2 drain can select new copies
for cleanup. The existing `SPACE_DRAIN_V2_ENABLED` switch gates new drains.
Switching it off does not cancel an accepted drain. Undrain stops new
selection; accepted cleanup keeps its retry owner. Preview is read-only. Neither
an idle worker nor a periodic inventory scan starts this cleanup.

An exact settled suspend must have its own ready recovery artifact, original
capture evidence and exclusive local ownership. Committing the recovery pin
and retiring that execution precede local disposal. A paused resident instead
needs an exact replaced execution, a permanently refused unregistered capture
and a joined producer. Keep the existing `SPACE_DRAIN_RETAIN_PAUSED_CAPTURE`
prerequisite; missing provenance is not permission. Do not use a prior
snapshot to release a live or quarantined copy.

For a split Create interrupted before the first Wake, the worker checks the
original completion and continuation, an empty cache and an idle receiver.
The cluster must confirm the exact replacement or establish that the parent
and all placement and pending owners are absent. No snapshot is needed for
that initialization. A failed Start can also leave a Created row, but it can
retain a writable disk and is not covered. Older peers cannot confirm this
cleanup. A durable capture refused for disposal can still be reported as
evacuated; a worker retaining it is not empty.

Unpublished remote restore inputs are cache. The worker checks the original
route and transfer scope, joins transfers, and removes only attributed
staging files. It does not require the source to remain available. A later
restore may report a missing source. A newly created staging root carries
a temporary scope witness that is removed before exchange or publication.
An unmarked instance could be an exchanged runtime disk and is held.
Unmarked input-only files require local replica evidence for the exact source.

Before starting a Kubernetes worker with `SPACE_SBXMGR_EXECUTION_ADMISSION_ENABLED`
on, upgrade every serving internal API to support `CheckExecutionAdmission`,
including resident adoption. An unavailable or older API blocks activation
on that worker. With admission enabled, a legacy resident without a recorded
route may need an explicit Wake before implicit wake works. The switch
defaults off and is independent of cleanup.
Before cleanup, verify the serving stack's exact-copy authorization, backup
registration fence, recovery-pin retention and readers, node-manager checks
and volume-manager scoped cancellation. An unsupported authorization or
missing receiver confirmation leaves the copy in place.
Keep new drains off during the transition and settle existing ones before
upgrading their controller. An old controller does not request new cleanup.
Neither pod deletion nor a completed local cleanup certifies a machine
for termination.

Redeploying the same worker with admission off removes the fresh placement
check, not the existing local identity, seal or retry checks. After cleanup,
restart and unseal, a delayed Create can recreate a retired copy once the
bounded receipt is gone. Accepted download cleanup still owns its source
and transfer scope in either mode. Rolling back to older binaries can also
allow a later restore to take that scope while the old cleanup job is still
pending. There is no minimum rollback version here; neither path is proven
safe.

## Authentication, TLS and credentials

| Variable | Default | Notes |
| --- | --- | --- |
| `SPACE_INTERNAL_TOKEN`, `SPACE_INTERNAL_CONTROL_TOKEN` | **required** where used | Node-to-node bearer tokens. |
| `SPACE_INTERNAL_SECRET_NAME` | `space-internal` | |
| `SPACE_INTERNAL_API_ENDPOINT` | unset | |
| `SPACE_INTERNAL_RPC_INSECURE_DEV` | off | TLS is required unless set. |
| `SPACE_INTERNAL_RPC_TLS_CA`, `SPACE_INTERNAL_RPC_TLS_CERT`, `SPACE_INTERNAL_RPC_TLS_KEY` | unset | Cert and key are set together. |
| `SPACE_K8S_TOKEN_AUTH_ENABLED` | off | |
| `SPACE_K8S_TOKEN_AUTH_STATIC_FALLBACK_ENABLED` | on | Keeps the shared static token accepted next to ServiceAccount auth. |
| `SPACE_K8S_TOKEN_AUTH_REVIEW_RATE_PER_SEC` | 50 | |
| `SPACE_CLUSTER_API_AUTH_ALLOWED_SERVICE_ACCOUNTS`, `SPACE_NODE_API_AUTH_ALLOWED_SERVICE_ACCOUNTS`, `SPACE_NODE_API_INTERNAL_AUTH_ALLOWED_SERVICE_ACCOUNTS` | empty | With Kubernetes auth on, an empty list rejects every call. |
| `SPACE_NODE_API_AUTH_GUEST_BRIDGE_SERVICE_ACCOUNTS`, `SPACE_NODE_API_AUTH_TEMPLATE_BUILD_SERVICE_ACCOUNTS`, `SPACE_NODE_API_AUTH_TRUSTED_POLICY_SERVICE_ACCOUNTS`, `SPACE_NODE_API_AUTH_TRUSTED_WAIT_READY_SERVICE_ACCOUNTS` | empty | |
| `SPACE_NODE_API_AUTH_TEMPLATE_TRANSFER_SERVICE_ACCOUNTS` | empty | Explicit artifact-transfer accounts for `NodeExportTemplate` and `PullTemplate`; also require normal surface admission. Guest-bridge accounts are always excluded. |
| `SPACE_NODE_API_AUTH_PEER_NODE_SERVICE_ACCOUNTS` | empty | Accounts another node's node-api presents. They may call only `NodeExportTemplate` and `GetNodeInfo`, after admission and the transfer grant. |
| `SPACE_NODE_API_AUTH_SERVICE_PORT_SERVICE_ACCOUNTS` | empty | Worker and builder node-api: accounts internal-api presents. On a worker they may call only `AllowPort`, `SpacedOpenLoopbackBridge` and `SpacedWaitReady`, after admission, and their `SpacedWaitReady` always needs the route token; on a builder they may call nothing. Don't set it on the API: its ingress-activation listener reads the same settings and would refuse internal-api's `PrepareIngress`. Empty turns off only this restriction; admission and the other lists still apply. |
| `SPACE_CLUSTER_API_AUTH_FIREWALL_RULES_FETCH_SERVICE_ACCOUNTS` | empty | Internal API: accounts (node-ctl's) that may call `FetchFirewallRules` for their own enrolled worker. They also need `SPACE_CLUSTER_API_AUTH_ALLOWED_SERVICE_ACCOUNTS`. Never permits `ReportFirewallRules`. Grant Report with or before this and revoke this first: node-ctl hands what it fetches to node-manager before it reports, so a worker that may fetch but not report changes its firewall with no evidence the rollout accepts, and closing admission afterwards doesn't undo it. Read at startup, which logs the value and the accounts granted. |
| `SPACE_CLUSTER_API_AUTH_FIREWALL_RULES_REPORT_SERVICE_ACCOUNTS` | empty | Internal API: accounts that may call `ReportFirewallRules` for their own enrolled worker, set apart from the fetch list. Revoke it only after Fetch is revoked and no round is pending; turning enrollment off, which refuses both, follows `SPACE_FIREWALL_RULES_ENROLLMENT_ENABLED`'s procedure. Read at startup, which logs it. |
| `SPACE_FIREWALL_RULES_ENROLLMENT_ENABLED` | off | Whether every live Kubernetes worker takes part in firewall rules delivery. Internal API: on, every live worker's node-ctl may fetch and report, still only for its own worker and with the two grants above, and a worker's Fetch that finds no assignment saves it on the adopted revision, if there is one, at generation 1, and one that finds another revision while no unfinished rollout targets the worker moves it there a generation up; off refuses every worker, as before the setting existed. It can't leave out one worker or keep a pilot to one while workers share the granted account: the rollout bounds the exposure, with one canary and then at most `active_limit` targets, each holding its slot until it proves the revision (a pending target on a removed node holds none, and one whose node returns, registered again on a new instance or let go with its registration kept, takes its slot back even past the limit, so first assignments wait until enough prove). Public API (both surfaces): on, `POST /firewall-rollouts` and `POST /firewall-rollouts:rollback` target every live Kubernetes worker with a registration, read under the control lock, offline ones included; with none they refuse with a `409`, since a rollout without targets would hold the only rollout slot until an operator aborts it. A worker registered after a start isn't one of its targets: its Fetch puts it on the adopted revision, if there is one, and the rollout's completion moves it to the rollout's if it's live then and still holds the previous adopted revision or none. A worker holding any other revision keeps it until its Fetch moves it. One whose registration was deleted when the rollout completed isn't moved then, but its first Fetch after it registers again under the same node name is. An offline target, or one whose node-ctl can't resolve (another live registration shares its name, or its UID hasn't synced), holds the slot until it proves, its node is removed (its registration deleted, or its instance fenced for termination by a v2 drain), or an operator aborts the rollout (with `SPACE_FIREWALL_RULES_CONTROLLER_OFFLINE_SKIP_AFTER_SECS` set, completion can also skip one never issued the revision once it has been offline that long) with `POST /admin/api/v1/firewall-rollouts/{rollout_id}:abort`, which frees it. Abort assigns the adopted revision, if there is one, to each worker still assigned what the rollout issued; that moves assignments, not enforcement, and a worker applies it only by fetching through the Internal API. With no adopted revision, as after an aborted first push, abort reassigns nothing and workers keep the rollout's revision until a later push. Off refuses every push and rollback as not enabled, as before; abort stays available. Read at startup, which logs the value and the decision. The Internal API's and the public API's values must match: a rollout target the Internal API doesn't enroll can never fetch, so the rollout never completes and keeps the only rollout slot until an operator aborts it. Neither checks `SPACE_FIREWALL_RULES_CONTROLLER_ENABLED`, a separate Kind-only switch that defaults off: with it off nothing drives an accepted push or rollback, which also holds the only rollout slot until an operator aborts it. Turn the Internal API's on before the public API's. To turn it off, follow [Turning firewall enrollment off](#turning-firewall-enrollment-off). |
| `SPACE_NODE_API_NAMESPACE`, `SPACE_NODE_API_TLS_SERVER_NAME`, `SPACE_CLUSTER_API_TLS_SERVER_NAME` | namespace chain, from endpoint | |
| `SPACE_API_ROUTE_ED25519_ISSUER`, `SPACE_API_ROUTE_ED25519_SIGNING_KEY_ID`, `SPACE_API_ROUTE_ED25519_SIGNING_KEY_PATH` | unset = no signing | Set all three. |
| `SPACE_API_ROUTE_ED25519_VERIFICATION_BUNDLE_PATH` | required on sandbox managers | |
| `SPACE_API_ROUTE_GENERATION_FENCE_ENABLED` | on | |
| `SPACE_ECW_CREDENTIAL_KEY_PATH` | **required** on api and internal-api | |
| `SPACE_ECW_CREDENTIAL_PREVIOUS_KEY_PATH` | unset | Set only while rotating. |
| `SPACE_CREDMGR_ENDPOINT`, `SPACE_CREDMGR_TLS_CA` | local Unix socket | `https` needs the CA. |
| `SPACE_CREDMGR_K8S_AUTH_ENABLED` | off | |
| `SPACE_CREDMGR_K8S_AUTH_NAMESPACE` | pod namespace | Namespace of the ServiceAccounts credmgr accepts. |
| `SPACE_CREDMGR_AUTH_AUDIENCE` | `space-credential-manager` | Token audience credmgr validates. |
| `SPACE_CREDMGR_AUTH_ALLOWED_SERVICE_ACCOUNTS` | every credmgr client service | Comma-separated allowlist; narrows which ServiceAccounts are admitted. |
| `SPACE_CREDMGR_FAIL_ON_KEYLESS_AUTHORITY` | off | Crash instead of serving Ready-but-broken when a node-local authority has no key. |
| `SPACE_CREDMGR_S3_VEND_ROLE_ARN` | unset = no storage exchange | Requires `DATABASE_URL`; a malformed ARN fails startup. See `docs/space/design/credential-token-exchange.md`. |
| `SPACE_CREDMGR_SECRETS_MANAGER_ROLE_ARN` | unset = credential references are not resolvable | IAM role assumed per organization for every Secrets Manager read, with session tag `space-org-id=<organization>` and a session policy that allows `GetSecretValue` only on secrets tagged with that organization and `kms:Decrypt` only through Secrets Manager; a malformed ARN fails startup. The role's trust policy admits only the authority's identity, with `sts:AssumeRole` and `sts:TagSession`, and requires the `space-org-id` request tag. Its policy allows `GetSecretValue` only when `secretsmanager:ResourceTag/space-org-id` equals `${aws:PrincipalTag/space-org-id}`, allows `kms:Decrypt` only with `kms:ViaService` `secretsmanager.*.amazonaws.com`, and explicitly denies secrets whose `space-org-id` tag is missing or differs from the session's, sessions without the tag, and any KMS use outside Secrets Manager; the explicit denials also hold against same-account resource and key policies. Tag each referenced secret `space-org-id=<owning organization ID>`. A secret in another account also needs a resource policy allowing the role, and a secret under a customer-managed KMS key (required across accounts) needs the key policy to allow the role `kms:Decrypt` with `kms:ViaService` `secretsmanager.<region>.amazonaws.com`. |
| `SPACE_CREDMGR_INTERMEDIATE_CA_ARN` | unset | |
| `SPACE_CREDMGR_INTERMEDIATE_KEY_BROKER_URL`, `SPACE_CREDMGR_INTERMEDIATE_KEY_BROKER_TOKEN_FILE`, `SPACE_CREDMGR_INTERMEDIATE_KEY_BROKER_TLS_CA`, `SPACE_CREDMGR_INTERMEDIATE_KEY_BROKER_GRANT_SCHEME`, `SPACE_CREDMGR_INTERMEDIATE_KEY_BROKER_TENANT_NAMESPACE` | unset | Configure as a group. |
| `SPACE_PLATFORM_KEK_PROVIDER` | none | |
| `SPACE_BYOK_VOLUME_ENCRYPTION` | off | |
| `SPACE_EGRESS_PROFILES`, `SPACE_NET_GATEWAY_KNOWN_EGRESS_DOMAINS` | unset / empty | |
| `SPACE_FORK_EGRESS_PROFILE_ADDITIONS_ENABLED` | off | API: whether a federated ECW fork may add egress profiles with `X-Space-Egress-Profiles: +name`. Off, forks ignore the header. Turn it on only after every cluster-controller applies fork additions, and off before downgrading one; see [egress-profiles.md](egress-profiles.md). |

### Turning firewall enrollment off

Turn `SPACE_FIREWALL_RULES_ENROLLMENT_ENABLED` off in these steps, in order.
The limits after them say what the checks don't prove. Prefix each
`firewall` command below with `space-admin-cli`.

1. **Complete a rollout of the revision every worker should keep.** Push it,
   or roll back to a `REVISION` a completed rollout adopted; `ADOPTED` is the
   revision `firewall rules show` reports, or `none`:

   ```sh
   firewall rollout push --file FILE --expected-default ADOPTED --reason TEXT
   firewall rollout rollback --to REVISION --expected-default ADOPTED --reason TEXT
   ```

   Either refuses with a `409` while another rollout is unfinished; finish or
   abort that one first. Promote the canary as the output says and wait until
   `firewall rollout show ROLLOUT_ID` reports `completed`, which needs
   `SPACE_FIREWALL_RULES_CONTROLLER_ENABLED` on. That proves every target
   applied the revision, except those completion skipped, each left pending
   with a `last_error` saying why: pending ones whose node was removed, issued
   or not, and, with `SPACE_FIREWALL_RULES_CONTROLLER_OFFLINE_SKIP_AFTER_SECS`
   set, unissued ones offline that long, or dormant, their Node gone from
   Kubernetes as well. A fetch alone proves nothing.

   A node is removed when its registration is deleted or a v2 drain's `aws`
   terminator fences its instance. A draining node that isn't fenced is
   checked like any other and holds completion until it proves, and a fenced
   node whose drain lets it go keeps its registration and is no longer
   removed, so its target holds as an offline one does. An issued canary on a
   removed node isn't skipped: it holds the rollout in canary until its node
   returns and proves, or you abort.

   If no live worker remains (the push refuses with `there is no live
   Kubernetes worker to target`), or `firewall rollout list` prints `No
   rollouts.`, note the IDs that list shows, if any, and go straight to step
   2.
2. **Turn the public API's off.** Wait until `space-api` and, with
   `admin.enabled`, `space-admin-api` finish rolling out with no old replicas.
   If step 1 completed a rollout, check that `firewall rollout list
   --unfinished` shows none, that the most recently finished rollout (the
   latest `finished_at` in `firewall rollout list --json`, not the first row)
   is still that one, and that `firewall rollout show ROLLOUT_ID` reports
   `Skipped: 0`, or that every skipped item was skipped dormant, which step 3
   covers as a worker deleted before the start; this prints `0` then:

   ```sh
   firewall rollout items ROLLOUT_ID --phase pending --json \
     | jq '[.items[] | select((.last_error // "")
         | startswith("skipped: the node was offline past the cutoff when the rollout started")
         | not)] | length'
   ```

   Trust `Skipped` only once every replica of both runs a
   release that counts skipped issued targets; an older one counts only
   unissued ones. If you went straight here, check instead that `firewall
   rollout list`, not `--unfinished`, which leaves out aborted rollouts, shows
   no ID you didn't note. If a check fails, turn the public API's back on and
   start over.
3. **Check the machines.** `completed` and `Skipped: 0` cover only the
   rollout's targets. They miss a worker deleted before the start, which can
   register again under the same node ID with nothing making its node-ctl
   fetch; a worker registered after the start; and a target whose instance
   changed after issuance, since proof belongs to the node ID, not the
   instance.

   Keep new machines out until step 4 is done: suspend `Launch` on the Auto
   Scaling group of every node group in `aws eks list-nodegroups
   --cluster-name CLUSTER`, which `aws eks describe-nodegroup` lists under
   `nodegroup.resources.autoScalingGroups`. Take every node group, not just
   those whose Nodes are selected now: the selector can be set on a single
   Node, and a group with no Node left can still hold instances. On the first
   pass, note any group whose `Launch` is already suspended (its
   `SuspendedProcesses` in `aws autoscaling describe-auto-scaling-groups`), so
   you leave it that way afterwards. Attach no instance to a group, and wait
   until the second command prints `[]` for each, since a launch already
   under way can still add an instance. Machines launched before then still
   have to pass. If you start over, you can resume `Launch` on the groups you
   suspended meanwhile, then suspend and wait again.

   ```sh
   aws autoscaling suspend-processes --auto-scaling-group-name GROUP --scaling-processes Launch
   aws autoscaling describe-scaling-activities --auto-scaling-group-name GROUP \
     --query "Activities[?!contains(['Successful','Failed','Cancelled'], StatusCode)]"
   ```

   Then check that:

   - Every Node that `SPACE_SANDBOX_NODE_SELECTOR_KEY` and
     `SPACE_SANDBOX_NODE_SELECTOR_VALUE` select, and every EC2 instance tagged
     `eks:cluster-name=CLUSTER` that isn't `terminated`, stopped and standby
     ones included, is one `list-nodes --json` lists: a Node by its name as
     `k8s_node_name`, an instance by `instance_id` or, where that's null,
     through its Node's `providerID`. Leave out only an instance whose Node
     exists and isn't selected, and that has no
     `/space/run/node-manager/firewall-assignment.json`, so it holds no
     assignment to serve launches on. A node group's Auto Scaling group tags
     every instance it launches, and an instance detached from its group keeps
     the tag.
   - Every listed node with `role` `worker` and `managed_by` `k8s` is a
     target, its `id` among the `node_id`s of `firewall rollout items
     ROLLOUT_ID --json`, and the instance its Node's `providerID` names has a
     `PrivateDnsName` equal to its `k8s_node_name` and a `LaunchTime` before
     the item's `issued.issued_at`.

   ```sh
   aws ec2 describe-instances --filters Name=tag:eks:cluster-name,Values=CLUSTER \
     --query "Reservations[].Instances[?State.Name!='terminated'].[InstanceId,PrivateDnsName,LaunchTime]"
   ```

   This ties each proof to one instance: a node ID comes from the Node's name,
   its instance's private DNS name, which the instance keeps until it's
   terminated and no other instance holds meanwhile. `LaunchTime` is the
   latest start, so an instance stopped and started since issuance fails, as
   does any worker registered after the start (see the first limit). Direct
   workers (`managed_by` `space`) are left out: the Internal API never lets
   them fetch, enrollment on or off.

   On Kind, a Node's `providerID` is `kind://docker/CLUSTER/NAME`, naming its
   Docker container, which has the Node's name. The containers `docker ps -a
   --filter label=io.x-k8s.kind.cluster=CLUSTER` lists, stopped ones included,
   stand in for the tagged instances: the name for `PrivateDnsName`,
   `.State.StartedAt` from `docker inspect` for `LaunchTime`, and removal for
   `terminated`. Leave out only the control-plane container and those whose
   Node exists with a `space.pplx.net/node-pool` other than `sandbox`, such as
   infra and builder, which `infra/space/kind/kind-cluster.yaml.tmpl` sets; a
   container with no Node, or a sandbox one whose Node lost the selector
   label, stays in. Skip the Auto Scaling steps: only `kind` adds containers.

   A machine that fails may serve launches on the rules it last accepted,
   however long it was away. An unlisted one passes only once its instance is
   `terminated` and its Node is gone, since a deleted Node can come back and a
   stopped instance restarts with its accepted assignment; then check again. A
   listed one passes the same way, or once a new rollout targets it: turn the
   public API's back on and start over. So a worker that joins between the
   rollout's start and the suspension forces a start-over.

   If you went straight to step 2 because no live worker remained, every
   machine passes only once it's gone as above; a live listed Kubernetes
   worker means a push now has a target, so start over. With `No rollouts.`,
   the check passes once no machine above has
   `/space/run/node-manager/firewall-assignment.json`, node-manager's record
   of its accepted assignment. Rollout history alone can't show that: rolling
   the firewall rules migration back and reapplying it clears the history and
   the assignments, not that file. A machine that has one passes only once
   it's gone, or once a new rollout targets it: start over.
4. **Turn the Internal API's off.** Do this only once steps 2 and 3 pass. Once
   its Deployment has rolled out with no old replicas, resume `Launch` on each
   group you suspended, except those you noted as already suspended. A machine that joins after that can't fetch, so its
   node-manager accepts no assignment and its launches go unchecked, as before
   the setting existed.

   ```sh
   aws autoscaling resume-processes --auto-scaling-group-name GROUP --scaling-processes Launch
   ```

Three limits:

1. **Late workers.** A worker registered after the rollout started isn't a
   target, so `completed` says nothing about it. Its Fetch moves it to the
   adopted revision; with none adopted, to whatever its node ID was last
   assigned, possibly an aborted revision; with nothing assigned, it keeps
   what it last accepted, or launches unchecked if that's none. And a Fetch
   doesn't prove node-manager accepted the ruleset: a refused one isn't
   delivered again to a worker that isn't a target, and node-ctl's retry
   fetches first, which the Internal API refuses once its switch is off. So
   step 3 passes no such worker.
2. **Offline targets.** An offline target holds completion until it returns or
   its node is removed; one whose check fails holds it for good, even if its
   node is removed later, so abort and start over. A check whose last lease
   lapses while its node is removed is left pending, so completion skips it.
   With `SPACE_FIREWALL_RULES_CONTROLLER_OFFLINE_SKIP_AFTER_SECS` set,
   completion also skips an unissued target offline that long, unless more
   than a tenth of the targets (at least one) would be skipped as offline or
   fewer than half the registered, unfenced targets are online, and a dormant
   one, whose Node has left Kubernetes as well, without those limits. Each
   skip counts in `Skipped`; step 2 sends you back to start over unless every
   skip is dormant.
3. **Skipped targets.** `completed` says nothing about a target skipped
   because its node was removed, even if the node registers again on a new
   instance after completion read it. Completion moves one on a fenced node to
   the adopted revision, and one whose registration was deleted gets it when
   it next fetches, but either worker applies it only by fetching, which
   registering again doesn't prompt and the Internal API refuses once its
   switch is off; it then keeps checking launches against the rules it last
   accepted. Starting over after a nonzero `Skipped` covers a skipped worker
   only if it has registered again by the new rollout's start; otherwise step
   3 covers it as a worker deleted before that start.

### External console sign-in

By default the console signs in with a SPACE username and password. A
deployment that puts the console behind an identity-aware proxy can instead
install an `ExternalConsoleAuthenticator` through
`ApiExtensions::with_external_console_authenticator` and start the API with
`pplx_space_api::run_with`. The stock binaries install none, so these variables
have no effect on them. The authenticator verifies the proxy's signed
assertion and applies the deployment's admission policy; SPACE holds no
provider-specific policy and never reads an unsigned identity header. Install
the same authenticator on every API surface the console calls, including the
admin API.

| Variable | Default | Notes |
| --- | --- | --- |
| `SPACE_EXTERNAL_CONSOLE_TRUSTED_ORIGINS` | **required** with an authenticator | Comma-separated exact origins (`scheme://host[:port]`, at most 16) the console is served from. State-changing console requests must send a matching `Origin`. Invalid or empty fails startup. |
| `SPACE_EXTERNAL_CONSOLE_PROVIDER_NAME` | `Single sign-on` | Name the console shows on its sign-in card. At most 64 characters, no control characters. |
| `SPACE_EXTERNAL_CONSOLE_LOGOUT_URL` | unset | Where the console sends the browser to end the provider session: a same-origin absolute path or an `https` URL. |
| `SPACE_EXTERNAL_CONSOLE_PASSWORD_SESSION_EMAILS` | unset (no account) | Comma-separated exact emails (at most 16) of local accounts that keep password login and password sessions for requests without the console header. Only takes effect with an authenticator installed; password mode always uses passwords. Meant for test automation accounts, such as smoke tests that sign in with a password; leave it unset in production. Entries are trimmed and compared exactly; an entry that is not a single exact email, such as `*`, fails startup. |

With an authenticator installed:

- `GET /auth/v1/config` returns `{"mode":"external","provider_name":…,"logout_url":…}`
  (otherwise `{"mode":"password"}`), unauthenticated and `no-store`, so the
  console can choose its sign-in flow. A console that gets 404 here assumes
  password mode.
- A console request is one that carries `X-Space-Console-Request: 1` exactly
  once; the console sends it on every request in this mode. Console requests
  authenticate only with the assertion: none is a 401, and a rejected one is a
  final 401, 403 or 503. A bearer token sent alongside is never used: console
  routes ignore it and the native API refuses the combination. State-changing
  methods also need a trusted `Origin`.
- The verified email maps to an existing local user by exact match. Nothing is
  provisioned and no role is granted: the user's own role and organization
  authorize the request, so a member still cannot reach admin-only routes.
  Federated owners and legacy disabled service accounts are not eligible.
- Password login (`POST /auth/v1/sessions`) is refused with 403 and existing
  password session tokens no longer authenticate, so an old session cannot
  bypass the mode. `DELETE /auth/v1/session` revokes nothing; the console
  ends the provider session through the logout URL instead. Accounts listed
  in `SPACE_EXTERNAL_CONSOLE_PASSWORD_SESSION_EMAILS` are the one exception
  (below).
- Requests without the console header are machine requests. The native API
  authenticates them with API keys exactly as before and never consults an
  assertion the proxy attached; console-gated routes refuse them. Session
  tokens are not accepted as native API credentials in this mode, except a
  listed account's.
- Each account listed in `SPACE_EXTERNAL_CONSOLE_PASSWORD_SESSION_EMAILS` is
  exempt from the two rules above for requests without the console header
  only: its password login issues a session, that session authenticates the
  console-gated, admin and native routes as in password mode, and
  `DELETE /auth/v1/session` revokes it. Console requests are unchanged and
  still authenticate with the assertion alone: password login with the console
  header is refused with 403, and a missing or rejected assertion never falls
  back to a session. Every other account is refused with the same 403 before
  its password is checked, whether or not it exists. Keep in mind:
  - Whether an email is listed is observable: a listed account with a wrong
    password gets 401 after the password check, an unlisted one 403 at once.
    Treat the list as known to anyone who can reach the API and guess an
    email.
  - A listed account's sign-in bypasses the proxy: its admission policy,
    multi-factor and device checks, and offboarding do not apply. List only
    automation accounts with the least role they need, not people or shared
    administrator accounts.
  - The list is checked at login and on every request, so removing an email
    suspends that account's sessions on each API process once it restarts
    with the new list; access has ended only when every process serving the
    API has. The sessions are not deleted: listing the email again revives
    those that have not expired (they last 7 days). To end them for good,
    set the account's password, which deletes all of its sessions; do so
    before listing an email again.
  - Password login is served by every API surface, including the admin API,
    and is not rate limited per account or client. Each process verifies at
    most half its cores' worth of passwords at once, off the request
    workers, so a flood of login attempts slows other logins but not other
    requests. The exception is the targeted account: a login holds a shared
    lock on its user row while it checks the password, so setting that
    account's password waits for its in-flight logins to finish. Give listed
    accounts strong random passwords and keep the API reachable only
    through the proxy or trusted networks.
  - Any local user's password can be set or rotated in this mode, from the
    console's user page or `PATCH /admin/api/v1/users/{id}`; it only takes
    effect for listed accounts. The console stays signed in, because its own
    session comes from the provider.
- Password logins and sessions in this mode increment
  `auth.external_console.password_session` with `result` `login_accepted`,
  `login_refused`, `login_invalid`, `session_accepted` or `session_refused`.
  The gauge `auth.external_console.password_session_accounts`, reported every
  minute while an authenticator is installed, is the number of listed
  accounts; alert on it being nonzero where the list must stay empty.
- Each console decision increments `auth.external_console.decision` with
  `result` `accepted`, `missing_assertion`, `unauthenticated`, `forbidden`,
  `unavailable`, `csrf_rejected`, `no_user` or `lookup_failed`.
- The authenticator runs inline on every console request with no timeout
  applied by SPACE; it must bound its own latency.
- Cross-origin requests never carry credentials: the API's CORS policy sets no
  `Access-Control-Allow-Credentials`. The origin and header checks above rely
  on that; do not relax it for the API host.

Removing the authenticator and restarting restores password sign-in;
password sessions that have not expired become valid again.

### Template mutation authority

On worker and builder node-api, `DeleteTemplate` and `DeleteTemplateBuild`
require the trusted policy service-account capability. Template-manager's local
roles and deletion dependency guards still apply.

With Kubernetes authentication disabled, the shared internal token remains the
operator trust boundary and retains mutation authority. When Kubernetes
authentication is enabled, static fallback has no mutation authority. Missing
authentication context is denied.

### Template transfer authority

`SPACE_NODE_API_AUTH_TEMPLATE_TRANSFER_SERVICE_ACCOUNTS` grants only artifact
transfer, independently of mutation. Configure the controller and node accounts
that perform transfers before upgrading. This is a cluster infrastructure role:
it permits exporting cached private releases from any organization as well as
system templates. Do not grant it to tenant-facing or general admitted services.
Node-api replaces forwarded authority metadata, and template-manager requires
that grant from its authenticated node-api Unix-socket peer. Upgrade node-api
before template-manager; an old forwarder is denied by the new manager.

With Kubernetes authentication disabled, the shared internal token remains the
operator trust boundary and retains transfer authority. When Kubernetes
authentication is enabled, static fallback has no transfer authority.
Missing authentication context is denied. Local root/operator exports remain
available through template-manager's Unix socket.

A peer transfer has two callers, and each needs the grant and admission by
`SPACE_NODE_API_AUTH_ALLOWED_SERVICE_ACCOUNTS` on the node it calls. The caller
of `PullTemplate` on the target node starts it: the admin API's node
template-pull route, which only the direct substrate serves, or an operator
calling node-api directly. The target's node-api then calls
`NodeExportTemplate` on the source node with its own `SPACE_NODE_API_TOKEN_PATH`
token. List the account that starts pulls and the node-api account of every
role that can be a target. An empty
`SPACE_NODE_API_AUTH_TEMPLATE_TRANSFER_SERVICE_ACCOUNTS` disables peer
transfers and node-api logs a startup warning. A deployment without peer
transfers may leave it empty. Also list each node-api account in
`SPACE_NODE_API_AUTH_PEER_NODE_SERVICE_ACCOUNTS`, which limits that account to
the export call and `GetNodeInfo`.

Exact-digest export can use the local cache offline. An omitted digest resolves
the requested catalog tag (default `latest`) and exports only that digest; a
missing tag, unavailable catalog, or uncached resolved digest fails without
falling back to a newer local build.

### Policy authorization

Before enabling Kubernetes authentication or upgrading an authenticated worker
or builder, set `SPACE_NODE_API_AUTH_TRUSTED_POLICY_SERVICE_ACCOUNTS` to the
service accounts that own policy intent. It must be nonempty on both roles or
node-api refuses to start. These accounts must also be admitted by the normal
and internal surface allowlists for the RPCs they call. Policy trust is
independent of the `SpacedWaitReady` trust set. Policy-bearing pool adoption
uses the internal surface, so its caller needs an internal-audience token.

Shared static-token fallback cannot mutate policy when Kubernetes
authentication is enabled; static-only deployments retain that authority.
Policy-bearing cold creation and internal pool adoption require a trusted
caller. Cold creation and pool adoption also require policy authority for a
nonzero sandbox-policy generation, even without an override. Requests with no
overrides and generation zero remain available to otherwise admitted callers
and inherit the template's policy. Durable-artifact snapshot copies also
require a trusted caller. Guest-bridge accounts already have separate method
restrictions.

`Local` policy is node-administrator-owned, including normal standalone use and
operator overrides on cluster-managed nodes. It requires a root or Operator Unix
socket peer. Forwarders such as node-api and node-ctl must run under their
dedicated non-root identities: UID 0 is classified as Root before the
service-account lookup.

Forwarded imports carrying `Local` network or auto-lifecycle policy are
rejected, and retrying does not help. To retain `Local` policy, an operator must
review its ownership and perform the import through an authorized local peer;
forwarding never relabels it.

## Database

| Variable | Notes |
| --- | --- |
| `SPACE_DB_USER_PASSWORD`, `SPACE_DB_CREDS_PASSWORD` | **required** by services. |
| `SPACE_DB_BOOTSTRAP_USER_PASSWORD`, `SPACE_DB_BOOTSTRAP_CREDS_PASSWORD`, `SPACE_DB_BOOTSTRAP_MIGRATOR_PASSWORD`, `SPACE_DB_BOOTSTRAP_RO_PASSWORD`, `SPACE_DB_BOOTSTRAP_SUPERADMIN_PASSWORD` | Required by `bootstrap-roles` unless `--allow-missing-passwords`. |
| `SPACE_USER_PASSWORD` | Migrator command. |
| `SPACE_DB_MIGRATE_JOB_DEADLINE_SECONDS` | The migrate Job's `activeDeadlineSeconds`, passed in so retries stop before Kubernetes kills the Job. |
| `SPACE_DB_APP_LOCK_TIMEOUT` | `bootstrap-roles` application-role `lock_timeout`; same as `--app-lock-timeout`. `0` resets it, unset leaves it unchanged. |
| `SPACE_API_URL`, `SPACE_API_TOKEN` | Admin CLI. |

Service database pools always emit SQLx `sqlx::query` events at `INFO`, which
become DB spans under traced requests. To turn them off, add a
`sqlx::query=off` directive to `RUST_LOG` or `SPACE_TRACE_FILTER`.

Service database pools set `jit = off` on every connection. The restore and
retention predicates are many small correlated subqueries whose estimated
cost crosses `jit_above_cost`, and compiling them takes longer than running
them. Connections that don't go through a service pool, such as `psql`, keep
the server's setting.

## Execution eligibility

| Variable | Default | Notes |
| --- | --- | --- |
| `SPACE_ALLOWED_EXECUTION_ENVIRONMENTS` | `e0,legacy` on x86_64; `legacy` on aarch64 | Comma-separated compiled environment names and optional historical-unbound permission. Surrounding whitespace is ignored; empty, duplicate and unknown entries fail startup. |
| `SPACE_DEFAULT_EXECUTION_ENVIRONMENT` | `e0` on x86_64; `legacy` on aarch64 | Must be allowed. Used for unpinned scratch builds, not to replace a bound source. |

The two node settings replace the former `SPACE_ENV` admission rule. Before upgrading
a node that runs non-E0 work, explicitly allow every environment that must remain
usable. Leaving settings absent revokes those bindings even on development or
Kind nodes. See [execution policy and rollout](execution-environments.md) for
cohort constraints and the separate permission for historical unbound work.

## Observability and feature flags

| Variable | Default | Notes |
| --- | --- | --- |
| `SPACE_ENV` | unset | Deployment identity for telemetry; it does not authorize execution environments. |
| `SPACE_SERVICE_NAME`, `SPACE_VERSION` | unset | SPACE identity tier: outrank `OTEL_SERVICE_NAME`/`OTEL_RESOURCE_ATTRIBUTES` and `DD_*`. |
| `SPACE_K8S_POD_NAME` | unset | Reported as `k8s.pod.name` on the metrics resource, and as `pod_name` on the gRPC client balancing metrics, which fall back to `HOSTNAME` inside Kubernetes. |
| `SPACE_LOG_FORMAT` | auto | `json`, `compact`, `pretty` or `text`. |
| `SPACE_TRACE_FILTER` | follows `RUST_LOG` | Span filter, independent of the log filter. |
| `SPACE_GIT_SHA` | build identity file | Overrides the build git SHA reported in telemetry. |
| `SPACE_METRICS_SINK`, `SPACE_TRACE_EXPORTER` | auto | `datadog` when compiled in, else `otlp` when an endpoint is set, else off. |
| `SPACE_FLAGD_ENABLED` | off | |

Identity precedence and the full telemetry contract are in
[observability](observability.md).
