# space_smoke

## What a scenario may assert on

Decide pass/fail from state the system exposes, not from what it logs.

- Prefer, in order: the public API's responses; an internal API, gRPC or CLI
  read the product already exposes; persisted state read through an existing
  named fixture operation (catalog rows, Kubernetes objects, files on disk); a
  documented metric.
- Wait for a condition by polling that state, never by waiting for a log line.
- Do not assert on log lines — their presence, absence, count, order or text.
  Free text changes without notice; stdout and stderr are captured separately,
  so their order in `kubectl logs` is not reliable; and a line can land after
  the poll that read the log.
- If the outcome you need is visible only in a log, expose it first (an
  inspect or status RPC, a CLI read, a field on an existing response) and
  assert on that. Where the record is itself a product contract that
  dashboards or monitors consume — a structured sandbox event
  (`event_stream`/`event_type`) — assert on its fields, poll for it, and never
  rely on its absence, its order relative to other lines, or an exact count.
- Do not assert on implementation mechanics no client can observe (which
  internal path ran, whether something was hashed). Assert on the outcome.
- Logs are evidence: attach them to the failure output.
- Exception: scenarios whose subject is telemetry delivery itself (for
  example `local.telemetry_reaches_local_backends`) assert on the telemetry.
- The admin console scenarios (`space_smoke/console.py`) fail on browser
  console errors outside an allowlisted baseline. The browser's console is
  the console's own client-side output, read directly from the page, not a
  service log.

## Authoring a scenario

Authoring rules beyond this file are in the `space-validation` skill's
smoke-testing reference
(`.agents/plugins/pplx-space/skills/space-validation/references/smoke-testing.md`);
its "Scenario-scoped cluster knobs (kind)" section covers deployment
environment overrides.

The release-build lane (`SPACE_KIND_RUST_BUILD=release`) renders no test hook,
the disk-admission reservation hook
(`SPACE_NODE_DISK_ADMISSION_ALLOCATION_RESERVATION_BYTES`) included; mark a
scenario that needs one `test_hooks=`.

## Direct state manipulation

Direct state manipulation is limited to faults or state with no public setup
path. Keep these exceptions inside their existing helpers or suites. A new
case of a kind this list covers lives in a named helper and is added to the
list in the same change that adds it.

The list covers writes that go around the public and admin APIs to the
control-plane Postgres, to a node service's database files, and to
Kubernetes Nodes, pods in the sandbox namespace and that namespace's quota.
An entry also covers the helper's own cleanup of what it wrote. The names in
parentheses are operations in `space_smoke/capabilities.py`. Faults on other
state (object-store objects, files under `/space/cache`, node processes and
netfilter rules, Deployments and control-plane pods, Leases, the Kind-only
fixtures) fall under the rule above and are not listed here.

Postgres rows:

- Only the scenario's paused execution loses its route ID until Wake
  adopts it (`legacy_resident_admission`); new pods always have a route.
- A replaced attempt for the run's suspended sandbox and a temporary
  logical sandbox removed after its split Create (`abandoned_initializations`).
  Public create cannot stop after the worker writes Created but before Wake.
- A paused VM behind a still-active started execution
  (`lag_paused_projection`), or a created row after exact activation rollback
  (`paused_capture_retention`): normal pause does not leave either mismatch.
- One test restore's execution bound to its gated pod, then retired after
  interruption (`abandoned_download`); normal wake would retry the download.
- One scenario-owned paused VM's execution retired as suspended, its
  placement unassigned and one synthetic legacy catalog entry inserted
  (`retire_paused_resident`). No API leaves that VM paused while reporting
  an old suspend. The sandbox owns the fixture rows.
- One inactive, materialized successor in `sandbox_k8s_executions` for a
  scenario-owned paused resident (`paused_capture_retention`, through
  `PausedCaptureRetention.arm_refusal`): no API
  can make the backup fence refuse its generation while leaving its pod
  and active execution untouched. Only the synthetic successor is removed.
- `snapshots.state` moved from `ready` to `deleting`
  (`mark_snapshot_deleting`): the claim a pruner leaves when it dies before
  the reap. No API stops a prune between its two writes.
- A suspended sandbox's `sandboxes.current_local_artifact_id`, `_kind` and
  `_origin` pointed at its oldest ready snapshot (`pin_current_artifact`):
  the marker follows what the node last published, and no API points it at
  an older snapshot.
- The scenario template's `template_release_storage_locations` rows deleted,
  then put back whole (`withhold_template_release_storage`): a cluster with
  no pointer to a template's bytes. The admin delete routes remove the
  release as well and cannot put it back.
- Two synthetic `nodes` and `node_k8s` rows, with `node_reconcile_queue` rows
  dated 25 hours and 1 hour back (`seed_reconcile_queue_gc_nodes`): no API
  ages a queue row.
- `node_k8s.instance_id` set to an instance the Node does not name
  (`set_node_recorded_instance`): only an older registration writer leaves
  one.
- `node_k8s_tombstones` rows deleted for nodes Kubernetes still lists (the
  tombstone sweep in `scripts/tests/lib/bootstrap-kind-stack.sh`): a
  restarted Kind worker's Node returns under a tombstoned row, and no API
  clears a tombstone.
- Workers' `firewall_rules_node_assignments` rows held `FOR SHARE` by a
  session that ends itself within 300 s (`hold_firewall_rules_assignments`):
  stalls the cluster-controller inside an issuance, so a kill lands while it
  holds the item's lease. It changes no value, but the lock marks the rows.
  No API pauses an issuance.

Node database files:

- Completed volume-manager pulls for the exact stopped replay scope
  (`abandoned_download`), modeling expiry of terminal job history.
- sandbox-manager's database files removed from a stopped worker as it starts
  again as a same-name replacement (`start_kind_worker`): a replacement
  machine starts with an empty disk.

Kubernetes objects:

- A gated, run-labelled clone of one sandbox pod, scheduled only after its
  exact UID has a route, then removed by that run (`abandoned_download`).
- Node writes made with node-ctl's own token, and the admin Node writes that
  set them up and revert them (`patch_node_as`): the admission policy over
  Node writes is what the scenario tests. The admin writes are `apply_as`,
  the `admin_*_node` operations, `admin_remove_capacity` and
  `revert_node_from_snapshot`.
- A worker's node-group boundary label and dedicated-org taint
  (`set_worker_boundary_label`, `set_worker_dedicated_taint`): the admin
  node-group routes write no Node; an operator's Node patch and the node
  pool's provisioning do.
- The `space.pplx.net/drain-keep` Node annotation (`set_drain_keep`): the
  annotation is the operator override.
- The `space.pplx.net/node-services-ready` Node label cleared when a scenario
  restores `SPACE_NODE_SERVICE_READINESS_ENABLED` to disabled
  (`restore_warm_pool_worker_readiness_env`): the disabled reconciler stops
  updating `Nodes`, and no API removes the label.
- A worker cordoned and uncordoned with `kubectl` (`cordon_kube_node`): steers
  placement onto the other worker. The admin `:uncordon` refuses a node that
  has a drain phase, and cleanup must not be refused.
- A stopped worker's Node deleted (`stop_kind_worker`, `delete_kube_node`),
  its kubelet re-registered under another providerID
  (`set_kind_worker_provider_id`, or `start_kind_worker` with a providerID),
  and the Node labels the bring-up set put back on the new Node: stands for
  the cloud's instance and Node lifecycle.
- Pods cloned from a real restore pod, with a nodeSelector no node carries
  (`plant_orphaned_restore_pod`): the orphan a superseded restore leaves
  before it binds.
- A pause pod in the sandbox namespace that no allow rule selects
  (`start_unselected_pod`): the namespace's default-deny network policy is
  what the scenario tests.
- One sandbox pod deleted, and a ResourceQuota pinned to the sandbox
  namespace's pod count (`delete_sandbox_pod`, `pin_namespace_pod_count`):
  faults under concurrent restores.
- A smoke-only annotation on one pending sandbox pod
  (`fence_managed_sandbox_pod_watch`): a marker that bounds the harness's own
  pod watch. No API writes one.

Legacy untyped scripts, maintained in place:
`scripts/tests/run-local-smokes.sh` inserts a persistent `local-dev-smoke`
API key that its caller chooses, where the admin API only mints one;
`scripts/tests/test-snapshot-s3-restore.py`, which drives one node's
`space-sbxmgr` without the API, inserts a `sandboxes` row and deletes that
sandbox's rows from Postgres and from sandbox-manager's database.
