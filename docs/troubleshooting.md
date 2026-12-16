# SPACE: Troubleshooting

[Documentation](../README.md)

First identify which stage failed: local setup, API authentication, a sandbox operation, or a command stream. An accepted request, a running sandbox, and a successful command are three different outcomes.

## Local installation

This section covers the [Kind installation](installation.md). Use the explicit `kind-space-local` context so diagnostics target that local deployment, not another cluster. If you selected another cluster name, replace the context accordingly.

| Symptom | Check and action |
|---|---|
| `required tool not on PATH: kind` or `command not found: tilt` | Complete [Install and verify tools](installation.md#install-and-verify-tools), including the Bash startup configuration and fresh-login check. The bring-up does not install tools. |
| Tools work in one terminal but not a new one | Confirm that `$HOME/.local/bin` is on PATH in the new Bash shell. Repeat the startup configuration and fresh-login check in [Install and verify tools](installation.md#install-and-verify-tools); another inline export alone will not fix future logins. |
| SSH disconnects during a build | Reconnect to the same host and run `tmux attach-session -t space-setup`. Inspect the running command before starting anything else; if you did not use tmux, check whether the original build is still running before retrying. |
| Running setup from a Mac | Use a Linux x86_64 host with KVM and run the setup there over SSH. Installing the command-line tools on macOS does not satisfy the host requirements. |
| `/dev/kvm` or `/dev/net/tun` is missing, or storage setup fails | Check device access, nested virtualization, privileged Docker operations, loop devices, and btrfs support on the host. |
| Package installation fails | Install the packages named in the error, or provide root/non-interactive sudo access. Rerun the failed step rather than skipping it. |
| Pods remain pending or restart | Run the commands below and inspect the first failing pod's events and container logs. Confirm the host supports the required privileged containers and storage operations. |
| `seed:latest` cannot be resolved | Check `space-seed-publish` logs and completion. The seed must be built and published before sandbox creation. |
| Login rejects `root@local` | Use the password selected before the bring-up (`password` by default). Confirm the bring-up completed and Tilt's `provision-local-console` resource succeeded; rerunning does not reset an existing password. |
| API or data plane refuses connections | Check service readiness: `kubectl --context kind-space-local -n space get pods,endpoints,svc` should show ready pods behind `space-api-entry` and `space-data-plane-entry`. localhost reaches them through the cluster's port mappings (`docker port space-local-worker3`); a cluster created before those mappings is refused by the bring-up with the command to recreate it. API reachability does not prove data-plane reachability. |
| `curl: (52) Empty reply from server` | A replica may have been replaced mid-request, or, for the UI and object storage, Tilt's port forward may be reconnecting after Tilt replaced its target pod. Check the forwarding logs before changing credentials. |

```bash
kubectl --context kind-space-local -n space get pods
kubectl --context kind-space-local -n space get events \
  --sort-by=.metadata.creationTimestamp
kubectl --context kind-space-local -n space logs job/space-seed-publish
kubectl --context kind-space-local -n space \
  logs job/space-db-migrate -c migrate
tilt logs provision-local-console --tail 50
```

For an individual pod, use `kubectl --context kind-space-local -n space describe pod <pod-name>` and `kubectl --context kind-space-local -n space logs <pod-name> -c <container-name>`. Use `--previous` to read the previous instance's logs after a container restart.

Sandbox pods (`space-sbx-…`) run in their own namespace, `sandboxes`, not in `space`: list them and their events with `kubectl --context kind-space-local -n sandboxes get pods,events`. NetworkPolicies there admit only the API and cluster-controller on port 9800; `kubectl --context kind-space-local -n sandboxes get networkpolicies` shows them.

For an empty reply, inspect the Tilt resource that holds the forward (`space-ui` for port 3000, `space-object-store` for port 8333) for port-forward errors, and wait for its pod to be ready again before retrying:

```bash
for resource in space-ui space-object-store; do
  printf '\n== %s ==\n' "$resource"
  tilt logs "$resource" 2>&1 | grep -i 'port.forward' | tail -n 20
done
```

An empty reply does not establish whether a mutation reached the server. Inspect its outcome and retain the original request body and idempotency key before retrying.

If a port forward is absent, start the one you need in a separate terminal and leave it running. Each command below runs in the foreground, and requires its local port to be free.

```bash
kubectl --context kind-space-local -n space \
  port-forward --address=127.0.0.1 svc/space-ui 3000:3000
```

```bash
kubectl --context kind-space-local -n space \
  port-forward --address=127.0.0.1 svc/object-store 8333:8333
```

## Sandbox and command failures

For a guest-daemon update, see [Upgrading spaced](spaced-upgrades.md). The
supported wake-and-upgrade procedure is disruptive and uses normal lifecycle
and activity accounting. Opportunistic and isolated maintenance upgrades are
planned but not implemented.

Use the Python example's read-only `inspect` action from [Your first sandbox](first-sandbox.md), with `RUN_DIR` set to the exact saved run directory. Keep the same exported endpoint settings and a current `SPACE_API_TOKEN`.

```bash
python3 examples/first_sandbox.py inspect "${RUN_DIR:?Set the saved run directory}"
```

This prints sandbox listings and the saved creation/deletion operations, sandbox, and running-process list. Operations report lifecycle progress or failure; the sandbox reports its current state and conditions. If a request failed before returning IDs, inspect its HTTP error and the saved request in `state.json`, rather than constructing an empty-ID URL.

| Symptom | Check and action |
|---|---|
| Missing management token, `401`, or `403` | Repeat [authentication](installation.md#authenticate) and verify authorization for the resource. Do not use a command attachment token for management requests. |
| Create is accepted but execution is not ready | Poll the operation, confirm `running`, and check the process endpoint. Inspect operation errors and sandbox conditions before creating another sandbox. |
| Sandbox is `paused`, `suspended`, or `stopped` | Waiting alone will not restart it. Inspect its state, request the appropriate lifecycle action, and wait for readiness. See [lifecycle behavior](architecture.md#lifecycle-and-persistence), including the default idle policy. |
| Command exists but has not started | Attach to its data-plane events URL. Creating the command session alone does not start the process. |
| Events attach answers `503` `not_ready` | The sandbox has no route yet; the attach already waited for one, up to 45 seconds unless it asked for less with `Prefer: wait=<seconds>`. When the resolver named them, the `details` carry the sandbox (`sandbox_id`) and why its route is not ready (`route_not_ready_reason`: `sandbox_unplaced`, `activation_pending`, `sandbox_restoring` or `backend_endpoint_missing`); they are empty when the first route lookup itself outlasted the attach's wait. Attach again after `Retry-After`. A `restoring` sandbox that no restore source can restore answers `409` `conflict` with the reason `sandbox_not_running` and no `wake` detail instead, because a wake would only start another restore with nothing to restore: inspect it, and recreate it if its state cannot be recovered. A command created with `Accept: text/event-stream` answers either `201` `text/event-stream`, when its route appears within about two seconds and its stream then opens, or its JSON handle otherwise; handle both content types, and on JSON attach to its events URL. The two seconds bound only the wait for a route: opening the stream waits for the process to start, for up to 30 seconds, so do not use two seconds as the request timeout. |
| Stream authentication fails | Use `attach.token`, not `SPACE_API_TOKEN`, and the correct session URL. Check expiry and attach promptly after creating the command. |
| Example rejects an endpoint, events URL, or redirect | Use HTTPS except for loopback HTTP. Check the data-plane origin and session ID; correct the configuration rather than removing destination or redirect checks. |
| HTTP stream succeeds but output is incomplete | Check for `process_exited`, its exit result and `output_truncated`, and any `error` or `resync_required` frame. A closed connection is not proof of successful execution. |
| Reconnect reports `resync_required` | The stream could not resume exactly: output from before the reconnect may be missing or repeated. Check that the client sends the last `id` it received exactly as received. A process that has written more than 2^33 - 1 output chunks always resumes this way. Inspect the saved event transcript and query the process only if it is still running. Rerun only if repeating the command's effects is safe. |
| Command exits nonzero | Read stderr and the exit result from the saved event transcript. Check that the executable and working directory exist inside the sandbox, not just on the host. |
| Single-process GET returns `not_found` | This endpoint inspects a running or recently exited process, not historical command results. It returns `not_found` before attachment and once the sandbox no longer keeps the exit: 15 minutes after exit, sooner once many newer processes start, and right after exit on a sandbox from an older template. |

Inspect a running process with `GET /v1/sandboxes/{sandbox_id}/processes/{process_id}`. An empty process list is expected after a command exits; use the saved event transcript to check its result. Keep a failed transcript for diagnosis, but review it for secrets before sharing it.

## A sandbox quarantined after an interrupted suspend

A suspend the node loses before its own capture is saved, to a host restart or
a Firecracker exit, leaves no snapshot of the sandbox's last state. Its
instance filesystem on the node may then be the only copy of that state.
sandbox-manager keeps the filesystem and quarantines the sandbox with one of
two failure reasons, the ones its retention policy keeps the filesystem for,
and nothing recovers or deletes it automatically:

- `suspend_publish_failed_no_artifact_runtime_gone`: the runtime is gone and
  no usable capture of the suspend's admitted attempt is kept. That covers a
  plaintext suspend whose attempt left no complete capture of its own, an
  attempt whose only capture belongs to an earlier suspend, and a running
  suspend that failed before its capture returned or while it was still set
  to discard the capture.
- `suspend_capture_unresolved`: an encrypted capture's evidence doesn't settle
  it. The producer reported an error, refused with the runtime gone, left
  receipts that contradict the attempt, or reached no outcome within the
  attempt's six-hour window. With no receipt yet, the sandbox stays
  `suspending` until that window ends.

Startup and periodic recovery leave a sandbox `suspending` when they can't
read its captures, for a later recovery pass to try again. On Kubernetes, when the
interrupted suspend was the pod's teardown, the pod stays `Terminating`: the
shim releases a task only once sbx-manager answers that the execution is
durable, superseded or deleted, and a quarantined sandbox gets none of those
answers.

**Detect it.**

- On the node, `space-sbxmgr list` shows the sandbox's `STATE` as
  `quarantined`.
- In the control plane, the admin API's
  `GET /admin/api/v1/debug/sandbox/{sandbox_id}` returns the active quarantine
  with `reason_code` `suspend_snapshot_publication_failed` and `next_action`
  `requires_operator_attention`.
- sandbox-manager emits a `sandbox_quarantined` sandbox event and, when its
  recovery of the suspend (at startup, periodically, or from a teardown
  retry) quarantines it, a `suspend_failed` event with the failure reason.
  When a running
  publication fails this way, the control plane receives only that failure
  reason. The cause stays on the node, as the `reason_message` of
  sandbox-manager's own quarantine record and, when the failing step emits a
  `suspend_failed` event, in that event's `error` field.
  internal-api emits another `sandbox_quarantined` event when the node's report
  reaches the control plane.
- The shim's `shim.kill` and `shim.delete` teardown spans keep failing for the
  pod.

**Alert on it.**

- `space.sandbox.worker.quarantine.entered` with
  `reason:suspend_snapshot_publication_failed` counts every sandbox that
  enters this state. It also counts a suspend quarantined for a publication
  failure that leaves the filesystem erasable as usual, which the discard
  below refuses; the debug route's `reason_message` and the discard's own
  check tell them apart.
- `space.snapshot.create.recovery` with `kind:suspend` and
  `outcome:quarantined_no_artifact_runtime_gone` counts the sandboxes that
  recovery of the suspend quarantines for either reason, at startup,
  periodically or from a teardown retry, not the ones a running publication
  quarantines.

`space.shim.operation.error` with `step:prepare_teardown_suspend` also rises,
but it counts every retried teardown release too, so it makes a noisy alert.

**Delete it.** An ordinary delete refuses the sandbox, because it would erase
what may be the only copy, and a control-plane delete answers `409`. Once the
filesystem is known to be expendable, an operator on the node discards it
explicitly. The discard needs a cluster administrator's approval of the
target, the blast radius, the rollback and the verification plan first. Require
a marker-aware sandbox-manager and CLI for `restore_upgrade_retained_backup`,
and never roll readers behind that floor once writers are deployed: a
pre-discard manager ignores `--discard-retained-filesystem` and runs an ordinary
delete (refusing only the two legacy suspend retention reasons), while an
intermediate discard-capable manager before this marker refuses discard on
`restore_upgrade_retained_backup` and permits ordinary delete. The CLI refuses
to send a restore-upgrade discard unless `State` advertises support.

```bash
space-sbxmgr delete <sandbox-uuid> --discard-retained-filesystem \
    --reason "<why the filesystem can be discarded>" --blocking
```

The command takes the sandbox's full UUID and runs as root or as an account
sandbox-manager grants its local operator role; a service account, such as
node-api's, is refused. It applies to a sandbox in `quarantined` or `failed`
with either one of those suspend retention failure reasons or
`restore_upgrade_retained_backup`, and is refused for every other sandbox or
for a sandbox that isn't on the node. Note that discarding removes the entire
sandbox and its filesystem, not just the restore-upgrade backup.
The command reads the sandbox's state and failure reason before it sends
anything, and sandbox-manager checks them again under the sandbox's cleanup
lock. It also refuses while a capture could still finish:
while the sandbox's suspend attempt is inside its six-hour window, while a
backup of its artifacts is being admitted or its upload is pending, running
or cancelling, and while its runtime is live or its liveness can't be read.
A sandbox quarantined at once can therefore be discarded only once its
attempt's window has passed. sandbox-manager logs the reason in a warning
line before it admits the delete (a restart after admission still finishes
it), then records it in a `delete_requested` event with operation
`discard_retained_filesystem` and deletes the sandbox and its filesystem.

**What releases the pod.** The delete records a receipt covering the
highest execution generation it can read: the generation the pod's teardown
waits on, from the teardown's record, and the row's last observed
generation. The shim's next teardown poll is then answered as deleted and it
releases the task, and Kubernetes finishes removing the pod. If a record
doesn't decode, sandbox-manager logs `teardown suspend operation does not
decode` or `retained route generation does not decode` and the receipt covers
only the generations it could read. When those don't reach the generation the
pod waits on, its poll isn't answered as deleted and the pod stays
`Terminating`.

**If the control plane deleted it first.** A Kubernetes teardown that has
no runtime address for the pod, or no observed execution, deletes the
control-plane sandbox without asking the node. The node then hears that the
sandbox was deleted and node-ctl asks sandbox-manager to evict it, and the
eviction refuses the only copy as a delete does: sandbox-manager logs
`refusing cluster-deleted eviction`, node-ctl counts the eviction as deferred
and retries it every 30 minutes, and the sandbox stays quarantined on the
node. Discard it as above to release it.

**Finish in the control plane.** The control-plane sandbox stays
`quarantined` after the discard. Delete it with `DELETE /v1/sandboxes/{sandbox_id}`, or the admin
API's force-delete, which now completes because the node no longer has the
sandbox. With the orphaned-sandbox reconciler enabled, quarantine recovery may
instead return it to `suspended`, but only when all of these hold: the
reconciler runs live, not in dry run; the API server confirms the sandbox's
pod is gone, before and after the node is asked, so a pod still `Terminating`
holds it; the node reports the sandbox missing; and a ready suspend snapshot
taken before the quarantine covers all of the sandbox's recorded activity. That
snapshot doesn't include the writes the discarded filesystem held.

## A sandbox quarantined after a failed resume or pause

When sandbox-manager can't tell whether a pause or a resident resume left the
VM running or paused, it quarantines the sandbox with reason `pause_failed` or
`resident_resume_failed`. While it's quarantined, sandbox-manager refuses its
teardown suspend, so on Kubernetes the pod stays `Terminating`, and a v2 drain
reports the sandbox as quarantined. Both recoveries below end that.

The watchdog recovers a `pause_failed` sandbox on its own once two
consecutive Firecracker probes in the same lifecycle read the same definitive
state: `Running` recovers it to started and `Paused` to paused.

The watchdog also recovers a `resident_resume_failed` sandbox to paused, but
only when all of these hold. They are the node watchdog's rules for when the
sandbox may leave quarantine. The control plane doesn't repeat them: it
follows a node that has already left quarantine, checking only that the
report names the episode's execution and comes after the episode began (see
below).

- Two consecutive probes read `Paused`.
- The quarantine is at least twice node-manager's gRPC request timeout old.
  That bounds a request the failed attempt still had in flight.
- The sandbox's execution generation is greater than 1.
- Its idle policy has no stop stage.
- It runs on Kubernetes, and its route records a pod identity and its node
  execution.
- It is not a warm-pool member.
- No cleanup episode or restore transfer scope exists for it.
- node-manager then reads the VM as paused through `GetVmStateExclusive`.
  node-manager answers only while it holds the sandbox's exclusive claim, so
  no other node-manager work that takes a claim runs during the read.

A busy node-manager, an error, a timeout, or a node-manager too old to answer
leaves the sandbox quarantined for a later pass. So does a VM that reads
`Running`, not started, shut down, or can't be read, and so does a missing or
unreadable value for any of the conditions above. The watchdog never changes
the VM.

Every generation-1 sandbox stays quarantined. sandbox-manager can't see the
pod's teardown-protocol annotation, and deleting an unannotated generation-1
pod stops the sandbox rather than suspending it. That would destroy the VM
and its filesystem after a recovery. Left quarantined, the pod stays
`Terminating` with the VM intact, annotated or not: the teardown suspend is
refused while the sandbox is quarantined.

A sandbox whose idle policy contains a stop stage also stays quarantined,
whether or not that stage has fired. An idle stop of a recovered sandbox would
discard its memory, and a control plane that still holds the sandbox
quarantined can't follow a stop. The rule is checked only at recovery: it
doesn't cover a stop stage a policy update adds while the node and the
control plane still differ (see below). Idle delete stages are not affected by
this rule.

### How the recovery completes

The recovery completes on its own, in two steps:

1. The node returns the sandbox to paused. Look for sandbox-manager's log line
   `recovered sbx-manager quarantine from repeated Firecracker evidence` with
   `reason=resident_resume_failed`, and its state event with operation
   `recover_resident_resume_failed_quarantine_to_paused`.
2. The control plane moves the sandbox from quarantined to paused from the
   first `paused` report of the node holding it that passes the checks below,
   normally the next one. It records `recovered_to_paused` in the quarantine
   history and retires the episode.

The next connect is then an ordinary resume. Deleting the pod or draining the
node isn't needed to finish a recovery.

The control plane takes that report only when all of these hold:

- The sandbox is quarantined on the reporting node, under an sbx-manager
  `resident_resume_failed` episode.
- The report names the sandbox's active Kubernetes execution exactly, by
  generation and pod UID. That execution is `running`, or `recovery_failed`
  with a pod address. A `recovery_failed` execution returns to `running`, so
  later resumes and suspends find a live execution.
- The report's state-change time is later than the time the control plane
  opened the episode.
- The sandbox has no evacuation restore target.

Any other report leaves the sandbox quarantined. That includes `started` and
`stopped`, a report without a state-change time, one from before the episode
began, and one for another execution or node.

A `paused` report refused by the time check isn't accepted on a later try.
(Other refusals can clear: a report refused only because of an evacuation
restore target is taken once the target clears.) The report's state-change
time is when the node returned the sandbox to paused, and it doesn't change
while the sandbox stays paused, so every repeat carries the same time. The node
stores that time in whole seconds, so the time check refuses it when the node's
recovery falls in the same second as, or before, the time the control plane
first recorded the quarantine. That happens when the control plane first
ingested the quarantine late, which with synchronized clocks needs the node's
quarantine report to have been delayed by about the minimum age, or when the
node's clock is behind the control plane's by more than the time between the
two. What ends it is a later pause whose state-change time passes the check
(a node clock behind by more than the time since the episode began fails that
too), or a suspend that meets the `suspended` branch's own conditions,
described below.

### Between the node and the control plane

After the node returns the sandbox to paused, it queues the sandbox for
republication. It queues the sandbox, not the transition: the node controller
builds each report from the state it reads for the sandbox when it publishes.
The control plane follows from the first report that passes its checks,
normally the next one. While the two differ, the control plane still refuses
lifecycle requests, ECW connect and new command sessions. It doesn't refuse
policy updates, an unconditional sandbox delete, or a guest data-plane call
(files, processes, the spaced bridge). The data-plane call gets a route token,
and when the sandbox's idle policy wakes it on access (or on command, for a
command), the node wakes the paused sandbox for that call. Without such a wake
policy, the node answers that the sandbox is paused.

What can happen in that interval, and what brings the two back together:

- The node suspends the sandbox. A pod already `Terminating` retries its
  teardown suspend and can win at once, and a v2 drain or an idle suspend can
  also suspend it. If the control plane sees `paused` first, it recovers the
  sandbox to paused and then takes the suspend as for any paused sandbox. If it
  sees only `suspending` and `suspended`, it finalizes the sandbox from the
  `suspended` report. That report must name the active execution exactly, by
  generation and pod UID, and a full suspend capture the node first registered
  at or after the episode began. The capture must be ready and have at least
  one storage location that isn't orphaned. Until all of that holds, the
  sandbox stays quarantined in the control plane. Finalizing retires the
  execution and records `recovered_to_suspended`. Two orderings keep it
  quarantined there after the node has suspended it.

  The capture isn't ready centrally yet. An idle suspend or a v2 drain can
  release the VM once it has persisted the upload intent, before the upload
  finishes. The sandbox stays quarantined in the control plane until the
  capture is ready with a storage location that isn't orphaned. The node
  republishes the sandbox in every full census, and the control plane then
  finalizes it from the first census report that passes these checks. With
  no snapshot upload destination configured, an idle suspend keeps the
  capture only on the node and never registers it with the control plane, so
  these checks never pass. In such a deployment, a suspend that wins before
  the `paused` report leaves the sandbox quarantined in the control plane,
  with its state in the node's local capture.

  The capture was first registered before the control plane opened the
  episode. The control plane refuses it, and the refusal is permanent: a
  later census or re-upload of the same capture doesn't change when it was
  first registered. The control plane opens the episode when it takes the
  node's first `quarantined` report, and the node registers a capture when
  its upload begins. The node controller builds a report from the state it
  reads when it publishes, sends it once, and builds a fresh one for its
  next publication if that send fails. A report built while the sandbox was
  still quarantined on the node can therefore arrive only within that
  publication, at most 90 seconds after the node controller started
  building it. So this ordering needs the control plane to take no
  `quarantined` report during the whole quarantine on the node (at least the
  minimum age, with a full census every poll interval), and then to take
  one built just before the node recovered the sandbox, after the node has
  recovered it, suspended it and begun the capture's upload. That is
  possible only when the node's publications fail throughout the quarantine,
  for example while the control plane is unreachable. No supported operator
  action retires such an episode against the ready capture. The
  orphaned-sandbox reconciler's recovery to `suspended` doesn't apply,
  since it needs the node to report the sandbox missing. The only supported
  way out is to delete the sandbox.
- A data-plane call wakes the sandbox before the node controller reads its
  state for a report. No qualifying `paused` report is built, and every later
  report is `started`, which the control plane doesn't take, so the sandbox
  stays quarantined in the control plane for as long as the node runs it. The
  two come back together from the node's next pause, once a `paused` report
  passes the checks above, or its next suspend, as above. A wake after the
  node controller has already built a `paused` report doesn't invalidate that
  report: the control plane retires the episode and shows the sandbox paused
  while the node already runs it, the ordinary lag between a node and the
  control plane, and the next report brings it to started.
- A policy update adds a stop stage, and the stop fires while the two differ,
  including at any time while a woken sandbox runs. The node reports the
  sandbox `stopped`, which the control plane doesn't take, and the sandbox's
  memory is gone. Nothing then brings the two together: none of the
  recoveries takes a `stopped` report, and the only supported way out is to
  delete the sandbox (`DELETE /v1/sandboxes/{sandbox_id}` or the admin API's
  force-delete). Avoid adding a stop stage to a sandbox the node has recovered
  until the control plane shows it paused or suspended.
- The resume fails again. The node quarantines the sandbox again, and the
  control plane keeps the episode it already has. The node's next recovery,
  no sooner than the minimum age, retires that episode.

A sandbox whose resume keeps failing is quarantined again and recovered again
each time, each recovery no sooner than the minimum age after the quarantine
began.

### Mixed versions and rollback

- A node with this recovery and an older control plane: the older control
  plane ignores the `paused` report, so the sandbox stays paused on the node
  and quarantined in the control plane. The two come back together once the
  control plane is upgraded, from the first report of the sandbox that passes
  its checks, normally the next one. An older control plane doesn't finalize a
  later suspend of such a sandbox either. The node republishes the sandbox in
  every full census, so the upgraded control plane finalizes it from the first
  census whose report passes the `suspended` branch's checks, normally the
  next one.
- A node that never had this recovery never returns such a sandbox to paused,
  so a newer control plane changes nothing for it. A node rolled back after
  it recovered a sandbox keeps the sandbox paused and reports it `paused`,
  and a newer control plane takes that report. That is intended: the
  recovery was already made on the node.
- Roll out the control plane first and the nodes second. Roll back the nodes
  first. Rolling back the control plane doesn't undo a recovery it has already
  made. A sandbox the node recovered that the rolled-back control plane hasn't
  retired yet stays quarantined until the control plane is upgraded again.

To find sandboxes the node holding them has taken out of quarantine while the
control plane still holds them quarantined, list the quarantined sandboxes
under a `resident_resume_failed` episode whose active node last reported them
in any state other than `quarantined`, or with no state recorded, with that
state. This is the node's last
recorded observation, not proof of its current state:

```sql
SELECT s.id, qs.entered_at, o.status, o.observed_at
  FROM sandboxes s
  JOIN sandbox_quarantine_state qs ON qs.sandbox_id = s.id
  JOIN sandbox_observed_states o
    ON o.sandbox_id = s.id
   AND o.node_id = s.active_node_id
 WHERE LOWER(TRIM(s.lifecycle)) = 'quarantined'
   AND qs.source = 'sbx_manager'
   AND qs.reason_code = 'resident_resume_failed'
   AND o.status IS DISTINCT FROM 'quarantined';
```

### After a recovery

The idle policy applies again from where it stood, as after a resume that
rolled back to paused. Only idle stages already processed while the sandbox
was quarantined are used up. A stage that comes due after the recovery fires
as it would for any paused sandbox.

A sandbox that was never quarantined is unaffected. Deleting a generation-1
pod stops it unless the pod carries the durable-suspend teardown-protocol
annotation, and deleting a later generation's pod suspends it.

## A sandbox whose pod is gone while its node still holds it

When a Kubernetes sandbox's pod disappears, the cluster controller's
orphaned-sandbox reconciler would normally return the sandbox to `suspended`
from its last snapshot. The node the sandbox is placed on may still hold a
newer copy, so the reconciler leaves the sandbox to that node in two ways.

- Its candidate listing skips every sandbox whose active node has reported it.
  Such a sandbox stays in its lifecycle without a pod until the node reports
  it settled: a teardown suspend reports it `suspended`, a quarantine reports
  it `quarantined`, or a census leaves it out. A healthy node whose pod
  vanished without its teardown running may never do any of those, and
  nothing bounds that wait.
- A node's report can also land after the listing, for a sandbox the node
  hadn't reported yet, such as one restored onto a node whose publishes there
  failed. For a sandbox a recovery could restore, the plan then defers to the
  node, whatever the age of its census, and the
  recovery's own statement checks the node's report again before it writes.
  While a snapshot of the sandbox is still being created, the plan defers
  (reason `in_flight_snapshot`) before anything else. Otherwise a sandbox
  with no snapshot the recovery accepts doesn't defer: it's quarantined, or
  deleted if it never finished creating, as before. Live classification and
  recovery serialize on a per-sandbox advisory lock with any publish reporting
  the sandbox present, so a publish already holding that lock finishes before
  either reads `sandbox_observed_states` (dry-run planning doesn't take the
  lock). The next listing skips the sandbox while the node keeps reporting it.

**Detect it.** `space.sandbox.api.reconciler.rows_deferred` with
`reason:node_reports_local_copy` counts each plan that deferred to the node.
The listing's skip has no metric of its own: such a sandbox is one the node
reports while the control plane has no pod for it.

## A v2 node drain that waits

A failed backup handoff can already roll a live plaintext VM back to paused with its full capture pinned. With `SPACE_DRAIN_RETAIN_PAUSED_CAPTURE` enabled, sandbox-manager writes the original generation into the local `capture.json` when publishing any plaintext Kubernetes node-local suspend, before it knows the registration outcome. This includes successful, explicit and idle suspends. Direct's ordinary unfenced registrations do not acquire a Kubernetes generation.

While the pin is unresolved, v2 drain reports the resident as pending (`external`), idle suspend leaves its stage armed, and generation-owned teardown waits before taking another capture. They check the exact pin's backup readiness independently of placement, even after a supersession. Idle suspend only runs this check on a known unsealed node. A held idle stage defers its next scan by 60 seconds, including when the seal is unreadable or the node seals during the check. This is not a suspend failure. Missing or inconsistent provenance can keep the pin held indefinitely and requires operator verification.

If the shim stops polling, sandbox-manager's periodic teardown resumer can pick up a paused or started resident with its own full suspend pin. It requires a single running teardown job for the resident's execution generation. It respects the job's retry deadline and resumes it even if the backup completed before sandbox-manager restarted.

Each attempt to resolve the pin has a single 30-second budget under the locks. A timeout leaves the pin in place and does not cancel an upload already handed to the durable worker. During idle suspend, a timeout counts toward the failure streak and retry backoff; a hold because the node is sealed does not. A failed upload can retry the same artifact under the original generation, subject to the upload failure budget and the caller's backoff.

The retry also needs a current upload destination. If the placement-scoped sandbox lookup fails, finds no row or returns an unparseable override, the node starts no new attempt. Check the node's drain action log for the cause. Only a confirmed absence of an override allows the configured node default; a lookup error does not.

A typed supersession is recorded with the capture. If a newer claim ended without running, the original registration's fence can admit a retry. If registration succeeded but staging exhausted its retries before recording transfer handles, the node can confirm the exact failed attempt by repeating its failure finalization. A missing upload after pruning cannot supply this evidence. The new registration still uses the original generation. The refusal record survives a later successful upload. If the READY reply was lost, the node can confirm and record the exact backup without another upload or destination lookup. Neither a registration probe nor registration alone permits another automatic suspend. No verdict authorizes disposal of the VM.

For a superseded capture, verify the exact execution attempt, the selected restore source and whether the resident contains later writes. Neither a ready alternate nor an inactive execution authorizes discarding those writes. A created sandbox without a recovery source needs an explicit recovery or disposition decision. Do not delete the home sandbox or repoint it to an older backup to clear the wait.

An explicit fresh suspend remains available after cancellation and unseal once the original execution is authorized. Before disabling or downgrading, undrain and confirm cancellation and unseal, let admitted work settle and resolve held pins. Disabling does not cancel uploads or remove records. Older readers that understand capture generations still use the fence but ignore the optional refusal marker. Older recovery writers can replace it, and older or disabled automatic writers can capture again.

A v2 drain (`:drain {engine: v2, hold_seconds}`) shows in the admin node response as `drain_engine: v2` and `drain`: the drain's `generation` and `deadline`, `cancelling` after an undrain whose cancel the cluster controller hasn't finished on the node, `fenced` once the terminate transaction recorded the instance to terminate, `evacuated_total` (every sandbox the node listed evacuated and the controller recorded; a sandbox the node evicted before it ever listed it is missing from the set, a known undercount in a display-only field), when the controller stored the node's last report (`reported_at`) and when the set of sandboxes it reports evacuated last grew (`evacuated_grew_at`), and the report itself: `evacuated`, `pending` (each sandbox with its `wait`, whether it is `running`, whether it is a warm-pool member, and the node's reason, which is for display) and `blocked`. An `evacuated` entry with `recorded: false` is one the controller hasn't recorded yet, because the sandbox may still need the node or recording it failed (the stored reason says which: a reason from the evacuation verdict names the reported artifact, but `recording failed: ...` and the stopped-disk reason don't, so read the artifact from the matching `evacuated` entry): a suspended sandbox is recorded only once a user wake would restore exactly the artifact the node reported from the catalog (the first attempt and a retry after claim must both select it by capture order, honoring the pin and the retry window), or once both of the wake's selectors load the same other full capture from the same storage URI a wake accepts (different locations or a malformed URI hold the row) while the reported artifact itself has a ready full copy at a live storage location a wake accepts (a pin alone cannot prove the reported copy superseded), neither the row's active nor its target node is the draining node, its home node has a Kubernetes name other than the draining node's, and nothing of it is active anywhere, and any other only once it is gone or terminal or runs on an execution bound to another node (the stored reason says which): a draining node stays `draining` while one is unrecorded, and a `:terminate` is refused while one is. The reason is stored in `drain_status.report.unrecorded`, not in the admin response. `drain_last_error` says what the controller is waiting for. The console's node page shows the same as Drain progress. The fence and the dispatch are kept in `drain_status` (`terminate_instance`, `dispatched_at`, `terminated_observed_at` and `terminated_observed_instance`, the instance that record is about), which the statements below read.

The node seals itself against VM activations and makes every resident durable elsewhere except a running sandbox, which it lists `pending` with the wait `hold` until the deadline, and a stopped one, which it never moves (see below). Its calls work until then. From the deadline on, every call from the controller asks the node to evacuate, and it suspends the running sandboxes and makes them durable too. The deadline is read by the database clock on each tick, so a drain whose controller doesn't call the node (the controller is down, or the node unreachable) holds where it is. A sandbox the drain suspended stays suspended until a call wakes it, which restores it on another node while this node is still draining, drained or terminating; the drain restores nothing. The API refuses calls against the node's sandboxes under two rules, both read from the node's recorded drain. The activation seal holds in every v2 phase, its cancel pending included: every activation of a sandbox of the node that isn't running (a start, wake, restore, resume, implicit wake, or runtime recovery) is refused with a 503 and `Retry-After`, and a running sandbox's calls, and calls that activate no VM, go through. The placement block holds only once the drain is `drained` or `terminating` (a v2 drain `draining`, or with its cancel pending, blocks no placement): every call against the node's sandboxes, a running sandbox's included, is refused, under a v2 drain with a 503 and `Retry-After` (a v1 drain's placement block is a 409). Neither rule refuses a `suspended` or `restoring` sandbox whose current snapshot is durable: the API's drain gate reads no drain for it, in any phase, and its wake restores it on another node, since the drain keeps the node cordoned. Once `:terminate` has moved the node to `terminating`, the controller fences it on its fresh report alone: nothing pending, blocked or unrecorded, from the machine the drain recorded. Rows and executions that still name the node don't hold the fence. The controller writes no sandbox row; once the fenced machine is terminated, a let-go of the node retires the active executions of `suspended` rows on its Kubernetes name as `forgotten`, since their pods went with it, and the gone-node loops handle the rows that still name it as on any crashed node. A suspended row still pinned to the node keeps its pin until its next wake, which may restore it elsewhere or be refused (see the known gaps below); a drain alone retires no execution, so an undrain leaves every row and execution as the drain found them.

A v2 drain doesn't move a stopped sandbox, and never terminates a node that holds one. `:drain {engine: v2}` asks the node's preview first, and answers 409 (`code` `drain_v2_stopped_sandboxes`, with the count) when the preview lists a sandbox that is stopped; when the preview can't be read, the drain starts unchecked. While the drain lasts, its cancel pending included, a stop, a kill or a rollback without restart of a sandbox on the node is refused with a 503 and `Retry-After`, following the node's recorded drain, whatever `SPACE_DRAIN_V2_ENABLED` says, and the node holds an idle auto-stop of a suspended, started or paused sandbox until it is unsealed; an idle auto-stop already running when the node seals is listed `pending` until it ends.

The node reports in-flight artifact producers as `pending` with the wait `external` and the reason `a snapshot is being published`. This also covers work that need not publish a snapshot: an idle auto-stop, a rollback without restart, a fresh Create, a warm-pool clone or a restore that started with no local sandbox row. A sealed node refuses new first materializations even if they won't start a VM.

If sandbox-manager can't read the seal at startup, it applies the same admission rules as a sealed node. It holds idle auto-stops and refuses VM activations and seal-dependent writers with `Unavailable` (`activation seal unreadable; retrying`). This includes first materializations and, for sandboxes without a resident VM, snapshots, backup publication and rollback without restart. A runtime upgrade fence requires a readable row that shows the sandbox is started, paused or stopped and not owned by cleanup. Sandbox-manager retries the seal read in the background. If the node turns out to be sealed, the holds continue until it is unsealed. Upgrade every worker's sandbox-manager before enabling drain v2: older builds can still admit this work during a drain.

A stopped sandbox that appears anyway, on Kubernetes a stop that raced the API's check, is listed `pending` with the wait `external` and the reason `stopped sandbox: drain v2 doesn't move stopped sandboxes`: the drain never reaches `drained`, and `:terminate`'s fresh check refuses it. Delete the sandbox, or undrain the node, start the sandbox and drain again.

A drain suspends a running sandbox the way an idle auto-pause does, and restores nothing. A client brings it back as it would after an idle suspend. A native client whose sandbox's policy doesn't wake on access, which is the native create's default, gets `409` `sandbox is suspended, not running` with a `wake` detail naming `POST /v1/sandboxes/{id}:wake`, and calls `:wake`. An ECW (E2B) client reconnects with `connect`. Either restores the sandbox on another node while the node is still draining, drained or terminating; after an undrain the node is schedulable again, and the restore may land on it. The first wake is placed without the drain's evacuation tolerations.

Before starting a drain, use **Check v2 drain readiness** in the console or `GET /admin/api/v1/nodes/{node_id}/drain-v2-preview`. The check includes the orphan inventory, evaluates the entire node receipt and reads all references in one read-only database snapshot. A large number of suspended sandboxes alone does not make readiness `unknown`. If the receipt exceeds the RPC receive limit or a read times out, the check returns `unknown`, never a verdict based on a partial list. A `clean` verdict is not permission to terminate.

The first release drains clean nodes only. Resolve a quarantined sandbox, a sandbox whose cleanup failed, or a phantom holder (a sandbox the control plane places on the node though the node doesn't host it) before `:terminate`: rows that still name the node don't hold the fence, so only what the node's own report lists pending, blocked or unrecorded keeps it from termination. The quick preview used by `:drain` skips both node-manager's orphan inventory and the on-disk snapshot check. The full `drain-v2-preview` includes both, comparing every sandbox's snapshot directory with its local artifact registry. A live drain makes that comparison only for otherwise finished rows.
During a rollout or after rollback, an older sandbox-manager can report a
clean preview or a finished drain without checking for unregistered user
snapshots or a retained filesystem that may be the only copy.

**Upgrading workers.** The checks for retained filesystems that may be the
only copy and for unregistered user snapshots run in sandbox-manager. A
controller upgrade alone doesn't add them, and a worker upgrade doesn't
change an earlier report. To rely on these checks, the upgraded worker must
return a fresh, clean `DrainNode` report for the current generation when the
controller rechecks in `terminating`, before the fence.

Turning off `SPACE_DRAIN_V2_ENABLED` doesn't stop drains in flight:

- For an unfenced v2 drain, require `:undrain` to succeed and wait for the
  node's cancel to finish (`drain_engine` clears, not just the phase). Verify
  that the sandbox-manager running on that node includes both checks. Rerun
  the full `drain-v2-preview`, resolve any blockers and start a new v2 drain
  generation.
- If the fence wins the race, `:undrain` is refused. Follow the fenced
  instance guidance below for any fenced or dispatched termination. An
  upgrade can't undo it or make it safe.

**Snapshot inventory over budget.** The check counts every named snapshot row
per sandbox, including backed-up captures. Exceeding 4,096 rows or 16 MiB of
raw row data (not snapshot bytes) returns `Unavailable` with `inventory exceeds
its item or byte budget`. Full preview reports `node_read_failed` in `reasons`;
a live drain keeps the sandbox pending for recheck. Neither retrying nor
`:undrain` reduces the count.

`ListSnapshots` uses the same bounded read but has additional limits. It can
return `ResourceExhausted` even when the drain's read succeeds. To see whether
the inventory now fits, rerun the full `drain-v2-preview` on an undrained,
unsealed node or check the next live pass that examines the otherwise
finished row.

`space-sbxmgr snapshots <sandbox-uuid> --delete <name>` skips the listing
and **doesn't check for a durable backup**. It can delete an unregistered
snapshot directory, losing the only copy without reducing the row count.
Before any removal under the retention policy, independently verify the
exact snapshot name, its registry row and a durable copy elsewhere that
will survive local deletion. Get a cluster administrator's approval of the
exact node, sandbox and snapshot, the blast radius, rollback and verification
plan first. Respect refusals. Never delete in bulk or edit SQLite to clear a
drain. If you can't meet these conditions, keep the node and the data and
ask a sandbox-manager maintainer for help.

**External waits that may need intervention.** For these preview codes, read
the corresponding `drain.pending[].reason` during a live drain:

- `lifecycle_settling` with `suspend publication is pending` means the
  suspend hasn't finished publishing its capture. If the wait persists,
  preserve the filesystem and check whether the suspend was interrupted.
- For `its retained filesystem may be the only copy`, the preview code is
  `lifecycle_settling` for a failed sandbox and `quarantined` for a
  quarantined one. An older backup doesn't cover the latest work.
  Preserve the filesystem and [investigate the interrupted suspend](#a-sandbox-quarantined-after-an-interrupted-suspend).
- `recheck_required` with `its cache holds user snapshots missing from the
  artifact registry` identifies the sandbox, not the missing snapshot names.
  Neither the preview nor the live drain lists them. `ListSnapshots` can show
  a `d-` disk snapshot without a transfer binding as `ready` with or without a
  registry row. Waiting won't register it, and `space-sbxmgr` has no command
  to adopt a named snapshot.

For unregistered snapshots, keep the node and the data. Don't guess names or
delete captures. Give a sandbox-manager maintainer the node and sandbox IDs,
the reason and the drain generation, if any. Ask them to compare the on-disk
user snapshots with the sandbox's local artifact registry and verify a
durable copy of each affected capture elsewhere before draining again.

If a backup was attempted, include any artifact and backup attempt IDs.
`EnqueueArtifactBackup` can register a named snapshot locally before checking
its files and upload configuration. A failed call can therefore leave a
registered snapshot with no backup. Neither a successful enqueue nor the
disappearance of the missing-snapshot reason proves the backup completed.

Once the controller asks the node to evacuate, a drain whose node has reported no further sandbox evacuated for 15 minutes is stalled: `drain_last_error` starts `the drain is stalled`, and `node_drain.v2.stalled` reads 1 for the node. The 15 minutes count from the later of the last evacuation and the first evacuating tick whose report the controller stored (the report's `evacuate_asked_at`; a failed or aborted evacuating call stamps nothing), so a hold shortened into the past doesn't stall the drain at once. The console shows it stalled from `evacuated_grew_at` plus 15 minutes. The mark changes nothing else, and it clears once the node reports another sandbox evacuated or the drain finishes. A drain whose call the controller holds (the `waiting for ... warm-pool pod` and `... not calling DrainNode until the node is confirmed cordoned` rows) stores no report, so it counts from that stamp, or from the deadline before the first; past 15 minutes the status starts `the drain is stalled`, before why the call is held. The first evacuating report stored after such a hold stamps `evacuate_asked_at`, so the 15 minutes start again from it, and a stall shown during the hold clears with nothing evacuated. Before its deadline a drain is never stalled, however long it holds. A sandbox that never becomes durable keeps its wakes getting the 503.

Upgrade every API serving `:terminate` to number each accepted request before upgrading controllers. A request without a number or acceptance time, or a worker report without the qualifying reason codes, gets no extra cleanup wait. An older controller may still refuse immediately. If its call fails and it returns the node to `drained` without replacing a pending report or clearing the timestamp, an old API may reuse that attempt. A new controller can then refuse the request on the previous attempt's expiry without a fresh call. Retry through an upgraded API.

Rechecks are part of Drain V2. Removing the former environment setting or setting it to false does not disable them. Before downgrading, stop new termination requests and let pending requests finish or undrain unfenced nodes and wait for cancellation. Roll controllers back before APIs. Controllers predating numbered attempts can lose both the wait and the checks that keep one request's report or writes from affecting another. Rollback does not undo committed fences, dispatches or the executions a let-go retired.

| What the listing shows | What it means and what to do |
|---|---|
| `:drain` answers 409 with `code` `drain_v1_refused_while_v2_enabled` | Drain v2 is on (`SPACE_DRAIN_V2_ENABLED`), and v1 and v2 drains never run together, so every v1 `:drain` is refused. Drain with `engine: v2` and `hold_seconds`. `:undrain` still runs. `:terminate` is still accepted, but while the cluster controller runs with the flag on nothing finishes it for a node whose drain is v1's: the node stays `terminating`, which `:undrain` doesn't accept. |
| `:drain` answers 409 with `code` `drain_v2_evacuation_cap` | Every evacuation slot is held (`SPACE_DRAIN_V2_MAX_EVACUATING_NODES`). Retry after `Retry-After`, or free a slot: shorten a drain in flight with `:drain {engine: v2, hold_seconds: 0}`, or undrain one. |
| `:drain` answers 409 with `code` `drain_v2_stopped_sandboxes` | The node's preview lists stopped sandboxes (`stopped`, `stopped_sandbox_ids`), which a v2 drain doesn't move. Delete them, or start them, then drain again. |
| `:drain` answers 409 with `code` `drain_v2_node_heartbeat_stale` and `Retry-After: 60` | The node isn't answering, and a v2 drain is the node's own work. Find out why the node is down, and restore it. If it won't come back: terminate the instance and let crash handling clean up, or undrain every v2 drain, let each cancel finish, then turn `SPACE_DRAIN_V2_ENABLED` off, after which a v1 drain is accepted again. |
| `:drain` answers 409, `undrain still finishing` (`code` `drain_v2_undrain_finishing`) | An earlier v2 drain's undrain hasn't reached the node yet (no phase, `drain_engine` still `v2`): the node may still be sealed under that drain. Retry once the engine is gone. See a stuck cancel below. |
| `drain_last_error` starts `the drain is stalled` | While the drain evacuates, nothing more has been evacuated for 15 minutes, counted from the later of the last evacuation and the first evacuating tick whose report the controller stored. `pending` says what the node still does or waits for, each with `since`, when the row entered its state: a sandbox whose wait is `external` waits on work the drain doesn't drive, such as its own lifecycle. `blocked` lists node-wide problems, such as a scan that failed or an untracked runtime process, which keep the drain from finishing. |
| `the node answered DrainNode under generation N sealed under generation M` (or `with a cancel's result`, `with no result`) `; it records nothing from the answer` | The answer isn't this drain's, so the controller records nothing from it and asks again every tick; `node_drain.v2.unanswered` reads 1. Check the node's sandbox-manager, or undrain. |
| `DrainNode failed: ...` | The node is down or unreachable, or refused the call, which the error names; a node whose sandbox-manager predates drain v2 answers `Unimplemented`. `node_drain.v2.unanswered` reads 1, and the drain keeps its slot and asks again every tick. A node whose machine is gone is let go once its heartbeat is stale and EC2 lists its instance `terminated`. An `Aborted` draining call, another drain call in progress on the node, stores no report for the tick and leaves the node's `blocked`, `pending`, `held`, `stalled` and `unanswered` gauges as they were. It leaves `drain_last_error` as it was. On `terminating` see the `terminate waiting` row. |
| `waiting for N warm-pool pods with no active execution to leave the cordoned node before calling DrainNode: ...`, or `cordon convergence failed: ...; not calling DrainNode until the node is confirmed cordoned` | The controller makes no `DrainNode` call while the cordon is unconfirmed, or a non-terminal `space.pplx.net/pool-role=warm` pod on the node has no readable sandbox id or no active execution naming it. The warm-pool reconciler evicts unclaimed slots. A pod that stays may still be owned: check its pool slot and claim, any execution for its sandbox id, and that the reconciler runs, then escalate under the deployment's administration runbook; `:undrain` releases the drain meanwhile. `reading the node's warm-pool pods failed: ...` also makes no call, and `node_drain.v2.unanswered` reads 1. A terminating node held so returns to `drained` with `terminate refused: `. |
| `cordon convergence failed: ...; not calling DrainNode` | The Kubernetes Node under the drain's node name has another UID than the one registration recorded, so the controller doesn't call it. Registration settles which machine it is. |
| `drained`, `drain_last_error` starts `terminate refused:` | For `recheck window expired`, see the separate row below. Otherwise the fresh `DrainNode` check didn't let the controller fence: the call failed (`terminate refused: DrainNode failed: ...`, an unreadable seal after a sandbox-manager restart among them) or the node reported something left that did not qualify for another check (`terminate refused: the node reports N pending, M blocked: ...`), or reported evacuations the controller hasn't recorded yet (`terminate refused: the node reports 0 pending, 0 blocked, and N evacuated not yet recorded: <sandbox>: <reason>; ...`, the first three; a reason from the evacuation verdict names the reported artifact, but `recording failed: ...` and the stopped-disk reason don't, so read the artifact from the matching `evacuated` entry), such as a sandbox whose reported artifact's upload failed after the node listed it finished, or, after a report with nothing left, the terminate transaction found no EC2 instance recorded for the node (`terminate refused: the node records no EC2 instance to terminate`). The node is back in `drained`, and keeps the reason until the next `:terminate` or `:undrain`, unless the controller finds the node's machine terminated and waits on it; a drained tick's own failure (its cordon) doesn't replace it and goes to the controller's log. A refusal from a report leaves the gauges at that report's `blocked`, `pending` and `held`; one with no report (a failed call, a Node with another UID) leaves them as they were. `stalled` and `unanswered` never read 1 on a drained node. Resolve what it names and `:terminate` again. |
| `terminating`, `terminate waiting: the node reports ...; checking again next tick` | Every pending row names a non-running sandbox with an `external` wait and a `LifecycleSettling` or `RecheckRequired` code. Nothing is blocked or unrecorded. This is not a clean report. The controller asks again on normal ticks for up to 60 seconds from acceptance of `:terminate`, not from the drain deadline. Polls and restarts do not extend the window. It limits rechecks, not the first call or an RPC already in flight. The same request can lead to termination without a second confirmation. Only a fresh clean report for this drain generation and attempt can reach the instance check and the fence. |
| `drained`, `terminate refused: recheck window expired; last report had N pending` | The saved pending report matched this attempt, so the controller refused it without another node call. Before retrying, read `GET /admin/api/v1/nodes/{node_id}` on a shared host or `GET /v1/nodes/{node_id}` on a dedicated admin host. Check `drain.generation` and `drain.reported_at`, then inspect each `drain.pending[].sandbox_id` and `drain.pending[].reason` (when present). These are the last stored observations, not proof of current state. Resolve the reported wait and retry `:terminate` through an upgraded API. A new numbered attempt gets its own fresh check even if the previous report and its acceptance share a second. |
| `terminating`, `terminate waiting: another DrainNode call is in progress on the node; ...` | The terminating tick's fresh call found another `DrainNode` call in progress on the node, so it stored no new report. The node stays `terminating` for the next tick; a busy call does not restart a cleanup window. |
| `terminating`, `drain_last_error` names the `aws` terminator | With `kube-delete` or `noop`, the v2 loop skips the fresh termination check, writes no new fence and makes no EC2 or Auto Scaling calls. `:undrain` is still available before the fence. A fence written under `aws` still blocks `:undrain`. If this drain generation already recorded `terminated` for that exact instance by name, the loop can still attempt guarded cleanup: let-go without a recorded dispatch or deletion with one. |
| `terminating`, `terminating fenced instance ... failed: ...` | Auto Scaling refuses the termination; the controller retries with backoff. There is no undrain after the fence, since a termination may already be accepted. Terminate the fenced instance in AWS: once EC2 says it is `terminated`, the drain lets the node go. |
| `terminating`, `looking up Auto Scaling lifecycle for fenced instance ... failed: ...` | Before it asks for the termination, the controller reads the fenced instance's Auto Scaling lifecycle (`DescribeAutoScalingInstances`), and the read failed or timed out. The error says why: a controller role without `autoscaling:DescribeAutoScalingInstances` is refused on every read. The controller sends nothing, reads again with backoff, and counts each such read in `node_drain.v2.lifecycle_lookup_failures`. Fix what the error names. |
| `terminating`, `Auto Scaling answers ... for fenced instance ...; not dispatching its termination` or `Auto Scaling does not list fenced instance ...; not dispatching its termination` | The controller asks for the termination only while Auto Scaling reports the fenced instance `InService` or `Standby`, and records a terminating or terminated instance as dispatched without asking. Auto Scaling reports another lifecycle, which the status names, or lists the instance in no group. The controller sends nothing, reads again with backoff, and counts each such read in `node_drain.v2.lifecycle_lookup_failures`. Check the instance in AWS: a lifecycle that is passing (an instance entering standby, for example) clears by itself. For one that stays, or an instance in no Auto Scaling group, there is no undrain after the fence: terminate the fenced instance in AWS, and once EC2 says it is `terminated`, the drain lets the node go. |
| `EC2 does not list fenced instance ..., and was never seen to list it terminated` | EC2 doesn't list the fenced instance, and the drain never saw it `terminated`, so it neither dispatches the termination nor deletes the row. A missing instance alone isn't death. Check the instance in AWS. If the machine is gone, use the guarded let-go below. |
| `the termination of fenced instance ... was dispatched; EC2 answers unknown (...)` | The termination was dispatched (`drain_status.dispatched_at` says when), and EC2 gave no answer. The drain can't tell whether the instance is gone, so it keeps the row and says so on every check. Restore EC2 access; if you have confirmed the machine gone in AWS, use the guarded let-go below. |
| `Auto Scaling accepted the termination of ...; EC2 still answers ... past the terminate bound` | Auto Scaling accepted the termination (`drain_status.dispatched_at` says when) and EC2 still lists the instance after the terminate bound (15 minutes). Check the instance in AWS. The drain also records a dispatch without sending when Auto Scaling already reports the instance terminating or terminated, and it can't tell why, so the group's desired capacity depends on what started the termination. An earlier request of this drain may have been accepted with its answer lost: a capacity decrement the drain requested (`replace_after_terminate: false`) went with that request. A scale-in had already lowered desired capacity. A replacement Auto Scaling started itself (after a failed health check, for example) keeps it, and the group may launch a new instance. Another caller's termination request lowered it or not, as that caller chose. Only in the first case was this drain's own decrement sent. Check the group's desired capacity and its activity for the instance before lowering it by hand: lowering a group that was already decremented can make Auto Scaling terminate another instance. |
| `fenced instance ... is terminated; waiting for its Kubernetes Node ... to go` | EC2 reported the fenced instance `terminated` but its Node object stays. Confirm EC2 reports that instance `terminated` and that the Node's `providerID` names it, then delete the Node with a uid precondition. The delete needs a cluster administrator's approval of the target, the blast radius, the rollback and the verification plan first. The drain's next check deletes the row if its heartbeat is stale and nothing names the node; a row or execution that still names it has the drain let the node go instead, retiring its suspended rows' executions. |
| `... is terminated, but ...`, ending `not letting it go` | EC2 reported the recorded (or fenced) instance `terminated`, but the node's heartbeat is fresh, or its Kubernetes Node is live on another instance or names none: EC2's answer may be about another machine. The drain waits. Check the Node and its machine. |
| `drain_last_error` starts `v2 drain let go` | The drain released the node: its heartbeat is stale and its instance terminated outside the drain, a fenced instance terminated with no dispatch confirmed, or the delete found a row or execution still naming the node. The phase and drain columns are cleared, a fenced node's active executions of `suspended` rows are retired as `forgotten`, and the gone-node loops handle the node as any crashed node. |
| No phase, `drain.cancelling`, `DrainNode cancel failed: ...` | The undrain's cancel hasn't reached the node. The controller sends it every tick, forever: giving up would uncordon a sealed node or orphan its seal. `node_drain.v2.unanswered` reads 1. See a stuck cancel below. |
| A registration warning that a Node under a new uid reports no EC2 instance yet, and `node_drain.v2.registration_deferred` | A node with a v2 drain re-registered under a new Kubernetes Node UID before the Node reported its `providerID`. Registration defers it; the next sync keeps the drain if the Node reports the recorded instance, and clears it if it reports another. |
| A wake or start refused with a 503 on a node no drain lists, and `node_drain.v2.orphaned_seal_refusals` | An orphaned seal: the node's sandbox-manager is sealed, but Postgres records no v2 drain of it. See below. |
| A sandbox the drain suspended is still `suspended` after the drain, or after an undrain | Expected: the drain restores nothing, and a `:wake`, or a call its `wake.on` policy wakes on, restores it: on another node while the node is still draining, drained or terminating, and possibly on the same node after an undrain, which makes the node schedulable again. `node_drain.v2.evacuated_still_suspended` counts, for each drain, the sandboxes it saw running that have stayed suspended for over 15 minutes. |

**An orphaned seal.** A node can stay sealed with no v2 drain recorded, for instance after its row lost the drain while the node was unreachable. Nothing heals it on its own, and every activation on the node keeps being refused. With `SPACE_DRAIN_V2_ENABLED` on, `:drain {engine: v2, hold_seconds: ...}` then `:undrain` heals it: the drain takes a new, later generation and the undrain's cancel unseals the node. With it off, or instead, send the node `DrainNode{generation, Cancel}` through its node-api with the generation it is sealed under, which its refusals name. Meanwhile a wake, start or restore operation, or a resource update or rollback whose sandbox the API wakes, that the node refuses this way spends its retry attempts and fails after about 2.5 minutes, with `terminal_error_code` `service_unavailable` and `terminal_error.cause` `node_draining_v2`. So does a resume of a paused sandbox, or a checkpoint or rollback, that the node refuses itself, whether retry deferral (`SPACE_PUBLIC_OPERATION_DISPATCHER_RETRY_DEFERRAL_ENABLED`) is on or off.

**A stuck cancel.** An undrain whose cancel never reaches the node keeps the node cordoned and its evacuation slot held, and `:uncordon` is refused meanwhile (`code` `drain_v2_cancel_pending`): the node may still be sealed. Restore the node's connectivity so the cancel lands, upgrade the node if its sandbox-manager predates drain v2, or replace the machine: once its heartbeat is stale and EC2 lists its instance `terminated`, the drain lets it go and the row is cleared.

**A backward step of the database clock.** A drain's generation is its start in microseconds by the database clock, and the node takes generations only forward, refusing one at or below a generation it was cancelled under. After the clock stepped backward, a new drain can be refused by the node for that reason (`FailedPrecondition` naming both generations). Undrain it, and drain again once the clock has passed the cancelled generation.

**An unknown engine with a NULL phase.** A `drain_engine` this build doesn't know, with no phase, refuses every activation on the node, fails closed, and no loop clears it. Clear it by hand once you have confirmed no drain of that engine runs. The update needs a cluster administrator's approval of the target, the blast radius, the rollback and the verification plan first: `UPDATE nodes SET drain_engine = NULL, drain_status = NULL WHERE id = '<node id>' AND drain_phase IS NULL AND drain_engine = '<engine>';`.

A v2 node whose machine you have confirmed gone in AWS, but which the drain doesn't let go, keeps its drain, and a draining or undrained one keeps its evacuation slot. A missing instance or a failed EC2 lookup alone does not prove termination. Before considering manual let-go, check the current generation's `drain_status`. If it has a `terminate_instance` fence, a `terminated_observed_at` timestamp and a `terminated_observed_instance` naming that fence, check the cleanup guards above even after switching away from `aws`. Without all three, `kube-delete` and `noop` cannot establish that the machine is gone. The let-go's statement needs a cluster administrator's approval of the target, the blast radius, the rollback and the verification plan first. First read what the row records:

```sql
SELECT n.drain_phase,
       n.drain_status->>'generation' AS generation,
       n.drain_status->>'terminate_instance' AS fence,
       n.drain_status->>'dispatched_at' AS dispatched_at,
       n.drain_status->>'terminated_observed_at' AS terminated_observed_at,
       n.drain_status->>'terminated_observed_instance' AS terminated_observed_instance,
       k.instance_id, k.k8s_node_uid, k.k8s_node_name,
       s.reachable, s.stale_after,
       COALESCE(s.reachable AND s.stale_after > NOW(), FALSE) AS heartbeat_fresh
  FROM nodes n JOIN node_k8s k ON k.node_id = n.id
  LEFT JOIN node_status_snapshots s ON s.node_id = n.id
 WHERE n.id = '<node id>';
```

Stop unless `heartbeat_fresh` is `false`: the drain lets a node go only once its heartbeat is stale, by the API's node-status rule (`node_heartbeat_fresh`). A heartbeat is fresh while the node's `node_status_snapshots` row is `reachable` and its `stale_after` is still ahead of the database clock; each status publication sets `stale_after` to its time plus two of the node's status poll intervals plus 30 seconds, at most 10 minutes (2 minutes 30 seconds at node-ctl's default 60-second interval). A fresh heartbeat means the node still publishes, whatever EC2 says of its instance: it may be running and sealed, and clearing its drain would leave it sealed with no drain recorded. Don't let it go; find out which machine publishes. Confirm in AWS that this instance is the machine that is gone. Then confirm it is the machine the node registered, as the drain itself requires before it lets a node go: `kubectl get node <k8s node name> -o jsonpath='{.spec.providerID}'` answers `NotFound`, or names that instance (`aws:///<zone>/<instance id>`). A live Node that names another instance, or none, means the recorded instance is stale and the machine may still be running, sealed under the drain: don't let it go. Then fill in the values you verified. Write `NULL`, unquoted, for an undrained node's phase or an unfenced node's fence. The statement locks the row, and clears the drain only if every value still matches and the heartbeat is still stale, so a same-name replacement that registered in the meantime, a drain that moved on, or a node whose heartbeat came back is left as it is. For a fenced node whose fence is the instance you verified, it also retires, as the drain's own let-go does, the active executions of `suspended` sandboxes on the node's Kubernetes name as `forgotten`, so their next wake isn't refused until execution ownership expires. An unfenced node's let-go writes no execution. It writes no `sandboxes` row. Run it as one transaction, with the drain's own 2-second lock timeout:

```sql
BEGIN;
SET LOCAL lock_timeout = '2s';
WITH verified AS (
  SELECT n.id, k.instance_id, k.k8s_node_name,
         n.drain_status->>'terminate_instance' AS fence
    FROM nodes n JOIN node_k8s k ON k.node_id = n.id
   WHERE n.id = '<node id>'
     AND n.drain_engine = 'v2'
     AND k.instance_id = '<instance id>'
     AND k.k8s_node_uid = '<k8s node uid>'
     AND (n.drain_status->>'generation')::BIGINT = <generation>
     AND n.drain_phase IS NOT DISTINCT FROM '<phase>'
     AND n.drain_status->>'terminate_instance' IS NOT DISTINCT FROM '<fence>'
     AND NOT EXISTS (
           SELECT 1 FROM node_status_snapshots s
            WHERE s.node_id = n.id AND s.reachable AND s.stale_after > NOW()
         )
     FOR UPDATE OF n, k
), let_go AS (
  UPDATE nodes n
     SET drain_phase = NULL, drain_mode = NULL, drain_started_at = NULL,
         drain_engine = NULL, drain_status = NULL,
         drain_last_error = 'v2 drain let go by an operator: machine gone'
    FROM verified
   WHERE n.id = verified.id
  RETURNING n.id
), retired AS (
  UPDATE sandbox_k8s_executions e
     SET active = FALSE, state = 'forgotten', pod_ip = NULL,
         terminated_at = COALESCE(e.terminated_at, NOW()), updated_at = NOW()
    FROM verified v
   WHERE v.fence IS NOT NULL AND v.fence = v.instance_id
     AND e.active
     AND e.k8s_node_name = v.k8s_node_name
     AND EXISTS (SELECT 1 FROM sandboxes s
                  WHERE s.id = e.sandbox_id AND s.lifecycle = 'suspended')
  RETURNING e.sandbox_id
)
SELECT (SELECT count(*) FROM let_go) AS let_go,
       (SELECT count(*) FROM retired) AS retired;
COMMIT;
```

`let_go` 1 let the node go, and `retired` counts the executions it retired. `let_go` 0 (and `retired` 0) means the row no longer matches what you verified, or its heartbeat is fresh again: read it again, verify it again in AWS, and only then retry with the new values. A `lock timeout` error changed nothing: run it again, after `ROLLBACK` in an interactive session (with `-f` and `ON_ERROR_STOP` the session ends and rolls it back). Run the whole block in one `psql` session with `-v ON_ERROR_STOP=1`, or an equivalent that keeps one transaction and stops at the first error: `SET LOCAL` lasts only for its transaction, so statements outside it (another session, a failed `BEGIN`) lack the lock timeout.

**Monitors before turning drain v2 on.** Alert on `node_drain.v2.orphaned_seal_refusals` (any orphaned seal), and on `node_drain.v2.unanswered` reading 1 for a node for more than 15 minutes (a drain or cancel the node doesn't answer).

**Rolling back the node half.** Roll sandbox-manager back only with no v2 drain in flight. It is image-only once the release deployed everywhere before it already contains the activation seal. Otherwise, run the seal migration's down on every node first, so the older build doesn't meet a seal row it doesn't know.

**Upgrading or rolling back disposal checks.** There are two independent decision points. The leading cluster controller evaluates the node's fresh `DrainNode` report. Every controller that can take the lease must require capture-order selection and legacy-reader agreement for both decisions. An older leader can record or release a different capture, for example when an older generation's backup registers last.

Every internal API replica serving `GetArtifactBackupLocation` must also run the new `DurablyRestorable` check before relying on it for eviction or retired-execution teardown. An older replica answers the same request with its own snapshot and marker checks, which can say ready where the new check refuses. During a mixed rollout the serving replica decides; finishing the controller rollout alone does not establish this floor. Verify the running images of both services, including replicas still rolling, and the controller lease holder. Account for in-flight replies from older replicas. There is no schema or request change that forces either check.

`SPACE_DRAIN_V2_ENABLED` off stops new v2 drains at the API only. It neither stops the controller from driving recorded v2 drains nor disables node readiness requests. Before upgrading with v2 drains in progress or rolling either service back below this floor:

1. Turn the switch off on every API replica. Wait for the old processes to exit: they read the switch at startup and an in-flight `:drain` can still commit. Start no v1 drain while the switch is still on in the controllers: they run none of v1's writers then.
2. `:undrain` each unfenced v2 drain (`fenced` absent in the admin node response) and wait for its cancel to finish (the node's `drain` is gone). Let the current controller finish fenced drains through dispatch and row deletion or let-go. An older build understands the same `drain_status.terminate_instance` fence.
3. Verify that `SELECT id, drain_phase, drain_status->>'terminate_instance' AS fence FROM nodes WHERE drain_engine = 'v2';` returns no rows. Only then change versions. Enable new v2 drains only when both services meet the floor.

Rolling back reinstates the older decisions, including for readiness requests outside a drain. An empty drain list does not make those requests safe under the old rule. If that protection is required, keep the internal API at the floor. Rollback cannot recover a discarded local copy or undo a committed pin release.

A late backup can make the older Kubernetes reader pick different bytes by backup timestamp than the current reader picks by capture order. Drain and Kubernetes cache-eviction readiness therefore hold if the older reader would miss the selected source or could choose a different one, including a tie. The older reader can only veto disposal, never supply a fallback. Remove this check only after every deployed reader and every rollback target includes the capture-order cutover in [#3140](https://github.com/perplexityai/SPACE/pull/3140). Agreement is a point-in-time check, not protection against later snapshot deletion.

If the reason says `the legacy restore reader does not agree on the source`, keep the local copy. If the drain blocks a wake, undrain the unfenced node first. A successful wake and fresh suspend can restore agreement once the new capture is backed up; recheck before draining again. An evacuation marker on a suspended row does not exclude a user wake: it can claim the row and clear the marker. A usable evacuation source alone therefore does not prove the local copy disposable.

**Retired execution still resident.** When the cluster refuses a teardown backup because it retired that exact execution generation, sandbox-manager may discard the unpublished capture only if the internal API proves the sandbox restorable without it. On Kubernetes this includes agreement with the older reader. A missing proof keeps the runtime and staged capture on the node. A later teardown drive checks again; there is no timeout that makes a permanent disagreement safe.

For that release to succeed, the running teardown must still own the staged capture, every other local artifact must be proven backed up, and the applicable restore paths must agree on usable backed state. A later backup of the authoritative state can change the answer. A local row already suspended on the refused capture keeps it; the retired execution cannot publish it just by retrying while the retirement fence stands. If ownership has changed, the old teardown cannot release the new owner's state. If neither the proof nor ownership changes, preserve the copy and escalate for recovery rather than forcing cleanup.

**Known gaps.** A sandbox whose policy has no implicit wake answers its first call after a drain with the native `409` and a `:wake` hint. The first wake after a drain is placed without the drain's evacuation tolerations. After an undrain, the sandboxes the drain suspended stay suspended until a call wakes them, and an undrain of a node `:terminate` has not run on finds every pin and execution as the drain left them. A `:terminate` writes no sandbox row before the fence, refused or not, and once the instance is fenced `:undrain` is refused, so an undrain never finds a row the terminate changed. Once the fenced machine is terminated, the let-go retires every active execution on the node's Kubernetes name whose sandbox is `suspended`, not only those whose capture the report proved; an execution of a `started`, `paused` or `stopped` row stays active, and the orphaned-sandbox reconciler, where it runs, handles that row as on any lost node. The retire doesn't check that an execution's pod is gone; it runs only once EC2 lists the fenced instance terminated, and only while the row still records that instance, so a machine registered under the name since keeps its executions. Its row-lock waits are bounded at 2 seconds: on a timeout the whole let-go rolls back, the node stays fenced in `terminating`, and the next tick tries again, so a row that stays locked can delay the let-go but not change what it writes. A wake that claimed the restore first has moved the row out of `suspended`, so the retire leaves its executions. The retire changes no placement: a `suspended` row whose active or target node is the let-go node keeps naming it until its next wake. Its wake restores from the catalog on a live node, except that it stays refused with a `503` while its captures can't be ordered, or while its placement changed after its artifact registered, which leaves the let-go node as the restore's direct source. A `suspended` row's active execution the retire didn't take (on another name, or written after the let-go) makes its wake answer `409` until the execution's restore ownership lapses, 300 seconds after its last update. With no active execution of it left, a released sandbox's next wake restores the capture its selection picks from the catalog's storage URI, not through the retired execution. A wake still names the node as the restore's preferred source, since the retired execution keeps its node name (a weighted scheduling preference, or with `SPACE_SANDBOX_RESTORE_SOURCE_NODE_HARD_PIN` a required shortlist of the node and schedulable fallbacks); with the node gone the pod lands elsewhere and stages the capture from the URI. A suspend the node started before a cancel may finish after it. A drain waits while the controller is down. A sandbox that never becomes durable keeps its wakes getting the 503 for as long as the drain runs. A sandbox the drain suspended whose snapshot isn't durable yet still reads `started`: a wake answers that it already completed and a command stays pending, rather than a 503, until the row catches up.

## Timeouts mean different things

A client deadline limits how long the client waits; it does not cancel a lifecycle operation or establish that a process stopped. Inspect the resource before retrying or issuing another command.

| Limit | Value | Meaning |
|---|---|---|
| Walkthrough API request | 30 seconds normally; 180 seconds for process readiness | A whole-exchange Python deadline, not a server-side cancellation. |
| Walkthrough state polling | 5 minutes per target state | Stops waiting, not the server-side operation. |
| Walkthrough event stream | 45 seconds | Stops reading the stream, not a reliable process-cancellation mechanism. |
| Command `timeout` | `30s` in the example; none when omitted | Server-side execution deadline; expiry terminates the process group. |
| Attachment token lifetime | 5 minutes | Separate from the command's execution timeout; observe the returned attachment expiry. |
| Default sandbox idle policy | 6 hours without access or command activity | Suspends an idle sandbox rather than imposing a fixed lifetime. |

The Python example uses Linux signals to bound whole requests and stream reads. Run it as an executable on the documented Linux host, not in a background Python thread.

## Retry without duplicating work

For endpoints that declare a required `Idempotency-Key`, keep the original request body and key until the mutation's outcome is known. The Python example saves them in `state.json`. For a retry of the same action, resend the same body with the same key; changing the body under the same key causes an `idempotency_conflict`.

Process kill and signal do not deduplicate requests with `Idempotency-Key`. Do not blindly retry an ambiguous outcome; inspect the process and its event stream first, because a repeat can apply the action again.

Check a returned operation ID before resending a lifecycle mutation. A new key represents a new request and can create another sandbox or command; do not use a new key merely because a connection timed out.

Read the API error's `code`, `message`, `details`, `request_id`, and `retryable` fields. Correct non-retryable errors first, and use bounded backoff for retryable errors without discarding the original key.

A file route's `404` (`not_found`) whose `details` include `{"key": "resource", "value": "path"}` means the sandbox is yours and the path inside it does not exist, so there is no need to look the sandbox up again. Without that detail, the sandbox itself was not found or is not yours; the two answer alike.

`rate_limited` is not the only `429`. A `POST /v1/sandboxes` that would exceed the organization's or the user's sandbox limit gets `429` `quota_exceeded` with `retryable: false` and no `Retry-After`: resending it unchanged fails the same way until a sandbox is deleted or an in-flight create ends. See `SPACE_NATIVE_ORG_SANDBOX_LIMIT` in `docs/configuration.md`.

A command create's `400` (`invalid_request`) whose `details` include `{"key": "field", "value": "pty"}` means it asked for a `pty` with `Accept: text/event-stream`. Server-sent events cannot drive a terminal, so drop the `pty`, or create the command without that header and attach over WebSocket.

A sandbox that is at capacity, or shutting down, can refuse a request before doing any of its work: a retryable `429` (`rate_limited`) or `503` with `Retry-After`. That request did nothing, though an earlier attempt of the same action may have; wait at least that long and resend it with the same body and key, or reattach to the same session. SPACE does not retry these refusals for you. A timeout leaves the outcome unknown, and it is retryable only where the endpoint deduplicates by its key. Lifecycle operations and command creation deduplicate for 24 hours; file writes, batch writes, and renames only for 60 seconds after they complete, and not across a restart of the sandbox's agent, so retry them promptly or check the file first. File `mkdir`, `remove`, and change tracking do not deduplicate: their timeouts are not retryable, so check the sandbox's state before repeating them.

When reporting a problem, include the source revision, failing step, request ID, relevant sandbox/operation/process/session IDs, and sanitized error or event output. Exclude bearer tokens, passwords, private keys, and sensitive command environment values.
