# `rollout-mng`

Reusable Terraform module for the **new managed node group** in a SPACE
two-MNG blue-green node rollout. The MNG itself is permanent — it
survives the rollout and becomes the steady-state worker pool. Only the
cohort taint is transient. Under drain v2, which the rollout script
drives, nothing restores an evacuated sandbox into a fenced pool, so the
script removes the taint from each target node once the node is Ready
and registered with SPACE. The declared taint then fences only joining
nodes, and it is what a rollback to the previous script image with v1
drains needs. The cleanup PR drops it once the incumbent is empty and
gets destroyed.

For when to use a blue-green rollout instead of an EKS in-place node
group update, see
[Worker node-update strategies](../../../../../../docs/space/aws/node-update-strategies.md).

## What this module does

Declares a single `aws_eks_node_group` carrying a cohort taint
(`space.pplx.net/rollout-cohort=<cohort-tag>:NoSchedule` by default) so
that SPACE user sandbox pods do not land on a node that carries it.
Under drain v2 no sandbox pod tolerates the taint: a v2 drain creates
no evacuation pod, and a woken sandbox's restore pod carries no cohort
toleration. The rollout script therefore removes the taint from each
target node once the node is Ready and registered with SPACE, so it
keeps a node closed to sandbox pods only while the node joins. Under v1 drains,
which the previous script image starts, the cluster-controller's
evacuation pods carry a matching toleration and a matching required
nodeAffinity term, and that script keeps `H` target nodes tainted for
them. Once the rollout completes and the incumbent MNG is destroyed,
this MNG **is** the worker pool; the cleanup PR drops the cohort taint
by setting `cohort_taint_value = null`.

In addition to the taint, the module declares a Kubernetes label with
the same key and value (e.g.
`space.pplx.net/rollout-cohort=<cohort-tag>`) on every node in the
MNG. Under v1 drains, the taint by itself only fences user pods *off*
the new MNG; the matching label is what pulls cluster-controller
evacuation pods *onto* it, via the required nodeAffinity term the
cluster-controller derives from its
`clusterController.drainEvacuationPlacement.cohortValue` Helm value.
Both the taint and the label drop out when `cohort_taint_value` is
`null`.

The cohort taint is declared in the EKS `taints` block rather than in
user-data so EKS applies it at kubelet registration time. This closes
the pre-registration race where a node could briefly advertise itself
as schedulable before a user-data taint script ran. The cohort label
goes through the EKS `labels` argument for the same reason.

The module is intentionally narrow: it owns the MNG resource only. The
IAM role, launch template, and subnets are caller-owned and reused from
the incumbent worker pool wherever possible.

## What this module does **not** do

- It does not create or modify a launch template. Pass an existing
  `launch_template_id` + `launch_template_version` (typically a new LT
  version produced by the same PR that adds the rollout MNG).
- It does not create the node IAM role. Pass
  `aws_iam_role.workers_pool[0].arn` — the hoisted, shared worker
  role declared as a standalone resource in
  [`../space/iam.tf`](../space/iam.tf).
  Every `workers-N` MNG references the same role so per-pool IAM
  lifecycle does not block deletion of prior `workers-N` MNGs after
  their rollback windows expire.
- It does not orchestrate the rollout. The drain reconciler and the
  operator-driven rollout script handle node-by-node migration; see
  [Rollout flow at a glance](#rollout-flow-at-a-glance).
- It does not automatically remove the cohort taint or cohort label
  from currently-registered nodes at rollout completion. The cleanup
  PR sets `cohort_taint_value = null`, which drops both from the EKS
  node group configuration (the `dynamic "taint"` block disappears and
  the cohort key is removed from the `labels` merge). The cleanup
  behavior differs by resource type:

  - **Cohort taint — currently-registered nodes**: EKS does **not**
    reconcile MNG taint changes back onto live nodes. Run:
    ```
    kubectl taint nodes -l eks.amazonaws.com/nodegroup=<new-mng> <taint-key>-
    ```
    The rollout script has already removed the taint from every
    target node that was Ready when it finished; this step is for the
    nodes that joined after the Job exited, which come up tainted
    while the MNG still declares the taint. Without it, those nodes
    keep the taint until they are replaced (recycled by ASG), which
    means the cohort toleration is still required for any new pods
    placed on them.

  - **Cohort label — currently-registered nodes**: EKS **does**
    reconcile MNG label changes onto live nodes via the
    `eks:node-manager` controller. Once Terraform applies
    `cohort_taint_value = null`, EKS strips the cohort label from all
    running nodes in the MNG automatically. No `kubectl label nodes`
    command is needed.

  - **Future scale-out / replacement nodes**: both the taint and the
    label are absent from the MNG configuration after the cleanup PR,
    so new nodes register as plain workers with no cohort marking.

## Lifecycle of `min_size` / `desired_size` / `max_size`

All three scaling fields are Terraform-set **only at MNG creation**.
The module declares

```hcl
lifecycle {
  ignore_changes = [
    scaling_config[0].min_size,
    scaling_config[0].desired_size,
    scaling_config[0].max_size,
  ]
}
```

so the rollout orchestration script can drive the full scaling triple
via the AWS EKS API (`update-nodegroup-config`) wave-by-wave without an
unrelated Atlantis apply mid-rollout reverting it. The script
maintains a `min == desired == max` invariant on both MNGs at
steady-state observation points — source shrinks `N/N/N` →
`(N-1)/(N-1)/(N-1)` per drained node; target grows symmetrically.

Consequence: after the MNG exists, Terraform never re-asserts these
fields. To resize the MNG outside the orchestration script — e.g.
after promotion to steady-state — call the AWS EKS API directly
(`aws eks update-nodegroup-config --scaling-config
minSize=N,desiredSize=N,maxSize=N ...`), or remove this `ignore_changes`
block in the cleanup PR (in the same change that records the new
steady-state size in tfvars).

## Prerequisites in the cluster

The MNG this module creates is **inert on its own**. The rollout needs
two other pieces in place; one still has to be wired up before the
first real rollout.

**Already shipped (plumbing exists; configure before kicking off a rollout):**

- **Cluster-controller evacuation placement (v1 drains only).** The
  `space-cluster-controller` Helm value
  `clusterController.drainEvacuationPlacement.cohortValue` (env var
  `SPACE_CLUSTER_CONTROLLER_DRAIN_EVACUATION_COHORT_VALUE`) decides
  the target cohort a v1 drain's evacuation `Restore` pods are pinned
  to. It has no effect while `SPACE_DRAIN_V2_ENABLED` is on in the
  cluster controller: with it on, the controller runs none of v1's drain
  writers, the restore of sandboxes a v1 drain evacuated included, and
  turning it on requires that no sandbox is still waiting for such a
  restore (see the
  [configuration reference](../../../../../../docs/configuration.md)).
  The rollout script doesn't need it. Keep it set only when a rollback
  to v1 drains is planned (see **Rollback** below). The cohort
  key is fixed at `space.pplx.net/rollout-cohort`. When the value is
  non-empty the cluster-controller renders a matching `Equal`-operator
  toleration *and* a required nodeAffinity term on each evacuation pod,
  so it can only land on the target MNG. Default is empty (no
  placement). For v1 drains, set the value to the `cohort_taint_value`
  declared on the target MNG (its `cohort_taint_key` must be the
  default); without it, v1 evacuation pods schedule against the
  incumbent pool (or stay `Pending`).
- **Drain v2 must be enabled before the script runs.** The script starts
  worker drains with `engine: v2`, `hold_seconds: 0`,
  `replace_after_terminate: false` and `require_undrained: true`.
  The incumbent MNG shrinks on termination and the request can't shorten
  someone else's drain. The script will not fall back to v1.

  **Where woken residents land.** A v2 drain restores nothing: a resident
  it evacuated stays suspended until a call wakes it (`:wake`, an ECW
  `connect`, or a call its wake policy wakes on; under the native default
  policy any other call answers `409` with a `wake` hint), and the wake
  restores it on any schedulable worker, an untainted target node or a
  source node whose drain has not started. The script removes the cohort taint from each
  target node once the node is Ready and registered with SPACE, so the
  `H` extra target nodes are not held back for evacuations: creates and
  wakes share them. A resident that restores on a source node is
  evacuated again when that node's drain runs: one more suspend, nothing
  lost. The script doesn't cordon source nodes, and that is accepted: the
  source pool's free capacity stays available to creates and wakes, and
  the v2 drain owns each node's cordon.

  **Taint key check.** At startup the script reads the taints the target
  node group declares and exits with status 2, naming them, when the
  group declares taints and none has the `--cohort-taint-key` key (default
  `space.pplx.net/rollout-cohort`). A target that declares other taints
  (a caller's `extra_taints`, or the `space` module's `workers_taints`)
  and no cohort taint is refused: declare the cohort taint on it. A
  target that declares no taint at all passes. Never pass the key of a
  taint that must stay: the script removes the taint with that key from
  every target node.

  Run it on a cluster only after all of these, in this order:

  1. Every API replica, the cluster controller and the worker images run
     a release with drain v2, and that release is the cluster's rollback
     target.
  2. No v1 drain is in flight (see below).
  3. `SPACE_DRAIN_V2_ENABLED` is on in both the API and the cluster
     controller. The
     [configuration reference](../../../../../../docs/configuration.md)
     lists what else the switch needs, including the `aws` node-drain
     terminator, without which a v2 drain never terminates its node.

  **With the switch off.** A cluster with the switch off refuses the
  script's `:drain` (`400`, `drain engine v2 is not enabled on this
  cluster`). The script stops at the first such refusal: it emits
  `evacuation_incomplete` with `drains_may_still_be_in_flight: true` and
  exits with status 2. It doesn't wait for drains it already started; the
  cluster controller still drains or cancels those. Check them before
  running it again. Each tick removes the cohort taint before any `:drain`
  is sent, so by then the script has removed it from every Ready target
  node the admin API lists (a dry run removes none); re-apply it as under
  **Rollback** before running the previous image.

  **In-flight v1 drains.** The script neither starts nor finishes a v1
  drain. It never drains or terminates a source node under one, and that
  node still counts against `--max-concurrent-node-drains`, so the
  rollout can't complete while it stays. Finish or undrain every v1
  drain before switching, with the previous script image while the switch
  is still off or by hand, and don't point this image at a cluster with a
  v1 drain in flight. Once the switch is on, the API refuses every v1 `:drain`.
  Pointed at such a cluster anyway, the script still removes the cohort
  taint from each Ready target node the admin API lists on every tick (a
  dry run removes none), so that drain's evacuation pods land among
  creates and wakes; re-apply the taint as under **Rollback** before
  finishing the drain with the previous image.

  **Restarts.** A restarted Job, or a rerun of the script, picks up drains
  from the nodes' recorded state: a node already draining, drained or
  terminating counts against the drain limit and isn't drained again, and
  a drained node with no recorded refusal is sent `:terminate`. When the
  controller refuses a termination (`terminate refused:`, with the node
  back in `drained`), the script sends `:terminate` again once, and only
  if this same process sent the refused one for the same instance and
  drain. A refusal recorded before the restart is reported
  (`terminate_controller_blocked`) but not retried: resolve what it
  names, then send `:terminate` yourself or undrain the node.

  **Rollback.** Stop the Job first, so it starts no more drains; stopping
  it cancels nothing the controller is already doing. Then, on a control
  plane that still runs drain v2, let each recorded v2 drain finish (the
  node is terminated and its row is gone), or undrain it and let its
  cancel finish. Only then turn the switch off or run the previous image:
  that image's v1 drains are refused while the switch is on, and a v1
  drain must not run beside a v2 one. See
  [A v2 node drain that waits](../../../../../../docs/troubleshooting.md#a-v2-node-drain-that-waits)
  for drains that don't finish.

  To continue with the previous script image and v1 drains, also keep
  `clusterController.drainEvacuationPlacement.cohortValue` set to the
  target's cohort, and re-apply the cohort taint to every target node
  before starting the previous image. That image assumes `H` target
  nodes stay tainted for its evacuations: its startup check refuses only
  when untainted target nodes outnumber the source nodes already
  terminated, so without the taint it may refuse or may start with less
  fenced capacity than it assumes. With the taint back, its budget
  removes it again, one target node per source node terminated, keeping
  `H` tainted. `NoSchedule` evicts nothing already running on a node.

  ```
  kubectl taint nodes -l eks.amazonaws.com/nodegroup=<target-mng> \
    <taint-key>=<cohort-value>:NoSchedule --overwrite
  ```

**Still pending — wire up before the first real rollout:**

- **Node-local DaemonSets tolerate the cohort taint.** The SPACE node
  service DaemonSets — `space-node-api`, `space-node-ctl`,
  `space-node-manager`, `space-runtime-manager`, `space-sandbox-manager`,
  `space-template-manager`, `space-volume-manager` — and any other
  DaemonSet expected to run on every worker must carry the matching
  toleration in their Helm values. The API's node inventory sync
  registers a node from its Kubernetes labels, without those DaemonSets,
  so the script removes the taint from it and the wave gate counts it
  either way. A DaemonSet without the toleration starts on a target node
  only after the script has removed that node's taint, and not at all on
  a node that joins after the Job exits, until the cleanup step removes
  the taint. The toleration shape is the same
  `Exists`-operator on `space.pplx.net/rollout-cohort`.

## Rollout flow at a glance

A two-MNG rollout proceeds in three phases. Each worker group uses a unique,
monotonically increasing `workers-N` index.

1. **Add new MNG (this module).** A Terraform PR introduces a module
   instance using the next unallocated `workers-M` index above every rollout
   and permanent capacity group, with the new cohort's configuration
   delta. The convention is `min_size = 0, desired_size = H, max_size
   = H` so EKS provisions the headroom nodes at apply time and the
   rollout can begin draining as soon as those nodes are `Ready`. In
   the `space` module, later launch-template rollouts are entries in
   `workers_rollout_cohorts`, not new module blocks. Those entries share
   the steady-state pool's instance types, capacity type and subnets.
2. **Drive the rollout.** The operator runs the rollout script. It
   ratchets the new MNG's `desired_size` up wave-by-wave, removes the
   cohort taint from each new node once it is Ready and registered with
   SPACE, calls the admin `:drain` endpoint on eligible incumbent
   workers, and waits for durability and then the controller's AWS
   termination. The target ratchets
   on the observed source capacity decrement, not on the `:terminate` HTTP
   response. Watch `drain_refused` and `terminate_controller_blocked`;
   `evacuation_incomplete` means the rollout did not finish, including when
   no source capacity decrement is observed for `--no-progress-timeout`
   seconds (default: 7200). Don't run cleanup on that result.
3. **Cleanup PR.** Once `workers-N` (the incumbent) has reached zero
   nodes, a follow-up Terraform PR
   - holds `workers-N` in Terraform at `desired_size = 0` as the
     rollback artifact (kept across the next rollout cycle),
   - deletes the explicitly recorded older *rollout* rollback artifact — never
     a permanent capacity group selected by index arithmetic — to return the
     rollout lineage to two-MNG steady state (skip on the first rollout from
     `workers-cgnat`; when that artifact is the `space` module's
     `workers-1`, set `workers_1_retired = true` once it runs no nodes,
     which removes the MNG and keeps the shared worker launch template,
     node role and service-account role the other worker MNGs use),
   - sets `cohort_taint_value = null` on this module instance so both
     the `dynamic "taint"` block and the cohort key in the `labels`
     merge drop out of the EKS node group configuration — later
     scale-out / replacement nodes register untainted and unlabeled,
   - and unconditionally runs `kubectl taint nodes -l eks.amazonaws.com/nodegroup=workers-M <taint-key>-`
     out-of-band to clear the taint from any nodes that registered
     before the Terraform apply. The cohort **label** does not need a
     matching `kubectl label` command — EKS reconciles label removals
     onto live nodes automatically via the `eks:node-manager`
     controller once the MNG configuration is updated.

   EKS does not replace nodes for a taint or label change in practice;
   verify on a non-production cluster before applying in production.

## Which configuration dimensions can drive a rollout

Any change to one or more of the following triggers a rollout. The
module inputs map one-to-one:

| Dimension                | Module input(s)                                  | Notes                                                                   |
|--------------------------|--------------------------------------------------|-------------------------------------------------------------------------|
| Launch template / AMI    | `launch_template_id`, `launch_template_version`  | The most common dimension; AMI / kernel / user-data bumps live here.    |
| Instance shape           | `instance_types`                                 | E.g. `m5.metal` → `r6id.metal` for higher ENI / pod density.            |
| EKS Kubernetes version   | `launch_template_id`, `launch_template_version`  | Carried by the AMI — see below.                                         |
| Capacity type            | `capacity_type`                                  | `ON_DEMAND` ↔ `SPOT`.                                                   |
| AZ topology              | `subnet_ids`                                     | Rebalance the pool across a different AZ subset.                        |

A K8s-version rollout has no input of its own: the kubelet minor comes
from the custom AMI, and AWS rejects an `UpdateNodegroupVersion` that
carries both a version and a custom-AMI launch template. So it is a
launch-template rollout like any other AMI change.

The space module's `worker_capacity_groups` entries are not rollout
MNGs: Terraform owns their launch template version. An entry with
`launch_template_version = null` tracks the shared worker template's
latest version, so a template change updates it in place. Pin every
populated entry to the version it runs, so a template change only
publishes a new version that empty entries adopt. Moving a populated
entry's pin is an EKS managed node group update, not a sandbox-aware
rollout; the comment at the top of
[`../space/worker_capacity.tf`](../space/worker_capacity.tf) describes
its effect. To move a populated entry to a new version without that
update, empty it first, then clear its pin (`null`, so the empty entry
tracks the latest version like any other empty entry) before it scales
out again. Two ways to empty it:

- The flow above, with a `workers_rollout_cohorts` target as the new
  MNG. A target takes workers-1's instance types and subnets, not the
  entry's own `instance_types`, `subnet_pool` or `availability_zone`, so
  for an entry whose settings differ from workers-1's, this moves its
  sandboxes onto a different instance shape or placement. Capacity type
  is the same either way: every entry uses `workers_capacity_type`.
- Drain the entry to zero in place. This keeps its own settings, and is
  the only path that does: no rollout target takes them.

The cohort taint value (`cohort_taint_value`) **must** be the new
MNG's running-number index as a string (`"1"`, `"2"`, …) to match the
`workers-N` naming convention.
It does not encode which dimension changed — that lives in the PR
description.

## Usage

Worker MNGs follow the `workers-N` naming convention (monotonic
integer index). The first rollout produces `workers-1`; subsequent
rollouts produce `workers-2`, `workers-3`, etc. Never reuse an index already
assigned to a rollout or permanent capacity group.

```hcl
module "workers_1" {
  source = "../rollout-mng"

  cluster_name    = module.eks.node_group_cluster_name
  node_group_name = "workers-1"
  node_role_arn   = aws_iam_role.workers_pool[0].arn   # count-gated on workers_<N>_headroom_count

  subnet_ids     = local.secondary_private_subnet_ids
  instance_types = var.workers_instance_types
  capacity_type  = var.workers_capacity_type

  # 0/H/H so EKS provisions the headroom nodes at Terraform apply
  # time and the rollout can begin draining as soon as those nodes
  # are `Ready`. `H` is the operator's chosen --headroom-count.
  desired_size = var.workers_next_headroom_count   # H
  min_size     = 0
  max_size     = var.workers_next_headroom_count   # H

  labels = {
    "space.pplx.net/node-pool"   = "workers"
    "space.pplx.net/subnet-tier" = "secondary"
    "workload"                   = "workers"
  }

  launch_template_id      = aws_launch_template.workers_1.id
  launch_template_version = aws_launch_template.workers_1.latest_version

  cohort_taint_value = "1"   # matches the new MNG's index

  tags = local.common_tags
}
```

## Rehearse on Kind

A local Kind stack can run `scripts/space-rollout-mng.py` end to end against
its real admin API, its real Kubernetes Nodes and its real cluster-controller,
with the Kind-only fake EC2 endpoint (`infra/space/kind/fake-ec2`) standing in
for EKS, Auto Scaling and EC2. Use it to rehearse a change to the script, or
to the drain path it drives, before the attended rollout on a real cluster. It
is not a substitute for that rollout.

What it can show:

- the script's EKS, Auto Scaling and EC2 calls and how it reads their answers;
- its admin API calls and how it reads the real refusals;
- the cohort-taint check at start-up and the per-node untaint against a real
  Node;
- one source worker drained by drain v2 and terminated through the `aws`
  node-drain terminator, lowering the source group's desired size;
- where a sandbox woken mid-rollout restores.

What it cannot show: the stock stack has two sandbox workers, so the rehearsal
is one source worker and one target worker. Raising a node group's desired size
never adds a Node, so the script never reaches `evacuation_complete`: it needs
`N + H >= 2` Ready target nodes, and there is one. A run that works ends at
`waiting_final_target_active` with `target_ready` 1 of `needed` 2. Waves across
several nodes, AZ spreading, real scaling and termination timing, IAM and API
limits are not represented.

### Prepare the stack

Use a stack of your own (`scripts/up.sh`); tearing it down afterwards is the
simplest cleanup. Below, `$CTX` is its kubectl context, and every `kubectl`
works in the `space` namespace.

1. Check that drain v2 is on (`SPACE_DRAIN_V2_ENABLED=true`, the Kind default)
   on space-api, space-admin-api and the cluster-controller, and set
   `SPACE_NODE_DRAIN_TERMINATOR_KIND=aws` on the cluster-controller, so a
   terminate goes through Auto Scaling.
2. Pick two sandbox workers: `A` (source) and `B` (target). Give each a fake
   AWS providerID, `aws:///us-east-1a/i-<17 lowercase hex>`, so its instance
   has an ID: save the Node's labels, replace `--provider-id=` in
   `/var/lib/kubelet/kubeadm-flags.env` inside the worker's container, delete
   the Node, restart the kubelet (`systemctl restart kubelet`), wait for the
   Node to register again and put the saved labels back. Check that the
   Node's `spec.providerID` is the fake one before going on.
3. Label `A` `eks.amazonaws.com/nodegroup=rehearsal-src` and `B`
   `eks.amazonaws.com/nodegroup=rehearsal-tgt`. Taint and label `B` as the
   module declares a rollout target:
   `space.pplx.net/rollout-cohort=c1:NoSchedule` and
   `space.pplx.net/rollout-cohort=c1`.
4. Declare the node groups to the fake. A group's instances are the Nodes
   carrying its label, plus its members. Declare `A`'s instance as a member of
   the source group: only a member's terminate moves it through Auto Scaling's
   lifecycle and lowers the group's desired size. `<A-instance>` is the
   instance ID from step 2:

   ```sh
   kubectl --context "$CTX" -n space exec -i deployment/space-kind-fake-ec2 -- \
     space-kind-fake-ec2 groups set <<'JSON'
   {"cluster": "rehearsal",
    "groups": [
      {"name": "rehearsal-src", "asg": "rehearsal-src-asg",
       "scaling": {"minSize": 1, "desiredSize": 1, "maxSize": 1},
       "members": [{"instance_id": "<A-instance>", "lifecycle": "InService"}]},
      {"name": "rehearsal-tgt", "asg": "rehearsal-tgt-asg",
       "scaling": {"minSize": 1, "desiredSize": 1, "maxSize": 1},
       "taints": [{"key": "space.pplx.net/rollout-cohort", "value": "c1",
                   "effect": "NO_SCHEDULE"}]}]}
   JSON
   ```

   `groups show` prints the model back. Once the model is set, the fake
   answers the script's node group calls from it and from the labelled Nodes;
   reset, it refuses them again.

### Run the script against the fake

The fake's certificate names `fake-ec2`, issued by the stack's internal RPC
CA. Reach it with a port-forward, and make `fake-ec2` resolve to loopback for
the script's process only:

```sh
kubectl --context "$CTX" -n space port-forward svc/fake-ec2 8443:8443 &
kubectl --context "$CTX" -n space get secret space-internal-rpc-ca \
  -o jsonpath='{.data.ca\.crt}' | base64 -d > rehearsal-ca.crt
```

Run the script in a container with host networking and
`--add-host fake-ec2:127.0.0.1`, with `kubectl` and a kubeconfig holding
`$CTX` mounted read-only (the script untaints `B` through it), no AWS
configuration mounted, and only this environment for AWS:

```sh
AWS_ENDPOINT_URL_EKS=https://fake-ec2:8443
AWS_ENDPOINT_URL_AUTO_SCALING=https://fake-ec2:8443
AWS_ENDPOINT_URL_EC2=https://fake-ec2:8443
AWS_CA_BUNDLE=/rehearsal/rehearsal-ca.crt
AWS_CONFIG_FILE=/dev/null
AWS_SHARED_CREDENTIALS_FILE=/dev/null
AWS_ACCESS_KEY_ID=fixture
AWS_SECRET_ACCESS_KEY=fixture
AWS_REGION=us-east-1
```

Before starting it, check that all three `AWS_ENDPOINT_URL_*` are set and name
`fake-ec2`. An unset one sends that service's calls to AWS with whatever
credentials the process can find, which is why the configuration and
credential files are `/dev/null`.

The stack serves the admin API on `localhost:8080`. With the seeded admin's
token in `SPACE_API_TOKEN` (a session from `/auth/v1/sessions`, as
`infra/space/kind/README.md` shows):

```sh
uv run scripts/space-rollout-mng.py \
  --eks-cluster-name rehearsal --source-mng rehearsal-src --target-mng rehearsal-tgt \
  --cohort c1 --max-concurrent-node-drains 1 --headroom-count 1 \
  --initial-source-desired-size 1 --rollout-kind other \
  --space-api http://127.0.0.1:8080 --aws-region us-east-1 \
  --k8s-context "$CTX" --poll-interval 5 \
  --stuck-threshold 900 --no-progress-timeout 900
```

### What to expect

- In the first tick, `target_node_untainted` for `B`, before `drain_started`
  for `A`.
- `drained`, then `terminate_started`, and one Auto Scaling terminate for `A`'s
  instance with `ShouldDecrementDesiredCapacity=true`; `space-kind-fake-ec2
  requests` lists the script's calls to the fake.
- The source group's desired size reaches 0, and the target's is ratcheted to
  2.
- `waiting_final_target_active` with `target_ready` 1 and `needed` 2 on every
  tick after that. Stop the script with Ctrl-C (exit 130), or let
  `--no-progress-timeout` end it.

The terminate moves `A`'s member to `Terminating:Wait` and lowers the source
group's desired size, but the fake doesn't stop the worker: `A`'s instance
keeps running until you play EC2. Once `requests` lists the accepted terminate,
mark the instance terminated, as EC2 would once the worker is gone:

```sh
kubectl --context "$CTX" -n space exec deployment/space-kind-fake-ec2 -- \
  space-kind-fake-ec2 terminate <A-instance>
```

The source group then lists no instance, and the controller sees the instance
terminated. `A`'s Node stays registered; the rehearsal doesn't delete it.

To rehearse a refusal instead:

- with `SPACE_DRAIN_V2_ENABLED=false` on space-api and space-admin-api, the
  script exits 2 at the first `:drain` with `evacuation_incomplete`;
- with the target group declaring a taint whose key isn't the cohort key, the
  script exits 2 before it scales, drains or untaints anything.

A sandbox suspended by `A`'s drain and woken mid-rollout should restore on
`B`, untainted by then, with no `FailedScheduling` event.

### Clean up

Tear the stack down. Undoing the steps above doesn't return the stack to
its old state: after a rehearsal that terminated `A`, its admin row stays
`terminating`, holding the fake instance, and the drain won't delete it once
the terminator is no longer `aws`.

## Atlantis / multi-platform lock files

This module ships no lock file of its own — Terraform lock files live
with root stacks, not with shared modules. The first root stack to
consume this module is responsible for ensuring its
`.terraform.lock.hcl` includes `h1:` checksums for `linux_amd64`
(Atlantis), `linux_arm64`, `darwin_amd64`, and `darwin_arm64`. From
the caller directory, run

```bash
terraform providers lock \
  -platform=linux_amd64 -platform=linux_arm64 \
  -platform=darwin_amd64 -platform=darwin_arm64
```

and commit the regenerated lock file.

## Inputs

See `variables.tf`.

## Outputs

| Name              | Description                                                                                                  |
|-------------------|--------------------------------------------------------------------------------------------------------------|
| `node_group_name` | Name of the new MNG. Pass to the rollout script's `--target-mng` flag.                                       |
| `node_group_arn`  | ARN of the new MNG.                                                                                          |
| `cohort_taint`    | Object `{ key, value }` describing the declared cohort taint (also surfaced as a matching node label with the same key+value), or `null` once both have been cleared. Pass the key to the rollout script's `--cohort-taint-key` when it isn't the default. For v1 drains only, the cluster-controller's `drainEvacuationPlacement.cohortValue` Helm value must match this value, and the key must be `space.pplx.net/rollout-cohort`; while `SPACE_DRAIN_V2_ENABLED` is on in the cluster controller, that value has no effect (the controller runs none of v1's drain writers). |
