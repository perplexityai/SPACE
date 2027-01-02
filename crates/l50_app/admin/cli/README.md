# `space-admin-cli` — SPACE operator CLI

Thin wrapper over the SPACE control-plane admin surface at `/admin/api/v1/...`.
Subcommands let an operator inspect nodes, drive node-drain transitions, manage
warm pools, and build system templates without hand-crafting `curl` calls.

```text
space-admin-cli login [--print-token] [--api-url URL] [--auth-url URL] [--email EMAIL] [--password-stdin]
space-admin-cli template build seed [--publish-tag latest] [--async]
space-admin-cli template build code-runtime [--base seed@sha256:...] [--publish-tag latest]
space-admin-cli template status <seed|code-runtime> <job-id>
space-admin-cli drain-node     <node> [--forced | --engine v2 --hold-seconds N]
                               [--no-replace-after-terminate]
                                               POST /admin/api/v1/nodes/{node}:drain
space-admin-cli terminate-node <node>          POST /admin/api/v1/nodes/{node}:terminate
space-admin-cli undrain-node   <node>          POST /admin/api/v1/nodes/{node}:undrain
space-admin-cli list-nodes [--drain-phase X] [--role X] [--include-deleted] [--json]
space-admin-cli get-node       <node> [--json]
space-admin-cli warm-pool list [--json]
space-admin-cli warm-pool get <id|template-reference> [--json]
space-admin-cli warm-pool create --template NAME --vcpu N --memory-mib N \
  --target-ready-slots N --refill-per-tick N --max-warming-slots N \
  [--content-hash HASH] [--template-release-id UUID] \
  [--disk-mib N | --reset-disk-to-template-default] [--namespace NS] [--encryptable] [--disabled] [--json]
space-admin-cli warm-pool add ...             # alias for warm-pool create
space-admin-cli warm-pool update --template NAME@sha256:... --vcpu N ...
space-admin-cli warm-pool disable <uuid> [--json]
                                               DELETE /admin/api/v1/warm-pools/{pool_id}
space-admin-cli warm-pool retire  <uuid> [--json]
                                               POST /admin/api/v1/warm-pools/{pool_id}:retire
space-admin-cli runtime env list [--json]
space-admin-cli runtime env default <environment> --reason TEXT [--strand] [--if-generation N] [--json]
space-admin-cli runtime env state <environment> <allowed|deprecated|blocked> --reason TEXT [--strand] [--if-generation N] [--json]
space-admin-cli runtime env nodes [--after NODE_ID | --all] [--json]
space-admin-cli runtime env population [--json]
space-admin-cli runtime restore-upgrade status [--json]
space-admin-cli runtime restore-upgrade enable --reason TEXT --if-generation N [--json]
space-admin-cli runtime restore-upgrade pause --reason TEXT [--if-generation N] [--json]
space-admin-cli runtime campaign start --kind <templates|sandboxes|sandbox_memory_drops> --from <environment> --to <environment> \
  --wave-size N --failure-budget N --reason TEXT [--canary-size 0|1] [--per-node N] [--include-running] [--json]
space-admin-cli runtime campaign pause <campaign> --reason TEXT [--if-generation N] [--json]
space-admin-cli runtime campaign resume <campaign> --reason TEXT [--retry-failed] [--if-generation N] [--json]
space-admin-cli runtime campaign abort <campaign> --reason TEXT [--if-generation N] [--json]
space-admin-cli runtime campaign show <campaign> [--json]
space-admin-cli runtime campaign list [--unfinished] [--json]
space-admin-cli runtime upgrade state [--capture [--target <environment>] [--dry-run] | --reset [--dry-run]] [--state-file FILE] [--json]
space-admin-cli runtime upgrade preflight --from <environment> --to <environment> [--report-only] [--json]
space-admin-cli runtime upgrade guards <snapshot|protect|fence-release|restore-pools|cleanup> [RELEASE_ID...] [--state-file FILE] [--dry-run] [--json]
space-admin-cli runtime upgrade guards tag <RELEASE_ID> --tag TAG [--expected-current UUID] [--dry-run] [--json]
space-admin-cli runtime upgrade block --environment <environment> [--environment <environment> ...] [--target <environment>] \
  --reason TEXT [--strand] [--wait-timeout DURATION] [--poll-interval DURATION] [--cordon-lagging] \
  [--require-legacy-unbound-refused] [--state-file FILE] [--report-only] [--dry-run] [--json]
space-admin-cli runtime upgrade watch-population --environment <environment> [--environment <environment> ...] \
  [--until no-active|zero-runnable] [--include-unattributed] [--poll-interval DURATION] [--timeout DURATION] \
  [--report-only] [--dry-run] [--json]
space-admin-cli firewall rules show [--json]
space-admin-cli firewall rules revision <revision> [--out FILE | --json]
space-admin-cli firewall rollout push --file FILE --expected-default <revision|none> --reason TEXT [--json]
space-admin-cli firewall rollout pause|resume|promote|abort <rollout> --if-generation N --reason TEXT [--json]
space-admin-cli firewall rollout rollback [--to <revision>] --expected-default <revision|none> --reason TEXT [--json]
space-admin-cli firewall rollout show <rollout> [--json]
space-admin-cli firewall rollout list [--unfinished] [--json]
space-admin-cli firewall rollout items <rollout> [--phase pending|in_flight|done|failed] [--json]
```

`<node>` accepts a full UUID or a unique short prefix (≥4 chars). Prefix
resolution is client-side via `GET /admin/api/v1/nodes` and surfaces every match
when the prefix is ambiguous. Explicit `--engine v2` drains are an exception:
they require a single full node UUID and reject prefixes, node names, and IP
addresses without querying `/admin/api/v1/nodes`.

For setting up warm pools and checking that creates use them, see
[Warm pools](../../../../docs/warm-pools.md).

`runtime env` reads and sets the cluster's execution environment policy, and
`<environment>` is a full environment reference (`sha256:` or `blake3:`). Every write needs `--reason`,
which is recorded with you on the policy. A write that stops an environment, a
block or the cluster's first default, is refused with the counts while work that
can still run is bound to an environment it stops (sandboxes, and template
releases a tag points to or an enabled pool config pins), or while any such
sandbox's or in-use release's environment can't be told (no binding, an
unreadable one, or no record), until you pass `--strand`. Blocking an environment that already doesn't
execute normally needs no `--strand`, unless another policy write lands first. The first default stops every environment with no
state, so mark the ones to keep `allowed` before setting it. `--if-generation`
takes the generation `runtime env list` showed and refuses the write if the
policy has changed since, so a write from a stale read can't undo someone
else's, such as re-allowing an environment another operator just blocked. See "Cluster desired policy" in
[Execution environments](../../../../docs/execution-environments.md).

`runtime restore-upgrade` reads and sets the cluster-wide switch for whether a
suspended sandbox may restore onto a newer environment, through
`/admin/api/v1/runtime-environments/restore-upgrade`. Nothing on the restore
path reads it yet, so enabling it changes no restore. `enable` requires
`--if-generation` from `status`; `pause` accepts it but doesn't need it, so an
urgent pause works without a fresh read. Every accepted write, a repeated pause
included, raises the policy generation. See "Cluster desired policy" in
[Execution environments](../../../../docs/execution-environments.md).

`runtime campaign` starts and steers runtime upgrade campaigns through
`/admin/api/v1/runtime-upgrade-campaigns`. A campaign moves one kind of subject,
template releases or sandboxes, from the `--from` environment to the `--to`
environment. `--wave-size` caps the items in flight across the cluster and
`--per-node` caps them on any one node for `sandboxes` (default 1, at most the wave size; `templates` and `sandbox_memory_drops` ignore it). `--include-running` asks a
`sandboxes` campaign to take running and paused sandboxes too; the sandbox driver
gives it its meaning, and every other kind refuses it. A campaign starts in
`canary`: it upgrades one subject at a time until one is done, then waits until
you resume it. A canary whose items all fail or are skipped, under the failure
budget, doesn't wait: it completes once its plan moves and a pass begins and
ends with nothing pending or in flight and leases nothing. `--canary-size 0` starts the campaign
`rolling` instead (only 0 and 1 are accepted). When its failed items reach
`--failure-budget`, it pauses itself. An invalid `start` is refused with 400;
a valid one is refused with 409 while no driver moves the kind yet or a
conflicting campaign exists.

Every write needs `--reason`, and the audit log records it. A start's is also
recorded with you on the campaign.
`pause` stops a `canary` or `rolling` campaign from leasing anything new;
items already in flight finish under their leases. `resume` continues a paused
campaign, or moves a canary whose item is done on to `rolling`. A resume goes
to `rolling` once any item is done; with no done item it goes back to `canary`,
whichever phase the campaign started in, so it upgrades one subject and waits
again. A campaign at its failure budget isn't resumed as it is, since it would
pause again on the next tick: `--retry-failed` returns its failed items to
pending, with their attempts reset, so the budget counts only new failures.
`abort` ends a `canary`, `rolling` or `paused` campaign for good. Nothing
already upgraded is undone. Items in flight stop at their next lease renewal
and go back to pending when their leases lapse; until then no other campaign
upgrades those subjects. An upgrade that finishes before that renewal still
records its outcome. A new campaign for the same source can start at once.
`--if-generation` takes the generation `runtime campaign show` printed and
refuses the change with 412 if the campaign has moved since. A change the
campaign's phase doesn't allow is refused with 409, and that check comes
first: pausing a campaign that has since paused itself answers 409, not 412.

`show` prints a campaign's settings, phase, generation and item counts
(pending, in flight, done, failed, skipped). For a sandbox campaign it also
prints how many pending items are stranded: ones the campaign can't move
because the catalog certifies no upgrade edge from the source environment to
the target. A finished campaign moves nothing more and shows 0. `list` follows every page in creation order; `--unfinished` keeps
only `canary`, `rolling` and `paused` campaigns, and `--json` prints every
page's campaigns in one `campaigns` array.

`runtime upgrade` verifies Admin API readiness before a runtime transition and
manages the local `0600` per-cluster rollback state file (Unix only). `state`
queries `/admin/api/v1/cluster` and resolves the rollback state file at
`$XDG_STATE_HOME/space-admin-cli/runtime-upgrade/<cluster-id>.json` (falling
back to `$HOME/.local/state/...`, or `--state-file FILE`). `state` refuses
symlinked state files or parent directories (allowing only `uid 0` system
ancestor symlinks such as `/var -> /private/var`), untrusted parent directories,
files owned by another UID or cluster (including across reused localhost port
forwards), hardlinked files, and files whose permissions aren't `0600`;
mutating `--capture` and `--reset` runs also refuse symlinked or foreign
`<state-file>.lock` entries and serialize via a non-blocking `flock` on
`<state-file>.lock`. `--capture` atomically snapshots the cluster's baseline
runtime environment policy once (re-confirming cluster identity after the policy
read) and optionally binds `--target <environment>` (refusing a different target
until `--reset`); `--dry-run` previews `--capture` or `--reset` without touching
disk. `preflight --from <environment> --to <environment>` is read-only over
`/admin/api/v1/cluster`, `/runtime-environments`, every page of
`/runtime-environments/nodes`, `/nodes?include_occupancy=false`, and
`/runtime-environments/population`: it verifies cluster identity before and
after the read sweep, checks policy generation consistency, default and
source/target states, worker presence, runtime-node reachability, heartbeat and
independent `policy_received_at` freshness, inventory consistency across
`/nodes` and `/runtime-environments/nodes`, applied-generation conformance
(`cluster`-role nodes don't collect execution inventory and are ignored),
per-node allowlists where cluster policy hasn't narrowed them out, and
unknown-environment population bindings. It exits 1 when any gate fails unless
`--report-only` is passed, and still prints the full report or `--json` payload
on stdout. Deployment-side configuration outside those Admin API endpoints isn't
checked here.

`runtime upgrade` also provides 0-day containment subcommands:

- `block` sets `--environment` entries to `blocked` (`If-Match` on generation), guards default/`--target`/saved target, requires `--strand` on at-risk work or unfinished `templates` campaigns (preflight snapshot; the server also refuses with HTTP 409 an unfinished `templates` campaign whose source is this environment inside its block transaction unless `--strand` is set or the environment already stops no new work; campaigns targeting this environment are not checked), captures `baseline_policy`, polls node convergence up to `--wait-timeout` (`30s`) plus one bounded final check (`min(--wait-timeout, 5s)`) when the deadline falls between scans (if a regular scan is still in flight at the deadline, it returns the last scan as stale or fails if none exists without starting a final check), nudges reconcile + refresh once, and optionally cordons lagging Kubernetes nodes (`--cordon-lagging`). Placement doesn't auto-exclude lagging nodes, no endpoint revokes `legacy_unbound_allowed`, builders can't be fenced via `:cordon`/`:drain`, and Direct substrates return `501`.
- `watch-population` polls `/admin/api/v1/runtime-environments/population` up to `--timeout` (`10m`) plus one bounded final check (`min(--timeout, 5s)`) when the deadline falls between scans (if a regular scan is still in flight at the deadline, it returns the last report or fails if none exists without starting a final check) until watched environments satisfy `--until no-active` or `--until zero-runnable` (optionally with `--include-unattributed` or `--dry-run`). Each watched environment must appear in the initial snapshot; an admitted environment without a policy row that disappears on a later poll after its last binding is removed is evaluated as zero bound population.

`firewall` reads the cluster's firewall rules and runs their rollouts through
`/admin/api/v1/firewall-rules` and `/admin/api/v1/firewall-rollouts`. `rules
show` prints the adopted revision, the default a push is reviewed against, and
`rules revision <revision> --out FILE` writes a stored revision's document to a
file that `rollout push --file` takes as it is; it refuses a file that already
exists, which may be an edited candidate. So editing the default means fetching
it, editing the file and pushing it. `push` sends the file as written, and the
server judges it; the CLI only refuses a file it can't read or that isn't one
JSON value. `--expected-default` takes the revision `rules show` printed, or
`none` when nothing is adopted, and the push is refused with 409 and the
current default if that has changed since. It is also refused with 409 while
another rollout is unfinished or while the server doesn't enable rollouts. A
push answers with the rollout, its generation, the new revision and the change
against the default by rule ID. A rollout starts with a canary on one node.
Once `rollout show` says promotion is ready, `promote` moves it on to rolling.
`rollout items` shows `node_offline` as a pending item's blocker while its node
is offline: the controller doesn't lease it, so it holds the rollout open until
the node returns or is removed, or the rollout is aborted, or, if it was never
issued and the controller's `SPACE_FIREWALL_RULES_CONTROLLER_OFFLINE_SKIP_AFTER_SECS`
is set, completion skips it once its node has been offline that long. It shows
`node_removed` while its node is removed (its registration deleted, or its
instance fenced for termination by a v2 drain): the controller never leases it,
and completion skips it, issued or not, except an issued canary, which keeps
the rollout in canary until its node is no longer removed and its check proves
it, or the rollout is aborted. A node a drain hasn't fenced (draining, drained,
or terminating under v1 or before a v2 drain's fence) can still return to
service, so it's issued and checked and holds the rollout until it proves, but
never made a new canary; in canary its unissued item shows no blocker, so a
canary that isn't chosen while every online target has a drain phase says
nothing about why. Only the v2 drain's `aws` terminator fences: under a v1
drain or the `kube-delete` or `noop` terminator, a drained or terminating
node's item holds the rollout until it proves, its registration is deleted, or
the rollout is aborted. Only pending items show a blocker: a failed one, even
once its node is removed, shows none and holds the rollout until it's aborted.

`pause`, `resume`, `promote` and `abort` need `--reason`, which the audit log
records, and `--if-generation` with the generation `rollout show` printed. A
change the phase doesn't allow is refused with 409. A stale generation is
refused with 412 and the rollout's phase and generation. A resume goes back to
canary unless more than one item has been issued, so a rollout paused right
after its promotion needs promoting again, and `resume` says so. `abort` ends a
rollout for good. Depending on the server version and whether a default is
adopted, nodes may still be assigned its revision:
`rollout items <rollout> --json` shows each node's `current_assignment`. Only
a rollback proves the fleet enforces a former default.

`rollback` rolls a former default, a revision a completed rollout adopted, out
again as an ordinary rollout: a canary, promotion and rolling, and completion
adopts it. `--to` names the revision; without it the server picks the default
from before the latest rollout, which after an aborted push is the adopted
default, and after a completed rollout is the default it replaced. It takes
`--expected-default` and `--reason` as `push` does and answers the same way. It
never aborts an unfinished rollout, so abort that first. A revision that
doesn't exist is refused with 404, and one that was never adopted, or no former
default at all, with 409. Leave out `--to` only interactively, reading the
revision the answer prints.

`rollout show` prints the phase and generation, the rollout's targets (the
nodes frozen at its start) with their item counts, whether its revision is the
adopted default, and whether promotion is ready. Once the rollout is completed,
it also prints how many targets its completion skipped: pending ones whose
node was removed, none of which proved the rollout's revision, an unissued one
keeping whatever it last accepted (`unknown` from a server that doesn't report
them).
`list` follows every page, newest first, and `--unfinished` keeps only canary,
rolling and paused rollouts. `items` follows every page in node order, and
`--phase` keeps one item phase. With `--json`, both print every page's entries
in one array. Writes are never retried. If one fails in transport, it may still
have landed, so check before retrying: a phase change with
`firewall rollout show <id>`, and a push or rollback with
`firewall rollout list` without `--unfinished`, since an aborted rollout is
finished. Retry a rollback only with `--to`: without it, the target can change.

## Install

```bash
cargo install --path crates/l50_app/admin/cli --locked
```

Installs `~/.cargo/bin/space-admin-cli`. Re-run after any source change to pick it up.

## Connect to the API

Set `SPACE_API_URL` to the API origin, without `/admin/api/v1`:

```bash
export SPACE_API_URL=https://api.example.com
```

The endpoint must serve `/admin/api/v1`. If session authentication lives on a
separate endpoint, pass its origin with `space-admin-cli login --auth-url URL`. Endpoint
names, ports, and credentials come from your deployment.

### Kubernetes access via `kubectl port-forward`

If the admin endpoint is only reachable inside Kubernetes, an authorized
operator must first forward the admin service. In one terminal, keep this running
with your deployment's values:

```bash
CTX=your-cluster-context
NAMESPACE=your-namespace
ADMIN_SERVICE=your-admin-service
ADMIN_PORT=your-admin-service-port
kubectl port-forward --context "$CTX" -n "$NAMESPACE" \
  --address 127.0.0.1 "svc/$ADMIN_SERVICE" "8081:$ADMIN_PORT"
```

In a second terminal, set `export SPACE_API_URL=http://127.0.0.1:8081`, then
[log in](#logging-in). Kubernetes access only establishes connectivity; it does
not replace SPACE authentication. A directly reachable admin endpoint needs no
port forward.

### Local Kind (`space-local`)

The [local setup](../../../../docs/installation.md) starts the API port forward;
Tilt also forwards it automatically. Set
`export SPACE_API_URL=http://127.0.0.1:8080` and log in below using the local-only
fixture account `root@local` / `password`. That account is an
`organization_admin` in the local cluster's managing organization.

## Auth model

Every admin request carries a bearer token from `SPACE_API_TOKEN`. This is a
SPACE session token from `POST /auth/v1/sessions`, not a Kubernetes token or an
E2B API key. Every admin operation requires an `organization_admin` of the
cluster's managing organization; admins of other organizations are refused.
Session tokens are valid for 7 days; log in again when they expire.
The CLI does not provision accounts or refresh expired sessions automatically.

### Logging in

Use an administrator account provisioned for your deployment:

```bash
export SPACE_API_URL=https://api.example.com
SPACE_API_TOKEN="$(space-admin-cli login --print-token)" && export SPACE_API_TOKEN
space-admin-cli template build seed
```

`space-admin-cli login` reads `SPACE_API_URL` automatically; `--api-url URL` overrides it.
No existing token is required. It prompts for the email and a hidden password
on stderr, obtains a session, and verifies managing-organization admin access
with a read-only template-list request. `--print-token` prints only the token to
stdout. Without it, login reports success on stderr and does not print or save
the token.
The shell assignment above captures it for subsequent commands: a child process
cannot export a variable into its parent shell. Keep shell tracing (`set -x`)
disabled when handling tokens.

For separate auth and admin services forwarded to localhost:

```bash
export SPACE_API_URL=http://127.0.0.1:8081
SPACE_API_TOKEN="$(space-admin-cli login --print-token --auth-url http://127.0.0.1:8080)" && export SPACE_API_TOKEN
```

Noninteractive callers can supply `--email EMAIL --password-stdin` and pipe a
password from their secret manager; this flag rejects terminal input to avoid
echoing a password. Interactive hidden-password input requires
Unix; on other platforms, use `--email` with `--password-stdin`. There is no
password command-line flag. Ctrl-C, Ctrl-Z, and SIGTERM cancel login and restore the
terminal settings before exiting.
Login requires HTTPS except for localhost port forwards; credentials are never
sent through redirects. Login and admin requests to localhost bypass configured
HTTP proxies. HTTP errors, empty tokens, and failed admin checks
exit nonzero without printing a token.

The CLI saves no credentials or session files. `unset SPACE_API_TOKEN` clears
the token from the current shell; it does not revoke the server session. A `401`
means a missing, invalid, or expired token; a `403` means the account lacks the
required authorization.

## System templates

`space-admin-cli template build seed` and `space-admin-cli template build code-runtime` use the
canonical TOML recipes embedded in the deployed Admin API. They require an
administrator of the cluster's managing organization. The CLI submits a job,
waits for build and publication, and returns JSON with the content hash. Use
`--async` to return immediately, then `space-admin-cli template status TEMPLATE JOB_ID`.
Both build and publication failures exit nonzero; publication failures retain
the built content hash in the error. While waiting, transient connection errors
and HTTP 5xx responses are retried within the two-hour timeout. HTTP 4xx responses
fail immediately; build submission itself is not retried.

`--publish-tag latest` explicitly promotes the published release. Without it,
only the immutable digest tag is published. `--base seed@sha256:...` pins the
seed for code-runtime; otherwise the API resolves `seed:latest` before dispatch.
There is no local-recipe or internal-gRPC fallback.

Follow the [system-template release procedure](../../../../templates/firecracker/seed/README.md#build-and-publish-system-templates)
for the full seed → code-runtime sequence, prerequisites, and verification.

## Node drain

`space-admin-cli drain-node <node>` cordons the node and starts a drain. The
default drain is gentle: resident sandboxes keep serving traffic until they
suspend on inactivity, are suspended by their user, or are deleted. The node
advances to `drained` once its residents have left and suspended sandboxes'
snapshots have been uploaded. Unless the controller runs with
`SPACE_NODE_DRAIN_TERMINATION_BLOCKING_GATE=true`, sandboxes in lifecycles
such as `stopped` don't hold the drain, so a drained node can still host
sandboxes that block its termination. Check
`node_drain.sandboxes_remaining{node}` and `node_drain.drain_blockers{node}`
first when a drain stalls; they don't cover every gate term. The
[`node_drain` module docs](../../../l40_api/cluster/controller/server/src/node_drain/mod.rs)
list the full gate.

A drained node waits for `terminate-node` unless the cluster controller runs
with `SPACE_DRAINED_NODE_TERMINATOR_ENABLED=true`. That reconciler moves a
drained node to `terminating` automatically once its own guards pass (no
sandbox still assigned to the node, no snapshot still on its local disk), and
never for a node whose Kubernetes Node carries the `space.pplx.net/drain-keep`
annotation.
`undrain-node` returns a draining or drained node to service. All three
commands mutate cluster state; see [Safety](#safety).

The cluster controller acts on drains only when it runs with
`SPACE_NODE_DRAIN_ENABLED=true`, which is off by default. Without it,
`drain-node` still cordons the node, and a forced drain still returns 409 to
user calls, but nothing evacuates residents and the node never reaches
`drained`. The controller also disables the drained-node terminator. Use
`undrain-node` to back out.

### `--forced`

`--forced` sets `mode=forced` in the request body. Instead of waiting, the drain
suspends and migrates every resident `started` or `paused` sandbox right away
and returns 409 to user calls against them for the whole drain window. It's
faster, but per-node disruption is proportional to how many live sandboxes the
node hosts.

Re-running `drain-node --forced` against a node that's already draining gently
escalates that drain in place: the node stays cordoned throughout, and the
drain keeps its original start time. Prefer this to `undrain-node` followed by
`drain-node --forced`, which uncordons the node between the two calls and lets
fresh sandboxes land on it. The server refuses the opposite downgrade
(`drain-node` without `--forced` against a forced drain); abort with
`undrain-node` instead.

Escalating also re-enables the stale-transient sweep, which only runs for
forced drains. Any resident wedged in a non-evacuable transient lifecycle
(creating, starting, resuming, and similar) past the cluster's abandon age is
flipped to `failed`, unrecoverably. There's no grace period. The age is
measured from the sandbox's own last lifecycle change, not from the
escalation, so a resident that has been wedged longer than the abandon age
while the node drained gently is already past it and is flipped on the first
tick after the write.

Before escalating a drain that has been sitting, read both
`node_drain.sandboxes_remaining{node}` and `node_drain.drain_blockers{node}`.
Neither is a superset of what the sweep destroys: they differ in both the
lifecycles and the node-pinning column they count. Two zeros is the only
reassuring answer, and a non-zero in either is a prompt to look at the rows
rather than proof that something will be lost.

### `--no-replace-after-terminate`

With the default `aws` terminator backend, the auto-scaling group replaces the
instance after `terminate-node`.
`--no-replace-after-terminate` sets `replace_after_terminate=false` in the
request body, which persists `terminate_decrement_capacity=true` on the node
row so termination shrinks the group instead. Use it for
[blue-green rollouts](../../../../infra/space/aws/eks/modules/rollout-mng/README.md)
across two managed node groups, where the incumbent group must shrink
monotonically.

The flag is honored only on the call that starts a drain. A drain's
replacement intent is fixed for its lifetime, so passing the flag against a
node that's already draining returns 409 if it disagrees with how that drain
was started. Omit it to escalate on the existing terms, or run `undrain-node`
and start a fresh drain to change them.

### Explicit v2 drains (`--engine v2 --hold-seconds N`)

Pass `--engine v2 --hold-seconds <SECONDS>` to start a new drain on the v2
engine. `--hold-seconds 0` begins evacuating running sandboxes immediately; a
positive value (up to `31536000`, one year) delays drain-initiated suspension
(not idle or user-initiated lifecycle changes) until
`drain_started_at + hold_seconds`.

- **Start-only, single full UUID.** The CLI sets `require_undrained=true`
  automatically so the request only starts a fresh drain and fails with 409 if
  a drain is already in flight. `<node>` must be one full node UUID — prefixes,
  Kubernetes node names, and IP addresses are rejected before any API request.
- **Separate from legacy v1 and `--forced`.** `--engine` only accepts `v2`,
  requires `--hold-seconds`, and conflicts with `--forced` (`--forced` applies
  only to legacy v1 drains; v2 drains take no mode). Omitting `--engine` keeps
  legacy v1 drain and `--forced` escalation behavior unchanged. Server-side
  admission follows `SPACE_DRAIN_V2_ENABLED`: when disabled, explicit v2
  requests fail with 400; when enabled, legacy v1 requests (including
  `--forced`) fail with 409.
- **Single request, explicit termination.** The CLI sends one
  `POST /admin/api/v1/nodes/{uuid}:drain` request, prints any non-2xx JSON
  error body pretty-printed (or raw when non-JSON) on stderr, and never retries,
  terminates the node, or edits ASG settings. V2 termination is always an
  explicit `terminate-node` step — the v1 automatic drained-node terminator
  (`SPACE_DRAINED_NODE_TERMINATOR_ENABLED`) skips v2 drains (`drain_engine IS NULL`).
- **Authentication boundary.** Uses the existing `SPACE_API_URL` and
  `SPACE_API_TOKEN` managing-organization `organization_admin` session token
  (see [Auth model](#auth-model); use `space-admin-cli login --print-token` over
  a direct admin endpoint or `kubectl port-forward`).

Attended v2 decrement drain procedure (for two-MNG blue-green rollouts):

1. Find the target node's full UUID with `space-admin-cli list-nodes --json` or
   `space-admin-cli get-node <ref> --json` and confirm `drain_phase` is `null`
   and `drain_engine` is absent (an absent phase with `drain_engine: "v2"` means
   a prior undrain cancel is still finishing).
   Before starting, run the full v2 readiness check
   (`GET /admin/api/v1/nodes/<full-node-uuid>/drain-v2-preview`, or **Check v2
   drain readiness** in the console) and resolve any reported blockers,
   quarantined sandboxes, failed cleanups, or phantom holders (see
   [A v2 node drain that waits](../../../../docs/troubleshooting.md#a-v2-node-drain-that-waits)).
2. Start the v2 decrement drain once:

   ```bash
   space-admin-cli drain-node <full-node-uuid> \
     --engine v2 \
     --hold-seconds 0 \
     --no-replace-after-terminate
   ```

   Do not repeat this command while the drain is in flight (`require_undrained`
   causes repeats to fail with 409). If a transport or 5xx error leaves the
   outcome uncertain, inspect the node with `get-node --json` before taking
   another action.
3. Verify persisted intent and track progress with
   `space-admin-cli get-node <full-node-uuid> --json` (pass `--json`; the
   human-readable summary omits `drain_engine` and `drain`):
   - Confirm `drain_engine` is `"v2"`, `drain_phase` is `"draining"` (or
     already `"drained"`), and `terminate_decrement_capacity` is `true`, and
     inspect the `drain` object (`generation`, `deadline`, `cancelling`,
     `fenced`, `reported_at`, `evacuated`, `pending`, `blocked`).
   - Wait for `drain_phase` to reach `"drained"`. To abort before termination,
     run `space-admin-cli undrain-node <full-node-uuid>`.
4. Terminate as a separate explicit step only after confirming `drain_phase` is
   `"drained"`, `terminate_decrement_capacity` is `true`, and no outstanding
   control-plane holders remain:

   ```bash
   space-admin-cli terminate-node <full-node-uuid>
   ```

   `terminate-node` only records the transition to `terminating`; the cluster
   controller runs a fresh check asynchronously and returns the node to
   `drained` with `drain_last_error` if anything blocks it. Before advancing to
   the next node, verify via `get-node <full-node-uuid> --json` that
   termination completed without `drain_last_error` and confirm the incumbent
   ASG's desired capacity decremented as expected.

### Drain parked on a sandbox with no pod

On a forced drain, a `started` or `paused` resident whose suspend finds no
pod can't be evacuated, so it keeps the node in `draining`. Find it like this:

- `list-nodes --drain-phase draining -v` lists the stuck nodes; the
  `DRAIN ERROR` column carries the last recorded error.
- `get-node <node> --diagnostics` shows counts only (`Drain Gate Blockers`,
  `Live Residents`). The sandbox IDs come from
  `GET /admin/api/v1/nodes/{node_id}/holds`, which lists the rows those counts
  count with the reason each holds the node, or from the controller logs
  below. The holds list also carries rows the node's census discounts, with
  every `terms` field false; compare only the rows whose `counted_by` names a
  gate.
  `GET /admin/api/v1/nodes/{node_id}/sandboxes` lists every row that
  names the node, history included, 100 per page.
- With the pod-less give-up off (the default), the controller logs
  `node_drain: sandbox evacuation (suspend) failed; will retry on next tick`
  every tick, with an error such as `sandbox is not assigned to a pod`, and
  counts `node_drain.failures{phase=suspend}`.
- With the give-up on, each attempt counts
  `node_drain.sandbox_no_pod{node,pre_lifecycle,outcome,reason}`. A hold that
  won't clear on its own logs `node_drain: sandbox has no pod and the pod-less
  give-up can't release it, so it stays and parks the drain`, at most hourly
  per node and reason. The metric's
  [doc comment](../../../l40_api/cluster/controller/server/src/metrics/node_drain.rs) explains each reason.

Recover in this order:

1. **Back out.** `undrain-node <node>` clears the drain phase and uncordons
   the node. The sandbox stays `started` on it, and the next access may
   recreate its pod, though that depends on the sandbox's restore state and
   isn't guaranteed. The node takes new placements again.
2. **Let the give-up release it.** Set
   `SPACE_NODE_DRAIN_POD_LESS_GIVEUP_STALE_SECS` on the cluster controller (see
   [configuration](../../../../docs/configuration.md)). Once the pod and VM are
   proven gone, recovery has stalled for that long, the draining node's
   delete receipt covers the newest generation, and a durable snapshot can
   restore the sandbox without losing newer bytes, the controller reverts it
   to `suspended` off the node and logs `node_drain: sandbox has no pod and
   recovery has stopped; reverted it to suspended off the node so drain can
   proceed`. Every other case parks. That includes a started recovery whose
   newest generation never got a pod (`reason=node_pending`), which the node
   never learned and so can't vouch for.
3. **Delete it, as a last resort.** Only with the sandbox owner's agreement:
   `POST /admin/api/v1/sandboxes/sbx_<uuid>:force-delete` with an
   `Idempotency-Key` header, as a managing-organization admin. It returns 202
   and enqueues the delete, which isn't drain-gated but returns 409 while a
   snapshot upload is in flight. It's irreversible, and any bytes still only
   on the node are lost when the node terminates. Confirm with
   `get-node <node> --diagnostics` that both counts reach 0; until they do,
   the drain stays parked.

What doesn't help:

- `force-start` and `force-wake` either return 409 under the drain or
  complete at once as no-ops, because a `started` sandbox already reports
  `running`.
- `force-suspend` hits the same missing pod, and `force-stop` and `force-kill`
  fail with 503 because the sandbox runtime is unreachable. None of them moves
  the sandbox.
- `terminate-node` is accepted only from `drained` and returns 409 while the
  node has active residents or drain blockers. It has no override.

### Restore refused: captures can't be ordered

An unpinned sandbox whose captures can't be ordered refuses to restore off
its node. That's a suspend capture with no recorded capture generation, in
a history where another capture has one, that no later execution's capture
orders. A capture with a generation orders it, as older, in one of two ways:

- the execution that took that capture started after this one registered;
- or the control plane has no record of that execution, which is always so
  on Direct, and that capture first registered after this one and records a
  higher generation than every capture with a generation registered up to
  this one.

A named snapshot or a stop's backup never counts. Either capture could hold
the sandbox's latest state, so the control plane won't guess. The message
says `its captures can't be ordered`:

- `412` when nothing can restore it: an evacuation, a sandbox with no source
  node, or a source node that's gone or deregistered;
- `503` while its source node is still registered but can't take the restore
  now: on Direct, a node that isn't a restore candidate, and on Kubernetes, a
  node that isn't ready. It restores there once the node can;
- `FAILED_PRECONDITION` to a node asking where to restore from.

The drain and drained-node terminator keep the sandbox `suspended` rather
than failing it. A restore on the node that still holds the sandbox works.

When the node no longer holds the sandbox, the restore refuses until a
capture is pinned.

### Restore refused: a capture is ahead of the clock

A restore that starts from `suspended`, a drain's evacuation of a suspended
sandbox included, answers `503` with
`restore claim refused for sandbox <id>: capture ahead of database clock` when
one of the sandbox's snapshot rows or its `placement_changed_at` timestamp is at
or ahead of the database's clock, which happens when that clock stepped backward
after the row was written. The refusal writes nothing and spends no activation
admission. Retry: the restore goes through once the clock has passed that
timestamp. A drain counts the refusal as a failed restore attempt and retries it
on its backoff. A drain's evacuation of a stopped sandbox isn't refused: it
loads the disk artifact the sandbox pins and reads no timestamp.

## Warm pools

`warm-pool create` creates or updates a cluster warm-pool config through
`PUT /admin/api/v1/warm-pools`; `warm-pool add` is an alias. The API upserts by
resolved template release, `vcpu`, `memory_mib`, and `encryptable`; `disk_mib`
and slot targets update that shape's config in place.

Omit `--content-hash` and `--template-release-id` to resolve the template's
current `latest` release at the time the command runs. The stored pool config is
pinned to the resolved `template_release_id`, so later `latest` promotions don't
move that config. Pass `--content-hash` to pin a build's original release by
digest, or `--template-release-id <uuid>` to select a specific release row:
naming a twin release UUID updates only that twin without changing the original
or other twins, whereas naming an original release UUID still mirrors the upsert
to the twin that creates currently resolve to (use `warm-pool retire` to retire
an original release's config without cascading to twins).

Pass `--disk-mib` to set a rootfs size override; omitting it preserves any
existing override on that shape, while `--reset-disk-to-template-default`
clears an existing override back to the template default. `--namespace` and
`--encryptable` forward the corresponding request wire fields (`namespace` is
accepted for round-trip compatibility while the Kubernetes substrate persists
its configured sandbox namespace; `encryptable: true` is currently fenced
server-side).

`warm-pool update` uses the same API and requires `--template` to be an exact
content-hash template reference such as `my-template@sha256:...` unless
`--template-release-id <uuid>` is set, in which case a bare `my-template` name
is also accepted; tag references and digest prefixes are always rejected before
any API call.

```bash
space-admin-cli warm-pool create \
  --template my-template \
  --vcpu 2 \
  --memory-mib 8192 \
  --target-ready-slots 10 \
  --refill-per-tick 10 \
  --max-warming-slots 10
```

Use `--disabled` to write the config without allowing the reconciler to fill
it yet, and `--json` to print the raw API response (including `managed_by`,
`disk_mib`, `encryptable`, `template_release_id`, and `namespace`).

### Disable or retire a config

`warm-pool disable <uuid>` disables a config through
`DELETE /admin/api/v1/warm-pools/{pool_id}` and prints it. When `<uuid>` belongs
to a release in its build's original execution environment, the server also
disables same-shape configs across its twins in the same transaction.

`warm-pool retire <uuid>` retires only the named config through
`POST /admin/api/v1/warm-pools/{pool_id}:retire` without cascading to twins, so
active twin configs on a newer execution environment keep warming and serving
creates while an older environment's release drains. Calling `:retire` against
an API server that predates it fails closed with `405 Method Not Allowed`
instead of silently cascading across twins.

In both commands, `<uuid>` must be the config's full UUID. Unlike
`warm-pool get`, `disable` and `retire` refuse ID prefixes and
template references, even one that matches a single config. Config IDs are
UUIDv7, which start with their creation time, so configs created close
together, such as the ones one autoscaler pass creates, often share the
8-character ID `warm-pool list` shows, and a prefix that names one config today
can name another once the first is deleted. Copy the full ID from
`warm-pool get <id-prefix|template-reference> --json` or
`warm-pool list --json`. An unknown UUID gets the API's 404.

```bash
space-admin-cli warm-pool get my-template@sha256:a710c90b3897 --json
space-admin-cli warm-pool disable 01937b2e-4c1a-7d3f-9a2b-5e6f7a8b9c0d
space-admin-cli warm-pool retire  01937b2e-4c1a-7d3f-9a2b-5e6f7a8b9c0d
```

The API sets the config's `enabled` to false and its target ready slots to 0, so
the reconciler drains its open slots. It leaves the config's other settings and
its owner alone, which matters for a config a rolling policy created: while an
enabled policy still selects that release (an un-twinned original release or the
twin that creates currently resolve to), the autoscaler re-enables the config
and sets its target from the policy again on its next pass. Once creates cut
over to a twin, the policy follows that twin and leaves a retired original
config disabled, so `warm-pool retire <uuid>` on an autoscaler-owned original
sticks on its own.

When a policy still selects the release you're disabling, either disable the
policy (after which a later autoscaler pass drains every config it manages
across all its releases), or detach just a twin release with
`warm-pool update --template <name> --template-release-id <twin-uuid> ... --disabled`
(or an un-twinned original release before any twin resolves creates), which
takes that config over as manual for good: the policy no longer manages that
release and shape, even after you re-enable the config. Don't run
`warm-pool update ... --disabled` on an original release while creates resolve
to a twin: an original upsert also mirrors `enabled: false` and `manual`
ownership onto the resolved twin, stopping the twin from warming and detaching
it from the autoscaler permanently (no API hands a `manual` config back to
`autoscaler`). If that happens, restore warming on the serving twin without
re-enabling the original by running
`warm-pool update --template <name> --template-release-id <twin-uuid> ...`
without `--disabled` and with explicit slot targets; the twin resumes warming as
a manual config while the original stays disabled. Once a disabled
autoscaler-owned config has no slots left, the autoscaler deletes it.

Use `warm-pool disable <uuid>` to disable an original config and its twins by
ID, or `warm-pool retire <uuid>` to retire only that single config while active
twins keep warming. Use `warm-pool update ... --disabled` only on an existing
shape (`--vcpu`, `--memory-mib`, and `--encryptable` matching that config) to
detach an autoscaler-owned config or update its slot targets or disk settings in
the same write on a twin (`--template-release-id <twin-uuid>`) or an un-twinned
release. Because the upsert matches by template release, `--vcpu`,
`--memory-mib`, and `--encryptable` rather than by ID, changing `--vcpu` or `--memory-mib` with `--disabled` inserts a new disabled shape and
leaves the old shape enabled and warming: first disable the old shape (with
`warm-pool retire <uuid>` for a manual or unselected config, or by detaching
that exact old shape with `warm-pool update ... --disabled` or disabling the
policy when an enabled policy still selects it). Every slot-target flag must be
restated, and the matched config is marked manually owned.

A template can't be deleted while one of its pool configs or rolling policies is
enabled, or while one of its pools still has slots. Disable each policy through
the Admin API first, then each remaining config with `warm-pool disable <uuid>`,
and wait for the open slots to drain; a slot claimed by a create still in flight
settles within minutes. A slot held by a sandbox created from the pool clears
only when that sandbox's pod is retired, for example when the sandbox is deleted
or suspended. Then delete the template again, with a new `Idempotency-Key` if an
earlier delete failed. The CLI has no template-delete
command; see [Delete a template that has pools](../../../../docs/warm-pools.md#delete-a-template-that-has-pools).

List configs:

```bash
space-admin-cli warm-pool list
```

Show one config by UUID prefix or template reference:

```bash
space-admin-cli warm-pool get my-template
space-admin-cli warm-pool get my-template@sha256:a710c90b3897
```

### Execution inventory collection

`space-admin-cli get-node <node>` displays **Execution Collection** and
**Execution Receipt** when the node has a status row. The same evidence is
available as `status.execution_inventory` in `get-node --json` and the admin
node list/get API responses.

- `complete`: collection succeeded, possibly with an empty inventory.
- `unavailable`: collection failed; the last artifact inventory is retained.
- `legacy`: inventory arrived without the collection-outcome protocol.
- `not reported`: no receipt is available, including from older API servers.

The receipt timestamp is independent of the node heartbeat. A recent heartbeat
does not refresh execution evidence, and `complete` does not certify a required
runtime, environment readiness, or completion of an upgrade. This readout does
not change placement or provision artifacts.

Use the readout to choose the next diagnostic step:

| Evidence | Operator action |
| --- | --- |
| No receipt | Check API/node-ctl versions and whether the node has published execution inventory. Cluster-role nodes do not collect it. |
| Receipt stops advancing across expected collection ticks | Inspect node-ctl reconciliation/publication errors and connectivity to the cluster API. A recent heartbeat alone does not clear this condition. |
| Recent `unavailable` | Inspect node-manager discovery/staging and node-ctl collection errors. First-boot staging can temporarily exceed the five-second collection budget. |
| `legacy` | Check the node-ctl version; inventory exists without the collection-outcome protocol. |
| Recent `complete` | Collection succeeded. Inspect the actual inventory before diagnosing a missing runtime; completion can describe an empty inventory. |

Judge receipt age against the configured collection period (60 seconds by
default) and reconciliation delays, not the node heartbeat's stale flag. This
diagnostic has no automatic stale/ready threshold. During mixed cluster-reader
rollouts, older readers can update artifact rows without updating receipts;
finish the reader rollout before relying on receipt advancement, and never
interpret it as certification that an upgrade is applied.

### Safety

Treat shared clusters as production-sensitive. `list-nodes` and
`get-node` are read-only and safe to run. `drain-node`, `terminate-node`,
and `undrain-node` mutate cluster state — get cluster-admin signoff and a
written rollback plan before running them against prod, same as any other
destructive operator action.

## Environment variables

| Name              | Required | Purpose                                                |
|-------------------|----------|--------------------------------------------------------|
| `SPACE_API_URL`   | yes | API origin; login also accepts `--api-url` |
| `SPACE_API_TOKEN` | except login | Session bearer token |

## Exit codes

| Code | Meaning                                                                  |
|------|--------------------------------------------------------------------------|
| 0    | Success                                                                  |
| 1    | Client-side validation error, transport error, or non-2xx from the API   |

On non-2xx admin operations forward the server's error body to stderr. Login
reports only the status to avoid exposing credentials from response bodies.
