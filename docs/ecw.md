# E2B Compatibility Wrapper

[Documentation](../README.md)

The E2B Compatibility Wrapper (ECW) lets an existing E2B client use SPACE as
its sandbox backend. ECW translates E2B-compatible HTTP requests into SPACE
operations; it is separate from the [SPACE API](api/index.md).

ECW is a compatibility target maintained by SPACE, not an implementation of a
versioned open E2B specification. The tested baseline is the Python packages
`e2b==2.21.1` and `e2b-code-interpreter==2.6.2`. Other releases and the
JavaScript SDK may work when they use the same wire shapes, but they are not
currently covered by the repository's compatibility tests.

## Configure the deployment

ECW uses one API hostname and one sandbox-traffic base hostname. Configure
`SPACE_ECW_HOSTS` on both the API and data-plane services as a JSON array:

```json
[
  {
    "apiHost": "api.sandbox.example.test",
    "host": "sandbox.example.test"
  }
]
```

Route `api.sandbox.example.test` to the SPACE API and wildcard
`*.sandbox.example.test` traffic to the SPACE data plane. The E2B client domain
for this pair is `sandbox.example.test`.

The API also requires `SPACE_ECW_CREDENTIAL_KEY_PATH`, the path to a mounted
file containing the key. Components that mint or verify ECW data-plane
credentials must share the current key. During rotation, supply the old key as a file referenced by
`SPACE_ECW_CREDENTIAL_PREVIOUS_KEY_PATH` until credentials minted with it have
expired. The reference Kind and AWS deployment definitions wire these settings;
custom deployments must provide them explicitly.

Malformed host configuration currently disables matching routes after logging
a warning. Verify the configured hosts with an authenticated request before
directing client traffic to the deployment.

## Create an API key

ECW authenticates management requests with an E2B API key in the `X-API-Key`
header. SPACE stores its SHA-256 hash, not the raw key.

For an existing organization and user, generate a key and the corresponding
SQL without connecting to the database:

```bash
scripts/seed-api-key.sh \
  --org-id <organization-uuid> \
  --created-by <user-uuid> \
  --name application-name
```

The command prints a newly generated `E2B_API_KEY` once and emits the SQL an
operator must run against the SPACE control-plane database. Store the raw key
in a secret manager before closing the terminal. Pass `--token-file` to enroll
an existing key without printing it.

For a local Kind installation, the helper can create a dedicated organization
and execute the SQL through a temporary PostgreSQL client pod:

```bash
scripts/seed-api-key.sh \
  --bootstrap-org ecw-local \
  --bootstrap-org-name "Local ECW" \
  --bootstrap-user ecw-local@example.test \
  --name local-sdk \
  --execute \
  --context kind-space-local \
  --namespace space
```

Treat `--execute` as an administrative database operation. Select the context
explicitly and inspect the generated SQL before using it outside a disposable
local installation.

## Configure a client

### Read authoritative sandbox ownership

`GET /sandboxes/{sandboxID}` includes an `ownership` object derived from the
stored sandbox row, not from its editable `metadata`:

```json
{"source":"federated_identity","issuer":"example-issuer","orgID":"tenant-org"}
```

Local-owned sandboxes return `{"source":"local"}`. Clients using trusted
federated owner assertions can check the upstream organization before selecting
a prepared source or accepting a fork. A missing field on an older deployment
does not establish tenant ownership. Forks preserve source organization;
presenting another owner does not transfer a local-owned source to that tenant.

### Connect with the SDK

Set the base domain and the raw key, then pass the same values to the SDK:

```bash
export E2B_DOMAIN=sandbox.example.test
export E2B_API_KEY=<raw-key>

uv run --no-project --python 3.11 --with e2b==2.21.1 python - <<'PY'
import os
from e2b import Sandbox

sandbox = Sandbox.create(
    api_key=os.environ["E2B_API_KEY"],
    domain=os.environ["E2B_DOMAIN"],
    template="seed",
    timeout=60,
)
try:
    print(sandbox.commands.run("printf 'Hello from SPACE\\n'").stdout)
finally:
    sandbox.kill()
PY
```

The selected template must already be published. `seed` is the compatibility
default when a create request omits `templateID`; a production deployment will
usually publish and select a purpose-built runtime template instead.

### Client attribution

A client can identify itself with an `X-Client-ID` header. Create, fork and
connect each take a slot under the per-client concurrency limit
(`SPACE_API_CLIENT_CONCURRENCY_*` in [Configuration](configuration.md)), which
gives each allowlisted id its own bucket and has every other request share
one. Resume takes one too when `SPACE_ACTIVATION_CLIENT_ATTRIBUTION_ENABLED` is
on.

With `SPACE_ACTIVATION_CLIENT_ATTRIBUTION_ENABLED` on (it's off by default; see
[Configuration](configuration.md)), the id is also recorded as the client whose
activation created the sandbox's runtime. A value that is a Kubernetes label value is used as sent, after
trimming. A missing or invalid value, or one of the reserved ids `unknown`,
`native` and `overflow` in any case, becomes `unknown`. A native `/v1` create
records `native`. On Direct, the record is written only when the sandbox is
created.

On Kubernetes, the pod an activation creates carries the id as its
`space.pplx.net/client-id` label, and tracking that pod records it on the
sandbox:

- A create, fork, connect or resume labels its pod with the calling client,
  and a native lifecycle operation that starts a runtime labels its pod
  `native`.
- An activation with no client of its own (an implicit wake from a command or
  ingress, a reconciler, an evacuation) labels its pod with the recorded id,
  and leaves it unlabeled when nothing is recorded.
- A wake that reuses the resident runtime keeps its pod and label.
- A warm-pool pod is labeled when it's adopted, before the create commits,
  and no pod waiting in the pool carries one. If the label patch fails
  transiently (throttling, a 408 or 5xx, a dropped connection, no answer
  within 5 seconds), the pod isn't adopted and the create gets a retryable
  503. A throttled patch never ran, so its slot goes back to the pool; after
  any other failure the patch may still land, so the slot is taken out of the
  pool and its label removal is attempted, and a label that can't be removed
  stays until the pool deletes the pod. If the apiserver refuses the patch for
  good, the pod isn't adopted and the create builds a cold pod instead.

Ids are unbounded, since a client can send any value. Anything that needs a
bounded set, such as a metric tag, has to map the id to one first.

An operator can cap how many sandboxes with a live runtime each client holds
(`SPACE_API_CLIENT_LIVE_CAP_*` in [Configuration](configuration.md)). A
create, fork, connect or resume that would go over the cap gets a `429` with
a `Retry-After`, and succeeds once the client pauses or kills one of
its sandboxes. A connect to a sandbox that's already running is never refused.
On the Direct substrate the cap always admits, since Direct keeps no
per-client inventory.

## Sizing at create

SPACE extends ECW create with the reserved metadata key `space.resources`. Its
value is a JSON object with optional `vcpu` (CPU count), `memory_mib` (MiB),
and `disk_mib` (writable rootfs MiB) fields. This lets an unmodified E2B SDK
request resources for each new sandbox, independently of the template's build
defaults:

```python
import json
from e2b import Sandbox

sandbox = Sandbox.create(
    template="seed",
    metadata={"space.resources": json.dumps({"vcpu": 4, "memory_mib": 8192})},
)
```

Use the SPACE domain and API key configured above. This is a SPACE extension,
not an upstream E2B create option. ECW already uses reserved metadata for
[full network policies](ecw-network-policy.md). The current upstream E2B create
schema and Python SDK 2.62.0 do not expose CPU, memory, or disk overrides.

`vcpu` must be 1 to 32, `memory_mib` 512 to 65,536 and `disk_mib` 1 to
131,072; a value outside them returns HTTP 400 before anything is created. These
are admission bounds, the same as the native API's. A deployment that sets
`SPACE_API_MAX_SANDBOX_MEMORY_MIB` lowers the memory bound to it, and the 400
names that maximum. A node gives the guest at most its own configured guest
maximum, and allocation remains subject to available capacity. `disk_mib` overrides the template's disk size; it must be
at least the template rootfs size. A smaller value fails the
create with HTTP 400 naming the rootfs size once the node refuses to start it,
usually within seconds. Malformed JSON, unknown
fields, and invalid values return HTTP 400. Omitted fields retain the normal
create defaults. ECW consumes `space.resources`, so it does not appear in the
sandbox's stored metadata; other metadata is preserved.

An explicit CPU, memory, or disk override selects a cold boot, bypassing
warm-pool and base-snapshot creation. The extension does not resize an existing
sandbox, change a template, or alter fork, connect, or resume behavior. Requests
without the extension retain their existing behavior.

Deploy an API version supporting this extension before enabling callers. Older
versions accept the key as ordinary metadata and do not apply its sizing;
`get_info()` then reports the default sizing instead of the requested values.
`get_info()` reports the requested `memory_mb`, not the memory the node gave the
guest, so it cannot show that a request above the node's guest maximum was
capped. To check a guest's memory, read it inside the sandbox, for example
`MemTotal` in `/proc/meminfo`, which sits slightly below the allocation.

## Delete window at create and fork

The reserved metadata key `space.delete_after` adds a delete window to a
sandbox that suspends on timeout. Its value is a duration such as `30d` (one
number followed by `s`, `m`, `h` or `d`). After the sandbox has had no access
for that long, it is due for deletion. The window must be longer than `timeout`
and requires `autoPause`; otherwise create returns HTTP 400. ECW consumes the
key, so it does not appear in the sandbox's stored metadata.

The window is an idle deadline of its own and does not wait for the suspend to
have completed. A sandbox whose suspend has not happened by then, for example
because it kept failing, can be deleted without having been suspended. The
cluster's idle-delete reconciler (`SPACE_IDLE_DELETE_DRY_RUN` in
[Configuration](configuration.md)) counts the window from the suspend instead,
so a deletion it makes comes later than the idle deadline by however long the
sandbox ran before it was suspended.

Later timeout, connect and refresh calls, and resumes that keep `autoPause`,
change only the suspend timeout and keep the delete window. A timeout at or
past the window makes the window one second longer than that timeout, so
deletion never comes earlier than the window. A resume with `autoPause=false`
deletes on timeout instead and drops the window.

Deploy an API version supporting this key to every replica before callers send
it. An older version stores the key as ordinary metadata and creates the
sandbox with no delete window, so a sandbox whose metadata still shows
`space.delete_after` was created that way. ECW has no call that adds the window
afterwards; such a sandbox keeps the policy the older version gave it, which
suspends on timeout with `autoPause` and deletes on timeout without it. After a
rollback, new creates behave as on the older version, and a sandbox already
created with a window keeps it in its stored policy. A version that also
predates keeping the window across timeout changes replaces that policy, and so
drops the window, at the sandbox's next timeout, connect or refresh call.

A fork sets the window on its new sandbox with a top-level `space.delete_after`
field in the fork body, in the same format, for example
`{"timeout": 900, "space.delete_after": "30d"}`. It is checked as on create,
with the source's suspend on timeout standing in for `autoPause`: the source
must suspend on timeout, and the window must be longer than the fork's
`timeout`. Without the field, the fork keeps the source's window, if it has
one; if the fork's `timeout` is at or past that window, the new sandbox's
window is one second longer than its timeout instead. The source's policy is
unchanged. If the source stops suspending on timeout before a fork that set
the field runs, that fork fails rather than create a sandbox without the
window; a fork without the field is not checked. An older API or cluster
controller ignores the field and forks without the window, so send
it only once every replica that serves or runs forks supports it. Before
rolling back, stop sending it, let requests already accepted finish admission,
and then wait for queued and running forks to finish. An older API refuses a
retry of a fork that set the window with a 409 rather than replay it, so
collect those results before rolling back.

## Network policy at fork

Without network-policy fields, a fork inherits the source sandbox's saved
effective network policy and composes only any `X-Space-Egress-Profiles`
additions onto it. To replace the target's network policy at fork time without
changing the source's, include the same network fields create accepts at the top
level of the fork body:

- `network.policy`: a full `NetworkPolicyV1` JSON object or JSON string, using
  native replacement semantics (including explicit DNS permissions). Cannot be
  combined with `network`, `allow_internet_access` (`allowInternetAccess`), or
  `network.tls_interception`.
- `allow_internet_access` (`allowInternetAccess`), `network`
  (`allowOut`/`denyOut`/`allowPublicTraffic`), and `network.tls_interception`
  (`off`/`on`): translated with the same rules as create.

When a fork replaces the network policy, the target keeps the source's selected
egress profiles plus any `X-Space-Egress-Profiles` additions and composes the
full selection (and any cluster TLS interception exemptions) onto the
replacement policy. The target sandbox's gateway enforces the effective policy
before `guest_ready` on boot.

Deploy an API, cluster-controller, shim, and sandbox-manager version supporting
fork network policies to every replica and node before callers send these
fields. An older API or cluster controller ignores the fields and forks with
the source's policy, and an older shim omits the policy seed on fork start
until node reconciliation runs. Before rolling back, stop sending fork
network-policy fields, let accepted requests finish admission, and wait for
queued and running forks to finish; an older API refuses a retry of a fork that
set a network policy with HTTP 409 rather than replaying it.

## Compatibility contract

ECW supports the E2B-shaped sandbox create, list, inspect, delete, connect,
timeout, refresh, pause, resume, and fork flows used by the tested Python SDK.
It also supports the SDK's template-build flow and the command, filesystem,
watch, and port operations exercised by the ECW smoke suite.

Sandbox list metadata filters use the Python SDK encoding: percent-encode each
key and value, form-encode the pairs, then encode that string as the `metadata` query
parameter. ECW decodes exactly two component layers after HTTP query extraction
and rejects duplicate decoded keys or invalid UTF-8. Literal percent sequences
must use the same encoding; a hand-written, singly encoded `%3A` is interpreted
as `:`, not as the literal string `%3A`. Malformed percent escapes remain literal.

Lifecycle names differ across the two APIs:

| ECW operation | SPACE operation |
|---|---|
| `pause` | `suspend`: persist VM state and release worker resources |
| `resume` | `restore`: recreate the sandbox from the persisted state |

ECW does not expose the SPACE API's resident-memory pause/resume operations.

When a cluster runs drain v2 (`SPACE_DRAIN_V2_ENABLED`), a sandbox can also be paused for you when an operator drains its node: the drain pauses a running sandbox the way an idle auto-pause does. Reconnect with `connect`, which restores it: on another node while its node is still draining, drained or terminating, and possibly on the same node after an undrain, which makes the node schedulable again. While the drain is still making the sandbox durable, the connect is refused with a `503`; retry it. In the short window after the node paused it and before its snapshot is durable, the sandbox still reads running: a connect answers as if it were, and a command stays pending until the row catches up.

Forks cold-boot a new sandbox from a durable disk artifact, without copying
memory or changing the source lifecycle. Both live and suspended encrypted
sources are supported within the same organization. Encrypted forks transfer
only the sealed disk COW; node-manager re-encrypts it with an independent child
key before boot. The source key must remain available until that copy finishes.
Afterward, the child can suspend and restore independently of its source.
Forks preserve the source's encryption mode and fail closed if it no longer
satisfies the organization's encryption policy. Existing sandbox identity
forwarding and target authorization requirements still apply.

The following compatibility limits are important:

- Unsupported sandbox-create capabilities `mcp`, `volumeMounts`, and `iam`
  are rejected with an E2B-shaped `400` response. `autoPauseMemory=true` is
  accepted; `false` is rejected because SPACE cannot cold-resume from a
  filesystem-only E2B pause.
- Sandbox create rejects a NUL character in a `metadata` or `envVars` key or
  value with an E2B-shaped `400` response.
- A sandbox list page holds at most `limit` sandboxes and ends early once it
  reaches 8 MiB of estimated JSON, always returning at least one sandbox. A
  page that ends early still sets `x-next-token`, which the SDK paginator
  follows; a client must not treat a short page as the last one.
- Sandbox fork takes the native `Idempotency-Key` rule: 1 to 1024 printable
  ASCII characters, spaces or tabs.
- The legacy create `secure` field is ignored, matching E2B's newer
  always-secure behavior. `network.allowPublicTraffic=true` is rejected because
  ECW data-plane access is token-authenticated.
- Sandbox `pause`, `connect`, and `resume` reject `memory=false`, and `refresh`
  rejects `duration`, because ECW cannot honor those variants yet. Resume
  applies `timeout` and the deprecated `autoPause` field before restoring, so a
  policy-write failure cannot return success for a partially honored request.
  Connect leaves the lifecycle policy unchanged when `timeout` is omitted. An
  explicit timeout replaces the current timeout, including with a shorter
  value; if no E2B policy exists, it creates an auto-delete policy.
- Template `startCmd` and `readyCmd` become the native app named `app` in the
  native declaration, compiled by the builder into systemd units. A TOML inspection
  copy is retained in the guest. Native recipes can declare multiple apps; ECW retains
  its single-command interface. Startup
  uses template ENV only, as root in `/` through `/bin/sh -lc`. Sandbox environment
  overrides apply to later commands, not the template application. Apps are optional:
  `readyCmd` controls the app unit's startup status, not sandbox readiness. Base
  snapshot preparation waits up to the app startup budget, returns early when ready,
  and logs a host warning before capturing if the app fails or times out. ECW apps
  use the default `best-effort` startup policy. Native recipes can opt into
  `required`, which rejects the snapshot on failure while allowing cold boot.
  Restore resumes captured state. Rootfs publication does not validate app readiness.
  A non-empty `readyCmd` without `startCmd` is now rejected; previously it was
  ignored. App failures do not fail sandbox start, resume, restore, or wake.
  Clients may receive connection refused immediately after create and must wait
  for their application separately.
  See [native template startup](native-template-runtime.md) for limits and rollout.
  Per-step `force=true` is accepted and ignored: SPACE builds keep no step
  cache, so every step reruns on every build. Positive
  `minFreeDiskMb` and `teamID` are rejected explicitly.
- Template aliases are flat. E2B `team/template` names and tagged alias lookup
  are not supported.
- `code-interpreter-v1` is translated to SPACE's `code-runtime` template. That
  template must exist if callers rely on the alias.
- Sandbox delete records a durable delete operation and waits briefly for it.
  It returns `204` when the delete has finished and `202` when the delete is
  queued but has not finished, for example while the sandbox's node is draining
  or restarting. Both are SDK success responses; repeated deletes join the same
  queued operation, so a `202` needs no retry. The sandbox can remain visible
  until the queued delete finishes. If the delete cannot be recorded, the
  response is a retryable `503` with `Retry-After`.

ECW routes are not included in the SPACE OpenAPI document. Treat the pinned SDK
tests and the behavior documented here as the compatibility baseline. When
upgrading an E2B dependency, run the ECW unit and Kind smoke suites before
deploying it.

Management requests outside this route and parameter contract return
E2B-shaped errors: unsupported endpoints return `501`, unsupported methods
return `405`, and malformed or explicitly unsupported parameter values return
`400`. Like E2B's OpenAPI schemas, ECW request objects remain open to unknown
JSON and query fields so an additive SDK release does not break existing calls;
fields whose values change semantics are modeled and validated explicitly.
Optional JSON bodies are absent only when the request body is empty; a non-empty
body without `Content-Type: application/json` returns `415`. Rejection messages
from the JSON and query extractors describe the invalid category without
copying caller-provided values into the response. Client-validation messages
are classified with a bounded description rather than copied into telemetry.

On the envd-compatible data plane, `/metrics`, `/envs`, and `/files/compose`
return an explicit E2B-shaped `501`; unsupported methods on implemented envd
routes return `405`. Service-port traffic is intercepted before envd routing,
so these paths remain available to applications on user sandbox ports.

When a process or file call's backend request times out or is cancelled
before the sandbox answers, the data plane asks the control plane for the
sandbox's state before answering. A call whose route lookup runs out of time
instead gets `502` `Sandbox service route is not ready` with `Retry-After`,
without that check. If the control plane reports no blocker (the sandbox is
running, created, creating, stopping, deleting or checkpointing), the answer is
`502` `Sandbox runtime did not respond` with `Retry-After`. A sandbox that is
starting, pausing, paused, suspending, suspended, resuming or restoring, or
that became running less than 150 seconds ago, gets `502`
`Sandbox is waking; retry` with `Retry-After`. A stopped, failed or quarantined
sandbox, or one whose state the control plane cannot report (an error, an
unknown state, or no answer within 2 seconds), gets `502`
`Sandbox is not running`, so that message alone does not prove the sandbox
stopped. A `Process.Start` stream that was already running and has to reconnect
reports the failure as an error at the end of the stream, not as a `502` and
without `Retry-After`. When the control plane reports the sandbox stopped,
failed, quarantined or waking, that error is `unavailable` with the matching
message above. Otherwise it is the status the backend call failed with, or
`unavailable` with the matching message above when the data plane's own time
limit ran out first. All three are `502` because the pinned E2B SDK raises the
same `TimeoutException` for a `502` from a process or file call, while a `503`
from the `/files` upload and download routes would become a generic
`SandboxException`. The SDK ignores `Retry-After` and appends its own hint to
the message, so match the start of the message. A call that timed out or was
cancelled may still have taken effect. File reads, listings, stats, directory
creation and whole-file uploads can be resent. A resent remove or move whose
first attempt took effect fails, or acts on whatever is at that path by then,
and a resent watcher-events poll can miss events that the unanswered poll had
already taken. Resend a command start only with the same `Idempotency-Key`,
described in
[Retrying an ambiguous command start](#retrying-an-ambiguous-command-start), and
within its limits; the pinned SDK's `commands.run` cannot set one per call.
Stdin input and signals have no such protection, and resending them can
deliver them twice. A sandbox at capacity still refuses before starting
anything with `429` and `Retry-After`.

`GET /files` starts its `200` once the guest sends the file's first bytes, or
ends the read of an empty file, so a read that fails before then answers with
that failure instead of an aborted body. It waits up to 120 seconds for the
sandbox to open the read, then up to another 120 seconds for those first bytes
or that end, so a response can take up to about four minutes. A directory
answers `400` with the guest's reason, as envd answers it, except on a Windows
guest, which cannot open a directory as a file and answers `403`. A FIFO and a
socket also answer `400` with the guest's reason, as does a path that runs
through a file on a Linux guest. On a Windows guest, a file that another
process opened without sharing read access, or locked, answers `409` with the
guest's reason; a file another process holds open but shares for reading is
read as usual. Other failures keep their own status, such as `403` for a file
the user may not read.

While a release rolls out, a sandbox from an older template answers a FIFO, a
socket or a path through a file with another error, and an older Windows
template answers a file in use `400`. An older data plane answers a newer
guest's FIFO or socket refusal `502` "Sandbox is not running". When the guest
reports the failure on the read's stream rather than refusing the read, as it
does for a directory and for a Windows file in use, an older data plane answers
`200` and then aborts the body.

`POST /files` accepts `multipart/form-data` and `application/octet-stream`
uploads of up to 256 MiB per request, which the data plane streams to a spool
file rather than holding in memory. For multipart, the 256 MiB includes part
headers and ignored fields. A multipart request may carry at most 1000 parts
and a boundary of at most 70 characters, and each part may carry at most 32
headers. Part headers beyond roughly 60 KiB may be rejected, depending on how
the body is framed and encoded. Only parts named `file` are written. Without a
`path` query, each `file` part's filename names its destination and may be at
most 4096 bytes. Such a filename may not contain `\\`: clients encode it as
either one backslash or two, so the request is rejected instead of guessing.
With a `path` query, the request may carry only one `file` part. If the data
plane can't read a spooled file to the end, the request fails with `500` and
the sandbox doesn't complete that file's write; see
[Guest file and disk I/O](space/design/guest-io.md#completing-publishing-and-acknowledging)
for what an interrupted write leaves behind. JSON file writes (`{"path": …, "content": …}`,
also used when the request has no `Content-Type`) are capped at 1 MiB of
request body and return `413` above that; send larger files as multipart or
octet-stream.

On a Linux guest, an upload whose destination is a directory answers `400`
with the guest's reason, as envd answers it. An upload below a path component
that is a file still answers `502` "Sandbox is not running", and the Windows
guest's answer is unchanged. While a release rolls out, a sandbox from an older
template answers an upload to a directory `502` until its template is rebuilt,
and an older data plane answers a newer guest's refusal the same way.

### Retrying an ambiguous command start

A client can lose a `Process.Start` after writing it, for example when the
connection stops acknowledging data, and then cannot tell whether the command
ran. Send an `Idempotency-Key` header of 1 to 256 visible ASCII bytes with the
start, and retry the identical request with the same key. Within 60 seconds of
the first attempt, a retry that finds the original start receives that
process's stream from its first event instead of running the command again; a
retry that finds no earlier start runs it once. Reusing a key with a different
request starts that request as a new command. A later retry usually fails with
`failed_precondition`, but deduplication state is bounded and does not survive
a sandbox runtime restart, so treat it as retry protection rather than an
exactly-once guarantee. Starts without the header keep their existing
behavior.

## Choose the SPACE API for new integrations

Use ECW when an existing application needs E2B SDK compatibility. New SPACE
integrations should normally use the [SPACE API](api/index.md), which exposes
SPACE lifecycle concepts directly and has a generated OpenAPI contract.

### Reconnect timeout ordering

An explicit connect timeout extends the current execution's effective access-idle
deadline without changing its configured idle window. Ordinary refresh and
activity preserve that minimum. Explicit timeout-setting clears the minimum,
even when setting the existing configured timeout. Both operations are applied
under the worker lifecycle lock: an outstanding connect can apply after a timeout
reset and extend it again. Quiesce outstanding reconnects before a reset when
shortening must be deterministic. A timed-out client call is not proof that no
mutation happened. Cached status reads retain their existing publication delay;
a successful connect acknowledges application at the worker.

A successful reconnect or timeout update for a running execution requires
`x-space-access-idle-update: 1` acknowledgement metadata and an `Applied` or
`AlreadyCurrent` outcome from the sandbox manager. Ordinary access touches are
not sufficient acknowledgement of a deadline operation.

If the worker connection fails before a deadline update is sent, for example
while the node service restarts, the API retries it once on a fresh connection
within the same operation deadline. If the connection breaks after the update
may have reached the worker, the API does not resend it. A reconnect extension
succeeds only if the worker's state then shows the extended deadline; otherwise,
and always for a timeout reset, the request fails with a retryable `503` and
`Retry-After`.

When execution identity has not reached the API, it queries the current worker
identity before sending the generation-fenced deadline update. This lookup is
required during normal operation as well as upgrades; missing API identity does
not imply that the sandbox is dormant. The identity lookup does not wake or
recreate a sandbox, and an unavailable or unidentified worker cannot acknowledge
a deadline update.

### Timeout updates before execution activation

Setting a timeout while a sandbox is durably suspended saves the new idle
window without waking it. Its next restore uses that window; a reconnect
extension does not replace it. If an execution is still starting, the timeout
request may wait for it within the original operation deadline. An unavailable
or replaced execution remains an error rather than a successful clock reset.

The [activation policy contract](architecture.md#lifecycle-policy-at-activation)
describes how controllers and workers preserve this behavior across execution
changes and snapshot restores.
