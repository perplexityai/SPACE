# Observability builds and selectors

[Documentation](../README.md)

SPACE emits metrics and traces either through Datadog's native clients or
through OpenTelemetry over OTLP. Each signal is selected independently, by the
same rules in the Rust services and the Go shim. Logs are not part of this
selection; see [Logs](#logs).

## Selecting a backend

`SPACE_TRACE_EXPORTER` chooses the trace exporter and `SPACE_METRICS_SINK`
chooses the metrics sink. Both trim surrounding whitespace and ignore case. An
unset selector means `auto`; a blank or unrecognized value is a configuration
error rather than a silent default.

`auto` is the same rule for both signals and both languages: **the native
Datadog client when the binary has one, otherwise OTLP when an endpoint says
where to send it, otherwise off.** Adapter availability is a build-time fact,
not a health check, and `auto` never probes a receiver. `auto` also never
fails — see [When a selector fails](#when-a-selector-fails).

Rust traces, by what the binary was built with (`datadog` implies `otel`):

| `SPACE_TRACE_EXPORTER` | `datadog` | `otel` only | neither |
|---|---|---|---|
| unset / `auto` | native Datadog | OTLP with a trace endpoint, else off | off |
| `datadog` | native Datadog | configuration error | configuration error |
| `otlp` | OTLP | OTLP | configuration error |
| `off` | off | off | off |

Rust metrics:

| `SPACE_METRICS_SINK` | `datadog` | `otlp-metrics` only | neither |
|---|---|---|---|
| unset / `auto` | DogStatsD | OTLP with a metrics endpoint, else off | off |
| `datadog` | DogStatsD | configuration error | configuration error |
| `otlp` | OTLP | OTLP | configuration error |
| `off` | off | off | off |

`journald` is no longer a metrics sink. Naming it is a configuration error, the
same as any unknown selector.

Every Go shim build compiles in both native Datadog clients, so the shim has
one column:

| Selector | `SPACE_TRACE_EXPORTER` | `SPACE_METRICS_SINK` |
|---|---|---|
| unset / `auto` | native Datadog | DogStatsD |
| `datadog` | native Datadog | DogStatsD |
| `otlp` | OTLP | OTLP |
| `off` | off | off |

The shim therefore cannot reach the OTLP branch of `auto`; it is reachable in
a Rust binary built with `otel` and no `datadog`.

## When a selector fails

**`auto` never stops a process from starting.** It means "whatever this build
can do", so if the destination it picked turns out to be unusable, SPACE logs a
warning saying which setting is wrong and exports nothing for that signal. The
operator never named that destination, so it is not treated as a broken
promise.

**An explicit selector does stop it.** Writing `otlp` or `datadog` names a
destination the process is expected to reach, so a configuration it cannot use
fails telemetry initialization and the process does not start half-observed.
These fail:

- a blank or unrecognized selector value — a typo is never softened into
  "whatever works";
- a selector naming a client the binary does not contain;
- an OTLP endpoint, protocol, or header setting the profile does not accept;
- an invalid `OTEL_METRIC_EXPORT_INTERVAL`.

`SPACE_TRACE_FILTER` is stricter still: an unparsable value fails startup
**even when traces are off**, because the setting is read before any exporter
is selected. A filter nobody can parse is a mistake worth surfacing whether or
not this process would have used it.

The native Datadog path is the exception. An unreachable or unresolvable
DogStatsD address warns and disables metrics rather than failing startup,
because that is how it has always behaved and a sandbox must not depend on the
Agent being up.

This matters most when the two signals share `OTEL_EXPORTER_OTLP_ENDPOINT`.
Configuring an endpoint for metrics also makes `auto` select OTLP for traces
on a build without the native adapter; if the traces side dislikes something,
that is a warning, not a failed startup.

A valid configuration whose receiver is not answering is a runtime condition
either way. The process starts, the exporter retries in the background, and the
failure appears as a log line.

Nothing falls back to a different backend. A rejected OTLP configuration does
not turn into DogStatsD — a degraded signal is off, not redirected.

## Identity

Service name, environment, and version resolve from the first nonblank value
in this order, per field:

| Field | SPACE | OpenTelemetry | Datadog |
|---|---|---|---|
| service | `SPACE_SERVICE_NAME` | `OTEL_SERVICE_NAME`, then `service.name` | `DD_SERVICE` |
| environment | `SPACE_ENV` | `deployment.environment.name` | `DD_ENV` |
| version | `SPACE_VERSION` | `service.version` | `DD_VERSION` |

The OpenTelemetry names other than `OTEL_SERVICE_NAME` are keys inside
`OTEL_RESOURCE_ATTRIBUTES`, whose values are percent-decoded as the SDKs
decode them. A binary's built-in default applies when nothing is set.

**A deployment that sets only `DD_*` is unaffected by this precedence.** Its
metric names, tag keys, tag values, and trace service, environment, and
version are what they have always been, so no Datadog monitor or dashboard
moves. Two details hold that, deliberately:

- **In the Go shim only,** the DogStatsD `version` tag carries the shim's build
  version and does **not** fall back to `DD_VERSION`. That tag has always
  reported the build version, and monitors read the series it produces. The
  shim's OTLP resource does use `DD_VERSION` for `service.version`, because no
  existing series depends on it. Rust services have always used `DD_VERSION`
  for their `version` tag and still do.
- The native tracer receives `DD_ENV` and `DD_VERSION` raw, untrimmed, because
  that is what it has always received.

An explicit `SPACE_*` or OpenTelemetry setting still overrides both.

Rust metric helpers also use a per-measurement `service` tag for a logical
RPC or socket service: the destination of gRPC clients, the served interface
of gRPC rate limiters, and the socket service performing UDS peer-process
authentication checks. The OTLP sink exports that dimension as `service.role`;
resource `service.name` alone identifies the emitting process, because OTLP
points carry no constant `service`, `env` or `version` copy of the resource's
identity. This keeps different peers or interfaces in separate
series even when they share one producer. OTLP queries grouping or filtering
that logical dimension must use `service.role`. Native DogStatsD retains its
existing wire tags, including both `service` values; its queries do not change.

Per-measurement `version` tags similarly export as `version.requested` on
OTLP, while the process version stays in resource `service.version`. Native
DogStatsD keeps the original `version` wire tags.

`template.fetch.error` tags the requested content hash as `hash` (`"<unset>"`
when absent), so failures for distinct hashes remain separate. Older builds
tag it `version` (`version.requested` on OTLP), so while both run, during a
rollout or rollback, a query by hash reads both keys. The hash has unbounded
cardinality; it shares the existing 2,000-attribute-set limit per instrument,
with excess combinations going to the SDK overflow series.

### Mixed identity on the DogStatsD path

Setting a `SPACE_*` or OpenTelemetry identity **and** a `DD_*` one while the
metrics sink is Datadog leaves a limitation this code cannot resolve. The
resolver decides the tags SPACE attaches, but the Datadog client attaches its
own `env`, `service` and `version` from the `DD_*` settings, and suppressing
that would change what a Datadog-only deployment emits. Two identities
therefore land on the same series, and only an operator can decide which to
drop.

The shim reports it once, from the configuration check both of its entry
points run before serving, naming the fields that disagree and never their
values. A padded `DD_ENV=" prod "` beside `SPACE_ENV="prod"` counts as a
disagreement, because the Datadog client injects its value untrimmed. Set one
family, not both. A Datadog-only deployment and an OTLP-only deployment each
work fully and neither sees the warning.

Four attributes are always computed in the process that reports them and are
dropped from an inherited `OTEL_RESOURCE_ATTRIBUTES`, so one shared value
cannot make several processes claim the same identity:

| Attribute | Source |
|---|---|
| `service.instance.id` | host name and process id; for the Go shim, the node name, else the host name, and process id |
| `host.name` | the configured node name, else `HOSTNAME` outside Kubernetes |
| `k8s.node.name` | `SPACE_K8S_NODE_NAME`, then `KUBE_NODE_NAME` |
| `k8s.pod.name` | `SPACE_K8S_POD_NAME` |

A configured node name wins for `host.name` too, in Kubernetes or out of it:
it is the truest thing available about where the process runs. Only when no
node name is configured does `HOSTNAME` apply, and then only outside
Kubernetes, where `HOSTNAME` is the pod name and would invent a host that does
not exist.

A wrapper that puts the node name only inside `OTEL_RESOURCE_ATTRIBUTES` loses
it, since the inherited value is dropped. Pass `SPACE_K8S_NODE_NAME`.

`k8s.cluster.name` is the Kubernetes cluster name supplied through
`OTEL_RESOURCE_ATTRIBUTES`; Rust metrics and traces, the Go shim, and the
Python smoke runner preserve it. The SPACE platform cluster ID is a separate
identity. Rust OTLP metrics carry their constant `cluster_id` as resource
`space.cluster.id` as well as the existing `cluster_id` point attribute. They
never substitute it for an absent or configured Kubernetes name. Existing
queries on `cluster_id` and native DogStatsD wire tags are unchanged. Queries
on `k8s.cluster.name` must use the configured Kubernetes name, not the platform ID.

## Endpoints, protocol, and cadence

Signal-specific settings win over shared ones when nonblank:
`OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` and `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`
over `OTEL_EXPORTER_OTLP_ENDPOINT`, and the `..._PROTOCOL` pair the same way.
Headers are the exception and have no precedence at all; see below.

Every producer — Rust metrics, Rust traces, and the Go shim — applies one
endpoint rule. An endpoint must:

- parse as a URL;
- use the plaintext `http://` scheme;
- name a host;
- embed no credentials;
- use a port between 1 and 65535 if it gives one — an empty `http://host:` is
  rejected, as is a port that is not a number or is out of range;
- carry no query or fragment, not even an empty `?` or `#`;
- carry no path, though a bare `/` is allowed and means the same as none.

The path restriction is worth checking before an upgrade. OpenTelemetry's
`http/protobuf` convention puts the signal in the path, so an address such as
`http://collector:4318/v1/metrics` is a natural thing to have configured. The
gRPC profile reads only the host and port, so that path used to be accepted
and then ignored. It is now rejected at startup with the reason.

| Setting | Metrics | Traces |
|---|---|---|
| endpoint | required, no default | defaults to `http://localhost:4317` |
| protocol | `grpc`, any case, blank means `grpc` | same |
| headers | every header variable must be unset or blank | same |

The trace default only works if a receiver is listening in that process's
network namespace. Neither signal has a TLS or header option: the profile is
plaintext to a local receiver, and that receiver owns outbound credentials.

Headers are the one setting with **no precedence**. A nonblank
`OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_EXPORTER_OTLP_METRICS_HEADERS` or
`OTEL_EXPORTER_OTLP_TRACES_HEADERS` is rejected on its own; a signal-specific
one does not override the shared one, because the SDK would read both and send
whichever it found over plaintext.

`OTEL_METRIC_EXPORT_INTERVAL` sets the metrics collection cadence in
milliseconds and defaults to 10000 in both languages. A value that is not a
positive whole number of milliseconds fails startup instead of exporting on a
cadence nobody chose. Traces are batched by the OpenTelemetry SDK's own
`OTEL_BSP_*` settings, and `OTEL_TRACES_SAMPLER` applies as usual.

`OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE` selects the Rust services'
metric temporality: `cumulative`, `delta` or `lowmemory`, in any case, with the
per-instrument meaning the OpenTelemetry specification gives them. Unset or
blank means **delta**, not the specification's cumulative default; see
[Collector requirements](#collector-requirements). Any other value fails
startup the same way a bad cadence does. sandbox-manager forwards the setting
to the host sidecars it launches, and the guest filesystem worker inherits its
launcher's. The Go shim does not read it: its own metrics are always delta.

## Trace filtering

`SPACE_TRACE_FILTER` selects which spans are recorded, in `tracing`
`EnvFilter` syntax, independently of the log verbosity in `RUST_LOG`.

Unset or blank means one `RUST_LOG`-derived filter governs log records and
spans together, evaluated once for the whole subscriber. Setting it opts into
per-layer filtering, where `RUST_LOG` governs log records and
`SPACE_TRACE_FILTER` governs spans — more control, and one filter evaluation
per layer. An unparsable value fails startup, and the message names the
setting without repeating the directives, which can contain field values.

The connection-pool acquire target stays enabled either way, because its
events also feed the pool-acquire metric, and SQLx's slow-acquire warning
reaches logs at any `RUST_LOG` because it is the only per-pod signal that a
pool is saturated.

Enabling that target does not force the span. Whichever filter is the trace
selection is asked before a span is exported — `SPACE_TRACE_FILTER` when it
is set, `RUST_LOG` when it is not — so `sqlx::pool::acquire=off` suppresses
the span while the metric keeps recording, and a span or field directive
elsewhere in the filter does not cancel that. An enclosing span being traced
is not permission either: the rule for the acquire target decides.

Both database exports resolve their parent span through that same filtered
view, so a span the filter kept for logging alone never becomes the parent of
a detached trace.

Two things hold only with `SPACE_TRACE_FILTER` set, because they need a filter
that governs spans alone. The bridge keeps seeing spans that carry a
`db.system` field whatever the filter excludes, so the pool metric knows which
driver an acquire came from; and a rule more verbose than the forced admission
— `sqlx::pool::acquire=trace` — applies.

Unset, neither holds, as neither did before trace selection was separated. The
single filter caps that target at `info`, since the forced admission replaces
a rule for it rather than widening it. And a `db.system` span that `RUST_LOG`
hides leaves an acquire classified as PostgreSQL, so at `RUST_LOG=error` a
SQLite migration pool's wait is counted in the PostgreSQL pool metric. Set
`SPACE_TRACE_FILTER` if that distinction matters to you.

Sidecars and guest workers inherit `SPACE_TRACE_FILTER`, so a child exports the
same span set as its parent.

## Untraced background traffic

Some calls repeat every few seconds and almost always succeed, and a root trace
for each would outnumber every request's. They are left untraced, whatever the
filter:

- `grpc.health.v1.Health` calls made outside a traced request: on the client,
  with no traced span current; on the server, with no trace context from the
  caller. A health check a request makes, such as a wake path's capability
  probe, keeps both spans.
- GET requests for `/health`, `/healthz`, `/readyz` and `/livez`. Probes report
  their own result. The data plane keeps every request to a sandbox host
  traced whatever its path: a sandbox app's `/health` is the sandbox's own
  traffic.
- A `grpc.client.connect` made while no traced span is current, that is a
  background dial, records a span only when it fails, as a root carrying the
  error. A dial inside a traced request is that request's child, as before.
- A Kubernetes read (`get`, `list`, `watch`) made while no traced span is
  current records a `kubernetes.client` span only when it fails: an error, an
  error status, a response body that fails, or a call dropped before its body
  completes, as by a caller's timeout. A single-object `get`'s 404 is an
  existence check's answer, and a watch its consumer drops has not failed. The
  span opens when the failure is known and carries the call's latency as
  `k8s.duration_ms`. Writes keep their spans, because a write is a change.
- The cluster-controller's leadership lease records `kubernetes.client` spans
  only for failed calls, renewals included; a 409 on its create or replace is a
  lost race, not a failure. A tick that acquires or loses leadership records
  `leader_election.change`.

Other gRPC calls made while no traced span is current, such as periodic
polls, keep their spans so APM stats still count them, but start no sampled
trace. The client span records `untraced_caller` and takes as its parent a
fresh unsampled context that nothing records, so both samplers record it
without sampling it, and the call propagates that unsampled context to its
server, whose spans are recorded unsampled too. The native Datadog sampler
gives such spans the auto-reject priority; under OTLP the wrapped sampler
records every span whose parent was not sampled unsampled, whatever
`OTEL_TRACES_SAMPLER` selects, Kind's `always_on` included. A failed call
still reaches the backend: the Datadog exporter keeps a rejected chunk that
contains an error for the Agent's error sampler (a sampling rule's user reject
would drop it), and under OTLP an unsampled span is exported only when it
failed. Such a span's parent is the unrecorded context, so it heads its trace.
The shim does the same for its calls outside any shim operation, such as
containerd relaying kubelet's stats polls: it sends a fresh unsampled context.
Both mark that context with the `tracestate` member `space=untraced`, which its
descendants carry across services. Work that follows such a call, such as a
job, a reconcile ref or a detached task, does not save it as its origin, since
no request was sampled out, and is sampled as a root of its own. The member
counts only on an unsampled context: a sampled one is saved whatever its
`tracestate` carries.

## gRPC client span status

A `grpc.client` span that ends in a non-OK status is marked ERROR, except for
an answer the call expects: a readiness poll's FAILED_PRECONDITION, a guest
file or process operation's application status, and a code the caller marks
on that one call with `ExpectedGrpcStatus`. A marked call records the code in
`space.grpc.expected_status` whatever the answer. net-gateway marks its policy
pulls PERMISSION_DENIED until sandbox-manager has registered it: a pull sent
before the owner's first control call, within ten seconds of launch, and short
of the last pending attempt. A marked pull's refusal is always retried; the
refusal that ends the wait is still an ERROR span. sandbox-manager marks its
route identity and verification-key pushes UNIMPLEMENTED, the answer of a
net-gateway launched from a binary older than those RPCs, and counts that
answer as the push's `unsupported` outcome. Platform codes such as UNAVAILABLE
and INTERNAL stay errors even when marked.

## gRPC client balancing

A client that balances over a Service's discovered pods, and a client that
rotates aged connections, report:

| Metric | Type | Tags |
| --- | --- | --- |
| `grpc.client.lb.endpoints` | gauge, ready pods the client balances over; sent on each change and every 10 seconds | `service` (the peer), `pod_name` |
| `grpc.client.lb.fallback` | gauge, 1 while the client serves through the Service address; sent on each change and every 10 seconds | `service`, `pod_name` |
| `grpc.client.connection_rotation` | counter | `service`, `outcome` (`rotated`, `dial_failed`), `pod_name` |

`pod_name` is the reporting pod, from `SPACE_K8S_POD_NAME`, else `HOSTNAME`
inside Kubernetes, and is omitted otherwise. It matches the Datadog
Agent's key, so these series join `kubernetes.*` metrics and pods that share
a node stay separate. The 10-second re-send matches the Agent's flush, so a
steady client has a sample in every window. It stops with the balancer, and
pauses while the balancer is not taking endpoint changes, so a gap means no
balanced client, a stuck balancer, or a dead process.

## S3 client spans

Every S3 operation SPACE issues through the shared S3 HTTP client, the object
store's and those of snapshot storage and the runtime manager's kernel source,
gets one `s3.client` span named `S3.<Operation>`. It covers the operation's
retries and backoff; `s3.attempts` counts the requests, and each failed attempt
is logged and counted where the client tracks attempts. The span carries
`s3.outcome` (`ok`, `not_found`, `error`, `abandoned`), `http.status_class` of
the last response, and `s3.request.bytes` and `s3.response.bytes` when the
messages declare a length. `not_found` is reserved for a `HeadObject` or
`GetObject` 404, an existence check's answer, and keeps status OK; any other
operation's 404 fails it. A failure sets status ERROR and records why as
`s3.failure_kind`, from a fixed set (`transport`, `connector_timeout`,
`timeout`, `throttled`, `http_5xx`, `access_denied`, `not_found`, `http_4xx`,
`service_error`, `abandoned`, `no_result`, `other`), which is also its status
description; the SDK's and the server's error text, which can quote a key, is
never recorded. No bucket, key, upload id or range is recorded either. A
ranged download's chunk keeps its own `S3.GetObject.range` span, which covers
reading the chunk's body as well, so each chunk shows that span with this
request span inside it.

## Datadog trace chunks

The native Datadog tracer sends the spans a process records for one trace as a
chunk. SPACE leaves partial flush off, so a chunk is sent when the process's
count of the trace's open spans reaches zero, and a span is top-level when its
parent is not in its chunk or belongs to another service. A count that reaches
zero early sends the chunk early: every span of the trace that ends afterward
arrives in a chunk of its own, as a top-level span with its own trace metrics,
and need not carry the trace's sampling decision. OTLP backends assemble spans
by ID and show the same trace intact, so this shows only on the native path.

Spans are parented so that each request is counted once in each process it
reaches:

- A request's server span is the only span parented on the caller's
  extracted context. Handler spans are ordinary children of the server span,
  created in its scope; a handler never extracts the caller's context again.
- Work that outlives the request, or is saved and run later, starts a new root
  with a span link to the context that started it.
- A job its submitter waits for runs as a child of the waiting span, through
  `BackgroundWorker::submit_and_wait`. Any other job is a linked root.
- A public operation saves the `traceparent` of the request that created
  it, and each claimed attempt runs in the cluster controller as a fresh
  `public_operation.execute` root, a consumer span with one link to that
  request. It is not a child of the request: operations that share one
  caller's trace run concurrently in the dispatcher, where the native Datadog
  tracer would split that trace, and an operation retried for as long as its
  admission keeps it waiting would grow the request's trace without bound. A
  request's operations are found by `origin_trace_id` (the request's trace
  id), `operation_id` or `sandbox_id`, or through the link; they are not
  inside the request's trace. The executor's work and its node calls are
  children of the attempt.
- Reconciliation is fan-in: one pass applies refs that many writers queued.
  Each ref saves its latest writer's `traceparent`, except that an unsampled
  writer never replaces a sampled one, and a pass is a root that links to the
  saved contexts of the refs it claimed.
- Each `shim.create` joins its Pod's annotated context; invalid/missing context
  starts a plain root. Kubelet retries intentionally grow the same trace,
  distinguished by `task_id`. Teardown still links to its task's create.

The shim's teardown spans, `shim.kill` and `shim.delete` with their
`shim.sbxmgr.teardown_release` child, wait at most 45 seconds for sbx-manager
to make a generation-fenced execution's suspend durable, remote upload
included. A wait that ends while sbx-manager still answers `PENDING` is the
retry containerd needs, not a failure: the task keeps running, and those spans
end with unset status and `teardown.release=pending`. Every other outcome stays
an error: a refusal, including one that arrives as the deadline passes, an
unknown outcome, or a deadline before any `PENDING`. The
`space.shim.operation.error` counter still counts a pending wait under
`step:prepare_teardown_suspend`, so it counts every retried release. Watch a
prolonged suspend through how long one sandbox's teardown spans keep recording
`teardown.release=pending`, or through pods stuck `Terminating`, rather than
through span errors. A pod held because its sandbox was quarantined after an
interrupted suspend doesn't recover by waiting; see
[A sandbox quarantined after an interrupted suspend](troubleshooting.md#a-sandbox-quarantined-after-an-interrupted-suspend)
for the alert and the operator's discard delete.

A root that links to the context that caused it records that context's trace
id as `origin_trace_id`, since a link is not searchable, and whether it was
sampled as `origin_sampled`. Its sampling follows that origin: it is kept when
any origin it links to was sampled and dropped when none was, so a kept
request keeps the work it caused. A root with no origin keeps the configured
sampler. Under OTLP the sampler that `OTEL_TRACES_SAMPLER` selects is wrapped
to read the links of a root that records `origin_sampled`. The shim's wrapper
also makes every span with a parent follow it, sampled or recorded unsampled,
so a sampler that is not parent-based, such as Kind's `always_on`, cannot
sample the children of a dropped `shim.create` and send their sampled
`traceparent` on. The native Datadog samplers do not read links, so two
sampling rules on `origin_sampled`, ahead of the ones
`DD_TRACE_SAMPLING_RULES` configures, keep (`1.0`) or drop (`0.0`) such a
root. The Rust services and the shim apply the same rules to their linked
roots. A root linked without `origin_sampled` keeps the configured sampler on
both paths. A root links to at
most eight origins, sampled ones first, so one with any sampled origin always
links it and is kept. Datadog's rate limit (`DD_TRACE_RATE_LIMIT`) still
applies to a kept root, and sampling rules sent
by Remote Configuration replace the whole list, these two included.

A node-ctl `node_ctl.pass` root covers one claim of cluster reconcile refs,
from a trigger or the 60-second timer (`cause`). It exists only for a claim
whose refs saved trace context, which it links to sampled first, then in the
order the claim picked the refs (longest queued first), at most eight,
counting the rest in `links.dropped`; it parents the claim's facet
`node_ctl.reconcile` spans and completion RPC, and records `refs` and
`failed`. A claim of refs that no traced writer queued is background work and
gets no root, unless it fails: whether it fails is known only once it has run,
so a childless `node_ctl.pass` reports the failure afterward. A tick that
claims nothing emits nothing.

When a full publish of the node's state (sandbox inventory, template
inventory or node status) never reaches internal-api or loses its transport
(a refused or failed connect or TLS handshake, no endpoints, or a lost
connection, as node-ctl's client reports it), node-ctl retries the facets
that failed within seconds rather than at the next tick, with jittered
backoff from 1 s to a 16 s cap. Every status internal-api answered waits for
the next tick, whatever its code or message, `Unavailable`, `Unknown` and a
database error included, and so does a stream internal-api reset, a handler
panic included, so a struggling dependency behind internal-api does not draw
retries from every node. A client deadline, a bearer token that failed to
attach, or a node-local collection failure also waits for the next tick. A
retried dial that fails costs internal-api nothing, and a retried TLS
handshake that fails costs it at most the handshake, since internal-api
terminates TLS itself.
While publishes cannot reach internal-api, retries add up to 10 retry passes
in a node's first minute of failure and at most 8 a minute once the backoff
reaches its 16 s cap. Each pass sends one `PublishNodeState` per failing
facet, up to three. Ticks and dirty-driven publishes run on top of that.
Each failed attempt still logs `outbound facet sync failed`, now with `pass`
(`scheduled` or `retry`). Scheduling a retry logs `outbound publish failed;
retry scheduled` (`failed_passes`, `retry_in_ms`, `facets`). The pass that
leaves nothing to retry logs `outbound publish recovered; back to the tick
cadence` when every retried facet has since settled (published in full, or
skipped because its outbound sync is disabled or no cluster is configured),
or `outbound publish failed in a way a retry cannot fix; back to the tick
cadence` (`facets`) when some retried facet then failed in a way a retry
cannot fix and has not settled since. Every `reconcile.run` and `reconcile.run.duration_ms` point
from a retry pass carries `trigger:node_ctl_retry` instead of
`trigger:node_ctl`, including the due dirty refs that pass also publishes, so
`trigger:node_ctl` no longer counts those; `reconcile.run.items` has no
`trigger` tag and counts both. The pass's `node_ctl.reconcile` spans record
`pass:retry`.

The cluster-controller's warm-pool reconciler runs each pass, every five
seconds on the leader, under a `warm_pool.pass` root. No request causes a pass,
so it links to nothing and the configured sampler decides it. That is one
root trace per pass, 720 an hour, which under native Datadog counts against
the Agent's sampling budget with the node's other traces. The root parents the
pass's Postgres, Kubernetes and sandbox-manager calls and every line it logs,
records `configs` and `failed_configs`, and is an error when the pass fails,
its autoscale step fails, or any config does not reconcile. A failed autoscale
step does not fail the pass: it logs a WARN, `warm_pool.reconcile.autoscale`
counts it as `failed`, and the pass still reconciles the stored configs. The
pass logs one summary, `warm pool reconcile completed` (`warm pool reconcile
failed` at WARN when the pass fails), with `autoscale_result` (`ok`, `partial`
or `failed`), `reconciled_configs`, `failed_configs` and each per-config stage's
`<stage>_result`, longest `<stage>_duration_ms` and `<stage>_failed_configs`. The per-stage `warm pool: stage start` and `warm
pool: stage done` lines are DEBUG; a failed stage still logs `warm pool: stage
done` at WARN with its config and error.

Every asynchronous root records the `sandbox_id` of the sandbox it works on:
an operation's target, a job's subject, a detached task's sandbox. A pass
records `sandbox_id` when its refs name one sandbox, and `sandbox_ids`, a
comma-separated list of at most sixteen, whenever they name any, with the
rest counted in `sandbox_ids.dropped`.

Each asynchronous root also names its Datadog operation, so it has its own
APM series: `public_operation.execute`, `job.<kind>`, `node_ctl.pass`,
`warm_pool.pass`, `sbxmgr.detached`, `netgtw.startup` and
`leader_election.change`. An internal span that names
none falls back to the operation `internal`, shared by every such span of the
service.

One case remains that SPACE cannot fix. datadog-opentelemetry 0.5.2 counts no
span whose parent is remote when the process already has that trace open
(`TraceRegistry::register_local_root_span`), yet that span's end still lowers
the count. Two requests of one trace that overlap in one process, concurrent
calls or a call back into a process whose request is still open, therefore
still fragment under native Datadog until the tracer counts that span.

A change to span parenting, propagation or the trace exporter is validated by
a Fake Intake capture in Datadog mode
(`SPACE_KIND_TELEMETRY_MODE=datadog SPACE_KIND_DATADOG_MODE=fakeintake`) of a
sandbox lifecycle; see
[the Kind capture](../infra/space/kind/README.md#datadog-optional). The check
is bounded by the traces that window produced. It fails when the capture holds
no SPACE trace, or when a span other than a server or consumer span has its
parent in another process, or shares the remote parent of a request span in
its own process: SPACE parented work on remote context. It reports, without
failing, each service's chunks split by the upstream miscount above. A span
parented on context its own process saved looks the same in the chunks, so
the split report, not the failure, shows it. A capture whose workloads export
traces any other way is not checked.

## Datadog addresses

The native paths keep their existing defaults. DogStatsD goes to
`DD_AGENT_HOST`, defaulting to `127.0.0.1`, on `DD_DOGSTATSD_PORT`,
defaulting to `8125`; the Go shim also accepts a Unix socket path. Native
traces use the Datadog tracer's own defaults.

`scripts/space-cluster-smoke.py` is the exception: it has no default host and
sends no DogStatsD metrics at all unless `DD_AGENT_HOST` is set.

The smoke runner is also **warn-only**. It checks the selected sink's settings
before the suites run and prints what is wrong, but a telemetry problem never
changes the verdict a run reports — the suites decide that, and losing the
run's metrics is not a suite failure. It exports **once**, at the end, rather
than on an interval, so there is no cadence to configure.

### Restricted tag configurations

A Datadog organization can limit which tags it keeps or makes queryable for a
metric, for example with an explicit per-metric tag configuration. A tag that
configuration does not list is still sent but cannot be grouped or filtered
on. That applies to tags added after the configuration was written, including
the `reason` on `template.gc.tick` and `template.gc.tick_duration_ms` errors,
the `hash` on `template.fetch.error`, and the `error_kind` on
`template.build.latency_ms`, `template.build.step.latency_ms` and
`snapshot.restore.failed`, the `fault` on `gateway.tcp.connection`, the
`io_kind` on `gateway.tls.connection_error` and `gateway.tls.handshake`, the
`certificate` on `gateway.tls.handshake`, the `pod_name` on
`grpc.client.lb.endpoints`, `grpc.client.lb.fallback` and
`grpc.client.connection_rotation`, and the `error_reason` on
`sandbox.api.latency_ms`, `sandbox.api.request_error` and
`public_api.response`. Add them to the
metric's tag configuration before relying on them; series without them are
unaffected.

## Go runtime metrics

With `SPACE_METRICS_SINK=otlp`, the shim also exports Go runtime metrics under
OpenTelemetry's standard `go.*` names, to the same endpoint and resource as its
own metrics but from a separate provider with cumulative temporality.
[Select shim telemetry](installation.md#shim-telemetry-selectors) lists the
instruments.

That set is narrower than Datadog's runtime metrics v2, which also reports GC
cycle counts, GC pause distributions, CPU time by class, and mutex wait time.

`go.schedule.duration` arrives as a cumulative explicit-bucket histogram
rather than following the sink's delta exponential profile; see
[Collector requirements](#collector-requirements). Its `Sum` is the
instrumentation's own lower-bound estimate, each observation counted at its
bucket's lower boundary, so an average derived from it reads low by up to one
bucket width. Quantiles from the bucket counts do not have that bias.

Because the two routes have different owners — the OTLP metrics sink and the
native tracer — mixing the selectors has consequences worth knowing:

- metrics `otlp` with traces `datadog` or `auto` reports runtime data twice,
  since the tracer keeps sending `runtime.go.metrics.*` to the Agent;
- metrics `datadog` with traces `otlp` or `off` reports none of it, since the
  OTLP route is inactive and the tracer that would otherwise report it is not
  running.

## Logs

Logs are not an OTLP signal here. Every producer writes to stdout or stderr
and the collection path is whatever reads a container's output. Rust services
emit structured records carrying the resolved service name and honor
`SPACE_LOG_FORMAT`. A JSON record written inside any span with a valid trace
context, sampled or not, also carries the W3C `trace_id` and `span_id` of the
nearest such span as lowercase hex, under every trace exporter; the
Datadog-reserved `dd.trace_id` and `dd.span_id` are not written. A process
outside Kubernetes defaults to plain text, so the host runtime-supervisor's
systemd unit sets `SPACE_LOG_FORMAT=json` and its journal lines are the same
JSON records; the per-sandbox net-gateway and spaced-host it launches share
its journal stream and are launched with JSON too. The Go shim writes plain `[space-shim]` lines to stderr
and the smoke script writes plain lines too; neither attaches a service,
environment, or version, so a log pipeline that needs those must add them from
pod metadata.

Rust attribution follows one process-wide `AttributionPolicy`, selected from the
resolved metrics sink and trace exporter before logging is installed. Native
Datadog selects `Legacy`, including automatic selection in builds with both
features even when an OTLP endpoint is configured. If either destination is
native Datadog, shared logs and spans retain Legacy attribution. Otherwise an
OTLP destination selects `Otel`; processes with both signals off retain Legacy.
Exporter connection failure does not change this choice.

In Legacy mode, explicit JSON event `service` values retain their original
precedence over the emitting process. Shared gRPC diagnostics and connection
spans retain their original `service` field. No `peer.service` or `service.role`
is synthesized. Native Datadog logs, span names/attributes/resource identity,
and DogStatsD output are unchanged, so Datadog queries need no migration.

In OTLP mode, JSON root `service` identifies the resolved emitting process.
Shared gRPC diagnostics and connection spans use `peer.service` for the
destination. An unequal legacy event `service` becomes `service.role`, with an
explicit role taking precedence. Only OTLP queries need these attribution
changes. Other explicit fields retain their existing precedence. OTLP metric
logical-service tags use `service.role` independently of the trace destination;
native DogStatsD tags are untouched.

Before shared initialization, caller-owned logging uses Legacy without caching
that fallback, preserving the historical Datadog-default behavior while allowing
later OTLP initialization. Legacy is a migration bridge for production Datadog
continuity; remove it after native Datadog consumers migrate.

## Net-gateway TCP connections

`gateway.tcp.connection` counts one point for every TCP connection that reaches
the net-gateway's per-connection handler. Every point carries the same three
tags:

- `status`: `cancelled`, `rejected`, `relayed`, `handled` or `relay_failed`.
- `detail`: the bounded detail within `status`, such as `connect` or
  `transfer` under `relay_failed`.
- `fault`: on `status:relay_failed,detail:transfer`, what failed first: the
  relay leg and operation, an unattributed relay failure, or a reserved-DNS
  exchange; `none` on every other point.

| `fault` | Meaning |
| --- | --- |
| `guest_read`, `guest_write`, `guest_flush`, `guest_shutdown` | The first failing socket operation in a pass-through relay was on the guest leg. |
| `origin_read`, `origin_write`, `origin_flush`, `origin_shutdown` | The first failing socket operation in a pass-through relay was on the destination leg. |
| `relay_io` | A pass-through relay failed without recording a failing leg. Not expected. |
| `reserved_dns` | A reserved-DNS-over-TCP exchange failed: the resolver returned an empty reply, or writing the reply to the guest failed or timed out. No relay ran, so no leg is named. |
| `none` | Every other outcome, including connect-phase failures. |

`fault` records the first failing leg and operation the relay observed, not
which peer caused the failure. A destination that stalls can make the guest
time out and reset, which reads as `guest_read`. Splitting
`gateway.tcp.connection{status:relay_failed,detail:transfer}` by `fault`
separates guest-leg from destination-leg failures. A Datadog organization with
a restricted tag configuration for this metric must list `fault` before it can
be grouped or filtered on; see [Restricted tag configurations](#restricted-tag-configurations).

### Known-egress logs

The net-gateway names failed flows to the exact domains it was launched with
(`--known-egress-domain`). A DNS query matches by its query name and a TCP flow
by its TLS SNI, so only TLS flows whose SNI names a configured domain are logged.
Plaintext and host-bound HTTP flows, and reserved DNS over TCP, carry no SNI:
they are counted only by `gateway.tcp.connection`, not logged here. These
events use the log target
`pplx_space_net_gateway::known_egress` and carry `sandbox_id`,
`original_dst_port`, `destination`, `protocol` and `reason`.

- ERROR `failed to connect to known egress destination`: every failed matched
  DNS query or TCP flow except a pass-through transfer failure. That covers
  rejections and failed connects. It also covers inspected TLS/HTTP failures,
  including those after the upstream connected.
- INFO `known egress destination failed an established connection`: a
  pass-through relay that connected and then failed first on the destination
  leg, or without a recorded leg (`fault:relay_io`).
- DEBUG `guest side failed an established known egress connection`: a
  pass-through relay that connected and then failed first on the guest leg.
  These events are visible only when the gateway's log filter enables DEBUG
  for that target.

The INFO and DEBUG events add `fault`, with the same pass-through values as
the metric tag above. Each of these failures is also counted by
`gateway.tcp.connection{status:relay_failed,detail:transfer}`, with the same
`fault`, so no log level is needed to count transfer failures.

## Firecracker and guest diagnostics

Firecracker and the guest's spaced write nowhere a collector reads, so
sandbox-manager reads what they produce on its node and re-emits it.

Firecracker writes a metrics flush every 60 seconds to a FIFO node-manager
creates in its jail (see [VMM output pipes](#vmm-output-pipes)). Firecracker opens it non-blocking, so a flush the reader
has not drained is dropped and counted rather than stalling the VMM. These
node-wide metrics carry no sandbox id:

| Metric | Type | Tags |
| --- | --- | --- |
| `sandbox.firecracker.errors` | counter | `component` (`block`, `net`, `vsock`, `vcpu`, `vmm`, `seccomp`, `signal`), `error` (the Firecracker field) |
| `sandbox.firecracker.block.mean_latency_ms` | timing, one sample per sandbox and flush with block requests | `op` (`read`, `write`) |
| `sandbox.firecracker.operation.duration_ms` | timing, once per VM pause, resume, snapshot load or create a flush reports | `operation` |
| `sandbox.firecracker.metrics.flushes` | counter | `outcome` (`parsed`, `unparsable`, `oversized`) |
| `sandbox.firecracker.telemetry_dropped` | counter, flushes or log lines Firecracker could not write | `stream` (`metrics`, `log`) |
| `sandbox.vm.diagnostics` | counter, forwarded Firecracker ERROR lines and guest WARN and ERROR diagnostics | `source` (`firecracker`, `guest`), `level` (`warn`, `error`), `outcome` (`logged`, `rate_limited`, `dropped_in_guest`) |

The `error` values are listed in
`crates/l40_api/sbx/mgr/vm/diagnostics/src/metrics/sandbox/vm.rs`.
Firecracker's flow-control counters (`block` `no_avail_buffer`, `net`
`no_rx_avail_buffer` and `no_tx_avail_buffer`) are not among them: they count
times the guest had not yet posted a buffer, which the device retries, not
failures. Nor is `signals` `sigpipe`: Firecracker raises SIGPIPE when it writes
guest vsock data to a host peer that has gone, and `vsock` `tx_write_fails`
counts that write once.

Firecracker's ERROR log lines are re-logged by sandbox-manager as
`firecracker error` with `sandbox_id` and the line in `firecracker_message`, at
most 20 in a burst and then one every 15 seconds per sandbox;
`suppressed_since_last` counts the lines skipped. A line can carry
guest-written values, so it is cut to 512 bytes and its control characters
are replaced. WARN, INFO and DEBUG lines are not forwarded; Firecracker warns
on every snapshot restore. `sandbox.vm.diagnostics` is therefore not emitted
with `source:firecracker` and `level:warn`. The watchdog's failure-time
evidence still includes the tail of Firecracker's log, WARN lines included.
The ERROR Firecracker logs when `GET /balloon` finds no balloon device is
expected, because node-manager reads the balloon before every snapshot pause,
so it is logged at DEBUG and not counted.

### VMM output pipes

A VMM thread that writes its log to the jail filesystem waits whenever that
filesystem does, which can stall the VM. Node-manager therefore mounts a
private tmpfs in each new jail and puts VMM output there as FIFOs: a managed
Firecracker launch gets its log and metrics FIFOs in `state/`, and a standalone
Cloud Hypervisor launch, whose `state/` holds snapshots, gets one FIFO in
`pipes/` for the launcher's output (its log and, with `Tty` guest console logs,
guest serial output). If node-manager cannot mount the directory or create
Firecracker's FIFOs, the launch falls back to `fc.log` or `console.log` in the
jail. Once `pipes/` is mounted, the Cloud Hypervisor launcher creates its FIFO
itself and fails the launch if it cannot.
Sandbox-manager reads the FIFOs, reattaching at startup, and keeps up to
64 KiB of each VM's output in memory for the watchdog's failure-time evidence.
It never re-logs Cloud Hypervisor output line by line, since the guest can
write it; watchdog evidence carries its tail only as `guest_console_tail`. A
full pipe drops new output, uncounted for Cloud Hypervisor. Output written before
sandbox-manager attaches or while it restarts waits in the pipe, up to its
capacity, for the next attach; a restart loses only the in-memory tail. A FIFO
it cannot open registers nothing, and the next attach of the same VMM process
retries.
Runtime-supervisor holds a read end of Firecracker's log FIFO until the launch
settles, so a launch that fails before Firecracker is ready still reports the
log's tail.

Mixed versions:

- With an older sandbox-manager, new launches' Firecracker logs and metrics
  are not read until it upgrades.
- An older runtime-supervisor refuses an output path under `pipes/`, so
  Cloud Hypervisor launches fail. Activate the matching runtime-supervisor
  before node-manager, or set `SPACE_NODEMGR_ACTIVATE_RUNTIME_SUPERVISOR_ON_START`
  so node-manager activates it before serving.
- Older node-manager cleanup already detaches `state/`, so rolling
  node-manager back removes Firecracker jails normally. It does not detach
  `pipes/`: a Cloud Hypervisor jail launched by this release fails removal
  with `EBUSY` until node-manager rolls forward or `<jail>/root/pipes` is
  lazily unmounted. Drain a node's Cloud Hypervisor sandboxes before rolling
  its node-manager back.

spaced records its own WARN and ERROR callsites (level, target, source file and
line, and a count), never message text or field values, which can carry a
user's command, path or output. The health probe drains them over the bridge's
`Ping` about every 24 seconds, and sandbox-manager logs up to four per drain as
`spaced guest diagnostic` with `sandbox_id` and `guest_level`, `guest_target`,
`guest_file`, `guest_line` and `guest_count`, at WARN whatever the guest's
level. The guest is tenant-controlled: the host decodes at most 16 KiB of a
`Ping` answer, reads at most 32 entries, clamps each count and bounds and
strips each string. What a restored guest had recorded happened in the
sandbox its snapshot came from: the guest discards it on a snapshot-restore
resume notice, and since a restore that ends paused sends none, sandbox-manager
also drops the first drain after every restore. A guest that predates the
field sends none.

## VM host memory

Sandbox-manager samples populated VM jailer cgroups every 30 seconds, including
paused VMs. These are host charges, not guest memory readings. The jailer
cgroup excludes sidecars. Missing or unreadable usage is not reported as zero.

| Metric | Type | Source |
| --- | --- | --- |
| `sandbox.cgroup.memory.current_bytes` | distribution | `memory.current`, total bytes charged to the VM cgroup |
| `sandbox.cgroup.memory.anon_bytes` | distribution | the `anon` field of `memory.stat`, when available |
| `sandbox.cgroup.memory.sweep_truncated` | counter | one increment when the sampling sweep hits its deadline before visiting every candidate |
| `sandbox.cgroup.memory.workingset_refault_file_per_sec` | distribution | per second: growth of `workingset_refault_file` in `memory.stat`, in pages |
| `sandbox.cgroup.memory.local_max_events_per_sec` | distribution | per second: growth of `max` in `memory.events.local`, the times the VM cgroup itself reached its `memory.max` |
| `sandbox.cgroup.io.read_bytes_per_sec` | distribution | per second: growth of `rbytes` in `io.stat`, counted per device |
| `sandbox.cgroup.memory.vms_with_max_events` | gauge | VMs sampled in the latest sweep whose `local_max_events` grew; 0 when no VM is resident and the sweep listed no jailer cgroup, and not emitted when no sampled VM had a comparable count, or when no VM is resident and the listing failed or still found jailer cgroups (as before startup recovery, or while a removed VM's cgroup directory is left behind) |

The rate distributions record one value per VM per sample: the counter's
growth divided by the time it covers, normally the 30 seconds since the VM's
previous sample, and longer for a VM a truncated sweep skipped. Neither a VM's
registration nor the previous sweep bounds when its cgroup's counters started:
cold start creates the jailer cgroup before it registers the sandbox, and a VM
that survived a sandbox-manager restart carries its lifetime counters. So each
sweep first lists the jailer cgroups in the sandbox parent cgroup, and a
cgroup's first sample counts its whole value from zero only when a listing
lacked it (or had another inode at that name), over the time from the start of
the latest such listing to the end of the sample's reads. That bound is kept
across later sweeps that list the cgroup without sampling it, such as
truncated sweeps, and across a failed listing. Otherwise, including at the
first sweep after a restart, the first sample is a baseline and records
nothing; so is the first sample of a cgroup first listed, or first sampled, at
the sweep after a failed listing, when no kept bound covers it.
A VM whose jailer cgroup was recreated (its directory's device and inode
changed) between two samples counts the new cgroup's whole value from zero,
over the time from the start of the previous sample, when the cgroup it
replaced still existed, to the end of the new sample's reads. Values counted
from zero can therefore only understate the rate, as long as each listing is
complete, and a restored VM's first sample shows its restore-time reclaim when
it is counted from zero. Absence from a listing is taken as proof that the
cgroup did not exist yet, so a directory read that skips an entry while
another cgroup is removed would let an older cgroup's first sample count its
lifetime value and overstate that one rate, or, when that was the only jailer
cgroup and no VM is resident, report a gauge of 0 for one sweep. A VM that
leaves and returns with the same cgroup, which sandbox-manager keeps track of
until the cgroup directory is gone, grows from its last sample. A counter that
went backwards in the same cgroup records nothing for that interval. A counter
the kernel does not report, or `io.stat` when the io controller is not enabled
for VM cgroups, records nothing rather than zero. `io.stat` lists only devices
the cgroup has used and drops a removed device's line, so read bytes are
counted per device and a removed device subtracts nothing. A device whose
`rbytes` was missing or malformed at the previous sample is a new baseline.
I/O through a stacked device, such as device-mapper or a loop device over a
file on NVMe, counts once per layer.

These metrics cover only VM jailer cgroups. A sandbox's sidecar cgroup
(`sbx-<id>`) has its own `memory.max` and feeds the parent's hierarchical
`events{event:max}`, but no per-VM metric reports it.

Snapshot-restored guests use Firecracker's `File` memory backend, so their
clean guest pages are page cache charged to the VM cgroup, alongside host page
cache for buffered rootfs I/O. A VM whose `local_max_events` and
`workingset_refault_file` grow together is reclaiming and rereading its own
guest memory or rootfs cache under its own `memory.max`.

All distributions have only two sandbox-specific dimensions:

- `cgroup_limit_bucket` describes the configured host cgroup limit
  (`memory.max`), not requested guest RAM. The upper-inclusive thresholds
  are 1, 2, 4, 8, and 16 GiB plus the standard jailer memory headroom. For
  example, a 2 GiB VM with standard headroom has `1_to_2gib_plus_headroom`.
  Limits above the last threshold are `gt_16gib_plus_headroom`; uncapped
  and unreadable limits are `unlimited` and `unknown`, respectively.
- `age_bucket` is time since the sandbox row was created on the node, not
  time since the last VM start. The upper-exclusive buckets are `lt_1m`,
  `1_to_5m`, `5_to_15m`, and `15_to_60m`, followed by `ge_60m`.
  Unavailable ages use `unknown`.

`sandbox.memory.clamped` counts operations where a sandbox's requested memory
was cut to fit the node's limit, tagged with the `cap` that cut it (`node`, the
worker's guest maximum, or `sandbox_config`, `max_memory_mib` in `sandbox.toml`)
and the `operation` that applied it. `start` is a cold boot, counted once the VM
has launched with the clamped guest RAM and host cgroup limit; a snapshot
restore keeps the memory it was taken with and is not counted. `update` is a
live resize, counted once node-manager has applied the clamped host cgroup
`memory.max` limit (guest RAM stays at its launch size). A start or resize that
fails first counts nothing. Sandbox-manager logs each clamp at WARN — as
`clamped sandbox guest memory` for `start` and `clamped sandbox host cgroup
memory` for `update` — with the sandbox ID, requested and effective sizes,
`applied_cgroup_memory_mib`, and node limits.

`SPACE_API_MAX_SANDBOX_MEMORY_MIB` checks only explicit `memory_mib` requests.
If a create omits it, a template default above the worker's maximum can trigger
a clamp even when the API and worker limits match. A sandbox's stored size can
also predate a lower limit. Before alerting on every increment, check template
defaults and existing sandbox sizes. For unexpected clamps, compare the API
ceiling with each worker group's maximum and check whether the API ceiling
was raised before the workers were updated.

## Sandbox identity

Telemetry names a sandbox by one canonical value, its bare lowercase UUID
(`019d84bd-280d-7331-99c6-b63377f3a3a2`), in the `sandbox_id` span attribute
and JSON log field. A span for work on one sandbox carries it, in every
service that does such work: space-api's request spans for a sandbox route
and the cluster-controller's create operation, node-api's sandbox RPCs,
sandbox-manager and node-manager operations, volume-manager jobs and RPCs for
a sandbox subject, and every RPC a sandbox's net-gateway serves. A Rust
service's JSON log line written inside such a span carries the same field,
unless the event sets its own.

A lifecycle request's entry span carries it too, not only its children, so a
search by `sandbox_id` finds the request itself: space-api's `http.server`
span for a sandbox route or a create, and the `grpc.server` span of
node-api's and sandbox-manager's lifecycle RPCs (create, start, wake, stop,
delete, suspend, pause, resume, kill, rollback and pool adoption). A create
that names no sandbox records the one it allocated when it returns.

Two other spellings remain where they are part of a contract, and convert by
prefix:

| Where | Spelling | To the canonical value |
| --- | --- | --- |
| Native API ids, public operations' `target_id` | `sbx_<uuid>` | drop `sbx_` |
| Volume-manager `subject_id`, `job.subject_id` | `sandbox:<uuid>` | drop `sandbox:` |

A fork operation's `target_id` names the source sandbox by its bare UUID, or
by `sbx_<uuid>` once `SPACE_FORK_PUBLIC_TARGET_ID_ENABLED` is on; dropping a
leading `sbx_` gives the canonical value either way. The reverse conversion
prefixes `sbx_`; in a shell, `${id#sbx_}` gives the canonical value.

## Request identity

Every HTTP server span, `http.server`, in space-api and the data plane carries
the request's `request_id` when it has one. A caller-supplied id is the first
non-blank of `x-request-id` and `x-correlation-id`, accepted only as at most
128 bytes of `[A-Za-z0-9._:-]`; anything else is dropped. The native API
returns that id in `x-request-id`, or, when the caller sent none or one that
was dropped, a fresh `req_<uuid>` it records instead. gRPC server spans apply
the same rule to their `request_id`. A JSON log line written inside the
request inherits it, as it does `sandbox_id` and a public operation's
`operation_id`. To follow a request into the work it caused, use its trace
ID: the response's `traceparent` names it, log lines carry it as `trace_id`,
and linked roots, an operation's attempts included, record it as
`origin_trace_id`.

Each HTTP response also carries a W3C `traceparent` header naming its
`http.server` span, so a client can report the trace ID of any request it
made. The header holds only the version, trace ID, span ID and sampled flag;
it is absent when traces are off, and a proxied sandbox service's own
`traceparent` is passed through unchanged.

## Native 4xx error reasons

For a Native API 4xx, SPACE records a bounded `error_reason` saying why it was
refused, so a 400, 409 or 412 can be broken down without logs. It is
telemetry only: the response body and its error envelope do not carry it. The
`http.server` span records it as `space.error_reason`, next to
`space.response_origin` and `space.response_kind`. The space-api route metrics
`sandbox.api.latency_ms` and `sandbox.api.request_error` carry it as the
`error_reason` tag on 4xx samples only, and so does the `public_api.response`
counter, which space-api and the data plane both emit. Other statuses carry
neither.

The value is one of a closed set and never holds a path, ID or message. A 4xx
whose cause SPACE cannot name structurally reports `other`.

| Value | Cause |
| --- | --- |
| `path_is_directory` | Guest path is a directory where a file is needed (EISDIR) |
| `not_a_directory` | Guest path or a parent is not a directory (ENOTDIR, or a parent that exists as a file) |
| `not_empty` | Guest directory still has entries (ENOTEMPTY) |
| `cross_device` | Guest rename crosses filesystems (EXDEV) |
| `symlink_loop` | Guest path resolution met a symlink loop (ELOOP) |
| `exec_format` | Guest kernel cannot execute the file (ENOEXEC) |
| `path_refused` | Guest path is a FIFO, terminal or socket |
| `file_in_use` | Another guest process holds the file open or locked (Windows guests) |
| `storage_full` | Sandbox disk or quota is full (ENOSPC, EDQUOT) |
| `idempotency_key_expired` | Guest no longer holds the retried idempotency key's record |
| `idempotency_key_required` | Guest refused a mutation sent without an idempotency key |
| `outcome_unknown` | An earlier attempt with the same key was interrupted |
| `process_input_closed` | Process stdin is not enabled or is closed |
| `process_not_pty` | Terminal operation on a process without a PTY |
| `process_replay_expired` | Repeated process start whose process the guest no longer holds |
| `generation_mismatch` | Network policy `If-Match` generation, or the execution a timeout update observed, changed |
| `lifecycle_policy_changed` | Lifecycle policy changed while a timeout update applied |
| `lifecycle_policy_unsupported` | Timeout update on a sandbox whose lifecycle policy is not a single access-idle rule |
| `sandbox_terminal` | Timeout update on a deleting, deleted, failed, stopping or stopped sandbox |
| `sandbox_not_running` | Sandbox is at rest and the request may not wake it (409) |
| `other` | Any other 4xx |

The API derives guest reasons from what every guest version already sends:
reason metadata where the guest sets it, the errno at the end of the guest's
`io::Error` message (`... (os error N)`) on a FAILED_PRECONDITION, and the
guest's fixed refusal messages, which `pplx-space-guest-status` shares with
the API. Sandboxes on templates that predate a guest change report the same
values, with no guest update needed. Windows guests name only `file_in_use`
and `storage_full`; their other path refusals report `other`.

## Sandbox events and traces

A `space sandbox event` line (`event_stream` `space.sandbox`) is written
synchronously where the transition happens, so it carries `trace_id` and
`span_id` exactly when that code runs inside a traced span. Work a traced
request waits for runs in the request's span, so its events carry the
request's trace ID:

- node-manager's sandbox cleanup, which runs in a task the `CleanupSandbox`
  call that started it owns;
- sandbox-manager's lifecycle cleanup admission, which its RPC awaits.

Work that outlives the request runs under a root linked to it, which records
the request's trace ID as `origin_trace_id` and is sampled as the request was;
its events carry the root's trace ID:

- a sandbox-manager durable cleanup attempt is a `job.execute` root
  (`job.sandbox_cleanup`), never a child of its caller, since a caller such as
  Stop can stop waiting while the attempt runs. It links to the context saved
  with the job and to the traced caller waiting for it, if any. The first
  attempt, and one a caller waits for, is sampled as those origins were; a
  later retry still links to them but takes the configured sampler, through
  `link_root_to_origins_without_following`, so a job that keeps failing does
  not keep a trace every retry;
- sandbox-manager's cluster-deleted eviction teardown runs under
  `sbxmgr.detached` (`EvictClusterDeletedSandbox`), linked to the
  `EvictClusterDeletedSandbox` call: node-ctl gives that call a 10-second
  deadline and treats its expiry as an eviction still in progress, so the
  teardown can outlive it. A call from an untraced caller gets no root;
- a network-policy reconcile attempt that a traced request queued runs under
  `sbxmgr.detached` (`NetworkPolicyReconcile`), linked to the latest traced
  request that queued it since the previous attempt, except that an unsampled
  request's context never replaces a sampled one;
- a net-gateway that sandbox-manager launched from a traced request receives
  the launch's context as `TRACEPARENT`, and its startup events and first
  policy pull run under a `netgtw.startup` (`NetGatewayStartup`) root linked
  to it.

No root is created for events with no request behind them: the
network-policy reconciler's periodic sweep (every live sandbox once a minute)
and its retries; startup recovery, the inventory, cache and quarantine
reconcilers, cold-sandbox eviction and the snapshot scheduler; a cleanup job
no traced caller persisted, such as one startup recovery schedules; a
net-gateway the watchdog relaunched, its policy retries and rehydrations, and
its `network_path_stopped` at shutdown, which a signal causes. Their events
carry no trace ID, except those a callee writes while serving such work's
call, which carry the unsampled context of
[untraced background traffic](#untraced-background-traffic); work that
follows that context does not save it as its origin. Due auto-lifecycle
transitions keep their own `AutoLifecycle` root.

## Cargo features

Service and library manifests forward these features to observability:

- `otel`: neutral OpenTelemetry tracing, W3C propagation, and OTLP trace/metric
  exporters. It does not enable a Datadog SDK dependency.
- `datadog`: native Datadog traces and DogStatsD metrics. The native trace SDK
  uses the shared OTel pipeline, so this feature also enables `otel`.
- `datadog-otel`: deprecated alias enabling both, retained for one release.
  Select `otel,datadog` explicitly instead.
- `otlp-metrics`: metrics-only capability on the observability crate, for
  callers that do not need tracing.

For a neutral build, use `--no-default-features --features otel` on a service
that forwards the feature, and explicitly set `SPACE_TRACE_EXPORTER=otlp`
and/or `SPACE_METRICS_SINK=otlp`. Merely compiling `otel` does not opt in to
network export. Other workspace packages must not enable `datadog` in the
same Cargo invocation: Cargo unifies dependency features.

For example, the neutral library can be checked independently:

```sh
cargo check --locked -p pplx-space-observability --no-default-features --features otel
cargo tree --locked -p pplx-space-observability --no-default-features --features otel -e normal,build
```

## Image defaults

Both Rust image builders select `<package>/otel,<package>/datadog` for every
telemetry-enabled package, in their cache-preparation and final build steps:

| Build path | Packages built with telemetry |
|---|---|
| `docker/Dockerfile.rust-build-common`, node stack | Node API, internal API, node controller, node manager, builder, sandbox manager, spaced host, net gateway, template manager, volume manager |
| Same builder, separate runtime build | Runtime supervisor |
| Same builder, API / data plane / cluster controller stages | API, data plane, cluster controller |
| `docker/Dockerfile.rust-build-kind` | The same packages, including the separate runtime supervisor build |

The runtime image Dockerfiles consume those artifacts, and the incremental
Kind builder reads its feature list from `Dockerfile.rust-build-kind`. The
common builder's CLI-only `build-builder` stage has no telemetry features, so
those binaries export nothing. Go shim builds include both native adapters and
use no build tags (`//shim:containerd-shim-space-v2`).

Every shipped telemetry-enabled artifact therefore resolves `auto` to native
Datadog traces and DogStatsD metrics.

CI covers the rest of the matrix: workspace checks run `--all-features`, and
the observability crate is checked on its own with no features, metrics only,
neutral OTel, native Datadog, and the deprecated alias. The neutral dependency
graph is asserted to contain no Datadog SDK.

The Kind chart sets both naming schemes — `DD_ENV` and `DD_VERSION` alongside
`SPACE_ENV`, `SPACE_VERSION`, and `OTEL_RESOURCE_ATTRIBUTES` — so a Kind
cluster reports the same identity whichever backend its selectors choose.

## Supported OTLP topology

OTLP export is an explicit alternative to the native Datadog path. The supported
internal profile is **plaintext OTLP/gRPC to an in-cluster Collector**. The
Collector (or Grafana Alloy) owns HTTPS, backend credentials, and authentication
headers for its outbound connection:

```text
SPACE service ── plaintext OTLP/gRPC, TCP 4317 ──> in-cluster Collector / Alloy
                                                        │
                                                        └── HTTPS + authentication ──> remote backend
```

This uses the same local trust boundary as an in-cluster Datadog Agent. It does
not make an unauthenticated receiver safe to expose outside that boundary.
SPACE-side OTLP TLS and authentication headers are not supported by this
profile. A per-node Collector is not required or introduced here. These settings
select metrics and traces, not a new log-export path.

For a Rust binary built with `otel`, an example configuration is:

```sh
SPACE_METRICS_SINK=otlp
SPACE_TRACE_EXPORTER=otlp
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector.telemetry.svc:4317
OTEL_EXPORTER_OTLP_PROTOCOL=grpc
```

Replace the example Service name with the protected receiver in your cluster.
Leave `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_EXPORTER_OTLP_METRICS_HEADERS`, and
`OTEL_EXPORTER_OTLP_TRACES_HEADERS` unset. Configure remote-backend secrets only
on the Collector/Alloy side; do not put them in the SPACE endpoint URL either.

See [Endpoints, protocol, and cadence](#endpoints-protocol-and-cadence) for the
settings, their precedence, and the endpoint rule every producer applies.

### Collector requirements

SPACE's own metrics — the `space.*` families — export **delta** temporality
by default and **base-2 exponential histograms** (maximum 160 buckets, maximum
scale 8), with a 2000-series attribute cardinality limit per instrument.
Datadog's OTLP ingest accepts both as they arrive.

That profile is the sinks', not the pipeline's. The shim's Go runtime metrics
are **cumulative**, and `go.schedule.duration`, from the runtime
instrumentation's own producer, is an explicit-bucket histogram. A Collector
pipeline therefore sees both shapes on one connection and has to accept both.

A Prometheus-style backend does not. Convert in the Collector:

- delta to cumulative, with the `deltatocumulative` processor;
- exponential histograms to whatever the backend stores — Prometheus native
  histograms keep the resolution, and converting to explicit buckets loses it.

The conversion is lossy for sparse series. `deltatocumulative` keeps each
stream's running total in memory and forgets a stream that has been idle for
its `max_stale`. The next increment then starts a new total from that
increment alone, so a counter that ticks less often than `max_stale` reads
1 → 1 across two events, or drops 2 → 1 like a counter reset, and rate
queries undercount rare events.

A pipeline that stores cumulative data can avoid that state by having the
Rust services export cumulative, with
`OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE=cumulative`. Each process
then reports every stream's running total on every export, so a counter keeps
its count however long it idles and the Collector passes it through
unconverted. The cost is that a stream, gauges included, keeps being exported
with its last value until the process restarts, instead of falling silent
when nothing records it. The Kind `otel` profile selects cumulative for the
Rust services.

Delta stays the default because Datadog's OTLP intake accepts only delta
sums, and drops the first point of each cumulative series it converts, which
loses exactly the rare events cumulative is meant to keep. The Go shim's own
metrics stay delta in every mode, Kind's included.

### Rejected configurations

Every producer reports the setting it rejected and what that setting has to
be. **No message repeats an endpoint or a header value** — an endpoint can
embed credentials in its userinfo and a header is a credential by definition.
A rejected protocol or selector value is quoted back, because seeing the
misspelling is what makes those diagnosable and neither can hold a secret. A
rejection is a configuration error, not a receiver outage, and it does not
select a different backend.

| Rejected endpoint | Reported as |
|---|---|
| `https://collector:4317`, or a bare `collector:4317` | `must use the plaintext http:// scheme` |
| `http://:4317` | `must include a host` |
| `http://user:pw@collector:4317` | `must not embed credentials` |
| `http://collector:0`, `:65536`, `:abc`, or a bare `http://collector:` | `must use a port between 1 and 65535` |
| `http://collector:4318/v1/metrics` | `must not include a path` |
| `http://collector:4317/?q`, or a bare `?` or `#` | `must not include a query or fragment` |
| one that does not parse | `must be a URL` |

Each of those is prefixed with the settings it applies to, for example
`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT or OTEL_EXPORTER_OTLP_ENDPOINT must not
include a path`. The remaining rejections name their own setting:

Under `auto`, the same messages appear as warnings and the signal is disabled
instead.

| Rejected | Reported as |
|---|---|
| a protocol other than `grpc` | `OTLP metrics currently require the grpc protocol, got "http/protobuf"`; `OTLP traces require grpc, got "http/protobuf"` |
| nonblank OTLP headers | `OTLP exporter headers are not allowed with the plaintext internal metrics profile`; `OTLP traces do not allow OTEL_EXPORTER_OTLP_TRACES_HEADERS or OTEL_EXPORTER_OTLP_HEADERS on a plaintext endpoint`; in the shim, `OTEL_EXPORTER_OTLP_METRICS_HEADERS is not allowed with the plaintext OTLP metric profile` |
| no metrics endpoint | `missing OTLP endpoint; set OTEL_EXPORTER_OTLP_METRICS_ENDPOINT or OTEL_EXPORTER_OTLP_ENDPOINT` |
| a bad cadence | `OTEL_METRIC_EXPORT_INTERVAL must be a positive whole number of milliseconds` |
| an unknown temporality | `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE must be cumulative, delta, or lowmemory, got "monotonic"` |
| an unknown selector | `invalid SPACE_METRICS_SINK="dogstatsd"; expected one of: auto, datadog, otlp, off`; `invalid SPACE_TRACE_EXPORTER="dd"; expected auto, datadog, otlp, or off` |
| a selector the build cannot serve | `SPACE_METRICS_SINK="datadog" requires the datadog feature`; `trace exporter otlp requires the otel feature` |
| a bad trace filter | `invalid SPACE_TRACE_FILTER; expected tracing EnvFilter syntax` |

Service-level initialization adds its own prefix, such as
`invalid OTLP metrics configuration:` or `trace initialization failed:`.

The endpoint rule itself lives in one Rust module, `otlp_endpoint`, and in
`validateOTLPEndpoint` in [the shim's OTLP setup](../shim/otlp.go). The
settings around it are read in
[Rust metrics validation](../crates/l10_foundation/observability/src/sink/otlp.rs) and
[Rust trace validation](../crates/l10_foundation/observability/src/traces.rs), and the
selector errors are declared in
[the observability crate root](../crates/l10_foundation/observability/src/lib.rs).

### Operator requirements

- Keep the receiver internal. Apply an ingress **NetworkPolicy limiting TCP
  4317 to the intended SPACE namespaces**, with narrowly selected producers
  where possible. Use a CNI that enforces the policy; do not expose the receiver
  through a public load balancer or an unprotected node port.
- **Sandbox guests must not reach the Collector.** Namespace selection alone
  is not proof of guest isolation: gateway proxying or address translation can
  change the source identity seen by the receiver. Verify the guest boundary
  against the deployed Service and node addresses, including every enabled IP
  family. Treat Datadog Agent UDP 8125 and TCP 8126 as protected telemetry
  endpoints too.
- Give Collector/Alloy outbound access only as needed, use HTTPS with certificate
  verification to the remote backend, and keep authentication secrets in its
  own secret configuration.
- Before rollout, check that allowed SPACE producers can export and guest
  workloads cannot connect. Repeat this check when receiver placement, cluster
  address ranges, or network policy changes. This document specifies deployment
  requirements; it does not install policies or certify a running cluster.

The filesystem identity worker runs **inside the guest**, unlike host-side
`space-net-gateway` and `space-spaced-host`. Forwarding exporter environment
settings to that worker does not create a privileged route through the guest
boundary. Do not open guest access to the Collector just to make its direct
exporter work; guest telemetry needs an independently reviewed collection path.

## Rootfs materialization

Template pulls trace `materialize_rootfs` under `pull_in_scope`. Its
`decompress_rootfs` child has `rootfs.setup`, `rootfs.pipeline` (with a
`rootfs.finalize` child for the tail and thread joins), `rootfs.verify` and
`rootfs.publish`. The uncompressed path uses `rootfs.raw_setup` and
`hash_rootfs_file`.

Each concurrent stage gets its own span: `rootfs.read_compressed` (local
artifact reads), `rootfs.hash_compressed` (artifact SHA-256),
`rootfs.zstd_decode`, `rootfs.hash_decoded` (template content hash),
`rootfs.write_sparse` and, on the uncompressed path, `rootfs.hash_raw`. The
`stage` attribute repeats the name without the prefix for queries, and hash
stages set `hash_algorithm`. Each records `busy_ms`, `recv_wait_ms`,
`send_wait_ms`, `wall_ms` and `bytes` when it ends, including on error.
Counters are taken once per pooled chunk. On success only, the decoder also
records `read_ms` (inclusive zstd read time; `busy_ms` subtracts the nested
compressed-input time), and the writer records `data_bytes`, `hole_bytes`
(logical sparse classification) and `file_io_ms` (writes, truncates, seeks
and flushes; the rest of its busy time is zero scanning and buffering). A
failed stage span carries just the common fields.

The stage with high `busy_ms` and low waits is the limiter. Stage wall times
overlap and must not be added, and busy is elapsed time, not CPU time.

## Reconnect attribution baseline

Measure ECW reconnects at the API HTTP server span, including both
`POST /sandboxes/{sandboxID}/connect` and
`POST /v2/sandboxes/{sandboxID}/connect`. Its duration includes the API wait for
readiness; a worker restore duration does not. Compare this server baseline
with the caller's latency, error and cancellation counters for the same window.
A cancelled caller may leave server work running. Missing HTTP status is
`unknown`, not evidence of cancellation or success.

The connect handler records the existing `SPACE_API_CLIENT_CLASSES`
classification as `client_class` (`interactive`, `cron`, or `other`). Configure
caller IDs in deployment configuration; raw IDs are not added to this field.
Unmapped callers are `other`; requests rejected by middleware or extractors
before reaching the handler may have no class. Do not silently count either as
interactive traffic.

`sandbox.reconnect.attempts` and `sandbox.reconnect.duration_ms` also carry
`client_id`, and `sandbox.api.client_concurrency.decision` carries it next to
`client_scope`. Its value is the caller's trimmed `X-Client-ID` when the per-client
concurrency limiter lists it (`SPACE_API_CLIENT_CONCURRENCY_KNOWN_CLIENTS` or a
runtime quota override key) as a valid, unreserved entry (see
`docs/configuration.md`), else `unknown`, so it names allowlisted callers that
`client_class` folds into `other` without letting a caller mint new series. On
the limiter decision, `client_scope:unspecified` always reports `client_id:unknown`.
A process names at most 64 override-only callers over its lifetime; past that,
a new override-only caller keeps its own limiter bucket but reports
`client_id:overflow`. Which callers fit is first-come per process, so replicas
can disagree once the cap fills. While the limiter is off it resolves against
the static list only.

Every other `sandbox.api.*` metric built from an API metric identity also
carries `client_id`: route latency and errors (`sandbox.api.latency_ms`,
`sandbox.api.request_error`), step latency and errors
(`sandbox.api.step.latency_ms`, `sandbox.api.error`), restore-claim laps,
wake-coalescer outcomes, template selection and dormant activation, plus
`sandbox.api.created` and the requested-size distributions. The sandbox route
middleware resolves the request's `X-Client-ID` against the static list only
(never the runtime overrides, so an override-only caller reads `unknown` there)
and scopes it over the handler, so these metrics need no per-call-site
stamping. A value the handler stamps itself, such as connect's limiter-resolved
ID, wins. While `SPACE_NATIVE_CREATE_CLIENT_ATTRIBUTION_ENABLED` is on (off by
default; see [configuration](configuration.md)), native create admission
persists this identity as the operation's `metric_client_id`, and the shared
create executor restores the scope for inline execution, dispatcher retries and
warm-pool adoption. The field holds an
ID admission already resolved, so the executing process interns it under the
same runtime cap as override keys instead of consulting the allowlist. An
operation without attribution reports `unknown`. Attribution is not part of the
idempotency fingerprint, so a replay keeps the original operation's identity.

Other work a request hands to another task leaves the scope and reports
`unknown`, as do the gRPC server metrics and the background reconciler,
wake-completion and limiter-gauge metrics. Native lifecycle operations other than
create do not yet persist client attribution.
Deployments that filter tags by key must keep `client_id` on these metrics.

Two independent signals describe a restore:

| Signal | Evidence and limits |
| --- | --- |
| API `wake_outcome=not_required` | The connect completed without requesting a wake. This is the warm cohort. |
| API `restore_kind`, `restore_kind_basis=placement` | Snapshot source node compared with actual pod binding. `in_place` and `cross_node` describe placement, not proof of local snapshot reuse. |
| Worker `restore.checkpoint.resume`, `remote_snapshot_staged` | Checkpoint resume was reached after source selection/staging. `true` means remote snapshot provenance was selected/staged in this start request, including reuse of staging earlier in that request; `false` means local checkpoint provenance. This does not measure bytes downloaded or prove a successful resume. |

Remote staging can happen on the source node when local artifacts are missing.
Keep snapshot source and placement as separate dimensions. Failures before
checkpoint resume, resident VM resumes, cold starts, missing spans and older
workers remain unknown. Multiple checkpoint resumes under a request remain
ambiguous rather than selecting the last successful attempt.

Attribution requires updated API and worker instrumentation and retained trace
relationships. Either deployment order is compatible, but partial rollouts
have incomplete evidence. Use exact parent relationships or explicit leader
links when correlating a connect with worker activity; a shared sandbox ID and
nearby timestamp are insufficient.

Retained traces are a diagnostic sample. Tail retention and missing spans can
bias cohort shares and percentiles. Use independently counted caller requests
for population latency, error and cancellation rates; restore counters and
reconnect-attempt counters do not necessarily count one event per connect.

## Sandbox create shape

`create_completed` events carry the resolved `vcpu` and `memory_mib` and a
`shape_source` naming where they came from: `request`, `pool_config` (an
exact-release pool config or claimed warm slot), `policy` (a
`retain_shape_on_miss` warm-pool policy), `build` (the release's build shape),
or `default`. A partial request reports the fallback that filled the gap. The
`space.sandbox.api.create.shape_source` counter is tagged `shape_source`,
`runtime` and `template`. A non-zero `shape_source:default` count means creates
fell back to the platform default shape; those events omit `vcpu` and
`memory_mib`. Direct creates and forks omit `shape_source`.

## Requested sandbox size

The API records the vCPU and guest memory each sandbox will run with, after
template and warm-pool defaults are applied, and its configured disk size, as
distributions with shared call-context tags. Only vCPU and memory samples on
creates carry the additional `defaulted` tag:

| Metric | Value |
| --- | --- |
| `sandbox.api.requested.vcpu` | vCPUs |
| `sandbox.api.requested.memory_bytes` | Guest memory in bytes (`memory_mib * 1048576`) |
| `sandbox.api.requested.disk_bytes` | Configured rootfs size in bytes (`disk_mib * 1048576`) |

| Tag | Values |
| --- | --- |
| `kind` | `create` for a cold or warm-pool create; `activate` for a lifecycle action that activates a dormant sandbox: a start from `created`, `stopped` or `suspended`, a wake from `created` or `suspended`, or a restore from `suspended`; `resume` for a resume or wake of a `paused` sandbox, including an ECW connect |
| `surface` | `native` or `ecw`, the API the call arrived on |
| `admission` | `accepted`, or `rejected` when cluster activation admission refused the call, whether at request entry or when the substrate charged a restore claim |
| `template` | The resolved template for a create; otherwise the sandbox's template (`unknown` if the row names none) |
| `defaulted` | vCPU and memory samples on creates only. `false` when the request set both vCPU and memory; `true` when a build shape, the platform default, a warm-pool config or a warm-pool policy supplied either. Warm-pool claims are always `true` |
| `client_id` | The request's bounded caller, as described above |

Each eligible recorded create, activation or resume contributes one sample to
the vCPU and memory distributions when both values are known and positive,
and independently to the disk distribution when its value is known and positive.
Retries that reach a recording point add another sample; the distribution
count is not the total number of incoming calls.

Native creates (`/v1` and admin) are re-queued by the dispatcher when cluster
admission refuses them, and each retry that reaches admission adds another
`admission:rejected` sample, so `surface:native` rejected counts overstate how
many requests were refused.

A cold create is recorded at its cluster admission decision, so an admitted
create that fails later still counts and one that fails before admission does
not. A warm-pool create is recorded when its claim is adopted. An activation
or resume is recorded only when the action succeeds or admission refuses it; a
caller that joins another caller's in-flight activation adds none.

Resident resumes need no admission; recovering a missing runtime can require
admission and be rejected. Eligible implicit wakes routed through the lifecycle
action controller are included; data-plane paths that bypass it are not.

Nothing is recorded for a fork; a wake of a running sandbox; a lifecycle action
on a `restoring` sandbox, including a restore-lease takeover the substrate
charges; or a create for which neither compute nor disk size is known.
Direct cold creates omit compute samples because the API does not resolve their
compute shape, but record a disk sample when `disk_mib` is known and positive.

The disk size is the sandbox's `disk_mib`: the request's, or one a warm-pool
config or policy supplied. It is the size the rootfs is configured to, not disk
usage or host allocation. A sandbox that leaves `disk_mib` unset runs on its
template's own rootfs size, which the API does not resolve, so it records no
disk sample and the disk distribution can count fewer calls than the vCPU and
memory ones. A known disk size is recorded even when the vCPU and memory are
not.

## Sandbox cgroup OOM kills

Node-manager samples Linux cgroup v2 `memory.events` in the sandbox VM and
sidecar cgroups every 15 seconds, without waiting for cgroup teardown.
`node_memory.cgroup.oom_kills` counts the kernel's `oom_kill` increments;
`node_memory.cgroup.oom_group_kills` separately counts `oom_group_kill`
increments on kernels that expose that field. Do not add the two metrics:
a group kill also contributes to the kernel's process kill counter.

The only metric-specific tag is `cgroup`, with values `vm` and `sidecar`.
The first poll baselines existing counts, so restarts do not replay old
kills. The breakdown can miss kills in cgroups removed before the next poll.
Use the sandbox parent's hierarchical `memory.events` for the tree-wide
total; it retains those events and is not additive with the breakdown.
`node_memory.space_cgroup.events_cumulative`, tagged `event`, is that
cumulative count on every reading. The per-process
`node_memory.space_cgroup.events` counter misses events between the old
process's last reading and the new one's first; a reset-aware delta of the
gauge counts them. Aggregate it with `max` to one series per node and `event`,
dropping `version` and the pod or process identity that a restart changes,
then take a reset-aware delta (Datadog `monotonic_diff()` or Prometheus
`increase()` over a `max by` subquery) so a node reboot or cgroup recreation
resetting the count to 0 does not produce a negative delta. A sum across nodes
before the delta counts a node's whole history when its series first appears.
An event the kernel does not expose, such as `oom_group_kill` on older
kernels, reads 0.

The counters describe where the killed processes were, not which memory
limit triggered the kill. Use the host kernel's `oom-kill:` log for an
individual kill. In its [cgroup fields][kernel-oom-cgroup-fields], `oom_memcg`
identifies the limiting cgroup, `task_memcg` identifies the victim's cgroup,
and `global_oom` means the event was not limited to a memory cgroup. The
counters give a node-level signal while sandboxes are still present,
without requiring kernel log collection.

[kernel-oom-cgroup-fields]: https://github.com/torvalds/linux/blob/v6.18/mm/memcontrol.c

## Sandbox cgroup parent memory

Node-manager reads the sandbox cgroup parent (`/sys/fs/cgroup/space`), which
holds every VM and sidecar cgroup, every 15 seconds. Byte gauges and
`memory.stat` counters the running kernel does not report are not emitted. An
event key missing from an existing `memory.events` or `memory.events.local`
reads 0; `local_events` is not emitted when `memory.events.local` is missing
or malformed.

| Metric | Type | Source |
| --- | --- | --- |
| `node_memory.space_cgroup.max_bytes` | gauge | `memory.max`, skipped when unlimited |
| `node_memory.space_cgroup.current_bytes` | gauge | `memory.current` |
| `node_memory.space_cgroup.{anon,file,kernel,pagetables,sec_pagetables,shmem}_bytes` | gauge | the same `memory.stat` keys |
| `node_memory.space_cgroup.{file_mapped,file_dirty,file_writeback,active_file,inactive_file}_bytes` | gauge | the same `memory.stat` keys |
| `node_memory.space_cgroup.headroom_bytes` | gauge | `memory.max` minus anonymous, kernel and shared memory |
| `node_memory.space_cgroup.psi_some_avg10`, `psi_full_avg10` | gauge | `memory.pressure` |
| `node_memory.space_cgroup.read_success` | gauge | 1 when the last read succeeded |
| `node_memory.space_cgroup.dying_descendants` | gauge | `nr_dying_descendants` in `cgroup.stat`: removed descendant cgroups the kernel has not yet destroyed, for example because page cache is still charged to them |
| `node_memory.space_cgroup.events`, `events_cumulative` | counter, gauge | `memory.events`, tagged `event` |
| `node_memory.space_cgroup.local_events`, `local_events_cumulative` | counter, gauge | `memory.events.local`, tagged `event` |
| `node_memory.space_cgroup.memory_stat`, `memory_stat_cumulative` | counter, gauge | `memory.stat` counters, tagged `stat`: `workingset_refault_file`, `workingset_refault_anon`, `workingset_activate_file`, `pgmajfault`, `pgscan_direct`, `pgsteal_direct`, `pgscan_kswapd`, `pgsteal_kswapd` |
| `node_memory.space_cgroup.io_bytes` | counter | `io.stat` bytes counted per device, tagged `direction` (`read`, `write`) |

Each counter is the growth since the previous reading in the same
node-manager process; each `_cumulative` gauge is the kernel's own count.
`io_bytes` has no cumulative gauge. `io.stat` lists only the devices the
subtree has used that still exist: a device-mapper device removed at sandbox
teardown takes its line with it, so a sum over the listed devices is not a
counter. Growth is counted per device instead: a device in both readings adds
its increase, a device first listed since the previous reading adds its whole
count, a device whose count fell or whose previous count was missing or
malformed is a new baseline, and a removed device subtracts nothing. Devices
are matched by number. A new device that takes a removed device's number
between two readings is counted as that device, so growth is short by up to
the smaller of the old device's last count and the new device's count. The
first reading, and the first after an unreadable
`io.stat`, is a baseline. Stacked devices, such as device-mapper over a loop
device or NVMe, count a read once per layer. Use
the gauges across restarts as described for `events_cumulative` under
[Sandbox cgroup OOM kills](#sandbox-cgroup-oom-kills).

`memory.events` is hierarchical: unless cgroup2 is mounted with
`memory_localevents`, the parent's `max` count includes every VM or sidecar
cgroup that reached its own `memory.max`. `memory.events.local` counts only
the parent reaching its own limit. Node-manager reads `memory.events` before
`memory.events.local`, so a parent limit hit between the two reads can show in
`local_events` one poll before `events`, and a single interval can diverge.
`events{event:max}` rising across several polls while
`local_events{event:max}` is emitted and stays flat suggests child cgroups are
at their caps, not the parent. The `memory.stat` counters are hierarchical too
and include descendants that have since been removed. `pgscan_direct` counts
direct reclaim of the subtree's memory whatever triggered it: a cgroup in the
subtree at its `memory.max` or `memory.high`, the parent at its own limit, or
the host short of free memory. `pgscan_kswapd` is the host's background
reclaim. Compare `pgscan_direct` with `local_events{event:max}` to tell
parent-cap reclaim from per-VM reclaim, and use the per-VM
`sandbox.cgroup.memory.local_max_events_per_sec`, tagged by limit and age
bucket, to see which VM cohorts reach their caps. The rate does not name a VM.
To find a VM with ongoing limit pressure, read a suspect VM cgroup's
`memory.events.local` twice on the worker and compare the `max` counts: one
cumulative reading cannot tell recent events from old ones. The two readings
must come from the same cgroup, not one recreated at that path, and an earlier
interval can be attributed only with readings that bracket it.

## Guest memory in use

Sandbox-manager records the memory each running sandbox's guest is using as
the distribution `sandbox.guest.mem_used_bytes`: the guest's
`MemTotal - MemAvailable` from one `/proc/meminfo` read, in bytes. The guest
reports it on the bridge `Ping` the health probe already sends about every 25
to 40 seconds, including scheduler rounding, so there is no separate schedule.

Each sample carries the sandbox's `template` name, cached when the watchdog
loads the sandbox's metadata from its database row. Recording the sample
performs no additional database read or template lookup. Deployment dimensions
such as `cluster_id` and `env` come from the metrics sink; no sandbox ID, host
or `client_id` is attached explicitly.

A sample is recorded once per probe whose result sandbox-manager accepts: a
probe that crossed a lifecycle edge, or whose sandbox was removed, is
discarded. Only `started` sandboxes contribute. Unclaimed, ready warm-pool
members are normally paused and therefore excluded, as are other paused,
quarantined and non-started sandboxes. This is a lifecycle filter, not a
pool-membership filter: a pool-marked sandbox that is actually `started` can
contribute, without a separate pool tag. A guest that predates the field,
the Windows guest, a guest that cannot read or make sense of `/proc/meminfo`,
and a failed `Ping` report nothing, and nothing is recorded for that probe;
zero is a valid sample. A reading is never kept or repeated.

Only diagnostic-draining Pings read memory; readiness and connection checks
do not. The guest waits up to 100 ms for memory and skips it if another read
is still outstanding. A timeout omits the sample without accumulating blocked
readers. The value is telemetry, not health: a missing reading leaves the `Ping`
successful, and high usage changes no health status. The guest is
tenant-controlled, so the value is whatever it reports. The count of samples
grows with running sandboxes and time, not with distinct sandboxes.

## Worker-local lifecycle populations

Sandbox-manager emits `sandbox.worker.lifecycle.status_count` every 60 seconds
from its durable SQLite rows, grouped by `state`, `cleanup_state`, `runtime`,
and `runtime_version`. `state` is always a lifecycle state. `cleanup_state` is
`required` or `failed` for rows a node-local cleanup owns, whose `state` is
`stopping`, `deleting` or `suspending`, and `none` otherwise. It replaces
`sandbox.worker.lifecycle.count`, which folded those rows into
`state:cleanup_required` and `state:cleanup_failed`. Renaming the metric alone
doesn't translate a query: `status_count{state:stopping}` also counts stops a
cleanup owns. `lifecycle.count{state:stopping}` becomes
`status_count{state:stopping,cleanup_state:none}`, and
`lifecycle.count{state:cleanup_failed}` becomes
`status_count{cleanup_state:failed}`. Runtime identity comes from the sandbox's
recorded execution metadata, not the node's default, installed-binary inventory,
or a mutable template tag. Runtime aliases are normalized to full names such as
`firecracker` and `cloud-hypervisor`. Legacy rows without a valid recorded
identity keep their known runtime kind and use `runtime_version:unknown`; an
unrecognized kind is also `unknown`, never an assumed legacy version.

With the default metric namespace, the running-state population by version is:

```text
sum:space.sandbox.worker.lifecycle.status_count{state:started} by {runtime,runtime_version}
```

A worker on a release that still emits `sandbox.worker.lifecycle.count` emits
`status_count` with only `state` and `cleanup_state`, so its `runtime` and
`runtime_version` breakdown is only on the old metric. During a rollout to the
release that retired it, keep the old per-version query beside the new one
until every worker has upgraded, then remove it:

```text
sum:space.sandbox.worker.lifecycle.count{state:started} by {runtime,runtime_version}
```

Placement identity comes from telemetry context. No sandbox, template, or
execution identifier is a metric dimension. Summing the version buckets
preserves the existing per-state total. The sampler emits zero once when a
previously reported state/cleanup/runtime/version bucket disappears, including
when only the version changes. Database read failures skip the sample rather than
reporting a false zero.

These are locally recorded lifecycle populations, not an independent
process-liveness census. `started`, `paused`, and `suspended` are distinct
states; a suspended row describes retained state, not a resident VM. A
missing or stale sample does not establish that a node has zero sandboxes.
Metric backends with explicit tag-retention allowlists must retain
`cleanup_state`, `runtime` and `runtime_version` alongside `state` to support
the cleanup and version breakdowns.

### Paused age

From the same 60-second sample, sandbox-manager emits two gauges over its
`paused` rows, to show how long VMs stay resident without running:

| Metric | Value | Tags |
|---|---|---|
| `sandbox.worker.lifecycle.paused_age_count` | Paused rows in one age bucket | `state`, `cleanup_state`, `runtime`, `runtime_version`, `age_bucket` |
| `sandbox.worker.lifecycle.paused_oldest_age_seconds` | Age of the longest-paused row | `state`, `cleanup_state`, `runtime`, `runtime_version` |

`state` is always `paused` and `cleanup_state` always `none`. `age_bucket` is
`lt_1h`, `1_6h`, `6_12h`, `12_24h`, `24_48h`, `48_72h`, `gte_72h` or `unknown`
(no usable timestamp); each bucket includes its lower bound. Summing the
buckets gives `status_count{state:paused}`. Each runtime with paused rows
reports every bucket, and zeroes once after its last paused row leaves.

`paused_oldest_age_seconds` covers known ages only: it is 0 when every paused
row in a group has an unusable timestamp, so read it with the `unknown` bucket.

Age restarts on every entry into `paused`, including after a resume and after a
suspend that fails and returns to `paused`. A count of VMs paused for 24 hours
or more is therefore a floor, and a VM whose suspends keep failing can look
young.

```text
sum:space.sandbox.worker.lifecycle.paused_age_count{age_bucket IN (24_48h,48_72h,gte_72h)}
```

### Suspends that leave the VM paused

`sandbox.worker.lifecycle.suspend_left_paused` counts each time a suspend, from
any trigger, stops with its VM still resident and the row `paused`. Each retry
that ends this way counts again. Its only metric-specific tag is `reason`:

| `reason` | Meaning |
|---|---|
| `backup_handoff_timeout` | The backup handoff of a published capture ran out of time |
| `snapshot_failed` | Setting up, capturing or publishing the snapshot failed after `begin_suspend` (including the node-manager connection and guest sync), or the capture was refused |
| `rolled_back` | A backup handoff was refused or failed otherwise, or startup, periodic or teardown-retry recovery undid an interrupted suspend that had no usable capture |
| `other` | The suspend failed before `begin_suspend` completed: capture admission failed or was refused |

A suspend that fails to pause the VM, or quarantines the sandbox, isn't counted.
Nor is a VM left `paused` by a sandbox-manager restart during the auto-pause, or
between the pause and `begin_suspend`. Early refusals aren't counted either,
even for an already `paused` sandbox: for example active cleanup, a guest update,
a runtime upgrade that must leave the sandbox stopped, or an eligibility check.

## Auto-lifecycle delete completions

A node reports the sandboxes its idle policy deleted as delete receipts in
`PublishNodeState`. internal-api decides each receipt in the publication
transaction and, once that commits, counts each `disposition` and `reason`
pair in `sandbox.auto_lifecycle.delete_completion`. A publication whose
transaction rolls back counts nothing.

| `disposition` | Meaning |
| --- | --- |
| `applied` | The receipt deleted the sandbox row |
| `acknowledged_noop` | Settled without deleting; the node may prune the receipt |
| `deferred` | Not decided; the node sends the receipt again in a later publication |
| `unacknowledgeable` | The receipt id does not parse, so it cannot be acknowledged |

`reason` names the check that decided the receipt. Its values are
`AutoLifecycleDeleteCompletionReason` in
`crates/l40_api/sandbox/metrics/src/publication.rs`:

| `reason` | `disposition` | Meaning |
| --- | --- | --- |
| `applied` | `applied` | Every check passed and the delete committed |
| `lock_contended` | `deferred` | An evidence read on the sandbox, its latest execution or its quarantine state hit a `NOWAIT` row-lock conflict or `lock_timeout` |
| `finalize_contended` | `deferred` | The delete hit a lock timeout, deadlock or serialization failure |
| `transient_lifecycle` | `deferred` | The sandbox is in a transient lifecycle |
| `awaiting_ownership_evidence` | `deferred` | A `started` or `paused` sandbox has no active node, within the ownership grace period |
| `creating_snapshot` | `deferred` | One of the sandbox's snapshots is still `creating` |
| `policy_unreadable` | `deferred` | The stored auto-lifecycle policy does not parse |
| `unsupported_fingerprint_version` | `deferred` | The receipt's policy fingerprint names a version this build does not read (for example, a newer format) |
| `duplicate_sandbox_receipt` | `deferred` | A second receipt for a sandbox already selected in this publication |
| `batch_limit` | `deferred` | A parsed receipt past the per-publication batch of `AUTO_LIFECYCLE_DELETE_COMPLETION_BATCH_SIZE` sandboxes |
| `request_limit` | `deferred` | An entry past the request's `AUTO_LIFECYCLE_DELETE_COMPLETION_REQUEST_LIMIT` cap, never parsed |
| `sandbox_absent` | `acknowledged_noop` | The sandbox row is gone, as on a retry of an applied receipt |
| `deleted_tombstone` | `acknowledged_noop` | The sandbox row is already `deleted` |
| `unknown_lifecycle` | `acknowledged_noop` | The stored lifecycle is not one this build knows |
| `missing_lineage` | `acknowledged_noop` | The sandbox has no execution row |
| `stale_generation` | `acknowledged_noop` | A newer execution generation exists |
| `ahead_of_lineage` | `acknowledged_noop` | The receipt's generation is newer than the latest execution's |
| `missing_route_identity` | `acknowledged_noop` | The latest execution has no route activation id |
| `route_incarnation_mismatch` | `acknowledged_noop` | The route activation id differs from the receipt's |
| `different_execution_node` | `acknowledged_noop` | Another node owns the latest execution |
| `policy_mismatch` | `acknowledged_noop` | The stored policy's fingerprint differs from the receipt's |
| `policy_does_not_authorize_delete` | `acknowledged_noop` | The stored policy has no delete action |
| `quarantine_hold` | `acknowledged_noop` | The sandbox is quarantined, and not by a matching orphan quarantine for this node |
| `different_active_node` | `acknowledged_noop` | The sandbox is active on another node |
| `ownership_evidence_expired` | `acknowledged_noop` | A `started` or `paused` sandbox has had no active node past the grace period |
| `ownership_absent` | `acknowledged_noop` | The sandbox has no active node and no placement left to prove |
| `malformed_receipt` | `acknowledged_noop` or `unacknowledgeable` | A field does not parse; `unacknowledgeable` when it is the receipt id |

Every `acknowledged_noop` other than `sandbox_absent` also logs a warning.

Contended receipts can only be told apart from applied ones by `disposition`
and `reason`, and clusters and releases only by the constant identity tags. On
the DogStatsD path those are `cluster_id` and `version`, and a per-metric tag
configuration (see
[Restricted tag configurations](#restricted-tag-configurations)) must list
them with `disposition` and `reason`. On OTLP the cluster is the `cluster_id`
point attribute or resource `space.cluster.id`, and the release is resource
`service.version`.

## Admin node terminate guard

A `:terminate` call (`POST /admin/api/v1/nodes/{node_id}:terminate`) under the
v1 drain engine counts the occupancy guard's decision in
`admin.node_terminate.guard`, tagged `node` and `outcome`, before
`update_drain_phase` and `tx.commit()`. A v2 drain-engine node's `:terminate`
doesn't reach the guard and counts nothing.

| `outcome` | Meaning |
| --- | --- |
| `allowed` | No resident sandbox and no drain-gate blocker was counted, so the call went on to `update_drain_phase` (counted before the write and `tx.commit()`) |
| `refused_active` | A resident sandbox was counted, whatever the drain blockers; the call answered 409 |
| `refused_drain_blockers` | Only drain-gate blockers were counted; the call answered 409 |

The 409 body carries the same counts in `sandboxes_active` and
`sandboxes_drain_blockers`, and a refusal's `admin_audit` log entry (target
`space.admin.audit`) carries them in `outcome_counts`, as
`active=N drain_blockers=M`.

`allowed` is counted before `update_drain_phase` and `tx.commit()`: it means the
call passed the occupancy guard, not that the phase write committed or that the
instance was terminated. `node_drain` recounts the blocking residents just
before the provider terminate call, and returns the node to `drained` with a
warning if one attached after the write.

The counter covers only the admin `:terminate` path. Where the cluster
controller's `drained_node_terminator` is enabled
(`SPACE_DRAINED_NODE_TERMINATOR_ENABLED`), it also moves drained nodes to
`terminating`, through its own local-snapshot hold and guarded phase update.
It counts the move in `node_drain.transitions` with `from:drained` and
`to:terminating`, without a node tag, and logs a warning when its
local-snapshot hold keeps a node. On such a deployment a node this guard
refused may still leave `drained`, and a node with no `allowed` count may still
have been terminated.

Automation calls `:terminate` on drained nodes. Where nothing else moves them,
a node refused on every call stays `drained`. Alert on a `refused_*` outcome
that persists for one `node` across repeated calls. `allowed` comes from
the same counts as the decision, so it cannot show a blocker the count missed.

OTLP caps each instrument at 2,000 attribute sets. Under the default delta OTLP
export, stale per-node series evict between intervals; under cumulative OTLP
export, retired node IDs persist until restart and overflow into
`otel.metric.overflow=true` with tags stripped. Use `space.admin.audit` for
per-node alerting on cumulative OTLP deployments.

## Sandboxes in a transient lifecycle

The cluster controller's elected leader counts the `sandboxes` rows in each
transient lifecycle (`creating`, `starting`, `restoring`, `pausing`,
`resuming`, `suspending`, `stopping`, `deleting` and `checkpointing`) once a
minute and emits two gauges:

| Metric | Tags | Value |
| --- | --- | --- |
| `sandbox.transient_lifecycle.rows` | `lifecycle`, `age` | Rows in that lifecycle whose lifecycle changed within that age bucket |
| `sandbox.transient_lifecycle.oldest_age_seconds` | `lifecycle` | Age of the oldest such row; 0 when there is none |

`age` is one of `lt_1m`, `1m_10m`, `10m_1h`, `1h_6h`, `6h_1d` or `ge_1d`; a
row aged exactly a bound is in the bucket that bound starts. The age is
`NOW() - lifecycle_changed_at` on the database clock. The lifecycle trigger
stamps that column only when the lifecycle changes, so a retry within a
lifecycle (`restoring -> restoring`) or any other write to the row leaves the
age alone. Only rows whose lifecycle is exactly the canonical lowercase value
are counted.

The age restarts on every lifecycle change, so a sandbox that keeps leaving
and re-entering a transient lifecycle, such as a restore rolled back to
`suspended` and then retried, reads as young on every attempt. A wake that
fails before it changes the row, and a sandbox wedged in a settled lifecycle
such as `started`, are not counted at all. The gauges show rows that stay in
one transient lifecycle, not every sandbox that cannot make progress.

Every `(lifecycle, age)` pair is emitted on every tick, zeros included, so a
series without a point in a tick means the census did not report, not that
no rows matched; evaluate monitors over more than one minute. A failed read
logs `transient-lifecycle census read failed` at `warn` and emits neither
gauge for that tick rather than zeros: with the default delta OTLP export the
series has a gap, and with cumulative export it keeps its last value.
`sandbox.transient_lifecycle.loop_latency_ms` times every tick, failed ones
included. No sandbox, node or org is a tag.

Only the lease holder runs the census, and a new leader reports on its first
tick. With leader election off, the controller assumes a single replica and
runs the census there. Each controller process still reports under its own
identity, so after a leader change the previous leader's last values can be
read beside the new leader's: a Prometheus query keeps a gauge that stopped
reporting for its lookback window (five minutes by default), and one Datadog
rollup interval can hold a point from each pod. Combine replicas with `max`,
not `sum`; `max` reads one leader's value for each series, never the total
of two.

The census is independent of the loops that act on such rows. It runs on
both substrates whether or not the transient-lifecycle sweeper or node-drain
is enabled, and it counts `deleting`, which the sweeper never ages out.

## Public operations backlog

The cluster controller's elected leader counts the `public_operations` rows
that are queued or running every 15 seconds and emits:

| Metric | Tags | Value |
| --- | --- | --- |
| `operations.backlog.queued` | `api_product`, `kind` | Operations waiting for a claim, a retry included |
| `operations.backlog.running` | `api_product`, `kind` | Operations claimed by the dispatcher or an API process |
| `operations.backlog.oldest_queued_age_seconds` | `api_product`, `kind` | How long ago the oldest queued one was requested; 0 when none is queued |
| `operations.backlog.total.queued`, `operations.backlog.total.running`, `operations.backlog.total.oldest_queued_age_seconds` | none | The same over every product and kind |

The age is `NOW() - requested_at` on the database clock, so an operation
requeued for a retry keeps the age of its first request. Every known
`(api_product, kind)` pair is emitted on every tick, zeros included. A kind
or product this release does not know, such as one a newer release recorded
during a rollout, counts in the totals only. No org, sandbox or operation is
a tag. A failed read logs `public-operation backlog census read failed` at
`warn` and emits nothing for that tick.

The census runs whether or not the dispatcher is enabled, so a backlog that
only grows with the dispatcher off still shows. Only the lease holder runs
it; as with the transient-lifecycle census above, combine replicas with
`max`, not `sum`. Note that during a leader handoff, `max` over a rollup
window containing both the old and new leader can retain the old leader's
higher backlog until its samples age out, so filter to the current leader
where possible. Use the `total` gauges rather than summing the tagged ones
for the same reason.

## Public operations retention

The cluster controller's elected leader runs public-operation retention every
five minutes. A run first deletes finished operations past their retention,
with the idempotency records that name them, and expired idempotency records,
in batches that each commit on their own. It then scrubs the sensitive payload
paths that operation owners register (federated service grants) from finished
operations. Each scrub rule runs in a transaction of its own under a
`statement_timeout` shorter than the role's, so a slow scrub neither rolls back
the deletes nor stops the other rules. A scrub that times out or fails changes
nothing; its rows still carry the path and the next run scrubs them. Only
failed deletes fail a run. Each run emits:

| Metric | Tags | Value |
| --- | --- | --- |
| `operations.retention.runs` | `outcome` (`ok`, `failed`) | One per run |
| `operations.retention.deleted` | `table` (`operations`, `idempotency_records`) | Rows the run deleted, zeros included |
| `operations.retention.duration_ms` | `outcome` | How long the run took, scrubs included |
| `operations.retention.scrub_batches` | `kind`, `outcome` (`ok`, `timeout`, `error`) | One per scrub statement |
| `operations.retention.scrubbed` | `kind` | Operations those statements scrubbed, zeros included |

Because `deleted` is emitted as zero on runs that delete nothing, a series
summing to zero while `runs` reports means retention runs but prunes nothing,
while a missing series means no runs. A scrub that times out or fails also logs
at `warn`, as does a failed run.

## Public operations duration

Every process that terminalizes a public operation (the cluster-controller
dispatcher or an API process running an operation inline, plus expiry sweeps
and enqueue-time cancellations) emits one sample to `operations.duration_ms`
when the operation reaches a terminal state:

| Metric | Tags | Value |
| --- | --- | --- |
| `operations.duration_ms` | `api_product`, `kind`, `state`, optional `executor` | End-to-end distribution in milliseconds from `created_at` to `completed_at` on the database clock, covering queue wait, retries, and execution |

Because every executor emits samples for the operations it terminalizes,
aggregate `operations.duration_ms` as a distribution (percentiles or count)
across replicas rather than combining replicas with `max`. For Native
`wake_sandbox` with `state:succeeded`, this measures time-to-ready. For Native
`create_sandbox`, fresh creates wait for readiness before succeeding, while a
retry that finds an existing row can record `state:succeeded` before readiness
is confirmed.

## Firewall rules rollout progress

While `SPACE_FIREWALL_RULES_CONTROLLER_ENABLED` is on, the cluster
controller's elected leader reads the unfinished firewall rules rollout every
rollout tick period, apart from the ticks, and emits:

| Metric | Tags | Value |
| --- | --- | --- |
| `firewall_rules.rollout.items` | `phase` | Its items in `unissued`, `awaiting_proof`, `in_flight`, `done` or `failed` |
| `firewall_rules.rollout.progress_age_seconds` | `phase` | Under the rollout's `canary`, `rolling` or `paused`: seconds since it started or changed phase, or any item was issued or reached done or failed; 0 under the other two |

The age is on the database clock. A lease, a wait, a charged attempt or an
answered round isn't progress until the item it belongs to is done or failed.
With no unfinished rollout every series reports 0. A failed read logs
`reading the firewall rules rollout's progress failed` at `warn` and emits
nothing, and a read that never returns stops the reports; a tick that never
returns doesn't. No rollout or node is a tag.
As with the censuses above, combine replicas with `max`; under cumulative OTLP
export a former leader's last value can linger. While a rollout is unfinished,
a pending target whose node is offline is listed with the `node_offline`
blocker, and one whose node is removed (deregistered, or its instance fenced
for termination by a v2 drain) with `node_removed` (`GET
/firewall-rollouts/{rollout_id}/items`). A finished rollout's items have no
blocker: a completed rollout's pending targets are the ones its completion
skipped, and each one's `last_error` says why, as of when completion writes it:
a node deleted when completion read the targets but registered again by then is
reported as fenced. A drained or terminating node a drain hasn't fenced can
still return to service, so its target isn't removed and holds the rollout;
only the v2 drain's `aws` terminator fences, so under a v1 drain or the
`kube-delete` or `noop` terminator such a target holds until it proves, its
registration is deleted, or an operator aborts. A removed node's pending
target, `unissued` or `awaiting_proof`, holds no slot and completion
skips it, except an issued canary, which keeps the rollout in canary until its
node is no longer removed and its check proves it, or an operator aborts.
Completion also needs a done target, and a removed node's target is never
leased, so a rollout whose every target is removed before its canary is issued
stays in canary until one of them returns and proves, or an operator aborts. One
whose check was leased before its node was removed stays `in_flight`, holding
its slot and completion, until its check ends or its lease lapses; a lapse, its
last included, returns it to pending, and completion then skips it, except an
issued canary, which still holds as above. Only pending targets are given a
blocker: a removed node's target whose check fails, as when it spends its last
attempt on a fresh mismatch or refusal, or at once on a fresh unowned census,
counts as `failed`, shows no blocker and holds completion until an operator
aborts.

## Environment placement shadow

While `SPACE_ENVIRONMENT_PLACEMENT_GATE` is `shadow`, each substrate reports
what `on` would refuse (see "Placing work by environment" in
[execution-environments.md](execution-environments.md)). Nothing is emitted
while it's `off`.

| Metric | Tags | Value |
| --- | --- | --- |
| `environment_placement.would_refuse` | `path`, `reason` | Counter, Direct: one per candidate node a placement statement returned that `on` would leave out |
| `environment_placement.running_pods` | `placement` | Gauge, Kubernetes: bound sandbox pods on a node, by how the node's labels compare with the environment they record |
| `environment_placement.pending_pods` | `reason` | Gauge, Kubernetes: bound sandbox pods the gate, `on`, holds back, unschedulable because no node carries the environment label they require |

On Direct, `path` names the statement (`cached_create`, `last_known_create`,
`pull_create`, `pool_adoption`, `restore_source` or `restore_remote`) and
`reason` is `no_evidence`, `incomplete`, `stale` or
`environment_not_usable`, except that a restore candidate whose evidence
doesn't list the checkpoint's environment counts as
`restore_not_cold_bootable`: a node lists an environment as usable when it
can cold boot it, which a restore doesn't need, so that count is the restores
`on` would hold back that the node might have loaded. Each statement adds the
number of candidates the gate would refuse for each reason, so the counter
measures refused candidates, not refused requests. Each statement also logs
`environment placement gate would refuse these candidates` at `info`, once
per reason, with the count and the nodes.

The counter covers only the candidates `on` would take away, not the ones it
would add: those the environment match admits in place of a legacy check, and
the last-known and pull-on-create candidates a create reaches once `on`
refuses every ready holder. When shadow
can't read a build's environment binding it logs `environment placement gate
couldn't read the build's environment` at `warn` and places the work as
unbound, as `off` does, so that work counts nothing.

On Kubernetes the scheduler picks the node, so the cluster controller's
elected leader compares, once a minute, the recorded environment of every
bound pod on a node, running or still starting, with that node's environment
labels, from its pod and Node
reflectors. `placement` is `admitted`, `no_evidence` (the node has no
environment label at all) or `environment_not_usable` (the node is labeled
with other environments). Labels carry no receipt time, so a stale or
incomplete node reads as whatever node-ctl last wrote. Every `placement` is
emitted on every tick, zeros included, and a tick whose reflectors aren't
ready emits nothing. The census also runs while the gate is `on`, which
Kubernetes doesn't support yet (see "Not covered" in
[execution-environments.md](execution-environments.md)); there, a non-zero
value is a pod placed before the switch, or one whose node lost the
label after it was placed: node affinity isn't checked once a pod runs.
The census counts only pods that record an environment, so it leaves out
pods created while the gate was `off`, which carry no annotation, pods whose
node isn't in the controller's Node cache, and pods whose annotation doesn't
parse, which it logs at `warn`. A zero during a shadow rollout therefore says
nothing about pods created before the switch to `shadow`. Combine replicas with
`max`, as for the transient-lifecycle census.

The same tick counts `environment_placement.pending_pods`: bound pods built
with the gate `on` that have no node, that the scheduler has ruled
unschedulable, and whose environment label no node carries. `reason` is
`no_evidence` when no node carries any environment label, as on a new cluster
or after a fleet-wide node-manager rollout whose observation node-ctl can't
decode, and `environment_not_usable` when nodes carry only other
environments' labels. A pod whose label some node carries isn't counted, since
something other than its environment keeps it off that node. Shadow pods
require no label, so the gauge stays at zero until the gate is `on`. A
non-zero `no_evidence` means `on` is holding back all bound work. Switching
the gate to `shadow` lets new pods place without the label; a held pod keeps
the requirement it was built with. A restore pinned to its source node that
kubelet refuses fails, and the census counts no failed pod, so neither gauge
shows it.

## Reserved DNS upstream connections

The net-gateway resolves guest queries to the reserved resolver addresses over
DNS-over-TLS through Hickory, or over plain UDP and TCP DNS on port 53 when
`SPACE_NET_GATEWAY_RESERVED_DNS_UPSTREAMS` is set to a valid list (an empty or
invalid value keeps DNS-over-TLS, and a change takes effect after restarting
the sandbox manager and relaunching the gateway; see
[configuration](configuration.md)). The gateway tracks each upstream address
and protocol on its own, and the `resolver` tag always names the guest-facing
address (`cloudflare` or `google`), not the upstream that answered.
Upstreams close idle connections routinely.
Hickory would report a send on a closed connection as `Busy`, treat it as
backpressure, and after a few closed pooled connections fail the lookup with
`NoConnections`, which makes the gateway rebuild the resolver and drop its
cache.

The gateway learns when Hickory's task for a connection exits, so such a send
never reaches Hickory. A request that times out or fails in transport marks its
connection failed too: a connection can stall without closing, and Hickory
would otherwise keep every other pooled connection that shares it until each
timed out in turn. A send on a closed or failed connection moves to the newest
usable connection to the same upstream, or to the one reconnect that every
such send shares. The reconnect runs to completion even if those sends are
cancelled. The connection count shrinks back to one after a burst. Each of
these sends counts once in `gateway.reserved_dns.upstream_closed`, tagged
`resolver` and `outcome`: `reused`, `reconnected`, or `failed` when the
reconnect failed and no connection was usable.

These still warn and count as before:

- `reserved DNS upstream connection failed` for any failed connection,
  including a failed reconnect;
- `reserved DNS upstream request failed` for each error Hickory receives,
  including `Busy` from an open connection at its request limit, with two
  exceptions logged at debug instead: a send whose shared reconnect failed or
  stopped (a failed connect has already logged
  `reserved DNS upstream connection failed` once for all of its sends), and an
  `UnexpectedEof` on a connection that had already answered a request, which
  Hickory may retry on another connection. The lookup logs such a close again
  at WARN if the lookup fails, including at its deadline;
- `reserved DNS resolver replaced after NoConnections`, now reached by real
  connection failures rather than idle closes;
- the guest-facing `reserved DNS request failed` warning and
  `gateway.reserved_dns.request.duration_ms`, both with `reason` `transport`,
  for lookups that fail with `NoConnections`; Hickory reports exhausted `Busy`
  as `NoConnections` too, so this path does not produce `resolver_busy`.

`gateway.reserved_dns.upstream.request.duration_ms` times each query the
gateway hands to an upstream connection, from the send to its first response
or failure, including any wait for a shared reconnect. It is tagged `resolver`
and `outcome`: `answered`, `timeout` or `no_response` (Hickory's per-attempt
timeout), `busy`, `error`, or `cancelled` when the send was dropped first.
Unlike `gateway.reserved_dns.request.duration_ms`, it excludes cache hits,
local answers and capacity rejections.

With plain-DNS upstreams, one gateway rate-limits upstream sends across UDP and
TCP and both resolvers together with a token bucket that refills at 128 tokens
per second up to a burst of 128. A truncated UDP answer retried over TCP
consumes two tokens. A refused send never reaches an upstream or records
`gateway.reserved_dns.upstream.request.duration_ms` (if the TCP retry of a
truncated UDP answer is refused, the initial UDP send still reached the upstream
and recorded its upstream duration): the guest gets SERVFAIL, and
`gateway.reserved_dns.request.duration_ms` counts the lookup with `reason`
`upstream_rate_limited`, logged at debug rather than as a
`reserved DNS request failed` warning. A query waits for one of the gateway's 64
upstream UDP sockets, or 16 upstream TCP connections, when all are in use,
inside its timeout. Direct guest UDP or TCP to a listed plain-DNS upstream on
port 53 is denied as the `reserved-dns-upstream` platform guardrail; other
ports and other servers follow the policy.

`gateway.reserved_dns.upstream_busy.lookup_in_flight` samples only `Busy` that
reaches Hickory, not sends on closed connections. A send that races the
connection's exit can still reach Hickory as `Busy`.
