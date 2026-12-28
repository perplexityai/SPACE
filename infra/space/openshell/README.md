# OpenShell Gateway with the SPACE driver

`chart/` runs two containers in one pod:

- **`openshell-gateway`**: NVIDIA's upstream
  [OpenShell](https://github.com/NVIDIA/OpenShell) Gateway image, unmodified
  and pinned by digest.
- **`space-openshell-driver`**: SPACE's external compute driver
  (`space-openshell-driver-svc`), which serves OpenShell's `ComputeDriver` gRPC
  service on a Unix socket and turns it into SPACE native API calls.

The gateway does not start or supervise an external driver; it connects to a
socket that must already be served. The chart therefore runs the driver as a
sidecar (an init container with `restartPolicy: Always`): the kubelet starts
it first, waits for its startup probe to connect to the socket, and only then
starts the gateway. Both containers mount one `emptyDir` at `/run/openshell`,
and the rendered `gateway.toml` names the driver and that socket:

```toml
[openshell.gateway]
compute_driver = "space"

[openshell.drivers."space"]
socket_path = "/run/openshell/space.sock"
```

Both containers run as `1000:1000`, the upstream gateway image's account. The
driver leaves its socket writable by its owner only, so the gateway has to
open it as the same account.

The pod is a single replica with the `Recreate` strategy: the socket is local
to the pod, and the default SQLite state has one writer. If the driver exits,
the kubelet restarts it in place and it reclaims its socket.

## Images

| Image | Source | Pin |
| --- | --- | --- |
| `space-openshell-driver` | `//docker:openshell_driver_image`; `main-ci.yml` publishes `space/openshell-driver:<commit sha>` from `main` | the SPACE commit |
| `quay.io/ai-openshell/gateway` | upstream release | `gateway.image.tag` and `gateway.image.digest` |

### Gateway pin

The gateway is pinned to the release the driver's protocol bindings are
generated from (`OPENSHELL_RELEASE_VERSION` in
`crates/l20_domain/openshell/protocol`, vendored under `proto/openshell`).
`gateway.image.tag` and the chart's `appVersion` name that release, and the
chart refuses to render without a digest.

| | |
| --- | --- |
| Release | `v0.1.13` (commit `18fae6bd0f145b6dcff94069478f2f5163e4f3de`) |
| Image index | `sha256:63233dfd1b4b4bda687cadf8bc9948f90406eb5eda0efa901169faad518a006b` |
| `linux/amd64` manifest | `sha256:3eed39d14b74ffad17a9c46efcc15d079be35915010154a3abc8b8d55c261ed0` |
| `linux/arm64` manifest | `sha256:a49e623b532409a4b2384267747345f3967a198d3c78882a06ff20ea5942f826` |

The chart pins the index, so either architecture resolves to the manifest
above. The published driver image is `linux/amd64` only, so the chart's default
`nodeSelector` keeps the pod on amd64 nodes; `values-kind.yaml` clears it so
that a Kind node on an arm64 host can run the amd64 driver image under
emulation. Read a release's digests with:

```bash
docker buildx imagetools inspect quay.io/ai-openshell/gateway:0.1.13
```

To move to another release, follow `proto/openshell/README.md`: the bindings
and this pin change together.

## Configuration and secrets

The chart creates no Secret by default. Create the ones below in the release's namespace
and pass their names; values never go in a values file.

### Driver

| Setting | Chart value | Reaches the driver as | Notes |
| --- | --- | --- | --- |
| SPACE API endpoint | `driver.spaceApiEndpoint` (required) | `SPACE_API_ENDPOINT` | Use HTTPS, including inside a cluster. URLs containing credentials are rejected. |
| Local HTTP exception | `driver.allowInsecureHttp` | `SPACE_ALLOW_INSECURE_HTTP` | Off by default. Only literal loopback IPs may use HTTP without this opt-in. The isolated Kind example enables it for the local Service. |
| SPACE API token | `driver.spaceApiToken.existingSecret.name` (required) and `.key` | `SPACE_API_TOKEN` | Bearer token for the SPACE native API, read from a Secret. The driver creates, lists and deletes sandboxes as this token's organization. It has no flag, so the token never appears in a process listing. |
| Default sandbox template | `driver.defaultImage` | `SPACE_DEFAULT_IMAGE` | |
| Gateway-managed lifecycle | `driver.gatewayManagesLifecycle` | `OPENSHELL_GATEWAY_MANAGES_LIFECYCLE` | Off until the driver implements `StartSandbox` and `StopSandbox`. |
| Socket path | `socket.directory`, `socket.name` | `OPENSHELL_DRIVER_SOCKET_PATH` | Also written to `gateway.toml`. |
| Log filter | `driver.logLevel` | `RUST_LOG` | |

The driver records which OpenShell sandbox a
SPACE sandbox serves in that sandbox's metadata (`openshell.sandbox_id`,
`openshell.sandbox_name`, `openshell.workspace` and
`openshell.template`) and treats every sandbox in the token's organization
that carries those keys as its own. Give the driver an organization of its
own: anyone who can create sandboxes there can write that metadata.

Set `driver.sessionRecovery.enabled: true` with `driver.gatewayEndpoint` to
resume policy sync after a restart. The chart creates an empty Opaque Secret
named `<service.name>-driver-sessions` and sets `OPENSHELL_DRIVER_SESSION_SECRET`.
Only the driver mounts the projected API credential. Its service account can
get and patch that one Secret. Protect it as bearer credentials: restrict
namespace access, use encryption at rest and keep the release single-writer.
Each sandbox consumes one key; the Kubernetes Secret size limit applies.

Use durable gateway state and a stable gateway signing identity. The driver
renews credentials while running, saves rotations and revalidates the live
configuration before reporting Ready. Recreate sandboxes that predate this
setting or whose credentials expired during an outage. Disabling recovery
or uninstalling the release removes the chart-managed Secret.

Caller driver configuration stays disabled. Do not send an owner: the driver
ignores legacy `openshell.owner` metadata. Validation and create accept a
reference to the configured `driver.defaultImage` or use it when omitted.
Other templates are rejected even if the shared token can access them. Validation
does not provision a sandbox. Custom commands, environment, resources and
template labels are unsupported. The driver reports the SPACE sandbox ID as
`instance_id` (gateway `agent_pod`), not a runtime generation.

Set `driver.gatewayEndpoint` to `https://127.0.0.1:8080` for configuration
sync and `driver.gatewayTls.caSecretName` to a Secret containing the server CA
(`ca.crt`). For mutual TLS, also set `driver.gatewayTls.clientSecretName` to
a client Secret containing `tls.crt` and `tls.key`. Override
the three paths via `driver.gatewayTls.caCert`, `clientCert` and `clientKey`.
Use loopback HTTP without a Secret only with a plaintext gateway.
Without an endpoint the static `driver.networkPolicy` applies and the
driver does not report Ready.

Sync starts with deny-all and replaces it with the effective gateway policy
every time its generation changes (two-second poll). Leave `driver.networkPolicy`
unset. Ready requires Running, a successful SPACE PATCH operation and gateway
acceptance. The operation does not prove host enforcement. L4 rules allow
only the listed ports on exact domains or IPs. Configured baseline domains
use port 443 even with empty rules; domain grants add the guest DNS resolvers
on port 53. Exact HTTP rules omit the baseline and use TLS interception.
Binary-specific selectors, wildcard hosts and unsupported policy sections
reject the create or fail a later load without a PATCH. Upgrade all SPACE
policy readers before enabling this driver: older protobuf readers can
discard the port selector and allow every port. The driver renews gateway credentials
while polling. Without session recovery, recreate the sandbox after a driver
restart to resume sync. Expiry does not revoke the last submitted policy.

### Recovering interrupted creates and deletes

Upgrade the SPACE control plane before the driver. If a create response is
lost and inventory is empty, cleanup can query `POST /v1/sandbox-create-lookups`
with the original key and body. This read-only lookup requires an untagged
local organization. A retained operation identifies the target even before
it is listed. Only a successful null response clears an unresolved submission
without a target. An older server's 404 is an error, not evidence of absence.

The first delete key names the OpenShell ID. SPACE checks the physical ID in
the request fingerprint, so a retry against a different claimant conflicts
while the original key is retained. Do not reuse IDs: the gateway delete RPC
does not identify a physical instance. Drain pending deletes before upgrading
from a driver that used physical IDs in its keys.

Native DELETE returns
`Idempotency-Replayed: true` when it returns a retained operation. After a
restart the driver follows the same keys and checks the binding before each
retry. Replayed failures count against the RPC deadline but not the budget
of five new attempts. Older servers or proxies that omit the header make
every response count toward that budget, so repeated restarts can stall cleanup.

### Operator safeguards

Keep native sandbox writes exclusive to the driver in its organization.
Metadata is not proof of origin. Before rotating the token, verify that its
replacement sees the same organization and existing bindings. A valid token
for a different organization can return an empty inventory.

Do not use a metadata edit to cancel an in-flight delete. The driver checks
the binding before sending a delete, but SPACE does not compare the binding
atomically at admission. Before detaching a sandbox, stop gateway mutations,
drain outstanding operations and verify no delete is pending.

Before rolling back to a driver without lifecycle support, stop new creates.
Delete the managed sandboxes through the current gateway, wait for each
delete to finish and verify the recorded IDs are absent in the native SPACE
API. Only then roll back: the earlier driver returns an empty list and
cannot release leftover VMs.

### Gateway

Provide a PVC for the default SQLite database, or point the gateway at an
external PostgreSQL database. When using a Secret, verify that its URL names
durable storage: Helm cannot inspect the Secret. Rebuilding driver bindings
does not restore gateway identity or caller records. Back up existing SQLite
state before replacing a pod; attaching a blank PVC does not migrate it.
Only disposable Kind tests opt into `gateway.state.allowEphemeral`.

| Material | Chart value | Contents | Notes |
| --- | --- | --- | --- |
| Listener TLS | `gateway.tls.secretName` (required unless `gateway.tls.disabled`) | `kubernetes.io/tls` Secret: `tls.crt`, `tls.key` | Certificate the gateway serves to CLI and API clients. |
| Client CA | `gateway.tls.clientCaSecretName` (optional) | Secret: `ca.crt` | Verifies client certificates for mTLS user authentication. |
| Sandbox signing bundle | `gateway.jwt.secretName` (required unless `gateway.localPki.generate`) | Secret: `signing.pem`, `public.pem`, `kid` | Signs the credentials the gateway mints for sandboxes. Separate from listener TLS. |
| Database URL | `gateway.database.existingSecret.name` and `.key` (optional) | Secret key holding the URL, for example a Postgres URL with its credentials | Without it the gateway uses SQLite at `gateway.database.url`. |
| State volume | `gateway.state.existingClaim` (required for default SQLite) | PersistentVolumeClaim mounted at `/var/openshell` | Stores the SQLite database across pod replacement. |

User authentication is the operator's choice and has no default that admits
callers: the gateway needs mTLS (a client CA), OIDC, or another mechanism
configured, or it refuses user calls. Add tables the chart does not render,
such as `[openshell.gateway.oidc]`, through `gateway.extraConfig`.
`gateway.auth.allowUnauthenticatedUsers` accepts every caller and is for local
development only.

`openshell-gateway generate-certs` creates a listener certificate, a client
certificate and a signing bundle for an installation that has no PKI of its
own.

## Qualify a filesystem policy build

The [filesystem compiler](../../../crates/l40_api/openshell/driver/src/filesystem.rs)
is a library. Installing the chart does not enable policy-aware creation.
Only use it with [managed Linux guests](../../../crates/l40_api/spaced/guest/execution/README.md#cloud-sandbox-configuration).
For a dedicated image derived from the systemd seed, install this drop-in at
`/etc/systemd/system/spaced.service.d/20-confinement.conf` before building
the image. Keep the update selector's pre-start command intact.

```ini
[Service]
ExecStart=
ExecStart=/usr/local/bin/spaced-svc --require-confinement
```

In an isolated, quiescent boot of the exact build, run the
[collector](../../../scripts/guest_path_inventory.py) as root with Python 3.11+
through the image qualification harness, not a tenant command or the driver
host. Supply the runtime and full `name@sha256:...` artifact reference from
trusted build metadata. Include every supported explicit grant and workdir
plus the network baseline, even for paths that might not exist:

```sh
python3 -I guest_path_inventory.py "$runtime" "$build" \
  /work /bin /usr /lib /etc /app /var/log /proc /dev/urandom /tmp /dev/null
```

Capture stdout outside the scanned trees. Keep the result in operator-owned,
read-only configuration keyed by runtime and build. The digest identifies the
image, not the author of the inventory. Never accept workload-supplied data.
Every eligible environment twin, warm donor and base snapshot must have the
same bindings and overlap relationships through installation. Compare captures
before admission; exclude builds with differing results, dynamic mounts under
grants or mutable setup between qualification and installation. Requalify
before adding a twin or changing the supported grants. The collector limits
one capture to 512 names and one million visited entries. Unknown names fail
compilation; only confirmed absence can omit an optional default.

Load `QualifiedInventory::load(&resolved_variant, bytes)` once per variant.
Pass that inventory to `compile_filesystem` (strict) or explicitly opt into
`compile_with_rpc_fallback`. Neither weakens `hard_requirement`. Pin create
to the same runtime and artifact, set `guest_config.confinement` from
`compiled.sandbox_confinement()?` and retain `compiled.admission_path(...)`
for program and file names. Do not scan on wake. Check the acknowledged
level against the requested minimum before dispatch; the guest itself gates
requests during replay. Network checks are separate.

On an isolated test installation with the build admitted, use the
[native smoke environment](../../../docs/native-api-hardening.md#run-the-native-inventory)
and a merged-`/usr` guest with ELF `/usr/bin/dash`, its loader under
`/usr/lib`, `/usr/bin/true` and a normally readable `/etc/passwd`:

```sh
SPACE_SMOKE_BACKEND=deployed SPACE_SMOKE_API_SURFACE=native \
  SPACE_TEMPLATE="$build" SPACE_SMOKE_CONFINEMENT_RUNTIME="$runtime" \
  SPACE_SMOKE_CONFINEMENT_LEVEL=rpc_only \
  uv run --frozen --python 3.11 -m space_smoke run native_contract.guest_confinement
```

Use `process_tree` on a Landlock-capable guest. Repeat for `firecracker` and
`cloud-hypervisor` on each supported creation path. The scenario checks
command and file access through create, pause/resume, suspend/restore and
stop/start. It does not force placement or prove which donor supplied create.

## Run it on Kind

`values-kind.yaml` is for local development: a plaintext listener,
unauthenticated user calls, and a throwaway signing bundle that an init
container generates for each new pod.

```bash
# Build the driver image from this checkout. The build stage's tooling is
# x86_64 only, so both builds name the platform; an arm64 host emulates it.
docker build --platform linux/amd64 -f docker/Dockerfile.rust-build-common \
  --target build-artifacts-openshell-driver \
  --build-arg SPACE_RUST_ARTIFACT_SET=openshell-driver \
  -t space-rust-build-openshell-driver:local .
docker build --platform linux/amd64 -f docker/Dockerfile.openshell-driver \
  -t space-openshell-driver:local .

kind load docker-image space-openshell-driver:local --name space-local

# The driver calls the SPACE API as the Kind stack's local account. A session
# token expires; recreate the Secret and restart the pod when it does.
kubectl --context kind-space-local -n space create secret generic space-openshell-driver \
  --from-literal=token="$(curl -fsS -X POST http://localhost:8080/auth/v1/sessions \
    -H 'content-type: application/json' \
    -d '{"email":"root@local","password":"password"}' | jq -r .token)"

helm upgrade --install space-openshell-gateway infra/space/openshell/chart \
  --kube-context kind-space-local --namespace space \
  -f infra/space/openshell/chart/values-kind.yaml
kubectl --context kind-space-local -n space rollout status deployment/space-openshell-gateway
```

`values-kind.yaml` points the driver at `http://space-api:8080`, the Kind
stack's API Service; set `driver.spaceApiEndpoint` for another cluster.

Check that the gateway negotiated with the driver, using the `openshell` CLI of
the pinned release:

```bash
kubectl --context kind-space-local -n space port-forward svc/space-openshell-gateway 18080:8080 &
openshell gateway info --gateway-endpoint http://127.0.0.1:18080
```

The output names `space` as the compute driver and lists the capabilities it
negotiated.

With that port-forward running, the stock Kind chart defaults and a
`SPACE_API_TOKEN` for the same local organization, run a manual SDK scenario
from the repository root:

```bash
SPACE_SMOKE_API_SURFACE=native KIND_CLUSTER=space-local SKIP_BOOTSTRAP=1 \
  uv run --frozen --with openshell==0.1.13 --exclude-newer-package openshell=2026-12-18 \
  python -m space_smoke run native.openshell_lifecycle
```

Replace the scenario name in the command to run each check independently:

| Scenario | What it verifies |
| --- | --- |
| `native.openshell_lifecycle` | Default and explicit creates, get/list, native bindings, and removal from both APIs. Checks readiness after configuration admission. |
| `native.openshell_admission` | Invalid or unapproved templates and caller driver configuration leave no binding in either inventory. |
| `native.openshell_name_reuse` | A duplicate live name fails without replacing the original. After deletion, a repeated delete with `allow_missing` succeeds and the name gets fresh IDs on reuse. |
| `native.openshell_isolation` | Two live sandboxes appear exactly once across one-item pages. Deleting one preserves the other's running VM and binding. Requires two free slots. |
