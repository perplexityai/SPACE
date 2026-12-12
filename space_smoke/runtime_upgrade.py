"""A stopped sandbox's runtime upgrade boots in its pod and leaves it stopped; a start's boots it.

On Kubernetes a sandbox's microVM launches in its pod's shim, so a runtime
upgrade does too: the pod carries the `space.pplx.net/checkpoint:
runtime-upgrade` mode and its `space.pplx.net/runtime-upgrade-*` annotations,
and its shim calls sandbox-manager's `UpgradeRuntime`. The control plane
renders that pod for two callers this scenario drives:

- `SubstrateAdapter::upgrade_stopped_runtime`, which nothing in SPACE calls
  yet. The api's test-only trigger, `POST /debug/sandbox/{id}/upgrade-stopped-
  runtime` on the admin surface, mounted only while
  `SPACE_ADMIN_RUNTIME_UPGRADE_TEST_HOOK_ENABLED` is on, reaches it.
- a start of a stopped sandbox while `SPACE_RUNTIME_UPGRADE_AT_ACTIVATION_ENABLED`
  is on, on the API and the cluster controller (either may drive a start).

The scenario scopes both settings to itself under the public-API and
controller mutation Leases, and puts the standing literals back. It seeds the
execution environment catalog (`runtime_environments`) with E0 and
Firecracker 1.17.0 / Linux 6.1.155 (E1), sets the cluster
policy through the admin API, and restores the policy and catalog rows it
captured, through named SQL operations, since the policy store has no verb
that clears a default. Nodes also write the catalog: the cluster controller
rebuilds it from their certified upgrade paths every few minutes, so an edge
the scenario seeds that no node certifies lasts only until the next rebuild.

A sandbox can move to E1 only on a worker that installed and certifies E1,
which a worker shows by enforcing it as its default once the policy names it
(`GET /runtime-environments/nodes`). A bench whose workers don't is an
infrastructure error, never a pass.

Observables: the admin trigger's response, the pods the apiserver delivers
(watched from before each arm), the node's publication of the sandbox
(`sandbox_observed_states`: status and execution environment), the sandbox's
disk snapshot rows (polled: the trigger answers once the backup is enqueued),
the sandbox's lifecycle as the control plane's `sandboxes` row records it
(read through SQL, once after each trigger answers), and a file written
before the stop read back after the start.
"""

from __future__ import annotations

import dataclasses
import json
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, TypeVar

from space_smoke.capabilities import (
    ExecutionRow,
    PublishedExecution,
    RuntimeEnvironmentSnapshot,
    RuntimeUpgradeControl,
    SandboxPodWatch,
)
from space_smoke.runtime import (
    Compensation,
    InconclusiveSmoke,
    ResourceScope,
    SmokeConfigurationError,
    cleanup_seconds_left,
)

if TYPE_CHECKING:
    from space_smoke.fixtures import CommandSandboxFixture

# `docs/execution-environments.md`, "Selection and lifecycle".
E0 = "sha256:3168c96b5719ce62543ae53e6641a4eb80416a9f01e5585f6f76c3c70111fa0b"
E1 = "sha256:6e97c03b2523af6cc7b8e67bcde3fd89cf756c1958b10c24472aeadd68a32e0a"
# A binding the bench's nodes don't certify an edge to from E0, so the
# controller's edge rebuild never adds one: a default of E2 strands an E0
# sandbox however the rebuild's timing falls.
E2 = "sha256:959f1181ac69f0dde7125fbc81be6fcd75b64e9e06e7a393f067b96eb6fb2ac4"
# The catalog rows a node build would publish for the bindings.
CATALOG: tuple[tuple[str, str, str, str], ...] = (
    (E0, "1.15.1", "6.1.155", "9.0.0"),
    (E1, "1.17.0", "6.1.155", "12.0.0"),
)
STRANDED_ROW: tuple[str, str, str, str] = (E2, "1.17.0", "6.18.44", "12.0.0")

ACTIVATION_ENV = "SPACE_RUNTIME_UPGRADE_AT_ACTIVATION_ENABLED"
HOOK_ENV = "SPACE_ADMIN_RUNTIME_UPGRADE_TEST_HOOK_ENABLED"
PLACEMENT_GATE_ENV = "SPACE_ENVIRONMENT_PLACEMENT_GATE"
# The only env this scenario may touch on each Deployment, and the literals
# `pplx_space_env_vars::env_flag` treats as enabled.
API_ENV_KEYS: tuple[str, ...] = (ACTIVATION_ENV, HOOK_ENV)
CONTROLLER_ENV_KEYS: tuple[str, ...] = (ACTIVATION_ENV,)
ENV_TRUTHY_LITERALS = frozenset({"1", "true", "yes", "on", "enabled"})

# `crates/l40_api/sandbox/pod/src/runtime_upgrade.rs`.
SANDBOX_ID_LABEL = "space.pplx.net/sandbox-id"
CHECKPOINT_ANNOTATION = "space.pplx.net/checkpoint"
RUNTIME_UPGRADE_CHECKPOINT = "runtime-upgrade"
OPERATION_ANNOTATION = "space.pplx.net/runtime-upgrade-operation-id"
TARGET_ENVIRONMENT_ANNOTATION = "space.pplx.net/runtime-upgrade-target-environment"
TARGET_STATE_ANNOTATION = "space.pplx.net/runtime-upgrade-target-state"

T = TypeVar("T")


# The API's runtime-policy cache TTL (`POLICY_CACHE_TTL` in
# `crates/l40_api/substrate/core/src/runtime_upgrade.rs`).
POLICY_CACHE_TTL = 5.0
# How long a trigger refused as stranded is asked again: three cache TTLs.
POLICY_CONVERGENCE_TIMEOUT = 3 * POLICY_CACHE_TTL
# What a stranded refusal says (`stranded_error` in the same file).
STRANDED_REFUSAL = "no certified upgrade edge"
# How long a caller waits for the pod watch to advance through its post-call fence.
WATCH_DELIVERY_TIMEOUT = 60.0


def refused_as_stranded(body: Mapping[str, Any]) -> bool:
    """Whether a refusal's body names the stranded cause."""

    return STRANDED_REFUSAL in json.dumps(body)


def poll(
    read: Callable[[], T], done: Callable[[T], bool], *, timeout: float, interval: float
) -> T:
    """Read until `done` or the deadline passes; the last reading either way."""

    deadline = time.monotonic() + timeout
    observed = read()
    while not done(observed) and time.monotonic() < deadline:
        time.sleep(interval)
        observed = read()
    return observed


def bare(sandbox_id: str) -> str:
    """The sandbox's UUID: the native surface names it `sbx_<uuid>`, the controls take the UUID."""

    return sandbox_id.removeprefix("sbx_")


def validate_runtime_upgrade_env(
    api: Mapping[str, Any], controller: Mapping[str, Any]
) -> None:
    """Refuse any key off the two closed lists."""

    for keys, values, owner in (
        (API_ENV_KEYS, api, "API"),
        (CONTROLLER_ENV_KEYS, controller, "cluster-controller"),
    ):
        unknown = sorted(set(values) - set(keys))
        if unknown:
            raise ValueError(
                f"refusing non-runtime-upgrade {owner} env keys: {unknown}"
            )


def annotations(document: Mapping[str, Any] | None) -> Mapping[str, str]:
    metadata = (document or {}).get("metadata") or {}
    return metadata.get("annotations") or {}


def runtime_upgrade_pod_problems(
    documents: list[Mapping[str, Any]], *, target_state: str, operation_id: str | None
) -> list[str]:
    """Why the pods an arm created don't all boot one upgrade to E1 with `target_state`."""

    if not documents:
        return ["no pod was created"]
    problems = []
    operations = set()
    for document in documents:
        name = ((document.get("metadata") or {}).get("name")) or "a pod"
        found = annotations(document)
        if found.get(CHECKPOINT_ANNOTATION) != RUNTIME_UPGRADE_CHECKPOINT:
            problems.append(f"{name}: checkpoint {found.get(CHECKPOINT_ANNOTATION)!r}")
        if found.get(TARGET_ENVIRONMENT_ANNOTATION) != E1:
            problems.append(f"{name}: target {found.get(TARGET_ENVIRONMENT_ANNOTATION)!r}")
        if found.get(TARGET_STATE_ANNOTATION) != target_state:
            problems.append(f"{name}: target state {found.get(TARGET_STATE_ANNOTATION)!r}")
        op = found.get(OPERATION_ANNOTATION)
        if not isinstance(op, str) or not op.strip():
            problems.append(f"{name}: operation {op!r}")
        else:
            operations.add(op)
    if operations and len(operations) != 1:
        problems.append(f"the pods name {len(operations)} operations: {sorted(operations)}")
    elif operations and operation_id is not None and operations != {operation_id}:
        problems.append(f"the pods name operation {operations}, not {operation_id}")
    return problems


def worker_enforces(
    nodes: list[Mapping[str, Any]],
    environment: str | None = None,
    *,
    allow_startup_only: bool = False,
) -> list[str]:
    """The workers not enforcing `environment` (or the restored standing policy when `None`) at the current policy."""

    saw_worker = False
    lagging = []
    for node in nodes:
        if node.get("role") != "worker":
            continue
        saw_worker = True
        enforced = node.get("enforced") or {}
        default_ref = enforced.get("default_environment_reference")
        allowed = enforced.get("allowed_environment_references") or ()
        default_ok = (
            default_ref == environment
            if environment is not None
            else default_ref not in (E1, E2)
        ) and (not allow_startup_only or E0 in allowed)
        applied_ok = node.get("applied_current") is True or (
            allow_startup_only
            and environment is None
            and node.get("applied_current") is None
            and enforced.get("applied_generation") is None
        )
        if (
            node.get("status_fresh") is not True
            or node.get("conformance") != "conforms"
            or not applied_ok
            or not default_ok
        ):
            lagging.append(str(node.get("name") or node.get("node_id")))
    return lagging if saw_worker else ["<no worker nodes reported>"]


class RuntimeUpgradeAssertions:
    """Scope the settings, catalog and policy to the scenario; judge each arm."""

    def __init__(
        self,
        fixture: CommandSandboxFixture,
        control: RuntimeUpgradeControl,
        scope: ResourceScope,
    ) -> None:
        self._fixture = fixture
        self._control = control
        self._scope = scope
        self._releases: list[Compensation] = []
        self._restore_env: Compensation | None = None
        self._restore_catalog: Compensation | None = None
        self._wait_restored_workers: Compensation | None = None
        self._standing_env: (
            tuple[dict[str, str | None], dict[str, str | None]] | None
        ) = None
        self._snapshot: RuntimeEnvironmentSnapshot | None = None
        self._seeded_refs: set[str] = set()
        self._watch: SandboxPodWatch | None = None
        self._watched_sandbox: str = ""
        self._watched_uids: frozenset[str] = frozenset()
        self._watched_executions: tuple[ExecutionRow, ...] = ()
        self._triggers = 0

    # --- the scoped settings, catalog and policy --------------------------------

    @contextmanager
    def scoped(self) -> Iterator[None]:
        """Put the standing env, catalog and policy back as the body unwinds, success or failure."""

        try:
            yield
        except BaseException as body_error:
            try:
                self.restore_standing()
            except Exception as restore_error:  # noqa: BLE001 - attached to the body's error
                body_error.add_note(
                    f"restoring the standing runtime-upgrade settings also failed: {restore_error!r}; "
                    "the scope's compensations stay armed"
                )
            raise
        self.restore_standing()

    def _ensure_leases_and_preflight(
        self,
    ) -> tuple[dict[str, str | None], dict[str, str | None]]:
        if self._standing_env is not None:
            return self._standing_env
        for acquire, label in (
            (self._control.acquire_public_api_mutation, "public API"),
            (self._control.acquire_runtime_upgrade_controller_mutation, "controller"),
        ):
            release = acquire()
            self._releases.append(
                self._scope.defer(f"release the {label} mutation lease", release, critical=True)
            )
        gate_env = self._control.environment_placement_env()
        if any(
            key.endswith(f":{PLACEMENT_GATE_ENV}") and value is not None and value.strip().lower() == "on"
            for key, value in gate_env.items()
        ):
            raise SmokeConfigurationError(
                f"refusing a bench where {PLACEMENT_GATE_ENV}=on (incompatible with {ACTIVATION_ENV}): {gate_env}"
            )
        standing = self._control.runtime_upgrade_env()
        if any(
            value is not None and value.strip().lower() in ENV_TRUTHY_LITERALS
            for env in standing
            for value in env.values()
        ):
            raise SmokeConfigurationError(
                "refusing a bench where runtime-upgrade Deployment overrides are already enabled: "
                f"api={standing[0]}, controller={standing[1]}"
            )
        self._standing_env = standing
        self._fixture.record("runtime_upgrade_env_before", {"api": standing[0], "controller": standing[1]})
        return standing

    def enable(self) -> None:
        """Both settings on, on the API and controller Deployments and their running pods."""

        standing = self._ensure_leases_and_preflight()
        if self._restore_env is None:
            self._restore_env = self._scope.defer(
                "restore the standing runtime-upgrade env",
                lambda: self._control.restore_runtime_upgrade_env(*standing),
                critical=True,
            )
        if self._wait_restored_workers is not None and self._restore_catalog is not None:
            self._scope.redefer(self._wait_restored_workers, self._restore_catalog)
        self._control.set_runtime_upgrade_env(
            {key: "true" for key in API_ENV_KEYS},
            {key: "true" for key in CONTROLLER_ENV_KEYS},
            record=standing,
        )
        live = self._control.runtime_upgrade_env()
        self._fixture.verify(
            all(value == "true" for value in live[0].values())
            and all(value == "true" for value in live[1].values()),
            "the rolled API and controller do not carry the runtime-upgrade settings",
            api=live[0],
            controller=live[1],
        )

    def seed_policy(self, *, edge: bool, e0_state: str, default: str = E1) -> None:
        """Seed the catalog (E0's upgrade edge to E1 only with `edge`), `default`, E0 in `e0_state`.

        A default of E2 seeds E2's row too, with no edge to it from E0."""

        self._ensure_leases_and_preflight()
        first_seed = self._snapshot is None
        if self._snapshot is None:
            snapshot = self._control.runtime_environment_snapshot()
            standing_states = {ref: state for ref, state, _ in snapshot.states}
            conflicting_states = {
                ref: standing_states[ref]
                for ref in (E0, E1, E2)
                if standing_states.get(ref) in ("deprecated", "blocked")
            }
            if snapshot.default_environment_ref in (E1, E2) or conflicting_states:
                raise SmokeConfigurationError(
                    "refusing a bench whose runtime environment policy already holds "
                    f"scenario state: default={snapshot.default_environment_ref!r}, "
                    f"states={conflicting_states}"
                )
            lagging = worker_enforces(
                self._control.runtime_policy_nodes(),
                snapshot.default_environment_ref,
                allow_startup_only=True,
            )
            if lagging:
                raise SmokeConfigurationError(
                    "refusing a bench whose workers do not enforce the standing runtime policy "
                    f"(default={snapshot.default_environment_ref!r}): lagging={lagging}"
                )
            self._snapshot = snapshot
            self._wait_restored_workers = self._scope.defer(
                "wait for workers to acknowledge the restored runtime policy",
                lambda: self._await_restored_workers(snapshot),
                critical=True,
            )
            self._restore_catalog = self._scope.defer(
                "restore the standing runtime environment catalog and policy",
                lambda: self._control.restore_runtime_environments(
                    snapshot, seeded_refs=sorted(self._seeded_refs)
                ),
                critical=True,
            )
        rows = (*CATALOG, STRANDED_ROW) if default == E2 else CATALOG
        self._seeded_refs.update(row[0] for row in rows)
        self._control.seed_runtime_environments(
            rows,
            upgrade_edges={E0: [E1] if edge else []},
            record=self._snapshot if first_seed else None,
        )
        self._control.set_runtime_environment_policy(
            default=default, states={E0: e0_state}
        )

    def _await_restored_workers(self, snapshot: RuntimeEnvironmentSnapshot) -> None:
        if self._restore_catalog is not None and self._restore_catalog.armed:
            raise RuntimeError("skipping worker convergence wait because catalog restore is still armed")
        left = cleanup_seconds_left()
        # Reserve 360 s of cleanup budget for the Deployment rollbacks and Lease releases.
        timeout = 300.0 if left is None else min(300.0, max(15.0, left - 360.0))
        self._control.await_restored_runtime_environment_workers(snapshot, timeout=timeout)

    def restore_standing(self) -> None:
        errors: list[Exception] = []
        if self._restore_catalog is not None and self._snapshot is not None:
            try:
                self._control.restore_runtime_environments(
                    self._snapshot, seeded_refs=sorted(self._seeded_refs)
                )
                self._restore_catalog.disarm()
                self._restore_catalog = None
            except Exception as error:  # noqa: BLE001 - still attempt env rollback
                errors.append(error)
        if (
            self._restore_catalog is None
            and self._wait_restored_workers is not None
            and self._snapshot is not None
        ):
            try:
                self._await_restored_workers(self._snapshot)
                self._wait_restored_workers.disarm()
                self._wait_restored_workers = None
            except Exception as error:  # noqa: BLE001 - keep armed for scope retry; still roll back env
                errors.append(error)
        if self._restore_env is not None and self._standing_env is not None:
            try:
                self._control.restore_runtime_upgrade_env(*self._standing_env)
                after = self._control.runtime_upgrade_env()
                self._fixture.verify(
                    after == self._standing_env,
                    "the runtime-upgrade env did not come back to its standing values",
                    standing=self._standing_env,
                    after=after,
                )
                self._restore_env.disarm()
                self._restore_env = None
            except Exception as error:  # noqa: BLE001 - keep leases armed for scope retry
                errors.append(error)
        if (
            self._restore_catalog is None
            and self._wait_restored_workers is None
            and self._restore_env is None
        ):
            for lease in reversed(self._releases):
                try:
                    lease.release()
                except Exception as error:  # noqa: BLE001 - release remaining leases too
                    errors.append(error)
            self._releases = [lease for lease in self._releases if lease.armed]
        if errors:
            raise errors[0]

    # --- preconditions ----------------------------------------------------------

    def require_workers_enforce_target(self, *, timeout: float = 300) -> None:
        """Every worker certifies E1 and enforces it as its default; otherwise the bench can't run this."""

        lagging = poll(
            lambda: worker_enforces(self._control.runtime_policy_nodes(), E1),
            lambda lagging: not lagging,
            timeout=timeout,
            interval=5,
        )
        if lagging:
            # Not the change under test: the bench lacks Firecracker 1.17.0 / Linux
            # 6.1.155, or hasn't applied the policy.
            raise RuntimeError(
                f"workers {lagging} don't enforce {E1} as their default; install and approve "
                "Firecracker 1.17.0 / Linux 6.1.155 on every Kind worker"
            )

    # --- each arm --------------------------------------------------------------

    def published(self, sandbox_id: str) -> PublishedExecution:
        return self._control.published_execution(bare(sandbox_id))

    def expect_published(
        self,
        sandbox_id: str,
        *,
        status: str,
        environment: str,
        unbound_ok: bool = False,
        timeout: float = 120,
    ) -> None:
        """With `unbound_ok`, a publication with no binding passes too: a
        sandbox made from an unbound template (the Kind seed) runs E0 as
        legacy unbound work, and the node publishes no environment for it."""

        accepted = {environment, None} if unbound_ok else {environment}
        observed = poll(
            lambda: self.published(sandbox_id),
            lambda observed: (
                observed.status == status and observed.environment in accepted
            ),
            timeout=timeout,
            interval=2,
        )
        if not (observed.status == status and observed.environment in accepted):
            self._fixture.verify(
                False,
                f"the node did not publish {sandbox_id} {status} under {environment}",
                observed=dataclasses.asdict(observed),
            )

    def watch(self, sandbox_id: str) -> None:
        if self._watch is not None:
            self._watch.stop()
            self._watch = None
        bare_id = bare(sandbox_id)
        self._watched_sandbox = bare_id
        watch = self._control.watch_managed_sandbox_pods()
        self._watch = watch
        self._scope.defer(
            f"stop watching managed sandbox pods for {sandbox_id}", watch.stop
        )
        self._watched_uids = watch.listed_uids()
        self._watched_executions = tuple(self._control.sandbox_executions(bare_id))

    def created_pods(self, *, expect_any: bool) -> list[Mapping[str, Any]]:
        """The latest version of every pod created for the watched sandbox since [`Self::watch`].

        Watches all managed sandbox pods and fences the stream by annotating a
        live managed sandbox pod (such as the scenario's running witness
        sandbox) after reading `sandbox_k8s_executions`. Once the watch reaches
        `fence_rv`, every earlier pod event in the namespace — including pods
        created and deleted before the operation returned — is in
        `watch.versions()`. Raises `InconclusiveSmoke` if no live pod can be
        fenced or if the watch fails or lags the fence.
        """

        watch = self._watch
        if watch is None:
            raise InconclusiveSmoke("no pod watch is running")
        bare_id = self._watched_sandbox
        prior_materialized = {
            row.generation for row in self._watched_executions if row.materialized
        }
        executions = tuple(self._control.sandbox_executions(bare_id))
        fence_rv: int | None = None
        tried_fence: set[str] = set()
        while fence_rv is None:
            candidates = [
                pod
                for entry in self._control.live_sandbox_pods()
                if (pod := entry.partition(":")[0]).startswith("space-sbx-")
                and pod not in tried_fence
            ]
            if not candidates:
                raise InconclusiveSmoke(
                    "no live managed sandbox pod remained to fence the pod watch"
                )
            fence_pod = candidates[0]
            tried_fence.add(fence_pod)
            try:
                fence_rv = self._control.fence_managed_sandbox_pod_watch(fence_pod)
            except RuntimeError as error:
                if "notfound" not in str(error).lower():
                    raise
        poll(
            lambda: watch.latest_resource_version() >= fence_rv or watch.failure() is not None,
            bool,
            timeout=WATCH_DELIVERY_TIMEOUT,
            interval=0.05,
        )
        watch_failure = watch.failure()
        if watch_failure is not None:
            raise InconclusiveSmoke(
                f"the managed sandbox pod watch failed before fence resourceVersion {fence_rv}: "
                f"{watch_failure}"
            )
        observed_rv = watch.latest_resource_version()
        if observed_rv < fence_rv:
            raise InconclusiveSmoke(
                f"the managed sandbox pod watch did not reach fence resourceVersion {fence_rv} "
                f"(observed {observed_rv})"
            )
        created = self._watched_versions(bare_id)
        new_materialized = [
            row for row in executions if row.materialized and row.generation not in prior_materialized
        ]
        self._fixture.verify(
            len(created) >= len(new_materialized)
            and (expect_any or bool(created) or executions == self._watched_executions),
            "an execution or pod of the sandbox changed without the watch delivering every created pod",
            delivered_pods=[
                str(((doc.get("metadata") or {}).get("name")) or "") for doc in created
            ],
            executions_before=[dataclasses.asdict(row) for row in self._watched_executions],
            executions_after=[dataclasses.asdict(row) for row in executions],
        )
        return created

    def _watched_versions(self, bare_id: str) -> list[Mapping[str, Any]]:
        """The latest version of every pod for `bare_id` delivered since the watch started."""

        assert self._watch is not None
        watch_failure = self._watch.failure()
        if watch_failure is not None:
            raise InconclusiveSmoke(
                f"the managed sandbox pod watch ended before its pods could be judged: {watch_failure}"
            )
        latest: dict[str, Mapping[str, Any]] = {}
        for _view, document in self._watch.versions():
            if not isinstance(document, Mapping):
                continue
            metadata = document.get("metadata") or {}
            labels = metadata.get("labels") or {}
            annos = metadata.get("annotations") or {}
            uid = str(metadata.get("uid") or "")
            if (
                uid
                and uid not in self._watched_uids
                and (labels.get(SANDBOX_ID_LABEL) or annos.get(SANDBOX_ID_LABEL)) == bare_id
            ):
                latest[uid] = document
        return list(latest.values())

    def upgrade_stopped_once_policy_converges(
        self, sandbox_id: str, *, timeout: float = POLICY_CONVERGENCE_TIMEOUT
    ) -> tuple[int, Mapping[str, Any]]:
        """[`Self::upgrade_stopped`], asked again while it's refused as stranded.

        Each API replica caches the runtime policy for up to its TTL, so a
        replica that read the previous policy can still refuse the upgrade
        as stranded after the workers already enforce the new one. That
        refusal comes before anything is claimed or placed, so only a 412
        naming the stranded cause is asked again. Every other answer is the
        answer: a node's 412 or a 503 (a rollback, say) may follow a pod the
        operation placed and deleted, and asking again would hide that boot.
        """

        deadline = time.monotonic() + timeout
        while True:
            status, body = self.upgrade_stopped(sandbox_id)
            retry = status == 412 and refused_as_stranded(body)
            if not retry or time.monotonic() >= deadline:
                return status, body
            time.sleep(2)

    def upgrade_stopped(self, sandbox_id: str) -> tuple[int, Mapping[str, Any]]:
        status, body = self._control.upgrade_stopped_runtime(bare(sandbox_id))
        self._triggers += 1
        self._fixture.record(
            f"upgrade_stopped_runtime_{self._triggers}_{sandbox_id}",
            {"status": status, "body": body},
        )
        return status, body

    def lifecycle(self, sandbox_id: str) -> str:
        """The lifecycle the control plane's `sandboxes` row records, read through SQL."""

        return self._control.stopped_residency(bare(sandbox_id)).lifecycle

    def disk_snapshot_ids(self, sandbox_id: str) -> list[str]:
        return self._control.disk_snapshot_ids(bare(sandbox_id))

    def wait_new_disk_snapshot(
        self, sandbox_id: str, before: set[str], *, timeout: float = 180
    ) -> set[str]:
        """Ready disk snapshots with a live storage location for the current local artifact added since `before`."""

        return poll(
            lambda: set(self._control.ready_disk_snapshot_ids(bare(sandbox_id))) - before,
            bool,
            timeout=timeout,
            interval=2,
        )

    def wait_no_live_pod(self, sandbox_id: str, *, timeout: float = 120) -> None:
        pods = poll(
            lambda: self._control.sandbox_pods(bare(sandbox_id)),
            lambda pods: not pods,
            timeout=timeout,
            interval=2,
        )
        if pods:
            self._fixture.verify(
                False,
                f"the upgrade's pod for {sandbox_id} outlived it",
                pods=[pod.pod_name for pod in pods],
            )
