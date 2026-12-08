"""Warm-pool worker readiness gating and SIGTERM lease handover on Kind."""

from __future__ import annotations

import functools
import re
import time
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import asdict
from typing import TYPE_CHECKING

from space_smoke.capabilities import (
    SandboxPodRender, ScenarioWarmPoolRow, WarmPoolCandidate, WarmPoolWorkerReadinessControl,
)
from space_smoke.runtime import (
    Compensation, InconclusiveSmoke, NoWarmPoolPod, ResourceScope, ScenarioTimedOut,
    SmokeConfigurationError, cleanup_seconds_left,
)

if TYPE_CHECKING:
    from space_smoke.fixtures import KindEcw

NODE_SERVICE_READINESS_ENABLED_ENV = "SPACE_NODE_SERVICE_READINESS_ENABLED"
SANDBOX_NODE_SERVICES_READY_AFFINITY_ENV = "SPACE_SANDBOX_NODE_SERVICES_READY_AFFINITY"
WARM_POOL_UNSCHEDULED_WARMING_TIMEOUT_ENV = "SPACE_WARM_POOL_UNSCHEDULED_WARMING_TIMEOUT_SECS"

READINESS_ENV_KEYS: tuple[str, ...] = (
    NODE_SERVICE_READINESS_ENABLED_ENV, SANDBOX_NODE_SERVICES_READY_AFFINITY_ENV,
    WARM_POOL_UNSCHEDULED_WARMING_TIMEOUT_ENV,
)
_BOOLEAN_KEYS = frozenset({NODE_SERVICE_READINESS_ENABLED_ENV, SANDBOX_NODE_SERVICES_READY_AFFINITY_ENV})
_BOOLEAN_VALUES = frozenset({"true", "false"})
_TIMEOUT_VALUE = re.compile(r"[1-9][0-9]{0,4}")
NODE_SERVICES_READY_LABEL = "space.pplx.net/node-services-ready"
# Writer-side fail-open engages at >=10 workers (`MIN_FLEET_FOR_FAIL_OPEN`).
MAX_WORKERS_FOR_LOCAL_CONSUMER_FAIL_OPEN = 9
SCENARIO_CLEANUP_TIMEOUT_SECONDS = 660
CLEANUP_WORKER_RELEASE_BUDGET_SECONDS = 45.0
CLEANUP_POOL_DRAIN_BUDGET_SECONDS = 45.0
CLEANUP_ENV_RESTORE_BUDGET_SECONDS = 75.0
CLEANUP_LEASE_RELEASE_BUDGET_SECONDS = 20.0
# Dedicated template delete (60s) + initial sandbox delete (25s) + ECW key revoke (10s).
CLEANUP_FIXTURE_RESERVE_SECONDS = 95.0
CLEANUP_POST_ENV_RESERVE_SECONDS = CLEANUP_LEASE_RELEASE_BUDGET_SECONDS + CLEANUP_FIXTURE_RESERVE_SECONDS


def validate_readiness_keys(keys: Iterable[str]) -> None:
    unknown = sorted(set(keys) - set(READINESS_ENV_KEYS))
    if unknown:
        raise ValueError(f"refusing non-readiness controller env keys: {unknown}")


def validate_readiness_overrides(overrides: Mapping[str, str]) -> None:
    validate_readiness_keys(overrides)
    for key, value in overrides.items():
        ok = value in _BOOLEAN_VALUES if key in _BOOLEAN_KEYS else bool(_TIMEOUT_VALUE.fullmatch(value))
        if not ok:
            raise ValueError(f"refusing readiness env value {value!r} for {key}")


def smoke_readiness_env(*, unscheduled_warming_timeout_seconds: int) -> dict[str, str]:
    if not 10 <= unscheduled_warming_timeout_seconds <= 600:
        raise ValueError("refusing unscheduled warming timeout outside 10..600 s")
    return {
        NODE_SERVICE_READINESS_ENABLED_ENV: "true",
        SANDBOX_NODE_SERVICES_READY_AFFINITY_ENV: "true",
        WARM_POOL_UNSCHEDULED_WARMING_TIMEOUT_ENV: str(unscheduled_warming_timeout_seconds),
    }


def pod_requires_node_services_not_false(render: SandboxPodRender) -> bool:
    return bool(render.required_node_terms) and all(
        any(
            expr.get("key") == NODE_SERVICES_READY_LABEL and expr.get("operator") == "NotIn"
            and list(expr.get("values") or ()) == ["false"] for expr in term
        ) for term in render.required_node_terms
    )


class WarmPoolWorkerReadinessAssertions:
    """Scenario assertions for worker readiness gating and SIGTERM lease handover."""

    def __init__(self, fixture: KindEcw, control: WarmPoolWorkerReadinessControl, scope: ResourceScope) -> None:
        self._fixture, self._control, self._scope = fixture, control, scope
        self._standing: dict[str, str | None] | None = None
        self._workers: tuple[str, ...] = ()
        self._pool_id: str | None = None
        self._pool_shape: tuple[str, int, int] | None = None
        self._restore_env: Compensation | None = None
        self._release_lease: Compensation | None = None
        self._disable_pool: Compensation | None = None
        self._held_workers: dict[str, Compensation] = {}

    @contextmanager
    def scoped_live_gate(self) -> Iterator[None]:
        try:
            yield
        except BaseException as body_error:
            if isinstance(body_error, Exception) and not isinstance(body_error, ScenarioTimedOut):
                self._unwind_standing(body_error)
            raise
        self._unwind_standing(None)

    def enable_gate(self, *, unscheduled_warming_timeout_seconds: int = 10) -> tuple[str, ...]:
        if self._restore_env is not None:
            raise RuntimeError("the warm-pool worker readiness gate is already enabled")
        placement_settings = dict(self._control.node_group_env())
        self._fixture.record("node_group_env", placement_settings)
        if any((v or "").strip().lower() in {"1", "true", "yes", "on"} for k, v in placement_settings.items() if k.endswith("PLACEMENT")):
            raise InconclusiveSmoke("node-group placement is on: the run's org-specific template gets no warm-pool slot on shared workers")
        all_workers = tuple(sorted(self._control.node_manager_nodes(("worker",))))
        workers = tuple(
            w for w in all_workers
            if not self._control.kube_node_unschedulable(w)
            and self._control.kind_node_labels(w).get("space.pplx.net/ssd-placement-blocked") != "true"
        )
        if len(workers) < 2:
            raise SmokeConfigurationError(f"worker-readiness eviction proof needs >=2 schedulable workers; found {workers}")
        if len(all_workers) > MAX_WORKERS_FOR_LOCAL_CONSUMER_FAIL_OPEN:
            raise SmokeConfigurationError(f"local warm-pool consumer fail-open proof requires <10 sandbox workers; found {len(all_workers)}")
        self._workers = all_workers
        self._fixture.record("sandbox_workers", list(workers))

        release = self._control.acquire_warm_pool_readiness_mutation()
        self._release_lease = self._scope.defer("release controller mutation lease", release, critical=True, timeout_seconds=CLEANUP_LEASE_RELEASE_BUDGET_SECONDS)
        standing = self._control.warm_pool_worker_readiness_env()
        self._standing = standing
        self._fixture.record("warm_pool_readiness_env_before", dict(standing))

        def _restore_env_in_cleanup() -> None:
            step_left = cleanup_seconds_left()
            budget = min(CLEANUP_ENV_RESTORE_BUDGET_SECONDS, max(1.0, step_left - 1.0)) if step_left is not None else CLEANUP_ENV_RESTORE_BUDGET_SECONDS
            self._control.restore_warm_pool_worker_readiness_env(standing, workers=all_workers, rollout_timeout=budget, release_held_workers=False, shared_deadline=True)

        self._restore_env = self._scope.defer(
            "restore standing warm-pool worker readiness env and labels", _restore_env_in_cleanup,
            critical=True, timeout_seconds=CLEANUP_ENV_RESTORE_BUDGET_SECONDS, reserve_after_seconds=CLEANUP_POST_ENV_RESERVE_SECONDS,
        )
        overrides = smoke_readiness_env(unscheduled_warming_timeout_seconds=unscheduled_warming_timeout_seconds)
        self._control.set_warm_pool_worker_readiness_env(overrides, standing=standing)
        live = self._control.warm_pool_worker_readiness_env()
        expected = {**standing, **overrides}
        self._fixture.record("warm_pool_readiness_env_live", dict(live))
        self._fixture.verify(live == expected, "the rolled cluster-controller doesn't carry the scenario's readiness env", expected=expected, live=live)
        return workers

    def wait_for_node_readiness(self, *, ready: Collection[str], not_ready: Collection[str], timeout_seconds: float = 60.0) -> None:
        exp_ready, exp_not_ready = set(ready), set(not_ready)
        tracked = exp_ready | exp_not_ready
        deadline = time.monotonic() + timeout_seconds
        while True:
            labels = self._control.worker_service_readiness_labels()
            obs_ready = {worker for worker in tracked if labels.get(worker) == "true"}
            obs_not_ready = {worker for worker in tracked if labels.get(worker) == "false"}
            if obs_ready == exp_ready and obs_not_ready == exp_not_ready:
                self._fixture.record("node_services_ready_observation", {"ready": sorted(obs_ready), "not_ready": sorted(obs_not_ready)})
                return
            if time.monotonic() >= deadline:
                self._fixture.verify(
                    False, "worker node-services-ready labels didn't converge before timeout",
                    expected_ready=sorted(exp_ready), expected_not_ready=sorted(exp_not_ready),
                    observed_ready=sorted(obs_ready), observed_not_ready=sorted(obs_not_ready),
                )
            time.sleep(1.0)

    def _verify_pod_affinity(self, candidate: WarmPoolCandidate, message: str) -> None:
        render = self._control.sandbox_pod_render(candidate.sandbox_id)
        self._fixture.verify(
            render is not None and pod_requires_node_services_not_false(render), message,
            sandbox_id=candidate.sandbox_id, pod_name=candidate.pod_name,
            required_node_terms=render.required_node_terms if render is not None else (),
        )

    def enable_warm_pool(
        self, template_name: str, *, vcpu: int = 2, memory_mib: int = 1024, ready_timeout_seconds: float = 180.0
    ) -> tuple[str, WarmPoolCandidate]:
        seeded = self._control.upsert_scenario_warm_pool(template_name, vcpu=vcpu, memory_mib=memory_mib, target_ready_slots=1, enabled=False)
        self._pool_id, self._pool_shape = seeded.id, (template_name, vcpu, memory_mib)
        self._disable_pool = self._scope.defer(
            f"disable and drain scenario warm pool ({template_name})",
            lambda: self._disable_and_wait_drained(self._pool_id or seeded.id),
            critical=True, timeout_seconds=CLEANUP_POOL_DRAIN_BUDGET_SECONDS,
            reserve_after_seconds=CLEANUP_ENV_RESTORE_BUDGET_SECONDS + CLEANUP_POST_ENV_RESERVE_SECONDS,
        )
        enabled_row = self._control.upsert_scenario_warm_pool(template_name, vcpu=vcpu, memory_mib=memory_mib, target_ready_slots=1, enabled=True)
        pool_id = self._pool_id = enabled_row.id
        self._fixture.record("scenario_warm_pool_id", pool_id)
        latest: ScenarioWarmPoolRow | None = enabled_row
        deadline = time.monotonic() + ready_timeout_seconds
        candidate: WarmPoolCandidate | None = None
        last_candidate_error: str | None = None
        while True:
            latest = self._control.scenario_warm_pool_row(pool_id)
            if latest is not None and latest.ready_slots >= 1:
                try:
                    candidate = self._control.warm_pool_candidate(pool_id)
                    last_candidate_error = None
                except SmokeConfigurationError as error:
                    candidate, last_candidate_error = None, str(error)
                if candidate is not None and candidate.state == "started":
                    break
            if time.monotonic() >= deadline:
                self._fixture.verify(
                    False, "scenario warm pool didn't produce a started ready slot before timeout",
                    pool_id=pool_id, latest_row=asdict(latest) if latest is not None else None,
                    candidate=asdict(candidate) if candidate is not None else None,
                    last_candidate_error=last_candidate_error,
                )
            time.sleep(1.5)

        assert candidate is not None
        self._verify_pod_affinity(candidate, "warm-pool pod lacks required NotIn ['false'] node-services-ready affinity")
        self._fixture.record("warm_pool_slot_before", asdict(candidate))
        return pool_id, candidate

    def hold_worker_template_manager(self, node_name: str) -> None:
        if node_name not in self._held_workers:
            self._held_workers[node_name] = self._scope.defer(
                f"release template-manager on {node_name}", functools.partial(self._control.release_template_manager, node_name),
                critical=True, timeout_seconds=CLEANUP_WORKER_RELEASE_BUDGET_SECONDS,
                reserve_after_seconds=CLEANUP_POOL_DRAIN_BUDGET_SECONDS + CLEANUP_ENV_RESTORE_BUDGET_SECONDS + CLEANUP_POST_ENV_RESERVE_SECONDS,
            )
        self._control.hold_template_manager(node_name)

    def release_worker_template_manager(self, node_name: str) -> None:
        self._control.release_template_manager(node_name)
        if (comp := self._held_workers.pop(node_name, None)) is not None:
            comp.disarm()

    def wait_for_replacement_slot(
        self, pool_id: str, *, evicted_pod_uid: str, expected_workers: Collection[str], timeout_seconds: float = 180.0
    ) -> WarmPoolCandidate:
        allowed_workers = tuple(sorted(set(expected_workers)))
        if not allowed_workers:
            raise ValueError("expected_workers must name at least one healthy worker")
        deadline = time.monotonic() + timeout_seconds
        candidate: WarmPoolCandidate | None = None
        last_candidate_error: str | None = None
        while True:
            live_uids = self._control.warm_pool_pod_uids(pool_id)
            if evicted_pod_uid not in live_uids and len(live_uids) == 1:
                row = self._control.scenario_warm_pool_row(pool_id)
                if row is not None and row.ready_slots >= 1:
                    try:
                        observed = self._control.warm_pool_candidate(pool_id)
                        last_candidate_error = None
                    except SmokeConfigurationError as error:
                        observed, last_candidate_error = None, str(error)
                    if observed is not None and observed.pod_uid != evicted_pod_uid and observed.state == "started":
                        candidate = observed
                        break
            if time.monotonic() >= deadline:
                self._fixture.verify(
                    False, "warm pool didn't evict the degraded worker's slot and refill a started replacement",
                    pool_id=pool_id, evicted_pod_uid=evicted_pod_uid, live_pod_uids=live_uids,
                    expected_workers=allowed_workers, last_candidate_error=last_candidate_error,
                )
            time.sleep(1.5)

        assert candidate is not None
        self._fixture.verify(
            candidate.node_name in allowed_workers,
            "replacement warm-pool slot didn't schedule onto a healthy worker",
            expected_workers=allowed_workers, actual_worker=candidate.node_name, pod_name=candidate.pod_name,
        )
        self._verify_pod_affinity(candidate, "replacement warm-pool pod lacks NotIn ['false'] node-services-ready affinity")
        self._fixture.record("warm_pool_slot_after", asdict(candidate))
        return candidate

    def expect_slot_preserved_under_fleet_fail_open(self, pool_id: str, slot: WarmPoolCandidate, *, timeout_seconds: float = 60.0) -> None:
        if self._pool_shape is None:
            raise RuntimeError("warm-pool shape wasn't recorded before fleet fail-open check")
        template_name, vcpu, memory_mib = self._pool_shape
        self._control.upsert_scenario_warm_pool(template_name, vcpu=vcpu, memory_mib=memory_mib, target_ready_slots=2, enabled=True)
        try:
            deadline = time.monotonic() + timeout_seconds
            probe_uid, probe_render = "", None
            while True:
                renders = self._control.warm_pool_pod_renders(pool_id)
                row = self._control.scenario_warm_pool_row(pool_id)
                self._fixture.verify(
                    slot.pod_uid in renders and row is not None and row.ready_slots >= 1,
                    "fleet-wide (>50%) node-services-ready=false didn't fail open; warm-pool slot was evicted",
                    slot_pod_uid=slot.pod_uid, live_pod_uids=sorted(renders), row=asdict(row) if row is not None else None,
                )
                extra = sorted((uid, r) for uid, r in renders.items() if uid != slot.pod_uid)
                if extra:
                    probe_uid, probe_render = extra[0]
                    if (
                        NODE_SERVICES_READY_LABEL not in probe_render.node_selector
                        and not any(expr.get("key") == NODE_SERVICES_READY_LABEL for term in probe_render.required_node_terms for expr in term)
                        and self._control.worker_service_readiness_labels().get(slot.node_name) == "false"
                    ):
                        break
                    # Controller's Node reflector hadn't observed the latest false label yet;
                    # prune the pre-threshold refill pod and trigger a fresh pass within deadline.
                    self._control.upsert_scenario_warm_pool(template_name, vcpu=vcpu, memory_mib=memory_mib, target_ready_slots=1, enabled=True)
                    while time.monotonic() < deadline:
                        renders = self._control.warm_pool_pod_renders(pool_id)
                        row = self._control.scenario_warm_pool_row(pool_id)
                        self._fixture.verify(
                            slot.pod_uid in renders and row is not None and row.ready_slots >= 1,
                            "fleet fail-open preserved slot was evicted while pruning pre-reflector refill pod",
                            slot_pod_uid=slot.pod_uid, live_pod_uids=sorted(renders),
                        )
                        if set(renders) == {slot.pod_uid} and row is not None and row.warming_slots == 0:
                            break
                        time.sleep(0.5)
                    self._control.upsert_scenario_warm_pool(template_name, vcpu=vcpu, memory_mib=memory_mib, target_ready_slots=2, enabled=True)
                if time.monotonic() >= deadline:
                    self._fixture.verify(
                        False, "warm-pool reconciler didn't emit an affinity-free probe slot under >50% fleet NotReady",
                        pool_id=pool_id, slot_pod_uid=slot.pod_uid, live_pod_uids=sorted(renders),
                        last_probe_selector=probe_render.node_selector if probe_render is not None else None,
                        last_probe_terms=probe_render.required_node_terms if probe_render is not None else None,
                        row=asdict(row) if row is not None else None,
                    )
                time.sleep(1.0)
            assert probe_render is not None
            self._fixture.record("fleet_fail_open_probe_pod", {"pod_uid": probe_uid, "pod_name": probe_render.pod_name})
        except ScenarioTimedOut:
            raise
        except Exception:
            try:
                self._control.upsert_scenario_warm_pool(template_name, vcpu=vcpu, memory_mib=memory_mib, target_ready_slots=1, enabled=True)
            except ScenarioTimedOut:
                raise
            except Exception:  # noqa: BLE001 - preserve the primary fail-open failure
                pass
            raise

        self._control.upsert_scenario_warm_pool(template_name, vcpu=vcpu, memory_mib=memory_mib, target_ready_slots=1, enabled=True)
        prune_deadline = time.monotonic() + timeout_seconds
        while True:
            renders = self._control.warm_pool_pod_renders(pool_id)
            row = self._control.scenario_warm_pool_row(pool_id)
            self._fixture.verify(
                slot.pod_uid in renders and row is not None and row.ready_slots >= 1,
                "scaling warm pool back to 1 evicted the preserved ready slot instead of the probe slot",
                slot_pod_uid=slot.pod_uid, live_pod_uids=sorted(renders), row=asdict(row) if row is not None else None,
            )
            if set(renders) == {slot.pod_uid} and row is not None and row.warming_slots == 0:
                return
            if time.monotonic() >= prune_deadline:
                self._fixture.verify(
                    False, "warm pool didn't prune the temporary fail-open probe slot after scaling back to 1",
                    slot_pod_uid=slot.pod_uid, live_pod_uids=sorted(renders), row=asdict(row) if row is not None else None,
                )
            time.sleep(1.0)

    def expect_claimed_slot(self, claimed_sandbox_id: str, expected_slot: WarmPoolCandidate) -> WarmPoolCandidate:
        adopted: WarmPoolCandidate | None
        try:
            candidate = self._control.warm_pool_claim_pod(claimed_sandbox_id)
            self._fixture.record("warm_pool_claimed_pod", asdict(candidate))
            adopted = candidate
        except NoWarmPoolPod as error:
            adopted = None
            self._fixture.record("warm_pool_claim_error", str(error))
        matched = (
            adopted is not None and adopted.sandbox_id == claimed_sandbox_id and adopted.pod_uid == expected_slot.pod_uid
            and adopted.slot_id == expected_slot.slot_id and adopted.node_name == expected_slot.node_name
            and adopted.config_id == expected_slot.config_id and adopted.state == "started"
        )
        self._fixture.verify(
            matched, "ECW create didn't adopt the healthy worker's ready warm-pool slot",
            claimed_sandbox_id=claimed_sandbox_id, expected_slot=asdict(expected_slot),
            adopted=None if adopted is None else asdict(adopted),
        )
        assert adopted is not None
        return adopted

    def expect_sigterm_resigns_lease_promptly(self, *, max_handover_seconds: float = 25.0) -> None:
        renewed_lower_bound = time.monotonic()
        lease_initial = self._control.controller_lease()
        has_valid_lease = (
            lease_initial is not None and bool(lease_initial.holder) and lease_initial.renew_time > 0
            and lease_initial.duration_seconds >= max(45, int(max_handover_seconds) + 15)
        )
        self._fixture.verify(
            has_valid_lease, "cluster-controller Lease must have an active holder, renewTime, and >=45s TTL before SIGTERM",
            lease_initial=asdict(lease_initial) if lease_initial is not None else None,
        )
        assert lease_initial is not None
        holder_before = lease_initial.holder

        # Wait for an active Lease renewal right before SIGTERM so an already-expiring Lease can't pass.
        renew_deadline, lease_before = time.monotonic() + max(25.0, lease_initial.duration_seconds / 2.0), lease_initial
        while True:
            poll_started, observed = time.monotonic(), self._control.controller_lease()
            if observed is not None and observed.holder == holder_before:
                if observed.renew_time > lease_initial.renew_time:
                    lease_before = observed
                    break
                renewed_lower_bound = poll_started
            if time.monotonic() >= renew_deadline:
                self._fixture.verify(
                    False, "cluster-controller leader didn't renew its Lease before SIGTERM handover test",
                    holder_before=holder_before, lease_initial=asdict(lease_initial),
                    lease_observed=asdict(observed) if observed is not None else None,
                )
            time.sleep(0.5)

        pods_before = [p for p in self._control.controller_pods() if p.ready and not p.deleting]
        leader_pod = next((pod for pod in pods_before if pod.name == holder_before), None)
        standby_pods = [pod.name for pod in pods_before if pod.name != holder_before]
        self._fixture.verify(
            leader_pod is not None and len(standby_pods) >= 1,
            "SIGTERM handover check needs a ready leader pod and at least one ready standby replica",
            holder_before=holder_before, ready_pods=[pod.name for pod in pods_before],
        )
        assert leader_pod is not None
        lease_pre_delete = self._control.controller_lease()
        self._fixture.verify(
            lease_pre_delete is not None and lease_pre_delete.holder == holder_before,
            "cluster-controller Lease holder changed before SIGTERM was sent", holder_before=holder_before,
            lease_pre_delete=asdict(lease_pre_delete) if lease_pre_delete is not None else None,
        )

        # `delete pod --wait=false` also lets ReplicaSet start a replacement pod whose immediate `campaign()` races standbys.
        started_at = self._control.terminate_controller_pod(leader_pod.name)
        deadline, lease_after, handover_at = started_at + max_handover_seconds, None, started_at
        while True:
            lease_after = self._control.controller_lease()
            if lease_after is not None and bool(lease_after.holder) and lease_after.holder != holder_before:
                handover_at = time.monotonic()
                break
            if time.monotonic() >= deadline:
                self._fixture.verify(
                    False, "peer controller didn't acquire the Lease within the graceful SIGTERM budget",
                    holder_before=holder_before, standby_pods=standby_pods,
                    lease_after=asdict(lease_after) if lease_after is not None else None,
                    elapsed_seconds=round(time.monotonic() - started_at, 2), lease_duration_seconds=lease_before.duration_seconds,
                )
            time.sleep(0.5)

        assert lease_after is not None
        live_peer_pods = [p.name for p in self._control.controller_pods() if not p.deleting and p.name != holder_before]
        elapsed, elapsed_since_renewal = handover_at - started_at, handover_at - renewed_lower_bound
        self._fixture.record("sigterm_lease_handover", {
            "holder_before": holder_before, "holder_after": lease_after.holder,
            "standby_pods": standby_pods, "holder_was_preexisting_standby": lease_after.holder in standby_pods,
            "renew_time_before": lease_before.renew_time, "elapsed_seconds": round(elapsed, 2),
            "elapsed_since_renewal_seconds": round(elapsed_since_renewal, 2),
            "lease_duration_seconds": lease_before.duration_seconds,
        })
        # Finishing `< duration_seconds - 10` after the verified `renew_time` advance proves LeaseStore::release.
        self._fixture.verify(
            lease_after.holder in live_peer_pods
            and elapsed < max_handover_seconds and elapsed_since_renewal < (lease_before.duration_seconds - 10.0),
            "controller Lease handover missed an active peer replica or took too long to prove SIGTERM resignation",
            holder_before=holder_before, holder_after=lease_after.holder, standby_pods=standby_pods,
            live_peer_pods=live_peer_pods, elapsed_seconds=round(elapsed, 2),
            elapsed_since_renewal_seconds=round(elapsed_since_renewal, 2), lease_duration_seconds=lease_before.duration_seconds,
        )
        self._control.await_controller_rollout(timeout=180)
        ready_deadline = time.monotonic() + 60.0
        ready_after: list[str] = []
        while True:
            ready_after = [p.name for p in self._control.controller_pods() if p.ready and not p.deleting]
            if len(ready_after) >= len(pods_before) and leader_pod.name not in ready_after:
                break
            if time.monotonic() >= ready_deadline:
                self._fixture.verify(
                    False, "replacement cluster-controller replica didn't become Ready after SIGTERM handover",
                    terminated_pod=leader_pod.name, expected_ready_count=len(pods_before), ready_pods=ready_after,
                )
            time.sleep(1.0)

    def disable_pool(self, pool_id: str) -> None:
        self._disable_and_wait_drained(pool_id)
        if self._disable_pool is not None:
            self._disable_pool.disarm()
            self._disable_pool = None
        self._pool_id, self._pool_shape = None, None

    def _disable_and_wait_drained(self, pool_id: str, *, timeout_seconds: float = 90.0) -> None:
        step_left = cleanup_seconds_left()
        budget = min(timeout_seconds, max(1.0, step_left - 1.0)) if step_left is not None else timeout_seconds
        self._control.drain_scenario_warm_pool(pool_id, timeout_seconds=budget)

    def _restore_env_and_verify(self) -> None:
        if self._standing is None:
            raise RuntimeError("warm-pool readiness restore lacks captured standing env")
        self._control.restore_warm_pool_worker_readiness_env(self._standing, workers=self._workers)
        after = self._control.warm_pool_worker_readiness_env()
        self._fixture.verify(
            after == self._standing, "controller warm-pool readiness env didn't return to standing values",
            standing=self._standing, after=after,
        )
        if self._restore_env is not None:
            self._restore_env.disarm()
            self._restore_env = None

    def _unwind_standing(self, primary_error: Exception | None) -> None:
        first_error: Exception | None = None

        def _run_step(label: str, step: Callable[[], None]) -> bool:
            nonlocal first_error
            try:
                step()
                return True
            except ScenarioTimedOut:
                if primary_error is None:
                    raise
                return False
            except Exception as error:  # noqa: BLE001 - run remaining unwind steps
                self._fixture.record(label, repr(error)[:1_000])
                if primary_error is not None:
                    primary_error.add_note(
                        f"restoring warm-pool readiness ({label}) failed: {error!r}; remaining scope compensations stay armed"
                    )
                elif first_error is None:
                    first_error = error
                return True

        keep_going = True
        for node_name in list(self._held_workers):
            if not keep_going:
                break
            keep_going = _run_step(f"warm_pool_readiness_release_worker_failure_{node_name}", functools.partial(self.release_worker_template_manager, node_name))
        if keep_going and self._disable_pool is not None and self._pool_id is not None:
            pool_id = self._pool_id
            keep_going = _run_step("warm_pool_readiness_disable_pool_failure", lambda: self.disable_pool(pool_id))
        if keep_going and self._restore_env is not None:
            keep_going = _run_step("warm_pool_readiness_restore_env_failure", self._restore_env_and_verify)
        all_clean = keep_going and not self._held_workers and self._disable_pool is None and self._restore_env is None
        if all_clean and self._release_lease is not None and _run_step("warm_pool_readiness_release_lease_failure", self._release_lease.release) and first_error is None:
            self._release_lease = None
        if primary_error is None and first_error is not None:
            raise first_error

    def restore_standing(self) -> None:
        self._unwind_standing(None)
