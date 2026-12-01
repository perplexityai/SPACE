"""Unscheduled-pod backlog circuit breaker proven end to end on a real cluster.

`slot_check_enabled` subtracts only pods that already carry `spec.nodeName`, and
`wait_ready` short-circuits only after `kube-scheduler` writes
`PodScheduled=False, reason=Unschedulable`. When `kube-scheduler` falls behind
and hasn't evaluated newly created pods yet, `slot_check_enabled` continues
reporting free worker slots while each admitted cold create leaves another pod
`Pending` (`spec.nodeName` unset) and polls `kube-apiserver` until its create
budget expires.

With `SPACE_CLUSTER_ACTIVATION_ADMISSION_MAX_UNSCHEDULED_PODS=1`:
1. While `kube-scheduler` is paused, the first cold create passes admission
   (`0 < 1`) and materializes one unscheduled pod in `sandboxes`.
2. Concurrent follow-up cold creates are refused before creating additional pods
   with `503 Service Unavailable`, `Server capacity limit: too many sandbox pods
   are waiting to be scheduled.`, and an RFC 9110 integer `Retry-After` in
   `1..=5`.
3. Commands on an already-running sandbox keep succeeding while cold creates are
   shed.
4. Resuming `kube-scheduler` binds the waiting pod, finishes the first create,
   clears the unscheduled count in the API pod reflector, and admits fresh cold
   creates again.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import secrets
import threading
import time
from typing import TYPE_CHECKING

from space_smoke.adapters import AdminReapIncomplete
from space_smoke.capabilities import (
    EcwSandboxDeleteRetryable,
    LimiterProbeOutcome,
    RateLimitProbe,
    UnscheduledPodBacklogControl,
)
from space_smoke.rate_limiters import create_uncertain, has_retry_after_seconds
from space_smoke.runtime import (
    Compensation,
    ResourceScope,
    ScenarioTimedOut,
    SmokeConfigurationError,
    cleanup_seconds_left,
)

if TYPE_CHECKING:
    from space_smoke.fixtures import KindEcw

SCENARIO_ID = "local.unscheduled_pod_backlog_sheds_cold_creates"
UNSCHEDULED_BACKLOG_MESSAGE = (
    "Server capacity limit: too many sandbox pods are waiting to be scheduled."
)
ADMISSION_ENV_KEYS: tuple[str, ...] = (
    "SPACE_CLUSTER_ACTIVATION_ADMISSION_ENABLED",
    "SPACE_CLUSTER_ACTIVATION_ADMISSION_SLOT_CHECK_ENABLED",
    "SPACE_CLUSTER_ACTIVATION_ADMISSION_MAX_UNSCHEDULED_PODS",
    "SPACE_CLUSTER_ACTIVATION_ADMISSION_UNSCHEDULED_POD_MAX_STALE_SECS",
)
# Shared across all `ResourceScope.close()` compensations on failure teardown:
# 1. `_resume_scheduler` resumes `kube-scheduler`.
# 2. `_join_first` waits up to `CLEANUP_JOIN_BUDGET_SECONDS` while readiness
#    port-forwards are still open.
# 3. `_close_forwards` closes any remaining readiness port-forwards.
# 4. `_sweep_admitted` spends at most `CLEANUP_SWEEP_BUDGET_SECONDS` retiring
#    admitted sandboxes while leaving `CLEANUP_MIN_RESTORE_BUDGET_SECONDS` for
#    the `space-api` rollout restore.
# 5. `_restore_env` caps `wait_public_api_rollout(timeout=T)` (`2 * T + 75s`
#    worst-case across `rollout status`, pod drain, `set env`, and Lease renew)
#    plus `wait_public_api_ready` inside `pre_lease_deadline`, preserving a full
#    `CLEANUP_LEASE_RESERVE_SECONDS` tail for `_drain_late_reaps`,
#    `_release_lease`, and fixture kill.
SCENARIO_CLEANUP_TIMEOUT_SECONDS = 660
CLEANUP_LEASE_RESERVE_SECONDS = 90.0
CLEANUP_POST_REAP_RESERVE_SECONDS = 35.0
CLEANUP_JOIN_BUDGET_SECONDS = 30.0
CLEANUP_SWEEP_BUDGET_SECONDS = 60.0
CLEANUP_MIN_RESTORE_BUDGET_SECONDS = 240.0
CLEANUP_RESTORE_OVERHEAD_SECONDS = 75.0
CLEANUP_RESTORE_READY_BUDGET_SECONDS = 45.0
_PROBE_CLEANUP_ATTEMPTS = 10
_PROBE_CLEANUP_RETRY_SECONDS = 1.0


@dataclass
class _WorkerSlot:
    thread: threading.Thread | None = None
    aborted: bool = False
    dispatched: bool = False
    settled: bool = False


@dataclass
class _InflightReadinessProbe:
    thread: threading.Thread
    done: threading.Event
    outcome_box: list[LimiterProbeOutcome | None]
    close_forward: Callable[[], None]
    metadata: dict[str, str]
    sandbox_id: str | None


class UnscheduledPodBacklogAssertions:
    """Drive the unscheduled-pod backlog circuit breaker on Kind and judge its outcomes."""

    def __init__(
        self,
        fixture: KindEcw,
        control: UnscheduledPodBacklogControl,
        probe: RateLimitProbe,
        scope: ResourceScope,
    ) -> None:
        self._fixture = fixture
        self._control = control
        self._probe = probe
        self._scope = scope
        self._standing: dict[str, str | None] | None = None
        self._control_planes: list[str] = []
        self._release_lease: Compensation | None = None
        self._drain_late_reaps: Compensation | None = None
        self._restore_env: Compensation | None = None
        self._sweep_admitted: Compensation | None = None
        self._close_forwards: Compensation | None = None
        self._join_first: Compensation | None = None
        self._resume_scheduler: Compensation | None = None
        self._cleanup_pre_lease_deadline: float | None = None
        self._in_explicit_restore = False
        self._state_lock = threading.Lock()
        self._state_cond = threading.Condition(self._state_lock)
        self._first_thread: threading.Thread | None = None
        self._first_done: threading.Event | None = None
        self._first_outcome: LimiterProbeOutcome | None = None
        self._first_sandbox_id: str | None = None
        self._expected_pending_sandbox_ids: set[str] = set()
        self._open_forwards: list[Callable[[], None]] = []
        self._inflight_probes: list[_InflightReadinessProbe] = []
        self._probe_admitted: list[str] = []
        self._admitted: list[str] = []
        self._deleted_sandboxes: set[str] = set()
        self._inflight_slots: list[_WorkerSlot] = []
        self._ambiguous_seq: int = 0
        self._post_rollout_reconciled_seq: int = 0
        self._env_restored = False
        self._metadata_recorded = False
        self._metadata = {
            "space_smoke_scenario": SCENARIO_ID,
            "space_smoke_role": "unscheduled-backlog-probe",
            "space_smoke_run": secrets.token_hex(8),
        }

    def _ensure_cleanup_pre_lease_deadline(self) -> float:
        left = cleanup_seconds_left()
        if left is not None:
            return time.monotonic() + left - CLEANUP_LEASE_RESERVE_SECONDS
        if self._cleanup_pre_lease_deadline is None:
            self._cleanup_pre_lease_deadline = (
                time.monotonic()
                + float(SCENARIO_CLEANUP_TIMEOUT_SECONDS)
                - CLEANUP_LEASE_RESERVE_SECONDS
            )
        return self._cleanup_pre_lease_deadline

    def _track_admitted_sandbox_locked(self, sandbox_id: str, *, probe_admitted: bool = False) -> None:
        sandbox_id = sandbox_id.removeprefix("sbx_")
        if sandbox_id and sandbox_id not in self._deleted_sandboxes and sandbox_id not in self._admitted:
            self._admitted.append(sandbox_id)
        if probe_admitted and sandbox_id and sandbox_id not in self._probe_admitted:
            self._probe_admitted.append(sandbox_id)

    def _track_admitted_sandbox(self, sandbox_id: str, *, probe_admitted: bool = False) -> None:
        with self._state_lock:
            self._track_admitted_sandbox_locked(sandbox_id, probe_admitted=probe_admitted)

    def _undeleted_admitted_locked(self) -> list[str]:
        return [sid for sid in dict.fromkeys(self._admitted) if sid not in self._deleted_sandboxes]

    def _prune_unstarted_slots_locked(self) -> None:
        kept: list[_WorkerSlot] = []
        for slot in self._inflight_slots:
            if not slot.dispatched and (slot.thread is None or slot.thread.ident is None):
                slot.aborted = slot.settled = True
            else:
                kept.append(slot)
        self._inflight_slots = kept

    def _claim_create_dispatch(self, slot: _WorkerSlot) -> bool:
        with self._state_lock:
            if slot.aborted:
                return False
            slot.dispatched = True
            return True

    def _abort_create_if_undispatched(self, slot: _WorkerSlot) -> bool:
        with self._state_lock:
            if slot.dispatched or slot.settled:
                return False
            slot.aborted = slot.settled = True
            if slot in self._inflight_slots:
                self._inflight_slots.remove(slot)
            self._state_cond.notify_all()
            return True

    def _finish_create(
        self, slot: _WorkerSlot, outcome: LimiterProbeOutcome | None, *, probe_admitted: bool = False
    ) -> None:
        uncertain = outcome is None or create_uncertain(outcome)
        sandbox_id = outcome.sandbox_id if outcome is not None and not uncertain else None
        with self._state_lock:
            if slot.settled or not slot.dispatched:
                slot.aborted = slot.settled = True
                if slot in self._inflight_slots:
                    self._inflight_slots.remove(slot)
                self._state_cond.notify_all()
                return
            slot.settled = True
            if uncertain:
                self._ambiguous_seq += 1
            elif sandbox_id:
                self._track_admitted_sandbox_locked(sandbox_id, probe_admitted=probe_admitted)
            if slot in self._inflight_slots:
                self._inflight_slots.remove(slot)
            self._state_cond.notify_all()

    def _start_create_worker(
        self,
        *,
        name: str,
        request_call: Callable[[], LimiterProbeOutcome],
        done: threading.Event,
        probe_admitted: bool = False,
        on_outcome: Callable[[LimiterProbeOutcome], None] | None = None,
        on_register: Callable[[threading.Thread], None] | None = None,
        on_abort: Callable[[], None] | None = None,
    ) -> threading.Thread:
        slot = _WorkerSlot()

        def worker() -> None:
            outcome: LimiterProbeOutcome | None = None
            if not self._claim_create_dispatch(slot):
                done.set()
                return
            try:
                outcome = request_call()
                if on_outcome is not None:
                    on_outcome(outcome)
            finally:
                self._finish_create(slot, outcome, probe_admitted=probe_admitted)
                done.set()

        thread = threading.Thread(target=worker, name=name, daemon=True)
        slot.thread = thread
        try:
            with self._state_lock:
                self._inflight_slots.append(slot)
            if on_register is not None:
                on_register(thread)
            thread.start()
            return thread
        except BaseException:
            if self._abort_create_if_undispatched(slot):
                done.set()
                if on_abort is not None:
                    on_abort()
            raise

    def _send_tracked_create(
        self,
        body: Mapping[str, object],
        *,
        client_id: str,
        timeout: float,
        api_url: str | None = None,
        probe_admitted: bool = False,
    ) -> LimiterProbeOutcome:
        slot = _WorkerSlot(thread=threading.current_thread())
        outcome: LimiterProbeOutcome | None = None
        try:
            with self._state_lock:
                slot.dispatched = True
                self._inflight_slots.append(slot)
            outcome = self._probe.race_ecw_request(
                "POST",
                "/sandboxes",
                body,
                client_id=client_id,
                timeout=timeout,
                api_url=api_url,
            )
            return outcome
        finally:
            self._finish_create(slot, outcome, probe_admitted=probe_admitted)

    def _lookup_probe_sandbox_id(
        self,
        probe_metadata: Mapping[str, str],
        *,
        probe_admitted: bool = False,
    ) -> str | None:
        pages = self._probe.list_pages(probe_metadata, limit=10, max_pages=1)
        matched_ids: list[str] = []
        for page in pages.pages:
            for item in page:
                if item.sandbox_id and item.sandbox_id not in matched_ids:
                    matched_ids.append(item.sandbox_id)
        self._fixture.verify(
            not pages.has_more and len(matched_ids) <= 1,
            "a single cold-create probe metadata matched multiple sandboxes",
            probe_metadata=dict(probe_metadata),
            matched_sandbox_ids=matched_ids,
        )
        if not matched_ids:
            return None
        sandbox_id = matched_ids[0]
        self._track_admitted_sandbox(sandbox_id, probe_admitted=probe_admitted)
        return sandbox_id

    def _close_open_forwards(self) -> None:
        forwards = list(self._open_forwards)
        self._open_forwards.clear()
        failures: list[Exception] = []
        for close_forward in forwards:
            try:
                close_forward()
            except Exception as error:
                failures.append(error)
        if failures:
            raise failures[0]

    def _close_one_forward(self, close_forward: Callable[[], None]) -> None:
        if close_forward in self._open_forwards:
            self._open_forwards.remove(close_forward)
        close_forward()

    def enable_circuit_breaker(
        self,
        *,
        max_unscheduled_pods: int = 1,
        rollout_timeout: float = 240,
    ) -> None:
        """Enable both `slot_check_enabled` and `max_unscheduled_pods` on `space-api`."""

        if max_unscheduled_pods < 1 or max_unscheduled_pods > 4:
            raise ValueError("refusing max_unscheduled_pods outside 1..4 on Kind")
        control_planes = self._control.control_plane_nodes()
        self._fixture.verify(
            len(control_planes) >= 1,
            "Kind stack has no control-plane nodes hosting kube-scheduler",
            control_planes=control_planes,
        )
        self._control_planes = control_planes
        release = self._control.acquire_public_api_mutation()
        self._release_lease = self._scope.defer(
            "release the public API mutation lease", release, critical=True
        )
        self._drain_late_reaps = self._scope.defer(
            "await late sandbox reaps", self._await_late_reaps, critical=True
        )
        self._control.record_orphaned_run_metadata(self._metadata)
        self._metadata_recorded = True
        # Checked after acquiring the Lease so any orphaned paused
        # `kube-scheduler` repaired during Lease acquisition can bind leftover
        # pods before this scenario starts.
        self._wait_no_unscheduled_pods(timeout=30)
        standing = self._control.public_api_env(ADMISSION_ENV_KEYS)
        self._standing = dict(standing)
        self._fixture.record("standing_admission_env", dict(standing))

        def restore_teardown() -> None:
            assert self._standing is not None
            if self._in_explicit_restore:
                self._control.restore_public_api_env(
                    self._standing, rollout_timeout=rollout_timeout
                )
                self._control.wait_public_api_ready(
                    timeout=min(rollout_timeout, CLEANUP_RESTORE_READY_BUDGET_SECONDS)
                )
            else:
                pre_lease_deadline = self._ensure_cleanup_pre_lease_deadline()
                remaining = pre_lease_deadline - time.monotonic()
                # `restore_public_api_env(rollout_timeout=T)` runs `set env` +
                # `rollout status` (`T + 30s`) + pod drain (`T`) + Lease renews
                # (`~75s` overhead). Fail fast if the Lease reserve would be
                # breached so `_release_lease` still runs and hands the recorded
                # `LIMITER_ENV_ANNOTATION` cleanly to the next Lease holder.
                if remaining <= CLEANUP_RESTORE_OVERHEAD_SECONDS + 15.0:
                    raise RuntimeError(
                        f"insufficient cleanup budget ({remaining:.1f}s) to restore "
                        "space-api env without breaching the Lease release reserve"
                    )
                ready_reserve = min(
                    CLEANUP_RESTORE_READY_BUDGET_SECONDS, max(5.0, remaining * 0.15)
                )
                bounded_rollout = max(
                    5.0,
                    min(
                        rollout_timeout,
                        (remaining - ready_reserve - CLEANUP_RESTORE_OVERHEAD_SECONDS) / 2.0,
                    ),
                )
                self._control.restore_public_api_env(
                    self._standing, rollout_timeout=bounded_rollout
                )
                ready_timeout = max(
                    1.0,
                    min(
                        CLEANUP_RESTORE_READY_BUDGET_SECONDS,
                        pre_lease_deadline - time.monotonic(),
                    ),
                )
                self._control.wait_public_api_ready(timeout=ready_timeout)
            self._env_restored = True
            self._fixture.record("restored_env_by_teardown", dict(self._standing))

        self._restore_env = self._scope.defer(
            "restore the public API admission env", restore_teardown, critical=True
        )

        def sweep_teardown() -> None:
            if self._in_explicit_restore:
                self.sweep_admitted()
                return
            pre_lease_deadline = self._ensure_cleanup_pre_lease_deadline()
            sweep_deadline = min(
                time.monotonic() + CLEANUP_SWEEP_BUDGET_SECONDS,
                pre_lease_deadline - CLEANUP_MIN_RESTORE_BUDGET_SECONDS,
            )
            self.sweep_admitted(deadline=max(time.monotonic() + 5.0, sweep_deadline))

        # Registered after `_restore_env` so LIFO failure teardown sweeps
        # run-owned sandboxes before rolling `space-api` pods and while still
        # holding the public API mutation Lease.
        self._sweep_admitted = self._scope.defer(
            "kill every sandbox this run admitted", sweep_teardown, critical=True
        )
        # Registered before `_join_first` and `_resume_scheduler` so LIFO
        # failure teardown keeps readiness port-forwards open while
        # `_resume_scheduler` and `_join_first` settle in-flight probes, then
        # closes any still-open forward before `_sweep_admitted`.
        self._close_forwards = self._scope.defer(
            "close readiness port-forwards", self._close_open_forwards
        )
        overrides = {
            "SPACE_CLUSTER_ACTIVATION_ADMISSION_ENABLED": "true",
            "SPACE_CLUSTER_ACTIVATION_ADMISSION_SLOT_CHECK_ENABLED": "true",
            "SPACE_CLUSTER_ACTIVATION_ADMISSION_MAX_UNSCHEDULED_PODS": str(
                max_unscheduled_pods
            ),
        }
        self._control.set_public_api_env(overrides)
        self._control.wait_public_api_ready(timeout=rollout_timeout)
        applied = self._control.public_api_env(tuple(overrides))
        self._fixture.verify(
            applied == overrides,
            "space-api does not carry the admission env just written",
            applied=applied,
            wanted=overrides,
        )
        self._fixture.record("configured_admission_env", overrides)

    def pause_scheduler_and_admit_first_pending_pod(
        self,
        *,
        template: str,
        pending_timeout: float = 30,
    ) -> str:
        """Pause `kube-scheduler`, dispatch one cold create, and wait until its pod sits `Pending`."""

        if not self._control_planes:
            raise RuntimeError("enable_circuit_breaker() must run first")

        # Wait for any pod created during the `space-api` rollout (such as a
        # warm-pool refill pod) to bind before pausing `kube-scheduler`.
        self._wait_no_unscheduled_pods(timeout=30)

        first_metadata = {**self._metadata, "space_smoke_probe": "first"}

        def join_teardown() -> None:
            pre_lease_deadline = self._ensure_cleanup_pre_lease_deadline()
            budget = min(CLEANUP_JOIN_BUDGET_SECONDS, max(0.0, pre_lease_deadline - time.monotonic()))
            self._collect_inflight_creates(join_timeout=budget)

        # Registered before `resume_scheduler` so LIFO teardown resumes
        # `kube-scheduler` first, letting the in-flight create bind and finish
        # quickly before `join_first`, `close_forwards`, and `sweep_admitted`.
        # Arm `resume_scheduler` before sending `SIGSTOP` so a partial failure
        # or transport timeout inside `pause_kube_scheduler` still resumes the
        # scheduler before the API rollout restore runs.
        self._join_first = self._scope.defer("join in-flight cold creates", join_teardown, critical=True)
        self._resume_scheduler = self._scope.defer(
            "resume kube-scheduler on control-plane nodes",
            lambda: self._control.resume_kube_scheduler(self._control_planes),
            critical=True,
        )
        self._control.pause_kube_scheduler(self._control_planes)
        self._fixture.record("paused_scheduler_nodes", list(self._control_planes))

        first_done = threading.Event()

        def register_first(thread: threading.Thread) -> None:
            self._first_thread, self._first_done = thread, first_done

        def abort_first() -> None:
            self._first_thread = self._first_done = None

        self._start_create_worker(
            name="first-cold-create",
            request_call=lambda: self._probe.race_ecw_request(
                "POST",
                "/sandboxes",
                {"templateID": template, "timeout": 120, "metadata": first_metadata},
                client_id="space-smoke-first",
                timeout=120,
            ),
            done=first_done,
            on_outcome=lambda outcome: setattr(self, "_first_outcome", outcome),
            on_register=register_first,
            on_abort=abort_first,
        )

        deadline = time.monotonic() + pending_timeout
        first_pod_name = ""
        while True:
            pending = self._control.unscheduled_sandbox_pods()
            if pending and self._first_sandbox_id is None:
                self._first_sandbox_id = self._lookup_probe_sandbox_id(first_metadata)
            if self._first_sandbox_id is not None:
                unexpected = {
                    pod_name: sandbox_id
                    for pod_name, sandbox_id in pending.items()
                    if sandbox_id != self._first_sandbox_id
                }
                self._fixture.verify(
                    not unexpected,
                    "unexplained unscheduled pod appeared while waiting for the first cold create",
                    unexpected_pending_pods=unexpected,
                    first_sandbox_id=self._first_sandbox_id,
                    pending_pods=pending,
                )
                matching = [
                    pod_name
                    for pod_name, sandbox_id in pending.items()
                    if sandbox_id == self._first_sandbox_id
                ]
                if len(matching) == 1:
                    first_pod_name = matching[0]
                    self._expected_pending_sandbox_ids.add(self._first_sandbox_id)
                    break
            self._fixture.verify(
                time.monotonic() < deadline and not first_done.is_set(),
                "the first cold create did not materialize an unscheduled Pending pod while kube-scheduler was paused",
                pending_pods=pending,
                first_sandbox_id=self._first_sandbox_id,
                first_thread_alive=not first_done.is_set(),
                first_outcome=None
                if self._first_outcome is None
                else {
                    "status": self._first_outcome.status,
                    "message": self._first_outcome.message[:200],
                },
            )
            self._fixture.wait(0.25)

        self._wait_circuit_breaker_tripped(template=template)
        self._fixture.record(
            "first_pending_pod",
            {"pod_name": first_pod_name, "sandbox_id": self._first_sandbox_id},
        )
        return first_pod_name

    def _collect_inflight_creates(self, *, join_timeout: float) -> None:
        deadline = time.monotonic() + join_timeout
        thread = self._first_thread
        first_done = self._first_done
        if thread is not None and first_done is not None:
            self._first_thread = None
            self._first_done = None
            first_done.wait(timeout=max(0.0, deadline - time.monotonic()))
            if first_done.is_set() and thread.is_alive():
                thread.join(timeout=1.0)

        while self._inflight_probes:
            entry = self._inflight_probes.pop(0)
            entry.done.wait(timeout=max(0.0, deadline - time.monotonic()))
            if entry.done.is_set() and entry.thread.is_alive():
                entry.thread.join(timeout=1.0)
            self._close_one_forward(entry.close_forward)

    def _reap_finished_readiness_probes(self) -> None:
        still_alive: list[_InflightReadinessProbe] = []
        for entry in self._inflight_probes:
            if not entry.done.is_set():
                still_alive.append(entry)
                continue
            if entry.thread.is_alive():
                entry.thread.join(timeout=1.0)
            self._close_one_forward(entry.close_forward)
            if entry.sandbox_id is not None:
                pending = self._control.unscheduled_sandbox_pods()
                if entry.sandbox_id not in pending.values():
                    self._expected_pending_sandbox_ids.discard(entry.sandbox_id)
        self._inflight_probes = still_alive

    def _verify_pending_matches_expected(self, pending: Mapping[str, str], *, context: str) -> None:
        unexpected = {
            pod_name: sandbox_id
            for pod_name, sandbox_id in pending.items()
            if sandbox_id not in self._expected_pending_sandbox_ids
        }
        self._fixture.verify(
            not unexpected,
            f"unexplained unscheduled sandbox pod present {context}",
            unexpected_pending_pods=unexpected,
            expected_sandbox_ids=sorted(self._expected_pending_sandbox_ids),
            pending_pods=dict(pending),
        )

    def _settle_inflight_readiness_probes(self, *, deadline: float) -> None:
        """Verify every expected unscheduled sandbox has its own Pending pod and no extras exist."""

        while True:
            self._reap_finished_readiness_probes()
            pending = self._control.unscheduled_sandbox_pods()
            self._verify_pending_matches_expected(
                pending, context="while settling readiness probes"
            )
            observed_ids = set(pending.values())
            if (
                observed_ids == self._expected_pending_sandbox_ids
                and len(pending) == len(self._expected_pending_sandbox_ids)
            ):
                return
            self._fixture.verify(
                time.monotonic() < deadline,
                "admitted readiness probes did not settle to one unscheduled pod per expected sandbox",
                pending_pods=pending,
                expected_sandbox_ids=sorted(self._expected_pending_sandbox_ids),
                inflight_probes=len(self._inflight_probes),
            )
            self._fixture.wait(0.05)

    def _wait_circuit_breaker_tripped(
        self,
        *,
        template: str,
        probe_wait: float = 5.0,
        readiness_timeout: float = 15,
    ) -> None:
        """Observe a backlog 503 directly from every ready `space-api` pod before the burst."""

        deadline = time.monotonic() + readiness_timeout
        attempt = 0
        ready_pods: set[str] = set()
        last_summary: dict[str, object] | None = None
        while True:
            current_pods = self._control.public_api_pod_names()
            self._fixture.verify(
                bool(current_pods),
                "space-api has no ready pods while waiting for unscheduled-pod breaker readiness",
            )
            ready_pods.intersection_update(current_pods)
            unready = [pod_name for pod_name in current_pods if pod_name not in ready_pods]
            if not unready:
                break

            for pod_name in unready:
                attempt += 1
                try:
                    api_url, close_forward = self._control.open_public_api_pod_forward(pod_name)
                except (ScenarioTimedOut, SmokeConfigurationError):
                    raise
                except RuntimeError as exc:
                    if pod_name not in self._control.public_api_pod_names():
                        last_summary = {"pod": pod_name, "vanished": str(exc)[:200]}
                        continue
                    raise
                self._open_forwards.append(close_forward)
                probe_metadata = {**self._metadata, "space_smoke_probe": f"ready-{attempt}"}
                box: list[LimiterProbeOutcome | None] = [None]
                probe_done = threading.Event()
                holder: list[_InflightReadinessProbe] = []

                def register_probe(
                    thread: threading.Thread,
                    *,
                    done: threading.Event = probe_done,
                    target: list[LimiterProbeOutcome | None] = box,
                    forward: Callable[[], None] = close_forward,
                    metadata: dict[str, str] = probe_metadata,
                    out: list[_InflightReadinessProbe] = holder,
                ) -> None:
                    probe_entry = _InflightReadinessProbe(thread, done, target, forward, metadata, None)
                    out.append(probe_entry)
                    self._inflight_probes.append(probe_entry)

                def abort_probe(
                    *,
                    forward: Callable[[], None] = close_forward,
                    out: list[_InflightReadinessProbe] = holder,
                ) -> None:
                    for probe_entry in out:
                        if probe_entry in self._inflight_probes:
                            self._inflight_probes.remove(probe_entry)
                    self._close_one_forward(forward)

                self._start_create_worker(
                    name=f"breaker-readiness-{attempt}",
                    request_call=lambda metadata=probe_metadata, client_id=f"space-smoke-ready-{attempt}", target_url=api_url: self._probe.race_ecw_request(
                        "POST",
                        "/sandboxes",
                        {"templateID": template, "timeout": 120, "metadata": metadata},
                        client_id=client_id,
                        timeout=120,
                        api_url=target_url,
                    ),
                    done=probe_done,
                    probe_admitted=True,
                    on_outcome=lambda outcome, target=box: target.__setitem__(0, outcome),
                    on_register=register_probe,
                    on_abort=abort_probe,
                )
                entry = holder[0]
                probe_deadline = time.monotonic() + probe_wait
                probe_sandbox_id: str | None = None
                admitted_pod_materialized = False
                while not probe_done.is_set():
                    pending = self._control.unscheduled_sandbox_pods()
                    untracked_pods = {
                        p_name: s_id
                        for p_name, s_id in pending.items()
                        if s_id not in self._expected_pending_sandbox_ids
                    }
                    if untracked_pods:
                        if probe_sandbox_id is None:
                            probe_sandbox_id = self._lookup_probe_sandbox_id(
                                probe_metadata, probe_admitted=True
                            )
                            entry.sandbox_id = probe_sandbox_id
                        unexpected = {
                            p_name: s_id
                            for p_name, s_id in untracked_pods.items()
                            if probe_sandbox_id is None or s_id != probe_sandbox_id
                        }
                        self._fixture.verify(
                            not unexpected,
                            "unexplained unscheduled pod appeared during readiness probe",
                            unexpected_pending_pods=unexpected,
                            probe_metadata=probe_metadata,
                            probe_sandbox_id=probe_sandbox_id,
                            pending_pods=pending,
                        )
                        if (
                            probe_sandbox_id is not None
                            and probe_sandbox_id in untracked_pods.values()
                        ):
                            admitted_pod_materialized = True
                            break
                    remaining = probe_deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    probe_done.wait(timeout=min(0.05, remaining))

                if not probe_done.is_set() and not admitted_pod_materialized:
                    if probe_sandbox_id is None:
                        probe_sandbox_id = self._lookup_probe_sandbox_id(
                            probe_metadata, probe_admitted=True
                        )
                        entry.sandbox_id = probe_sandbox_id
                    pending = self._control.unscheduled_sandbox_pods()
                    if (
                        probe_sandbox_id is not None
                        and probe_sandbox_id in pending.values()
                    ):
                        admitted_pod_materialized = True

                if not probe_done.is_set():
                    self._fixture.verify(
                        admitted_pod_materialized and probe_sandbox_id is not None,
                        "readiness probe neither returned nor materialized its own unscheduled pod within probe_wait",
                        pod=pod_name,
                        attempt=attempt,
                        probe_wait=probe_wait,
                        probe_sandbox_id=probe_sandbox_id,
                        pending_pods=self._control.unscheduled_sandbox_pods(),
                    )
                    assert probe_sandbox_id is not None
                    self._expected_pending_sandbox_ids.add(probe_sandbox_id)
                    last_summary = {
                        "pod": pod_name,
                        "inflight_pod_wait": True,
                        "attempt": attempt,
                        "probe_sandbox_id": probe_sandbox_id,
                    }
                else:
                    if entry in self._inflight_probes:
                        self._inflight_probes.remove(entry)
                    if entry.thread.is_alive():
                        entry.thread.join(timeout=1.0)
                    self._close_one_forward(close_forward)
                    outcome = box[0]
                    if (
                        outcome is not None
                        and outcome.status == 503
                        and outcome.message.startswith(UNSCHEDULED_BACKLOG_MESSAGE)
                        and has_retry_after_seconds(outcome)
                        and 1 <= int((outcome.retry_after or "0").strip()) <= 5
                    ):
                        ready_pods.add(pod_name)
                        continue
                    last_summary = (
                        {"pod": pod_name, "outcome": None}
                        if outcome is None
                        else {
                            "pod": pod_name,
                            "status": outcome.status,
                            "retry_after": outcome.retry_after,
                            "message": outcome.message[:200],
                        }
                    )

            refreshed_pods = self._control.public_api_pod_names()
            if refreshed_pods and all(pod_name in ready_pods for pod_name in refreshed_pods):
                break

            self._fixture.verify(
                time.monotonic() < deadline,
                "not every space-api replica started shedding cold creates after an unscheduled pod appeared",
                attempts=attempt,
                ready_pods=sorted(ready_pods),
                current_pods=refreshed_pods,
                inflight_probes=len(self._inflight_probes),
                last_outcome=last_summary,
            )
            self._fixture.wait(0.25)

        self._settle_inflight_readiness_probes(deadline=deadline)
        self._fixture.record(
            "breaker_readiness",
            {
                "attempts": attempt,
                "ready_pods": sorted(ready_pods),
                "inflight_probes": len(self._inflight_probes),
                "expected_pending_sandbox_ids": sorted(self._expected_pending_sandbox_ids),
            },
        )

    def expect_follow_up_cold_creates_shed_without_pods(
        self,
        *,
        template: str,
        burst_size: int = 3,
        request_timeout: float = 8,
    ) -> list[LimiterProbeOutcome]:
        """With 1 unscheduled pod waiting, follow-up cold creates are shed with 503 before creating pods."""

        if burst_size < 1 or burst_size > 8:
            raise ValueError("refusing follow-up burst_size outside 1..8 on Kind")
        self._settle_inflight_readiness_probes(deadline=time.monotonic() + 5.0)
        before_pending = self._control.unscheduled_sandbox_pods()
        self._verify_pending_matches_expected(
            before_pending, context="before dispatching follow-up cold creates"
        )
        self._fixture.verify(
            set(before_pending.values()) == self._expected_pending_sandbox_ids
            and len(before_pending) == len(self._expected_pending_sandbox_ids),
            "unexpected unscheduled pod set before dispatching follow-up cold creates",
            before_pending=before_pending,
            expected_sandbox_ids=sorted(self._expected_pending_sandbox_ids),
        )

        watch = self._control.watch_managed_sandbox_pods()
        stop_watch = self._scope.defer("stop the managed sandbox pod watch", watch.stop)

        probe_metadatas = [
            {**self._metadata, "space_smoke_probe": f"shed-{index}"}
            for index in range(burst_size)
        ]

        def send_one(index: int) -> LimiterProbeOutcome:
            return self._send_tracked_create(
                {
                    "templateID": template,
                    "timeout": 120,
                    "metadata": probe_metadatas[index],
                },
                client_id=f"space-smoke-shed-{index}",
                timeout=request_timeout,
            )

        with ThreadPoolExecutor(max_workers=burst_size) as pool:
            outcomes = list(pool.map(send_one, range(burst_size)))

        after_pending = self._control.unscheduled_sandbox_pods()
        # Advance the watched pod stream past `after_pending`'s `resourceVersion`
        # via a linearizable annotation fence on one already-pending managed pod,
        # so any pod creation committed before `after_pending` is guaranteed to
        # have arrived in `watch.versions()` before `kubectl` is stopped.
        fence_rv: int | None = None
        if after_pending:
            fence_rv = self._control.fence_managed_sandbox_pod_watch(
                next(iter(after_pending))
            )
            fence_deadline = time.monotonic() + 5.0
            while (
                watch.latest_resource_version() < fence_rv
                and watch.failure() is None
                and time.monotonic() < fence_deadline
            ):
                self._fixture.wait(0.02)
        pre_stop_watch_failure = watch.failure()
        observed_watch_rv = watch.latest_resource_version()
        stop_watch.release()
        watch_failure = pre_stop_watch_failure or watch.failure()

        summary_outcomes = [
            {
                "status": item.status,
                "retry_after": item.retry_after,
                "message": item.message[:200],
            }
            for item in outcomes
        ]
        self._fixture.verify(
            watch_failure is None
            and (fence_rv is None or observed_watch_rv >= fence_rv),
            "managed sandbox pod watch failed or did not advance through the post-burst fence resourceVersion",
            watch_failure=watch_failure,
            fence_resource_version=fence_rv,
            observed_watch_resource_version=observed_watch_rv,
            outcomes=summary_outcomes,
        )
        listed_uids = watch.listed_uids()
        created_pods: list[dict[str, str]] = []
        seen_new_uids: set[str] = set()
        for pod_view, document in watch.versions():
            uid = str((document.get("metadata") or {}).get("uid") or "")
            if uid and uid not in listed_uids and uid not in seen_new_uids:
                seen_new_uids.add(uid)
                labels = (document.get("metadata") or {}).get("labels") or {}
                created_pods.append(
                    {
                        "pod_name": pod_view.pod_name,
                        "uid": uid,
                        "phase": pod_view.phase,
                        "sandbox_id": str(labels.get("space.pplx.net/sandbox-id") or ""),
                    }
                )
        self._fixture.verify(
            not created_pods and after_pending == before_pending,
            "follow-up cold creates materialized additional sandbox pods instead of tripping the circuit breaker",
            created_pods=created_pods,
            pending_before=before_pending,
            pending_after=after_pending,
            outcomes=summary_outcomes,
        )
        self._fixture.verify(
            all(
                item.status == 503
                and item.message.startswith(UNSCHEDULED_BACKLOG_MESSAGE)
                for item in outcomes
            ),
            "not every follow-up cold create was refused with the unscheduled-pod backlog 503",
            outcomes=summary_outcomes,
        )
        self._fixture.verify(
            all(
                has_retry_after_seconds(item)
                and 1 <= int((item.retry_after or "0").strip()) <= 5
                for item in outcomes
            ),
            "every unscheduled-pod backlog 503 must carry an integer Retry-After in 1..=5s",
            outcomes=summary_outcomes,
        )
        self._fixture.record(
            "shed_cold_creates",
            {
                "outcomes": summary_outcomes,
                "pending_pods": after_pending,
                "created_pods_seen_by_watch": created_pods,
            },
        )
        return outcomes

    def expect_running_sandbox_unaffected(self) -> None:
        """An already-running sandbox keeps executing commands while cold creates are shed."""

        marker = "active-sandbox-unaffected"
        result = self._fixture.run_command(f"printf '{marker}'")
        self._fixture.verify(
            result.exit_code == 0 and result.stdout == marker,
            "command execution on an existing running sandbox failed while cold creates were shed",
            exit_code=result.exit_code,
            stdout=result.stdout,
            stderr=result.stderr,
        )

    def resume_scheduler_and_expect_recovery(
        self,
        *,
        template: str,
        recovery_timeout: float = 90,
        pod_cleanup_timeout: float = 120,
    ) -> None:
        """Resume `kube-scheduler`; verify the waiting create finishes and a fresh cold create succeeds."""

        if self._resume_scheduler is not None:
            resume = self._resume_scheduler
            self._resume_scheduler = None
            resume.release()
        self._collect_inflight_creates(join_timeout=130)
        if self._join_first is not None:
            self._join_first.disarm()
            self._join_first = None
        self._expected_pending_sandbox_ids.clear()

        first = self._first_outcome
        self._fixture.verify(
            first is not None
            and first.status in (200, 201)
            and bool(first.sandbox_id),
            "the first cold create did not finish cleanly after kube-scheduler resumed",
            first_status=None if first is None else first.status,
            first_sandbox_id=None if first is None else first.sandbox_id,
            first_message=None if first is None else first.message[:200],
        )
        assert first is not None and first.sandbox_id

        deadline = time.monotonic() + recovery_timeout
        while pending := self._control.unscheduled_sandbox_pods():
            self._fixture.verify(
                time.monotonic() < deadline,
                "unscheduled sandbox pods remained after kube-scheduler resumed",
                pending_pods=pending,
            )
            self._fixture.wait(0.5)

        # `kubectl get pods` sees `spec.nodeName` slightly before every
        # `space-api` replica's pod reflector watch delivers the bind event, so
        # retry a lagging `UNSCHEDULED_BACKLOG_MESSAGE` 503 within `deadline`.
        attempt = 0
        while True:
            attempt += 1
            recovered_metadata = {
                **self._metadata,
                "space_smoke_probe": f"recovered-{attempt}",
            }
            recovered = self._send_tracked_create(
                {
                    "templateID": template,
                    "timeout": 120,
                    "metadata": recovered_metadata,
                },
                client_id="space-smoke-recovered",
                timeout=120,
            )
            if (
                recovered.status == 503
                and recovered.message.startswith(UNSCHEDULED_BACKLOG_MESSAGE)
                and time.monotonic() < deadline
            ):
                self._fixture.wait(0.5)
                continue
            break

        self._fixture.verify(
            recovered.status in (200, 201) and bool(recovered.sandbox_id),
            "cold creates did not recover after the unscheduled-pod backlog cleared",
            status=recovered.status,
            sandbox_id=recovered.sandbox_id,
            attempts=attempt,
            response_message=recovered.message[:200],
        )
        assert recovered.sandbox_id
        with self._state_lock:
            probe_admitted = list(self._probe_admitted)
            self._probe_admitted.clear()
        self._fixture.record(
            "recovered_creates",
            {
                "first_sandbox_id": first.sandbox_id,
                "probe_sandbox_ids": probe_admitted,
                "recovered_sandbox_id": recovered.sandbox_id,
                "recovery_attempts": attempt,
            },
        )

        admitted_to_retire = list(
            dict.fromkeys(
                sid.removeprefix("sbx_")
                for sid in (first.sandbox_id, *probe_admitted, recovered.sandbox_id)
            )
        )
        for sandbox_id in admitted_to_retire:
            self._retry_delete(sandbox_id)
            self._wait_pod_gone(sandbox_id, timeout=pod_cleanup_timeout)
            self._wait_sandbox_deleted(sandbox_id, timeout=pod_cleanup_timeout)
            with self._state_lock:
                self._deleted_sandboxes.add(sandbox_id)
                if sandbox_id in self._admitted:
                    self._admitted.remove(sandbox_id)

    def _wait_no_unscheduled_pods(self, *, timeout: float) -> None:
        deadline = time.monotonic() + timeout
        while pending := self._control.unscheduled_sandbox_pods():
            self._fixture.verify(
                time.monotonic() < deadline,
                "sandbox namespace still holds unscheduled pods before kube-scheduler is paused",
                pending_pods=pending,
            )
            self._fixture.wait(0.25)

    def _wait_pod_gone(self, sandbox_id: str, *, timeout: float) -> None:
        deadline = time.monotonic() + timeout
        while pods := self._control.sandbox_pods(sandbox_id):
            self._fixture.verify(
                time.monotonic() < deadline,
                "admitted sandbox pod still exists after teardown kill",
                sandbox_id=sandbox_id,
                pods=[f"{pod.pod_name} ({pod.phase})" for pod in pods],
            )
            self._fixture.wait(1)

    def _retry_delete(self, sandbox_id: str, *, deadline: float | None = None) -> None:
        for attempt in range(1, _PROBE_CLEANUP_ATTEMPTS + 1):
            if deadline is not None and time.monotonic() >= deadline:
                raise EcwSandboxDeleteRetryable(
                    f"sweep_admitted deadline exhausted before deleting {sandbox_id}"
                )
            try:
                self._probe.kill_sandbox(sandbox_id)
                return
            except EcwSandboxDeleteRetryable:
                if attempt == _PROBE_CLEANUP_ATTEMPTS:
                    raise
                wait_seconds = _PROBE_CLEANUP_RETRY_SECONDS
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise
                    wait_seconds = min(wait_seconds, remaining)
                self._fixture.wait(wait_seconds)

    def _wait_sandbox_deleted(self, sandbox_id: str, *, timeout: float) -> None:
        """Confirm `sandbox_id` is absent from live ECW listing, not merely queued (`202`)."""

        target_id = sandbox_id.removeprefix("sbx_")
        deadline = time.monotonic() + timeout
        while True:
            pages = self._probe.list_pages(self._metadata, limit=100, max_pages=10)
            live_ids = {
                item.sandbox_id.removeprefix("sbx_")
                for page in pages.pages
                for item in page
                if item.sandbox_id
            }
            if not pages.has_more and target_id not in live_ids:
                return
            self._fixture.verify(
                time.monotonic() < deadline,
                "admitted sandbox delete remained in progress past cleanup timeout",
                sandbox_id=sandbox_id,
                live_ids=sorted(live_ids),
            )
            self._fixture.wait(0.5)

    def _clear_orphaned_metadata_if_clean(self) -> None:
        if not self._metadata_recorded:
            return
        self._control.clear_orphaned_run_metadata(self._metadata)
        self._metadata_recorded = False

    def _poll_admin_deletes(
        self,
        targets: list[str],
        *,
        cutoff: float | None,
        pending_errors: dict[str, Exception],
    ) -> bool:
        """Poll `admin_force_delete_sandbox` across `targets`; `False` if `cutoff` hit."""

        for sid in targets:
            with self._state_lock:
                if sid in self._deleted_sandboxes:
                    continue
            remaining: float | None = None
            if cutoff is not None:
                remaining = cutoff - time.monotonic()
                if remaining <= 0:
                    return False
            try:
                if self._control.admin_force_delete_sandbox(sid, timeout=remaining):
                    with self._state_lock:
                        self._deleted_sandboxes.add(sid)
                pending_errors.pop(sid, None)
            except ScenarioTimedOut:
                raise
            except Exception as exc:  # noqa: BLE001 - reported if cutoff expires
                pending_errors[sid] = exc
        return True

    def sweep_admitted(self, *, deadline: float | None = None) -> None:
        """Force-delete known and currently visible sandboxes before rolling `space-api`.

        Pre-rollout reconciliation does not advance `_post_rollout_reconciled_seq`:
        old `space-api` pods are drained by `_restore_env`, after which
        `_await_late_reaps` runs the authoritative post-rollout metadata scan.
        """

        cutoff = time.monotonic() + 30.0 if deadline is None else deadline
        pending_errors: dict[str, Exception] = {}
        last_scan_error: Exception | None = None
        last_clean_scan_seq = self._post_rollout_reconciled_seq

        while True:
            with self._state_lock:
                self._prune_unstarted_slots_locked()
                undeleted = self._undeleted_admitted_locked()
                inflight_before_scan = len(self._inflight_slots)
                ambiguous_before_scan = self._ambiguous_seq
                need_scan = (
                    inflight_before_scan > 0
                    or ambiguous_before_scan > last_clean_scan_seq
                )
            if not undeleted and not need_scan:
                return
            if cutoff - time.monotonic() <= 0:
                break

            queued: list[str] = []
            if need_scan:
                remaining = cutoff - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    queued = [
                        sid.removeprefix("sbx_")
                        for sid in self._control.admin_force_delete_matching(
                            self._metadata, timeout=remaining
                        )
                    ]
                    last_scan_error = None
                except AdminReapIncomplete as error:
                    last_scan_error = error
                    queued = [sid.removeprefix("sbx_") for sid in error.pending]
                except ScenarioTimedOut:
                    raise
                except Exception as error:  # noqa: BLE001 - retried until cutoff
                    last_scan_error = error
                for sid in queued:
                    self._track_admitted_sandbox(sid)
                if (
                    last_scan_error is None
                    and inflight_before_scan == 0
                    and not queued
                ):
                    with self._state_lock:
                        if self._ambiguous_seq == ambiguous_before_scan:
                            last_clean_scan_seq = max(
                                last_clean_scan_seq, ambiguous_before_scan
                            )

            with self._state_lock:
                poll_targets = [
                    sid for sid in self._undeleted_admitted_locked() if sid not in queued
                ]
            if not self._poll_admin_deletes(
                poll_targets, cutoff=cutoff, pending_errors=pending_errors
            ):
                break

            with self._state_lock:
                self._prune_unstarted_slots_locked()
                undeleted = self._undeleted_admitted_locked()
                inflight = len(self._inflight_slots)
                unscanned_ambiguous = self._ambiguous_seq > last_clean_scan_seq
            if (
                not undeleted
                and inflight == 0
                and not unscanned_ambiguous
                and last_scan_error is None
            ):
                return

            remaining = cutoff - time.monotonic()
            if remaining <= 0:
                break
            self._fixture.wait(min(_PROBE_CLEANUP_RETRY_SECONDS, remaining))

        with self._state_lock:
            self._prune_unstarted_slots_locked()
            undeleted = self._undeleted_admitted_locked()
            inflight = len(self._inflight_slots)
            unscanned_ambiguous = self._ambiguous_seq > last_clean_scan_seq
        if (
            not undeleted
            and inflight == 0
            and not unscanned_ambiguous
            and last_scan_error is None
        ):
            return
        first_err = next(
            (pending_errors[sid] for sid in undeleted if sid in pending_errors), None
        )
        raise (
            last_scan_error
            or first_err
            or RuntimeError(
                "pre-rollout sweep_admitted cutoff expired with unfinished work: "
                f"undeleted={undeleted}, inflight={inflight}, "
                f"unscanned_ambiguous={unscanned_ambiguous}"
            )
        )

    def _await_late_reaps(self) -> None:
        """Post-rollout reconciliation: drain late creates, confirm every `:force-delete`
        operation succeeded, and clear the Lease orphaned-metadata annotation only once
        old `space-api` pods are drained and zero owed work remains."""

        with self._state_lock:
            self._prune_unstarted_slots_locked()
            if (
                not self._inflight_slots
                and not self._undeleted_admitted_locked()
                and self._ambiguous_seq <= self._post_rollout_reconciled_seq
            ):
                if self._env_restored or self._ambiguous_seq == 0:
                    self._clear_orphaned_metadata_if_clean()
                return

        left = cleanup_seconds_left()
        budget = (
            max(0.0, left - CLEANUP_POST_REAP_RESERVE_SECONDS)
            if left is not None
            else 30.0
        )
        cutoff = time.monotonic() + budget
        pending_errors: dict[str, Exception] = {}
        last_scan_error: Exception | None = None
        clean_post_rollout_scans = 0

        while True:
            if cutoff - time.monotonic() <= 0:
                break
            with self._state_lock:
                self._prune_unstarted_slots_locked()
                inflight_before = len(self._inflight_slots)
                ambiguous_before = self._ambiguous_seq
                need_scan = (
                    inflight_before > 0
                    or ambiguous_before > self._post_rollout_reconciled_seq
                    or last_scan_error is not None
                )

            queued: list[str] = []
            if need_scan:
                remaining = cutoff - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    queued = [
                        sid.removeprefix("sbx_")
                        for sid in self._control.admin_force_delete_matching(
                            self._metadata, timeout=remaining
                        )
                    ]
                    last_scan_error = None
                except AdminReapIncomplete as error:
                    last_scan_error = error
                    queued = [sid.removeprefix("sbx_") for sid in error.pending]
                except ScenarioTimedOut:
                    raise
                except Exception as error:  # noqa: BLE001 - reported if cutoff expires
                    last_scan_error = error
                for sid in queued:
                    self._track_admitted_sandbox(sid)
                if (
                    self._env_restored
                    and last_scan_error is None
                    and inflight_before == 0
                    and not queued
                ):
                    with self._state_lock:
                        if self._ambiguous_seq == ambiguous_before:
                            clean_post_rollout_scans += 1
                            if clean_post_rollout_scans >= 2:
                                self._post_rollout_reconciled_seq = max(
                                    self._post_rollout_reconciled_seq, ambiguous_before
                                )
                        else:
                            clean_post_rollout_scans = 0
                else:
                    clean_post_rollout_scans = 0

            with self._state_lock:
                poll_targets = [
                    sid for sid in self._undeleted_admitted_locked() if sid not in queued
                ]
            if not self._poll_admin_deletes(
                poll_targets, cutoff=cutoff, pending_errors=pending_errors
            ):
                break

            with self._state_lock:
                self._prune_unstarted_slots_locked()
                undeleted = self._undeleted_admitted_locked()
                done_all = (
                    not self._inflight_slots
                    and not undeleted
                    and self._ambiguous_seq <= self._post_rollout_reconciled_seq
                    and last_scan_error is None
                )
            if done_all:
                self._clear_orphaned_metadata_if_clean()
                return

            remaining = cutoff - time.monotonic()
            if remaining <= 0:
                break
            with self._state_cond:
                self._state_cond.wait(
                    timeout=min(_PROBE_CLEANUP_RETRY_SECONDS, remaining)
                )

        with self._state_lock:
            self._prune_unstarted_slots_locked()
            undeleted = self._undeleted_admitted_locked()
            inflight = len(self._inflight_slots)
            unreconciled = self._ambiguous_seq > self._post_rollout_reconciled_seq
        if not undeleted and inflight == 0 and not unreconciled and last_scan_error is None:
            self._clear_orphaned_metadata_if_clean()
            return
        first_err = next(
            (pending_errors[sid] for sid in undeleted if sid in pending_errors), None
        )
        raise (
            last_scan_error
            or first_err
            or RuntimeError(
                "late admin reap cutoff expired with unconfirmed cleanup work "
                "(orphaned run metadata left on Lease for next preflight): "
                f"undeleted={undeleted}, inflight={inflight}, "
                f"unreconciled_ambiguous={unreconciled}, env_restored={self._env_restored}"
            )
        )

    def restore(self) -> None:
        """Sweep owed sandboxes, restore `space-api` admission env, drain late reaps, verify env, and release the Lease."""

        self._in_explicit_restore = True
        try:
            for slot in (
                "_close_forwards",
                "_sweep_admitted",
                "_restore_env",
                "_drain_late_reaps",
            ):
                compensation = getattr(self, slot)
                if compensation is not None:
                    setattr(self, slot, None)
                    compensation.release()
            if self._standing is not None:
                applied = self._control.public_api_env(ADMISSION_ENV_KEYS)
                wanted = dict(self._standing)
                self._fixture.verify(
                    applied == wanted,
                    "space-api does not carry its standing admission env after restore",
                    applied=applied,
                    wanted=wanted,
                )
                self._fixture.record("restored_admission_env", wanted)
            if self._release_lease is not None:
                release = self._release_lease
                self._release_lease = None
                release.release()
        finally:
            self._in_explicit_restore = False
