"""Warm-pool worker readiness gating, fleet fail-open, and SIGTERM lease handover."""

from __future__ import annotations

import json

import space_smoke as smoke
from space_smoke.warm_pool_worker_readiness import SCENARIO_CLEANUP_TIMEOUT_SECONDS


@smoke.scenario(
    "local.warm_pool_worker_readiness_and_sigterm_handover",
    sandbox=smoke.SandboxConfig(kind_dedicated_template=True, timeout=900),
    cleanup_timeout_seconds=SCENARIO_CLEANUP_TIMEOUT_SECONDS,
)
def local_warm_pool_worker_readiness_and_sigterm_handover(test: smoke.KindEcw) -> None:
    """Warm-pool slots avoid workers with a stalled template-manager, fail open
    across a fleet-wide outage, and resign the controller Lease promptly on
    SIGTERM while reconciling a degraded fleet."""

    test.delete_sandbox()
    readiness = test.warm_pool_worker_readiness

    with readiness.scoped_live_gate():
        workers = readiness.enable_gate(unscheduled_warming_timeout_seconds=10)
        readiness.wait_for_node_readiness(ready=workers, not_ready=())

        pool_id, initial_slot = readiness.enable_warm_pool(test.sandbox_template_name(), vcpu=2, memory_mib=1024)
        degraded_worker = initial_slot.node_name
        healthy_workers = tuple(w for w in workers if w != degraded_worker)

        # Single-worker regression: SIGSTOP template-manager -> evict + refill on peer.
        readiness.hold_worker_template_manager(degraded_worker)
        readiness.wait_for_node_readiness(ready=healthy_workers, not_ready=(degraded_worker,))
        healthy_slot = readiness.wait_for_replacement_slot(
            pool_id, evicted_pod_uid=initial_slot.pod_uid, expected_workers=healthy_workers
        )

        # Fleet-wide (>50%) NotReady: keep degraded share <=50% until slot_worker's hold crosses 50%.
        slot_worker = healthy_slot.node_name
        other_healthy_workers = tuple(w for w in healthy_workers if w != slot_worker)
        pre_threshold_workers = other_healthy_workers[: max(0, (len(workers) // 2) - 1)]
        post_threshold_workers = other_healthy_workers[len(pre_threshold_workers) :]
        if pre_threshold_workers:
            for worker in pre_threshold_workers:
                readiness.hold_worker_template_manager(worker)
            readiness.wait_for_node_readiness(ready=(slot_worker, *post_threshold_workers), not_ready=(degraded_worker, *pre_threshold_workers))
        readiness.hold_worker_template_manager(slot_worker)
        readiness.wait_for_node_readiness(ready=post_threshold_workers, not_ready=(degraded_worker, *pre_threshold_workers, slot_worker))
        readiness.expect_slot_preserved_under_fleet_fail_open(pool_id, healthy_slot, timeout_seconds=60.0)

        readiness.release_worker_template_manager(slot_worker)
        readiness.wait_for_node_readiness(
            ready=(slot_worker, *post_threshold_workers), not_ready=(degraded_worker, *pre_threshold_workers), timeout_seconds=90.0
        )
        if pre_threshold_workers:
            for worker in pre_threshold_workers:
                readiness.release_worker_template_manager(worker)
            readiness.wait_for_node_readiness(ready=healthy_workers, not_ready=(degraded_worker,), timeout_seconds=90.0)

        # Claim path: shaped create adopts preserved slot on the healthy worker.
        claimed = test.sandboxes.create(metadata={"space.resources": json.dumps({"vcpu": 2, "memory_mib": 1024})})
        readiness.expect_claimed_slot(claimed.sandbox_id, healthy_slot)
        result = claimed.run("nproc")
        test.verify(
            result.exit_code == 0 and result.stdout.strip() == "2",
            "claimed warm-pool sandbox didn't run with 2 vCPUs",
            sandbox_id=claimed.sandbox_id, exit_code=result.exit_code, stdout=result.stdout.strip(),
        )
        test.delete_sandbox(claimed)

        # SIGTERM while node_service_readiness and warm_pool reconcile a degraded fleet.
        readiness.expect_sigterm_resigns_lease_promptly(max_handover_seconds=25.0)

        readiness.release_worker_template_manager(degraded_worker)
        readiness.wait_for_node_readiness(ready=workers, not_ready=(), timeout_seconds=90.0)
        readiness.disable_pool(pool_id)
