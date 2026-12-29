"""A restore whose policy changed after its Pod was built starts on the earlier reference and ends on the new policy."""

import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import space_smoke as smoke
from space_smoke.capabilities import KindColdCreateConfig, NetworkConfig
from space_smoke.guarded_policy_writes import allowed_ips

# Policy A allows only A_TARGET; policy B allows only B_TARGET. Both are exact
# IPs the network_policy.v1_* suites already reach from Kind CI; 1.1.1.1 and
# 8.8.8.8 are gateway-owned DNS destinations, not HTTP controls.
A_TARGET = "1.0.0.1"
B_TARGET = "1.1.1.2"
A_URL = f"https://{A_TARGET}/"
B_URL = f"http://{B_TARGET}/"
POLICY_B = {"version": "v1", "egress": {"default_action": "deny", "allow": [{"ip": B_TARGET}]}}
# The suspended sandbox's Pod goes, its snapshot becomes restorable on any
# worker, and the held restore's Pod appears.
SUSPENDED_SECONDS = 120
PORTABLE_SECONDS = 300
HELD_POD_SECONDS = 30
# From the admin update's submission until policy B reads back stored.
STORED_SECONDS = 30
# From the scheduler's resume until the Pod has landed and runs, the wake has
# returned and the last repeated read shows B installed.
INSTALLED_SECONDS = 90
REPEATED_READS = 3


@smoke.scenario(
    "local.restore_after_policy_change_starts_on_earlier_reference",
    # Main tier: rolls three Deployments and the worker Sandbox Manager
    # DaemonSet twice each.
    tier="main",
    timeout_minutes=40,
    sandbox=smoke.SandboxConfig(
        timeout=1800,
        # A disabled pool config for the pinned template makes every create
        # of the scenario's template cold.
        kind_cold_create=KindColdCreateConfig(vcpu=2, memory_mib=1024),
    ),
)
def restore_after_policy_change_starts_on_earlier_reference(test: smoke.KindEcw) -> None:
    """With guarded cluster policy writes emitted and required, a sandbox
    created cold with policy A runs on a Pod annotated with A's reference,
    and `space-sbxmgr health` names that Pod's UID. Suspended until it can
    restore on any worker, it is woken with its source worker cordoned and
    kube-scheduler paused, and its restore Pod is built with A's reference;
    policy B is stored at A's generation + 1 while that same Pod is still
    unscheduled. Released, the Pod runs on another worker and keeps A's
    reference, that worker's gateway is ready with B's reference installed
    on repeated reads, traffic follows B both ways, and `space-sbxmgr
    health` names the restored Pod's UID. The standing settings are back at
    the end."""

    guarded = test.guarded_policy_writes
    restore = test.cross_node_restore

    with guarded.scoped_settings():
        with test.phase("emit guarded policy references, then require them on every worker"):
            guarded.take_settings()
            guarded.turn_on()

        with test.phase("a cold create with policy A runs on a Pod built with A's reference"):
            created = test.sandboxes.create(
                allow_internet_access=False,
                network=NetworkConfig(allow_public_traffic=False, allow_out=(A_TARGET,)),
            )
            sandbox = guarded.fixture_for(created)
            sandbox_id = created.sandbox_id
            sandbox_uuid = str(uuid.UUID(sandbox_id.removeprefix("sbx_")))
            test.record("sandbox_id", sandbox_id)
            cold = guarded.cold_pod(sandbox_id)
            test.record("cold_pod_uid", cold.pod_uid)
            policy_a = guarded.stored_policy(sandbox_id, sandbox_uuid)
            test.record("policy_a_ref", policy_a.ref)
            pods = guarded.live_pods(sandbox_id)
            test.verify(
                [pod["uid"] for pod in pods] == [cold.pod_uid]
                and pods[0]["expected_policy_ref"] == policy_a.ref
                and A_TARGET in allowed_ips(policy_a.document)
                and B_TARGET not in allowed_ips(policy_a.document),
                "the cold-created Pod does not carry policy A's reference",
                expected_ref=policy_a.ref,
                document=policy_a.document,
                pods=pods,
            )
            source = pods[0]["node_name"]
            test.record("source_worker", source)
            guarded.expect_route_pod_uid(sandbox_id, cold.pod_uid, why="after the cold create")
            guarded.expect_installed(sandbox_id, policy_a.ref, within=INSTALLED_SECONDS, reads=0, why="after create")

        with test.phase("suspend the sandbox until it can restore on any worker"):
            sandbox.pause()
            guarded.wait_for(
                lambda: guarded.live_pods(sandbox_id),
                lambda live: not live,
                within=SUSPENDED_SECONDS,
                what="the suspended sandbox's Pod did not go",
            )
            # Until then a restore is bound to the source node directly, not
            # through kube-scheduler.
            guarded.wait_until_restore_portable(sandbox_id, within=PORTABLE_SECONDS)

        with test.phase("policy B is stored while the restore Pod is unscheduled, then the Pod runs on another worker"):
            # Not a `with` block: a wake still pending when the block fails must not
            # hold back the settings restore.
            calls = ThreadPoolExecutor(max_workers=1)
            try:
                with restore.cordoned(source):
                    with guarded.scheduler_paused():
                        wake = calls.submit(sandbox.reconnect_by_id)
                        held = guarded.wait_for(
                            lambda: guarded.live_pods(sandbox_id),
                            lambda live: len(live) == 1 or wake.done(),
                            within=HELD_POD_SECONDS,
                            what="no restore Pod appeared",
                        )
                        test.verify(
                            not wake.done()
                            and len(held) == 1
                            and held[0]["node_name"] is None
                            and held[0]["uid"] != cold.pod_uid
                            and held[0]["expected_policy_ref"] == policy_a.ref,
                            "the held restore Pod is not one unscheduled Pod built with A's reference",
                            expected_ref=policy_a.ref,
                            wake_done=wake.done(),
                            pods=held,
                        )
                        held_uid = held[0]["uid"]
                        test.record("restore_pod_uid", held_uid)
                        submitted = time.monotonic()
                        operation_id = guarded.set_policy(sandbox_id, POLICY_B)
                        test.record("policy_b_operation", operation_id)
                        operation = guarded.wait_for(
                            lambda: guarded.operation(operation_id),
                            lambda found: found.get("state") in ("succeeded", "failed", "canceled", "expired"),
                            within=STORED_SECONDS,
                            started=submitted,
                            what="the admin update setting policy B did not finish",
                        )
                        test.verify(
                            operation.get("state") == "succeeded",
                            "the admin update setting policy B did not succeed",
                            operation=operation,
                        )
                        policy_b = guarded.stored_policy(sandbox_id, sandbox_uuid)
                        stored_seconds = time.monotonic() - submitted
                        test.record("policy_b_ref", policy_b.ref)
                        test.record("policy_b_stored_seconds", round(stored_seconds, 1))
                        test.verify(
                            stored_seconds <= STORED_SECONDS
                            and policy_b.generation == policy_a.generation + 1
                            and B_TARGET in allowed_ips(policy_b.document)
                            and A_TARGET not in allowed_ips(policy_b.document),
                            f"policy B is not stored at A's generation + 1 within {STORED_SECONDS} s",
                            stored_seconds=stored_seconds,
                            generation_a=policy_a.generation,
                            generation_b=policy_b.generation,
                            document=policy_b.document,
                        )
                        still = guarded.live_pods(sandbox_id)
                        test.verify(
                            not wake.done()
                            and [pod["uid"] for pod in still] == [held_uid]
                            and still[0]["node_name"] is None
                            and still[0]["expected_policy_ref"] == policy_a.ref,
                            "the restore Pod did not stay the same unscheduled Pod with A's reference until B was stored",
                            held_uid=held_uid,
                            expected_ref=policy_a.ref,
                            wake_done=wake.done(),
                            pods=still,
                        )
                        released = time.monotonic()

                    def restoring() -> list[dict[str, Any]]:
                        if wake.done():
                            wake.result()  # a failed wake ends the wait with its own error
                        return guarded.live_pods(sandbox_id)

                    landed = guarded.wait_for(
                        restoring,
                        lambda live: len(live) == 1 and bool(live[0]["node_name"]),
                        within=INSTALLED_SECONDS,
                        started=released,
                        what="the restore Pod was not scheduled",
                    )
                    landing = landed[0]["node_name"]
                    test.record("landing_worker", landing)
                    test.verify(
                        landed[0]["uid"] == held_uid and landing != source,
                        "the held restore Pod did not land on another worker than its source",
                        held_uid=held_uid,
                        source=source,
                        pods=landed,
                    )
                    running = guarded.wait_for(
                        restoring,
                        lambda live: len(live) == 1 and live[0]["phase"] == "Running",
                        within=INSTALLED_SECONDS,
                        started=released,
                        what="the restore Pod did not run",
                    )
                    test.record("restore_running_seconds", round(time.monotonic() - released, 1))
                guarded.wait_for(
                    wake.done,
                    bool,
                    within=INSTALLED_SECONDS,
                    started=released,
                    what="the wake did not return",
                )
                wake.result()
                test.record("wake_returned_seconds", round(time.monotonic() - released, 1))
            except BaseException:
                calls.shutdown(wait=False)
                raise
            calls.shutdown()

        with test.phase("the restored sandbox keeps A's reference on its Pod and ends on policy B"):
            test.verify(
                running[0]["uid"] == held_uid
                and running[0]["node_name"] == landing
                and running[0]["expected_policy_ref"] == policy_a.ref,
                "the sandbox did not restore on the held Pod with A's reference",
                held_uid=held_uid,
                expected_ref=policy_a.ref,
                pods=running,
            )
            guarded.expect_installed(
                sandbox_id,
                policy_b.ref,
                within=INSTALLED_SECONDS,
                started=released,
                reads=REPEATED_READS,
                why="after the restore",
                node=landing,
            )
            sandbox.network_policy.verify_egress(reachable=(B_URL,), blocked=(A_URL,))
            guarded.expect_route_pod_uid(sandbox_id, held_uid, why="after the restore")

        with test.phase("put the standing guarded policy write settings back"):
            guarded.restore_standing()

