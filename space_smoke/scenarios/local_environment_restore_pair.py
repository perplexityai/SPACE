"""A deprecated checkpoint can cold-boot on the configured default without blocking the source."""

import space_smoke as smoke
from space_smoke.execution_environment import E0, E1

DISK = "/tmp/restore-pair-marker"
RAM = "/dev/shm/restore-pair-marker"
BOOT = "cat /proc/sys/kernel/random/boot_id"


@smoke.scenario(
    "local.environment_restore_pair",
    sandbox=smoke.SandboxConfig(timeout=900),
    tier="manual",
    manual_reason=(
        "Requires an isolated Kind bench: installs the target runtime, rolls API and controller, "
        "and temporarily changes the default. A fresh bench retains E0 as default and E1 allowed."
    ),
    timeout_minutes=210,
    cleanup_timeout_seconds=3900,
)
def environment_restore_pair(test: smoke.KindEcw) -> None:
    """Restore a suspended deprecated E0 sandbox on E1, preserving disk but not VM memory."""
    gate = test.environment_placement_gate
    placement = test.cross_node_restore
    admission = test.admit_execution_environment(E1.name)
    with test.phase("check that both environments can be admitted without overriding standing policy"):
        seed = test.bound_seed(E0)
        gate.require_restore_pair_policy(seed.reference, test.bound_seed(E1).reference)
    with test.phase("admit E1 and build a seed bound to E0"):
        test.delete_sandbox()
        admission.admit()
        selector = seed.build()
    with test.phase("authorize only the E0 to E1 restore pair"):
        gate.turn_on(restore_pair=(seed.reference, admission.reference))
    with test.phase("suspend E0 with distinct disk and memory markers"):
        original = test.sandboxes.create(template=selector)
        marker = f"restore-{original.sandbox_id}"
        test.expect_running_environment(original.sandbox_id, E0, step="before suspend")
        original.files.write(DISK, marker)
        original.files.write(RAM, marker)
        test.verify(original.files.read(RAM) == marker, "missing RAM marker before suspend")
        before = original.run(f"sync && {BOOT}")
        test.verify(before.exit_code == 0 and bool(before.stdout.strip()), "missing source boot ID")
        local_source = placement.current_placement(original)
        original.pause()
    with test.phase("stage a second E0 sandbox for forced object-storage restore"):
        portable = test.sandboxes.create(template=selector)
        test.expect_running_environment(portable.sandbox_id, E0, step="before portable suspend")
        remote_source = placement.current_placement(portable)
        portable.files.write(DISK, portable.sandbox_id)
        portable.files.write(RAM, portable.sandbox_id)
        test.verify(portable.files.read(RAM) == portable.sandbox_id, "missing portable RAM marker")
        remote_before = portable.run(f"sync && {BOOT}")
        test.verify(remote_before.exit_code == 0 and bool(remote_before.stdout.strip()), "missing portable boot ID")
        portable.pause()
        gate.wait_until_restore_portable(portable.sandbox_id)
    with test.phase("make E1 default and deprecate E0 without blocking it"):
        policy = gate.upgrade_default_and_deprecate_source(
            source_ref=seed.reference, target_ref=admission.reference
        )
    with test.phase("restore and check runtime, disk and memory"):
        restored = original.connect(timeout=300)
        local_landed = placement.current_placement(restored)
        placement.expect_cold_restore_source(source=local_source, landed=local_landed, remote=False)
        gate.expect_ordinary_restore(original.sandbox_id, admission.reference)
        admission.expect_running(original.sandbox_id, step="after cold restore")
        after = restored.run(BOOT)
        test.verify(
            after.exit_code == 0 and bool(after.stdout.strip()) and after.stdout.strip() != before.stdout.strip(),
            "expected a new guest boot",
        )
        test.verify(restored.files.read(DISK) == marker, "restore lost disk state")
        test.verify(restored.run(f"test ! -e {RAM}").exit_code == 0, "restore retained VM memory")
    with test.phase("a subsequent E1 restore resumes the same guest"):
        restored.files.write(RAM, marker)
        restored.pause()
        resumed = restored.connect(timeout=300)
        admission.expect_running(resumed.sandbox_id, step="after ordinary E1 resume")
        again = resumed.run(BOOT)
        test.verify(
            again.exit_code == 0 and again.stdout.strip() == after.stdout.strip(),
            "the E1 checkpoint unexpectedly cold-booted",
        )
        test.verify(resumed.files.read(RAM) == marker, "ordinary E1 resume lost RAM")
        test.verify(resumed.files.read(DISK) == marker, "ordinary E1 resume lost disk state")
    with test.phase("cold-boot the other E0 disk on a different worker from S3"):
        with placement.cordoned(remote_source.node_name):
            moved = portable.connect(timeout=300)
            landed = placement.current_placement(moved)
            placement.expect_cold_restore_source(source=remote_source, landed=landed, remote=True)
        gate.expect_ordinary_restore(moved.sandbox_id, admission.reference)
        admission.expect_running(moved.sandbox_id, step="after cross-node cold restore")
        remote_after = moved.run(BOOT)
        test.verify(
            remote_after.exit_code == 0 and bool(remote_after.stdout.strip())
            and remote_after.stdout.strip() != remote_before.stdout.strip(),
            "portable restore didn't cold-boot",
        )
        test.verify(moved.files.read(DISK) == portable.sandbox_id, "portable restore lost disk")
        test.verify(moved.run(f"test ! -e {RAM}").exit_code == 0, "portable restore retained memory")
    with test.phase("restore runtime policy and deployment settings"):
        test.delete_sandbox(moved)
        test.delete_sandbox(resumed)
        policy.release()
        gate.restore()
        seed.delete()
        admission.withdraw()
