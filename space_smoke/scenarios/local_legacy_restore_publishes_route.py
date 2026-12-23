"""Exercise the first route of a legacy execution on an isolated two-worker bench."""

import shlex

import space_smoke as smoke


@smoke.scenario(
    "local.legacy_restore_publishes_route",
    tier="manual",
    manual_reason="Requires an isolated two-worker bench with restore preparation reuse enabled; briefly pauses scheduling.",
    required_tools=("aws", "kubectl", "docker"),
    sandbox=smoke.SandboxConfig(timeout=900),
)
def legacy_restore_publishes_route(test: smoke.KindEcw) -> None:
    """A restore pod without a published route loads a remote checkpoint and publishes its own attempt after Wake."""
    restore = test.cross_node_restore
    marker = test.sandbox.sandbox_id
    with test.phase("suspend with durable and in-memory state"):
        write = test.run_command_when_ready(f"printf %s {shlex.quote(marker)} | tee /tmp/disk > /dev/shm/memory")
        test.verify(write.exit_code == 0, "could not write restore markers")
        source = restore.current_placement()
        test.pause()
        snapshot = test.suspend_codec.expect_suspend_codec()
        restore.wait_until_restore_portable()
    with restore.cordoned(source.node_name), test.phase("restore before publishing the first route"):
        test.suspend_codec.reconnect_legacy(source.node_name, snapshot)
        restore.expect_restored_from_object_storage(source=source, landed=restore.current_placement())
    with test.phase("the restored guest serves both markers"):
        test.expect_command(test.run_command_when_ready("cat /tmp/disk /dev/shm/memory"), stdout=marker + marker)
