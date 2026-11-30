"""Encrypted disk forks, live and suspended, retain data without depending on
the source's key lifetime or changing its lifecycle."""

import secrets
from dataclasses import dataclass
from functools import partial

import space_smoke as smoke
from space_smoke.capabilities import EcwSandbox
from space_smoke.runtime import (
    PathOutcomes,
    cancellation_point,
    primary_failure,
    run_concurrently,
)

DISK_PATH = "/tmp/space-smoke-encrypted-fork.bin"
MEMORY_PATH = "/dev/shm/space-smoke-encrypted-fork.txt"
CONTENT = bytes(range(256)) * 4096
# Written over CONTENT after the live fork and before the suspend, so the
# suspended fork can only pass from the sealed disk, not the live capture.
SEALED_CONTENT = bytes(range(255, -1, -1)) * 4096
BOOT_ID = "cat /proc/sys/kernel/random/boot_id"
LIVE = "live fork"
SUSPENDED = "suspended fork"


@dataclass(frozen=True)
class _Child:
    sandbox: EcwSandbox
    node_name: str
    boot_id: str
    # What the child wrote to its own disk, distinct per child, so a restore
    # that handed one child the other's disk fails.
    disk_marker: str


@smoke.scenario(
    "local.encrypted_disk_forks",
    sandbox=smoke.SandboxConfig(timeout=900, template="seed", kind_byok=True),
)
def encrypted_disk_forks(test: smoke.KindEcw) -> None:
    """One encrypted source's disk and memory state is forked twice: live,
    capturing its disk without suspending or restarting its guest, then
    suspended, from a sealed disk rewritten after the live capture. Each fork
    restores onto another worker with the source's disk bytes as of its own
    capture, a new guest identity and none of its memory, leaves the source's
    lifecycle as it was, keeps the child's own writes and identity on a
    completed replay, and leaves the source's disk, memory and guest
    untouched. With the source deleted, each child suspends and restores with
    its own data and VM state. A failure names the fork that failed."""

    source = test.sandbox
    # The forks run in turn: a failure ends the scenario, and the paths it
    # never reached say so in `path_outcomes`.
    outcomes = PathOutcomes(test.record, (LIVE, SUSPENDED))

    with outcomes.step(LIVE, SUSPENDED, ends=False):
        with test.phase("write disk and memory state before the encrypted forks"):
            source.files.write(DISK_PATH, CONTENT)
            source.files.write(MEMORY_PATH, "source memory only")
            original_boot = source.run(BOOT_ID)
            test.verify(original_boot.exit_code == 0, "source boot identity is unavailable")

    with outcomes.step(LIVE, ends=False):
        live = _fork(test, original_boot.stdout, CONTENT, suspended=False)
    with outcomes.step(SUSPENDED, ends=False):
        with test.phase(f"{SUSPENDED}: rewrite the source disk after the live capture"):
            source.files.write(DISK_PATH, SEALED_CONTENT)
        suspended = _fork(test, original_boot.stdout, SEALED_CONTENT, suspended=True)

    with outcomes.step(LIVE, SUSPENDED, ends=False):
        with test.phase("retire the source before exercising the children's encryption again"):
            test.delete_sandbox(source)
            test.wait_until_deleted(source)

    children = ((LIVE, live), (SUSPENDED, suspended))
    if live.node_name == suspended.node_name:
        # Both forks landed off the source's worker, on the same one: one
        # cordon serves both restores, which run at once.
        with test.cross_node_restore.cordoned(live.node_name):
            restores = run_concurrently(
                [partial(_restore_child, test, outcomes, path, child) for path, child in children]
            )
        failure = primary_failure(restores)
        if failure is not None:
            raise failure
    else:
        for path, child in children:
            with test.cross_node_restore.cordoned(child.node_name):
                _restore_child(test, outcomes, path, child)


def _restore_child(test: smoke.KindEcw, outcomes: PathOutcomes, path: str, child: _Child) -> None:
    """Suspend the child and restore it, its worker cordoned by the caller;
    the path's last step."""

    with outcomes.step(path):
        with test.phase(f"{path}: suspend and restore the child without the source sandbox"):
            # The two restores may run at once: an interrupted one stops here.
            cancellation_point()
            child.sandbox.pause()
            cancellation_point()
            restored = child.sandbox.connect(timeout=900)
            test.verify(restored.files.read(DISK_PATH) == child.disk_marker, "child restore lost disk data")
            restored_boot = restored.run(BOOT_ID)
            test.verify(restored_boot.stdout == child.boot_id, "child restore lost its VM state")


def _fork(test: smoke.KindEcw, original_boot: str, source_content: bytes, *, suspended: bool) -> _Child:
    """Fork the source's encrypted disk, live or once it is sealed, and prove
    the child and the source independent; the source, whose disk holds
    `source_content`, is left running."""

    source = test.sandbox
    path = SUSPENDED if suspended else LIVE
    key = f"space-smoke-encrypted-fork-{secrets.token_hex(16)}"
    marker = f"independent encrypted child: {path}"

    with test.phase(f"{path}: place the source" + (" and suspend it" if suspended else "")):
        source_placement = test.cross_node_restore.current_placement()
        if suspended:
            test.pause()
            test.cross_node_restore.wait_until_restore_portable()

    with test.phase(f"{path}: fork only the encrypted source disk into a fresh guest"):
        with test.cross_node_restore.cordoned(source_placement.node_name):
            child = test.sandboxes.fork(source, idempotency_key=key).sandbox
            child_placement = test.cross_node_restore.current_placement(child)
            test.record(
                f"{path.replace(' ', '_')}_nodes",
                {"source": source_placement.node_name, "child": child_placement.node_name},
            )
            test.verify(
                child_placement.node_name != source_placement.node_name,
                "encrypted disk fork did not restore onto another worker",
            )
        test.verify(child.files.read_bytes(DISK_PATH) == source_content, "encrypted fork lost disk bytes")
        child_boot = child.run(BOOT_ID)
        test.verify(
            child_boot.exit_code == 0 and child_boot.stdout != original_boot,
            "disk fork did not boot with a new guest identity",
        )
        no_memory = child.run(f"test ! -e {MEMORY_PATH}")
        test.verify(no_memory.exit_code == 0, "disk fork copied the source's memory state")
        test.verify(
            source.get_info().state == (
                smoke.SandboxState.PAUSED if suspended else smoke.SandboxState.RUNNING
            ),
            "fork changed the encrypted source lifecycle",
        )

    with test.phase(f"{path}: retain child writes and identity on completed replay"):
        child.files.write(DISK_PATH, marker)
        replay = test.sandboxes.fork(source, idempotency_key=key).sandbox
        test.verify(replay.sandbox_id == child.sandbox_id, "encrypted replay changed identity")
        test.verify(replay.files.read(DISK_PATH) == marker, "replay reset child data")

    with test.phase(f"{path}: restore the original source and verify isolation"):
        if suspended:
            test.reconnect_by_id()
        test.verify(source.files.read_bytes(DISK_PATH) == source_content, "child changed source disk bytes")
        test.verify(source.files.read(MEMORY_PATH) == "source memory only", "source memory changed")
        restored_boot = source.run(BOOT_ID)
        test.verify(restored_boot.stdout == original_boot, "fork restarted its source")

    return _Child(child, child_placement.node_name, child_boot.stdout, marker)
