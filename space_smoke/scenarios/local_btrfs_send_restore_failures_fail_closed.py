"""btrfs-send restores that cannot succeed fail closed: one with no way to
obtain the parent template, and one whose durable stream is corrupted."""

from functools import partial

import space_smoke as smoke
from space_smoke.runtime import failure_path, primary_failure, run_concurrently

NO_PARENT = "no parent source"
CORRUPTED = "corrupted stream"
# The bench's prefetched template, which the corrupted stream's receive
# finds on the target as a healthy restore would.
CORRUPTED_TEMPLATE = "seed"


# The cold-node branch's failure half, and the codec's integrity check, on two
# sandboxes suspended on one worker and restored onto the other at once.
#
# No parent source: when the landing worker lacks the parent template and the
# cluster has no storage location to pull it from, sbx-manager's
# `GetTemplate` fails and the restore must fail there: nothing received,
# nothing materialized, no template conjured from nowhere. Forcing, both
# kind-only and compensated: the template is landed on the target worker
# first, by a short-lived sandbox started there from it, so the target holds
# the parent as a warm worker does; then it is withheld from the cluster's
# `template_release_storage_locations` and removed from the target
# (template-manager's `delete-template`). The rows are saved first, their restoration armed as a
# critical compensation before deletion, and put back inside the scenario
# body, only after that sandbox, its pods and its local rows are gone: the
# kubelet keeps retrying the failed restore pod, and a retry that can reach
# the parent again would bring the sandbox back up.
#
# Corrupted stream: `btrfs receive` is the codec's integrity check on the
# landing worker: a stream whose bytes do not match what `btrfs send`
# produced aborts the receive, and sbx-manager must fail the restore with
# nothing left behind — no `instance`, and no half-received `instance.ro` for
# a later attempt to trip over. Forcing, kind-only: one byte of the durable
# `rootfs.btrfs-send` object is flipped in the bench's loopback object store
# (the same guard the retention scenario's storage delete uses refuses a
# remote endpoint). The sandbox is deleted at scope end, and the object with
# it.
#
# Kind has two sandbox workers, so both restores land on the same target, and
# the corrupted stream's receive needs its parent there, where its failed
# restore leaves a live local row that refuses the parent's removal. The two
# sandboxes therefore run different templates: the parent-source path the
# scenario's own minimal template, which no worker prefetches, so the target
# holds it only because the short-lived sandbox put it there; the corrupted
# stream the bench's prefetched seed. The source is cordoned for both restores, so neither can
# reuse its retained local artifact.
@smoke.scenario(
    "local.btrfs_send_restore_failures_fail_closed",
    # The codec is read from the snapshot's objects, and the corruption goes
    # through, the AWS CLI; declare it so an isolated run refuses in
    # preflight, not after it has created and suspended a sandbox.
    required_tools=("aws",),
    sandbox=smoke.SandboxConfig(timeout=1200, kind_dedicated_template=True),
)
def btrfs_send_restore_failures_fail_closed(test: smoke.KindEcw) -> None:
    """Two sandboxes suspended with the production stream codec on one worker
    fail to restore onto the other, at once. One, restored after its parent
    template is removed from that worker, which held it, while the cluster has
    no storage location for it:
    the client sees the failure, sbx-manager reports the restore failed at the
    template lookup, and no instance or template is materialized on that
    worker. The other, whose durable stream is corrupted in object storage:
    the client sees the failure, sbx-manager reports the restore failed at the
    receive with node-manager's aborted `btrfs receive`, and the target holds
    no instance or partial receive. A failure names the path that failed."""

    no_parent = test
    restore = test.cross_node_restore

    with failure_path(f"{NO_PARENT} and {CORRUPTED}"):
        with test.phase("locate the source worker and the target"):
            source = restore.current_placement()
            source_worker = source.node_name
            target_node = test.suspend_codec.other_sandbox_worker(source_worker)
            test.record("target_node", target_node)

    with failure_path(NO_PARENT):
        with test.phase(f"{NO_PARENT}: land the run-owned template on the target"):
            # With the source cordoned the create can only start on the
            # target, which pulls the template for it. Deleted once running:
            # the target keeps the template and no sandbox from it.
            template = test.sandbox_template_name()
            with restore.cordoned(source_worker):
                lander = test.sandboxes.create()
            landed = restore.current_placement(lander).node_name
            test.verify(
                landed == target_node,
                "the template's short-lived sandbox did not start on the target",
                target_node=target_node,
                landed=landed,
            )
            test.delete_sandbox(lander)
            test.wait_until_deleted(lander)
            test.suspend_codec.expect_template_present(target_node, template)

    with failure_path(CORRUPTED):
        with test.phase("corrupted stream: create a second sandbox beside the first"):
            # With the target cordoned the create can only land on the source.
            with restore.cordoned(target_node):
                corrupted = test.create_codec_sandbox(template=CORRUPTED_TEMPLATE)
            placed = corrupted.cross_node_restore.current_placement().node_name
            test.verify(
                placed == source_worker,
                "the second sandbox did not land on the first one's worker",
                source_worker=source_worker,
                placed=placed,
            )

    _run_paths(
        partial(_suspend, no_parent, NO_PARENT),
        partial(_suspend_and_corrupt, corrupted),
    )
    with restore.cordoned(source_worker):
        _run_paths(
            partial(_no_parent_restore_fails, no_parent, target_node),
            partial(_corrupted_restore_fails, corrupted, target_node),
        )


def _run_paths(no_parent, corrupted) -> None:
    """Run each path's step at once, each failure named for its path."""

    outcomes = run_concurrently([
        partial(_named, NO_PARENT, no_parent),
        partial(_named, CORRUPTED, corrupted),
    ])
    failure = primary_failure(outcomes)
    if failure is not None:
        raise failure


def _named(path: str, check) -> None:
    with failure_path(path):
        check()


def _suspend(sandbox: smoke.KindEcw, path: str) -> None:
    with sandbox.phase(f"{path}: suspend without naming a format"):
        sandbox.pause()

    with sandbox.phase(f"{path}: the suspend was sealed as btrfs-send-v1"):
        sandbox.suspend_codec.expect_suspend_codec()

    with sandbox.phase(f"{path}: wait until the durable snapshot is what a restore would select"):
        sandbox.cross_node_restore.wait_until_restore_portable()


def _suspend_and_corrupt(sandbox: smoke.KindEcw) -> None:
    _suspend(sandbox, CORRUPTED)
    with sandbox.phase(f"{CORRUPTED}: corrupt one byte of the durable stream"):
        sandbox.suspend_codec.corrupt_stream()


def _no_parent_restore_fails(sandbox: smoke.KindEcw, target_node: str) -> None:
    codec = sandbox.suspend_codec
    template = sandbox.sandbox_template_name()
    with sandbox.phase(f"{NO_PARENT}: withhold the parent's cluster storage, then evict it from the target"):
        # Withheld first, the order a prefetched template needs: a prefetch
        # tick could re-pull one removed while its storage is still listed.
        # Nothing prefetches this run-owned template, so, unlike the seed the
        # source scenario used, no prefetch tick meets its withheld storage;
        # only the restore below asks for it.
        codec.withhold_release_storage(template)
        codec.evict_template(target_node, template)
        since = codec.mark_since()

    with sandbox.phase(f"{NO_PARENT}: the restore fails at the client"):
        sandbox.record("no_parent_source_restore_error", codec.expect_reconnect_fails())

    with sandbox.phase(f"{NO_PARENT}: sbx-manager failed the restore at the template lookup"):
        # The parent lookup runs inside the rootfs pull stage (the template
        # is only a prerequisite of the receive), so that is the stage the
        # event names; the error kind is what says it was the lookup.
        failure = codec.expect_restore_failed(
            reason="pull_rootfs",
            error_kind="parent_template_lookup",
            since_time=since,
        )
        sandbox.record("no_parent_source_restore_failure", _failure_record(failure))

    with sandbox.phase(f"{NO_PARENT}: nothing was materialized on the target"):
        codec.expect_no_instance(target_node)
        codec.expect_template_absent(target_node, template)

    with sandbox.phase(f"{NO_PARENT}: delete the sandbox, then put the cluster's storage rows back"):
        codec.restore_release_storage()


def _corrupted_restore_fails(sandbox: smoke.KindEcw, target_node: str) -> None:
    codec = sandbox.suspend_codec
    since = codec.mark_since()
    with sandbox.phase(f"{CORRUPTED}: the restore fails at the client"):
        sandbox.record("corrupted_stream_restore_error", codec.expect_reconnect_fails())

    with sandbox.phase(f"{CORRUPTED}: sbx-manager failed the restore at the receive, per its own event"):
        # The stage names the pull; the error kind says it failed at
        # node-manager's btrfs receive, not at the parent-template lookup.
        failure = codec.expect_restore_failed(
            reason="pull_rootfs", error_kind="btrfs_receive", since_time=since
        )
        sandbox.record("corrupted_stream_restore_failure", _failure_record(failure))

    with sandbox.phase(f"{CORRUPTED}: no instance and no partial receive remain on the target"):
        codec.expect_no_instance(target_node)


def _failure_record(failure) -> dict[str, object]:
    return {
        "node": failure.node_name,
        "reason": failure.reason,
        "error_kind": failure.error_kind,
        "codec": failure.restore_codec,
    }
