"""A cross-node restore cut off mid-download retries under a new scope and restores."""

import shlex

import space_smoke as smoke

PAYLOAD = "/var/tmp/space-smoke-interrupted-restore.bin"
# Incompressible bytes, so the rootfs stream is at least this long and a
# receiver that has read less can't have finished.
PAYLOAD_MIB = 64
MIN_PAYLOAD_MIB = 16


# A streamed restore has volume-manager pull the rootfs stream from object
# storage straight into node-manager's `btrfs receive`, under a transfer scope.
# When the caller goes away, volume-manager stops the transfer. The retry first
# cancels the old scope, and volume-manager can refuse a cancelled scope from
# then on, so a retry that reuses it can't finish.
#
# Forcing, kind-only: on the destination worker, replace sandbox-manager's pod so
# the kubelet restarts it without backoff, stop the receiver once it has read
# part of the stream, SIGKILL sandbox-manager, continue the receiver. The
# kubelet restarts sandbox-manager and the platform retries the restore.
# node-manager and volume-manager run throughout: a volume-manager restart would
# forget the cancelled scope and hide a retry that reuses it.
@smoke.scenario(
    "local.interrupted_streamed_restore_retries_with_new_scope",
    # The restore runs twice, with a sandbox-manager restart in between.
    sandbox=smoke.SandboxConfig(timeout=1200),
)
def interrupted_streamed_restore_retries_with_new_scope(test: smoke.KindEcw) -> None:
    """A cross-node restore whose sandbox-manager is killed partway through the
    streamed rootfs download retries under a new transfer scope, downloads the
    snapshot from object storage again, and wakes the sandbox with its data
    intact and no staging or scope row left on the worker."""

    codec = test.suspend_codec
    restore = test.cross_node_restore

    with test.phase("write an incompressible payload and record its digest"):
        free = test.run_command_when_ready("df -Pm /var/tmp | awk 'NR==2 {print $4}'")
        test.verify(
            free.exit_code == 0 and free.stdout.strip().isdigit(),
            "could not measure the guest's free space",
            command_stdout=free.stdout,
            command_stderr=free.stderr,
        )
        payload_mib = min(PAYLOAD_MIB, int(free.stdout.strip()) * 7 // 10)
        test.verify(
            payload_mib >= MIN_PAYLOAD_MIB,
            "the guest has too little free space for a payload to interrupt",
            free_mib=free.stdout.strip(),
        )
        test.record("payload_mib", payload_mib)
        written = test.run_command_when_ready(
            f"head -c {payload_mib}M /dev/urandom > {shlex.quote(PAYLOAD)} && sync "
            f"&& sha256sum {shlex.quote(PAYLOAD)} | cut -d' ' -f1",
            timeout=300,
        )
        test.verify(
            written.exit_code == 0 and len(written.stdout.strip()) == 64,
            "failed to write the payload before suspending the sandbox",
            command_stderr=written.stderr,
        )
        digest = written.stdout.strip()
        source = restore.current_placement()
        destination = codec.other_sandbox_worker(source.node_name)

    with test.phase("suspend and wait for the backup"):
        test.pause()
        restore.wait_until_restore_portable(timeout=900)
        codec.expect_streamed_upload(source.node_name)

    with restore.cordoned(source.node_name):
        with test.phase("kill sandbox-manager mid-download and let the restore retry"):
            with codec.interrupting_streamed_restore(destination, payload_bytes=payload_mib << 20):
                test.reconnect_by_id()

        with test.phase("the restore pulled its snapshot from object storage"):
            landed = restore.current_placement()
            test.verify(
                landed.node_name == destination,
                "the retry landed on a worker other than the one interrupted",
                landed=landed.node_name,
                destination=destination,
            )
            restore.expect_restored_from_object_storage(source=source, landed=landed)

    with test.phase("the payload survives the interrupted restore"):
        observed = test.run_command_when_ready(
            f"sha256sum {shlex.quote(PAYLOAD)} | cut -d' ' -f1", timeout=120
        )
        test.expect_command(observed, stdout=f"{digest}\n")

    with test.phase("no staging or scope row is left on the destination"):
        codec.expect_no_restore_remnants(destination)
