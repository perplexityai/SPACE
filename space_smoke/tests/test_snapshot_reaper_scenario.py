"""Contracts of the snapshot-reaper scenario the bench cannot exercise.

The live run proves the reaper reclaims the fork's source artifact. One thing
a passing run would not catch: the snapshots-dir probe reading an exec failure
as "reaped". Two more the bench never exercises: fork-child cleanup
classifying a transient DELETE response as retryable (and the shared cleanup
policy actually retrying it), and an unreadable snapshots dir not reading as
"reaped".
"""

from __future__ import annotations

import io
import subprocess
import tempfile
from pathlib import Path
import types
import unittest
from email.message import Message
from unittest import mock
from urllib.error import HTTPError, URLError

from space_smoke.adapters import (
    EcwConfig,
    KindConfig,
    KindHarness,
    _SdkSandbox,
)
from space_smoke.capabilities import EcwSandboxBusy, EcwSandboxDeleteRetryable
from space_smoke.fixtures import (
    SANDBOX_CLEANUP_ATTEMPTS,
    SANDBOX_CLEANUP_BUSY_ATTEMPTS,
    SANDBOX_CLEANUP_BUSY_MAX_RETRY_SECONDS,
    retry_sandbox_delete,
    snapshot_reap_residue,
)
from space_smoke.runtime import CommandResult


class _RecordingKubectl:
    def __init__(self, *, exec_results=None, logs="") -> None:
        self.calls: list[tuple[str, ...]] = []
        self.exec_results = list(exec_results or [])
        self.logs = logs

    def run(self, command, **_options) -> CommandResult:
        argv = tuple(command)
        self.calls.append(argv)
        verb = argv[5]
        if verb == "exec" and self.exec_results:
            return self.exec_results.pop(0)
        if verb == "logs":
            return CommandResult(argv, 0, self.logs, "")
        if verb == "get":
            return CommandResult(argv, 0, "worker-1", "")
        return CommandResult(argv, 0, "", "")


class SnapshotDirProbeFailsClosed(unittest.TestCase):
    def test_directory_removed_between_probe_and_listing_is_reaped(self) -> None:
        sid = "01a0b0c9-b8a3-7473-9c12-3821a701bc28"
        for disappears in (False, True):
            with self.subTest(disappears=disappears), tempfile.TemporaryDirectory() as root:
                path = Path(root) / sid / "snapshots"
                path.mkdir(parents=True)
                harness = KindHarness(_RecordingKubectl(), KindConfig())

                def execute(node, script, **options):
                    # Reproduce the race deterministically at the actual ls call.
                    action = 'rmdir "$2";' if disappears else ""
                    completed = subprocess.run(
                        ["sh", "-c", f"ls() {{ {action} return 2; }}; {script}"],
                        capture_output=True, text=True, check=False,
                    )
                    return CommandResult(("sh",), completed.returncode, completed.stdout, completed.stderr)

                with mock.patch("space_smoke.adapters.SANDBOX_CACHE_ROOT", root), mock.patch.object(
                    harness, "_node_shell_exec", side_effect=execute,
                ):
                    if disappears:
                        self.assertEqual(harness.sandbox_snapshot_dirs("worker", sid), ())
                    else:
                        with self.assertRaises(RuntimeError):
                            harness.sandbox_snapshot_dirs("worker", sid)

    def test_entries_none_unreadable_and_exec_failure(self) -> None:
        argv = ("kubectl",)
        kubectl = _RecordingKubectl(
            exec_results=[
                CommandResult(argv, 0, "d-1234\n", ""),
                CommandResult(argv, 0, "\n", ""),
                # `ls` exits 2 for an unreadable dir as well as a missing one;
                # only a truly absent path may read as "no snapshots".
                CommandResult(argv, 2, "", "ls: cannot open directory: Permission denied"),
                CommandResult(argv, 1, "", "error: unable to upgrade connection: pod does not exist"),
            ]
        )
        harness = KindHarness(kubectl, KindConfig())
        sid = "01a0b0c9-b8a3-7473-9c12-3821a701bc28"
        self.assertEqual(harness.sandbox_snapshot_dirs("p", sid), ("d-1234",))
        self.assertEqual(harness.sandbox_snapshot_dirs("p", sid), ())
        with self.assertRaisesRegex(RuntimeError, "Permission denied"):
            harness.sandbox_snapshot_dirs("p", sid)
        with self.assertRaises(RuntimeError):
            harness.sandbox_snapshot_dirs("p", sid)
        # The on-node script only lists a path that exists; anything else
        # `ls` says is propagated, not swallowed.
        script = next(call for call in kubectl.calls if call[5] == "exec")[-1]
        self.assertIn("if [ ! -e ", script)
        self.assertNotIn("2>/dev/null", script)


def _http_error(status: int, body: bytes = b"") -> HTTPError:
    return HTTPError("http://api/sandboxes/child", status, "status", Message(), io.BytesIO(body))


class ForkChildDeleteClassifiesLikeTheSdkPath(unittest.TestCase):
    def _sandbox(self) -> _SdkSandbox:
        return _SdkSandbox(
            types.SimpleNamespace(sandbox_id="parent"),
            EcwConfig(api_key="key", api_url="http://127.0.0.1:8080/"),
        )

    def test_not_found_is_already_gone(self) -> None:
        with mock.patch("space_smoke.adapters.urlopen", side_effect=_http_error(404)):
            self.assertIsNone(self._sandbox().delete_forked("child"))

    def test_busy_transient_and_transport_are_retryable(self) -> None:
        cases = [
            (_http_error(409, b'{"message":"lifecycle transition in flight"}'), EcwSandboxBusy),
            (_http_error(408), EcwSandboxDeleteRetryable),
            (_http_error(429), EcwSandboxDeleteRetryable),
            (_http_error(502), EcwSandboxDeleteRetryable),
            (_http_error(503), EcwSandboxDeleteRetryable),
            (_http_error(504), EcwSandboxDeleteRetryable),
            (URLError("connection refused"), EcwSandboxDeleteRetryable),
            (TimeoutError("timed out"), EcwSandboxDeleteRetryable),
        ]
        for failure, expected in cases:
            with self.subTest(failure=failure):
                with (
                    mock.patch("space_smoke.adapters.urlopen", side_effect=failure),
                    self.assertRaises(expected),
                ):
                    self._sandbox().delete_forked("child")

    def test_other_statuses_are_real_failures(self) -> None:
        with (
            mock.patch("space_smoke.adapters.urlopen", side_effect=_http_error(500, b"boom")),
            self.assertRaisesRegex(RuntimeError, "HTTP 500: boom") as caught,
        ):
            self._sandbox().delete_forked("child")
        self.assertNotIsInstance(caught.exception, EcwSandboxDeleteRetryable)


class SharedCleanupRetryPolicy(unittest.TestCase):
    def test_transient_then_success(self) -> None:
        outcomes = [EcwSandboxDeleteRetryable("503"), EcwSandboxBusy("409"), None]

        def delete() -> None:
            outcome = outcomes.pop(0)
            if outcome is not None:
                raise outcome

        with mock.patch("space_smoke.fixtures.time.sleep") as sleep:
            self.assertEqual(retry_sandbox_delete(delete), 3)
        self.assertEqual(sleep.call_count, 2)

    def test_exhausted_retries_raise_the_last_failure(self) -> None:
        calls = 0

        def delete() -> None:
            nonlocal calls
            calls += 1
            raise EcwSandboxDeleteRetryable(f"503 attempt {calls}")

        with (
            mock.patch("space_smoke.fixtures.time.sleep") as sleep,
            self.assertRaisesRegex(EcwSandboxDeleteRetryable, f"attempt {SANDBOX_CLEANUP_ATTEMPTS}$"),
        ):
            retry_sandbox_delete(delete)
        self.assertEqual(calls, SANDBOX_CLEANUP_ATTEMPTS)
        self.assertEqual(sleep.call_count, SANDBOX_CLEANUP_ATTEMPTS - 1)

    def test_non_retryable_failures_propagate_at_once(self) -> None:
        with (
            mock.patch("space_smoke.fixtures.time.sleep") as sleep,
            self.assertRaises(RuntimeError),
        ):
            retry_sandbox_delete(mock.Mock(side_effect=RuntimeError("HTTP 500")))
        sleep.assert_not_called()

    def test_busy_delete_backs_off_beyond_transient_window_and_succeeds(self) -> None:
        busy_count = SANDBOX_CLEANUP_ATTEMPTS + 2
        calls = 0

        def delete() -> None:
            nonlocal calls
            calls += 1
            if calls <= busy_count:
                raise EcwSandboxBusy(
                    f"409: sandbox has a suspend-snapshot upload in flight (attempt {calls})"
                )

        with mock.patch("space_smoke.fixtures.time.sleep") as sleep:
            self.assertEqual(retry_sandbox_delete(delete), busy_count + 1)

        delays = [call.args[0] for call in sleep.call_args_list]
        self.assertEqual(
            delays,
            [1.0, 2.0, 4.0] + [SANDBOX_CLEANUP_BUSY_MAX_RETRY_SECONDS] * (busy_count - 3),
        )

    def test_busy_delete_exhaustion_is_bounded_and_raises_last_busy(self) -> None:
        calls = 0

        def delete() -> None:
            nonlocal calls
            calls += 1
            raise EcwSandboxBusy(f"409 busy attempt {calls}")

        with (
            mock.patch("space_smoke.fixtures.time.sleep") as sleep,
            self.assertRaisesRegex(EcwSandboxBusy, f"attempt {SANDBOX_CLEANUP_BUSY_ATTEMPTS}$"),
        ):
            retry_sandbox_delete(delete)

        self.assertEqual(calls, SANDBOX_CLEANUP_BUSY_ATTEMPTS)
        self.assertEqual(sleep.call_count, SANDBOX_CLEANUP_BUSY_ATTEMPTS - 1)
        total_sleep = sum(call.args[0] for call in sleep.call_args_list)
        self.assertGreaterEqual(total_sleep, 60.0)

    def test_busy_delete_stops_when_cleanup_deadline_cannot_fit_backoff(self) -> None:
        for remaining in (0.0, 0.5):
            with self.subTest(remaining=remaining):
                with (
                    mock.patch("space_smoke.fixtures.cleanup_seconds_left", return_value=remaining),
                    mock.patch("space_smoke.fixtures.time.sleep") as sleep,
                    self.assertRaisesRegex(EcwSandboxBusy, "upload in flight"),
                ):
                    retry_sandbox_delete(mock.Mock(side_effect=EcwSandboxBusy("upload in flight")))
                sleep.assert_not_called()


class SnapshotReapResidue(unittest.TestCase):
    def test_original_names_and_staging_in_either_shape_are_residue(self) -> None:
        artifact = "01a0b0c9-b8a3-7473-9c12-3821a701bc28"
        before = ("d-operation-x-artifact",)
        self.assertEqual(snapshot_reap_residue(before, ("d-1m-kept",)), [])
        self.assertEqual(
            snapshot_reap_residue(
                before,
                (
                    "d-1m-kept",
                    "d-operation-x-artifact",
                    f".gc-pending-{artifact}",
                    f"d-operation-x-artifact.gc-pending-{artifact}",
                ),
            ),
            [
                f".gc-pending-{artifact}",
                "d-operation-x-artifact",
                f"d-operation-x-artifact.gc-pending-{artifact}",
            ],
        )


if __name__ == "__main__":
    unittest.main()
