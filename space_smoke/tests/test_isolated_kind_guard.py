"""The isolated-Kind guard, through the admin operations it fences.

`KindHarness._require_isolated_kind` keeps the harness's privileged
operations off any cluster but an isolated local Kind one: the API must be on
loopback, and a named bench must be pinned to its live cluster's identity. A
passing bench run shows only that the guard let a run through, never that it
refuses; these cases show the refusals.
"""

from __future__ import annotations

import unittest
from typing import Any, cast
from unittest import mock
from urllib.error import URLError

from space_smoke.adapters import KindConfig, KindHarness
from space_smoke.capabilities import RuntimeEnvironmentSnapshot
from space_smoke.runtime import CommandResult, SmokeConfigurationError


# The refusal of each operation's own guard, by the action it names.
ADMIN_REQUEST_REFUSAL = "^admin smoke operations require the isolated local Kind API"
ADMIN_CALL_REFUSAL = "^admin API calls require the isolated local Kind API"


class _Kubectl:
    """A kubectl that answers every `get` with the cluster identity it holds."""

    def __init__(self, *, kube_system_uid: str = "") -> None:
        self.kube_system_uid = kube_system_uid

    def run(self, command, **_options) -> CommandResult:
        argv = tuple(command)
        if argv[5] == "get":
            return CommandResult(argv, 0, self.kube_system_uid, "")
        return CommandResult(argv, 0, "", "")


class TheGuardRefusesAnythingButAnIsolatedKind(unittest.TestCase):
    # A guard that lets a remote API through must fail here, never reach it.
    @mock.patch("space_smoke.adapters._URL_OPEN", side_effect=URLError("no request in a unit test"))
    @mock.patch(
        "space_smoke.adapters._open_with_deadline",
        side_effect=URLError("no login in a unit test"),
    )
    def test_the_route_is_refused_outside_the_local_kind_api(self, *_: object) -> None:
        harness = KindHarness(
            cast(Any, _Kubectl()),
            KindConfig(cluster="prod", api_url="https://space.example.com"),
        )
        with self.assertRaisesRegex(SmokeConfigurationError, ADMIN_REQUEST_REFUSAL):
            harness.admin_request("GET", "cluster")
        with self.assertRaisesRegex(SmokeConfigurationError, ADMIN_CALL_REFUSAL):
            harness.admin_nodes()
        # The `kind-space-local` context with a remote API. With `prod` alone a
        # broken URL check is still refused by the context check, with the
        # same message, so only this harness tells the two apart.
        harness = KindHarness(
            cast(Any, _Kubectl()), KindConfig(api_url="https://space.example.com")
        )
        with self.assertRaisesRegex(SmokeConfigurationError, ADMIN_REQUEST_REFUSAL):
            harness.admin_request("GET", "cluster")
        with self.assertRaisesRegex(SmokeConfigurationError, ADMIN_CALL_REFUSAL):
            harness.admin_nodes()

    def test_a_named_bench_runs_only_when_pinned_to_its_live_cluster(self) -> None:
        # A per-workspace bench's context is `kind-space-oss-<hash>`, not
        # `kind-space-local`. The harness's admin fixtures run there pinned to
        # the cluster's kube-system UID, and only while the live cluster still
        # carries it.
        uid = "00000000-0000-4000-8000-000000000001"

        def bench(pinned: str | None, live: str) -> KindHarness:
            harness = KindHarness(
                cast(Any, _Kubectl(kube_system_uid=live)),
                KindConfig(cluster="space-oss-0123456789"),
            )
            if pinned is None:
                harness.environment.pop("SPACE_SMOKE_KIND_CLUSTER_UID", None)
            else:
                harness.environment["SPACE_SMOKE_KIND_CLUSTER_UID"] = pinned
            harness.environment.pop("SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE", None)
            return harness

        # Each operation with the action its guard names and what refuses it
        # once the guard lets it through: `admin_request` reads only the token
        # file, and the other admin calls log in as the seeded root account,
        # here over a transport that fails. The action is matched because
        # that login runs the guard again, as `admin login`: a request path
        # that lost its own guard would otherwise still be refused.
        operations = {
            "admin_request": (
                lambda h: h.admin_request("GET", "cluster"),
                "admin smoke operations",
                "require a token file",
            ),
            "admin_nodes": (lambda h: h.admin_nodes(), "admin API calls", "kind admin login failed"),
            "upgrade_stopped_runtime": (
                lambda h: h.upgrade_stopped_runtime("00000000-0000-4000-8000-000000000002"),
                "stopped runtime upgrade trigger",
                "kind admin login failed",
            ),
            "set_runtime_environment_policy": (
                lambda h: h.set_runtime_environment_policy(
                    default="sha256:" + "0" * 64, states={}
                ),
                "runtime environment policy write",
                "without the caller's live mutation Lease",
            ),
            "await_restored_runtime_environment_workers": (
                lambda h: h.await_restored_runtime_environment_workers(
                    RuntimeEnvironmentSnapshot((), None, True, ())
                ),
                "runtime environment worker convergence",
                "without the caller's live mutation Lease",
            ),
        }
        with mock.patch(
            "space_smoke.adapters._open_with_deadline",
            side_effect=URLError("no login in a unit test"),
        ):
            for name, (operation, action, next_refusal) in operations.items():
                with self.subTest(name):
                    with self.assertRaisesRegex(
                        SmokeConfigurationError, f"^{action} require the isolated local Kind API"
                    ):
                        operation(bench(None, uid))
                    with self.assertRaisesRegex(
                        SmokeConfigurationError, f"^{action} refused a changed Kind cluster identity"
                    ):
                        operation(bench(uid, "a-recreated-cluster"))
                    # Pinned and matching: past the isolation check, refused
                    # only by the next guard.
                    with self.assertRaisesRegex(SmokeConfigurationError, next_refusal):
                        operation(bench(uid, uid))


if __name__ == "__main__":
    unittest.main()
