"""Failure paths of the firewall rules Kind scenarios that a bench run never takes:
a node-manager watch that ends as its wait times out, and readbacks nft
answers only on a broken node.
"""

from __future__ import annotations

import json
import subprocess
import unittest
from types import SimpleNamespace
from typing import Any, cast

from space_smoke.adapters import NodeManagerWatch
from space_smoke.capabilities import FirewallRulesReadback, HeldProcesses
from space_smoke.firewall_rules import FirewallRulesAssertions, Pushed, Worker
from space_smoke.runtime import InconclusiveSmoke, InvariantViolation, ResourceScope, SmokeConfigurationError

ABSENT = "Error: No such file or directory\nlist table ip space_firewall_rules\n              ^^^^^^^^^^^^^^^^^^^^\n"


class _EndsAsItTimesOut:
    """A watch that stopped node-manager and exited just after `communicate` gave up on it."""

    def __init__(self, report: str) -> None:
        self.returncode: int | None = None
        self._report = report
        self._timed_out = False

    def communicate(self, timeout: float | None = None) -> tuple[str, str]:
        if not self._timed_out:
            self._timed_out = True
            self.returncode = 0
            raise subprocess.TimeoutExpired("docker", timeout or 0)
        return self._report, ""

    def poll(self) -> int | None:
        return self.returncode


class _Harness:
    def __init__(self) -> None:
        self.continued: list[HeldProcesses] = []

    def continue_held(self, held: HeldProcesses) -> None:
        self.continued.append(held)

    def _docker_exec(self, *_args: str) -> None:
        raise AssertionError("an ended watch needs no pkill")


class NodeManagerWatchTimeout(unittest.TestCase):
    def test_a_stop_reported_by_a_watch_that_ends_as_its_wait_times_out_is_continued(self) -> None:
        report = json.dumps({"main": 41, "stopped": [42, 41], "at": 1.5, "mode": "mid-pass"})
        harness = _Harness()
        watch = NodeManagerWatch(cast(Any, harness), "worker-a", cast(Any, _EndsAsItTimesOut(f"armed\n{report}\n")), "tag", 150)

        with self.assertRaises(SmokeConfigurationError):
            watch.wait()

        self.assertEqual([(h.node_name, h.pids) for h in harness.continued], [("worker-a", (42, 41))])


class _Fixture:
    def verify(self, condition: bool, message: str, **_evidence: object) -> None:
        if not condition:
            raise InvariantViolation(message)

    def record(self, _name: str, _value: object) -> None:
        pass


class _UnassignedWorker:
    """A worker with no assignment and no saved record, and what nft answered in the guest's namespace."""

    def __init__(self, readbacks: list[FirewallRulesReadback]) -> None:
        self.readbacks = readbacks

    def firewall_rules_assignment_recorded(self, _node_name: str) -> bool:
        return False

    def firewall_rules_readbacks(self, _node_name: str, _sandbox_id: str | None) -> list[FirewallRulesReadback]:
        return self.readbacks


class UncheckedLaunchReadback(unittest.TestCase):
    def held_ruleset(self, *readbacks: FirewallRulesReadback) -> str | None:
        firewall = FirewallRulesAssertions(
            cast(Any, _Fixture()), cast(Any, _UnassignedWorker(list(readbacks))), ResourceScope(), lambda: None
        )
        firewall.item = lambda _pushed, _worker: {"current_assignment": None}  # type: ignore[method-assign]
        revision = {"rules": [{"id": "r1", "all_of": []}]}
        pushed = Pushed(rollout_id="ro", revision_id="rev", review=None, revision=revision)
        guest = SimpleNamespace(sandbox=SimpleNamespace(sandbox_id="sbx_1"))
        return firewall.held_ruleset(pushed, cast(Any, guest), Worker("n1", "worker-a"))

    @staticmethod
    def readback(exit_code: int, stderr: str = "", stdout: str = "") -> FirewallRulesReadback:
        return FirewallRulesReadback(node_name="worker-a", netns="sns-1", exit_code=exit_code, stdout=stdout, stderr=stderr)

    def test_an_absent_table_or_an_empty_one_is_an_unchecked_launch(self) -> None:
        self.assertIsNone(self.held_ruleset(self.readback(1, ABSENT)))
        self.assertIsNone(self.held_ruleset(self.readback(0, stdout='{"nftables": []}')))

    def test_any_other_answer_is_inconclusive(self) -> None:
        other_table = ABSENT.replace("space_firewall_rules", "filter")
        for readback in (
            self.readback(1, other_table),
            self.readback(1, "Error: No such file or directory\n"),
            self.readback(1, "netlink: Error: cache initialization failed\n"),
            self.readback(0, stdout="not json"),
        ):
            with self.subTest(stderr=readback.stderr, stdout=readback.stdout), self.assertRaises(InconclusiveSmoke):
                self.held_ruleset(readback)

    def test_no_namespace_found_is_inconclusive(self) -> None:
        with self.assertRaises(InconclusiveSmoke):
            self.held_ruleset()


if __name__ == "__main__":
    unittest.main()
