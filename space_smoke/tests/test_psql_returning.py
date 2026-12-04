"""psql's `RETURNING` output as the harness reads it.

Under `-tA` psql still prints a DML statement's command tag after the
returned rows, and a statement that matched nothing prints the tag alone, so
a reader that takes the output whole reads `UPDATE 0` as a row.
"""

from __future__ import annotations

import unittest
from typing import Any, cast

from space_smoke.adapters import KindConfig, KindHarness
from space_smoke.capabilities import SnapshotRecord
from space_smoke.runtime import CommandResult

NODE_ID = "018f2b41-7c22-7bb2-9f2a-0c9a1d5f4e11"
SANDBOX_ID = "018f2b41-7c22-7bb2-9f2a-0c9a1d5f4e22"
SNAPSHOT_ID = "018f2b41-7c22-7bb2-9f2a-0c9a1d5f4e33"
ARTIFACT_ID = "018f2b41-7c22-7bb2-9f2a-0c9a1d5f4e44"


class PsqlOutputIsParsedTheWayPsqlWritesIt(unittest.TestCase):
    """The shape the fakes must keep matching, pinned against real output.

    The cases below are transcribed from `psql -U spaceuser -d spacedb -tA`
    on the kind Postgres.
    """

    def test_a_returned_row_is_read_without_its_command_tag(self) -> None:
        self.assertEqual(
            KindHarness._returned_value(f"{SANDBOX_ID}\nINSERT 0 1\n"), SANDBOX_ID
        )
        self.assertEqual(
            KindHarness._returned_value(f"{NODE_ID}\nUPDATE 1\n"), NODE_ID
        )

    def test_a_statement_that_matched_nothing_reads_as_no_rows(self) -> None:
        # The tag alone. Returning it as a value would turn "the guarded
        # UPDATE matched no row" into a successful write.
        self.assertEqual(KindHarness._returned_value("UPDATE 0\n"), "")
        self.assertEqual(KindHarness._returned_value("INSERT 0 0\n"), "")
        self.assertEqual(KindHarness._returned_value(""), "")

    def test_a_plain_select_has_no_tag_to_strip(self) -> None:
        # `-t` does suppress the footer for SELECT, so a lookup reads its row
        # directly; this pins that the tag stripping cannot eat it.
        self.assertEqual(KindHarness._returned_value(f"{NODE_ID}\n"), NODE_ID)


class _Psql:
    """A kubectl whose every `exec` answers with one scripted psql output."""

    def __init__(self, output: str) -> None:
        self.output = output

    def run(self, command, **_options) -> CommandResult:
        return CommandResult(tuple(command), 0, self.output, "")


def _harness(psql_output: str) -> KindHarness:
    return KindHarness(cast(Any, _Psql(psql_output)), KindConfig())


class GuardedFaultInjectionsReportAMissedRow(unittest.TestCase):
    """Each injection's guard can match nothing; its caller must hear so."""

    def test_the_current_artifact_pin_on_a_woken_sandbox_is_not_a_pin(self) -> None:
        record = SnapshotRecord(SNAPSHOT_ID, ARTIFACT_ID, "full", "s3://bucket/key", 1)
        self.assertFalse(_harness("UPDATE 0\n").pin_current_artifact(SANDBOX_ID, record))
        self.assertTrue(
            _harness(f"{SANDBOX_ID}\nUPDATE 1\n").pin_current_artifact(SANDBOX_ID, record)
        )

    def test_a_prune_claim_on_a_row_no_longer_ready_is_not_a_claim(self) -> None:
        self.assertFalse(_harness("UPDATE 0\n").mark_snapshot_deleting(SNAPSHOT_ID))
        self.assertTrue(
            _harness(f"{SNAPSHOT_ID}\nUPDATE 1\n").mark_snapshot_deleting(SNAPSHOT_ID)
        )


if __name__ == "__main__":
    unittest.main()
