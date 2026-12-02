#!/usr/bin/env python3
"""A node's firewall rules observation can keep an informational orphan count.

Each test applies the db/postgres up migrations before this one to a new
database, seeds an observation with accepted evidence, then applies it.
Refusals are checked by constraint name, so an unrelated constraint can't
stand in for the new one.
"""

from __future__ import annotations

import unittest
import uuid

import psycopg
from firewall_rules_postgres import MIGRATIONS_DIR, apply_migrations, fresh_database
from psycopg import errors

VERSION = 20261202214221
UP = MIGRATIONS_DIR / f"{VERSION}_firewall_rules_node_observations_orphans.up.sql"
DOWN = UP.with_name(UP.name.replace(".up.", ".down."))
ORPHANS_CHECK = "firewall_rules_node_observations_orphans_check"
SCANNED_AT = "2026-12-02 12:00:00.123+00"


class NodeObservationOrphansTest(unittest.TestCase):
    def setUp(self) -> None:
        self.url = fresh_database(self, before=VERSION)
        self.conn = psycopg.connect(self.url, autocommit=True)
        self.addCleanup(self.conn.close)

        self.node = uuid.uuid4()
        self.conn.execute(
            "INSERT INTO firewall_rules_node_observations (node_id, manager_epoch,"
            " accepted_round, accepted_round_issued_at, accepted_report)"
            " VALUES (%s, 1, 6, %s, '{\"seen\": true}')",
            (self.node, SCANNED_AT),
        )
        self.before = self.state()
        apply_migrations(self.url, [UP])

    def state(self) -> tuple:
        """The observation rows without the new columns or update times, and
        the observation constraints."""
        return self.conn.execute(
            "SELECT"
            " (SELECT jsonb_agg(to_jsonb(o) - 'orphan_count' - 'orphan_scan_started_at'"
            "                   - 'updated_at' ORDER BY node_id)"
            "  FROM firewall_rules_node_observations o),"
            " (SELECT jsonb_object_agg(conname, pg_get_constraintdef(oid))"
            "  FROM pg_constraint"
            "  WHERE conrelid = 'firewall_rules_node_observations'::regclass)"
        ).fetchone()

    def orphans(self) -> tuple:
        return self.conn.execute(
            "SELECT orphan_count, orphan_scan_started_at"
            " FROM firewall_rules_node_observations WHERE node_id = %s",
            (self.node,),
        ).fetchone()

    def set_orphans(self, count: int | None, scanned_at: str | None) -> None:
        """Set the node's count and roll it back."""
        with self.conn.transaction(force_rollback=True):
            self.conn.execute(
                "UPDATE firewall_rules_node_observations"
                " SET orphan_count = %s, orphan_scan_started_at = %s::timestamptz"
                " WHERE node_id = %s",
                (count, scanned_at, self.node),
            )

    def test_existing_rows_read_unknown_and_only_a_whole_count_is_kept(self) -> None:
        """Catches a backfilled count or a changed row, and a CHECK that admits
        half a count, a negative one or an infinite scan time, or refuses 0."""
        self.assertEqual(self.state()[0], self.before[0])
        self.assertEqual(self.orphans(), (None, None))

        for case, args in {
            "unknown": (None, None),
            "none found": (0, SCANNED_AT),
            "some found": (3, SCANNED_AT),
        }.items():
            with self.subTest(case):
                self.set_orphans(*args)
        for case, args in {
            "count without a time": (3, None),
            "time without a count": (None, SCANNED_AT),
            "negative count": (-1, SCANNED_AT),
            "infinite time": (3, "infinity"),
        }.items():
            with self.subTest(case), self.assertRaises(errors.CheckViolation) as caught:
                self.set_orphans(*args)
            self.assertEqual(caught.exception.diag.constraint_name, ORPHANS_CHECK, case)

    def test_down_restores_the_previous_shape(self) -> None:
        """Catches a down that leaves a column or the constraint behind, or
        changes another row, column or constraint."""
        self.conn.execute(
            "UPDATE firewall_rules_node_observations"
            " SET orphan_count = 3, orphan_scan_started_at = %s WHERE node_id = %s",
            (SCANNED_AT, self.node),
        )
        apply_migrations(self.url, [DOWN])
        self.assertEqual(self.state(), self.before)

        apply_migrations(self.url, [UP])
        self.assertEqual(self.orphans(), (None, None))


if __name__ == "__main__":
    unittest.main()
