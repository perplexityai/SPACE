#!/usr/bin/env python3
"""Default-off upgrade_on_restore_enabled column and its guarded rollback.

Each test migrates a fresh database up to just before this migration, gives the
seeded policy row a default environment, then applies the migration.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import time
import unittest
import uuid

import psycopg
from firewall_rules_postgres import MIGRATIONS_DIR, apply_migrations, fresh_database
from psycopg import errors
from psycopg.conninfo import make_conninfo

VERSION = 20261216182341
UP = MIGRATIONS_DIR / f"{VERSION}_runtime_environment_policy_upgrade_on_restore.up.sql"
DOWN = UP.with_name(UP.name.replace(".up.", ".down."))
ENV = "sha256:" + "a" * 64
SEED_USER = uuid.UUID(int=0x10)
REFUSAL = "runtime_environment_policy has upgrade_on_restore_enabled"


class RuntimeEnvironmentPolicyUpgradeOnRestoreTest(unittest.TestCase):
    def setUp(self) -> None:
        self.url = fresh_database(self, before=VERSION)
        self.conn = psycopg.connect(self.url, autocommit=True)
        self.addCleanup(self.conn.close)
        self.conn.execute(
            "INSERT INTO runtime_environment_states (environment_ref, state, reason)"
            " VALUES (%s, 'allowed', 'default env')",
            (ENV,),
        )
        self.conn.execute(
            "UPDATE runtime_environment_policy SET generation = 3,"
            " default_environment_ref = %s, legacy_unbound_allowed = TRUE,"
            " updated_by_user_id = %s, reason = 'set default'",
            (ENV, SEED_USER),
        )
        self.before = self.shape()
        apply_migrations(self.url, [UP])

    def shape(self) -> tuple:
        """The policy row without the new column, plus constraints, non-internal
        triggers, and per-column metadata on runtime_environment_policy."""
        return self.conn.execute(
            "SELECT"
            " (SELECT jsonb_agg(to_jsonb(p) - 'upgrade_on_restore_enabled')"
            "  FROM runtime_environment_policy p),"
            " (SELECT jsonb_object_agg(conname, pg_get_constraintdef(oid))"
            "  FROM pg_constraint WHERE conrelid = 'runtime_environment_policy'::regclass),"
            " (SELECT jsonb_object_agg(tgname, pg_get_triggerdef(oid))"
            "  FROM pg_trigger WHERE tgrelid = 'runtime_environment_policy'::regclass"
            "    AND NOT tgisinternal),"
            " (SELECT jsonb_object_agg(attname, jsonb_build_object("
            "    'type', format_type(atttypid, atttypmod), 'not_null', attnotnull,"
            "    'default', pg_get_expr(adbin, adrelid),"
            "    'comment', col_description(attrelid, attnum)))"
            "  FROM pg_attribute LEFT JOIN pg_attrdef ON adrelid = attrelid AND adnum = attnum"
            "  WHERE attrelid = 'runtime_environment_policy'::regclass"
            "    AND attnum > 0 AND NOT attisdropped)"
        ).fetchone()

    def column(self) -> tuple | None:
        return self.conn.execute(
            "SELECT format_type(atttypid, atttypmod), attnotnull,"
            " pg_get_expr(adbin, adrelid), col_description(attrelid, attnum), atthasmissing"
            " FROM pg_attribute LEFT JOIN pg_attrdef ON adrelid = attrelid AND adnum = attnum"
            " WHERE attrelid = 'runtime_environment_policy'::regclass"
            "   AND attname = 'upgrade_on_restore_enabled' AND NOT attisdropped"
        ).fetchone()

    def flag(self) -> list:
        return self.conn.execute(
            "SELECT upgrade_on_restore_enabled FROM runtime_environment_policy"
        ).fetchall()

    def set_flag(self, enabled: bool) -> None:
        self.conn.execute(
            "UPDATE runtime_environment_policy SET upgrade_on_restore_enabled = %s", (enabled,)
        )

    def test_existing_and_older_binary_rows_default_off(self) -> None:
        self.assertEqual(self.flag(), [(False,)])
        typ, not_null, default, comment, has_missing = self.column()
        self.assertEqual((typ, not_null, default), ("boolean", True, "false"))
        self.assertTrue(comment)
        # A constant default is catalog-only, so the existing row wasn't rewritten.
        self.assertTrue(has_missing)
        self.assertEqual(self.shape()[:3], self.before[:3])

        # An insert that leaves the column out, using the bootstrap seed's column list.
        self.conn.execute("DELETE FROM runtime_environment_policy")
        self.conn.execute(
            "INSERT INTO runtime_environment_policy"
            " (singleton, generation, default_environment_ref, legacy_unbound_allowed)"
            " VALUES (TRUE, 0, NULL, NULL)"
        )
        self.assertEqual(self.flag(), [(False,)])

        with self.assertRaises(errors.NotNullViolation) as caught:
            self.conn.execute(
                "UPDATE runtime_environment_policy SET upgrade_on_restore_enabled = NULL"
            )
        self.assertEqual(caught.exception.diag.column_name, "upgrade_on_restore_enabled")

    def test_rollback_refusal_and_restoration(self) -> None:
        # The pre-lock check refuses a committed enable and leaves the column in place.
        self.set_flag(True)
        with self.assertRaises(errors.RaiseException) as caught:
            apply_migrations(self.url, [DOWN])
        self.assertIn(REFUSAL, str(caught.exception))
        self.assertEqual(self.flag(), [(True,)])

        # Disabling permits rollback, which restores the previous shape, and the up reapplies off.
        self.set_flag(False)
        apply_migrations(self.url, [DOWN])
        self.assertIsNone(self.column())
        # Toggling the flag fired the set_updated_at trigger, so compare the row without it.
        rows, *rest = self.shape()
        before_rows, *before_rest = self.before
        self.assertEqual(
            [{k: v for k, v in r.items() if k != "updated_at"} for r in rows],
            [{k: v for k, v in r.items() if k != "updated_at"} for r in before_rows],
        )
        self.assertEqual(rest, before_rest)
        apply_migrations(self.url, [UP])
        self.assertEqual(self.flag(), [(False,)])

    def test_rollback_rechecks_an_enable_that_commits_while_it_waits(self) -> None:
        # The post-lock check catches an enable that commits while DOWN waits on LOCK TABLE,
        # even if the session's default_transaction_isolation is repeatable read.
        rr_url = make_conninfo(
            self.url,
            options=r"-c default_transaction_isolation=repeatable\ read",
        )
        policy_oid = self.conn.execute(
            "SELECT 'runtime_environment_policy'::regclass::oid"
        ).fetchone()[0]
        with psycopg.connect(self.url, autocommit=True) as other, ThreadPoolExecutor(max_workers=1) as pool:
            with other.transaction():
                other.execute(
                    "UPDATE runtime_environment_policy SET upgrade_on_restore_enabled = TRUE"
                )
                down_future = pool.submit(apply_migrations, rr_url, [DOWN])
                # DOWN's lock_timeout is 1s, so commit as soon as it's waiting.
                deadline = time.monotonic() + 0.8
                while (
                    self.conn.execute(
                        "SELECT 1 FROM pg_locks"
                        " WHERE relation = %s AND mode = 'AccessExclusiveLock' AND NOT granted",
                        (policy_oid,),
                    ).fetchone()
                    is None
                ):
                    if down_future.done():
                        down_future.result()
                    if time.monotonic() >= deadline:
                        self.fail("rollback never waited on ACCESS EXCLUSIVE")
                    time.sleep(0.01)
            with self.assertRaises(errors.RaiseException) as caught:
                down_future.result(timeout=5.0)
        self.assertIn(REFUSAL, str(caught.exception))
        self.assertEqual(self.flag(), [(True,)])
        self.assertIsNotNone(self.column())


class RuntimeEnvironmentPolicyFreshSeedTest(unittest.TestCase):
    def test_full_migration_seeds_off(self) -> None:
        url = fresh_database(self, before=VERSION + 1)
        with psycopg.connect(url, autocommit=True) as conn:
            self.assertEqual(
                conn.execute(
                    "SELECT singleton, generation, upgrade_on_restore_enabled"
                    " FROM runtime_environment_policy"
                ).fetchall(),
                [(True, 0, False)],
            )


if __name__ == "__main__":
    unittest.main()
