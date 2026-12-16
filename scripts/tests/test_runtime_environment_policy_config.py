#!/usr/bin/env python3
"""The runtime_environment_policy config column, its object CHECK, and its guarded rollback.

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
from psycopg.types.json import Jsonb

VERSION = 20261216182341
UP = MIGRATIONS_DIR / f"{VERSION}_runtime_environment_policy_config.up.sql"
DOWN = UP.with_name(UP.name.replace(".up.", ".down."))
ENV = "sha256:" + "a" * 64
SEED_USER = uuid.UUID(int=0x10)
CHECK = "runtime_environment_policy_config_is_object"
REFUSAL = "runtime_environment_policy config holds a non-default setting"


def without(mapping: dict, *keys: str) -> dict:
    return {k: v for k, v in mapping.items() if k not in keys}


class RuntimeEnvironmentPolicyConfigTest(unittest.TestCase):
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
        """The policy rows without config, plus constraints, non-internal
        triggers, and per-column metadata on runtime_environment_policy."""
        return self.conn.execute(
            "SELECT"
            " (SELECT jsonb_agg(to_jsonb(p) - 'config') FROM runtime_environment_policy p),"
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

    def assert_previous_shape(self) -> None:
        # Writing config fired the set_updated_at trigger, so compare the rows without it.
        rows, *rest = self.shape()
        before_rows, *before_rest = self.before
        self.assertEqual(
            [without(r, "updated_at") for r in rows],
            [without(r, "updated_at") for r in before_rows],
        )
        self.assertEqual(rest, before_rest)

    def column(self) -> tuple | None:
        return self.conn.execute(
            "SELECT format_type(atttypid, atttypmod), attnotnull,"
            " pg_get_expr(adbin, adrelid), col_description(attrelid, attnum), atthasmissing"
            " FROM pg_attribute LEFT JOIN pg_attrdef ON adrelid = attrelid AND adnum = attnum"
            " WHERE attrelid = 'runtime_environment_policy'::regclass"
            "   AND attname = 'config' AND NOT attisdropped"
        ).fetchone()

    def config(self) -> list:
        return self.conn.execute(
            "SELECT config FROM runtime_environment_policy"
        ).fetchall()

    def set_config(self, value: object) -> None:
        self.conn.execute(
            "UPDATE runtime_environment_policy SET config = %s", (Jsonb(value),)
        )

    def test_existing_and_older_binary_rows_default_to_an_empty_object(self) -> None:
        self.assertEqual(self.config(), [({},)])
        typ, not_null, default, comment, has_missing = self.column()
        self.assertEqual((typ, not_null, default), ("jsonb", True, "'{}'::jsonb"))
        self.assertTrue(comment)
        # A constant default is catalog-only, so the existing row wasn't rewritten.
        self.assertTrue(has_missing)
        rows, constraints, triggers, columns = self.shape()
        before_rows, before_constraints, before_triggers, before_columns = self.before
        self.assertEqual(rows, before_rows)
        self.assertEqual(without(constraints, CHECK), before_constraints)
        self.assertEqual(
            constraints[CHECK], "CHECK ((jsonb_typeof(config) = 'object'::text))"
        )
        self.assertEqual(triggers, before_triggers)
        self.assertEqual(without(columns, "config"), before_columns)

        # An insert that leaves the column out, using the bootstrap seed's column list.
        self.conn.execute("DELETE FROM runtime_environment_policy")
        self.conn.execute(
            "INSERT INTO runtime_environment_policy"
            " (singleton, generation, default_environment_ref, legacy_unbound_allowed)"
            " VALUES (TRUE, 0, NULL, NULL)"
        )
        self.assertEqual(self.config(), [({},)])

    def test_config_must_be_a_non_null_object(self) -> None:
        with self.assertRaises(errors.NotNullViolation) as caught:
            self.conn.execute("UPDATE runtime_environment_policy SET config = NULL")
        self.assertEqual(caught.exception.diag.column_name, "config")

        for value in ([], [{"upgrade_on_restore_enabled": True}], 1, "on", True, None):
            with self.subTest(value=value):
                with self.assertRaises(errors.CheckViolation) as caught:
                    self.set_config(value)
                self.assertEqual(caught.exception.diag.constraint_name, CHECK)
                self.assertEqual(self.config(), [({},)])

        # Any object is accepted, including keys no binary knows yet.
        value = {"upgrade_on_restore_enabled": True, "future_setting": {"n": 1}}
        self.set_config(value)
        self.assertEqual(self.config(), [(value,)])

    def test_rollback_refuses_non_default_settings_and_restores_the_previous_shape(
        self,
    ) -> None:
        for value in (
            {"upgrade_on_restore_enabled": True},
            {"upgrade_on_restore_enabled": False, "future_setting": 1},
            {"future_setting": False},
        ):
            with self.subTest(value=value):
                self.set_config(value)
                # Another session holding ACCESS SHARE makes the LOCK TABLE wait, so a
                # refusal raised here comes from the check before the lock.
                with psycopg.connect(self.url) as reader:
                    reader.execute(
                        "SELECT 1 FROM runtime_environment_policy"
                    ).fetchall()
                    with self.assertRaises(errors.RaiseException) as caught:
                        apply_migrations(self.url, [DOWN])
                    self.assertIn(REFUSAL, str(caught.exception))
                    reader.rollback()
                self.assertEqual(self.config(), [(value,)])
                self.assertIsNotNone(self.column())

        # A config holding only defaults may be rolled back, and the down/up pair round-trips.
        for value in ({"upgrade_on_restore_enabled": False}, {}):
            with self.subTest(value=value):
                self.set_config(value)
                apply_migrations(self.url, [DOWN])
                self.assertIsNone(self.column())
                self.assert_previous_shape()
                apply_migrations(self.url, [UP])
                self.assertEqual(self.config(), [({},)])

    def test_rollback_rechecks_a_setting_that_commits_while_it_waits(self) -> None:
        # The post-lock check catches a setting that commits while DOWN waits on LOCK TABLE,
        # even if the session's default_transaction_isolation is repeatable read.
        rr_url = make_conninfo(
            self.url,
            options=r"-c default_transaction_isolation=repeatable\ read",
        )
        policy_oid = self.conn.execute(
            "SELECT 'runtime_environment_policy'::regclass::oid"
        ).fetchone()[0]
        with (
            psycopg.connect(self.url, autocommit=True) as other,
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            with other.transaction():
                other.execute(
                    "UPDATE runtime_environment_policy"
                    " SET config = jsonb_set(config, '{upgrade_on_restore_enabled}', 'true')"
                )
                down_future = pool.submit(apply_migrations, rr_url, [DOWN])
                # Commit as soon as DOWN is waiting. A lock_timeout before then surfaces
                # through down_future, so this deadline only bounds detecting the wait.
                deadline = time.monotonic() + 5.0
                while (
                    self.conn.execute(
                        "SELECT 1 FROM pg_locks"
                        " WHERE database = (SELECT oid FROM pg_database"
                        "                    WHERE datname = current_database())"
                        "   AND relation = %s AND mode = 'AccessExclusiveLock' AND NOT granted",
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
        self.assertEqual(self.config(), [({"upgrade_on_restore_enabled": True},)])
        self.assertIsNotNone(self.column())


class RuntimeEnvironmentPolicyConfigFreshSeedTest(unittest.TestCase):
    def test_full_migration_seeds_an_empty_object(self) -> None:
        url = fresh_database(self, before=VERSION + 1)
        with psycopg.connect(url, autocommit=True) as conn:
            self.assertEqual(
                conn.execute(
                    "SELECT singleton, generation, config FROM runtime_environment_policy"
                ).fetchall(),
                [(True, 0, {})],
            )


if __name__ == "__main__":
    unittest.main()
