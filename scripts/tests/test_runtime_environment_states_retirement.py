#!/usr/bin/env python3
"""Environment retirement columns, checks, rollback guard, and sort-key drop."""

from __future__ import annotations

from datetime import datetime, timezone
import unittest
import uuid

import psycopg
from firewall_rules_postgres import MIGRATIONS_DIR, apply_migrations, fresh_database
from psycopg import errors

RETIRE_VERSION = 20261209110344
RETIRE_UP = MIGRATIONS_DIR / f"{RETIRE_VERSION}_runtime_environment_states_retirement.up.sql"
RETIRE_DOWN = RETIRE_UP.with_name(RETIRE_UP.name.replace(".up.", ".down."))
DROP_KEY_UP = MIGRATIONS_DIR / "20261209110345_drop_node_runtime_installations_version_sort_key.up.sql"
DROP_KEY_DOWN = DROP_KEY_UP.with_name(DROP_KEY_UP.name.replace(".up.", ".down."))

LOCAL_ORG = uuid.UUID("00000000-0000-0000-0000-000000000001")
SEED_USER = uuid.UUID(int=0x10)
RETIRED_STATE_CHECK = "runtime_environment_states_retired_state_check"
RETIRED_METADATA_CHECK = "runtime_environment_states_retired_metadata_check"
RETIRED_USER_FKEY = "runtime_environment_states_retired_by_user_id_fkey"
PAST = datetime(2026, 12, 8, 12, 0, 0, tzinfo=timezone.utc)
RETIRE_AT = datetime(2026, 12, 8, 13, 0, 0, tzinfo=timezone.utc)


def env_ref(char: str) -> str:
    return f"sha256:{char * 64}"


class RuntimeEnvironmentStatesRetirementTest(unittest.TestCase):
    def setUp(self) -> None:
        self.url = fresh_database(self, before=RETIRE_VERSION)
        self.conn = psycopg.connect(self.url, autocommit=True)
        self.addCleanup(self.conn.close)

        self.blocked_env = env_ref("b")
        self.conn.execute(
            "INSERT INTO runtime_environment_states"
            " (environment_ref, state, updated_at, updated_by_user_id, reason,"
            "  memory_retired, memory_updated_at, memory_updated_by_user_id, memory_reason)"
            " VALUES (%s, 'blocked', %s, %s, 'blocked env', TRUE, %s, %s, 'mem retired')",
            (self.blocked_env, PAST, SEED_USER, PAST, SEED_USER),
        )
        apply_migrations(self.url, [RETIRE_UP])

    def probe_insert(
        self, state: str, memory_retired: bool, retired_at: datetime | None,
        retired_by: uuid.UUID | None, retired_reason: str | None,
    ) -> None:
        mem_at, mem_reason = (PAST, "mem retired") if memory_retired else (None, None)
        with self.conn.transaction(force_rollback=True):
            self.conn.execute(
                "INSERT INTO runtime_environment_states"
                " (environment_ref, state, reason, memory_retired, memory_updated_at,"
                "  memory_reason, retired_at, retired_by_user_id, retired_reason)"
                " VALUES (%s, %s, 'probe', %s, %s, %s, %s, %s, %s)",
                (env_ref("f"), state, memory_retired, mem_at, mem_reason, retired_at, retired_by, retired_reason),
            )

    def test_retirement_columns_constraints_and_trigger(self) -> None:
        row = self.conn.execute(
            "SELECT retired_at, retired_by_user_id, retired_reason"
            " FROM runtime_environment_states WHERE environment_ref = %s",
            (self.blocked_env,),
        ).fetchone()
        self.assertEqual(row, (None, None, None))

        validated = dict(
            self.conn.execute(
                "SELECT conname, convalidated FROM pg_constraint"
                " WHERE conrelid = 'runtime_environment_states'::regclass AND conname = ANY(%s)",
                ([RETIRED_USER_FKEY, RETIRED_STATE_CHECK, RETIRED_METADATA_CHECK],),
            ).fetchall()
        )
        self.assertEqual(
            validated,
            {RETIRED_USER_FKEY: False, RETIRED_STATE_CHECK: False, RETIRED_METADATA_CHECK: False},
        )
        with self.conn.transaction(force_rollback=True):
            for name in (RETIRED_USER_FKEY, RETIRED_STATE_CHECK, RETIRED_METADATA_CHECK):
                self.conn.execute(f"ALTER TABLE runtime_environment_states VALIDATE CONSTRAINT {name}")

        self.probe_insert("blocked", True, RETIRE_AT, SEED_USER, "eol")
        self.probe_insert("blocked", True, RETIRE_AT, None, "é" * 1024)

        invalid_checks = [
            ("retired while allowed", ("allowed", False, RETIRE_AT, SEED_USER, "eol"), RETIRED_STATE_CHECK),
            ("retired while deprecated", ("deprecated", True, RETIRE_AT, SEED_USER, "eol"), RETIRED_STATE_CHECK),
            ("retired while memory live", ("blocked", False, RETIRE_AT, SEED_USER, "eol"), RETIRED_STATE_CHECK),
            ("retired null reason", ("blocked", True, RETIRE_AT, SEED_USER, None), RETIRED_METADATA_CHECK),
            ("retired empty reason", ("blocked", True, RETIRE_AT, None, ""), RETIRED_METADATA_CHECK),
            ("retired overlong reason", ("blocked", True, RETIRE_AT, None, "x" * 1025), RETIRED_METADATA_CHECK),
            ("unretired stray actor", ("blocked", True, None, SEED_USER, None), RETIRED_METADATA_CHECK),
            ("unretired stray reason", ("blocked", True, None, None, "stray"), RETIRED_METADATA_CHECK),
        ]
        for case, args, expected in invalid_checks:
            with self.subTest(case), self.assertRaises(errors.CheckViolation) as caught:
                self.probe_insert(*args)
            self.assertEqual(caught.exception.diag.constraint_name, expected, case)

        with self.assertRaises(errors.ForeignKeyViolation) as fk_caught:
            self.probe_insert("blocked", True, RETIRE_AT, uuid.uuid4(), "unknown actor")
        self.assertEqual(fk_caught.exception.diag.constraint_name, RETIRED_USER_FKEY)

        actor = uuid.uuid4()
        self.conn.execute(
            "INSERT INTO users (id, email, password_hash, display_name, org_id, role)"
            " VALUES (%s, %s, 'test', 'test', %s, 'member')",
            (actor, f"{actor}@example.com", LOCAL_ORG),
        )
        self.conn.execute(
            "UPDATE runtime_environment_states"
            " SET retired_at = %s, retired_by_user_id = %s, retired_reason = 'eol'"
            " WHERE environment_ref = %s",
            (RETIRE_AT, actor, self.blocked_env),
        )
        self.conn.execute("DELETE FROM users WHERE id = %s", (actor,))
        updated_at, retired_by = self.conn.execute(
            "SELECT updated_at, retired_by_user_id FROM runtime_environment_states WHERE environment_ref = %s",
            (self.blocked_env,),
        ).fetchone()
        self.assertEqual((updated_at, retired_by), (PAST, None))

    def test_retirement_rollback_guard_and_clean_down(self) -> None:
        self.conn.execute(
            "UPDATE runtime_environment_states"
            " SET retired_at = %s, retired_by_user_id = %s, retired_reason = 'eol'"
            " WHERE environment_ref = %s",
            (RETIRE_AT, SEED_USER, self.blocked_env),
        )
        with self.assertRaises(errors.RaiseException) as caught:
            apply_migrations(self.url, [RETIRE_DOWN])
        self.assertIn("runtime_environment_states has retired environments", str(caught.exception))

        self.conn.execute(
            "UPDATE runtime_environment_states"
            " SET retired_at = NULL, retired_by_user_id = NULL, retired_reason = NULL"
            " WHERE environment_ref = %s",
            (self.blocked_env,),
        )
        apply_migrations(self.url, [RETIRE_DOWN])
        cols = self.conn.execute(
            "SELECT attname FROM pg_attribute"
            " WHERE attrelid = 'runtime_environment_states'::regclass"
            "   AND attname IN ('retired_at', 'retired_by_user_id', 'retired_reason') AND NOT attisdropped"
        ).fetchall()
        self.assertEqual(cols, [])
        apply_migrations(self.url, [RETIRE_UP])

    def test_drop_and_restore_node_runtime_installations_version_sort_key(self) -> None:
        def sort_key_state() -> tuple[bool, bool, str]:
            has_col = bool(
                self.conn.execute(
                    "SELECT 1 FROM pg_attribute"
                    " WHERE attrelid = 'node_runtime_installations'::regclass"
                    "   AND attname = 'version_sort_key' AND NOT attisdropped"
                ).fetchone()
            )
            has_idx = bool(
                self.conn.execute(
                    "SELECT 1 FROM pg_indexes"
                    " WHERE indexname = 'node_runtime_installations_runtime_version_sort_key_idx'"
                ).fetchone()
            )
            (comment,) = self.conn.execute(
                "SELECT col_description('runtime_environments'::regclass, attnum) FROM pg_attribute"
                " WHERE attrelid = 'runtime_environments'::regclass AND attname = 'version_sort_key'"
            ).fetchone()
            return has_col, has_idx, comment

        has_col, has_idx, comment_before = sort_key_state()
        self.assertEqual((has_col, has_idx), (True, True))
        self.assertIn("node_runtime_installations", comment_before)

        apply_migrations(self.url, [DROP_KEY_UP])
        has_col, has_idx, comment_after = sort_key_state()
        self.assertEqual((has_col, has_idx), (False, False))
        self.assertNotIn("node_runtime_installations", comment_after)

        apply_migrations(self.url, [DROP_KEY_DOWN])
        self.assertEqual(sort_key_state(), (True, True, comment_before))
        apply_migrations(self.url, [DROP_KEY_UP])


if __name__ == "__main__":
    unittest.main()
