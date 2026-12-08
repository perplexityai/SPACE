"""Schema, check constraints, plain B-tree indexing, and guarded rollback for
sandbox_runtime_upgrade_dispatches.

Each test migrates a fresh database up to just before this migration, records
the catalog state, and applies the migration. Constraint refusals are checked by
constraint name so an unrelated constraint can't stand in for the new ones.
"""

from __future__ import annotations

import time
import unittest
import uuid
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import psycopg
from firewall_rules_postgres import MIGRATIONS_DIR, apply_migrations, fresh_database
from psycopg import errors

VERSION = 20261202192540
UP = MIGRATIONS_DIR / f"{VERSION}_sandbox_runtime_upgrade_dispatches.up.sql"
DOWN = UP.with_name(UP.name.replace(".up.", ".down."))

TABLE = "sandbox_runtime_upgrade_dispatches"
LOCAL_ORG = uuid.UUID("00000000-0000-0000-0000-000000000001")
SEED_USER = uuid.UUID(int=0x10)
DISPATCHED_AT = datetime(2026, 12, 1, 12, 0, 0, tzinfo=UTC)


def dispatch(sandbox_id: uuid.UUID, **overrides: object) -> dict[str, object]:
    return {
        "sandbox_id": sandbox_id,
        "operation_id": uuid.uuid4(),
        "attempt_id": "pod-uid-1",
        "node_id": uuid.uuid4(),
        "execution_generation": 3,
        "target_state": "started",
        "target_environment_ref": f"sha256:{'a' * 64}",
        "checkpoint_id": uuid.uuid4(),
        "dispatched_at": DISPATCHED_AT,
        "settled_at": None,
        **overrides,
    }


def insert_dispatch(conn: psycopg.Connection, row: dict[str, object]) -> None:
    columns = ", ".join(row)
    placeholders = ", ".join(["%s"] * len(row))
    conn.execute(
        f"INSERT INTO {TABLE} ({columns}) VALUES ({placeholders})", tuple(row.values())
    )


class SandboxRuntimeUpgradeDispatchesTest(unittest.TestCase):
    def setUp(self) -> None:
        self.url = fresh_database(self, before=VERSION)
        self.conn = psycopg.connect(self.url, autocommit=True)
        self.addCleanup(self.conn.close)

        present, *self.before = self.catalog()
        self.assertFalse(present)
        apply_migrations(self.url, [UP])
        self.sandbox = self.insert_sandbox()

    def catalog(self) -> tuple[object, ...]:
        return self.conn.execute(
            "SELECT"
            " to_regclass(%s) IS NOT NULL,"
            " (SELECT jsonb_object_agg(conname, pg_get_constraintdef(oid))"
            "  FROM pg_constraint WHERE conrelid = to_regclass(%s)),"
            " (SELECT jsonb_object_agg(c.relname, pg_get_indexdef(i.indexrelid))"
            "  FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid"
            "  WHERE i.indrelid = to_regclass(%s)),"
            " (SELECT jsonb_agg(conname ORDER BY conname)"
            "  FROM pg_constraint WHERE confrelid = 'sandboxes'::regclass)",
            (TABLE, TABLE, TABLE),
        ).fetchone()

    def insert_sandbox(self) -> uuid.UUID:
        sandbox = uuid.uuid4()
        self.conn.execute(
            "INSERT INTO sandboxes (id, user_id, org_id, lifecycle, network_policy_generation)"
            " VALUES (%s, %s, %s, 'restoring', 1)",
            (sandbox, SEED_USER, LOCAL_ORG),
        )
        return sandbox

    def assert_refused(self, constraint: str, **overrides: object) -> None:
        with (
            self.conn.transaction(force_rollback=True),
            self.assertRaises(errors.IntegrityError) as caught,
        ):
            insert_dispatch(self.conn, dispatch(self.sandbox, **overrides))
        self.assertEqual(caught.exception.diag.constraint_name, constraint, overrides)

    def test_schema_has_exact_columns_and_plain_btree_indexes(self) -> None:
        columns = self.conn.execute(
            "SELECT column_name, data_type, is_nullable"
            " FROM information_schema.columns"
            " WHERE table_schema = 'public' AND table_name = %s"
            " ORDER BY ordinal_position",
            (TABLE,),
        ).fetchall()
        self.assertEqual(
            columns,
            [
                ("sandbox_id", "uuid", "NO"),
                ("operation_id", "uuid", "NO"),
                ("attempt_id", "text", "NO"),
                ("node_id", "uuid", "NO"),
                ("execution_generation", "bigint", "YES"),
                ("target_state", "text", "NO"),
                ("target_environment_ref", "text", "NO"),
                ("checkpoint_id", "uuid", "YES"),
                ("disk_backup_owed", "boolean", "NO"),
                ("fence_epoch", "bigint", "NO"),
                ("dispatched_at", "timestamp with time zone", "NO"),
                ("settled_at", "timestamp with time zone", "YES"),
            ],
        )

        indexes = self.conn.execute(
            "SELECT c.relname, am.amname, i.indpred IS NOT NULL"
            " FROM pg_index i"
            " JOIN pg_class c ON c.oid = i.indexrelid"
            " JOIN pg_am am ON am.oid = c.relam"
            " WHERE i.indrelid = to_regclass(%s)"
            " ORDER BY c.relname",
            (TABLE,),
        ).fetchall()
        self.assertEqual(
            indexes,
            [
                (f"{TABLE}_node_settled_idx", "btree", False),
                (f"{TABLE}_pkey", "btree", False),
                (f"{TABLE}_settled_dispatched_idx", "btree", False),
            ],
        )

    def test_started_and_stopped_dispatches_across_kubernetes_and_direct(self) -> None:
        # Kubernetes activation upgrade from suspended: execution_generation and
        # checkpoint_id set, defaults fill disk_backup_owed=False and fence_epoch=0.
        insert_dispatch(self.conn, dispatch(self.sandbox))
        row_0 = self.conn.execute(
            f"SELECT execution_generation, target_state, disk_backup_owed, fence_epoch, settled_at"
            f" FROM {TABLE} WHERE sandbox_id = %s",
            (self.sandbox,),
        ).fetchone()
        self.assertEqual(row_0, (3, "started", False, 0, None))

        # Takeover abandons the unconfirmed operation on the worker, bumping
        # fence_epoch and settling the row; the next dispatch carries fence_epoch.
        abandoned_at = DISPATCHED_AT + timedelta(seconds=2)
        self.conn.execute(
            f"UPDATE {TABLE} SET settled_at = %s, fence_epoch = fence_epoch + 1"
            f" WHERE sandbox_id = %s",
            (abandoned_at, self.sandbox),
        )

        # Direct stay-stopped upgrade on the same sandbox: execution_generation
        # and checkpoint_id are NULL, disk_backup_owed tracks the owed backup.
        second_dispatched = abandoned_at + timedelta(seconds=5)
        direct_attempt = str(uuid.uuid4())
        direct_node = uuid.uuid4()
        self.conn.execute(
            f"UPDATE {TABLE}"
            f" SET operation_id = %s, attempt_id = %s, node_id = %s,"
            f"     execution_generation = NULL, target_state = 'stopped',"
            f"     checkpoint_id = NULL, disk_backup_owed = TRUE,"
            f"     dispatched_at = %s, settled_at = NULL"
            f" WHERE sandbox_id = %s",
            (
                uuid.uuid4(),
                direct_attempt,
                direct_node,
                second_dispatched,
                self.sandbox,
            ),
        )
        settled = second_dispatched + timedelta(seconds=3)
        self.conn.execute(
            f"UPDATE {TABLE} SET disk_backup_owed = FALSE, settled_at = %s"
            f" WHERE sandbox_id = %s",
            (settled, self.sandbox),
        )
        final_row = self.conn.execute(
            f"SELECT attempt_id, node_id, execution_generation, target_state,"
            f"       checkpoint_id, disk_backup_owed, fence_epoch, settled_at"
            f" FROM {TABLE} WHERE sandbox_id = %s",
            (self.sandbox,),
        ).fetchone()
        self.assertEqual(
            final_row,
            (direct_attempt, direct_node, None, "stopped", None, False, 1, settled),
        )

    def test_checks_refuse_malformed_dispatches(self) -> None:
        earlier = DISPATCHED_AT - timedelta(seconds=1)
        cases: list[tuple[str, dict[str, object]]] = [
            ("attempt_id", {"attempt_id": ""}),
            ("attempt_id", {"attempt_id": "   "}),
            ("attempt_id", {"attempt_id": " padded"}),
            ("attempt_id", {"attempt_id": "padded "}),
            ("attempt_id", {"attempt_id": "bad\nid"}),
            ("attempt_id", {"attempt_id": "x" * 257}),
            ("execution_generation", {"execution_generation": 0}),
            ("execution_generation", {"execution_generation": -1}),
            ("target_state", {"target_state": ""}),
            ("target_state", {"target_state": "running"}),
            ("target_state", {"target_state": "STARTED"}),
            ("target_environment_ref", {"target_environment_ref": "a" * 64}),
            ("target_environment_ref", {"target_environment_ref": "sha256:abc"}),
            (
                "target_environment_ref",
                {"target_environment_ref": f"sha256:{'A' * 64}"},
            ),
            ("fence_epoch", {"fence_epoch": -1}),
            ("settled_at", {"settled_at": earlier}),
        ]
        for column, overrides in cases:
            with self.subTest(column=column, overrides=overrides):
                self.assert_refused(f"{TABLE}_{column}_check", **overrides)

        with self.conn.transaction(force_rollback=True):
            insert_dispatch(
                self.conn,
                dispatch(
                    self.sandbox,
                    attempt_id="x" * 256,
                    execution_generation=None,
                    target_state="stopped",
                    target_environment_ref=f"blake3:{'f' * 64}",
                    checkpoint_id=None,
                    disk_backup_owed=True,
                    fence_epoch=0,
                    settled_at=DISPATCHED_AT,
                ),
            )

    def test_unknown_sandbox_is_refused_and_deletion_cascades(self) -> None:
        with self.assertRaises(errors.ForeignKeyViolation) as caught:
            insert_dispatch(self.conn, dispatch(uuid.uuid4()))
        self.assertEqual(
            caught.exception.diag.constraint_name, f"{TABLE}_sandbox_id_fkey"
        )

        insert_dispatch(self.conn, dispatch(self.sandbox))
        self.conn.execute("DELETE FROM sandboxes WHERE id = %s", (self.sandbox,))
        remaining = self.conn.execute(f"SELECT COUNT(*) FROM {TABLE}").fetchone()[0]
        self.assertEqual(remaining, 0)

    def test_down_refuses_unsettled_or_owed_backup_and_restores_catalog(self) -> None:
        other_sandbox = self.insert_sandbox()
        settled = DISPATCHED_AT + timedelta(seconds=1)

        insert_dispatch(self.conn, dispatch(self.sandbox))
        insert_dispatch(
            self.conn, dispatch(other_sandbox, settled_at=settled, fence_epoch=1)
        )

        # Pre-lock checks fail with ObjectInUse before touching sandboxes.
        with psycopg.connect(self.url, autocommit=True) as c, c.transaction():
            c.execute("LOCK TABLE sandboxes IN ROW EXCLUSIVE MODE")
            with self.assertRaises(errors.ObjectInUse) as unsettled_refusal:
                apply_migrations(self.url, [DOWN])
            self.assertIn(
                "1 unsettled and 0 backup-owed", str(unsettled_refusal.exception)
            )

            self.conn.execute(
                f"UPDATE {TABLE} SET settled_at = %s, disk_backup_owed = TRUE"
                f" WHERE sandbox_id = %s",
                (settled, self.sandbox),
            )
            with self.assertRaises(errors.ObjectInUse) as backup_refusal:
                apply_migrations(self.url, [DOWN])
            self.assertIn(
                "0 unsettled and 1 backup-owed", str(backup_refusal.exception)
            )
        self.assertTrue(self.catalog()[0])

        self.conn.execute(
            f"UPDATE {TABLE} SET disk_backup_owed = FALSE WHERE sandbox_id = %s",
            (self.sandbox,),
        )
        apply_migrations(self.url, [DOWN])
        self.assertEqual(self.catalog(), (False, *self.before))

        apply_migrations(self.url, [UP])
        self.assertTrue(self.catalog()[0])

    def test_down_refuses_concurrent_writes_and_avoids_delete_deadlock(self) -> None:
        dispatches_oid, sandboxes_oid = self.conn.execute(
            "SELECT %s::regclass::oid, 'sandboxes'::regclass::oid", (TABLE,)
        ).fetchone()

        def wait_until_waiting(future: Future[None], relation_oid: int) -> None:
            deadline = time.monotonic() + 5.0
            while (
                self.conn.execute(
                    "SELECT COUNT(*) FROM pg_locks WHERE relation = %s AND NOT granted",
                    (relation_oid,),
                ).fetchone()[0]
                == 0
            ):
                if future.done():
                    future.result()
                    self.fail("down migration finished without waiting on the lock")
                if time.monotonic() >= deadline:
                    self.fail("timed out waiting for down migration to block on lock")
                time.sleep(0.01)

        def run_down_under_repeatable_read_default() -> None:
            opts = "-c default_transaction_isolation=repeatable\\ read"
            with (
                psycopg.connect(self.url, autocommit=True, options=opts) as c,
                c.transaction(),
            ):
                c.execute(DOWN.read_text())

        with (
            psycopg.connect(self.url, autocommit=True) as writer,
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            with writer.transaction():
                insert_dispatch(writer, dispatch(self.sandbox))
                down = pool.submit(run_down_under_repeatable_read_default)
                wait_until_waiting(down, sandboxes_oid)
            with self.assertRaises(errors.ObjectInUse) as caught:
                down.result(timeout=5.0)
            self.assertIn("1 unsettled and 0 backup-owed", str(caught.exception))
        self.assertTrue(self.catalog()[0])

        self.conn.execute(
            f"UPDATE {TABLE} SET settled_at = %s WHERE sandbox_id = %s",
            (DISPATCHED_AT, self.sandbox),
        )
        with (
            psycopg.connect(self.url, autocommit=True) as writer,
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            with writer.transaction():
                writer.execute(
                    f"UPDATE {TABLE} SET disk_backup_owed = TRUE WHERE sandbox_id = %s",
                    (self.sandbox,),
                )
                down = pool.submit(run_down_under_repeatable_read_default)
                wait_until_waiting(down, dispatches_oid)
            with self.assertRaises(errors.ObjectInUse) as caught:
                down.result(timeout=5.0)
            self.assertIn("0 unsettled and 1 backup-owed", str(caught.exception))
        self.assertTrue(self.catalog()[0])

        self.conn.execute(
            f"UPDATE {TABLE} SET disk_backup_owed = FALSE WHERE sandbox_id = %s",
            (self.sandbox,),
        )
        with (
            psycopg.connect(
                self.url, autocommit=True, options="-c lock_timeout=1500ms"
            ) as deleter,
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            with deleter.transaction():
                deleter.execute(
                    "SELECT 1 FROM sandboxes WHERE id = %s FOR UPDATE", (self.sandbox,)
                )
                down = pool.submit(apply_migrations, self.url, [DOWN])
                wait_until_waiting(down, sandboxes_oid)
                deleter.execute("DELETE FROM sandboxes WHERE id = %s", (self.sandbox,))
            down.result(timeout=5.0)
        self.assertFalse(self.catalog()[0])


if __name__ == "__main__":
    unittest.main()
