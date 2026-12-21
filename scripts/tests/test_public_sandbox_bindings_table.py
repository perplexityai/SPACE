"""Schema, organization cascade and guarded rollback for the
public_sandbox_bindings table.

Each test migrates a fresh database up to just before this migration, records
the catalog, and applies the migration.
"""

from __future__ import annotations

import time
import unittest
import uuid
from concurrent.futures import Future, ThreadPoolExecutor

import psycopg
from firewall_rules_postgres import MIGRATIONS_DIR, apply_migrations, fresh_database
from psycopg import errors

VERSION = 20261221213419
UP = MIGRATIONS_DIR / f"{VERSION}_public_sandbox_bindings.up.sql"
DOWN = UP.with_name(UP.name.replace(".up.", ".down."))

TABLE = "public_sandbox_bindings"


class SandboxBindingsTableTest(unittest.TestCase):
    def setUp(self) -> None:
        self.url = fresh_database(self, before=VERSION)
        self.conn = psycopg.connect(self.url, autocommit=True)
        self.addCleanup(self.conn.close)

        self.before = self.catalog()
        self.assertNotIn(TABLE, self.before[0])
        apply_migrations(self.url, [UP])

    def catalog(self) -> tuple[object, ...]:
        """Every table and index in the public schema, every column, and every
        constraint, so that a change to another table shows up too."""
        return self.conn.execute(
            "SELECT"
            " (SELECT jsonb_object_agg(c.relname, c.relkind)"
            "  FROM pg_class c WHERE c.relnamespace = 'public'::regnamespace),"
            " (SELECT jsonb_agg(to_jsonb(col) ORDER BY table_name, ordinal_position)"
            "  FROM (SELECT table_name, ordinal_position, column_name, data_type,"
            "               is_nullable, column_default"
            "        FROM information_schema.columns"
            "        WHERE table_schema = 'public') col),"
            " (SELECT jsonb_object_agg(conrelid::regclass::text || '.' || conname,"
            "                          pg_get_constraintdef(oid))"
            "  FROM pg_constraint WHERE connamespace = 'public'::regnamespace)"
        ).fetchone()

    def insert_org(self) -> uuid.UUID:
        org = uuid.uuid4()
        self.conn.execute(
            "INSERT INTO organizations (id, name, slug) VALUES (%s, %s, %s)",
            (org, f"org-{org}", f"org-{org}"),
        )
        return org

    def bind(self, conn: psycopg.Connection, org: uuid.UUID, key: str) -> None:
        conn.execute(
            f"INSERT INTO {TABLE} (org_id, binding_key, request_fingerprint,"
            " operation_id, sandbox_id) VALUES (%s, %s, 'fingerprint', %s, %s)",
            (org, key, uuid.uuid4(), uuid.uuid4()),
        )

    def keys(self) -> list[tuple[uuid.UUID, str]]:
        return self.conn.execute(
            f"SELECT org_id, binding_key FROM {TABLE} ORDER BY binding_key"
        ).fetchall()

    def test_up_adds_only_the_table_keyed_by_organization_and_key(self) -> None:
        relations_before, columns_before, constraints_before = self.before
        relations, columns, constraints = self.catalog()

        added = {name: kind for name, kind in relations.items() if name not in relations_before}
        self.assertEqual(added, {TABLE: "r", f"{TABLE}_pkey": "i"})
        self.assertEqual(
            {name: kind for name, kind in relations.items() if name not in added},
            relations_before,
        )
        self.assertEqual(
            [column for column in columns if column["table_name"] != TABLE], columns_before
        )
        self.assertEqual(
            {
                name: definition
                for name, definition in constraints.items()
                if name not in constraints_before
            },
            {
                f"{TABLE}.{TABLE}_pkey": "PRIMARY KEY (org_id, binding_key)",
                f"{TABLE}.{TABLE}_org_id_fkey": (
                    "FOREIGN KEY (org_id) REFERENCES organizations(id) ON DELETE CASCADE"
                ),
            },
        )
        self.assertEqual(
            {
                name: definition
                for name, definition in constraints.items()
                if name in constraints_before
            },
            constraints_before,
        )

    def test_deleting_an_organization_deletes_only_its_keys(self) -> None:
        gone, kept = self.insert_org(), self.insert_org()
        self.bind(self.conn, gone, "shared-key")
        self.bind(self.conn, kept, "shared-key")
        # A key released before any create holds no create columns.
        self.conn.execute(
            f"INSERT INTO {TABLE} (org_id, binding_key, released_at)"
            " VALUES (%s, 'released', NOW())",
            (gone,),
        )

        self.conn.execute("DELETE FROM organizations WHERE id = %s", (gone,))

        self.assertEqual(self.keys(), [(kept, "shared-key")])

    def test_down_refuses_while_a_key_exists_and_restores_catalog(self) -> None:
        org = self.insert_org()
        self.bind(self.conn, org, "kept")

        # The first check answers before the down takes any lock: here another
        # session holds a lock that the down's LOCK TABLE would wait for.
        with psycopg.connect(self.url, autocommit=True) as other, other.transaction():
            other.execute("LOCK TABLE organizations IN ROW EXCLUSIVE MODE")
            with self.assertRaises(errors.ObjectInUse) as refusal:
                apply_migrations(self.url, [DOWN])
        self.assertIn("1 key row(s) exist", str(refusal.exception))
        self.assertEqual(self.keys(), [(org, "kept")])

        self.conn.execute(f"DELETE FROM {TABLE}")
        apply_migrations(self.url, [DOWN])
        self.assertEqual(self.catalog(), self.before)

        apply_migrations(self.url, [UP])
        self.assertEqual(self.keys(), [])

    def test_down_refuses_a_late_key_and_avoids_delete_deadlock(self) -> None:
        relations = self.conn.execute(
            "SELECT ARRAY['organizations'::regclass::oid, %s::regclass::oid]", (TABLE,)
        ).fetchone()[0]

        def wait_until_waiting(future: Future[None]) -> None:
            deadline = time.monotonic() + 5.0
            while (
                self.conn.execute(
                    "SELECT COUNT(*) FROM pg_locks WHERE relation = ANY(%s) AND NOT granted",
                    (relations,),
                ).fetchone()[0]
                == 0
            ):
                if future.done():
                    future.result()
                    self.fail("down migration finished without waiting on a lock")
                if time.monotonic() >= deadline:
                    self.fail("timed out waiting for down migration to block on a lock")
                time.sleep(0.01)

        def run_down_under_repeatable_read_default() -> None:
            opts = "-c default_transaction_isolation=repeatable\\ read"
            with (
                psycopg.connect(self.url, autocommit=True, options=opts) as c,
                c.transaction(),
            ):
                c.execute(DOWN.read_text())

        # A key committed after the down's first check, while the down waits
        # for its locks. The second check, under the locks, must see it, also
        # where the server's default isolation level would hide it.
        org = self.insert_org()
        with (
            psycopg.connect(self.url, autocommit=True) as writer,
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            with writer.transaction():
                self.bind(writer, org, "late")
                down = pool.submit(run_down_under_repeatable_read_default)
                wait_until_waiting(down)
            with self.assertRaises(errors.ObjectInUse) as caught:
                down.result(timeout=5.0)
            self.assertIn("1 key row(s) exist", str(caught.exception))
        self.assertEqual(self.keys(), [(org, "late")])
        self.conn.execute(f"DELETE FROM {TABLE}")

        # An organization's deletion deletes its keys here. The down locks
        # organizations before public_sandbox_bindings, so it waits for the
        # deletion rather than holding the lock that the deletion's cascade
        # needs.
        with (
            psycopg.connect(
                self.url, autocommit=True, options="-c lock_timeout=1500ms"
            ) as deleter,
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            with deleter.transaction():
                deleter.execute("SELECT 1 FROM organizations WHERE id = %s FOR UPDATE", (org,))
                down = pool.submit(apply_migrations, self.url, [DOWN])
                wait_until_waiting(down)
                deleter.execute("DELETE FROM organizations WHERE id = %s", (org,))
            down.result(timeout=5.0)
        self.assertEqual(self.catalog(), self.before)


if __name__ == "__main__":
    unittest.main()
