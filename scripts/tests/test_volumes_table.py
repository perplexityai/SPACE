"""Schema, constraints, plain B-tree indexing and guarded rollback for the
volumes table.

Each test migrates a fresh database up to just before this migration, records
the catalog, and applies the migration. Refusals are checked by constraint or
column name, so an unrelated constraint can't stand in for the new ones.
"""

from __future__ import annotations

import time
import unittest
import uuid
from concurrent.futures import Future, ThreadPoolExecutor

import psycopg
from firewall_rules_postgres import MIGRATIONS_DIR, apply_migrations, fresh_database
from psycopg import errors

VERSION = 20261219075225
UP = MIGRATIONS_DIR / f"{VERSION}_volumes.up.sql"
DOWN = UP.with_name(UP.name.replace(".up.", ".down."))

TABLE = "volumes"
LOCAL_ORG = uuid.UUID("00000000-0000-0000-0000-000000000001")
SEED_USER = uuid.UUID(int=0x10)
# MAX_VOLUME_MIB in crates/l20_domain/public/api/src/limits.rs, 512 GiB.
MAX_LIMIT_MIB = 524288


def volume(**overrides: object) -> dict[str, object]:
    return {
        "id": uuid.uuid4(),
        "org_id": LOCAL_ORG,
        "user_id": SEED_USER,
        "limit_mib": 1024,
        **overrides,
    }


def insert_volume(conn: psycopg.Connection, row: dict[str, object]) -> None:
    columns = ", ".join(row)
    placeholders = ", ".join(["%s"] * len(row))
    conn.execute(
        f"INSERT INTO {TABLE} ({columns}) VALUES ({placeholders})", tuple(row.values())
    )


class VolumesTableTest(unittest.TestCase):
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

    def row_count(self) -> int:
        return self.conn.execute(f"SELECT COUNT(*) FROM {TABLE}").fetchone()[0]

    def assert_refused(self, constraint: str, **overrides: object) -> None:
        with (
            self.conn.transaction(force_rollback=True),
            self.assertRaises(errors.IntegrityError) as caught,
        ):
            insert_volume(self.conn, volume(**overrides))
        self.assertEqual(caught.exception.diag.constraint_name, constraint, overrides)
        self.assertEqual(self.row_count(), 0, overrides)

    def test_up_adds_only_the_volumes_table_and_its_indexes(self) -> None:
        relations_before, columns_before, constraints_before = self.before
        relations, columns, constraints = self.catalog()

        added = {name: kind for name, kind in relations.items() if name not in relations_before}
        self.assertEqual(
            added,
            {
                TABLE: "r",
                f"{TABLE}_pkey": "i",
                f"{TABLE}_id_org_id_key": "i",
                f"{TABLE}_org_id_idx": "i",
                f"{TABLE}_user_id_idx": "i",
            },
        )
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
                if not name.startswith(f"{TABLE}.")
            },
            constraints_before,
        )

    def test_schema_has_exact_columns_constraints_and_plain_btree_indexes(self) -> None:
        columns = self.conn.execute(
            "SELECT column_name, data_type, is_nullable, column_default"
            " FROM information_schema.columns"
            " WHERE table_schema = 'public' AND table_name = %s"
            " ORDER BY ordinal_position",
            (TABLE,),
        ).fetchall()
        self.assertEqual(
            columns,
            [
                ("id", "uuid", "NO", None),
                ("org_id", "uuid", "NO", None),
                ("user_id", "uuid", "NO", None),
                ("tenant_id", "uuid", "YES", None),
                ("created_by", "text", "YES", None),
                ("limit_mib", "bigint", "NO", None),
                ("created_at", "timestamp with time zone", "NO", "now()"),
            ],
        )

        constraints = dict(
            self.conn.execute(
                "SELECT conname, pg_get_constraintdef(oid)"
                " FROM pg_constraint WHERE conrelid = to_regclass(%s)"
                # PostgreSQL 18 also lists each NOT NULL column here.
                " AND contype <> 'n'",
                (TABLE,),
            ).fetchall()
        )
        self.assertEqual(
            constraints,
            {
                f"{TABLE}_pkey": "PRIMARY KEY (id)",
                f"{TABLE}_id_org_id_key": "UNIQUE (id, org_id)",
                f"{TABLE}_org_id_fkey": "FOREIGN KEY (org_id) REFERENCES organizations(id)",
                f"{TABLE}_user_id_fkey": "FOREIGN KEY (user_id) REFERENCES users(id)",
                f"{TABLE}_limit_mib_check": (
                    f"CHECK (((limit_mib >= 1) AND (limit_mib <= {MAX_LIMIT_MIB})))"
                ),
            },
        )

        # No ON DELETE or ON UPDATE action ('a'), as sandboxes' foreign keys to
        # the same two tables.
        actions = self.conn.execute(
            "SELECT conrelid::regclass::text, conname, confdeltype, confupdtype"
            " FROM pg_constraint"
            " WHERE contype = 'f' AND conrelid IN (%s::regclass, 'sandboxes'::regclass)"
            " AND confrelid IN ('organizations'::regclass, 'users'::regclass)"
            " ORDER BY 1, 2",
            (TABLE,),
        ).fetchall()
        self.assertEqual(
            actions,
            [
                ("sandboxes", "sandboxes_org_id_fkey", "a", "a"),
                ("sandboxes", "sandboxes_user_id_fkey", "a", "a"),
                (TABLE, f"{TABLE}_org_id_fkey", "a", "a"),
                (TABLE, f"{TABLE}_user_id_fkey", "a", "a"),
            ],
        )

        indexes = self.conn.execute(
            "SELECT c.relname, am.amname, i.indisunique, i.indpred IS NOT NULL,"
            "       pg_get_indexdef(i.indexrelid)"
            " FROM pg_index i"
            " JOIN pg_class c ON c.oid = i.indexrelid"
            " JOIN pg_am am ON am.oid = c.relam"
            " WHERE i.indrelid = to_regclass(%s)"
            " ORDER BY c.relname",
            (TABLE,),
        ).fetchall()
        on = f"ON public.{TABLE} USING btree"
        key, pkey = f"{TABLE}_id_org_id_key", f"{TABLE}_pkey"
        org_idx, user_idx = f"{TABLE}_org_id_idx", f"{TABLE}_user_id_idx"
        self.assertEqual(
            indexes,
            [
                (key, "btree", True, False, f"CREATE UNIQUE INDEX {key} {on} (id, org_id)"),
                (org_idx, "btree", False, False, f"CREATE INDEX {org_idx} {on} (org_id)"),
                (pkey, "btree", True, False, f"CREATE UNIQUE INDEX {pkey} {on} (id)"),
                (user_idx, "btree", False, False, f"CREATE INDEX {user_idx} {on} (user_id)"),
            ],
        )

    def test_row_keeps_every_column_and_optional_ones_default_to_null(self) -> None:
        tenant = uuid.uuid4()
        full = volume(tenant_id=tenant, created_by="subject-1", limit_mib=2048)
        bare = volume()
        with self.conn.transaction():
            insert_volume(self.conn, full)
            insert_volume(self.conn, bare)
            inserted_at = self.conn.execute("SELECT now()").fetchone()[0]

        rows = {
            row[0]: row[1:]
            for row in self.conn.execute(
                f"SELECT id, org_id, user_id, tenant_id, created_by, limit_mib, created_at"
                f" FROM {TABLE}"
            ).fetchall()
        }
        self.assertEqual(
            rows,
            {
                full["id"]: (LOCAL_ORG, SEED_USER, tenant, "subject-1", 2048, inserted_at),
                bare["id"]: (LOCAL_ORG, SEED_USER, None, None, 1024, inserted_at),
            },
        )

    def test_required_columns_have_no_default(self) -> None:
        for column in ("id", "org_id", "user_id", "limit_mib"):
            row = volume()
            del row[column]
            with (
                self.subTest(column=column),
                self.conn.transaction(force_rollback=True),
                self.assertRaises(errors.NotNullViolation) as caught,
            ):
                insert_volume(self.conn, row)
            self.assertEqual(caught.exception.diag.column_name, column)
        self.assertEqual(self.row_count(), 0)

    def test_limit_mib_check_accepts_1_to_524288_and_refuses_outside(self) -> None:
        for limit in (-1, 0, MAX_LIMIT_MIB + 1):
            self.assert_refused(f"{TABLE}_limit_mib_check", limit_mib=limit)

        insert_volume(self.conn, volume(limit_mib=1))
        insert_volume(self.conn, volume(limit_mib=MAX_LIMIT_MIB))
        limits = self.conn.execute(
            f"SELECT limit_mib FROM {TABLE} ORDER BY limit_mib"
        ).fetchall()
        self.assertEqual(limits, [(1,), (MAX_LIMIT_MIB,)])

    def test_id_is_unique_and_id_with_org_is_a_foreign_key_target(self) -> None:
        other_org = self.insert_org()
        first = volume()
        insert_volume(self.conn, first)
        with self.assertRaises(errors.UniqueViolation) as caught:
            insert_volume(self.conn, volume(id=first["id"], org_id=other_org))
        self.assertEqual(caught.exception.diag.constraint_name, f"{TABLE}_pkey")
        self.assertEqual(self.row_count(), 1)

        # What UNIQUE (id, org_id) is for: a later table can reference a volume
        # together with its organization, and Postgres refuses such a foreign
        # key unless a unique constraint covers exactly those columns.
        with self.conn.transaction(force_rollback=True):
            self.conn.execute(
                "CREATE TABLE volume_refs ("
                " volume_id uuid NOT NULL, org_id uuid NOT NULL,"
                f" FOREIGN KEY (volume_id, org_id) REFERENCES {TABLE} (id, org_id))"
            )
            self.conn.execute(
                "INSERT INTO volume_refs VALUES (%s, %s)", (first["id"], LOCAL_ORG)
            )
            with self.assertRaises(errors.ForeignKeyViolation), self.conn.transaction():
                self.conn.execute(
                    "INSERT INTO volume_refs VALUES (%s, %s)", (first["id"], other_org)
                )

    def test_unknown_org_or_user_is_refused(self) -> None:
        self.assert_refused(f"{TABLE}_org_id_fkey", org_id=uuid.uuid4())
        self.assert_refused(f"{TABLE}_user_id_fkey", user_id=uuid.uuid4())

    def test_org_or_user_with_a_volume_cannot_be_deleted(self) -> None:
        # One referencing volume each, so the refusal can only come from the
        # foreign key under test: the organization has no users, and the user
        # owns nothing else.
        org = self.insert_org()
        user = self.insert_user()
        of_org = volume(org_id=org)
        of_user = volume(user_id=user)
        insert_volume(self.conn, of_org)
        insert_volume(self.conn, of_user)

        for table, key, constraint, blocker in (
            ("organizations", org, f"{TABLE}_org_id_fkey", of_org["id"]),
            ("users", user, f"{TABLE}_user_id_fkey", of_user["id"]),
        ):
            with self.subTest(table=table):
                with self.assertRaises(errors.ForeignKeyViolation) as caught:
                    self.conn.execute(f"DELETE FROM {table} WHERE id = %s", (key,))
                self.assertEqual(caught.exception.diag.constraint_name, constraint)
                kept = self.conn.execute(
                    f"SELECT COUNT(*) FROM {TABLE} WHERE id = %s", (blocker,)
                ).fetchone()[0]
                self.assertEqual(kept, 1)

                # Control: without the volume the same delete goes through.
                self.conn.execute(f"DELETE FROM {TABLE} WHERE id = %s", (blocker,))
                deleted = self.conn.execute(
                    f"DELETE FROM {table} WHERE id = %s", (key,)
                ).rowcount
                self.assertEqual(deleted, 1)

    def test_down_refuses_while_a_volume_exists_and_restores_catalog(self) -> None:
        kept = volume()
        insert_volume(self.conn, kept)

        # The first check answers before the down takes any lock: here another
        # session holds a lock that the down's LOCK TABLE would wait for.
        with psycopg.connect(self.url, autocommit=True) as other, other.transaction():
            other.execute("LOCK TABLE organizations IN ROW EXCLUSIVE MODE")
            with self.assertRaises(errors.ObjectInUse) as refusal:
                apply_migrations(self.url, [DOWN])
        self.assertIn("1 volume row(s) exist", str(refusal.exception))
        stored = self.conn.execute(f"SELECT id FROM {TABLE}").fetchall()
        self.assertEqual(stored, [(kept["id"],)])

        self.conn.execute(f"DELETE FROM {TABLE}")
        apply_migrations(self.url, [DOWN])
        self.assertEqual(self.catalog(), self.before)

        apply_migrations(self.url, [UP])
        self.assertEqual(self.row_count(), 0)

    def test_down_gives_up_on_its_locks_after_one_second(self) -> None:
        with psycopg.connect(self.url, autocommit=True) as reader, reader.transaction():
            reader.execute("LOCK TABLE users IN ACCESS SHARE MODE")
            started = time.monotonic()
            with self.assertRaises(errors.LockNotAvailable):
                apply_migrations(self.url, [DOWN])
            waited = time.monotonic() - started
        self.assertGreaterEqual(waited, 0.9)
        self.assertLess(waited, 4.0)
        self.assertEqual(self.row_count(), 0)

    def test_down_refuses_a_late_volume_and_avoids_delete_deadlock(self) -> None:
        relations = self.conn.execute(
            "SELECT ARRAY['organizations'::regclass::oid, 'users'::regclass::oid,"
            " %s::regclass::oid]",
            (TABLE,),
        ).fetchone()[0]

        def wait_until_waiting(future: Future[None]) -> None:
            deadline = time.monotonic() + 5.0
            while (
                self.conn.execute(
                    "SELECT COUNT(*) FROM pg_locks"
                    " WHERE relation = ANY(%s) AND NOT granted",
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

        # A volume committed after the down's first check, while the down waits
        # for its locks. The second check, under the locks, must see it, also
        # where the server's default isolation level would hide it.
        late = volume()
        with (
            psycopg.connect(self.url, autocommit=True) as writer,
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            with writer.transaction():
                insert_volume(writer, late)
                down = pool.submit(run_down_under_repeatable_read_default)
                wait_until_waiting(down)
            with self.assertRaises(errors.ObjectInUse) as caught:
                down.result(timeout=5.0)
            self.assertIn("1 volume row(s) exist", str(caught.exception))
        stored = self.conn.execute(f"SELECT id FROM {TABLE}").fetchall()
        self.assertEqual(stored, [(late["id"],)])
        self.conn.execute(f"DELETE FROM {TABLE}")

        # A user deletion checks volumes for rows that reference the user. The
        # down locks users before volumes, so it waits for the deletion rather
        # than holding the lock that the deletion's check needs.
        user = self.insert_user()
        with (
            psycopg.connect(
                self.url, autocommit=True, options="-c lock_timeout=1500ms"
            ) as deleter,
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            with deleter.transaction():
                deleter.execute("SELECT 1 FROM users WHERE id = %s FOR UPDATE", (user,))
                down = pool.submit(apply_migrations, self.url, [DOWN])
                wait_until_waiting(down)
                deleter.execute("DELETE FROM users WHERE id = %s", (user,))
            down.result(timeout=5.0)
        self.assertEqual(self.catalog(), self.before)

    def insert_org(self) -> uuid.UUID:
        org = uuid.uuid4()
        self.conn.execute(
            "INSERT INTO organizations (id, name, slug) VALUES (%s, %s, %s)",
            (org, f"org-{org}", f"org-{org}"),
        )
        return org

    def insert_user(self) -> uuid.UUID:
        user = uuid.uuid4()
        self.conn.execute(
            "INSERT INTO users (id, email, password_hash, display_name, org_id, role)"
            " VALUES (%s, %s, '!', 'Volume Owner', %s, 'member')",
            (user, f"{user}@local", LOCAL_ORG),
        )
        return user


if __name__ == "__main__":
    unittest.main()
