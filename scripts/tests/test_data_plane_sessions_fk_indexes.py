"""Referential-integrity probe plans for data_plane_sessions foreign keys, before
and after adding the three single-column FK B-tree indexes.

PostgreSQL's ON DELETE foreign-key triggers run per-deleted-parent-row probes
against public.data_plane_sessions on sandbox_id (ON DELETE CASCADE),
current_node_id (ON DELETE SET NULL), and actor_user_id (ON DELETE SET NULL).
A migration PR can't carry a Rust test (db/README.md), so this test seeds a
representative table and explains the three RI trigger statements under both
forced `plan_cache_mode`s, as the Rust plan tests do
(crates/test_support/db/test/fixtures/src/plan.rs). No planner setting is
changed: the checks accept an index scan or a bitmap scan of the dedicated
single-column FK index.
"""

from __future__ import annotations

import unittest
import uuid
from collections.abc import Iterator
from typing import Any

import psycopg
from firewall_rules_postgres import MIGRATIONS_DIR, apply_migrations, fresh_database

SANDBOX_VERSION = 20270101054500
NODE_VERSION = 20270101054501
USER_VERSION = 20270101054502

MIGRATIONS = {
    "sandbox_id": (
        SANDBOX_VERSION,
        MIGRATIONS_DIR / f"{SANDBOX_VERSION}_data_plane_sessions_sandbox_id_index.up.sql",
        "idx_data_plane_sessions_sandbox_id",
        "CREATE INDEX idx_data_plane_sessions_sandbox_id ON public.data_plane_sessions USING btree (sandbox_id)",
    ),
    "current_node_id": (
        NODE_VERSION,
        MIGRATIONS_DIR / f"{NODE_VERSION}_data_plane_sessions_current_node_id_index.up.sql",
        "idx_data_plane_sessions_current_node_id",
        "CREATE INDEX idx_data_plane_sessions_current_node_id ON public.data_plane_sessions USING btree (current_node_id)",
    ),
    "actor_user_id": (
        USER_VERSION,
        MIGRATIONS_DIR / f"{USER_VERSION}_data_plane_sessions_actor_user_id_index.up.sql",
        "idx_data_plane_sessions_actor_user_id",
        "CREATE INDEX idx_data_plane_sessions_actor_user_id ON public.data_plane_sessions USING btree (actor_user_id)",
    ),
}
UP_FILES = [entry[1] for entry in MIGRATIONS.values()]
DOWN_FILES = [path.with_name(path.name.replace(".up.", ".down.")) for path in UP_FILES]

# Multi-org distribution ensures `data_plane_sessions_org_sandbox_idx (org_id,
# sandbox_id)` cannot seek `WHERE sandbox_id = $1` without scanning the whole
# index, while keeping the fixture small enough to avoid parallel workers.
ORGS = 20
NODES = 20
USERS = 50
SANDBOXES = 2_000
ROWS = 20_000

PLAN_CACHE_MODES = ("force_custom_plan", "force_generic_plan")
BY_INDEX = ("Index Scan", "Index Only Scan")
# An O(log N) B-tree seek for a parent with zero matching sessions touches only
# the root-to-leaf path (typically 2-3 blocks). Bound generously enough to
# survive page-layout variation while rejecting any full-index or table scan.
MAX_INDEXED_BLOCKS = 16

Plan = dict[str, Any]
Scan = tuple[str, tuple[str, ...], int]


def nodes(plan: Plan) -> Iterator[Plan]:
    yield plan
    for child in plan.get("Plans", []):
        yield from nodes(child)


def rows_handled(node: Plan) -> int:
    """The rows a node emitted or discarded, over all its loops, as plan.rs
    counts them."""
    per_loop = sum(
        node.get(key, 0)
        for key in (
            "Actual Rows",
            "Rows Removed by Filter",
            "Rows Removed by Join Filter",
            "Rows Removed by Index Recheck",
        )
    )
    return round(per_loop * max(node.get("Actual Loops", 1), 1))


def shared_blocks(plan: Plan) -> int:
    return plan.get("Shared Hit Blocks", 0) + plan.get("Shared Read Blocks", 0)


def session_scans(plan: Plan) -> list[Scan]:
    """Each node that reads data_plane_sessions: node type, the indexes that
    feed it, rows handled. Every leaf below a bitmap heap scan feeds it;
    "none" is no index."""
    scans = []
    for node in nodes(plan):
        if node.get("Relation Name") != "data_plane_sessions" or node["Node Type"] == "ModifyTable":
            continue
        feeds = [node]
        if node["Node Type"] == "Bitmap Heap Scan":
            feeds = [n for child in node.get("Plans", []) for n in nodes(child) if "Plans" not in n]
        indexes = tuple(sorted({feed.get("Index Name", "none") for feed in feeds}))
        scans.append((node["Node Type"], indexes, rows_handled(node)))
    return scans


def refused(scans: list[Scan], expected_index: str) -> list[Scan]:
    """The scans that are not an index scan, or a bitmap scan whose leaves are
    all, of `expected_index`."""
    kinds = (*BY_INDEX, "Bitmap Heap Scan")
    allowed = {expected_index}
    return [s for s in scans if s[0] not in kinds or not s[1] or not set(s[1]) <= allowed]


def outline(plan: Plan, depth: int = 1) -> str:
    line = "  " * depth + plan["Node Type"]
    if "Relation Name" in plan:
        line += f" on {plan['Relation Name']}"
    if "Index Name" in plan:
        line += f" using {plan['Index Name']}"
    line += (
        f": {rows_handled(plan)} rows over {plan.get('Actual Loops', 1)} loops"
        f" ({shared_blocks(plan)} shared blocks)"
    )
    return "\n".join([line, *(outline(child, depth + 1) for child in plan.get("Plans", []))])


class DataPlaneSessionsFkIndexesTest(unittest.TestCase):
    def setUp(self) -> None:
        self.url = fresh_database(self, before=SANDBOX_VERSION)
        self.conn = psycopg.connect(self.url, autocommit=True)
        self.addCleanup(self.conn.close)
        # A plan belongs to a server version; the log says which one made these.
        print(self.conn.execute("SELECT version()").fetchone()[0])

        org_ids = [uuid.UUID(int=0x1000 + i) for i in range(ORGS)]
        node_ids = [uuid.UUID(int=0x2000 + i) for i in range(NODES)]
        user_ids = [uuid.UUID(int=0x3000 + i) for i in range(USERS)]
        sandbox_ids = [uuid.UUID(int=0x4000 + i) for i in range(SANDBOXES)]

        # Target parents with zero sessions simulate tombstone retention after
        # session retention has already reaped their sessions.
        self.empty_node_id = uuid.UUID(int=0x9001)
        self.empty_user_id = uuid.UUID(int=0x9002)
        self.empty_sandbox_id = uuid.UUID(int=0x9003)

        # Target parents with attached sessions verify ON DELETE semantics.
        self.attached_node_id = node_ids[0]
        self.attached_user_id = user_ids[0]
        self.attached_sandbox_id = sandbox_ids[0]

        with self.conn.transaction():
            self.conn.execute(
                """
                INSERT INTO organizations (id, name, slug)
                SELECT id, 'org-' || ordinality, 'org-' || ordinality
                  FROM unnest(%s::uuid[]) WITH ORDINALITY AS t(id, ordinality)
                """,
                (org_ids,),
            )
            self.conn.execute(
                """
                INSERT INTO nodes (id, role)
                SELECT id, 'worker'
                  FROM unnest(%s::uuid[]) AS t(id)
                """,
                (node_ids + [self.empty_node_id],),
            )
            self.conn.execute(
                """
                INSERT INTO users (id, email, password_hash, display_name, org_id, role)
                SELECT u.id,
                       'user-' || u.ord || '@example.test',
                       '!',
                       'User ' || u.ord,
                       (%s::uuid[])[((u.ord - 1) %% %s) + 1],
                       'member'
                  FROM unnest(%s::uuid[]) WITH ORDINALITY AS u(id, ord)
                """,
                (org_ids, ORGS, user_ids + [self.empty_user_id]),
            )
            self.conn.execute(
                """
                INSERT INTO sandboxes (id, user_id, org_id, lifecycle, network_policy_generation)
                SELECT s.id,
                       (%s::uuid[])[((s.ord - 1) %% %s) + 1],
                       (%s::uuid[])[((s.ord - 1) %% %s) + 1],
                       'started',
                       0
                  FROM unnest(%s::uuid[]) WITH ORDINALITY AS s(id, ord)
                """,
                (user_ids, USERS, org_ids, ORGS, sandbox_ids + [self.empty_sandbox_id]),
            )
            self.conn.execute(
                f"""
                INSERT INTO data_plane_sessions (
                    session_id,
                    org_id,
                    sandbox_id,
                    kind,
                    state,
                    current_node_id,
                    actor_user_id
                )
                SELECT 'sess-' || n,
                       (%s::uuid[])[((n - 1) %% %s) + 1],
                       (%s::uuid[])[((n - 1) %% %s) + 1],
                       'terminal',
                       'closed',
                       (%s::uuid[])[((n - 1) %% %s) + 1],
                       (%s::uuid[])[((n - 1) %% %s) + 1]
                  FROM generate_series(1, {ROWS}) AS n
                """,
                (org_ids, ORGS, sandbox_ids, SANDBOXES, node_ids, NODES, user_ids, USERS),
            )

        self.conn.execute("ANALYZE data_plane_sessions")

        self.statements = {
            "sandbox_id": (
                (
                    "PREPARE ri_sandbox_delete(uuid) AS"
                    " DELETE FROM ONLY public.data_plane_sessions WHERE sandbox_id = $1"
                ),
                f"EXECUTE ri_sandbox_delete('{self.empty_sandbox_id}'::uuid)",
            ),
            "current_node_id": (
                (
                    "PREPARE ri_node_clear(uuid) AS"
                    " UPDATE ONLY public.data_plane_sessions"
                    " SET current_node_id = NULL WHERE current_node_id = $1"
                ),
                f"EXECUTE ri_node_clear('{self.empty_node_id}'::uuid)",
            ),
            "actor_user_id": (
                (
                    "PREPARE ri_user_clear(uuid) AS"
                    " UPDATE ONLY public.data_plane_sessions"
                    " SET actor_user_id = NULL WHERE actor_user_id = $1"
                ),
                f"EXECUTE ri_user_clear('{self.empty_user_id}'::uuid)",
            ),
        }
        for prepare, _ in self.statements.values():
            self.conn.execute(prepare)

    def indexes(self) -> dict[str, str]:
        return dict(
            self.conn.execute(
                "SELECT indexname, indexdef FROM pg_indexes"
                " WHERE schemaname = 'public' AND tablename = 'data_plane_sessions'"
            ).fetchall()
        )

    def explain(self, stage: str) -> dict[tuple[str, str], Plan]:
        """Every RI probe statement's plan under every mode, printed and rolled
        back."""
        plans = {}
        for name, (_, execute) in self.statements.items():
            for mode in PLAN_CACHE_MODES:
                with self.conn.transaction(force_rollback=True):
                    self.conn.execute(f"SET LOCAL plan_cache_mode = {mode}")
                    explained = self.conn.execute(
                        f"EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) {execute}"
                    ).fetchone()[0]
                plans[name, mode] = explained[0]["Plan"]
                print(f"{stage} the indexes, {name}, {mode}:\n{outline(plans[name, mode])}")
        return plans

    def test_fk_indexes_eliminate_full_scans_on_ri_probes(self) -> None:
        indexes_before = self.indexes()
        expected_defs = {entry[2]: entry[3] for entry in MIGRATIONS.values()}
        for index_name in expected_defs:
            self.assertNotIn(index_name, indexes_before)

        for (name, mode), plan in self.explain("before").items():
            expected_index = MIGRATIONS[name][2]
            with self.subTest(stage="before", column=name, plan_cache_mode=mode):
                scans = session_scans(plan)
                self.assertNotEqual(refused(scans, expected_index), [], outline(plan))
                if name in ("current_node_id", "actor_user_id"):
                    self.assertIn(("Seq Scan", ("none",), ROWS), scans, outline(plan))
                else:
                    self.assertGreater(shared_blocks(plan), MAX_INDEXED_BLOCKS, outline(plan))

        apply_migrations(self.url, UP_FILES)
        self.conn.execute("ANALYZE data_plane_sessions")
        self.assertEqual(self.indexes(), {**indexes_before, **expected_defs})

        for (name, mode), plan in self.explain("after").items():
            expected_index = MIGRATIONS[name][2]
            with self.subTest(stage="after", column=name, plan_cache_mode=mode):
                scans = session_scans(plan)
                self.assertTrue(scans, outline(plan))
                self.assertEqual(refused(scans, expected_index), [], outline(plan))
                self.assertEqual(sum(scan[2] for scan in scans), 0, outline(plan))
                self.assertLessEqual(shared_blocks(plan), MAX_INDEXED_BLOCKS, outline(plan))

        # Verify actual parent DELETE operations still enforce ON DELETE
        # CASCADE (sandbox_id) and ON DELETE SET NULL (current_node_id,
        # actor_user_id) cleanly with the indexes in place.
        with self.conn.transaction(force_rollback=True):
            self.conn.execute("DELETE FROM nodes WHERE id = %s", (self.attached_node_id,))
            remaining = self.conn.execute(
                "SELECT COUNT(*) FROM data_plane_sessions WHERE current_node_id = %s",
                (self.attached_node_id,),
            ).fetchone()[0]
            self.assertEqual(remaining, 0)

        with self.conn.transaction(force_rollback=True):
            self.conn.execute("DELETE FROM sandboxes WHERE id = %s", (self.attached_sandbox_id,))
            remaining = self.conn.execute(
                "SELECT COUNT(*) FROM data_plane_sessions WHERE sandbox_id = %s",
                (self.attached_sandbox_id,),
            ).fetchone()[0]
            self.assertEqual(remaining, 0)

        with self.conn.transaction(force_rollback=True):
            self.conn.execute("DELETE FROM sandboxes WHERE user_id = %s", (self.attached_user_id,))
            self.conn.execute("DELETE FROM users WHERE id = %s", (self.attached_user_id,))
            remaining = self.conn.execute(
                "SELECT COUNT(*) FROM data_plane_sessions WHERE actor_user_id = %s",
                (self.attached_user_id,),
            ).fetchone()[0]
            self.assertEqual(remaining, 0)

        apply_migrations(self.url, list(reversed(DOWN_FILES)))
        self.assertEqual(self.indexes(), indexes_before)


class ScanCheckTest(unittest.TestCase):
    def test_refuses_seq_scan_and_composite_index_scans(self) -> None:
        """On plans written by hand, without a database."""
        expected = MIGRATIONS["sandbox_id"][2]
        composite = "data_plane_sessions_org_sandbox_idx"

        def bitmap(*indexes: str) -> list[Scan]:
            leaves = [{"Node Type": "Bitmap Index Scan", "Index Name": index} for index in indexes]
            heap = {"Node Type": "Bitmap Heap Scan", "Relation Name": "data_plane_sessions"}
            return session_scans({**heap, "Plans": [{"Node Type": "BitmapOr", "Plans": leaves}]})

        sequential = session_scans(
            {"Node Type": "Seq Scan", "Relation Name": "data_plane_sessions"}
        )
        self.assertEqual(refused(bitmap(expected), expected), [])
        self.assertEqual(refused(sequential, expected), [("Seq Scan", ("none",), 0)])
        self.assertEqual(
            refused(bitmap(composite), expected),
            [("Bitmap Heap Scan", (composite,), 0)],
        )
        self.assertEqual(
            refused(bitmap(expected, composite), expected),
            [("Bitmap Heap Scan", (composite, expected), 0)],
        )
        for kind in BY_INDEX:
            scan = {
                "Node Type": kind,
                "Relation Name": "data_plane_sessions",
                "Index Name": composite,
            }
            self.assertEqual(refused(session_scans(scan), expected), [(kind, (composite,), 0)])


if __name__ == "__main__":
    unittest.main()
