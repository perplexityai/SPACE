"""The plans of the expired-volume delete and of its count, before and after
the volumes (created_at, id) index.

The two statements are a copy of `prune_expired_volumes` and
`count_expired_volumes` in crates/l30_storage/volume/store/src/lib.rs. A
migration PR can't carry a Rust test (db/README.md), so a change to the Rust
statements does not reach this test. Each is explained under both forced
`plan_cache_mode`s, as the Rust plan tests do
(crates/test_support/db/test/fixtures/src/plan.rs): sqlx prepares and caches
its statements, so a running controller can get either plan. No planner
setting is changed: the checks accept an index scan or a bitmap scan.
"""

from __future__ import annotations

import unittest
import uuid
from collections.abc import Iterator
from typing import Any

import psycopg
from firewall_rules_postgres import MIGRATIONS_DIR, apply_migrations, fresh_database

VERSION = 20261223080155
UP = MIGRATIONS_DIR / f"{VERSION}_volumes_created_at_id_index.up.sql"
DOWN = UP.with_name(UP.name.replace(".up.", ".down."))
INDEX = "volumes_created_at_id_idx"
INDEX_DEF = f"CREATE INDEX {INDEX} ON public.volumes USING btree (created_at, id)"
OURS = {INDEX, "volumes_pkey"}

LOCAL_ORG = uuid.UUID("00000000-0000-0000-0000-000000000001")
SEED_USER = uuid.UUID(int=0x10)

# Small enough that the planner starts no parallel scan, which would report
# its workers as loops.
ROWS = 20_000
EXPIRED = 2_000
# The controller's default `max_records_per_tick`.
LIMIT = 1_000

# Oldest first, as the table fills: created_at defaults to now(). The youngest
# expired row is an hour past the 720 hours and the oldest live one about 220
# hours short of them, so the time the test takes moves no row across.
SEED = f"""
INSERT INTO volumes (id, org_id, user_id, limit_mib, created_at)
SELECT gen_random_uuid(), %s, %s, 1024,
       now() - make_interval(secs => CASE WHEN n <= {EXPIRED}
                                          THEN 2592000 + 3600 * ({EXPIRED} + 1 - n)
                                          ELSE 100 * ({ROWS} - n) END)
  FROM generate_series(1, {ROWS}) AS n
"""

EXPIRED_SQL = "v.created_at <= now() - INTERVAL '2592000 seconds'"
# name: (PREPARE, EXECUTE). `$1` is bigint, as the Rust caller binds it.
STATEMENTS = {
    "prune": (
        "PREPARE prune_expired(bigint) AS"
        " WITH candidates AS ("
        "     SELECT v.id FROM volumes v"
        f"     WHERE {EXPIRED_SQL}"
        "      ORDER BY v.created_at ASC, v.id ASC"
        "      LIMIT $1"
        " )"
        " DELETE FROM volumes v USING candidates c"
        f" WHERE v.id = c.id AND {EXPIRED_SQL}",
        f"EXECUTE prune_expired({LIMIT})",
    ),
    "count": (
        f"PREPARE count_expired AS SELECT COUNT(*) FROM volumes v WHERE {EXPIRED_SQL}",
        "EXECUTE count_expired",
    ),
}
PLAN_CACHE_MODES = ("force_custom_plan", "force_generic_plan")

# With the index, the most rows all scans of volumes may handle. The delete's
# second read of volumes, for the rows it deletes, is not held to LIMIT.
AT_MOST = {"prune": LIMIT + EXPIRED, "count": EXPIRED}
BY_INDEX = ("Index Scan", "Index Only Scan")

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


def volume_scans(plan: Plan) -> list[Scan]:
    """Each node that reads volumes: node type, the indexes that feed it, rows
    handled. Every leaf below a bitmap heap scan feeds it; "none" is no index."""
    scans = []
    for node in nodes(plan):
        if node.get("Relation Name") != "volumes" or node["Node Type"] == "ModifyTable":
            continue
        feeds = [node]
        if node["Node Type"] == "Bitmap Heap Scan":
            feeds = [n for child in node.get("Plans", []) for n in nodes(child) if "Plans" not in n]
        indexes = tuple(sorted({feed.get("Index Name", "none") for feed in feeds}))
        scans.append((node["Node Type"], indexes, rows_handled(node)))
    return scans


def refused(scans: list[Scan]) -> list[Scan]:
    """The scans that are not an index scan, or a bitmap scan whose leaves are
    all, of the new index or the primary key."""
    kinds = (*BY_INDEX, "Bitmap Heap Scan")
    return [s for s in scans if s[0] not in kinds or not s[1] or not set(s[1]) <= OURS]


def outline(plan: Plan, depth: int = 1) -> str:
    line = "  " * depth + plan["Node Type"]
    if "Relation Name" in plan:
        line += f" on {plan['Relation Name']}"
    if "Index Name" in plan:
        line += f" using {plan['Index Name']}"
    line += f": {rows_handled(plan)} rows over {plan.get('Actual Loops', 1)} loops"
    return "\n".join([line, *(outline(child, depth + 1) for child in plan.get("Plans", []))])


class VolumesCreatedAtIdIndexTest(unittest.TestCase):
    def setUp(self) -> None:
        self.url = fresh_database(self, before=VERSION)
        self.conn = psycopg.connect(self.url, autocommit=True)
        self.addCleanup(self.conn.close)
        # A plan belongs to a server version; the log says which one made these.
        print(self.conn.execute("SELECT version()").fetchone()[0])
        self.conn.execute(SEED, (LOCAL_ORG, SEED_USER))
        self.conn.execute("ANALYZE volumes")
        for prepare, _ in STATEMENTS.values():
            self.conn.execute(prepare)

    def indexes(self) -> dict[str, str]:
        return dict(
            self.conn.execute(
                "SELECT indexname, indexdef FROM pg_indexes"
                " WHERE schemaname = 'public' AND tablename = 'volumes'"
            ).fetchall()
        )

    def explain(self, stage: str) -> dict[tuple[str, str], Plan]:
        """Every statement's plan under every mode, printed. The delete runs,
        and is rolled back."""
        plans = {}
        for name, (_, execute) in STATEMENTS.items():
            for mode in PLAN_CACHE_MODES:
                with self.conn.transaction(force_rollback=True):
                    self.conn.execute(f"SET LOCAL plan_cache_mode = {mode}")
                    explained = self.conn.execute(
                        f"EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) {execute}"
                    ).fetchone()[0]
                plans[name, mode] = explained[0]["Plan"]
                print(f"{stage} the index, {name}, {mode}:\n{outline(plans[name, mode])}")
        return plans

    def test_index_bounds_the_delete_and_the_count_by_the_expired_rows(self) -> None:
        indexes_before = self.indexes()
        self.assertNotIn(INDEX, indexes_before)
        for (name, mode), plan in self.explain("before").items():
            with self.subTest(stage="before", statement=name, plan_cache_mode=mode):
                self.assertIn(("Seq Scan", ("none",), ROWS), volume_scans(plan), outline(plan))

        apply_migrations(self.url, [UP])
        self.conn.execute("ANALYZE volumes")
        for (name, mode), plan in self.explain("after").items():
            with self.subTest(stage="after", statement=name, plan_cache_mode=mode):
                scans = volume_scans(plan)
                self.assertEqual(refused(scans), [], outline(plan))
                if name == "prune":
                    # The candidates: one scan below the Limit, off the front of the index.
                    limits = [node for node in nodes(plan) if node["Node Type"] == "Limit"]
                    below = [scan for limit in limits for scan in volume_scans(limit)]
                    self.assertIn(below, [[(k, (INDEX,), LIMIT)] for k in BY_INDEX], outline(plan))
                else:
                    self.assertEqual({scan[1] for scan in scans}, {(INDEX,)}, outline(plan))
                self.assertLessEqual(sum(scan[2] for scan in scans), AT_MOST[name], outline(plan))
        self.assertEqual(self.indexes(), {**indexes_before, INDEX: INDEX_DEF})

        apply_migrations(self.url, [DOWN])
        self.assertEqual(self.indexes(), indexes_before)


class ScanCheckTest(unittest.TestCase):
    def test_refuses_a_sequential_scan_and_a_bitmap_scan_fed_by_another_index(self) -> None:
        """On plans written by hand, without a database."""

        def bitmap(*indexes: str) -> list[Scan]:
            leaves = [{"Node Type": "Bitmap Index Scan", "Index Name": index} for index in indexes]
            heap = {"Node Type": "Bitmap Heap Scan", "Relation Name": "volumes"}
            return volume_scans({**heap, "Plans": [{"Node Type": "BitmapOr", "Plans": leaves}]})

        other = "volumes_org_id_idx"
        sequential = volume_scans({"Node Type": "Seq Scan", "Relation Name": "volumes"})
        self.assertEqual(refused(bitmap(INDEX)), [])
        self.assertEqual(refused(sequential), [("Seq Scan", ("none",), 0)])
        self.assertEqual(refused(bitmap(INDEX, other)), [("Bitmap Heap Scan", (INDEX, other), 0)])

    def test_refuses_an_index_scan_of_another_index(self) -> None:
        """On plans written by hand, without a database."""
        other = "volumes_org_id_idx"
        for kind in BY_INDEX:
            scan = {"Node Type": kind, "Relation Name": "volumes", "Index Name": other}
            self.assertEqual(refused(volume_scans(scan)), [(kind, (other,), 0)])


if __name__ == "__main__":
    unittest.main()
