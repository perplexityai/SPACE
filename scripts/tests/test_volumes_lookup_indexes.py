"""The plans of the reads of volumes by node and by latest operation, before
and after the index of each, and the build of the node index beside a
transaction that writes volumes.

No statement of the tree reads volumes by node yet, so the two statements
here are written for this test. They have the shape of a check of nodes: the
pairs of node and sandbox for some nodes, and whether one node holds a volume
of a live sandbox. A migration PR can't carry a Rust test (db/README.md), so a
Rust statement of that shape does not reach this test. Each is explained
under both forced `plan_cache_mode`s, as the Rust plan tests do
(crates/test_support/db/test/fixtures/src/plan.rs): sqlx prepares and caches
its statements, so a running controller can get either plan. No planner
setting is changed: the checks accept an index scan or a bitmap scan.

The volumes are skewed: one node holds a third of them and each of the other
nodes a few. The checks are for a node with a few volumes and for a node with
none. The index does not bound the read of the node with many: that read
returns every sandbox on it.
"""

from __future__ import annotations

import threading
import time
import unittest
import uuid
from collections.abc import Callable, Iterator
from typing import Any

import psycopg
from firewall_rules_postgres import MIGRATIONS_DIR, apply_migrations, fresh_database

VERSION = 20261225121500
UP = MIGRATIONS_DIR / f"{VERSION}_volumes_node_id_index.up.sql"
DOWN = UP.with_name(UP.name.replace(".up.", ".down."))
INDEX = "volumes_node_id_idx"
INDEX_DEF = f"CREATE INDEX {INDEX} ON public.volumes USING btree (node_id)"

LOCAL_ORG = uuid.UUID("00000000-0000-0000-0000-000000000001")
SEED_USER = uuid.UUID(int=0x10)

# Small enough that the planner starts no parallel scan, which would report
# each of its processes as a loop.
BUSY_ROWS = 10_000
FEW_NODES = 400
PER_NODE = 25
FREE_ROWS = 10_000
BOUND_ROWS = BUSY_ROWS + FEW_NODES * PER_NODE
ROWS = BOUND_ROWS + FREE_ROWS


def node(number: int) -> uuid.UUID:
    return uuid.UUID(f"00000000-0000-7000-a000-{number:012x}")


def volume(number: int) -> uuid.UUID:
    return uuid.UUID(f"00000000-0000-7000-8000-{number:012x}")


# Node 0 holds BUSY_ROWS volumes, each of the nodes 1 to FEW_NODES holds
# PER_NODE, and no volume names NO_VOLUMES.
BUSY = node(0)
NO_VOLUMES = node(FEW_NODES + 1)

# Volume n is bound to sandbox n and holds its slot 0, for n up to BOUND_ROWS;
# the volumes above that are free and no node was asked to hold them.
SEED_SANDBOXES = f"""
INSERT INTO sandboxes (id, user_id, org_id, lifecycle, network_policy_generation)
SELECT ('00000000-0000-7000-9000-' || lpad(to_hex(n), 12, '0'))::uuid, %s, %s, 'started', 1
  FROM generate_series(1, {BOUND_ROWS}) AS n
"""
SEED_VOLUMES = f"""
INSERT INTO volumes (id, org_id, user_id, limit_mib, bind_state, bound_sandbox_id, node_id)
SELECT ('00000000-0000-7000-8000-' || lpad(to_hex(n), 12, '0'))::uuid, %s, %s, 1024,
       CASE WHEN n <= {BOUND_ROWS} THEN 'attached' ELSE 'available' END,
       CASE WHEN n <= {BOUND_ROWS}
            THEN ('00000000-0000-7000-9000-' || lpad(to_hex(n), 12, '0'))::uuid END,
       CASE WHEN n <= {BUSY_ROWS} THEN '{BUSY}'::uuid
            WHEN n <= {BOUND_ROWS}
            THEN ('00000000-0000-7000-a000-'
                  || lpad(to_hex(1 + mod(n - {BUSY_ROWS} - 1, {FEW_NODES})), 12, '0'))::uuid END
  FROM generate_series(1, {ROWS}) AS n
"""
SEED_SLOTS = """
INSERT INTO volume_device_slots (sandbox_id, slot, volume_id)
SELECT bound_sandbox_id, 0, id FROM volumes WHERE bound_sandbox_id IS NOT NULL
"""

HOLDERS = (
    "  FROM volumes v"
    "  JOIN volume_device_slots vds ON vds.volume_id = v.id"
    "  JOIN sandboxes s ON s.id = vds.sandbox_id"
)
LIVE = "s.lifecycle NOT IN ('failed', 'deleted')"
PREPARES = {
    "pairs": (
        "PREPARE pairs(uuid[]) AS"
        " SELECT v.node_id AS node_id, s.id AS sandbox_id"
        f"{HOLDERS} WHERE v.node_id = ANY($1) AND {LIVE}"
    ),
    "holds": (
        "PREPARE holds(uuid) AS"
        f" SELECT EXISTS (SELECT 1{HOLDERS} WHERE v.node_id = $1 AND {LIVE})"
    ),
}
PLAN_CACHE_MODES = ("force_custom_plan", "force_generic_plan")


def pairs(*nodes: uuid.UUID) -> str:
    return "EXECUTE pairs('{" + ",".join(str(n) for n in nodes) + "}')"


def holds(one: uuid.UUID) -> str:
    return f"EXECUTE holds('{one}')"


# name: (statement, EXECUTE, the volumes on the nodes that it names).
NO_VOLUME_READS = {
    "pairs of a node with no volume": ("pairs", pairs(NO_VOLUMES), 0),
    "holds of a node with no volume": ("holds", holds(NO_VOLUMES), 0),
}
FEW_VOLUME_READS = {
    "pairs of three nodes": ("pairs", pairs(node(1), NO_VOLUMES, node(2)), 2 * PER_NODE),
    "holds of a node with few volumes": ("holds", holds(node(1)), PER_NODE),
}
BUSY_READ = {"pairs of the node with many volumes": ("pairs", pairs(BUSY), BUSY_ROWS)}

BY_INDEX = ("Index Scan", "Index Only Scan")

Plan = dict[str, Any]
Scan = tuple[str, tuple[str, ...], int]
Reads = dict[str, tuple[str, str, int]]


def nodes(plan: Plan) -> Iterator[Plan]:
    yield plan
    for child in plan.get("Plans", []):
        yield from nodes(child)


def rows_handled(plan_node: Plan) -> int:
    """The rows a node emitted or discarded, over all its loops, as plan.rs
    counts them."""
    per_loop = sum(
        plan_node.get(key, 0)
        for key in (
            "Actual Rows",
            "Rows Removed by Filter",
            "Rows Removed by Join Filter",
            "Rows Removed by Index Recheck",
        )
    )
    return round(per_loop * max(plan_node.get("Actual Loops", 1), 1))


def volume_scans(plan: Plan) -> list[Scan]:
    """Each node that reads volumes: node type, the indexes that feed it, rows
    handled. Every leaf below a bitmap heap scan feeds it; "none" is no index."""
    scans = []
    for plan_node in nodes(plan):
        if plan_node.get("Relation Name") != "volumes":
            continue
        feeds = [plan_node]
        if plan_node["Node Type"] == "Bitmap Heap Scan":
            feeds = [
                leaf
                for child in plan_node.get("Plans", [])
                for leaf in nodes(child)
                if "Plans" not in leaf
            ]
        indexes = tuple(sorted({feed.get("Index Name", "none") for feed in feeds}))
        scans.append((plan_node["Node Type"], indexes, rows_handled(plan_node)))
    return scans


def refused(scans: list[Scan], index: str = INDEX) -> list[Scan]:
    """The scans that are not an index scan of the new index, or a bitmap scan
    whose leaves are all of it."""
    kinds = (*BY_INDEX, "Bitmap Heap Scan")
    return [scan for scan in scans if scan[0] not in kinds or scan[1] != (index,)]


def outline(plan: Plan, depth: int = 1) -> str:
    line = "  " * depth + plan["Node Type"]
    if "Relation Name" in plan:
        line += f" on {plan['Relation Name']}"
    if "Index Name" in plan:
        line += f" using {plan['Index Name']}"
    line += f": {rows_handled(plan)} rows over {plan.get('Actual Loops', 1)} loops"
    return "\n".join([line, *(outline(child, depth + 1) for child in plan.get("Plans", []))])


def indexes_of_volumes(conn: psycopg.Connection[Any]) -> dict[str, str]:
    return dict(
        conn.execute(
            "SELECT indexname, indexdef FROM pg_indexes"
            " WHERE schemaname = 'public' AND tablename = 'volumes'"
        ).fetchall()
    )


OP_VERSION = 20261225121454
OP_UP = MIGRATIONS_DIR / f"{OP_VERSION}_volumes_latest_operation_id_index.up.sql"
OP_DOWN = OP_UP.with_name(OP_UP.name.replace(".up.", ".down."))
OP_INDEX = "volumes_latest_operation_id_idx"
OP_INDEX_DEF = (
    f"CREATE INDEX {OP_INDEX} ON public.volumes USING btree (latest_operation_id)"
)


class VolumesLatestOperationIdIndexTest(unittest.TestCase):
    def test_index_bounds_the_read_of_the_volume_that_names_an_operation(self) -> None:
        url = fresh_database(self, before=OP_VERSION)
        conn = psycopg.connect(url, autocommit=True)
        self.addCleanup(conn.close)
        conn.execute(
            "INSERT INTO volumes (id, org_id, user_id, limit_mib, latest_operation_id)"
            " SELECT gen_random_uuid(), %s, %s, 1024, gen_random_uuid()"
            "   FROM generate_series(1, %s)",
            (LOCAL_ORG, SEED_USER, ROWS),
        )
        conn.execute("ANALYZE volumes")
        # The shape of the check that an operation is still named by a volume.
        conn.execute(
            "PREPARE named(uuid) AS SELECT EXISTS (SELECT 1 FROM volumes v"
            " WHERE v.latest_operation_id = $1 AND v.bind_state = 'attaching')"
        )
        execute = f"EXECUTE named('{uuid.uuid4()}')"

        def scans(mode: str) -> list[Scan]:
            with conn.transaction(force_rollback=True):
                conn.execute(f"SET LOCAL plan_cache_mode = {mode}")
                explained = conn.execute(
                    f"EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) {execute}"
                ).fetchone()[0]
            return volume_scans(explained[0]["Plan"])

        indexes_before = indexes_of_volumes(conn)
        for mode in PLAN_CACHE_MODES:
            with self.subTest(stage="before", plan_cache_mode=mode):
                self.assertEqual(scans(mode), [("Seq Scan", ("none",), ROWS)])

        apply_migrations(url, [OP_UP])
        conn.execute("ANALYZE volumes")
        for mode in PLAN_CACHE_MODES:
            with self.subTest(stage="after", plan_cache_mode=mode):
                after = scans(mode)
                self.assertNotEqual(after, [])
                self.assertEqual(refused(after, OP_INDEX), [])
                self.assertEqual(sum(scan[2] for scan in after), 0)
        self.assertEqual(
            indexes_of_volumes(conn), {**indexes_before, OP_INDEX: OP_INDEX_DEF}
        )

        apply_migrations(url, [OP_DOWN])
        self.assertEqual(indexes_of_volumes(conn), indexes_before)


class OperationIndexUpFileTest(unittest.TestCase):
    def test_the_up_is_concurrent_and_refuses_an_index_that_is_there(self) -> None:
        url = fresh_database(self, before=OP_VERSION)
        # PostgreSQL refuses a concurrent build inside a transaction, so this
        # fails if the file builds an index the blocking way.
        with (
            psycopg.connect(url) as conn,
            self.assertRaises(psycopg.errors.ActiveSqlTransaction),
        ):
            conn.execute(OP_UP.read_text())
        # A rerun over an index that a failed build left does not skip it.
        apply_migrations(url, [OP_UP])
        with self.assertRaises(psycopg.errors.DuplicateTable):
            apply_migrations(url, [OP_UP])


class VolumesNodeIdIndexTest(unittest.TestCase):
    def setUp(self) -> None:
        self.url = fresh_database(self, before=VERSION)
        self.conn = psycopg.connect(self.url, autocommit=True)
        self.addCleanup(self.conn.close)
        # A plan belongs to a server version; the log says which one made these.
        print(self.conn.execute("SELECT version()").fetchone()[0])
        self.conn.execute(SEED_SANDBOXES, (SEED_USER, LOCAL_ORG))
        self.conn.execute(SEED_VOLUMES, (LOCAL_ORG, SEED_USER))
        self.conn.execute(SEED_SLOTS)
        self.conn.execute("ANALYZE volumes, volume_device_slots, sandboxes")
        for prepare in PREPARES.values():
            self.conn.execute(prepare)

    def explain(self, stage: str, reads: Reads) -> dict[tuple[str, str], Plan]:
        """The plan of every read under every mode, printed."""
        plans = {}
        for name, (_, execute, _) in reads.items():
            for mode in PLAN_CACHE_MODES:
                with self.conn.transaction(force_rollback=True):
                    self.conn.execute(f"SET LOCAL plan_cache_mode = {mode}")
                    explained = self.conn.execute(
                        f"EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) {execute}"
                    ).fetchone()[0]
                plans[name, mode] = explained[0]["Plan"]
                print(f"{stage} the index, {name}, {mode}:\n{outline(plans[name, mode])}")
        return plans

    def test_index_bounds_the_reads_of_a_node_by_the_volumes_on_it(self) -> None:
        indexes_before = indexes_of_volumes(self.conn)
        self.assertNotIn(INDEX, indexes_before)
        for (name, mode), plan in self.explain("before", NO_VOLUME_READS).items():
            with self.subTest(stage="before", read=name, plan_cache_mode=mode):
                self.assertIn(("Seq Scan", ("none",), ROWS), volume_scans(plan), outline(plan))

        apply_migrations(self.url, [UP])
        self.conn.execute("ANALYZE volumes")
        reads = {**NO_VOLUME_READS, **FEW_VOLUME_READS}
        for (name, mode), plan in self.explain("after", reads).items():
            with self.subTest(stage="after", read=name, plan_cache_mode=mode):
                scans = volume_scans(plan)
                self.assertNotEqual(scans, [], outline(plan))
                self.assertEqual(refused(scans), [], outline(plan))
                self.assertLessEqual(sum(scan[2] for scan in scans), reads[name][2], outline(plan))
        # The fixture is skewed as the module text says: the read of the busy
        # node returns a pair for each of its volumes, under whatever plan.
        for (name, mode), plan in self.explain("after", BUSY_READ).items():
            with self.subTest(stage="after", read=name, plan_cache_mode=mode):
                self.assertEqual(plan["Actual Rows"], BUSY_READ[name][2], outline(plan))
        self.assertEqual(indexes_of_volumes(self.conn), {**indexes_before, INDEX: INDEX_DEF})

        apply_migrations(self.url, [DOWN])
        self.assertEqual(indexes_of_volumes(self.conn), indexes_before)


# How long a step of the build tests may take before the test fails.
DEADLINE_SECONDS = 60.0


class BuildBesideAWriterTest(unittest.TestCase):
    """The up file beside a transaction that has written a volume and is
    still open."""

    def setUp(self) -> None:
        self.url = fresh_database(self, before=VERSION)
        self.conn = psycopg.connect(self.url, autocommit=True)
        self.addCleanup(self.conn.close)
        self.conn.execute(
            "INSERT INTO volumes (id, org_id, user_id, limit_mib, node_id)"
            " SELECT ('00000000-0000-7000-8000-' || lpad(to_hex(n), 12, '0'))::uuid,"
            "        %s, %s, 1024, %s"
            "   FROM generate_series(1, 10) AS n",
            (LOCAL_ORG, SEED_USER, node(1)),
        )
        self.indexes_before = indexes_of_volumes(self.conn)
        # The writer: a transaction that has updated one volume and stays open
        # until the test ends it.
        self.writer = psycopg.connect(self.url)
        self.addCleanup(self.writer.close)
        self.writer.execute("UPDATE volumes SET limit_mib = 2048 WHERE id = %s", (volume(1),))

    def until(self, what: str, check: Callable[[], bool]) -> None:
        deadline = time.monotonic() + DEADLINE_SECONDS
        while not check():
            self.assertLess(time.monotonic(), deadline, f"waited for: {what}")
            time.sleep(0.05)

    def index_flags(self) -> tuple[bool, bool] | None:
        """(valid, ready) of the new index, or None while there is none."""
        return self.conn.execute(
            "SELECT i.indisvalid, i.indisready FROM pg_index i"
            " WHERE i.indexrelid = to_regclass(%s)",
            (f"public.{INDEX}",),
        ).fetchone()

    def build_waits_for(self) -> list[tuple[str, str]]:
        """What each other client session of this database that runs a statement
        waits for. The writer runs none while the build does, so that is the build."""
        return self.conn.execute(
            "SELECT wait_event_type, wait_event FROM pg_stat_activity"
            " WHERE datname = current_database() AND pid <> pg_backend_pid()"
            "   AND backend_type = 'client backend' AND state = 'active'"
        ).fetchall()

    def test_the_build_waits_for_an_open_writer_and_holds_back_no_write(self) -> None:
        errors: list[psycopg.Error] = []

        def build() -> None:
            try:
                apply_migrations(self.url, [UP])
            except psycopg.Error as error:
                errors.append(error)

        thread = threading.Thread(target=build, daemon=True)
        thread.start()
        self.until(
            "the build to wait for the writer",
            lambda: self.build_waits_for() == [("Lock", "virtualxid")] or bool(errors),
        )
        self.assertEqual(errors, [])
        self.assertEqual(self.index_flags(), (False, False))

        # While the build waits, a second session writes volumes and does not
        # wait: an insert, and an update that changes the indexed column.
        with psycopg.connect(self.url, autocommit=True) as other:
            other.execute("SET lock_timeout = '2s'")
            other.execute(
                "INSERT INTO volumes (id, org_id, user_id, limit_mib, node_id)"
                " VALUES (%s, %s, %s, 1024, %s)",
                (volume(11), LOCAL_ORG, SEED_USER, node(2)),
            )
            other.execute("UPDATE volumes SET node_id = %s WHERE id = %s", (node(2), volume(2)))
        # The writer itself goes on too.
        self.writer.execute("UPDATE volumes SET limit_mib = 4096 WHERE id = %s", (volume(3),))
        self.assertEqual(self.build_waits_for(), [("Lock", "virtualxid")])

        self.writer.commit()
        thread.join(DEADLINE_SECONDS)
        self.assertFalse(thread.is_alive(), "the build did not end after the writer's commit")
        self.assertEqual(errors, [])
        self.assertEqual(self.index_flags(), (True, True))
        self.assertEqual(
            indexes_of_volumes(self.conn), {**self.indexes_before, INDEX: INDEX_DEF}
        )

    def test_a_build_that_times_out_leaves_an_invalid_index_for_the_down(self) -> None:
        up = UP.read_text()
        with psycopg.connect(self.url, autocommit=True) as migrator:
            # The session's bound, as the migrator's role has one; the file
            # cannot set its own.
            migrator.execute("SET lock_timeout = '300ms'")
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                migrator.execute(up)
        self.assertEqual(self.index_flags(), (False, False))
        self.writer.commit()

        # A rerun does not skip the INVALID index and say that it is applied.
        with self.assertRaises(psycopg.errors.DuplicateTable):
            apply_migrations(self.url, [UP])
        self.assertEqual(self.index_flags(), (False, False))

        # The recovery that the file names: its down statement, then the up.
        apply_migrations(self.url, [DOWN])
        self.assertEqual(indexes_of_volumes(self.conn), self.indexes_before)
        apply_migrations(self.url, [UP])
        self.assertEqual(self.index_flags(), (True, True))
        self.assertEqual(
            indexes_of_volumes(self.conn), {**self.indexes_before, INDEX: INDEX_DEF}
        )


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
        other = "volumes_pkey"
        for kind in BY_INDEX:
            scan = {"Node Type": kind, "Relation Name": "volumes", "Index Name": other}
            self.assertEqual(refused(volume_scans(scan)), [(kind, (other,), 0)])
            ours = {**scan, "Index Name": INDEX}
            self.assertEqual(refused(volume_scans(ours)), [])


if __name__ == "__main__":
    unittest.main()
