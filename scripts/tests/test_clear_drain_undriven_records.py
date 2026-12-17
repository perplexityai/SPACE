#!/usr/bin/env python3
"""Tests of scripts/admin/clear_drain_undriven_records.py against the real
control-plane schema (every db/postgres migration, in a database per test)
with a fake `kubectl`. Each skip rule is checked beside a twin record whose
one discriminating fact is flipped and which is selected."""

from __future__ import annotations

import contextlib
import csv
import importlib.util
import io
import json
import sys
import tempfile
import unittest
import uuid
from pathlib import Path
from typing import Any, Callable
from unittest import mock

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

import firewall_rules_postgres as pg

REPO_ROOT = Path(__file__).resolve().parents[2]


def load_tool():
    path = REPO_ROOT / "scripts/admin/clear_drain_undriven_records.py"
    spec = importlib.util.spec_from_file_location("clear_drain_undriven_records_under_test", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


tool = load_tool()
prune = tool.prune

CREATED = "created, which the drain doesn't drive"
RESTORING = "restoring, which the drain doesn't drive"
NODE_ID = "019e0000-0000-7000-8000-0000000000aa"
OTHER_NODE_ID = "019e0000-0000-7000-8000-0000000000bb"
NODE_NAME = "worker-a"
OTHER_NODE_NAME = "worker-b"
MANAGER_POD = "sandbox-manager-a"
STARTED_AT = "2026-01-01 00:00:00+00"
GENERATION = 1767225600000000  # STARTED_AT in microseconds


def sid(n: int) -> str:
    return f"019e0000-0000-7000-8000-{n:012x}"


class Db:
    def __init__(self, url: str) -> None:
        self.url = url
        self.conn = psycopg.connect(url, autocommit=True)
        self.now = int(self.one("SELECT EXTRACT(EPOCH FROM now())::bigint"))
        self.org = self.one("INSERT INTO organizations (name, slug) VALUES ('o', 'o') RETURNING id")
        self.user = self.one(
            "INSERT INTO users (email, password_hash, display_name, org_id, role) "
            "VALUES ('user@example.com', 'x', 'u', %s, 'member') RETURNING id",
            (self.org,),
        )
        for node_id, name in ((NODE_ID, NODE_NAME), (OTHER_NODE_ID, OTHER_NODE_NAME)):
            self.run("INSERT INTO nodes (id, role, managed_by) VALUES (%s, 'worker', 'k8s')", (node_id,))
            self.run("INSERT INTO node_k8s (node_id, k8s_node_name) VALUES (%s, %s)", (node_id, name))

    def one(self, query: str, params: tuple[Any, ...] = ()) -> Any:
        row = self.conn.execute(query, params).fetchone()
        assert row is not None
        return row[0]

    def run(self, query: str, params: tuple[Any, ...] = ()) -> None:
        self.conn.execute(query, params)

    def sandbox(
        self,
        sandbox_id: str,
        lifecycle: str,
        *,
        active_node_id: str | None = None,
        activity: bool = False,
        pinned: str | None = None,
    ) -> None:
        self.run(
            "INSERT INTO sandboxes (id, user_id, org_id, network_policy_generation, lifecycle, "
            "active_node_id, last_command_at, current_local_artifact_id, "
            "current_local_artifact_kind, current_local_artifact_origin) "
            "VALUES (%s, %s, %s, 1, %s, %s, %s, %s, %s, %s)",
            (
                sandbox_id,
                self.user,
                self.org,
                lifecycle,
                active_node_id,
                "2026-01-01 00:00:00+00" if activity else None,
                pinned,
                "full" if pinned else None,
                "suspend" if pinned else None,
            ),
        )

    def snapshot(
        self,
        sandbox_id: str,
        *,
        state: str = "ready",
        storage: bool = True,
        orphaned: bool = False,
        artifact: str | None = None,
    ) -> None:
        snap = self.one(
            "INSERT INTO snapshots (sandbox_id, type, state, org_id, local_artifact_id, "
            "artifact_kind, artifact_origin) VALUES (%s, 'full', %s, %s, %s, %s, %s) RETURNING id",
            (sandbox_id, state, self.org, artifact, "full" if artifact else None,
             "suspend" if artifact else None),
        )
        if storage:
            self.run(
                "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, "
                "org_id, orphaned_at) VALUES (%s, 's3://example-snapshots/x', %s, %s)",
                (snap, self.org, "2026-01-01 00:00:00+00" if orphaned else None),
            )

    def execution(self, sandbox_id: str, node_name: str, *, active: bool) -> None:
        generation = uuid.uuid4().int % 1000000
        self.run(
            "INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, "
            "pod_namespace, k8s_node_name, state, active) "
            "VALUES (%s, %s, %s, 'sandboxes', %s, 'created', %s)",
            (sandbox_id, generation, f"pod-{generation}", node_name, active),
        )

    def drain(
        self,
        pending: list[dict[str, Any]],
        *,
        engine: str | None = "v2",
        phase: str | None = "draining",
        report_age: int | None = 10,
        started_at: str = STARTED_AT,
        generation: int = GENERATION,
    ) -> None:
        status: dict[str, Any] = {"generation": generation, "deadline_at": self.now}
        if report_age is not None:
            status["report"] = {
                "reported_at": self.now - report_age,
                "evacuated_grew_at": self.now,
                "pending": pending,
            }
        self.run(
            "UPDATE nodes SET drain_engine = %s, drain_phase = %s, drain_started_at = %s, "
            "drain_status = %s::jsonb WHERE id = %s",
            (engine, phase, started_at, json.dumps(status), NODE_ID),
        )

    def store_report(self, pending: list[dict[str, Any]], *, ahead: int = 5) -> None:
        """What the controller's next tick stores: a report listed after now."""
        self.run(
            "UPDATE nodes SET drain_status = jsonb_set(jsonb_set(drain_status, "
            "'{report,pending}', %s::jsonb), '{report,reported_at}', "
            "to_jsonb(EXTRACT(EPOCH FROM clock_timestamp())::bigint + %s)) WHERE id = %s",
            (json.dumps(pending), ahead, NODE_ID),
        )

    def pending(self) -> list[dict[str, Any]]:
        return list(self.one("SELECT drain_status->'report'->'pending' FROM nodes WHERE id = %s", (NODE_ID,)))


def entry(
    sandbox_id: str,
    reason: str = CREATED,
    *,
    age_hours: float = 48,
    now: int,
    running: bool = False,
    pool_member: bool = False,
    wait: str = "external",
    since: bool = True,
) -> dict[str, Any]:
    value: dict[str, Any] = {
        "sandbox_id": sandbox_id,
        "wait": wait,
        "running": running,
        "reason": reason,
        "pool_member": pool_member,
    }
    if since:
        value["since"] = int(now - age_hours * 3600)
    return value


class FakeClock:
    """`time` for the canary wait: sleeping advances the clock at once."""

    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class FakeKubectl:
    """`kubectl` as the tool calls it: psql through the bastion (run as one
    read-only transaction on the test database), the sandbox and
    sandbox-manager pod listings, and `exec` into sandbox-manager."""

    def __init__(self, db: Db) -> None:
        self.db = db
        self.calls: list[list[str]] = []
        self.sandbox_pods: list[tuple[str, str, str]] = []  # (sandbox_id, node, phase)
        self.manager_phase = "Running"
        self.delete_exit: dict[str, int] = {}
        self.on_delete: Callable[[str], None] | None = None

    def __call__(self, cmd: list[str], *, input_text: str | None = None, timeout=None, check=True):
        self.calls.append(list(cmd))
        assert cmd[:3] == ["kubectl", "--context", "example-cluster"], cmd
        rest = cmd[3:]
        if "psql" in rest:
            return self._completed(self._psql(input_text or ""))
        if "get" in rest and "pods" in rest:
            if "-l" in rest:
                items = [self._pod(MANAGER_POD, NODE_NAME, self.manager_phase, {})]
            else:
                items = [
                    self._pod(f"sbx-{i}", node, phase, {prune.SANDBOX_ID_METADATA_KEY: sbx})
                    for i, (sbx, node, phase) in enumerate(self.sandbox_pods)
                ]
            return self._completed(json.dumps({"items": items}))
        if "exec" in rest and MANAGER_POD in rest:
            sandbox_id = rest[rest.index("delete") + 1]
            code = self.delete_exit.get(sandbox_id, 0)
            if code == 0 and self.on_delete is not None:
                self.on_delete(sandbox_id)
            return self._completed("" if code == 0 else "delete failed", code)
        raise AssertionError(f"unexpected kubectl call: {cmd}")

    def deletes(self) -> list[str]:
        return [c[c.index("delete") + 1] for c in self.calls if prune.SBXMGR_BIN in c]

    def execs(self) -> list[list[str]]:
        return [c for c in self.calls if "exec" in c]

    def _psql(self, script: str) -> str:
        head = "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;\nCOPY (\n"
        tail = "\n) TO STDOUT WITH CSV;\nCOMMIT;\n"
        assert script.startswith(head) and script.endswith(tail), script[:200]
        query = script[len(head) : -len(tail)]
        out = io.BytesIO()
        with psycopg.connect(self.db.url) as conn:
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            with conn.cursor().copy(f"COPY ({query}) TO STDOUT WITH CSV") as copy:
                for data in copy:
                    out.write(bytes(data))
        return out.getvalue().decode()

    @staticmethod
    def _pod(name: str, node: str, phase: str, labels: dict[str, str]) -> dict[str, Any]:
        return {
            "metadata": {"name": name, "labels": labels},
            "spec": {"nodeName": node},
            "status": {"phase": phase},
        }

    @staticmethod
    def _completed(stdout: str, code: int = 0):
        import subprocess

        return subprocess.CompletedProcess([], code, stdout=stdout, stderr="")


class ClearDrainUndrivenRecordsTests(unittest.TestCase):
    template: str = ""

    @classmethod
    def setUpClass(cls) -> None:
        admin_url = pg.database_url()
        cls.template = f"clear_drain_template_{uuid.uuid4().hex}"
        with psycopg.connect(admin_url, autocommit=True) as admin:
            admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(cls.template)))
        pg.apply_migrations(make_conninfo(admin_url, dbname=cls.template))

    @classmethod
    def tearDownClass(cls) -> None:
        with psycopg.connect(pg.database_url(), autocommit=True) as admin:
            admin.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(cls.template))
            )

    def setUp(self) -> None:
        admin_url = pg.database_url()
        name = f"clear_drain_{uuid.uuid4().hex}"
        with psycopg.connect(admin_url, autocommit=True) as admin:
            admin.execute(
                sql.SQL("CREATE DATABASE {} TEMPLATE {}").format(
                    sql.Identifier(name), sql.Identifier(self.template)
                )
            )

        def drop() -> None:
            self.db.conn.close()
            with psycopg.connect(admin_url, autocommit=True) as admin:
                admin.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name)))

        self.db = Db(make_conninfo(admin_url, dbname=name))
        self.addCleanup(drop)
        self.kubectl = FakeKubectl(self.db)
        patcher = mock.patch.object(prune, "run", self.kubectl)
        patcher.start()
        self.addCleanup(patcher.stop)
        clock = mock.patch.object(tool, "time", FakeClock())
        clock.start()
        self.addCleanup(clock.stop)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name)
        self.addCleanup(self.assert_no_forbidden_flags)

    def assert_no_forbidden_flags(self) -> None:
        for call in self.kubectl.calls:
            for flag in tool.FORBIDDEN_DELETE_FLAGS:
                self.assertNotIn(flag, call)
            if prune.SBXMGR_BIN in call:
                self.assertEqual(call[-3:-1], ["delete", call[-2]])
                self.assertEqual(call[-1], "--blocking")
                self.assertEqual(str(uuid.UUID(call[-2])), call[-2])

    # -- helpers ---------------------------------------------------------

    def e(self, sandbox_id: str, reason: str = CREATED, **kw: Any) -> dict[str, Any]:
        return entry(sandbox_id, reason, now=self.db.now, **kw)

    def main(self, *argv: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = tool.main(list(argv))
        return code, out.getvalue(), err.getvalue()

    def plan(self, *extra: str, node: str = NODE_ID) -> tuple[int, dict[str, dict[str, str]]]:
        (self.out / "manifest.csv").unlink(missing_ok=True)
        (self.out / "plan.json").unlink(missing_ok=True)
        code, _out, err = self.main(
            "plan", "--context", "example-cluster", "--node", node, "--output-dir", str(self.out), *extra
        )
        manifest: dict[str, dict[str, str]] = {}
        path = self.out / "manifest.csv"
        if code == 0:
            with path.open() as fh:
                manifest = {row["sandbox_id"]: row for row in csv.DictReader(fh)}
        else:
            self.assertIn("refused", err)
            self.assertFalse(path.exists())
        return code, manifest

    def apply(self, *extra: str) -> tuple[int, str, str]:
        return self.main(
            "apply", "--context", "example-cluster", "--plan", str(self.out / "plan.json"),
            "--run-id", "unit-test", "--canary-wait-seconds", "3", "--poll-seconds", "1", *extra,
        )

    def assert_twin(self, manifest: dict[str, dict[str, str]], skipped: str, selected: str, why: str) -> None:
        self.assertEqual(manifest[selected]["decision"], "select", manifest[selected])
        self.assertEqual(manifest[skipped]["decision"], "skip", manifest[skipped])
        self.assertIn(why, manifest[skipped]["skip_reasons"].split(";"))

    # -- plan: entry rules -------------------------------------------------

    def test_selects_both_shapes_and_writes_the_plan(self) -> None:
        self.db.sandbox(sid(1), "created")
        self.db.sandbox(sid(2), "suspended")
        self.db.snapshot(sid(2))
        self.db.drain([self.e(sid(1)), self.e(sid(2), RESTORING)])
        code, manifest = self.plan(node=NODE_NAME)
        self.assertEqual(code, 0)
        self.assertEqual({k: v["decision"] for k, v in manifest.items()}, {sid(1): "select", sid(2): "select"})
        plan = json.loads((self.out / "plan.json").read_text())
        self.assertEqual(plan["node_id"], NODE_ID)
        self.assertEqual(plan["k8s_node_name"], NODE_NAME)
        self.assertEqual(plan["generation"], GENERATION)
        self.assertEqual(plan["report_reported_at"], self.db.now - 10)
        self.assertEqual([s["sandbox_id"] for s in plan["selected"]], [sid(1), sid(2)])
        digest = plan.pop("digest")
        self.assertEqual(digest, tool.digest_of(plan))
        self.assertEqual(self.kubectl.deletes(), [])

    def test_reason_text_must_match_exactly(self) -> None:
        for n in (1, 2, 3, 4):
            self.db.sandbox(sid(n), "created")
        self.db.drain([
            self.e(sid(1), "started, which the drain doesn't drive"),
            self.e(sid(2), CREATED + ": suspend publication is pending"),
            self.e(sid(3), "Created, which the drain doesn't drive"),
            self.e(sid(4)),
        ])
        _, manifest = self.plan()
        for n in (1, 2, 3):
            self.assert_twin(manifest, sid(n), sid(4), "reason_not_selected")

    def test_running_pool_member_and_wait(self) -> None:
        for n in (1, 2, 3, 4):
            self.db.sandbox(sid(n), "created")
        self.db.drain([
            self.e(sid(1), running=True),
            self.e(sid(2), pool_member=True),
            self.e(sid(3), wait="moving"),
            self.e(sid(4)),
        ])
        _, manifest = self.plan()
        self.assert_twin(manifest, sid(1), sid(4), "running")
        self.assert_twin(manifest, sid(2), sid(4), "pool_member")
        self.assert_twin(manifest, sid(3), sid(4), "wait_not_external")

    def test_age_rule_and_missing_since(self) -> None:
        for n in (1, 2, 3):
            self.db.sandbox(sid(n), "created")
        self.db.drain([self.e(sid(1), age_hours=23), self.e(sid(2), since=False), self.e(sid(3), age_hours=25)])
        _, manifest = self.plan()
        self.assert_twin(manifest, sid(1), sid(3), "younger_than_min_age")
        self.assert_twin(manifest, sid(2), sid(3), "since_missing")
        _, manifest = self.plan("--min-age-hours", "9")
        self.assertEqual(manifest[sid(1)]["decision"], "select")

    def test_min_age_hours_floor(self) -> None:
        with self.assertRaises(SystemExit):
            with contextlib.redirect_stderr(io.StringIO()):
                tool.parse_args(["plan", "--context", "c", "--node", "n", "--output-dir", "d", "--min-age-hours", "8"])
        args = tool.parse_args(["plan", "--context", "c", "--node", "n", "--output-dir", "d", "--min-age-hours", "9"])
        self.assertEqual(args.min_age_hours, 9)
        self.assertEqual(tool.parse_args(["plan", "--context", "c", "--node", "n", "--output-dir", "d"]).min_age_hours, 24)

    def test_listed_more_than_once(self) -> None:
        self.db.sandbox(sid(1), "created")
        self.db.sandbox(sid(2), "created")
        self.db.drain([self.e(sid(1)), self.e(sid(1), "an activation admitted before the seal is in flight"), self.e(sid(2))])
        _, manifest = self.plan()
        self.assertEqual(manifest[sid(2)]["decision"], "select")
        plan = json.loads((self.out / "plan.json").read_text())
        self.assertEqual([s["sandbox_id"] for s in plan["selected"]], [sid(2)])

    def test_active_execution_on_this_node(self) -> None:
        self.db.sandbox(sid(1), "created")
        self.db.sandbox(sid(2), "created")
        self.db.execution(sid(1), NODE_NAME, active=True)
        self.db.execution(sid(2), NODE_NAME, active=False)
        self.db.drain([self.e(sid(1)), self.e(sid(2))])
        _, manifest = self.plan()
        self.assert_twin(manifest, sid(1), sid(2), "active_execution_on_node")

    def test_control_plane_active_on_this_node(self) -> None:
        self.db.sandbox(sid(1), "created", active_node_id=NODE_ID)
        self.db.sandbox(sid(2), "created", active_node_id=OTHER_NODE_ID)
        self.db.drain([self.e(sid(1)), self.e(sid(2))])
        _, manifest = self.plan()
        self.assert_twin(manifest, sid(1), sid(2), "control_plane_active_on_this_node")

    def test_live_sandbox_pod_on_this_node(self) -> None:
        for n in (1, 2, 3):
            self.db.sandbox(sid(n), "created")
        self.kubectl.sandbox_pods = [
            (sid(1), NODE_NAME, "Running"),
            (sid(2), OTHER_NODE_NAME, "Running"),
            (sid(3), NODE_NAME, "Succeeded"),
        ]
        self.db.drain([self.e(sid(1)), self.e(sid(2)), self.e(sid(3))])
        _, manifest = self.plan()
        self.assert_twin(manifest, sid(1), sid(2), "live_sandbox_pod_on_node")
        self.assertEqual(manifest[sid(3)]["decision"], "select")

    def test_restoring_needs_suspended_with_a_restorable_snapshot(self) -> None:
        artifact = str(uuid.uuid4())
        self.db.sandbox(sid(1), "started")
        self.db.snapshot(sid(1))
        self.db.sandbox(sid(2), "suspended")
        self.db.snapshot(sid(2), orphaned=True)
        self.db.sandbox(sid(3), "suspended")
        self.db.snapshot(sid(3), storage=False)
        self.db.sandbox(sid(4), "suspended", pinned=artifact)
        self.db.snapshot(sid(4))  # ready, but not the pinned artifact
        self.db.sandbox(sid(5), "suspended")
        self.db.snapshot(sid(5))
        self.db.snapshot(sid(5), state="creating", storage=False)
        self.db.sandbox(sid(6), "suspended", pinned=artifact)
        self.db.snapshot(sid(6), artifact=artifact)
        self.db.sandbox(sid(7), "suspended")
        self.db.snapshot(sid(7))
        self.db.drain([self.e(sid(n), RESTORING) for n in range(1, 8)] + [self.e(sid(8), RESTORING)])
        _, manifest = self.plan()
        self.assert_twin(manifest, sid(1), sid(7), "restoring_control_plane_lifecycle:started")
        self.assert_twin(manifest, sid(2), sid(7), "no_ready_full_snapshot_in_storage")
        self.assert_twin(manifest, sid(3), sid(7), "no_ready_full_snapshot_in_storage")
        self.assert_twin(manifest, sid(4), sid(6), "pinned_artifact_not_ready_in_storage")
        self.assert_twin(manifest, sid(5), sid(7), "snapshot_upload_in_flight")
        self.assert_twin(manifest, sid(8), sid(7), "restoring_control_plane_lifecycle:None")

    def test_created_lifecycle_rule_and_include_id(self) -> None:
        self.db.sandbox(sid(1), "creating")
        self.db.sandbox(sid(2), "started")
        self.db.sandbox(sid(3), "suspended")
        self.db.snapshot(sid(3))
        self.db.sandbox(sid(4), "created")
        self.db.sandbox(sid(6), "creating", active_node_id=NODE_ID)
        # sid(5) has no control-plane row: deleted there.
        self.db.drain([self.e(sid(n)) for n in range(1, 7)])
        _, manifest = self.plan()
        self.assert_twin(manifest, sid(1), sid(4), "created_control_plane_lifecycle:creating")
        self.assert_twin(manifest, sid(2), sid(4), "created_control_plane_lifecycle:started")
        self.assertEqual(manifest[sid(3)]["decision"], "select")
        self.assertEqual(manifest[sid(5)]["decision"], "select")
        _, manifest = self.plan("--include-id", sid(1), "--include-id", sid(6))
        self.assertEqual(manifest[sid(1)]["decision"], "select")
        self.assertEqual(manifest[sid(2)]["decision"], "skip")
        # --include-id overrides only the lifecycle rule.
        self.assertEqual(manifest[sid(6)]["skip_reasons"], "control_plane_active_on_this_node")
        plan = json.loads((self.out / "plan.json").read_text())
        self.assertEqual(plan["include_ids"], sorted([sid(1), sid(6)]))

    def test_created_excludes_recorded_activity_pins_and_unrestorable_suspended(self) -> None:
        self.db.sandbox(sid(1), "created", activity=True)
        self.db.sandbox(sid(2), "created", pinned=str(uuid.uuid4()))
        self.db.sandbox(sid(3), "suspended")
        self.db.snapshot(sid(3), orphaned=True)
        self.db.sandbox(sid(4), "created")
        self.db.drain([self.e(sid(n)) for n in range(1, 5)])
        _, manifest = self.plan()
        self.assert_twin(manifest, sid(1), sid(4), "control_plane_recorded_activity")
        self.assert_twin(manifest, sid(2), sid(4), "control_plane_pins_artifact")
        self.assert_twin(manifest, sid(3), sid(4), "no_ready_full_snapshot_in_storage")

    # -- plan: node gate ---------------------------------------------------

    def test_node_gate(self) -> None:
        self.db.sandbox(sid(1), "created")
        pending = [self.e(sid(1))]
        cases = [
            ({"phase": "drained"}, "not draining"),
            ({"engine": None}, "v1 drain"),
            ({"report_age": tool.REPORT_MAX_AGE_SECONDS + 1}, "stale report"),
            ({"report_age": None}, "no report"),
            ({"generation": GENERATION + 1}, "generation mismatch"),
        ]
        for change, label in cases:
            with self.subTest(label):
                self.db.drain(pending, **change)
                self.assertEqual(self.plan()[0], 2)
        self.db.drain(pending, report_age=tool.REPORT_MAX_AGE_SECONDS - 1)
        self.assertEqual(self.plan()[0], 0)
        self.assertEqual(self.plan(node="unknown-node")[0], 2)
        self.assertEqual(self.kubectl.deletes(), [])

    # -- apply -------------------------------------------------------------

    def planned(self, ids: list[int]) -> None:
        for n in ids:
            self.db.sandbox(sid(n), "created")
        self.db.drain([self.e(sid(n)) for n in ids])
        self.assertEqual(self.plan()[0], 0)

    def test_apply_without_live_execs_nothing(self) -> None:
        self.planned([1, 2])
        self.kubectl.calls.clear()
        code, out, _ = self.apply()
        self.assertEqual(code, 0)
        self.assertEqual(self.kubectl.execs(), [])
        self.assertIn(f"{prune.SBXMGR_BIN} delete {sid(1)} --blocking", out)
        self.assertIn(f"exec {MANAGER_POD} -c sandbox-manager", out)

    def test_apply_refuses_a_restarted_drain_and_twin_proceeds(self) -> None:
        self.planned([1])
        self.db.drain([self.e(sid(1))], started_at="2026-01-02 00:00:00+00", generation=GENERATION + 86400000000)
        code, _, err = self.apply("--live")
        self.assertEqual(code, 2, err)
        self.assertEqual(self.kubectl.deletes(), [])
        self.db.drain([self.e(sid(1))])
        self.assertEqual(self.apply("--live")[0], 0)
        self.assertEqual(self.kubectl.deletes(), [sid(1)])

    def test_apply_refuses_when_no_longer_draining(self) -> None:
        self.planned([1])
        self.db.drain([self.e(sid(1))], phase="drained")
        self.assertEqual(self.apply("--live")[0], 2)
        self.assertEqual(self.kubectl.deletes(), [])

    def test_apply_leaves_ids_no_longer_pending_or_changed(self) -> None:
        self.planned([1, 2, 3])
        self.db.run("UPDATE sandboxes SET last_command_at = now() WHERE id = %s", (sid(2),))
        self.db.drain([self.e(sid(2)), self.e(sid(3))])  # sid(1) left pending
        code, out, _ = self.apply("--live", "--canary", "5")
        self.assertEqual(code, 0)
        self.assertEqual(self.kubectl.deletes(), [sid(3)])
        self.assertIn(f"left alone {sid(1)}: no_longer_pending", out)
        self.assertIn(f"left alone {sid(2)}: no_longer_selected:control_plane_recorded_activity", out)

    def test_apply_leaves_an_id_whose_evidence_changed(self) -> None:
        self.planned([1, 2])
        self.db.drain([self.e(sid(1), age_hours=60), self.e(sid(2))])
        code, out, _ = self.apply("--live", "--canary", "5")
        self.assertEqual(code, 0)
        self.assertEqual(self.kubectl.deletes(), [sid(2)])
        self.assertIn(f"left alone {sid(1)}: evidence_changed", out)

    def test_apply_stops_at_the_first_failed_delete(self) -> None:
        self.planned([1, 2, 3])
        self.kubectl.delete_exit[sid(2)] = 1
        code, _, _ = self.apply("--live", "--canary", "5")
        self.assertEqual(code, 1)
        self.assertEqual(self.kubectl.deletes(), [sid(1), sid(2)])
        with (self.out / "results-unit-test.csv").open() as fh:
            rows = list(csv.DictReader(fh))
        self.assertEqual([(r["sandbox_id"], r["action"], r["exit_status"]) for r in rows],
                         [(sid(1), "deleted", "0"), (sid(2), "delete_failed", "1")])

    def recheck_fixture(self, *, change_later_id: bool) -> None:
        self.planned([1, 2, 3])

        def on_delete(sandbox_id: str) -> None:
            if change_later_id and sandbox_id == sid(1):
                self.db.run("UPDATE sandboxes SET last_command_at = now() WHERE id = %s", (sid(3),))

        self.kubectl.on_delete = on_delete

    def test_recheck_leaves_an_id_whose_evidence_changed_after_a_batch(self) -> None:
        self.recheck_fixture(change_later_id=True)
        code, out, _ = self.apply("--live", "--canary", "5", "--recheck-every", "1")
        self.assertEqual(code, 0)
        self.assertEqual(self.kubectl.deletes(), [sid(1), sid(2)])
        self.assertIn(f"left alone {sid(3)}: no_longer_selected:control_plane_recorded_activity", out)
        with (self.out / "results-unit-test.csv").open() as fh:
            actions = {r["sandbox_id"]: r["action"] for r in csv.DictReader(fh)}
        self.assertEqual(actions, {sid(1): "deleted", sid(2): "deleted", sid(3): "left_alone"})

    def test_recheck_twin_deletes_the_later_id_when_nothing_changed(self) -> None:
        self.recheck_fixture(change_later_id=False)
        self.assertEqual(self.apply("--live", "--canary", "5", "--recheck-every", "1")[0], 0)
        self.assertEqual(self.kubectl.deletes(), [sid(1), sid(2), sid(3)])

    def test_recheck_refuses_a_restarted_drain_mid_run(self) -> None:
        self.planned([1, 2])
        self.kubectl.on_delete = lambda _sid: self.db.drain(
            [self.e(sid(2))], started_at="2026-01-02 00:00:00+00", generation=GENERATION + 86400000000
        )
        self.assertEqual(self.apply("--live", "--canary", "5", "--recheck-every", "1")[0], 1)
        self.assertEqual(self.kubectl.deletes(), [sid(1)])

    def test_recheck_every_must_be_positive(self) -> None:
        base = ["apply", "--context", "c", "--plan", "p", "--run-id", "r"]
        self.assertEqual(tool.parse_args(base).recheck_every, 25)
        self.assertEqual(tool.parse_args([*base, "--recheck-every", "1"]).recheck_every, 1)
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            tool.parse_args([*base, "--recheck-every", "0"])

    def test_run_id_is_a_safe_file_name_component(self) -> None:
        base = ["apply", "--context", "c", "--plan", "p", "--run-id"]
        for good in ("kind1", "run-2026.01_a"):
            self.assertEqual(tool.parse_args([*base, good]).run_id, good)
        for bad in ("../x", "a/b", "..", "a..b", "a\\b", "/abs", "", ".hidden", "-x"):
            with self.subTest(bad=bad), self.assertRaises(SystemExit), \
                    contextlib.redirect_stderr(io.StringIO()):
                tool.parse_args([*base, bad])

    def test_apply_respects_max(self) -> None:
        self.planned([1, 2, 3])
        self.assertEqual(self.apply("--live", "--canary", "5", "--max", "2")[0], 0)
        self.assertEqual(self.kubectl.deletes(), [sid(1), sid(2)])

    def test_apply_refuses_a_manager_pod_not_running(self) -> None:
        self.planned([1])
        self.kubectl.manager_phase = "Pending"
        self.assertEqual(self.apply("--live")[0], 2)
        self.assertEqual(self.kubectl.deletes(), [])

    def test_apply_refuses_a_tampered_plan(self) -> None:
        self.planned([1])
        path = self.out / "plan.json"
        plan = json.loads(path.read_text())
        plan["selected"].append({"sandbox_id": sid(9), "shape": "created", "evidence": {}})
        path.write_text(json.dumps(plan))
        self.assertEqual(self.apply("--live")[0], 2)
        self.assertEqual(self.kubectl.deletes(), [])

    def canary_fixture(self) -> None:
        self.planned([1, 2, 3])

    def test_canary_gate_proceeds_once_the_canary_left_pending(self) -> None:
        self.canary_fixture()
        self.kubectl.on_delete = lambda sandbox_id: self.db.store_report(
            [p for p in self.db.pending() if p["sandbox_id"] != sandbox_id]
        )
        code, out, err = self.apply("--live")
        self.assertEqual(code, 0, err)
        self.assertEqual(self.kubectl.deletes(), [sid(1), sid(2), sid(3)])
        self.assertIn("remaining pending: 0", out)

    def test_canary_gate_refuses_when_the_canary_is_still_pending(self) -> None:
        self.canary_fixture()
        self.kubectl.on_delete = lambda _sandbox_id: self.db.store_report(self.db.pending())
        code, _, err = self.apply("--live")
        self.assertEqual(code, 1)
        self.assertIn("canary ids still pending", err)
        self.assertEqual(self.kubectl.deletes(), [sid(1)])

    def test_canary_gate_refuses_when_another_entry_changed_reason(self) -> None:
        self.canary_fixture()

        def moved(sandbox_id: str) -> None:
            rest = [p for p in self.db.pending() if p["sandbox_id"] != sandbox_id]
            rest[0]["reason"] = "the node refuses its suspend"
            self.db.store_report(rest)

        self.kubectl.on_delete = moved
        code, _, err = self.apply("--live")
        self.assertEqual(code, 1)
        self.assertIn("moved to a different reason", err)
        self.assertEqual(self.kubectl.deletes(), [sid(1)])

    def test_canary_gate_refuses_without_a_newer_report(self) -> None:
        self.canary_fixture()
        code, _, err = self.apply("--live")
        self.assertEqual(code, 1)
        self.assertIn("no report stored after the canary", err)
        self.assertEqual(self.kubectl.deletes(), [sid(1)])

    def test_delete_command_is_exact(self) -> None:
        args = tool.parse_args(["apply", "--context", "example-cluster", "--plan", "p", "--run-id", "r"])
        cmd = tool.delete_command(args, MANAGER_POD, sid(1).upper())
        self.assertEqual(
            cmd,
            ["kubectl", "--context", "example-cluster", "-n", "space", "exec", MANAGER_POD,
             "-c", "sandbox-manager", "--", prune.SBXMGR_BIN, "delete", sid(1), "--blocking"],
        )
        with self.assertRaises(ValueError):
            tool.delete_command(args, MANAGER_POD, "--all")

    # -- verify ------------------------------------------------------------

    def test_verify_counts_pending_per_reason(self) -> None:
        self.db.drain([self.e(sid(1)), self.e(sid(2)), self.e(sid(3), RESTORING)], phase="drained")
        code, out, _ = self.main("verify", "--context", "example-cluster", "--node", NODE_NAME)
        self.assertEqual(code, 0)
        self.assertIn(f"2\t{CREATED}", out)
        self.assertIn(f"1\t{RESTORING}", out)
        self.assertIn("remaining pending: 3", out)


if __name__ == "__main__":
    unittest.main()
