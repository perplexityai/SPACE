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
import os
import subprocess
import sys
import tempfile
import time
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
CSV_DEFAULT_FIELD_LIMIT = 131072


def sid(n: int) -> str:
    return f"019e0000-0000-7000-8000-{n:012x}"


def artifact(n: int) -> str:
    return f"019e0000-0000-7000-9000-{n:012x}"


class Db:
    def __init__(self, url: str) -> None:
        self.url = url
        self.conn = psycopg.connect(url, autocommit=True)
        self.now = int(self.one("SELECT floor(EXTRACT(EPOCH FROM now()))::bigint"))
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
        target_node_id: str | None = None,
        placement_changed_at: str | None = None,
        activity: bool = False,
        pinned: str | None = None,
    ) -> None:
        self.run(
            "INSERT INTO sandboxes (id, user_id, org_id, network_policy_generation, lifecycle, "
            "active_node_id, target_node_id, placement_changed_at, last_command_at, "
            "current_local_artifact_id, current_local_artifact_kind, current_local_artifact_origin) "
            "VALUES (%s, %s, %s, 1, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                sandbox_id,
                self.user,
                self.org,
                lifecycle,
                active_node_id,
                target_node_id,
                placement_changed_at,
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
        kind: str = "full",
        storage: bool = True,
        orphaned: bool = False,
        local_artifact: str | None = None,
        at: str = "2026-01-01 12:00:00+00",
    ) -> None:
        snap = self.one(
            "INSERT INTO snapshots (sandbox_id, type, state, org_id, local_artifact_id, "
            "artifact_kind, artifact_origin, timestamp) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING id",
            (sandbox_id, kind, state, self.org, local_artifact, kind if local_artifact else None,
             "suspend" if local_artifact else None, at),
        )
        if storage:
            self.run(
                "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, "
                "org_id, orphaned_at) VALUES (%s, 's3://example-snapshots/x', %s, %s)",
                (snap, self.org, "2026-01-01 00:00:00+00" if orphaned else None),
            )

    def orphan_locations(self, sandbox_id: str) -> None:
        self.run(
            "UPDATE snapshot_storage_locations SET orphaned_at = now() WHERE snapshot_id IN "
            "(SELECT id FROM snapshots WHERE sandbox_id = %s)",
            (sandbox_id,),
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
        blocked: list[dict[str, Any]] | None = None,
        unrecorded: list[dict[str, Any]] | None = None,
    ) -> None:
        status: dict[str, Any] = {"generation": generation, "deadline_at": self.now}
        if report_age is not None:
            status["report"] = {
                "reported_at": self.now - report_age,
                "evacuated_grew_at": self.now,
                "pending": pending,
                "blocked": blocked or [],
                "unrecorded": unrecorded or [],
            }
        self.run(
            "UPDATE nodes SET drain_engine = %s, drain_phase = %s, drain_started_at = %s, "
            "drain_status = %s::jsonb WHERE id = %s",
            (engine, phase, started_at, json.dumps(status), NODE_ID),
        )

    def store_report(self, pending: list[dict[str, Any]]) -> None:
        """What the controller's next tick stores, dated by the database clock."""
        self.run(
            "UPDATE nodes SET drain_status = jsonb_set(jsonb_set(drain_status, "
            "'{report,pending}', %s::jsonb), '{report,reported_at}', "
            "to_jsonb(floor(EXTRACT(EPOCH FROM clock_timestamp()))::bigint)) WHERE id = %s",
            (json.dumps(pending), NODE_ID),
        )

    def set_blocked(self, blocked: list[dict[str, Any]]) -> None:
        """The stored report's `blocked`, as the node's last report gave it."""
        self.run(
            "UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,blocked}', %s::jsonb) "
            "WHERE id = %s",
            (json.dumps(blocked), NODE_ID),
        )

    def pending(self) -> list[dict[str, Any]]:
        return list(self.one("SELECT drain_status->'report'->'pending' FROM nodes WHERE id = %s", (NODE_ID,)))


def entry(
    sandbox_id: str,
    reason: str = CREATED,
    *,
    age_hours: float = 48,
    now: int,
    omit: tuple[str, ...] = (),
    **fields: Any,
) -> dict[str, Any]:
    value: dict[str, Any] = {
        "sandbox_id": sandbox_id,
        "wait": "external",
        "running": False,
        "reason": reason,
        "pool_member": False,
        "since": int(now - age_hours * 3600),
        **fields,
    }
    for key in omit:
        value.pop(key)
    return value


def local_meta(local_artifact_id: str, created_at: str = "2026-01-01T12:00:00Z") -> str:
    return json.dumps({"version": 2, "sandbox_id": "x", "local_artifact_id": local_artifact_id,
                       "created_at": created_at})


class FakeClock:
    """`time` for the tool's waits: sleeping advances the clock at once, and
    lets the fake controller store any report it has scheduled."""

    def __init__(self, on_sleep: Callable[[], None]) -> None:
        self.now = 0.0
        self.on_sleep = on_sleep

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds
        self.on_sleep()


class FakeKubectl:
    """`kubectl` as the tool calls it: psql through the bastion (run as one
    read-only transaction on the test database), the sandbox and
    sandbox-manager pod listings, and `exec` into sandbox-manager: the
    read-only snapshot read and the delete. A delete schedules the
    controller's next report, which is stored on the tool's next wait."""

    def __init__(self, db: Db) -> None:
        self.db = db
        self.calls: list[list[str]] = []
        self.sandbox_pods: list[tuple[str, str, str]] = []  # (sandbox_id, node, phase)
        self.manager_phase = "Running"
        self.managers_present = True
        # A new sandbox-manager pod name on every lookup, as after a restart.
        self.rotate_manager = False
        self.manager_lookups = 0
        self.served: set[str] = {MANAGER_POD}
        self.fail_psql = False
        self.state_reads: list[tuple[int, set[str]]] = []
        # The `blocked` of the report stored after a delete; None: unchanged.
        self.blocked_next: list[dict[str, Any]] | None = None
        self.after_store: Callable[[], None] | None = None
        self.on_manager_lookup: Callable[[int], None] | None = None
        self.delete_exit: dict[str, int] = {}
        # sandbox_id -> (stdout, exit) of the read; unlisted: no local capture.
        self.local: dict[str, tuple[str, int]] = {}
        self.on_delete: Callable[[str], None] | None = None
        self.deleted: set[str] = set()
        self.scheduled = False
        # The pending list the controller stores after a delete; None: it stores none.
        self.report_after_delete: Callable[[], list[dict[str, Any]]] | None = (
            lambda: [p for p in self.db.pending() if p["sandbox_id"] not in self.deleted]
        )

    def __call__(self, cmd: list[str], *, input_text: str | None = None, timeout=None, check=True):
        self.calls.append(list(cmd))
        assert cmd[:3] == ["kubectl", "--context", "example-cluster"], cmd
        rest = cmd[3:]
        if "psql" in rest:
            if self.fail_psql:
                raise RuntimeError("synthetic psql failure")
            answer = self._psql(input_text or "")
            if "'evidence'" in (input_text or ""):
                # (calls so far, evidence ids answered) for each state read
                field = answer.strip()  # one CSV field, quoted
                doc = json.loads(field[1:-1].replace('""', '"') if field.startswith('"') else field)
                self.state_reads.append((len(self.calls), set(doc["evidence"])))
            return self._completed(answer)
        if "get" in rest and "pods" in rest:
            if "-l" in rest:
                self.manager_lookups += 1
                if self.on_manager_lookup is not None:
                    self.on_manager_lookup(self.manager_lookups)
                name = f"sandbox-manager-{self.manager_lookups}" if self.rotate_manager else MANAGER_POD
                self.served.add(name)
                items = [self._pod(name, NODE_NAME, self.manager_phase, {})] if self.managers_present else []
            else:
                # The API server's field selector, as kubectl passes it.
                selector = rest[rest.index("--field-selector") + 1] if "--field-selector" in rest else ""
                items = [
                    self._pod(f"sbx-{i}", node, phase, {prune.SANDBOX_ID_METADATA_KEY: sbx})
                    for i, (sbx, node, phase) in enumerate(self.sandbox_pods)
                    if selector in ("", f"spec.nodeName={node}")
                ]
            return self._completed(json.dumps({"items": items}))
        if "exec" in rest:
            assert rest[rest.index("exec") + 1] in self.served, cmd
        if "exec" in rest and "sh" in rest:
            assert rest[-2:] == [tool.SANDBOX_CACHE_DIR, rest[-1]], cmd
            stdout, code = self.local.get(rest[-1], ("", 11))
            return self._completed(stdout, code)
        if "exec" in rest:
            sandbox_id = rest[rest.index("delete") + 1]
            code = self.delete_exit.get(sandbox_id, 0)
            if code == 0:
                self.deleted.add(sandbox_id)
                self.scheduled = True
                if self.on_delete is not None:
                    self.on_delete(sandbox_id)
            return self._completed("" if code == 0 else "delete failed", code)
        raise AssertionError(f"unexpected kubectl call: {cmd}")

    def store_scheduled_report(self) -> None:
        """Store the scheduled report in the next whole database second, so
        its time is after any time the tool read before waiting."""
        if not self.scheduled or self.report_after_delete is None:
            return
        self.scheduled = False
        pending = self.report_after_delete()
        time.sleep(1.02 - time.time() % 1)
        self.db.store_report(pending)
        if self.blocked_next is not None:
            self.db.set_blocked(self.blocked_next)
        if self.after_store is not None:
            self.after_store()

    def deletes(self) -> list[str]:
        return [c[c.index("delete") + 1] for c in self.calls if prune.SBXMGR_BIN in c]

    def reads(self) -> list[list[str]]:
        return [c for c in self.calls if "exec" in c and "sh" in c]

    def execs(self) -> list[list[str]]:
        return [c for c in self.calls if "exec" in c]

    def exec_log(self) -> list[tuple[str, str, str]]:
        """(read|delete, pod, sandbox_id) for each exec, in order."""
        log = []
        for c in self.execs():
            if "psql" in c:
                continue
            pod = c[c.index("exec") + 1]
            if prune.SBXMGR_BIN in c:
                log.append(("delete", pod, c[c.index("delete") + 1]))
            else:
                log.append(("read", pod, c[-1]))
        return log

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


class ArgumentTests(unittest.TestCase):
    """Argument parsing; no database."""

    PLAN = ("plan", "--context", "c", "--node", "n", "--output-dir", "d")

    def test_min_age_hours_floor(self) -> None:
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            tool.parse_args([*self.PLAN, "--min-age-hours", "8"])
        self.assertEqual(tool.parse_args([*self.PLAN, "--min-age-hours", "9"]).min_age_hours, 9)
        self.assertEqual(tool.parse_args(list(self.PLAN)).min_age_hours, 24)

    def test_run_id_is_a_safe_file_name_component(self) -> None:
        base = ["apply", "--context", "c", "--plan", "p", "--run-id"]
        for good in ("kind1", "run-2026.01_a"):
            self.assertEqual(tool.parse_args([*base, good]).run_id, good)
        for bad in ("../x", "a/b", "..", "a..b", "a\\b", "/abs", "", ".hidden", "-x"):
            with self.subTest(bad=bad), self.assertRaises(SystemExit), \
                    contextlib.redirect_stderr(io.StringIO()):
                tool.parse_args([*base, bad])


class LocalSnapshotScriptTests(unittest.TestCase):
    """The real read script under `sh` against a temporary cache tree, and
    what each answer means for selection."""

    STORED = "019e0000-0000-7000-9000-00000000000a"

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "sandboxes"
        self.root.mkdir()
        self.sandbox = self.root / sid(1)

    def read(self, root: Path | None = None) -> tuple[int, dict[str, Any], list[str]]:
        proc = subprocess.run(
            ["sh", "-c", tool.READ_LOCAL_SNAPSHOT_SCRIPT, "sh", str(root or self.root), sid(1)],
            capture_output=True, text=True, timeout=10, check=False,
        )
        seen = tool.classify_local_read(proc.returncode, proc.stdout)
        if proc.returncode != 0:
            self.assertEqual(proc.stdout, "")
        return proc.returncode, seen, tool.local_capture_skips(seen, self.STORED)

    def snapshot_dir(self) -> Path:
        path = self.sandbox / "snapshot"
        path.mkdir(parents=True)
        return path

    def test_cache_root_missing(self) -> None:
        code, seen, skips = self.read(self.root / "missing")
        self.assertEqual((code, seen["state"], skips), (10, "cache_root_not_a_directory", ["local_snapshot_not_read"]))

    def test_sandbox_directory_missing(self) -> None:
        self.assertEqual(self.read(), (11, {"state": "no_local_capture"}, []))

    def test_directory_without_snapshot_or_vmstate(self) -> None:
        self.sandbox.mkdir()
        (self.sandbox / "rootfs").mkdir()
        self.assertEqual(self.read(), (11, {"state": "no_local_capture"}, []))

    def test_empty_snapshot_directory_is_not_read(self) -> None:
        self.snapshot_dir()
        code, seen, skips = self.read()
        self.assertEqual((code, seen["state"], skips), (13, "snapshot_directory_without_capture", ["local_snapshot_not_read"]))

    def test_vmstate_only_is_a_capture_start_would_adopt(self) -> None:
        (self.snapshot_dir() / "vmstate").write_bytes(b"x")
        code, seen, skips = self.read()
        self.assertEqual((code, seen["state"], skips),
                         (12, "capture_without_metadata", ["local_capture_is_not_the_stored_capture"]))

    def test_suspend_staging_directory_is_a_capture_once_it_holds_one(self) -> None:
        staging = self.sandbox / "snapshots"
        staging.mkdir(parents=True)  # left behind empty after every suspend
        self.assertEqual(self.read(), (11, {"state": "no_local_capture"}, []))
        (self.snapshot_dir() / "snapshot.json").write_text(local_meta(self.STORED))
        self.assertEqual(self.read()[0::2], (0, []))
        (staging / "staged-capture").mkdir()
        code, seen, skips = self.read()
        self.assertEqual((code, seen["state"], skips),
                         (12, "capture_without_metadata", ["local_capture_is_not_the_stored_capture"]))

    def test_valid_snapshot_json(self) -> None:
        (self.snapshot_dir() / "snapshot.json").write_text(local_meta(self.STORED.upper()))
        code, seen, skips = self.read()
        self.assertEqual((code, seen["state"], seen["local_artifact_id"], skips), (0, "present", self.STORED, []))
        (self.sandbox / "snapshot" / "snapshot.json").write_text(local_meta(artifact(99)))
        self.assertEqual(self.read()[2], ["local_capture_is_not_the_stored_capture"])

    def test_snapshot_json_reading_absent(self) -> None:
        (self.snapshot_dir() / "snapshot.json").write_text("absent\n")
        code, seen, skips = self.read()
        self.assertEqual((code, seen["state"], skips), (0, "metadata_not_json", ["local_snapshot_not_read"]))

    def test_snapshot_json_not_json_or_not_an_object(self) -> None:
        meta = self.snapshot_dir() / "snapshot.json"
        for text, state in (("{not json", "metadata_not_json"), ("[1]", "metadata_not_an_object")):
            meta.write_text(text)
            with self.subTest(state):
                self.assertEqual(self.read()[1:], ({"state": state}, ["local_snapshot_not_read"]))
        meta.write_text(json.dumps({"version": 2}))  # no local_artifact_id
        self.assertEqual(self.read()[2], ["local_capture_is_not_the_stored_capture"])

    def test_unreadable_directory(self) -> None:
        self.sandbox.write_text("")  # not a directory: never taken as absent
        self.assertEqual(self.read()[:2], (14, {"state": "probe_failed"}))
        self.sandbox.unlink()
        (self.sandbox / "snapshots").mkdir(parents=True)
        (self.sandbox / "snapshots").chmod(0)
        self.addCleanup((self.sandbox / "snapshots").chmod, 0o700)
        if not os.access(self.sandbox / "snapshots", os.R_OK):
            self.assertEqual(self.read()[:2], (14, {"state": "probe_failed"}))
        (self.sandbox / "snapshots").chmod(0o700)
        self.snapshot_dir().chmod(0)
        self.addCleanup((self.sandbox / "snapshot").chmod, 0o700)
        if os.access(self.sandbox / "snapshot", os.R_OK):
            self.skipTest("running as a user that permissions don't stop")
        code, seen, skips = self.read()
        self.assertEqual((code, seen["state"], skips), (14, "probe_failed", ["local_snapshot_not_read"]))

    def test_exec_failures_skip_the_id(self) -> None:
        args = tool.parse_args(["plan", "--context", "c", "--node", "n", "--output-dir", "d"])
        answers: list[Any] = [
            subprocess.TimeoutExpired(["kubectl"], 60),
            RuntimeError("exec failed"),
            subprocess.CompletedProcess([], 0, stdout="not json", stderr=""),
            subprocess.CompletedProcess([], 0, stdout='"a string"', stderr=""),
            subprocess.CompletedProcess([], 1, stdout="", stderr="error: container not found"),
        ]
        for answer in answers:
            def run(*_a: Any, answer: Any = answer, **_k: Any) -> Any:
                if isinstance(answer, Exception):
                    raise answer
                return answer
            with self.subTest(answer=repr(answer)[:40]), mock.patch.object(prune, "run", run):
                seen = tool.read_local_snapshot(args, MANAGER_POD, sid(1))
                self.assertEqual(tool.local_capture_skips(seen, self.STORED), ["local_snapshot_not_read"])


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
        clock = mock.patch.object(tool, "time", FakeClock(self.kubectl.store_scheduled_report))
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
        code, manifest, _out, _err = self.plan_output(*extra, node=node)
        return code, manifest

    def plan_output(self, *extra: str, node: str = NODE_ID) -> tuple[int, dict[str, dict[str, str]], str, str]:
        (self.out / "manifest.csv").unlink(missing_ok=True)
        (self.out / "plan.json").unlink(missing_ok=True)
        code, out, err = self.main(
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
        return code, manifest, out, err

    def apply(self, *extra: str) -> tuple[int, str, str]:
        return self.main(
            "apply", "--context", "example-cluster", "--plan", str(self.out / "plan.json"),
            "--run-id", "unit-test", "--canary-wait-seconds", "3", "--poll-seconds", "1", *extra,
        )

    def results(self) -> list[dict[str, str]]:
        with (self.out / "results-unit-test.csv").open() as fh:
            return list(csv.DictReader(fh))

    def assert_twin(self, manifest: dict[str, dict[str, str]], skipped: str, selected: str, why: str) -> None:
        self.assertEqual(manifest[selected]["decision"], "select", manifest[selected])
        self.assertEqual(manifest[skipped]["decision"], "skip", manifest[skipped])
        self.assertIn(why, manifest[skipped]["skip_reasons"].split(";"))

    def restorable(self, n: int, **sandbox: Any) -> None:
        """A suspended sandbox whose newest snapshot is a ready, stored full
        capture `artifact(n)`."""
        self.db.sandbox(sid(n), "suspended", **sandbox)
        self.db.snapshot(sid(n), local_artifact=artifact(n))

    # -- plan: entry rules -------------------------------------------------

    def test_selects_both_shapes_and_writes_the_plan(self) -> None:
        self.db.sandbox(sid(1), "created")
        self.restorable(2)
        self.db.drain([self.e(sid(1)), self.e(sid(2), RESTORING)])
        code, manifest = self.plan(node=NODE_NAME)
        self.assertEqual(code, 0)
        self.assertEqual({k: v["decision"] for k, v in manifest.items()}, {sid(1): "select", sid(2): "select"})
        for row in manifest.values():
            self.assertEqual((row["node_id"], row["generation"]), (NODE_ID, str(GENERATION)))
        plan = json.loads((self.out / "plan.json").read_text())
        self.assertEqual(plan["node_id"], NODE_ID)
        self.assertEqual(plan["k8s_node_name"], NODE_NAME)
        self.assertEqual(plan["generation"], GENERATION)
        self.assertEqual(plan["report_reported_at"], self.db.now - 10)
        self.assertNotIn("include_ids", plan)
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

    def test_running_and_pool_member_must_be_present_and_false(self) -> None:
        for n in range(1, 7):
            self.db.sandbox(sid(n), "created")
        self.db.drain([
            self.e(sid(1), running=True),
            self.e(sid(2), pool_member=True),
            self.e(sid(3), wait="moving"),
            self.e(sid(4), omit=("running",)),
            self.e(sid(5), running=0),
            self.e(sid(6)),
        ])
        _, manifest = self.plan()
        self.assert_twin(manifest, sid(1), sid(6), "running")
        self.assert_twin(manifest, sid(2), sid(6), "pool_member")
        self.assert_twin(manifest, sid(3), sid(6), "wait_not_external")
        self.assert_twin(manifest, sid(4), sid(6), "running")
        self.assert_twin(manifest, sid(5), sid(6), "running")

    def test_since_must_be_a_positive_past_int(self) -> None:
        for n in range(1, 8):
            self.db.sandbox(sid(n), "created")
        self.db.drain([
            self.e(sid(1), age_hours=23),
            self.e(sid(2), omit=("since",)),
            self.e(sid(3), since=True),
            self.e(sid(4), since=0),
            self.e(sid(5), since=-5),
            self.e(sid(6), since=self.db.now + 3600),
            self.e(sid(7), age_hours=25),
        ])
        _, manifest = self.plan()
        self.assert_twin(manifest, sid(1), sid(7), "younger_than_min_age")
        for n in (2, 3, 4, 5, 6):
            self.assert_twin(manifest, sid(n), sid(7), "since_invalid")
        _, manifest = self.plan("--min-age-hours", "9")
        self.assertEqual(manifest[sid(1)]["decision"], "select")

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

    def test_control_plane_placement_on_this_node(self) -> None:
        self.db.sandbox(sid(1), "created", active_node_id=NODE_ID)
        self.db.sandbox(sid(2), "created", active_node_id=OTHER_NODE_ID)
        # A created row keeps the target of a placement whose create never started.
        self.db.sandbox(sid(3), "created", target_node_id=NODE_ID)
        self.db.drain([self.e(sid(1)), self.e(sid(2)), self.e(sid(3))])
        _, manifest = self.plan()
        self.assert_twin(manifest, sid(1), sid(2), "control_plane_active_on_this_node")
        self.assertEqual(manifest[sid(3)]["decision"], "select")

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

    def test_sandbox_pods_are_read_for_this_node_only(self) -> None:
        self.db.sandbox(sid(1), "created")
        self.db.sandbox(sid(2), "created")
        # The same id live on another node; sid(2) live here.
        self.kubectl.sandbox_pods = [(sid(1), OTHER_NODE_NAME, "Running"), (sid(2), NODE_NAME, "Running")]
        self.db.drain([self.e(sid(1)), self.e(sid(2))])
        _, manifest = self.plan()
        self.assertEqual(manifest[sid(1)]["decision"], "select")
        self.assert_twin(manifest, sid(2), sid(1), "live_sandbox_pod_on_node")
        listings = [c for c in self.kubectl.calls if "pods" in c and "-l" not in c]
        self.assertTrue(listings)
        for c in listings:
            self.assertEqual(c[c.index("--field-selector") + 1], f"spec.nodeName={NODE_NAME}")

    def test_reproof_reads_evidence_for_its_one_id(self) -> None:
        self.db.sandbox(sid(1), "created")
        self.db.sandbox(sid(2), "created")
        self.db.drain([self.e(sid(1)), self.e(sid(2))])
        args = tool.parse_args(["verify", "--context", "example-cluster", "--node", NODE_ID])
        self.assertEqual(set(tool.read_node_state(args, NODE_ID)["evidence"]), {sid(1), sid(2)})
        self.assertEqual(set(tool.read_node_state(args, NODE_ID, evidence_for=sid(2).upper())["evidence"]), {sid(2)})
        self.assertEqual(set(tool.read_node_state(args, NODE_ID, evidence_for=sid(9))["evidence"]), set())
        self.assertEqual(self.plan()[0], 0)
        self.kubectl.calls.clear()
        self.kubectl.state_reads.clear()
        self.assertEqual(self.apply("--live", "--canary", "5")[0], 0)
        for at, call in enumerate(self.kubectl.calls):
            if prune.SBXMGR_BIN in call:
                last = max(n for n, _ in self.kubectl.state_reads if n <= at)
                ids = next(e for n, e in self.kubectl.state_reads if n == last)
                self.assertEqual(ids, {call[call.index("delete") + 1]})
        self.assertEqual(self.kubectl.deletes(), [sid(1), sid(2)])

    def test_created_lifecycle_rule(self) -> None:
        self.db.sandbox(sid(1), "creating")
        self.db.sandbox(sid(2), "started")
        self.db.sandbox(sid(3), "stopped")
        self.restorable(4)
        self.db.sandbox(sid(5), "created")
        # sid(6) has no control-plane row: deleted there.
        self.db.drain([self.e(sid(n)) for n in range(1, 7)])
        _, manifest = self.plan()
        self.assert_twin(manifest, sid(1), sid(5), "created_control_plane_lifecycle:creating")
        self.assert_twin(manifest, sid(2), sid(5), "created_control_plane_lifecycle:started")
        self.assert_twin(manifest, sid(3), sid(5), "created_control_plane_lifecycle:stopped")
        self.assertEqual(manifest[sid(4)]["decision"], "select")
        self.assertEqual(manifest[sid(6)]["decision"], "select")

    def test_created_excludes_recorded_activity_pins_and_unproven_suspended(self) -> None:
        self.db.sandbox(sid(1), "created", activity=True)
        self.db.sandbox(sid(2), "created", pinned=artifact(2))
        self.db.sandbox(sid(3), "suspended")
        self.db.snapshot(sid(3), local_artifact=artifact(3), orphaned=True)
        self.db.sandbox(sid(4), "created")
        self.restorable(5, placement_changed_at="2026-01-02 00:00:00+00")
        self.db.drain([self.e(sid(n)) for n in range(1, 6)])
        _, manifest = self.plan()
        self.assert_twin(manifest, sid(1), sid(4), "control_plane_recorded_activity")
        self.assert_twin(manifest, sid(2), sid(4), "control_plane_pins_artifact")
        self.assert_twin(manifest, sid(3), sid(4), "newest_snapshot_has_no_live_location")
        self.assertEqual((manifest[sid(5)]["decision"], manifest[sid(5)]["stored_capture_predates_placement"]), ("select", "true"))
        self.assertEqual(manifest[sid(4)]["stored_capture_predates_placement"], "")

    def test_created_suspended_reads_the_local_cache(self) -> None:
        for n in (1, 2, 3):
            self.restorable(n)
        self.kubectl.local[sid(1)] = ("", 12)  # a vmstate a start would adopt
        self.kubectl.local[sid(2)] = (local_meta(artifact(2)), 0)  # the stored capture
        self.db.sandbox(sid(4), "created")
        self.db.drain([self.e(sid(n)) for n in range(1, 5)])
        _, manifest = self.plan()
        self.assert_twin(manifest, sid(1), sid(2), "local_capture_is_not_the_stored_capture")
        self.assertEqual(manifest[sid(3)]["decision"], "select")
        self.assertEqual(json.loads(manifest[sid(3)]["evidence"])["local_snapshot"], {"state": "no_local_capture"})
        self.assertNotIn("local_snapshot", json.loads(manifest[sid(4)]["evidence"]))
        self.assertEqual(sorted(i for _, _, i in self.kubectl.exec_log()), [sid(1), sid(2), sid(3)])

    # -- plan: restoring -----------------------------------------------------

    def test_restoring_plan_and_apply(self) -> None:
        self.restorable(1)  # no snapshot directory on the worker
        self.restorable(2, placement_changed_at="2026-01-02 00:00:00+00")
        self.kubectl.local[sid(2)] = (local_meta(artifact(2).upper()), 0)  # the stored capture
        self.db.drain([self.e(sid(1), RESTORING), self.e(sid(2), RESTORING)])
        code, manifest = self.plan()
        self.assertEqual(code, 0)
        self.assertEqual([manifest[sid(n)]["decision"] for n in (1, 2)], ["select", "select"])
        self.assertEqual([manifest[sid(n)]["stored_capture_predates_placement"] for n in (1, 2)], ["false", "true"])
        evidence = json.loads(manifest[sid(2)]["evidence"])
        self.assertEqual(evidence["local_snapshot"],
                         {"state": "present", "local_artifact_id": artifact(2), "created_at": "2026-01-01T12:00:00Z"})
        self.kubectl.calls.clear()
        code, out, err = self.apply("--live", "--canary", "5")
        self.assertEqual(code, 0, err)
        self.assertEqual(self.kubectl.deletes(), [sid(1), sid(2)])
        delete = next(c for c in self.kubectl.calls if prune.SBXMGR_BIN in c)
        self.assertEqual(
            delete,
            ["kubectl", "--context", "example-cluster", "-n", "space", "exec", MANAGER_POD,
             "-c", "sandbox-manager", "--", prune.SBXMGR_BIN, "delete", sid(1), "--blocking"],
        )
        # Read once by the run's selection and again by each delete's re-proof.
        self.assertEqual(sorted(c[-1] for c in self.kubectl.reads()), [sid(1), sid(1), sid(2), sid(2)])
        self.assertIn("remaining pending: 0", out)
        with self.assertRaises(ValueError):
            tool.delete_command(tool.parse_args(["apply", "--context", "c", "--plan", "p", "--run-id", "r"]),
                                MANAGER_POD, "--all")

    def test_restoring_refusals(self) -> None:
        self.db.sandbox(sid(1), "started")
        self.db.snapshot(sid(1), local_artifact=artifact(1))
        self.restorable(2, target_node_id=OTHER_NODE_ID)
        self.restorable(3)  # its newest is ready; an older one is still uploading
        self.db.snapshot(sid(3), state="creating", storage=False, at="2026-01-01 06:00:00+00")
        self.restorable(4)
        self.db.snapshot(sid(4), kind="disk", at="2026-01-02 00:00:00+00")
        self.restorable(5, pinned=artifact(55))
        self.restorable(6)
        self.kubectl.local[sid(6)] = (local_meta(artifact(66), "2026-01-03T00:00:00Z"), 0)
        self.restorable(7)
        self.kubectl.local[sid(7)] = ("", 13)  # a snapshot directory holding neither file
        self.restorable(8)
        self.restorable(10)
        self.kubectl.local[sid(10)] = ("", 12)  # a vmstate without metadata
        self.db.drain([self.e(sid(n), RESTORING) for n in range(1, 11)])
        _, manifest = self.plan()
        self.assert_twin(manifest, sid(1), sid(8), "restoring_control_plane_lifecycle:started")
        self.assert_twin(manifest, sid(2), sid(8), "restoring_control_plane_has_target")
        self.assertEqual(manifest[sid(3)]["skip_reasons"], "snapshot_upload_in_flight")
        self.assert_twin(manifest, sid(4), sid(8), "newest_snapshot_not_ready_full")
        self.assert_twin(manifest, sid(5), sid(8), "pin_is_not_the_newest_snapshot")
        self.assert_twin(manifest, sid(6), sid(8), "local_capture_is_not_the_stored_capture")
        self.assertEqual(json.loads(manifest[sid(6)]["evidence"])["local_snapshot"]["local_artifact_id"], artifact(66))
        self.assert_twin(manifest, sid(7), sid(8), "local_snapshot_not_read")
        self.assert_twin(manifest, sid(9), sid(8), "no_snapshot_registered")
        self.assert_twin(manifest, sid(10), sid(8), "local_capture_is_not_the_stored_capture")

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

    def test_gate_refuses_blocked(self) -> None:
        self.db.sandbox(sid(1), "created")
        self.db.drain([self.e(sid(1))], blocked=[{"reason": "orphan inventory scan failed: synthetic"}])
        code, _, _, err = self.plan_output()
        self.assertEqual(code, 2)
        self.assertIn("orphan inventory scan failed: synthetic", err)

    def test_gate_refuses_a_report_from_the_future(self) -> None:
        self.db.sandbox(sid(1), "created")
        self.db.drain([self.e(sid(1))], report_age=-60)
        code, _, _, err = self.plan_output()
        self.assertEqual(code, 2)
        self.assertIn("in the future", err)

    def test_unrecorded_does_not_refuse(self) -> None:
        self.db.sandbox(sid(1), "created")
        unrecorded = [{"sandbox_id": sid(50), "reason": "synthetic", "since": self.db.now}]
        self.db.drain([self.e(sid(1))], unrecorded=unrecorded)
        code, manifest, out, _ = self.plan_output()
        self.assertEqual(code, 0)
        self.assertEqual(manifest[sid(1)]["decision"], "select")
        self.assertIn("unrecorded: 1", out)

    def test_reads_a_report_over_the_csv_field_limit(self) -> None:
        csv.field_size_limit(CSV_DEFAULT_FIELD_LIMIT)
        self.db.sandbox(sid(1), "created")
        filler = [self.e(sid(1000 + n), "x" * 1024) for n in range(160)]  # over 128 KiB
        self.db.drain([self.e(sid(1)), *filler])
        code, manifest = self.plan()
        self.assertEqual(code, 0)
        self.assertEqual(manifest[sid(1)]["decision"], "select")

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
        self.assertEqual([(r["sandbox_id"], r["action"], r["exit_status"]) for r in self.results()],
                         [(sid(1), "deleted", "0"), (sid(2), "delete_failed", "1")])

    def test_reproof_before_each_delete_leaves_an_id_that_changed_mid_run(self) -> None:
        self.db.sandbox(sid(1), "created")
        self.db.sandbox(sid(2), "created")
        self.restorable(3)
        self.db.sandbox(sid(4), "created")
        self.db.drain([self.e(sid(n)) for n in range(1, 5)])
        self.assertEqual(self.plan()[0], 0)

        def changed(deleted: str) -> None:
            if deleted == sid(1):
                self.kubectl.sandbox_pods = [(sid(2), NODE_NAME, "Running")]
                self.db.orphan_locations(sid(3))

        self.kubectl.on_delete = changed
        code, out, err = self.apply("--live", "--canary", "5")
        self.assertEqual(code, 0, err)
        self.assertEqual(self.kubectl.deletes(), [sid(1), sid(4)])
        self.assertIn(f"left alone {sid(2)}: no_longer_selected:live_sandbox_pod_on_node", out)
        self.assertIn(f"left alone {sid(3)}: no_longer_selected:newest_snapshot_has_no_live_location", out)
        self.assertEqual({r["sandbox_id"]: r["action"] for r in self.results()},
                         {sid(1): "deleted", sid(2): "left_alone", sid(3): "left_alone", sid(4): "deleted"})

    def test_reproof_refuses_a_restarted_drain_mid_run(self) -> None:
        self.planned([1, 2])
        self.kubectl.on_delete = lambda _sid: self.db.drain(
            [self.e(sid(2))], started_at="2026-01-02 00:00:00+00", generation=GENERATION + 86400000000
        )
        self.kubectl.report_after_delete = None
        code, _, err = self.apply("--live", "--canary", "5")
        self.assertEqual(code, 1)
        self.assertIn("re-proof refused", err)
        self.assertEqual(self.kubectl.deletes(), [sid(1)])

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

    def test_closing_count_without_a_report_after_the_last_delete_fails(self) -> None:
        self.planned([1])
        self.kubectl.report_after_delete = None
        code, out, err = self.apply("--live")
        self.assertEqual(code, 1)
        self.assertEqual(self.kubectl.deletes(), [sid(1)])
        self.assertIn("predates the last delete", err)
        self.assertIn("remaining pending: 1", out)

    # -- a delete's own directory in the next report -------------------------

    @staticmethod
    def orphan_dir(sandbox_id: str, suffix: str = "") -> dict[str, str]:
        return {"reason": f"orphan cache directory {tool.SANDBOX_CACHE_DIR}/{sandbox_id}{suffix}"}

    def run_with_blocked_after_first_delete(
        self, blocked: list[dict[str, str]], next_blocked: list[dict[str, str]] | None
    ) -> tuple[int, str, str]:
        self.planned([1, 2, 3])

        def after(deleted: str) -> None:
            if deleted == sid(1):
                self.db.set_blocked(blocked)
                self.kubectl.blocked_next = next_blocked
            else:
                self.kubectl.blocked_next = None

        self.kubectl.on_delete = after
        return self.apply("--live", "--canary", "5")

    def test_own_deleted_directory_blocking_one_report_is_waited_out(self) -> None:
        code, out, err = self.run_with_blocked_after_first_delete([self.orphan_dir(sid(1))], [])
        self.assertEqual(code, 0, err)
        self.assertIn("waiting for its next report", out)
        self.assertEqual(self.kubectl.deletes(), [sid(1), sid(2), sid(3)])

    def test_own_deleted_directory_still_blocking_after_the_wait_stops(self) -> None:
        code, _, err = self.run_with_blocked_after_first_delete(
            [self.orphan_dir(sid(1))], [self.orphan_dir(sid(1))]
        )
        self.assertEqual(code, 1)
        self.assertIn(f"re-proof refused before {sid(2)}: the node reports blocked", err)
        self.assertEqual(self.kubectl.deletes(), [sid(1)])
        self.assertEqual([(r["sandbox_id"], r["action"]) for r in self.results()], [(sid(1), "deleted")])

    def test_another_ids_directory_blocking_stops_at_once(self) -> None:
        for blocked in ([self.orphan_dir(sid(9))], [self.orphan_dir(sid(1), ".old")]):
            with self.subTest(blocked[0]["reason"]):
                self.setUp()
                code, out, err = self.run_with_blocked_after_first_delete(blocked, [])
                self.assertEqual(code, 1)
                self.assertNotIn("waiting for its next report", out)
                self.assertIn(f"re-proof refused before {sid(2)}: the node reports blocked", err)
                self.assertEqual(self.kubectl.deletes(), [sid(1)])

    def test_own_directory_with_another_blocked_entry_stops_at_once(self) -> None:
        code, out, err = self.run_with_blocked_after_first_delete(
            [self.orphan_dir(sid(1)), {"reason": "orphan inventory scan failed: synthetic"}], []
        )
        self.assertEqual(code, 1)
        self.assertNotIn("waiting for its next report", out)
        self.assertIn("orphan inventory scan failed: synthetic", err)
        self.assertEqual(self.kubectl.deletes(), [sid(1)])

    def canary_with_older_report_changed(
        self, change: Callable[[], None], restore: Callable[[], None] | None = None
    ) -> tuple[int, str, str]:
        """Two selected ids, one canary: right after its delete the stored
        report, still older than the delete, is changed by `change`; the
        next report is clean (`restore` undoes the change), so only a gate on
        the older report refuses."""
        self.planned([1, 2])

        def after(deleted: str) -> None:
            if deleted == sid(1):
                change()
                self.kubectl.blocked_next = []
                self.kubectl.after_store = restore

        self.kubectl.on_delete = after
        return self.apply("--live")

    def test_canary_wait_refuses_an_unrelated_blocked_entry_at_once(self) -> None:
        for blocked in ({"reason": "orphan inventory scan failed: synthetic"}, self.orphan_dir(sid(9))):
            with self.subTest(blocked["reason"]):
                self.setUp()
                code, _, err = self.canary_with_older_report_changed(lambda b=blocked: self.db.set_blocked([b]))
                self.assertEqual(code, 1)
                self.assertIn("canary gate refused", err)
                self.assertIn(blocked["reason"], err)
                self.assertEqual(self.kubectl.deletes(), [sid(1)])

    def test_canary_wait_refuses_a_wrong_phase_or_generation_at_once(self) -> None:
        for column, wrong, right in (
            ("drain_phase", "'drained'", "'draining'"),
            ("drain_status", f"jsonb_set(drain_status, '{{generation}}', '{GENERATION + 1}')",
             f"jsonb_set(drain_status, '{{generation}}', '{GENERATION}')"),
        ):
            with self.subTest(column):
                self.setUp()
                set_to = "UPDATE nodes SET {} = {} WHERE id = %s"
                code, _, err = self.canary_with_older_report_changed(
                    lambda c=column, v=wrong, q=set_to: self.db.run(q.format(c, v), (NODE_ID,)),
                    lambda c=column, v=right, q=set_to: self.db.run(q.format(c, v), (NODE_ID,)),
                )
                self.assertEqual(code, 1)
                self.assertIn("canary gate refused", err)
                self.assertEqual(self.kubectl.deletes(), [sid(1)])

    def test_canary_wait_excuses_only_its_own_deleted_directory(self) -> None:
        code, out, err = self.canary_with_older_report_changed(
            lambda: self.db.set_blocked([self.orphan_dir(sid(1))])
        )
        self.assertEqual(code, 0, err)
        self.assertIn("canary gate passed for created", out)
        self.assertEqual(self.kubectl.deletes(), [sid(1), sid(2)])

    def test_canary_wait_refuses_its_own_directory_in_a_newer_report(self) -> None:
        self.planned([1, 2])

        def after(deleted: str) -> None:
            if deleted == sid(1):
                self.db.set_blocked([self.orphan_dir(sid(1))])
                self.kubectl.blocked_next = [self.orphan_dir(sid(1))]

        self.kubectl.on_delete = after
        code, _, err = self.apply("--live")
        self.assertEqual(code, 1)
        self.assertIn("canary gate refused", err)
        self.assertEqual(self.kubectl.deletes(), [sid(1)])

    def test_plan_refuses_an_orphan_directory_it_did_not_cause(self) -> None:
        self.planned([1])
        self.db.set_blocked([self.orphan_dir(sid(1))])
        self.assertEqual(self.apply("--live")[0], 2)  # the first gate
        self.assertEqual(self.plan()[0], 2)
        self.assertEqual(self.kubectl.deletes(), [])

    # -- the canary ------------------------------------------------------------

    def test_canary_per_shape_then_the_rest(self) -> None:
        self.db.sandbox(sid(1), "created")
        self.db.sandbox(sid(2), "created")
        self.restorable(3)
        self.restorable(4)
        self.db.drain([self.e(sid(1)), self.e(sid(2)), self.e(sid(3), RESTORING), self.e(sid(4), RESTORING)])
        self.assertEqual(self.plan()[0], 0)
        code, out, err = self.apply("--live")
        self.assertEqual(code, 0, err)
        self.assertEqual(self.kubectl.deletes(), [sid(1), sid(3), sid(2), sid(4)])
        self.assertRegex(out, r"canary gate passed for created, restoring: report stored at \d+")
        self.assertLess(out.index(f"delete {sid(3)}"), out.index("canary gate passed"))
        self.assertLess(out.index("canary gate passed"), out.index(f"delete {sid(2)}"))
        self.assertIn("remaining pending: 0", out)

    def test_canary_gate_refuses_when_the_canary_is_still_pending(self) -> None:
        self.planned([1, 2, 3])
        self.kubectl.report_after_delete = self.db.pending
        code, _, err = self.apply("--live")
        self.assertEqual(code, 1)
        self.assertIn("canary ids still pending", err)
        self.assertEqual(self.kubectl.deletes(), [sid(1)])

    def test_canary_gate_refuses_when_another_entry_changed_reason(self) -> None:
        self.planned([1, 2, 3])

        def moved() -> list[dict[str, Any]]:
            rest = [p for p in self.db.pending() if p["sandbox_id"] not in self.kubectl.deleted]
            rest[0]["reason"] = "the node refuses its suspend"
            return rest

        self.kubectl.report_after_delete = moved
        code, _, err = self.apply("--live")
        self.assertEqual(code, 1)
        self.assertIn("moved to a different reason", err)
        self.assertEqual(self.kubectl.deletes(), [sid(1)])

    def test_canary_gate_ignores_entries_the_drain_moves(self) -> None:
        self.planned([1, 2])
        self.db.drain([self.e(sid(1)), self.e(sid(2)),
                       self.e(sid(50), "waiting for an evacuation slot", wait="moving", running=True)])

        def drain_moved() -> list[dict[str, Any]]:
            rest = [p for p in self.db.pending() if p["sandbox_id"] not in self.kubectl.deleted]
            for p in rest:
                if p["sandbox_id"] == sid(50):
                    p["reason"] = "the drain's suspend failed"
            return rest

        self.kubectl.report_after_delete = drain_moved
        code, out, err = self.apply("--live")
        self.assertEqual(code, 0, err)
        self.assertEqual(self.kubectl.deletes(), [sid(1), sid(2)])
        self.assertIn("canary gate passed for created", out)

    def test_canary_gate_refuses_when_an_unplanned_selected_entry_changed_reason(self) -> None:
        self.planned([1, 2])
        self.db.drain([self.e(sid(1)), self.e(sid(2)), self.e(sid(60), RESTORING, age_hours=1)])

        def moved() -> list[dict[str, Any]]:
            rest = [p for p in self.db.pending() if p["sandbox_id"] not in self.kubectl.deleted]
            for p in rest:
                if p["sandbox_id"] == sid(60):
                    p["reason"] = "the node refuses its suspend"
            return rest

        self.kubectl.report_after_delete = moved
        code, _, err = self.apply("--live")
        self.assertEqual(code, 1)
        self.assertIn("moved to a different reason", err)
        self.assertEqual(self.kubectl.deletes(), [sid(1)])

    def test_canary_gate_refuses_without_a_newer_report(self) -> None:
        self.planned([1, 2, 3])
        self.kubectl.report_after_delete = None
        code, _, err = self.apply("--live")
        self.assertEqual(code, 1)
        self.assertIn("no report stored after the canary", err)
        self.assertEqual(self.kubectl.deletes(), [sid(1)])

    def test_the_pod_that_answered_the_read_receives_the_delete(self) -> None:
        self.restorable(1)
        self.restorable(2)
        self.db.drain([self.e(sid(1), RESTORING), self.e(sid(2), RESTORING)])
        self.assertEqual(self.plan()[0], 0)
        self.kubectl.calls.clear()
        self.kubectl.rotate_manager = True  # every lookup finds another pod name
        code, out, err = self.apply("--live", "--canary", "5")
        self.assertEqual(code, 0, err)
        log = self.kubectl.exec_log()
        deletes = [i for i, (kind, _, _) in enumerate(log) if kind == "delete"]
        self.assertEqual([log[i][2] for i in deletes], [sid(1), sid(2)])
        for i in deletes:
            self.assertEqual(log[i - 1][::2], ("read", log[i][2]))
            self.assertEqual(log[i - 1][1], log[i][1], log)
            self.assertIn(f"read {log[i][2]} through {log[i][1]}", out)
            self.assertIn(f"delete {log[i][2]} through {log[i][1]}: exit 0", out)
        self.assertNotEqual(log[deletes[0]][1], log[deletes[1]][1])

    def test_a_shape_without_a_successful_canary_is_stopped(self) -> None:
        for stopped in ("created", "restoring"):
            with self.subTest(stopped):
                self.setUp()
                self.db.sandbox(sid(1), "created")
                self.db.sandbox(sid(2), "created")
                self.restorable(3)
                self.restorable(4)
                self.db.drain([self.e(sid(1)), self.e(sid(2)), self.e(sid(3), RESTORING), self.e(sid(4), RESTORING)])
                self.assertEqual(self.plan()[0], 0)
                # Once the run chose its canaries, the shape's canary stops
                # being selected, and leaves `pending` without this run's
                # delete.
                canary = {"created": sid(1), "restoring": sid(3)}[stopped]

                def change(lookup: int, stopped: str = stopped) -> None:
                    if lookup == 2:
                        if stopped == "created":
                            self.db.run("UPDATE sandboxes SET last_command_at = now() WHERE id = %s", (sid(1),))
                        else:
                            self.db.orphan_locations(sid(3))

                self.kubectl.on_manager_lookup = change
                self.kubectl.report_after_delete = lambda canary=canary: [
                    p for p in self.db.pending() if p["sandbox_id"] not in self.kubectl.deleted | {canary}
                ]
                code, out, err = self.apply("--live")
                self.assertEqual(code, 1, err)
                kept = {"created": [sid(3), sid(4)], "restoring": [sid(1), sid(2)]}[stopped]
                self.assertEqual(self.kubectl.deletes(), kept)
                self.assertIn(f"left alone {canary}: no_longer_selected:", out)
                self.assertIn(f"no {stopped} canary was deleted", err)
                left = {"created": sid(2), "restoring": sid(4)}[stopped]
                self.assertIn(f"left alone {left}: no_successful_{stopped}_canary", out)
                other = {"created": "restoring", "restoring": "created"}[stopped]
                self.assertRegex(out, rf"canary gate passed for {other}: report stored at \d+")

    def test_a_failing_reproof_after_a_delete_still_writes_the_results(self) -> None:
        self.planned([1, 2])

        def fail(_deleted: str) -> None:
            self.kubectl.fail_psql = True

        self.kubectl.on_delete = fail
        code, _, err = self.apply("--live", "--canary", "5")
        self.assertEqual(code, 1)
        self.assertIn("synthetic psql failure", err)
        self.assertEqual(self.kubectl.deletes(), [sid(1)])
        self.assertEqual([(r["sandbox_id"], r["action"]) for r in self.results()], [(sid(1), "deleted")])

    def test_a_missing_sandbox_manager_pod_stops(self) -> None:
        self.planned([1, 2])
        self.kubectl.managers_present = False
        code, _, err = self.apply("--live")
        self.assertEqual(code, 2)
        self.assertIn(f"no sandbox-manager pod on {NODE_NAME}", err)
        self.kubectl.managers_present = True
        self.kubectl.on_delete = lambda _sid: setattr(self.kubectl, "managers_present", False)
        code, _, err = self.apply("--live", "--canary", "5")
        self.assertEqual(code, 1)
        self.assertIn(f"re-proof refused before {sid(2)}: no sandbox-manager pod on {NODE_NAME}", err)
        self.assertEqual(self.kubectl.deletes(), [sid(1)])
        self.assertEqual([r["action"] for r in self.results()], ["deleted"])

    def test_closing_wait_stops_when_the_drain_changes_or_ends(self) -> None:
        for change, says in (
            ({"generation": GENERATION + 1}, "the node is in another drain"),
            ({"engine": None, "phase": None, "report_age": None}, "the node is no longer in the planned drain"),
        ):
            with self.subTest(says):
                self.setUp()
                self.planned([1])
                self.kubectl.report_after_delete = None
                self.kubectl.on_delete = lambda _sid, change=change: self.db.drain([], **change)
                code, out, err = self.apply("--live")
                self.assertEqual(code, 1)
                self.assertEqual(self.kubectl.deletes(), [sid(1)])
                self.assertIn(says, err)
                self.assertIn("nothing", err)
                self.assertNotIn("predates the last delete", err)
                self.assertNotIn("remaining pending", out)

    # -- verify ------------------------------------------------------------

    def verify(self) -> tuple[int, str, str]:
        return self.main("verify", "--context", "example-cluster", "--node", NODE_NAME)

    def test_verify(self) -> None:
        self.db.drain([], phase="drained", report_age=None)
        code, _, err = self.verify()
        self.assertEqual(code, 1)
        self.assertIn("no stored report", err)

        self.db.drain([self.e(sid(1)), self.e(sid(1)), self.e(sid(2), RESTORING)], phase="drained")
        code, out, err = self.verify()
        self.assertEqual(code, 1)
        self.assertIn("remaining pending: 3", out)
        self.assertIn(f"2\t{CREATED}", out)
        self.assertIn(f"warning: {sid(1)} is listed 2 times", err)
        self.assertIn("pending is not empty", err)

        self.db.drain([], phase="drained", blocked=[{"reason": "synthetic"}],
                      unrecorded=[{"sandbox_id": sid(3), "reason": "synthetic", "since": self.db.now}])
        code, out, err = self.verify()
        self.assertEqual(code, 1)
        self.assertIn("blocked: 1", out)
        self.assertIn("unrecorded: 1", out)
        self.assertIn("blocked is not empty", err)
        self.assertIn("unrecorded is not empty", err)
        self.assertNotIn("pending is not empty", err)

        self.db.drain([], phase="drained")
        code, out, err = self.verify()
        self.assertEqual(code, 0, err)
        self.assertIn("remaining pending: 0", out)


if __name__ == "__main__":
    unittest.main()
