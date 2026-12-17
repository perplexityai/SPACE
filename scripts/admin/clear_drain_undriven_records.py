#!/usr/bin/env python3
"""Clear the no-data local records a v2 drain reports but doesn't drive.

A v2 drain lists every local sandbox record it can't move in its report's
`pending`. Two shapes are records the drain never drives: a `created` row and
a `restoring` row, each with no started VM. This tool selects only those, and
only when the control plane shows that nothing the sandbox could need lives in
them, then feeds the selected ids one at a time to the node's ordinary
`space-sbxmgr delete <id> --blocking`.

That delete is not conditional on state, age or ownership, so every safety
check is in the selection here, and in the node being sealed by its v2 drain.

  plan    read-only: refuse unless the node is in a fresh v2 `draining`
          drain, then write a CSV manifest of every pending entry and a plan
          file of the selected ids.
  apply   without --live, print what it would run and exec nothing. With
          --live: re-read the node and recompute the selection, delete only
          ids that are in the plan and still selected with unchanged
          evidence, canary first, stop at the first failure.
  verify  read-only: print the stored report's pending counts per reason.

It reuses prune_cluster_artifacts.py's Kubernetes and bastion helpers.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import importlib.util
import io
import json
import re
import sys
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType
from typing import Any


def _load_prune() -> ModuleType:
    name = "prune_cluster_artifacts"
    if name in sys.modules:
        return sys.modules[name]
    path = Path(__file__).resolve().with_name("prune_cluster_artifacts.py")
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


prune = _load_prune()

# The node's report text for the two shapes: `Wait::Settle(status)` with no
# extra reason, `"{legacy_label}, which the drain doesn't drive"`
# (crates/l40_api/sbx/mgr/server/src/service/drain_node/planner.rs, `detail`).
# The node's `reason_code` gives both one code (`LifecycleSettling`) and the
# controller doesn't store it, so the exact text is the only discriminator.
# Any other text, including one of these with a suffix, selects nothing.
SHAPE_BY_REASON = {
    "created, which the drain doesn't drive": "created",
    "restoring, which the drain doesn't drive": "restoring",
}

# Report freshness. The controller's v2 loop stores a report on every tick
# whose DrainNode call answers: the tick is DEFAULT_TICK (5 s,
# cluster/controller/server/src/node_drain/mod.rs) and the call is bounded by
# DRAIN_NODE_TIMEOUT (60 s, node_drain/store/v2_sink.rs). A report older than
# five call timeouts means the loop isn't reaching the node.
DRAIN_NODE_TIMEOUT_SECONDS = 60
REPORT_MAX_AGE_SECONDS = 5 * DRAIN_NODE_TIMEOUT_SECONDS

# `--min-age-hours`. The longest legitimate window found for a `restoring` row
# with no VM is 8 hours: the metadata and rootfs pulls run in sequence, each
# under RESTORE_TRANSFER_WAIT_MAX_TOTAL (3 h, sbx/mgr/server/src/
# snapshot_restore.rs), and quarantine recovery allows two of them plus 2 h
# (QUARANTINE_RECOVERY_OPERATION_TIMEOUT, service/recovery_cross_node.rs).
# A `created` row has no expiry. Age is defence in depth only.
MIN_AGE_FLOOR_HOURS = 9
DEFAULT_MIN_AGE_HOURS = 24

# Flags of `space-sbxmgr delete` this tool never passes.
FORBIDDEN_DELETE_FLAGS = ("--all", "--template", "--discard-retained-filesystem", "--reason")

MANIFEST_FIELDS = [
    "sandbox_id",
    "reason",
    "since",
    "shape",
    "decision",
    "skip_reasons",
    "evidence",
]
RESULT_FIELDS = [
    "sandbox_id",
    "shape",
    "action",
    "exit_status",
    "message",
    "started_at",
    "finished_at",
]


class Refusal(Exception):
    """The node or plan is not in a state this tool acts on."""


def now_utc() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def kubectl(args: argparse.Namespace, *parts: str) -> list[str]:
    return list(prune.kubectl(args, *parts))


def read_only_script(query: str) -> str:
    """One read-only transaction around one COPY of `query`."""
    return (
        "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;\n"
        f"COPY (\n{query}\n) TO STDOUT WITH CSV;\n"
        "COMMIT;\n"
    )


def node_state_query(node: str) -> str:
    """The node row(s) matching `node` (an id or Kubernetes node name), the
    database clock, and the control-plane evidence for every sandbox id its
    stored report lists pending, as one JSON document."""
    literal = prune.sql_literal(node)
    return f"""
WITH node AS (
    SELECT n.id, k.k8s_node_name, n.drain_engine, n.drain_phase, n.drain_status,
           n.drain_started_at,
           (EXTRACT(EPOCH FROM n.drain_started_at) * 1000000)::bigint AS drain_started_us
      FROM nodes n
      LEFT JOIN node_k8s k ON k.node_id = n.id
     WHERE n.id::text = {literal} OR k.k8s_node_name = {literal}
),
one AS (SELECT * FROM node WHERE (SELECT count(*) FROM node) = 1),
ids AS (
    SELECT DISTINCT (e->>'sandbox_id')::uuid AS sandbox_id
      FROM one, jsonb_array_elements(COALESCE(one.drain_status->'report'->'pending', '[]'::jsonb)) e
     WHERE (e->>'sandbox_id') ~* '^[0-9a-f]{{8}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{12}}$'
),
evidence AS (
    SELECT ids.sandbox_id,
           s.id IS NOT NULL AS cp_exists,
           s.lifecycle AS cp_lifecycle,
           s.active_node_id::text AS cp_active_node_id,
           s.current_local_artifact_id::text AS cp_pinned_artifact_id,
           s.current_local_artifact_kind AS cp_pinned_artifact_kind,
           (s.last_access_at IS NOT NULL OR s.last_command_at IS NOT NULL) AS cp_recorded_activity,
           (SELECT count(*) FROM sandbox_k8s_executions x, one
             WHERE x.sandbox_id = ids.sandbox_id AND x.active
               AND x.k8s_node_name = one.k8s_node_name) AS active_executions_on_node,
           (SELECT count(*) FROM snapshots sn
             WHERE sn.sandbox_id = ids.sandbox_id AND sn.type = 'full' AND sn.state = 'ready'
               AND EXISTS (SELECT 1 FROM snapshot_storage_locations ssl
                            WHERE ssl.snapshot_id = sn.id AND ssl.orphaned_at IS NULL))
               AS ready_full_snapshots,
           (SELECT count(*) FROM snapshots sn
             WHERE sn.sandbox_id = ids.sandbox_id AND sn.type = 'full' AND sn.state = 'ready'
               AND s.current_local_artifact_id IS NOT NULL
               AND sn.local_artifact_id = s.current_local_artifact_id
               AND sn.artifact_kind = s.current_local_artifact_kind
               AND EXISTS (SELECT 1 FROM snapshot_storage_locations ssl
                            WHERE ssl.snapshot_id = sn.id AND ssl.orphaned_at IS NULL))
               AS ready_pinned_full_snapshots,
           (SELECT count(*) FROM snapshots sn
             WHERE sn.sandbox_id = ids.sandbox_id AND sn.state = 'creating') AS creating_snapshots
      FROM ids
      LEFT JOIN sandboxes s ON s.id = ids.sandbox_id
)
SELECT json_build_object(
    'db_now', EXTRACT(EPOCH FROM clock_timestamp())::bigint,
    'nodes', COALESCE((SELECT json_agg(json_build_object(
        'id', node.id::text,
        'k8s_node_name', node.k8s_node_name,
        'drain_engine', node.drain_engine,
        'drain_phase', node.drain_phase,
        'drain_started_at', node.drain_started_at::text,
        'drain_started_us', node.drain_started_us,
        'drain_status', node.drain_status)) FROM node), '[]'::json),
    'evidence', COALESCE((SELECT json_object_agg(evidence.sandbox_id::text,
        row_to_json(evidence)::jsonb - 'sandbox_id') FROM evidence), '{{}}'::json)
)::text
"""


def read_node_state(args: argparse.Namespace, node: str) -> dict[str, Any]:
    raw = prune.psql_script(args, read_only_script(node_state_query(node)))
    rows = list(csv.reader(io.StringIO(raw.strip())))
    if len(rows) != 1 or len(rows[0]) != 1:
        raise Refusal(f"unexpected database answer: {raw[:200]!r}")
    return json.loads(rows[0][0])


def load_live_sandbox_ids_on_node(args: argparse.Namespace, k8s_node_name: str) -> set[str]:
    pods = prune.load_live_pods(args)
    live = {
        name: pod
        for name, pod in pods.items()
        if pod.node_name == k8s_node_name and pod.phase not in prune.TERMINAL_POD_PHASES
    }
    return set(prune.sandbox_ids_from_live_pods(live))


@dataclass(frozen=True)
class DrainIdentity:
    node_id: str
    k8s_node_name: str
    drain_started_at: str
    generation: int
    reported_at: int


def gate_node(state: dict[str, Any]) -> tuple[DrainIdentity, list[dict[str, Any]]]:
    """Refuse unless exactly one node matches and it is in a v2 drain in phase
    `draining` with a stored report no older than REPORT_MAX_AGE_SECONDS."""
    nodes = state["nodes"]
    if len(nodes) != 1:
        raise Refusal(f"expected exactly one node to match, found {len(nodes)}")
    node = nodes[0]
    if not node["k8s_node_name"]:
        raise Refusal("the node records no Kubernetes node name")
    if node["drain_engine"] != "v2":
        raise Refusal(f"the node is not in a v2 drain (drain_engine={node['drain_engine']!r})")
    if node["drain_phase"] != "draining":
        raise Refusal(f"the v2 drain is not draining (drain_phase={node['drain_phase']!r})")
    status = node["drain_status"] or {}
    if node["drain_started_us"] is None or status.get("generation") != node["drain_started_us"]:
        raise Refusal("the drain's status does not name the drain's generation")
    report = status.get("report")
    if not report or not isinstance(report.get("reported_at"), int):
        raise Refusal("the drain has no stored report")
    age = int(state["db_now"]) - report["reported_at"]
    if age > REPORT_MAX_AGE_SECONDS:
        raise Refusal(
            f"the stored report is {age}s old, over {REPORT_MAX_AGE_SECONDS}s "
            "(5 x the controller's DrainNode timeout)"
        )
    identity = DrainIdentity(
        node_id=node["id"],
        k8s_node_name=node["k8s_node_name"],
        drain_started_at=node["drain_started_at"],
        generation=node["drain_started_us"],
        reported_at=report["reported_at"],
    )
    return identity, list(report.get("pending") or [])


def classify(
    entry: dict[str, Any],
    *,
    identity: DrainIdentity,
    counts: Counter[str],
    evidence: dict[str, Any],
    live_ids: set[str],
    db_now: int,
    min_age_hours: int,
    include_ids: set[str],
) -> tuple[str, list[str], dict[str, Any]]:
    """The shape, the skip reasons (empty: selected) and the evidence read
    for one pending entry."""
    reason = entry.get("reason", "")
    shape = SHAPE_BY_REASON.get(reason, "")
    raw_id = str(entry.get("sandbox_id", ""))
    skips: list[str] = []
    try:
        sandbox_id = prune.parse_uuid(raw_id)
    except ValueError:
        sandbox_id = ""
    cp = evidence.get(sandbox_id) or {}
    facts: dict[str, Any] = {
        "reason": reason,
        "wait": entry.get("wait"),
        "since": entry.get("since"),
        "running": entry.get("running", False),
        "pool_member": entry.get("pool_member", False),
        "live_pod_on_node": sandbox_id in live_ids,
        **{key: cp.get(key) for key in sorted(cp)},
    }
    if not shape:
        skips.append("reason_not_selected")
    if not sandbox_id or raw_id != sandbox_id:
        skips.append("sandbox_id_not_canonical_uuid")
    if counts[raw_id] > 1:
        skips.append("listed_more_than_once")
    if entry.get("wait") != "external":
        skips.append("wait_not_external")
    if entry.get("running", False) is not False:
        skips.append("running")
    if entry.get("pool_member", False) is not False:
        skips.append("pool_member")
    since = entry.get("since")
    if not isinstance(since, int):
        skips.append("since_missing")
    elif db_now - since < min_age_hours * 3600:
        skips.append("younger_than_min_age")
    if sandbox_id and not cp:
        skips.append("control_plane_not_read")
    if cp.get("active_executions_on_node"):
        skips.append("active_execution_on_node")
    if cp.get("cp_active_node_id") == identity.node_id:
        skips.append("control_plane_active_on_this_node")
    if sandbox_id in live_ids:
        skips.append("live_sandbox_pod_on_node")

    def restorable_from_storage() -> list[str]:
        why = []
        if not cp.get("ready_full_snapshots"):
            why.append("no_ready_full_snapshot_in_storage")
        if cp.get("cp_pinned_artifact_id") and not cp.get("ready_pinned_full_snapshots"):
            why.append("pinned_artifact_not_ready_in_storage")
        if cp.get("creating_snapshots"):
            why.append("snapshot_upload_in_flight")
        return why

    lifecycle = cp.get("cp_lifecycle")
    if shape == "restoring":
        if lifecycle != "suspended":
            skips.append(f"restoring_control_plane_lifecycle:{lifecycle}")
        skips.extend(restorable_from_storage())
    elif shape == "created" and cp.get("cp_exists"):
        if lifecycle == "suspended":
            skips.extend(restorable_from_storage())
        else:
            if lifecycle != "created" and sandbox_id not in include_ids:
                skips.append(f"created_control_plane_lifecycle:{lifecycle}")
            # A failed cold start returns a row to `created` (cleanup
            # completion `mark_created`), keeping its filesystem. Refuse any
            # sandbox the control plane recorded activity for, or that pins
            # an artifact.
            if cp.get("cp_recorded_activity"):
                skips.append("control_plane_recorded_activity")
            if cp.get("cp_pinned_artifact_id"):
                skips.append("control_plane_pins_artifact")
    return shape, skips, facts


def select(
    args: argparse.Namespace,
    state: dict[str, Any],
    *,
    min_age_hours: int,
    include_ids: set[str],
) -> tuple[DrainIdentity, list[dict[str, Any]]]:
    identity, pending = gate_node(state)
    live_ids = load_live_sandbox_ids_on_node(args, identity.k8s_node_name)
    counts = Counter(str(entry.get("sandbox_id", "")) for entry in pending)
    rows = []
    for entry in pending:
        shape, skips, facts = classify(
            entry,
            identity=identity,
            counts=counts,
            evidence=state["evidence"],
            live_ids=live_ids,
            db_now=int(state["db_now"]),
            min_age_hours=min_age_hours,
            include_ids=include_ids,
        )
        rows.append(
            {
                "sandbox_id": str(entry.get("sandbox_id", "")),
                "reason": entry.get("reason", ""),
                "since": entry.get("since"),
                "shape": shape,
                "decision": "skip" if skips else "select",
                "skip_reasons": skips,
                "evidence": facts,
            }
        )
    return identity, rows


def digest_of(content: dict[str, Any]) -> str:
    canonical = json.dumps(content, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def min_age_hours_arg(value: str) -> int:
    hours = int(value)
    if hours < MIN_AGE_FLOOR_HOURS:
        raise argparse.ArgumentTypeError(
            f"--min-age-hours must be at least {MIN_AGE_FLOOR_HOURS}: a restoring row "
            "with no VM can legitimately last 8 hours"
        )
    return hours


def run_id_arg(value: str) -> str:
    """A run id names the results file, so it must be one safe file-name
    component: no path separator and no `..`."""
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", value) or ".." in value:
        raise argparse.ArgumentTypeError(
            "--run-id must be letters, digits, '.', '_' or '-', start with a letter or "
            "digit, and not contain '..'"
        )
    return value


def run_plan(args: argparse.Namespace) -> int:
    include_ids = {prune.parse_uuid(value) for value in args.include_id}
    state = read_node_state(args, args.node)
    identity, rows = select(
        args, state, min_age_hours=args.min_age_hours, include_ids=include_ids
    )
    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)
    prune.write_csv(
        out / "manifest.csv",
        [
            {
                **row,
                "skip_reasons": ";".join(row["skip_reasons"]),
                "evidence": json.dumps(row["evidence"], sort_keys=True),
            }
            for row in rows
        ],
        MANIFEST_FIELDS,
    )
    content = {
        "node_id": identity.node_id,
        "k8s_node_name": identity.k8s_node_name,
        "drain_started_at": identity.drain_started_at,
        "generation": identity.generation,
        "report_reported_at": identity.reported_at,
        "min_age_hours": args.min_age_hours,
        "include_ids": sorted(include_ids),
        "selected": [
            {"sandbox_id": row["sandbox_id"], "shape": row["shape"], "evidence": row["evidence"]}
            for row in rows
            if row["decision"] == "select"
        ],
    }
    prune.write_json(out / "plan.json", {**content, "digest": digest_of(content)})
    selected = Counter(row["shape"] for row in rows if row["decision"] == "select")
    print(
        f"node {identity.node_id} ({identity.k8s_node_name}): {len(rows)} pending, "
        f"selected created={selected['created']} restoring={selected['restoring']}, "
        f"skipped {len(rows) - sum(selected.values())}"
    )
    print(f"wrote {out / 'manifest.csv'} and {out / 'plan.json'}")
    return 0


def load_plan(path: str) -> dict[str, Any]:
    plan = json.loads(Path(path).read_text())
    digest = plan.pop("digest", None)
    if digest != digest_of(plan):
        raise Refusal("the plan's digest doesn't match its content")
    for item in plan["selected"]:
        if prune.parse_uuid(item["sandbox_id"]) != item["sandbox_id"]:
            raise Refusal(f"the plan names a non-canonical id: {item['sandbox_id']!r}")
    return plan


def gate_same_drain(plan: dict[str, Any], identity: DrainIdentity) -> None:
    for field in ("node_id", "k8s_node_name", "drain_started_at", "generation"):
        if getattr(identity, field) != plan[field]:
            raise Refusal(
                f"the node is no longer in the planned drain: {field} is "
                f"{getattr(identity, field)!r}, the plan has {plan[field]!r}"
            )


def actionable(
    plan: dict[str, Any], rows: list[dict[str, Any]]
) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
    """The plan's ids still selected with unchanged evidence, in plan order,
    and why each other planned id is left alone."""
    fresh = {row["sandbox_id"]: row for row in rows}
    keep, left = [], []
    for item in plan["selected"]:
        row = fresh.get(item["sandbox_id"])
        if row is None:
            why = "no_longer_pending"
        elif row["decision"] != "select":
            why = "no_longer_selected:" + ";".join(row["skip_reasons"])
        elif row["evidence"] != item["evidence"]:
            why = "evidence_changed"
        else:
            keep.append(item)
            continue
        left.append({"sandbox_id": item["sandbox_id"], "shape": item["shape"], "why": why})
    return keep, left


def delete_command(args: argparse.Namespace, manager_pod: str, sandbox_id: str) -> list[str]:
    cmd = kubectl(
        args,
        "-n",
        args.space_namespace,
        "exec",
        manager_pod,
        "-c",
        "sandbox-manager",
        "--",
        prune.SBXMGR_BIN,
        "delete",
        prune.parse_uuid(sandbox_id),
        "--blocking",
    )
    if any(flag in cmd for flag in FORBIDDEN_DELETE_FLAGS):
        raise AssertionError(f"refusing a forbidden delete flag: {cmd}")
    return cmd


def manager_pod_for(args: argparse.Namespace, k8s_node_name: str, *, require_running: bool) -> str:
    manager = prune.load_sandbox_manager_pods(args).get(k8s_node_name)
    if manager is None:
        raise Refusal(f"no sandbox-manager pod on {k8s_node_name}")
    if require_running and manager.phase != "Running":
        raise Refusal(f"the sandbox-manager pod {manager.name} is {manager.phase}")
    return str(manager.name)


def pending_by_id(state: dict[str, Any]) -> dict[str, str]:
    node = state["nodes"][0]
    report = (node["drain_status"] or {}).get("report") or {}
    return {str(e.get("sandbox_id")): str(e.get("reason", "")) for e in report.get("pending") or []}


def print_remaining(state: dict[str, Any]) -> None:
    counts = Counter(pending_by_id(state).values())
    print(f"remaining pending: {sum(counts.values())}")
    for reason, count in sorted(counts.items()):
        print(f"  {count}\t{reason}")


def wait_for_canary(
    args: argparse.Namespace,
    plan: dict[str, Any],
    canary_ids: list[str],
    before: dict[str, str],
) -> tuple[DrainIdentity, list[dict[str, Any]], dict[str, Any]]:
    """Wait for a report stored after the canary deletes, then require the
    canary ids gone from `pending` and no other entry's reason changed."""
    done_at = int(read_node_state(args, plan["node_id"])["db_now"])
    deadline = time.monotonic() + args.canary_wait_seconds
    while True:
        state = read_node_state(args, plan["node_id"])
        identity, _ = gate_node(state)
        gate_same_drain(plan, identity)
        if identity.reported_at > done_at:
            break
        if time.monotonic() >= deadline:
            raise Refusal(
                f"no report stored after the canary within {args.canary_wait_seconds}s"
            )
        time.sleep(args.poll_seconds)
    after = pending_by_id(state)
    still = [sid for sid in canary_ids if sid in after]
    if still:
        raise Refusal(f"canary ids still pending after a newer report: {still}")
    moved = [
        sid for sid, reason in after.items() if sid in before and before[sid] != reason
    ]
    if moved:
        raise Refusal(f"entries moved to a different reason after the canary: {moved}")
    identity, rows = select(
        args,
        state,
        min_age_hours=plan["min_age_hours"],
        include_ids=set(plan["include_ids"]),
    )
    return identity, rows, state


def run_apply(args: argparse.Namespace) -> int:
    plan = load_plan(args.plan)
    out = Path(args.output_dir) if args.output_dir else Path(args.plan).resolve().parent
    if not args.live:
        manager = manager_pod_for(args, plan["k8s_node_name"], require_running=False)
        print(
            f"dry run: would re-read node {plan['node_id']}, require the same v2 drain "
            f"(started {plan['drain_started_at']}) still draining with a fresh report, "
            "recompute the selection, and delete only planned ids still selected with "
            "unchanged evidence, canary first:"
        )
        for item in plan["selected"][: args.max or None]:
            print("  " + " ".join(delete_command(args, manager, item["sandbox_id"])))
        return 0

    state = read_node_state(args, plan["node_id"])
    identity, rows = select(
        args,
        state,
        min_age_hours=plan["min_age_hours"],
        include_ids=set(plan["include_ids"]),
    )
    gate_same_drain(plan, identity)
    before = pending_by_id(state)
    keep, left = actionable(plan, rows)
    for item in left:
        print(f"left alone {item['sandbox_id']}: {item['why']}")
    if args.max:
        keep = keep[: args.max]
    manager = manager_pod_for(args, identity.k8s_node_name, require_running=True)

    per_shape: Counter[str] = Counter()
    canary, rest = [], []
    for item in keep:
        if per_shape[item["shape"]] < args.canary:
            canary.append(item)
            per_shape[item["shape"]] += 1
        else:
            rest.append(item)

    results: list[dict[str, object]] = [
        {"sandbox_id": item["sandbox_id"], "shape": item["shape"], "action": "left_alone",
         "exit_status": "", "message": item["why"], "started_at": "", "finished_at": ""}
        for item in left
    ]

    def leave(items: list[dict[str, str]]) -> None:
        for item in items:
            print(f"left alone {item['sandbox_id']}: {item['why']}")
            results.append(
                {"sandbox_id": item["sandbox_id"], "shape": item["shape"],
                 "action": "left_alone", "exit_status": "", "message": item["why"],
                 "started_at": "", "finished_at": ""}
            )

    def recheck(queue: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Re-run the node gates and the fresh selection; keep only queued ids
        still selected with unchanged evidence."""
        state = read_node_state(args, plan["node_id"])
        fresh_identity, fresh_rows = select(
            args,
            state,
            min_age_hours=plan["min_age_hours"],
            include_ids=set(plan["include_ids"]),
        )
        gate_same_drain(plan, fresh_identity)
        still, gone = actionable({**plan, "selected": queue}, fresh_rows)
        leave(gone)
        return still

    since_recheck = 0

    def delete_all(items: list[dict[str, Any]]) -> bool:
        """Delete one id at a time, stopping at the first failure, and
        re-prove the rest of `items` after every --recheck-every deletes."""
        nonlocal since_recheck
        queue = list(items)
        while queue:
            item = queue.pop(0)
            started = now_utc()
            cmd = delete_command(args, manager, item["sandbox_id"])
            try:
                proc = prune.run(cmd, timeout=args.delete_timeout_seconds, check=False)
                status, message = proc.returncode, (proc.stdout + proc.stderr).strip()[:500]
            except Exception as error:  # a timeout or exec failure stops the run
                status, message = -1, str(error)[:500]
            results.append(
                {"sandbox_id": item["sandbox_id"], "shape": item["shape"],
                 "action": "deleted" if status == 0 else "delete_failed",
                 "exit_status": status, "message": message,
                 "started_at": started, "finished_at": now_utc()}
            )
            print(f"delete {item['sandbox_id']}: exit {status}")
            if status != 0:
                return False
            since_recheck += 1
            if queue and since_recheck >= args.recheck_every:
                since_recheck = 0
                try:
                    queue = recheck(queue)
                except Refusal as refusal:
                    print(f"recheck refused: {refusal}", file=sys.stderr)
                    return False
        return True

    def finish(code: int) -> int:
        out.mkdir(parents=True, exist_ok=True)
        path = out / f"results-{args.run_id}.csv"
        prune.write_csv(path, results, RESULT_FIELDS)
        print(f"wrote {path}")
        print_remaining(read_node_state(args, plan["node_id"]))
        return code

    if not delete_all(canary):
        return finish(1)
    if canary and rest:
        try:
            identity, rows, _ = wait_for_canary(
                args, plan, [item["sandbox_id"] for item in canary], before
            )
        except Refusal as refusal:
            print(f"canary gate refused: {refusal}", file=sys.stderr)
            return finish(1)
        still, gone = actionable({**plan, "selected": rest}, rows)
        leave(gone)
        rest = still
        since_recheck = 0
    return finish(0 if delete_all(rest) else 1)


def run_verify(args: argparse.Namespace) -> int:
    state = read_node_state(args, args.node)
    nodes = state["nodes"]
    if len(nodes) != 1:
        raise Refusal(f"expected exactly one node to match, found {len(nodes)}")
    node = nodes[0]
    report = (node["drain_status"] or {}).get("report") or {}
    age = int(state["db_now"]) - report["reported_at"] if report else None
    print(
        f"node {node['id']} ({node['k8s_node_name']}): engine={node['drain_engine']} "
        f"phase={node['drain_phase']} report_age_seconds={age}"
    )
    print_remaining(state)
    return 0


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)

    def common(p: argparse.ArgumentParser) -> None:
        p.add_argument("--context", required=True)
        p.add_argument("--space-namespace", default=prune.DEFAULT_SPACE_NAMESPACE)
        p.add_argument("--sandbox-namespace", default=prune.DEFAULT_SANDBOX_NAMESPACE)
        p.add_argument("--postgres-bastion", default=prune.DEFAULT_POSTGRES_BASTION)

    plan = sub.add_parser("plan", help="read-only: write the manifest and plan")
    common(plan)
    plan.add_argument("--node", required=True, help="node id or Kubernetes node name")
    plan.add_argument("--output-dir", required=True)
    plan.add_argument("--min-age-hours", type=min_age_hours_arg, default=DEFAULT_MIN_AGE_HOURS)
    plan.add_argument(
        "--include-id",
        action="append",
        default=[],
        help="a created record whose control-plane lifecycle is not created or "
        "suspended; overrides only that rule. Naming one whose lifecycle is transient "
        "(for example creating) removes the node's report of it, after which the control "
        "plane's orphan handling may resolve that sandbox: check the row first",
    )

    apply = sub.add_parser("apply", help="delete the plan's still-selected ids")
    common(apply)
    apply.add_argument("--plan", required=True)
    apply.add_argument("--run-id", required=True, type=run_id_arg)
    apply.add_argument("--live", action="store_true")
    apply.add_argument("--canary", type=prune.positive_int, default=1)
    apply.add_argument("--max", type=prune.non_negative_int, default=0, help="0: no cap")
    apply.add_argument("--output-dir")
    apply.add_argument("--canary-wait-seconds", type=prune.positive_int, default=600)
    apply.add_argument("--poll-seconds", type=prune.positive_int, default=10)
    apply.add_argument(
        "--recheck-every",
        type=prune.positive_int,
        default=25,
        help="re-run the node gates and the selection after this many deletes",
    )
    apply.add_argument("--delete-timeout-seconds", type=prune.positive_int, default=600)

    verify = sub.add_parser("verify", help="read-only: pending counts per reason")
    common(verify)
    verify.add_argument("--node", required=True)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    handlers = {"plan": run_plan, "apply": run_apply, "verify": run_verify}
    try:
        return handlers[args.command](args)
    except Refusal as refusal:
        print(f"refused: {refusal}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
