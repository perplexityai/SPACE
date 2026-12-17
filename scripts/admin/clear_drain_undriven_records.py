#!/usr/bin/env python3
"""Clear the no-data local records a v2 drain reports but doesn't drive.

A v2 drain lists every local sandbox record it can't move in its report's
`pending`. Two shapes are records the drain never drives: a `created` row and
a `restoring` row, each with no started VM. This tool selects only those, and
only when the control plane (and, for `restoring`, the record's own snapshot
directory) shows that nothing the sandbox could need lives in them, then feeds
the selected ids one at a time to the node's ordinary
`space-sbxmgr delete <id> --blocking`.

That delete is not conditional on state, age or ownership, so every safety
check is in the selection here, and in the node being sealed by its v2 drain.

  plan    read-only: refuse unless the node is in a fresh v2 `draining`
          drain with no node-wide `blocked` problem, then write a CSV
          manifest of every pending entry and a plan file of the selected ids.
  apply   without --live, print what it would run and exec nothing. With
          --live: before each delete, re-read the node and recompute the
          selection, and delete the id only while it is in the plan and still
          selected with unchanged evidence; canary first, stop at the first
          failure.
  verify  read-only: print the stored report's pending, blocked and
          unrecorded counts; exit non-zero unless all are empty.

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
# (crates/l40_api/sbx/mgr/server/src/service/drain_node/planner.rs, `detail`;
# its `reason_text_tests` pin both strings). The stored report calls `reason`
# and `since` display-only (StoredV2Pending, node/registration/store/src/
# drain_v2.rs); this script depends on both: it matches these two texts
# exactly and reads `since` for the age rule. The node's `reason_code` gives
# both one code (`LifecycleSettling`) and the controller doesn't store it, so
# the exact text is the only discriminator. Any other text, including one of
# these with a suffix, selects nothing.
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

# Where sandbox-manager keeps a sandbox's captures: `<SANDBOX_CACHE_DIR>/<id>`
# (host/layout `SANDBOX_CACHE_DIR`). A local capture is any of
#   snapshot/snapshot.json  the capture's metadata (snapshot_upload.rs
#                           `SnapshotMeta`), whose `local_artifact_id` a local
#                           capture writes and a remote staging keeps;
#   snapshot/vmstate        what a later start adopts as a capture on its own
#                           (service/start.rs, `adopt_suspended`), with or
#                           without metadata;
#   snapshots/<entry>       a capture staged by a suspend and not yet
#                           published (suspend_snapshot_publication.rs); the
#                           staging parent itself stays behind empty.
SANDBOX_CACHE_DIR = "/space/cache/firecracker/sandboxes"
# Run in the sandbox-manager container as `sh -c SCRIPT sh <root> <id>`. Only
# exit 0 prints, and what it prints is snapshot.json's content. A path is
# taken as absent only when its parent could be listed.
READ_LOCAL_SNAPSHOT_SCRIPT = r"""
root=$1; d=$1/$2; s=$1/$2/snapshot
[ -d "$root" ] || exit 10
[ -r "$root" ] && [ -x "$root" ] || exit 14
if [ ! -e "$d" ] && [ ! -L "$d" ]; then exit 11; fi
[ -d "$d" ] && [ -r "$d" ] && [ -x "$d" ] || exit 14
t=$1/$2/snapshots
if [ -e "$t" ] || [ -L "$t" ]; then
  staged=$(ls -A -- "$t") || exit 14
  [ -z "$staged" ] || exit 12
fi
if [ ! -e "$s" ] && [ ! -L "$s" ]; then exit 11; fi
[ -d "$s" ] && [ -r "$s" ] && [ -x "$s" ] || exit 14
if [ -e "$s/snapshot.json" ]; then exec cat -- "$s/snapshot.json"; fi
if [ -e "$s/vmstate" ] || [ -L "$s/vmstate" ]; then exit 12; fi
exit 13
"""
# The script's exit statuses, as the read's `state`.
LOCAL_READ_STATES = {
    10: "cache_root_not_a_directory",
    11: "no_local_capture",
    12: "capture_without_metadata",
    13: "snapshot_directory_without_capture",
    14: "probe_failed",
}

# Flags of `space-sbxmgr delete` this tool never passes.
FORBIDDEN_DELETE_FLAGS = ("--all", "--template", "--discard-retained-filesystem", "--reason")

MANIFEST_FIELDS = [
    "node_id",
    "generation",
    "sandbox_id",
    "reason",
    "since",
    "shape",
    "decision",
    "skip_reasons",
    "stored_capture_predates_placement",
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


def node_state_query(node: str, evidence_for: str | None = None) -> str:
    """The node row(s) matching `node` (an id or Kubernetes node name), the
    database clock, and the control-plane evidence for every sandbox id its
    stored report lists pending (only `evidence_for`, when given), as one
    JSON document.

    A sandbox's newest snapshot is ranked the way the store ranks captures:
    by registration time, the first `timestamp` of any row of the same
    capture (`capture_registered_at`, sandbox/portability/src/
    capture_order.rs), then by `timestamp` and `id`."""
    literal = prune.sql_literal(node)
    only = f"\n       AND lower(e->>'sandbox_id') = lower({prune.sql_literal(evidence_for)})" if evidence_for else ""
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
     WHERE (e->>'sandbox_id') ~* '^[0-9a-f]{{8}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{12}}$'{only}
),
evidence AS (
    SELECT ids.sandbox_id,
           s.id IS NOT NULL AS cp_exists,
           s.lifecycle AS cp_lifecycle,
           s.active_node_id::text AS cp_active_node_id,
           s.target_node_id::text AS cp_target_node_id,
           s.current_local_artifact_id::text AS cp_pinned_artifact_id,
           s.current_local_artifact_kind AS cp_pinned_artifact_kind,
           (s.last_access_at IS NOT NULL OR s.last_command_at IS NOT NULL) AS cp_recorded_activity,
           (SELECT count(*) FROM sandbox_k8s_executions x, one
             WHERE x.sandbox_id = ids.sandbox_id AND x.active
               AND x.k8s_node_name = one.k8s_node_name) AS active_executions_on_node,
           (SELECT count(*) FROM snapshots sn
             WHERE sn.sandbox_id = ids.sandbox_id AND sn.state = 'creating') AS creating_snapshots,
           newest.snapshot_id AS newest_snapshot_id,
           newest.type AS newest_snapshot_type,
           newest.state AS newest_snapshot_state,
           newest.local_artifact_id AS newest_local_artifact_id,
           newest.artifact_kind AS newest_artifact_kind,
           newest.live_location AS newest_has_live_location,
           (newest.snapshot_id IS NOT NULL AND s.current_local_artifact_id IS NULL
             AND s.placement_changed_at IS NOT NULL
             AND newest.registered_at < s.placement_changed_at) AS newest_predates_placement
      FROM ids
      LEFT JOIN sandboxes s ON s.id = ids.sandbox_id
      LEFT JOIN LATERAL (
          SELECT sn.id::text AS snapshot_id, sn.type, sn.state,
                 sn.local_artifact_id::text AS local_artifact_id, sn.artifact_kind,
                 reg.registered_at,
                 EXISTS (SELECT 1 FROM snapshot_storage_locations ssl
                          WHERE ssl.snapshot_id = sn.id AND ssl.orphaned_at IS NULL) AS live_location
            FROM snapshots sn
           CROSS JOIN LATERAL (
               SELECT COALESCE((SELECT MIN(f.timestamp) FROM snapshots f
                                 WHERE f.sandbox_id = sn.sandbox_id AND f.type = sn.type
                                   AND f.local_artifact_id = sn.local_artifact_id
                                   AND f.artifact_kind IS NOT DISTINCT FROM sn.artifact_kind),
                               sn.timestamp) AS registered_at) reg
           WHERE sn.sandbox_id = ids.sandbox_id
           ORDER BY reg.registered_at DESC, sn.timestamp DESC, sn.id DESC
           LIMIT 1
      ) newest ON TRUE
)
SELECT json_build_object(
    'db_now', floor(EXTRACT(EPOCH FROM clock_timestamp()))::bigint,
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


def read_node_state(
    args: argparse.Namespace, node: str, *, evidence_for: str | None = None
) -> dict[str, Any]:
    raw = prune.psql_script(args, read_only_script(node_state_query(node, evidence_for)))
    # The whole document is one CSV field, and a large report outgrows the
    # csv module's default field limit.
    csv.field_size_limit(max(csv.field_size_limit(), len(raw) + 1))
    rows = list(csv.reader(io.StringIO(raw.strip())))
    if len(rows) != 1 or len(rows[0]) != 1:
        raise Refusal(f"unexpected database answer: {raw[:200]!r}")
    return json.loads(rows[0][0])


def load_live_sandbox_ids_on_node(args: argparse.Namespace, k8s_node_name: str) -> set[str]:
    pods = prune.load_live_pods(args, node_name=k8s_node_name)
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
    unrecorded: int


def stored_report(state: dict[str, Any]) -> dict[str, Any]:
    node = state["nodes"][0]
    return (node["drain_status"] or {}).get("report") or {}


def gate_node(
    state: dict[str, Any], excused: frozenset[str] = frozenset()
) -> tuple[DrainIdentity, list[dict[str, Any]]]:
    """Refuse unless exactly one node matches and it is in a v2 drain in phase
    `draining` with a stored report no older than REPORT_MAX_AGE_SECONDS, not
    from the future, and with nothing `blocked` but reasons in `excused`."""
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
    if not report or type(report.get("reported_at")) is not int:
        raise Refusal("the drain has no stored report")
    age = int(state["db_now"]) - report["reported_at"]
    if age < 0:
        raise Refusal(f"the stored report is dated {-age}s in the future")
    if age > REPORT_MAX_AGE_SECONDS:
        raise Refusal(
            f"the stored report is {age}s old, over {REPORT_MAX_AGE_SECONDS}s "
            "(5 x the controller's DrainNode timeout)"
        )
    # A node-wide problem: the node's report may be incomplete.
    blocked = report.get("blocked") or []
    reasons = [str(b.get("reason", b)) if isinstance(b, dict) else str(b) for b in blocked]
    if [r for r in reasons if r not in excused]:
        raise Refusal(f"the node reports blocked: {reasons}")
    identity = DrainIdentity(
        node_id=node["id"],
        k8s_node_name=node["k8s_node_name"],
        drain_started_at=node["drain_started_at"],
        generation=node["drain_started_us"],
        reported_at=report["reported_at"],
        unrecorded=len(report.get("unrecorded") or []),
    )
    return identity, list(report.get("pending") or [])


def read_local_snapshot_command(
    args: argparse.Namespace, manager_pod: str, sandbox_id: str
) -> list[str]:
    return kubectl(
        args,
        "-n",
        args.space_namespace,
        "exec",
        manager_pod,
        "-c",
        "sandbox-manager",
        "--",
        "sh",
        "-c",
        READ_LOCAL_SNAPSHOT_SCRIPT,
        "sh",
        SANDBOX_CACHE_DIR,
        prune.parse_uuid(sandbox_id),
    )


def classify_local_read(returncode: int, stdout: str) -> dict[str, Any]:
    """What the script's answer means: a `state`, and for `present` the
    capture's id and creation time as snapshot.json names them."""
    if returncode != 0:
        return {"state": LOCAL_READ_STATES.get(returncode, f"exit_{returncode}")}
    try:
        meta = json.loads(stdout)
    except ValueError:
        return {"state": "metadata_not_json"}
    if not isinstance(meta, dict):
        return {"state": "metadata_not_an_object"}
    artifact = meta.get("local_artifact_id")
    try:
        artifact = prune.parse_uuid(artifact) if isinstance(artifact, str) else artifact
    except ValueError:
        pass  # kept as read; it matches no stored id
    return {"state": "present", "local_artifact_id": artifact, "created_at": meta.get("created_at")}


def read_local_snapshot(args: argparse.Namespace, manager_pod: str, sandbox_id: str) -> dict[str, Any]:
    """Read-only: what the record's cache directory holds, through
    `manager_pod`."""
    try:
        proc = prune.run(
            read_local_snapshot_command(args, manager_pod, sandbox_id), timeout=60, check=False
        )
    except Exception as error:  # a timeout or exec failure: not read
        return {"state": "exec_failed", "error": str(error)[:200]}
    return classify_local_read(proc.returncode, proc.stdout)


def local_capture_skips(seen: dict[str, Any], stored: str | None) -> list[str]:
    """Why the record's local capture is not proven to be the stored one:
    empty when there is none, or when its snapshot.json names `stored`."""
    if seen["state"] == "no_local_capture":
        return []
    if seen["state"] == "present":
        if stored and seen.get("local_artifact_id") == stored:
            return []
        return ["local_capture_is_not_the_stored_capture"]
    if seen["state"] == "capture_without_metadata":
        return ["local_capture_is_not_the_stored_capture"]
    return ["local_snapshot_not_read"]


def needs_local_read(shape: str, cp: dict[str, Any]) -> bool:
    """Whether the record rests on a stored capture, so its own cache must
    hold no other capture: `restoring`, or `created` whose sandbox is
    `suspended`."""
    return shape == "restoring" or (shape == "created" and cp.get("cp_lifecycle") == "suspended")


def stored_capture_proof(cp: dict[str, Any]) -> list[str]:
    """Why the stored capture is not proven the newest capture of this
    sandbox: the newest `snapshots` row, of any state, must be a `ready`
    full snapshot with a location that isn't orphaned, nothing may be
    `creating`, and a pin must name that snapshot. This proves nothing about
    which snapshot a wake selects; that is the store's choice."""
    why = []
    if not cp.get("newest_snapshot_id"):
        why.append("no_snapshot_registered")
    else:
        if cp.get("newest_snapshot_type") != "full" or cp.get("newest_snapshot_state") != "ready":
            why.append("newest_snapshot_not_ready_full")
        if not cp.get("newest_has_live_location"):
            why.append("newest_snapshot_has_no_live_location")
    if cp.get("creating_snapshots"):
        why.append("snapshot_upload_in_flight")
    pinned = cp.get("cp_pinned_artifact_id")
    if pinned and (
        pinned != cp.get("newest_local_artifact_id")
        or cp.get("cp_pinned_artifact_kind") != cp.get("newest_artifact_kind")
    ):
        why.append("pin_is_not_the_newest_snapshot")
    return why


def classify(
    entry: dict[str, Any],
    *,
    identity: DrainIdentity,
    counts: Counter[str],
    evidence: dict[str, Any],
    live_ids: set[str],
    local: dict[str, dict[str, Any]],
    db_now: int,
    min_age_hours: int,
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
        "running": entry.get("running"),
        "pool_member": entry.get("pool_member"),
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
    # The node always serializes both; absent is not false.
    if entry.get("running") is not False:
        skips.append("running")
    if entry.get("pool_member") is not False:
        skips.append("pool_member")
    since = entry.get("since")
    if not (type(since) is int and 0 < since <= db_now):
        skips.append("since_invalid")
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

    lifecycle = cp.get("cp_lifecycle")
    if shape == "restoring":
        if lifecycle != "suspended":
            skips.append(f"restoring_control_plane_lifecycle:{lifecycle}")
        # A suspended row with a target is mid-placement, wherever it points.
        if cp.get("cp_target_node_id"):
            skips.append("restoring_control_plane_has_target")
        skips.extend(stored_capture_proof(cp))
    elif shape == "created" and cp.get("cp_exists"):
        # `target_node_id` isn't read for `created`: a created row keeps the
        # target of a placement whose create never started, and its local
        # record is exactly the no-data record this tool exists for. A new
        # placement elsewhere does a fresh create. Refusing a target here
        # would leave the main case stuck; an active placement here stays
        # refused above.
        if lifecycle == "suspended":
            skips.extend(stored_capture_proof(cp))
        else:
            if lifecycle != "created":
                skips.append(f"created_control_plane_lifecycle:{lifecycle}")
            # A failed cold start returns a row to `created` (cleanup
            # completion `mark_created`), keeping its filesystem. Refuse any
            # sandbox the control plane recorded activity for, or that pins
            # an artifact.
            if cp.get("cp_recorded_activity"):
                skips.append("control_plane_recorded_activity")
            if cp.get("cp_pinned_artifact_id"):
                skips.append("control_plane_pins_artifact")
    if needs_local_read(shape, cp):
        # The control plane can't show a newer capture the worker never
        # registered, which a later start here would adopt: the record's own
        # cache must hold no capture, or the stored one.
        seen = local.get(sandbox_id, {"state": "not_read"})
        facts["local_snapshot"] = seen
        skips.extend(local_capture_skips(seen, cp.get("newest_local_artifact_id")))
    return shape, skips, facts


def stored_capture_predates_placement(shape: str, facts: dict[str, Any]) -> str:
    """For a row whose sandbox rests on its stored capture: whether that
    capture was registered before the row's last placement change and the
    row has no pin. Empty otherwise."""
    if needs_local_read(shape, facts):
        return "true" if facts.get("newest_predates_placement") else "false"
    return ""


def select(
    args: argparse.Namespace,
    state: dict[str, Any],
    *,
    min_age_hours: int,
    read_local_for: set[str] | None = None,
    manager: str | None = None,
) -> tuple[DrainIdentity, list[dict[str, Any]]]:
    """Gate the node and classify every pending entry. The cache of an entry
    that needs the local read is read through `manager` (resolved here when
    None) only for ids in `read_local_for` (None: all); any other such entry
    is skipped unread."""
    identity, pending = gate_node(state)
    live_ids = load_live_sandbox_ids_on_node(args, identity.k8s_node_name)
    counts = Counter(str(entry.get("sandbox_id", "")) for entry in pending)
    to_read = []
    for entry in pending:
        raw_id = str(entry.get("sandbox_id", ""))
        shape = SHAPE_BY_REASON.get(entry.get("reason", ""), "")
        try:
            sandbox_id = prune.parse_uuid(raw_id)
        except ValueError:
            continue
        if sandbox_id != raw_id or not needs_local_read(shape, state["evidence"].get(sandbox_id) or {}):
            continue
        if read_local_for is None or sandbox_id in read_local_for:
            to_read.append(sandbox_id)
    local: dict[str, dict[str, Any]] = {}
    if to_read:
        if manager is None:
            manager = manager_pod_for(args, identity.k8s_node_name, require_running=True)
        for sandbox_id in to_read:
            local[sandbox_id] = read_local_snapshot(args, manager, sandbox_id)
            print(f"read {sandbox_id} through {manager}: {local[sandbox_id]['state']}")
    rows = []
    for entry in pending:
        shape, skips, facts = classify(
            entry,
            identity=identity,
            counts=counts,
            evidence=state["evidence"],
            live_ids=live_ids,
            local=local,
            db_now=int(state["db_now"]),
            min_age_hours=min_age_hours,
        )
        rows.append(
            {
                "sandbox_id": str(entry.get("sandbox_id", "")),
                "reason": entry.get("reason", ""),
                "since": entry.get("since"),
                "shape": shape,
                "decision": "skip" if skips else "select",
                "skip_reasons": skips,
                "stored_capture_predates_placement": stored_capture_predates_placement(shape, facts),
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


def print_unrecorded(identity: DrainIdentity) -> None:
    print(
        f"unrecorded: {identity.unrecorded} (evacuations the controller hasn't recorded; "
        "not a refusal)"
    )


def run_plan(args: argparse.Namespace) -> int:
    state = read_node_state(args, args.node)
    identity, rows = select(args, state, min_age_hours=args.min_age_hours)
    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)
    prune.write_csv(
        out / "manifest.csv",
        [
            {
                **row,
                "node_id": identity.node_id,
                "generation": identity.generation,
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
    print_unrecorded(identity)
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
    """Pending reasons by id, for the canary's comparison only."""
    return {
        str(e.get("sandbox_id")): str(e.get("reason", ""))
        for e in stored_report(state).get("pending") or []
    }


def print_remaining(state: dict[str, Any]) -> None:
    pending = list(stored_report(state).get("pending") or [])
    counts = Counter(str(e.get("reason", "")) for e in pending)
    print(f"remaining pending: {len(pending)}")
    for reason, count in sorted(counts.items()):
        print(f"  {count}\t{reason}")


class DrainEnded(Refusal):
    """The planned drain is gone from the node's row: finished and cleared,
    or replaced by another drain."""


def wait_for_report_after(
    args: argparse.Namespace,
    plan: dict[str, Any],
    done_at: int,
    *,
    draining: bool,
    excused: frozenset[str] = frozenset(),
) -> dict[str, Any]:
    """The state once the planned drain has a report stored after `done_at`,
    by the database clock. With `draining`, every read passes the full node
    gate, except that a report not stored after `done_at` may block on
    reasons in `excused`; without it (the closing count), the drain only has
    to be the same v2 drain, which may have reached `drained`."""
    deadline = time.monotonic() + args.canary_wait_seconds
    while True:
        state = read_node_state(args, plan["node_id"])
        reported_at: Any
        if draining:
            reported_at = stored_report(state).get("reported_at") if len(state["nodes"]) == 1 else None
            newer = type(reported_at) is int and reported_at > done_at
            identity, _ = gate_node(state, frozenset() if newer else excused)
            gate_same_drain(plan, identity)
        else:
            nodes = state["nodes"]
            if len(nodes) != 1:
                raise DrainEnded(f"expected exactly one node to match, found {len(nodes)}")
            status = nodes[0]["drain_status"] or {}
            if nodes[0]["drain_engine"] != "v2" or "generation" not in status:
                raise DrainEnded(
                    "the node is no longer in the planned drain: its drain finished or was "
                    "undrained and its status was cleared; nothing left to count"
                )
            if status.get("generation") != plan["generation"]:
                raise DrainEnded(
                    f"the node is in another drain (generation {status.get('generation')!r}, "
                    f"the plan has {plan['generation']!r}); nothing of the planned drain to count"
                )
            reported_at = (status.get("report") or {}).get("reported_at")
        if type(reported_at) is int and reported_at > done_at:
            return state
        if time.monotonic() >= deadline:
            raise Refusal(f"no report stored within {args.canary_wait_seconds}s")
        time.sleep(args.poll_seconds)


def own_orphan_dirs(deleted_ids: set[str]) -> frozenset[str]:
    """The blocked reasons naming the cache directories of `deleted_ids`."""
    return frozenset(f"orphan cache directory {SANDBOX_CACHE_DIR}/{sid}" for sid in deleted_ids)


def only_own_orphan_dirs(state: dict[str, Any], deleted_ids: set[str]) -> bool:
    """Whether the stored report blocks on nothing but the cache directories
    of ids this run deleted: the node's orphan scan runs before it reads the
    rows, so a delete between the two reads leaves one report naming the
    deleted sandbox's directory, though both are gone."""
    if len(state["nodes"]) != 1:
        return False
    report = stored_report(state)
    blocked = report.get("blocked") or []
    own = own_orphan_dirs(deleted_ids)
    reasons = [b.get("reason") if isinstance(b, dict) else b for b in blocked]
    return bool(reasons) and type(report.get("reported_at")) is int and all(r in own for r in reasons)


def run_apply(args: argparse.Namespace) -> int:
    plan = load_plan(args.plan)
    out = Path(args.output_dir) if args.output_dir else Path(args.plan).resolve().parent
    if not args.live:
        manager = manager_pod_for(args, plan["k8s_node_name"], require_running=False)
        print(
            f"dry run: would re-read node {plan['node_id']}, require the same v2 drain "
            f"(started {plan['drain_started_at']}) still draining with a fresh report, "
            "and before each delete recompute the selection and delete only a planned id "
            "still selected with unchanged evidence, canary first:"
        )
        for item in plan["selected"][: args.max or None]:
            print("  " + " ".join(delete_command(args, manager, item["sandbox_id"])))
        return 0

    planned = {item["sandbox_id"] for item in plan["selected"]}
    state = read_node_state(args, plan["node_id"])
    identity, rows = select(
        args, state, min_age_hours=plan["min_age_hours"], read_local_for=planned
    )
    gate_same_drain(plan, identity)
    print_unrecorded(identity)
    before = pending_by_id(state)
    keep, left = actionable(plan, rows)
    if args.max:
        keep = keep[: args.max]
    manager_pod_for(args, identity.k8s_node_name, require_running=True)

    per_shape: Counter[str] = Counter()
    canary, rest = [], []
    for item in keep:
        if per_shape[item["shape"]] < args.canary:
            canary.append(item)
            per_shape[item["shape"]] += 1
        else:
            rest.append(item)

    results: list[dict[str, object]] = []
    deleted: list[dict[str, Any]] = []

    def leave(items: list[dict[str, str]]) -> None:
        for item in items:
            print(f"left alone {item['sandbox_id']}: {item['why']}")
            results.append(
                {"sandbox_id": item["sandbox_id"], "shape": item["shape"],
                 "action": "left_alone", "exit_status": "", "message": item["why"],
                 "started_at": "", "finished_at": ""}
            )

    leave(left)

    def reprove(item: dict[str, Any]) -> str | None:
        """Re-run the node gates and the fresh selection for one id, reading
        its cache through the one sandbox-manager pod resolved here; that pod,
        to delete it through, or None to leave it."""
        fresh_state = read_node_state(args, plan["node_id"], evidence_for=item["sandbox_id"])
        if only_own_orphan_dirs(fresh_state, {d["sandbox_id"] for d in deleted}):
            # Once: a report stored after this one must not block at all.
            print("the node's report blocks only on cache directories of ids this run "
                  "deleted; waiting for its next report")
            wait_for_report_after(
                args, plan, stored_report(fresh_state)["reported_at"], draining=True,
                excused=own_orphan_dirs({d["sandbox_id"] for d in deleted}),
            )
            fresh_state = read_node_state(args, plan["node_id"], evidence_for=item["sandbox_id"])
        fresh_identity, _ = gate_node(fresh_state)
        gate_same_drain(plan, fresh_identity)
        manager = manager_pod_for(args, fresh_identity.k8s_node_name, require_running=True)
        _, fresh_rows = select(
            args,
            fresh_state,
            min_age_hours=plan["min_age_hours"],
            read_local_for={item["sandbox_id"]},
            manager=manager,
        )
        _still, gone = actionable({**plan, "selected": [item]}, fresh_rows)
        if gone:
            leave(gone)
            return None
        return manager

    def delete_all(items: list[dict[str, Any]]) -> bool:
        """Re-prove, then delete, one id at a time; stop at the first refusal
        or failure."""
        for item in items:
            try:
                manager = reprove(item)
            except Refusal as refusal:
                print(f"re-proof refused before {item['sandbox_id']}: {refusal}", file=sys.stderr)
                return False
            if manager is None:
                continue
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
            print(f"delete {item['sandbox_id']} through {manager}: exit {status}")
            if status != 0:
                return False
            deleted.append(item)
        return True

    def canary_then_rest() -> int:
        if not delete_all(canary):
            return 1
        if not rest:
            return 0
        succeeded: dict[str, list[str]] = {item["shape"]: [] for item in canary}
        for item in deleted:
            succeeded[item["shape"]].append(item["sandbox_id"])
        code = 0
        released = []
        for shape in sorted({item["shape"] for item in rest}):
            if succeeded.get(shape):
                released.append(shape)
            else:
                print(
                    f"canary gate: no {shape} canary was deleted; leaving the rest of the "
                    f"{shape} batch",
                    file=sys.stderr,
                )
                leave([{**item, "why": f"no_successful_{shape}_canary"}
                       for item in rest if item["shape"] == shape])
                code = 1
        if not released:
            return code
        done_at = int(read_node_state(args, plan["node_id"])["db_now"])
        try:
            proof = wait_for_report_after(
                args, plan, done_at, draining=True,
                excused=own_orphan_dirs({d["sandbox_id"] for d in deleted}),
            )
        except Refusal as refusal:
            print(f"canary gate refused: no report stored after the canary: {refusal}",
                  file=sys.stderr)
            return 1
        after = pending_by_id(proof)
        still = [sid for ids in succeeded.values() for sid in ids if sid in after]
        if still:
            print(f"canary gate refused: canary ids still pending after a newer report: {still}",
                  file=sys.stderr)
            return 1
        # Only an entry the tool selects from could show what the canary's
        # delete did; the drain moves its own entries between its reasons.
        moved = [
            sid for sid, reason in after.items()
            if before.get(sid) in SHAPE_BY_REASON and before[sid] != reason
        ]
        if moved:
            print(f"canary gate refused: created or restoring entries moved to a different reason after the canary: "
                  f"{moved}", file=sys.stderr)
            return 1
        print(f"canary gate passed for {', '.join(released)}: report stored at "
              f"{stored_report(proof)['reported_at']}")
        if not delete_all([item for item in rest if item["shape"] in released]):
            return 1
        return code

    def finish(code: int) -> int:
        out.mkdir(parents=True, exist_ok=True)
        path = out / f"results-{args.run_id}.csv"
        prune.write_csv(path, results, RESULT_FIELDS)
        print(f"wrote {path}")
        state: dict[str, Any] | None = None
        try:
            state = read_node_state(args, plan["node_id"])
            if not deleted:
                print_remaining(state)
                return code
            # The count must come from a report stored after the last delete.
            state = wait_for_report_after(args, plan, int(state["db_now"]), draining=False)
        except DrainEnded as ended:
            print(f"no remaining count: {ended}", file=sys.stderr)
            return code or 1
        except Refusal as refusal:
            print(f"the remaining count predates the last delete: {refusal}", file=sys.stderr)
            if state is not None:
                print_remaining(state)
            return code or 1
        except Exception as error:  # the read itself failed
            print(f"no remaining count: {error}", file=sys.stderr)
            return code or 1
        print_remaining(state)
        return code

    code = 1
    try:
        code = canary_then_rest()
    except Exception as error:  # a read or exec failure mid-run; record what was done
        print(f"stopped: {error}", file=sys.stderr)
        code = 1
    finally:
        code = finish(code)
    return code


def run_verify(args: argparse.Namespace) -> int:
    state = read_node_state(args, args.node)
    nodes = state["nodes"]
    if len(nodes) != 1:
        raise Refusal(f"expected exactly one node to match, found {len(nodes)}")
    node = nodes[0]
    report = stored_report(state)
    reported_at = report.get("reported_at")
    age = int(state["db_now"]) - reported_at if type(reported_at) is int else None
    print(
        f"node {node['id']} ({node['k8s_node_name']}): engine={node['drain_engine']} "
        f"phase={node['drain_phase']} report_age_seconds={age}"
    )
    if not report:
        print("verify failed: the node has no stored report", file=sys.stderr)
        return 1
    pending = list(report.get("pending") or [])
    blocked = list(report.get("blocked") or [])
    unrecorded = list(report.get("unrecorded") or [])
    print_remaining(state)
    print(f"blocked: {len(blocked)}")
    for item in blocked:
        print(f"  {item.get('reason', item) if isinstance(item, dict) else item}")
    print(f"unrecorded: {len(unrecorded)}")
    ids = Counter(str(e.get("sandbox_id", "")) for e in pending)
    for sandbox_id, count in sorted(ids.items()):
        if count > 1:
            print(f"warning: {sandbox_id} is listed {count} times in pending", file=sys.stderr)
    failures = [
        message
        for message, items in (
            ("pending is not empty", pending),
            ("blocked is not empty", blocked),
            ("unrecorded is not empty", unrecorded),
        )
        if items
    ]
    for message in failures:
        print(f"verify failed: {message}", file=sys.stderr)
    return 1 if failures else 0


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
    apply.add_argument("--delete-timeout-seconds", type=prune.positive_int, default=600)

    verify = sub.add_parser("verify", help="read-only: pending, blocked and unrecorded counts")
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
