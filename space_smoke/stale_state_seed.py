"""Stale control-plane and node state for the drain v2 stale-state scenarios.

A long-lived worker carries records that outlive what it holds: suspended
rows whose `sandboxes.target_node_id` still names it ("pins") long after its
local copy went, and a row that still names it as the sandbox's active node,
with an active execution, though it holds nothing of the sandbox. Some of
these shapes have no public path, so this module is the one place that
writes them.

Every write starts from a real row a scenario drove: a clone copies that
row whole (`to_jsonb` of it with only the named columns replaced), so the
seeded rows have the shape the product wrote, not one invented here. What
it writes, and nothing else:

- Postgres: a synthetic organization and user that own the clones, so the
  run's own org quota and listings never count them.
- Postgres: clones of one suspended `sandboxes` row with no snapshot at
  all, the pins with no copy anywhere. A clone never stands for a durable
  pin: a wake refuses a capture whose metadata names another sandbox, so no
  clone can carry a remote copy a wake restores from.
- Postgres: for one real durable pin, its marker and placement clock
  cleared.
- Postgres: for one real suspended sandbox its pin already names, the node
  set back as its `active_node_id`, and an active execution put back after
  pod tracking retired its last one, last updated past the restore-ownership
  window and with no activation attempt open.

It reads a worker's sandbox-manager SQLite database, and never writes it.

Every clone carries the run's tag in `metadata`, and its removal deletes by
that tag only, through SQL.
"""
from __future__ import annotations

import json
import re
import time
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

# The `metadata` keys a clone carries: the run's tag and its group.
SEED_TAG_KEY = "space-smoke-stale-seed"
SEED_GROUP_KEY = "space-smoke-stale-group"
# A cloned execution's pod name: no pod is ever created under it.
SEED_POD_PREFIX = "space-smoke-stale-"
# Rows written per statement, so that one statement holds no lock for long.
CLONE_BATCH = 10_000
# How long an active execution counts as a restore that may still be in
# flight after its last update: the control plane's restore-ownership window
# (`RESTORE_EXECUTION_OWNERSHIP_TTL`, 300 s, in crates/l20_domain/rpc/contracts).
RESTORE_EXECUTION_OWNERSHIP_TTL_SECONDS = 300
# How long ago a put-back active execution was last updated: twelve
# ownership windows, well past the window and the drain's own runtime, as an
# execution a dead process left behind.
STALE_EXECUTION_AGE_SECONDS = 12 * RESTORE_EXECUTION_OWNERSHIP_TTL_SECONDS
# sandbox-manager's database on a Kind worker, as the node container sees it.
NODE_DB_PATH = "/space/run/sandbox-manager/sbx-manager.db"
_TAG = re.compile(r"[a-z0-9][a-z0-9-]{0,40}")
_GROUP = re.compile(r"[a-z][a-z_]{0,30}")


def _uuid(value: str) -> str:
    return str(uuid.UUID(value))


def _tag(value: str) -> str:
    if _TAG.fullmatch(value) is None:
        raise ValueError(f"refusing seed tag {value!r}")
    return value


def _group(value: str) -> str:
    if _GROUP.fullmatch(value) is None:
        raise ValueError(f"refusing seed group {value!r}")
    return value


def _count(value: int) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or not 0 < value <= 500_000:
        raise ValueError(f"refusing clone count {value!r}")
    return value


class SeedExecutor(Protocol):
    """What the helper runs its writes through, on the isolated Kind bench only."""

    def psql(self, sql: str, *, action: str, timeout: float | None = None) -> str: ...

    def node_python(self, node_name: str, script: str, *args: str, timeout: float = 60) -> str:
        """Run `python3 -c script args...` in the Kind node container; its stdout."""
        ...


@dataclass(frozen=True)
class SeedOwner:
    """The synthetic organization and user that own a run's clones."""

    org_id: str
    user_id: str


# --- Postgres ------------------------------------------------------------------

_CREATE_OWNER_SQL = """\
WITH org AS (
  INSERT INTO organizations (id, name, slug)
  VALUES ('{org_id}', 'space-smoke stale seed {tag}', 'space-smoke-stale-{tag}')
  RETURNING id
)
INSERT INTO users (id, email, password_hash, display_name, org_id, role)
SELECT '{user_id}', 'stale-seed-{tag}@space-smoke.invalid', '!', 'space-smoke stale seed', id, 'member'
  FROM org;
"""

_REMOVE_OWNER_SQL = """\
DELETE FROM users WHERE id = '{user_id}' AND email = 'stale-seed-{tag}@space-smoke.invalid';
DELETE FROM organizations WHERE id = '{org_id}' AND slug = 'space-smoke-stale-{tag}';
"""

# One batch of suspended clones of `{template}`, each pinned to `{node_id}`
# with a fresh artifact id as its marker and no snapshot: no copy anywhere.
_CLONE_NO_COPY_SQL = """\
WITH tpl AS (SELECT * FROM sandboxes WHERE id = '{template}')
INSERT INTO sandboxes
SELECT (jsonb_populate_record(NULL::sandboxes, to_jsonb(tpl) || jsonb_build_object(
         'id', gen_random_uuid(), 'name', NULL, 'org_id', '{org_id}', 'user_id', '{user_id}',
         'metadata', jsonb_build_object('{tag_key}', '{tag}', '{group_key}', '{group}'),
         'lifecycle', 'suspended', 'placement', 'unplaced',
         'active_node_id', NULL, 'target_node_id', '{node_id}',
         'evacuation_restore_target', NULL, 'command_ready_pending', FALSE,
         'restore_lease_expires_at', NULL, 'restore_lease_token', NULL,
         'restore_attempt_count', 0, 'next_restore_attempt_at', NULL,
         'next_auto_event_at', NULL,
         'current_local_artifact_id', to_jsonb(gen_random_uuid()),
         'current_local_artifact_kind', '"full"'::jsonb,
         'current_local_artifact_origin', '"suspend"'::jsonb
       ))).*
  FROM tpl, generate_series(1, {count});
"""

# The ids of one group's clones, at most `{limit}` of them.
_GROUP_IDS_SQL = """\
SELECT id FROM sandboxes
 WHERE metadata->>'{tag_key}' = '{tag}' AND metadata->>'{group_key}' = '{group}'
 ORDER BY id LIMIT {limit};
"""

# The group each of some sandbox ids was seeded in, if any.
_GROUPS_OF_SQL = """\
SELECT id, COALESCE(metadata->>'{group_key}', '') FROM sandboxes
 WHERE id IN ({ids}) AND metadata->>'{tag_key}' = '{tag}';
"""

# Remove one batch of a run's clones (one group, or all), in one
# transaction. Prints how many sandbox rows went, on a line of its own.
_REMOVE_CLONES_SQL = """\
BEGIN;
CREATE TEMP TABLE stale_seed_victims ON COMMIT DROP AS
  SELECT id FROM sandboxes
   WHERE metadata->>'{tag_key}' = '{tag}' {group_filter}
   LIMIT {batch};
DELETE FROM sandboxes WHERE id IN (SELECT id FROM stale_seed_victims);
SELECT 'removed=' || count(*) FROM stale_seed_victims;
COMMIT;
"""

# Each group's clones, and how many of them still have the seeded shape.
_SUSPENDED_SHAPE_SQL = """\
SELECT metadata->>'{group_key}',
       count(*),
       count(*) FILTER (
         WHERE lifecycle = 'suspended' AND target_node_id = '{node_id}' AND active_node_id IS NULL
       ),
       count(*) FILTER (
         WHERE EXISTS (
           SELECT 1 FROM snapshots sn JOIN snapshot_storage_locations l ON l.snapshot_id = sn.id
            WHERE sn.sandbox_id = s.id AND sn.type = 'full' AND sn.state = 'ready'
              AND l.orphaned_at IS NULL
         )
       )
  FROM sandboxes s
 WHERE metadata->>'{tag_key}' = '{tag}'
 GROUP BY 1 ORDER BY 1;
"""

# Put an active execution back on a real sandbox whose last execution pod
# tracking retired: a clone of that execution, active, under the next
# generation and a pod name no pod has, last updated `{stale_age}` seconds
# ago and with no activation attempt. No trigger rewrites `updated_at` on
# this table, and the insert sets it, so its column default doesn't apply.
_REACTIVATE_EXECUTION_SQL = """\
INSERT INTO sandbox_k8s_executions
SELECT (jsonb_populate_record(NULL::sandbox_k8s_executions, to_jsonb(e) || jsonb_build_object(
         'id', gen_random_uuid(), 'generation', e.generation + 1,
         'pod_name', '{pod_prefix}' || e.sandbox_id || '-' || (e.generation + 1),
         'pod_uid', NULL, 'pod_ip', NULL, 'active', TRUE, 'state', '{state}',
         'terminated_at', NULL, 'activation_attempt_id', NULL,
         'activation_attempt_expires_at', NULL, 'activation_attempt_target_state', NULL,
         'updated_at', to_jsonb(NOW() - make_interval(secs => {stale_age}))
       ))).*
  FROM (SELECT * FROM sandbox_k8s_executions WHERE sandbox_id = '{sandbox_id}'
         ORDER BY generation DESC LIMIT 1) e
 WHERE NOT EXISTS (
   SELECT 1 FROM sandbox_k8s_executions a WHERE a.sandbox_id = '{sandbox_id}' AND a.active
 )
RETURNING id;
"""

# Clear a real durable pin's marker and placement clock: the markerless
# shape, its own ready remote copy kept.
_CLEAR_MARKER_SQL = """\
UPDATE sandboxes
   SET current_local_artifact_id = NULL, current_local_artifact_kind = NULL,
       current_local_artifact_origin = NULL, placement_changed_at = NULL
 WHERE id = '{sandbox_id}' AND lifecycle = 'suspended'
RETURNING id;
"""

# Name the node `{node}` as a real suspended sandbox's active node again,
# only where its pin already names it.
_SET_ACTIVE_NODE_SQL = """\
UPDATE sandboxes SET active_node_id = '{node}'
 WHERE id = '{sandbox_id}' AND lifecycle = 'suspended' AND target_node_id = '{node}'
RETURNING id;
"""

# One sandbox's Kubernetes executions, oldest first, with how long ago each
# was last updated and whether an activation attempt of it is still open.
_EXECUTIONS_SQL = """\
SELECT row_to_json(e)::text FROM (
  SELECT id::text, generation, state, active, k8s_node_name, pod_name,
         terminated_at::text AS terminated_at,
         EXTRACT(EPOCH FROM NOW() - updated_at)::float8 AS updated_age_seconds,
         COALESCE(activation_attempt_expires_at > NOW(), FALSE) AS activation_attempt_open
    FROM sandbox_k8s_executions WHERE sandbox_id = '{sandbox_id}' ORDER BY generation
) e;
"""

# The public operations on one sandbox that haven't finished.
_OPEN_OPERATIONS_SQL = """\
SELECT row_to_json(o)::text FROM (
  SELECT operation_id::text, kind, state FROM public_operations
   WHERE target_id = 'sbx_{sandbox_id}' AND state NOT IN ('succeeded', 'failed', 'canceled', 'expired')
) o;
"""

# The control-plane row's placement as `control_row` reads it.
_CONTROL_ROW_SQL = """\
SELECT lifecycle, COALESCE(active_node_id::text, ''), COALESCE(target_node_id::text, ''),
       COALESCE(current_local_artifact_id::text, ''), COALESCE(placement_changed_at::text, ''),
       placement, COALESCE(restore_lease_token::text, ''), COALESCE(restore_lease_expires_at::text, ''),
       COALESCE(evacuation_restore_target, '')
  FROM sandboxes WHERE id = '{sandbox_id}';
"""

# Each full snapshot of the sandbox as a restore would pick its source: its
# row id, artifact, state, source node and live storage URIs.
_SNAPSHOT_SOURCES_SQL = """\
SELECT sn.id::text, COALESCE(sn.local_artifact_id::text, ''), sn.state, COALESCE(sn.source_node_id::text, ''),
       COALESCE((SELECT string_agg(l.storage_connection_string, ' ') FROM snapshot_storage_locations l
                  WHERE l.snapshot_id = sn.id AND l.orphaned_at IS NULL), '')
  FROM snapshots sn WHERE sn.sandbox_id = '{sandbox_id}' AND sn.type = 'full'
 ORDER BY sn."timestamp";
"""

# A `catalog_state` read: the sandbox's pin, and each snapshot by artifact.
_CATALOG_STATE_SQL = """\
SELECT 'pin', COALESCE(current_local_artifact_id::text, ''), COALESCE(target_node_id::text, ''),
       COALESCE(active_node_id::text, '')
  FROM sandboxes WHERE id = '{sandbox_id}'
UNION ALL
SELECT 'snapshot', COALESCE(sn.local_artifact_id::text, ''), sn.state,
       (SELECT count(*) FROM snapshot_storage_locations l
         WHERE l.snapshot_id = sn.id AND l.orphaned_at IS NULL)::text
  FROM snapshots sn WHERE sn.sandbox_id = '{sandbox_id}' AND sn.type = 'full';
"""


# --- the node's SQLite database -------------------------------------------------

# Read or write the node's sandbox-manager database once, as a short
# transaction with a busy timeout: sandbox-manager keeps it open in WAL mode.
_NODE_SQLITE_SCRIPT = """\
import json, sqlite3, sys
db_path, mode, sql = sys.argv[1], sys.argv[2], sys.argv[3]
params = json.loads(sys.argv[4])
uri = f'file:{db_path}?mode=' + ('ro' if mode == 'read' else 'rw')
conn = sqlite3.connect(uri, uri=True, timeout=10.0, isolation_level=None)
try:
    conn.execute('PRAGMA busy_timeout = 10000')
    conn.execute('BEGIN IMMEDIATE' if mode == 'write' else 'BEGIN DEFERRED')
    cursor = conn.execute(sql, params)
    rows = cursor.fetchall()
    changed = conn.total_changes
    conn.execute('COMMIT')
finally:
    conn.close()
print(json.dumps({'rows': rows, 'changed': changed}))
"""

_NODE_PIN_SQL = (
    "SELECT state, current_local_artifact_id, current_local_artifact_kind,"
    " current_local_artifact_origin FROM sandboxes WHERE id = ?"
)
_NODE_UPLOAD_JOBS_SQL = (
    "SELECT status, attempts, max_attempts, error_kind, next_attempt_at FROM jobs"
    " WHERE kind = 'snapshot_upload' AND subject_id = ? ORDER BY created_at"
)
_NODE_ROW_SQL = (
    "SELECT state, failure_reason, restore_phase, restore_origin, current_local_artifact_id"
    " FROM sandboxes WHERE id = ?"
)


@dataclass(frozen=True)
class NodePin:
    """A worker's sandbox row's lifecycle and pin."""

    state: str | None
    artifact_id: str | None
    kind: str | None
    origin: str | None


class StaleStateSeed:
    """The one writer of the stale-state scenarios' seeded rows (see the module doc)."""

    def __init__(self, executor: SeedExecutor, *, clock: Callable[[], float] = time.monotonic) -> None:
        self._executor = executor
        self._clock = clock

    def _psql(self, sql: str, action: str, *, timeout: float | None = 300) -> str:
        return self._executor.psql(sql, action=action, timeout=timeout)

    # --- clones -----------------------------------------------------------------

    def create_owner(self, tag: str) -> SeedOwner:
        owner = SeedOwner(org_id=str(uuid.uuid4()), user_id=str(uuid.uuid4()))
        self._psql(
            _CREATE_OWNER_SQL.format(org_id=owner.org_id, user_id=owner.user_id, tag=_tag(tag)),
            "create the stale seed's synthetic owner",
        )
        return owner

    def remove_owner(self, tag: str, owner: SeedOwner) -> None:
        self._psql(
            _REMOVE_OWNER_SQL.format(
                org_id=_uuid(owner.org_id), user_id=_uuid(owner.user_id), tag=_tag(tag)
            ),
            "remove the stale seed's synthetic owner",
        )

    def clone_no_copy(
        self, template_id: str, node_id: str, owner: SeedOwner, *, tag: str, group: str, count: int
    ) -> float:
        """`count` suspended clones of `template_id` pinned to `node_id`, with
        no snapshot; the seconds the inserts took."""

        started = self._clock()
        remaining = _count(count)
        while remaining:
            batch = min(remaining, CLONE_BATCH)
            self._psql(
                _CLONE_NO_COPY_SQL.format(
                    template=_uuid(template_id),
                    node_id=_uuid(node_id),
                    org_id=_uuid(owner.org_id),
                    user_id=_uuid(owner.user_id),
                    tag_key=SEED_TAG_KEY,
                    group_key=SEED_GROUP_KEY,
                    tag=_tag(tag),
                    group=_group(group),
                    count=batch,
                ),
                f"clone {batch} suspended rows with no copy ({group})",
            )
            remaining -= batch
        return self._clock() - started

    def group_ids(self, tag: str, group: str, *, limit: int) -> list[str]:
        """The ids of one group's clones, at most `limit`, by id."""

        out = self._psql(
            _GROUP_IDS_SQL.format(
                tag_key=SEED_TAG_KEY, group_key=SEED_GROUP_KEY, tag=_tag(tag), group=_group(group),
                limit=int(limit),
            ),
            f"read the {group} clones' ids",
        )
        return [line.strip() for line in out.splitlines() if line.strip()]

    def groups_of(self, tag: str, ids: Sequence[str]) -> dict[str, str]:
        """The seeded group of each id that is one of the run's clones."""

        if not ids:
            return {}
        listed = ", ".join(f"'{_uuid(value)}'" for value in ids)
        out = self._psql(
            _GROUPS_OF_SQL.format(ids=listed, tag_key=SEED_TAG_KEY, group_key=SEED_GROUP_KEY, tag=_tag(tag)),
            "read the clones' groups",
        )
        groups: dict[str, str] = {}
        for line in out.splitlines():
            if "|" in line:
                sandbox_id, group = line.split("|", 1)
                groups[sandbox_id.strip()] = group.strip()
        return groups

    def remove_clones(self, tag: str, group: str | None = None) -> int:
        """Delete a run's clones (one group, or all); how many rows went."""

        group_filter = (
            "" if group is None else f"AND metadata->>'{SEED_GROUP_KEY}' = '{_group(group)}'"
        )
        removed = 0
        while True:
            out = self._psql(
                _REMOVE_CLONES_SQL.format(
                    tag_key=SEED_TAG_KEY, tag=_tag(tag), group_filter=group_filter,
                    batch=CLONE_BATCH,
                ),
                "remove a batch of the stale seed's clones",
            )
            counts = [line.removeprefix("removed=") for line in out.splitlines() if line.startswith("removed=")]
            if len(counts) != 1:
                raise RuntimeError(f"the clones' removal printed no count: {out!r}")
            gone = int(counts[0])
            removed += gone
            if gone == 0:
                return removed

    def suspended_shape(self, tag: str, node_id: str) -> dict[str, dict[str, int]]:
        """Per group: its clones, how many are still suspended and pinned to
        the node and placed nowhere, and how many have a ready full snapshot
        with a live storage location."""

        out = self._psql(
            _SUSPENDED_SHAPE_SQL.format(
                tag_key=SEED_TAG_KEY, group_key=SEED_GROUP_KEY, tag=_tag(tag), node_id=_uuid(node_id)
            ),
            "read the suspended clones' shape",
        )
        shape: dict[str, dict[str, int]] = {}
        for line in out.splitlines():
            if line.strip():
                group, total, pinned, durable = line.split("|")
                shape[group] = {"total": int(total), "pinned": int(pinned), "durable": int(durable)}
        return shape

    def reactivate_execution(self, sandbox_id: str, *, state: str = "running") -> str | None:
        """Put an active execution back on a real sandbox whose last one pod
        tracking retired, last updated `STALE_EXECUTION_AGE_SECONDS` ago with
        no activation attempt; the id of the one it wrote, if it wrote one."""

        if state not in ("running", "created"):
            raise ValueError(f"refusing execution state {state!r}")
        out = self._psql(
            _REACTIVATE_EXECUTION_SQL.format(
                sandbox_id=_uuid(sandbox_id), pod_prefix=SEED_POD_PREFIX, state=state,
                stale_age=int(STALE_EXECUTION_AGE_SECONDS),
            ),
            "re-activate a real sandbox's execution",
        )
        ids = _returned_ids(out)
        return ids[0] if ids else None

    def clear_marker(self, sandbox_id: str) -> bool:
        """Clear a real suspended sandbox's marker and placement clock;
        whether it did."""

        out = self._psql(_CLEAR_MARKER_SQL.format(sandbox_id=_uuid(sandbox_id)), "clear a sandbox's marker")
        return bool(_returned_ids(out))

    def set_active_node(self, sandbox_id: str, node_id: str) -> bool:
        """Name `node_id` as a real suspended sandbox's active node again,
        where its pin already names it; whether it did."""

        out = self._psql(
            _SET_ACTIVE_NODE_SQL.format(sandbox_id=_uuid(sandbox_id), node=_uuid(node_id)),
            "set a sandbox's active node",
        )
        return bool(_returned_ids(out))

    # --- one sandbox's catalog --------------------------------------------------

    def control_row(self, sandbox_id: str) -> dict[str, str | None]:
        """The control-plane row's lifecycle, `active_node_id`,
        `target_node_id`, marker (`current_local_artifact_id`),
        `placement_changed_at`, placement, restore lease and evacuation
        restore target."""

        fields = _last_row(
            self._psql(_CONTROL_ROW_SQL.format(sandbox_id=_uuid(sandbox_id)), "read a sandbox's row")
        )
        if len(fields) != 9:
            raise RuntimeError(f"sandbox {sandbox_id} has no row")
        keys = (
            "lifecycle", "active_node_id", "target_node_id", "marker", "placement_changed_at", "placement",
            "restore_lease_token", "restore_lease_expires_at", "evacuation_restore_target",
        )
        return {key: value or None for key, value in zip(keys, fields)}

    def executions(self, sandbox_id: str) -> list[dict[str, Any]]:
        """The sandbox's Kubernetes executions, oldest first: id, generation,
        state, whether active, node, pod name, when it ended, how many
        seconds ago it was last updated, and whether an activation attempt
        of it is open."""

        out = self._psql(_EXECUTIONS_SQL.format(sandbox_id=_uuid(sandbox_id)), "read a sandbox's executions")
        return [json.loads(line) for line in out.splitlines() if line.strip().startswith("{")]

    def open_operations(self, sandbox_id: str) -> list[dict[str, Any]]:
        """The public operations on the sandbox that haven't finished."""

        out = self._psql(_OPEN_OPERATIONS_SQL.format(sandbox_id=_uuid(sandbox_id)), "read a sandbox's open operations")
        return [json.loads(line) for line in out.splitlines() if line.strip().startswith("{")]

    def snapshot_sources(self, sandbox_id: str) -> list[dict[str, Any]]:
        """Each full snapshot's row id, artifact, state, source node and live
        URIs, oldest first."""

        out = self._psql(
            _SNAPSHOT_SOURCES_SQL.format(sandbox_id=_uuid(sandbox_id)), "read a sandbox's snapshot sources"
        )
        sources = []
        for line in out.splitlines():
            if "|" in line:
                snapshot_id, artifact, state, source, uris = line.split("|", 4)
                sources.append(
                    {"id": snapshot_id, "artifact": artifact or None, "state": state,
                     "source_node_id": source or None, "live_uris": uris.split() if uris else []}
                )
        return sources

    def catalog_state(self, sandbox_id: str) -> dict[str, Any]:
        """The sandbox's pin (`artifact`, `target`, `active`) and each full
        snapshot's artifact, state and live storage location count."""

        out = self._psql(
            _CATALOG_STATE_SQL.format(sandbox_id=_uuid(sandbox_id)), "read a sandbox's catalog"
        )
        state: dict[str, Any] = {"pin": None, "snapshots": []}
        for line in out.splitlines():
            if not line.strip():
                continue
            kind, a, b, c = line.split("|", 3)
            if kind == "pin":
                state["pin"] = {"artifact": a or None, "target": b or None, "active": c or None}
            else:
                state["snapshots"].append({"artifact": a or None, "state": b, "live_locations": int(c)})
        return state

    # --- the node's own rows ----------------------------------------------------

    def _node_sql(self, node_name: str, mode: str, sql: str, params: Sequence[Any]) -> dict[str, Any]:
        out = self._executor.node_python(
            node_name, _NODE_SQLITE_SCRIPT, NODE_DB_PATH, mode, sql, json.dumps(list(params))
        )
        return json.loads(out.strip().splitlines()[-1])

    def node_pin(self, node_name: str, sandbox_id: str) -> NodePin | None:
        rows = self._node_sql(node_name, "read", _NODE_PIN_SQL, [_uuid(sandbox_id)])["rows"]
        return NodePin(*rows[0]) if rows else None

    def node_upload_jobs(self, node_name: str, sandbox_id: str) -> list[dict[str, Any]]:
        """The node's `snapshot_upload` jobs of the sandbox: status, attempts,
        their bound, the last error's kind and the next attempt's time."""

        rows = self._node_sql(node_name, "read", _NODE_UPLOAD_JOBS_SQL, [_uuid(sandbox_id)])["rows"]
        keys = ("status", "attempts", "max_attempts", "error_kind", "next_attempt_at")
        return [dict(zip(keys, row)) for row in rows]

    def node_row(self, node_name: str, sandbox_id: str) -> dict[str, Any] | None:
        """The node's sandbox row: its state, failure reason, restore phase
        and origin, and pin; None without one."""

        rows = self._node_sql(node_name, "read", _NODE_ROW_SQL, [_uuid(sandbox_id)])["rows"]
        if not rows:
            return None
        state, failure, phase, origin, pin = rows[0]
        return {"state": state, "failure_reason": failure, "restore_phase": phase,
                "restore_origin": origin, "pin": pin}

    def node_path_exists(self, node_name: str, path: str) -> bool:
        out = self._executor.node_python(
            node_name, "import os, sys; print(os.path.exists(sys.argv[1]))", path
        )
        return out.strip().endswith("True")


def _returned_ids(out: str) -> list[str]:
    """The ids a statement's `RETURNING id` printed; psql prints its command
    tag (`UPDATE 0`) after them, rows or none."""

    ids = []
    for line in out.splitlines():
        try:
            ids.append(_uuid(line.strip()))
        except ValueError:
            continue
    return ids


def _last_row(out: str) -> list[str]:
    lines = [line for line in out.splitlines() if line.strip()]
    return [field.strip() for field in lines[-1].split("|")] if lines else []
