"""Stale control-plane and node state for the drain v2 stale-state scenarios.

A long-lived worker carries records that outlive what it holds: suspended
rows whose `sandboxes.target_node_id` still names it ("pins") long after
its local copy went, rows the control plane still places on it with an
active execution naming its Kubernetes name though no pod exists, and node
rows whose bookkeeping disagrees with the bytes. A Kind run cannot make
tens of thousands of these through the product, and some of the shapes have
no public path at all, so this module is the one place that writes them.

Every write starts from a real row a scenario drove: a clone copies that
row whole (`to_jsonb` of it with only the named columns replaced), so the
seeded rows have the shape the product wrote, not one invented here. What
it writes, and nothing else:

- Postgres: a synthetic organization and user that own the clones, so the
  run's own org quota and listings never count them.
- Postgres: clones of one `sandboxes` row, each with a clone of its ready
  full `snapshots` row and a `snapshot_storage_locations` row whose URI
  names nothing (no object is ever read or deleted through it), or with a
  clone of its active `sandbox_k8s_executions` row under a pod name no pod
  has; and an active execution put back on a real sandbox whose last one
  pod tracking retired.
- Postgres: for one named sandbox, its snapshot rows, its storage location's
  `orphaned_at`, and its pin and placement columns, saved first and put
  back after.
- A worker's sandbox-manager SQLite database: one `sandboxes` row deleted,
  its bytes, artifact rows and jobs kept.
- A worker's sandbox-manager SQLite database: one `local_artifacts` row
  deleted or its backup-completed stamp cleared, or one `sandboxes` row's
  three pin columns cleared, each saved first.

Every clone carries the run's tag in `metadata`, and its removal deletes by
that tag only, through SQL, so no sandbox delete path or snapshot sweeper
ever acts on the synthetic storage URIs.
"""
from __future__ import annotations

import json
import re
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

# The `metadata` keys a clone carries: the run's tag and its group.
SEED_TAG_KEY = "space-smoke-stale-seed"
SEED_GROUP_KEY = "space-smoke-stale-group"
# A clone's synthetic storage URI: under a scheme and bucket no store serves.
SEED_STORAGE_PREFIX = "s3://space-smoke-stale-seed.invalid"
# A cloned execution's pod name: no pod is ever created under it.
SEED_POD_PREFIX = "space-smoke-stale-"
# The tables whose tuple counters measure a drain's reads.
MEASURED_TABLES: tuple[str, ...] = ("sandboxes", "snapshots", "snapshot_storage_locations")
# Rows written per statement: big enough that 200,000 clones take a few dozen
# statements, small enough that one statement holds no lock for long.
CLONE_BATCH = 10_000
# How long a backend may sit on stats it hasn't flushed: Postgres flushes
# pending stats at least every 10 s once idle (`PGSTAT_IDLE_INTERVAL`).
STATS_FLUSH_SECONDS = 11
# sandbox-manager's database on a Kind worker, as the node container sees it.
NODE_DB_PATH = "/space/run/sandbox-manager/sbx-manager.db"
# Where a worker keeps its sandboxes' caches; an artifact directory the
# helper removes must be under it.
NODE_CACHE_ROOT = "/space/cache/"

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

# One batch of suspended clones of `{template}`, each pinned to `{node_id}`.
# `{marker}`: keep the template's marker shape (a fresh artifact id) or clear
# it with its placement clock. `{durable}`: give each a clone of the
# template's newest ready full snapshot, under the clone's artifact id, with
# a live storage location.
_CLONE_SUSPENDED_SQL = """\
WITH tpl AS (SELECT * FROM sandboxes WHERE id = '{template}'),
snap AS (
  SELECT * FROM snapshots
   WHERE sandbox_id = '{template}' AND type = 'full' AND state = 'ready'
   ORDER BY "timestamp" DESC LIMIT 1
),
g AS MATERIALIZED (
  SELECT gen_random_uuid() AS sid, gen_random_uuid() AS art,
         gen_random_uuid() AS snap_id, gen_random_uuid() AS loc_id
    FROM generate_series(1, {count})
),
rows AS (
  INSERT INTO sandboxes
  SELECT (jsonb_populate_record(NULL::sandboxes, to_jsonb(tpl) || jsonb_build_object(
           'id', g.sid, 'name', NULL, 'org_id', '{org_id}', 'user_id', '{user_id}',
           'metadata', jsonb_build_object('{tag_key}', '{tag}', '{group_key}', '{group}'),
           'lifecycle', 'suspended', 'placement', 'unplaced',
           'active_node_id', NULL, 'target_node_id', '{node_id}',
           'evacuation_restore_target', NULL, 'command_ready_pending', FALSE,
           'restore_lease_expires_at', NULL, 'restore_lease_token', NULL,
           'restore_attempt_count', 0, 'next_restore_attempt_at', NULL,
           'next_auto_event_at', NULL,
           'current_local_artifact_id', CASE WHEN {marker} THEN to_jsonb(g.art) ELSE 'null'::jsonb END,
           'current_local_artifact_kind', CASE WHEN {marker} THEN '"full"'::jsonb ELSE 'null'::jsonb END,
           'current_local_artifact_origin', CASE WHEN {marker} THEN '"suspend"'::jsonb ELSE 'null'::jsonb END,
           'placement_changed_at', CASE WHEN {marker} THEN to_jsonb(tpl.placement_changed_at) ELSE 'null'::jsonb END
         ))).*
    FROM tpl, g
  RETURNING id
),
snaps AS (
  INSERT INTO snapshots
  SELECT (jsonb_populate_record(NULL::snapshots, to_jsonb(snap) || jsonb_build_object(
           'id', g.snap_id, 'sandbox_id', g.sid, 'org_id', '{org_id}',
           'local_artifact_id', g.art, 'source_node_id', '{node_id}'
         ))).*
    FROM snap, g
   WHERE {durable}
  RETURNING id
)
INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string, org_id)
SELECT g.loc_id, g.snap_id, '{storage_prefix}/{tag}/' || g.snap_id, '{org_id}'
  FROM g
 WHERE {durable} AND EXISTS (SELECT 1 FROM snap);
"""

# One batch of started clones of `{template}`, placed on `{node_id}`, each
# with a clone of the template's active execution naming `{k8s_node_name}`
# under a pod name no pod has.
_CLONE_STARTED_SQL = """\
WITH tpl AS (SELECT * FROM sandboxes WHERE id = '{template}'),
ex AS (SELECT * FROM sandbox_k8s_executions WHERE sandbox_id = '{template}' AND active),
g AS MATERIALIZED (
  SELECT gen_random_uuid() AS sid, gen_random_uuid() AS ex_id FROM generate_series(1, {count})
),
rows AS (
  INSERT INTO sandboxes
  SELECT (jsonb_populate_record(NULL::sandboxes, to_jsonb(tpl) || jsonb_build_object(
           'id', g.sid, 'name', NULL, 'org_id', '{org_id}', 'user_id', '{user_id}',
           'metadata', jsonb_build_object('{tag_key}', '{tag}', '{group_key}', '{group}'),
           'lifecycle', 'started', 'active_node_id', '{node_id}',
           'restore_lease_expires_at', NULL, 'restore_lease_token', NULL,
           'next_auto_event_at', NULL
         ))).*
    FROM tpl, g
  RETURNING id
)
INSERT INTO sandbox_k8s_executions
SELECT (jsonb_populate_record(NULL::sandbox_k8s_executions, to_jsonb(ex) || jsonb_build_object(
         'id', g.ex_id, 'sandbox_id', g.sid, 'pod_name', '{pod_prefix}' || g.sid,
         'pod_uid', NULL, 'pod_ip', NULL, 'k8s_node_name', '{k8s_node_name}', 'active', TRUE,
         'activation_attempt_id', NULL, 'activation_attempt_expires_at', NULL,
         'activation_attempt_target_state', NULL, 'route_activation_id', NULL
       ))).*
  FROM ex, g;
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
# transaction: storage locations first, since they restrict their
# snapshots' delete; snapshots and executions go with their sandbox row.
# Prints how many sandbox rows went, on a line of its own.
_REMOVE_CLONES_SQL = """\
BEGIN;
CREATE TEMP TABLE stale_seed_victims ON COMMIT DROP AS
  SELECT id FROM sandboxes
   WHERE metadata->>'{tag_key}' = '{tag}' {group_filter}
   LIMIT {batch};
DELETE FROM snapshot_storage_locations l
 USING snapshots s
 WHERE l.snapshot_id = s.id AND s.sandbox_id IN (SELECT id FROM stale_seed_victims)
   AND l.storage_connection_string LIKE '{storage_prefix}/{tag}/%';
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

_STARTED_SHAPE_SQL = """\
SELECT metadata->>'{group_key}',
       count(*),
       count(*) FILTER (
         WHERE lifecycle = 'started' AND active_node_id = '{node_id}'
           AND EXISTS (
             SELECT 1 FROM sandbox_k8s_executions e
              WHERE e.sandbox_id = s.id AND e.active AND e.k8s_node_name = '{k8s_node_name}'
           )
       )
  FROM sandboxes s
 WHERE metadata->>'{tag_key}' = '{tag}'
 GROUP BY 1 ORDER BY 1;
"""

# A real sandbox's placement and its active execution, as the state 2
# precondition reads them.
_PLACED_ROW_SQL = """\
SELECT s.lifecycle, COALESCE(s.active_node_id::text, ''),
       COALESCE((SELECT e.k8s_node_name FROM sandbox_k8s_executions e
                  WHERE e.sandbox_id = s.id AND e.active LIMIT 1), '')
  FROM sandboxes s WHERE s.id = '{sandbox_id}';
"""

# Put an active execution back on a real sandbox whose last execution pod
# tracking retired: a clone of that execution, active, under the next
# generation and a pod name no pod has.
_REACTIVATE_EXECUTION_SQL = """\
INSERT INTO sandbox_k8s_executions
SELECT (jsonb_populate_record(NULL::sandbox_k8s_executions, to_jsonb(e) || jsonb_build_object(
         'id', gen_random_uuid(), 'generation', e.generation + 1,
         'pod_name', '{pod_prefix}' || e.sandbox_id || '-' || (e.generation + 1),
         'pod_uid', NULL, 'pod_ip', NULL, 'active', TRUE, 'state', '{state}',
         'terminated_at', NULL, 'activation_attempt_id', NULL,
         'activation_attempt_expires_at', NULL, 'activation_attempt_target_state', NULL
       ))).*
  FROM (SELECT * FROM sandbox_k8s_executions WHERE sandbox_id = '{sandbox_id}'
         ORDER BY generation DESC LIMIT 1) e
 WHERE NOT EXISTS (
   SELECT 1 FROM sandbox_k8s_executions a WHERE a.sandbox_id = '{sandbox_id}' AND a.active
 )
RETURNING id;
"""

_TUPLE_COUNTERS_SQL = """\
SELECT pg_stat_force_next_flush();
SELECT relname, COALESCE(seq_tup_read, 0) + COALESCE(idx_tup_fetch, 0)
  FROM pg_stat_user_tables WHERE relname IN ({tables});
"""

# One sandbox's catalog rows, whole, so a break can be put back exactly.
_SAVE_CATALOG_SQL = """\
SELECT jsonb_build_object(
  'sandbox', (SELECT to_jsonb(s) FROM sandboxes s WHERE s.id = '{sandbox_id}'),
  'snapshots', COALESCE((SELECT jsonb_agg(to_jsonb(sn)) FROM snapshots sn
                          WHERE sn.sandbox_id = '{sandbox_id}'), '[]'::jsonb),
  'locations', COALESCE((SELECT jsonb_agg(to_jsonb(l)) FROM snapshot_storage_locations l
                          JOIN snapshots sn ON sn.id = l.snapshot_id
                         WHERE sn.sandbox_id = '{sandbox_id}'), '[]'::jsonb)
)::text;
"""

# Put back what `_SAVE_CATALOG_SQL` saved: every snapshot and location row
# of the sandbox as saved, and its pin and placement columns.
_RESTORE_CATALOG_SQL = """\
BEGIN;
DELETE FROM snapshot_storage_locations l USING snapshots sn
 WHERE l.snapshot_id = sn.id AND sn.sandbox_id = '{sandbox_id}';
DELETE FROM snapshots WHERE sandbox_id = '{sandbox_id}';
INSERT INTO snapshots SELECT * FROM jsonb_populate_recordset(NULL::snapshots, $seed${snapshots}$seed$::jsonb);
INSERT INTO snapshot_storage_locations
SELECT * FROM jsonb_populate_recordset(NULL::snapshot_storage_locations, $seed${locations}$seed$::jsonb);
UPDATE sandboxes s SET
  current_local_artifact_id = r.current_local_artifact_id,
  current_local_artifact_kind = r.current_local_artifact_kind,
  current_local_artifact_origin = r.current_local_artifact_origin,
  active_node_id = r.active_node_id, target_node_id = r.target_node_id,
  placement = r.placement, placement_changed_at = r.placement_changed_at
  FROM jsonb_populate_record(NULL::sandboxes, $seed${sandbox}$seed$::jsonb) r
 WHERE s.id = '{sandbox_id}';
COMMIT;
"""

# The catalog breaks a state 3 round applies to the snapshot of artifact
# `{artifact}`, one at a time.
CATALOG_BREAKS: dict[str, str] = {
    # (a) The catalog holds no row of the artifact.
    "no_row": """\
DELETE FROM snapshot_storage_locations l USING snapshots sn
 WHERE l.snapshot_id = sn.id AND sn.sandbox_id = '{sandbox_id}' AND sn.local_artifact_id = '{artifact}';
DELETE FROM snapshots WHERE sandbox_id = '{sandbox_id}' AND local_artifact_id = '{artifact}';
""",
    # (b) Its row is `failed`.
    "failed_row": """\
UPDATE snapshots SET state = 'failed'
 WHERE sandbox_id = '{sandbox_id}' AND local_artifact_id = '{artifact}';
""",
    # (c1) The ready row is of another artifact; the sandbox row still pins
    # the node's.
    "other_artifact": """\
UPDATE snapshots SET local_artifact_id = '{other}'
 WHERE sandbox_id = '{sandbox_id}' AND local_artifact_id = '{artifact}';
""",
    # (c2) The ready row is of another artifact, and the sandbox row pins
    # that one: the control plane knows an older capture than the node's.
    "other_artifact_pinned": """\
UPDATE snapshots SET local_artifact_id = '{other}'
 WHERE sandbox_id = '{sandbox_id}' AND local_artifact_id = '{artifact}';
UPDATE sandboxes SET current_local_artifact_id = '{other}' WHERE id = '{sandbox_id}';
""",
    # (d) The ready row is intact; its storage location is orphaned.
    "orphaned_location": """\
UPDATE snapshot_storage_locations l SET orphaned_at = now() FROM snapshots sn
 WHERE l.snapshot_id = sn.id AND sn.sandbox_id = '{sandbox_id}' AND sn.local_artifact_id = '{artifact}';
""",
}

# The control-plane row of a sandbox that moved while its marker lags:
# placed on `{node_id}`, its marker back on `{artifact}`, its lifecycle kept.
_LAGGING_MARKER_SQL = """\
UPDATE sandboxes
   SET active_node_id = '{node_id}', target_node_id = '{node_id}',
       current_local_artifact_id = '{artifact}', current_local_artifact_kind = 'full',
       current_local_artifact_origin = 'suspend'
 WHERE id = '{sandbox_id}';
"""

# The control-plane row's placement as `control_row` reads it.
_CONTROL_ROW_SQL = """\
SELECT lifecycle, COALESCE(active_node_id::text, ''), COALESCE(target_node_id::text, ''),
       COALESCE(current_local_artifact_id::text, ''), COALESCE(placement_changed_at::text, ''),
       placement, COALESCE(restore_lease_token::text, ''), COALESCE(restore_lease_expires_at::text, ''),
       COALESCE(evacuation_restore_target, '')
  FROM sandboxes WHERE id = '{sandbox_id}';
"""

# A suspended sandbox's row placed on `{node}` (`NULL`: on no node), its
# marker and lifecycle kept.
_PLACE_SUSPENDED_SQL = """\
UPDATE sandboxes SET active_node_id = NULL, target_node_id = {node}
 WHERE id = '{sandbox_id}' AND lifecycle = 'suspended';
"""

# Each full snapshot of the sandbox as a restore would pick its source: its
# artifact, state, source node and live storage URIs.
_SNAPSHOT_SOURCES_SQL = """\
SELECT COALESCE(sn.local_artifact_id::text, ''), sn.state, COALESCE(sn.source_node_id::text, ''),
       COALESCE((SELECT string_agg(l.storage_connection_string, ' ') FROM snapshot_storage_locations l
                  WHERE l.snapshot_id = sn.id AND l.orphaned_at IS NULL), '')
  FROM snapshots sn WHERE sn.sandbox_id = '{sandbox_id}' AND sn.type = 'full'
 ORDER BY sn."timestamp";
"""

# The restore fields of one sandbox, and whether the check that refuses to
# release a node `{node}` would refuse it at this read: the row `restoring`,
# a restore lease held or unexpired, or its pin or active node the node.
_RESTORE_FIELDS_SQL = """\
SELECT row_to_json(r)::text FROM (
  SELECT s.lifecycle, s.restore_lease_token::text AS restore_lease_token,
         s.restore_lease_expires_at::text AS restore_lease_expires_at,
         s.evacuation_restore_target, s.target_node_id::text AS target_node_id,
         s.active_node_id::text AS active_node_id,
         e.restore_dispatch_fence_token::text AS restore_dispatch_fence_token,
         e.restore_dispatch_fence_expires_at::text AS restore_dispatch_fence_expires_at,
         now()::text AS db_now,
         (s.lifecycle = 'restoring'
          OR s.restore_lease_token IS NOT NULL
          OR s.restore_lease_expires_at > now()
          OR s.target_node_id = {node}
          OR s.active_node_id = {node}) AS check_refuses
    FROM sandboxes s
    LEFT JOIN sandbox_k8s_executions e ON e.sandbox_id = s.id AND e.active
   WHERE s.id = '{sandbox_id}'
) r;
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

_NODE_ARTIFACT_ROW_SQL = (
    "SELECT local_artifact_id, sandbox_id, artifact_kind, artifact_origin, local_path,"
    " created_at, last_touched_at, backup_completed_at, state, snapshot_name"
    " FROM local_artifacts WHERE local_artifact_id = ?"
)
_NODE_ARTIFACT_COLUMNS = (
    "local_artifact_id", "sandbox_id", "artifact_kind", "artifact_origin", "local_path",
    "created_at", "last_touched_at", "backup_completed_at", "state", "snapshot_name",
)
_NODE_DELETE_ARTIFACT_SQL = "DELETE FROM local_artifacts WHERE local_artifact_id = ? AND sandbox_id = ?"
_NODE_INSERT_ARTIFACT_SQL = (
    "INSERT OR IGNORE INTO local_artifacts (" + ", ".join(_NODE_ARTIFACT_COLUMNS) + ")"
    " VALUES (" + ", ".join("?" for _ in _NODE_ARTIFACT_COLUMNS) + ")"
)
_NODE_PIN_SQL = (
    "SELECT state, current_local_artifact_id, current_local_artifact_kind,"
    " current_local_artifact_origin FROM sandboxes WHERE id = ?"
)
_NODE_ARTIFACTS_OF_SQL = (
    "SELECT " + ", ".join(_NODE_ARTIFACT_COLUMNS) + " FROM local_artifacts WHERE sandbox_id = ? ORDER BY created_at"
)
_NODE_UPLOAD_JOBS_SQL = (
    "SELECT status, attempts, max_attempts, error_kind, next_attempt_at FROM jobs"
    " WHERE kind = 'snapshot_upload' AND subject_id = ? ORDER BY created_at"
)
_NODE_ROW_SQL = (
    "SELECT state, failure_reason, restore_phase, restore_origin, current_local_artifact_id"
    " FROM sandboxes WHERE id = ?"
)
# Remove one directory as root in the node container: the btrfs subvolumes
# under it first, deepest first (a capture keeps its rootfs as a read-only
# one, which only a subvolume delete removes; a subvolume's root directory
# has inode 256), then what is left.
_NODE_REMOVE_DIR_SCRIPT = """\
import os, shutil, subprocess, sys
root = sys.argv[1]
for path, _, _ in os.walk(root, topdown=False):
    if os.stat(path).st_ino == 256:
        subprocess.run(['btrfs', 'subvolume', 'delete', path], check=True, capture_output=True)
if os.path.exists(root):
    shutil.rmtree(root)
"""
_NODE_DELETE_SANDBOX_ROW_SQL = "DELETE FROM sandboxes WHERE id = ?"
_NODE_CLEAR_BACKUP_STAMP_SQL = (
    "UPDATE local_artifacts SET backup_completed_at = NULL"
    " WHERE local_artifact_id = ? AND sandbox_id = ? AND backup_completed_at IS NOT NULL"
)
_NODE_CLEAR_PIN_SQL = (
    "UPDATE sandboxes SET current_local_artifact_id = NULL, current_local_artifact_kind = NULL,"
    " current_local_artifact_origin = NULL WHERE id = ? AND current_local_artifact_id = ?"
)
@dataclass(frozen=True)
class NodeArtifactRow:
    """One `local_artifacts` row of a worker's sandbox-manager, as saved."""

    values: tuple[Any, ...]

    @property
    def local_path(self) -> str:
        return str(self.values[_NODE_ARTIFACT_COLUMNS.index("local_path")])

    @property
    def artifact_id(self) -> str:
        return str(self.values[_NODE_ARTIFACT_COLUMNS.index("local_artifact_id")])

    @property
    def state(self) -> str:
        return str(self.values[_NODE_ARTIFACT_COLUMNS.index("state")])

    @property
    def backup_completed(self) -> bool:
        return self.values[_NODE_ARTIFACT_COLUMNS.index("backup_completed_at")] is not None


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

    def clone_suspended(
        self,
        template_id: str,
        node_id: str,
        owner: SeedOwner,
        *,
        tag: str,
        group: str,
        count: int,
        marker: bool,
        durable: bool,
    ) -> float:
        """`count` suspended clones of `template_id` pinned to `node_id`; the
        seconds the inserts took."""

        started = self._clock()
        remaining = _count(count)
        while remaining:
            batch = min(remaining, CLONE_BATCH)
            self._psql(
                _CLONE_SUSPENDED_SQL.format(
                    template=_uuid(template_id),
                    node_id=_uuid(node_id),
                    org_id=_uuid(owner.org_id),
                    user_id=_uuid(owner.user_id),
                    tag_key=SEED_TAG_KEY,
                    group_key=SEED_GROUP_KEY,
                    tag=_tag(tag),
                    group=_group(group),
                    count=batch,
                    marker="TRUE" if marker else "FALSE",
                    durable="TRUE" if durable else "FALSE",
                    storage_prefix=SEED_STORAGE_PREFIX,
                ),
                f"clone {batch} suspended rows ({group})",
            )
            remaining -= batch
        return self._clock() - started

    def clone_started(
        self,
        template_id: str,
        node_id: str,
        k8s_node_name: str,
        owner: SeedOwner,
        *,
        tag: str,
        group: str,
        count: int,
    ) -> float:
        """`count` started clones of `template_id` placed on `node_id`, each
        with an active execution naming `k8s_node_name` and no pod; the
        seconds the inserts took."""

        if re.fullmatch(r"[a-z0-9][a-z0-9.-]{0,62}", k8s_node_name) is None:
            raise ValueError(f"refusing Kubernetes node name {k8s_node_name!r}")
        started = self._clock()
        remaining = _count(count)
        while remaining:
            batch = min(remaining, CLONE_BATCH)
            self._psql(
                _CLONE_STARTED_SQL.format(
                    template=_uuid(template_id),
                    node_id=_uuid(node_id),
                    k8s_node_name=k8s_node_name,
                    org_id=_uuid(owner.org_id),
                    user_id=_uuid(owner.user_id),
                    tag_key=SEED_TAG_KEY,
                    group_key=SEED_GROUP_KEY,
                    tag=_tag(tag),
                    group=_group(group),
                    count=batch,
                    pod_prefix=SEED_POD_PREFIX,
                ),
                f"clone {batch} started rows ({group})",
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
                    batch=CLONE_BATCH, storage_prefix=SEED_STORAGE_PREFIX,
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

    def started_shape(self, tag: str, node_id: str, k8s_node_name: str) -> dict[str, dict[str, int]]:
        """Per group: its clones, and how many are still started on the node
        with an active execution naming it."""

        out = self._psql(
            _STARTED_SHAPE_SQL.format(
                tag_key=SEED_TAG_KEY, group_key=SEED_GROUP_KEY, tag=_tag(tag),
                node_id=_uuid(node_id), k8s_node_name=k8s_node_name,
            ),
            "read the started clones' shape",
        )
        shape: dict[str, dict[str, int]] = {}
        for line in out.splitlines():
            if line.strip():
                group, total, placed = line.split("|")
                shape[group] = {"total": int(total), "placed": int(placed)}
        return shape

    def placed_row(self, sandbox_id: str) -> tuple[str, str | None, str | None]:
        """A real sandbox's lifecycle, active node and active execution's node name."""

        fields = _last_row(
            self._psql(_PLACED_ROW_SQL.format(sandbox_id=_uuid(sandbox_id)), "read a placed row")
        )
        if len(fields) != 3:
            raise RuntimeError(f"sandbox {sandbox_id} has no row")
        lifecycle, node, k8s_node = fields
        return lifecycle, node or None, k8s_node or None

    def reactivate_execution(self, sandbox_id: str, *, state: str = "running") -> bool:
        """Put an active execution back on a real sandbox whose last one pod
        tracking retired; whether it wrote one."""

        if state not in ("running", "created"):
            raise ValueError(f"refusing execution state {state!r}")
        out = self._psql(
            _REACTIVATE_EXECUTION_SQL.format(
                sandbox_id=_uuid(sandbox_id), pod_prefix=SEED_POD_PREFIX, state=state
            ),
            "re-activate a real sandbox's execution",
        )
        return bool(out.strip())

    # --- what a drain reads -----------------------------------------------------

    def tuple_counters(self, *, settle: bool = True) -> dict[str, int]:
        """Rows read so far from each measured table (`seq_tup_read +
        idx_tup_fetch`). With `settle`, first waits out the interval in
        which other backends may still hold stats they haven't flushed."""

        if settle:
            time.sleep(STATS_FLUSH_SECONDS)
        tables = ", ".join(f"'{table}'" for table in MEASURED_TABLES)
        out = self._psql(_TUPLE_COUNTERS_SQL.format(tables=tables), "read table tuple counters")
        counters = dict.fromkeys(MEASURED_TABLES, 0)
        for line in out.splitlines():
            if "|" in line:
                table, value = line.split("|", 1)
                counters[table.strip()] = int(value)
        return counters

    # --- one sandbox's catalog --------------------------------------------------

    def save_catalog(self, sandbox_id: str) -> dict[str, Any]:
        out = self._psql(
            _SAVE_CATALOG_SQL.format(sandbox_id=_uuid(sandbox_id)), "save a sandbox's catalog rows"
        )
        saved = json.loads(_last_row(out)[0])
        if not isinstance(saved, dict) or saved.get("sandbox") is None:
            raise RuntimeError(f"sandbox {sandbox_id} has no row to save")
        return saved

    def restore_catalog(self, sandbox_id: str, saved: Mapping[str, Any]) -> None:
        self._psql(self._restore_sql(sandbox_id, saved), "put a sandbox's catalog rows back")

    @staticmethod
    def _restore_sql(sandbox_id: str, saved: Mapping[str, Any]) -> str:
        payload = {key: json.dumps(saved[key]) for key in ("sandbox", "snapshots", "locations")}
        if any("$seed$" in value for value in payload.values()):
            raise ValueError("refusing a saved catalog that holds the quoting marker")
        return _RESTORE_CATALOG_SQL.format(sandbox_id=_uuid(sandbox_id), **payload)

    def break_catalog(
        self,
        sandbox_id: str,
        artifact_id: str,
        variant: str,
        *,
        restore_first: Mapping[str, Any] | None = None,
    ) -> str | None:
        """Apply one `CATALOG_BREAKS` variant to the snapshot of `artifact_id`;
        the other artifact id it wrote, if any. With `restore_first`, what
        `save_catalog` saved goes back in the same transaction, so a reader
        never sees the catalog whole between one break and the next."""

        template = CATALOG_BREAKS[variant]
        other = str(uuid.uuid4())
        statement = template.format(
            sandbox_id=_uuid(sandbox_id), artifact=_uuid(artifact_id), other=other
        )
        if restore_first is not None:
            restore = self._restore_sql(sandbox_id, restore_first)
            statement = restore.removesuffix("COMMIT;\n") + statement + "COMMIT;\n"
        self._psql(statement, f"break the catalog ({variant})")
        return other if "{other}" in template else None

    def set_lagging_marker(self, sandbox_id: str, node_id: str, artifact_id: str) -> None:
        """The sandbox's row pinned to `node_id` with its marker on `artifact_id`."""

        self._psql(
            _LAGGING_MARKER_SQL.format(
                sandbox_id=_uuid(sandbox_id), node_id=_uuid(node_id), artifact=_uuid(artifact_id)
            ),
            "set a lagging marker",
        )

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

    def place_suspended(self, sandbox_id: str, node_id: str | None) -> None:
        """The suspended sandbox's row placed on `node_id`, or on no node."""

        node = "NULL" if node_id is None else f"'{_uuid(node_id)}'"
        self._psql(
            _PLACE_SUSPENDED_SQL.format(sandbox_id=_uuid(sandbox_id), node=node), "place a suspended sandbox"
        )

    def snapshot_sources(self, sandbox_id: str) -> list[dict[str, Any]]:
        """Each full snapshot's artifact, state, source node and live URIs,
        oldest first."""

        out = self._psql(
            _SNAPSHOT_SOURCES_SQL.format(sandbox_id=_uuid(sandbox_id)), "read a sandbox's snapshot sources"
        )
        sources = []
        for line in out.splitlines():
            if "|" in line:
                artifact, state, source, uris = line.split("|", 3)
                sources.append(
                    {"artifact": artifact or None, "state": state, "source_node_id": source or None,
                     "live_uris": uris.split() if uris else []}
                )
        return sources

    def restore_fields(self, sandbox_id: str, node_id: str) -> dict[str, Any] | None:
        """The sandbox's restore fields at one read, its active execution's
        restore dispatch fence, the database's clock, and whether the
        release check for `node_id` would refuse it then; None without a
        row."""

        out = self._psql(
            _RESTORE_FIELDS_SQL.format(sandbox_id=_uuid(sandbox_id), node=f"'{_uuid(node_id)}'"),
            "read a sandbox's restore fields",
        )
        line = _last_row(out)
        return json.loads(line[0]) if line and line[0] else None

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

    def node_artifact_row(self, node_name: str, artifact_id: str) -> NodeArtifactRow | None:
        rows = self._node_sql(node_name, "read", _NODE_ARTIFACT_ROW_SQL, [_uuid(artifact_id)])["rows"]
        return NodeArtifactRow(tuple(rows[0])) if rows else None

    def delete_node_artifact_row(
        self, node_name: str, sandbox_id: str, artifact_id: str
    ) -> NodeArtifactRow:
        """Delete the node's `local_artifacts` row of `artifact_id`; the row as it was."""

        saved = self.node_artifact_row(node_name, artifact_id)
        if saved is None:
            raise RuntimeError(f"{node_name} has no local_artifacts row {artifact_id}")
        changed = self._node_sql(
            node_name, "write", _NODE_DELETE_ARTIFACT_SQL, [_uuid(artifact_id), _uuid(sandbox_id)]
        )["changed"]
        if changed != 1:
            raise RuntimeError(f"deleting {node_name}'s local_artifacts row changed {changed} rows")
        return saved

    def restore_node_artifact_row(self, node_name: str, saved: NodeArtifactRow) -> None:
        self._node_sql(node_name, "write", _NODE_INSERT_ARTIFACT_SQL, list(saved.values))

    def node_pin(self, node_name: str, sandbox_id: str) -> NodePin | None:
        rows = self._node_sql(node_name, "read", _NODE_PIN_SQL, [_uuid(sandbox_id)])["rows"]
        return NodePin(*rows[0]) if rows else None

    def node_artifacts_of(self, node_name: str, sandbox_id: str) -> list[NodeArtifactRow]:
        """Every `local_artifacts` row of the sandbox on the node, oldest first."""

        rows = self._node_sql(node_name, "read", _NODE_ARTIFACTS_OF_SQL, [_uuid(sandbox_id)])["rows"]
        return [NodeArtifactRow(tuple(row)) for row in rows]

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

    def delete_node_sandbox_row(self, node_name: str, sandbox_id: str) -> dict[str, Any]:
        """Delete only the node's `sandboxes` row of the sandbox, its bytes,
        artifact rows and jobs left; the row's state, pin and failure as they
        were."""

        saved = self.node_row(node_name, sandbox_id)
        if saved is None:
            raise RuntimeError(f"{node_name} has no row of {sandbox_id} to delete")
        changed = self._node_sql(node_name, "write", _NODE_DELETE_SANDBOX_ROW_SQL, [_uuid(sandbox_id)])["changed"]
        if changed < 1:
            raise RuntimeError(f"deleting {node_name}'s row of {sandbox_id} changed {changed} rows")
        return saved

    def clear_node_backup_stamp(self, node_name: str, sandbox_id: str, artifact_id: str) -> NodeArtifactRow:
        """Clear only the backup-completed stamp of the node's
        `local_artifacts` row of `artifact_id`; the row as it was."""

        saved = self.node_artifact_row(node_name, artifact_id)
        if saved is None or not saved.backup_completed:
            raise RuntimeError(f"{node_name} has no stamped local_artifacts row {artifact_id}")
        changed = self._node_sql(
            node_name, "write", _NODE_CLEAR_BACKUP_STAMP_SQL, [_uuid(artifact_id), _uuid(sandbox_id)]
        )["changed"]
        if changed != 1:
            raise RuntimeError(f"clearing {node_name}'s backup stamp changed {changed} rows")
        return saved

    def clear_node_pin(self, node_name: str, sandbox_id: str) -> NodePin:
        """Clear the node's sandbox row's three pin columns; the pin as it was."""

        pin = self.node_pin(node_name, sandbox_id)
        if pin is None or pin.artifact_id is None:
            raise RuntimeError(f"{node_name}'s row of {sandbox_id} pins nothing to clear")
        changed = self._node_sql(
            node_name, "write", _NODE_CLEAR_PIN_SQL, [_uuid(sandbox_id), pin.artifact_id]
        )["changed"]
        if changed != 1:
            raise RuntimeError(f"clearing {node_name}'s pin changed {changed} rows")
        return pin

    def remove_node_artifact_dir(self, node_name: str, path: str) -> None:
        """Remove one artifact directory a `local_artifacts` row named, under
        the node's cache only."""

        normalized = path.rstrip("/")
        if (
            not normalized.startswith(NODE_CACHE_ROOT)
            or ".." in normalized.split("/")
            or normalized.count("/") < 4
        ):
            raise ValueError(f"refusing to remove {path!r}")
        self._executor.node_python(node_name, _NODE_REMOVE_DIR_SCRIPT, normalized)

    def node_path_exists(self, node_name: str, path: str) -> bool:
        out = self._executor.node_python(
            node_name, "import os, sys; print(os.path.exists(sys.argv[1]))", path
        )
        return out.strip().endswith("True")


def _last_row(out: str) -> list[str]:
    lines = [line for line in out.splitlines() if line.strip()]
    return [field.strip() for field in lines[-1].split("|")] if lines else []

