//! The memory drop: a suspended or restoring Kubernetes sandbox whose node is
//! gone keeps its disk and loses its memory, done in Postgres and object
//! storage alone.
//!
//! A suspended Kubernetes sandbox is unplaced, and its only copy is the
//! durable full suspend artifact its pin names. Its memory and VM state are
//! in the snapshot format of the runtime that captured it, so retiring that
//! runtime leaves them unloadable. Its rootfs isn't tied to the runtime. When
//! the node that last ran it is gone, no node holds a local copy, so the
//! control plane can write a disk-only artifact itself: seal the row, copy the
//! artifact's rootfs into a new disk prefix, then, in one transaction, re-pin
//! the row to that disk artifact and lift the seal. The row stays `suspended`
//! throughout, and its lifecycle clock (`lifecycle_changed_at`) doesn't move.
//!
//! The seal is the row's restore lease (`restore_lease_token`,
//! `restore_lease_expires_at`), taken without moving the lifecycle ([`seal`]),
//! renewed while the copy runs ([`renew`]) and cleared by [`commit`] or
//! [`release`]. The user restore claim refuses a live lease while the seal is
//! held and joins the wait, and the `sandboxes_clear_restore_lease` trigger
//! keeps a lease across writes that keep the row `suspended`, so the seal holds
//! until the drop lifts it, it expires, or a write moves the row's lifecycle,
//! which clears it. A sealed row is one that's `suspended` with a live lease
//! ([`sealed`]); fork admission, delete, evacuation, and execution
//! materialization claims refuse it with a retryable error.
//!
//! A restore that arrives after an environment's memory was retired before a
//! campaign reached the row drops the memory inline under the restore lease it
//! already claimed ([`restore`]). Coverage over a cluster's sandbox population
//! lives in [`coverage`].
//!
//! The full artifact's snapshot rows and storage locations aren't touched:
//! they stay `ready` and attached, so retention keeps them and an operator
//! can point the row back at them. The candidate requires the pinned full
//! snapshot to be the sandbox's newest full snapshot, so after the drop the
//! retained artifact is the newest full snapshot of a row pinned to a disk
//! that [`dropped`] reports, and no restore claim takes such a row
//! (`restore_lease`), so no newer full snapshot appears while it's dropped.
//! A backup can still register during the copy, so the commit reads
//! [`retained_full_snapshot`]: a retried backup of the same pin is reported
//! as the retained snapshot, and a full snapshot of another artifact that
//! outranks the pin refuses the commit.
//!
//! This module owns the reads and the guarded writes on `sandboxes`. The api's
//! sandbox controller drives the copy between them and owns the transaction;
//! the snapshot rows belong to `pplx-space-snapshot-store`.

pub mod coverage;
pub mod restore;

use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_accounts::OrgId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_portability::snapshot_is_current_local_artifact;
use pplx_space_snapshot_model::{ArtifactOrigin, LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use uuid::Uuid;

/// The durable artifact a memory drop copies from, and the pin the commit
/// re-checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryDropCandidate {
    pub org_id: OrgId,
    /// The row's pin, a `full` `suspend` artifact.
    pub pinned_artifact_id: LocalArtifactId,
    /// The newest ready snapshot row of that artifact, which is also the
    /// sandbox's newest full snapshot.
    pub full_snapshot_id: SnapshotId,
    /// Its storage location's connection string, unvalidated.
    pub storage_connection_string: String,
    /// Whether the sandbox's rootfs is encrypted (`COALESCE(s.volume_encryption, FALSE)`).
    pub volume_encryption: bool,
    /// The template digest recorded on `sandboxes.content_hash`, if any.
    pub sandbox_content_hash: Option<String>,
    /// The template digest recorded on the pinned full snapshot's
    /// `snapshots.content_hash`, if any.
    pub snapshot_content_hash: Option<String>,
}

/// Read mode for [`candidate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandidateRead {
    /// A plain read on the caller's statement snapshot. Callers that need a
    /// post-lock snapshot acquire `FOR UPDATE` on `sandboxes` in a prior
    /// `READ COMMITTED` statement (as [`seal`] does through
    /// `crate::row_locks::lock_exists`) so subqueries over other tables observe
    /// writes committed while waiting on the row lock.
    Plain,
}

/// Why a row isn't a memory-drop candidate, for the operator who asked for
/// one. The first condition that fails, in this order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryDropRefusal {
    /// No sandbox row has this id.
    NotFound,
    /// The row isn't on the Kubernetes substrate.
    NotKubernetes,
    /// The row's memory is already dropped: it's `suspended` and pinned to a
    /// disk.
    AlreadyDropped,
    /// The row isn't `suspended`.
    NotSuspended,
    /// Another memory drop holds the row's seal: it's `suspended` with a live
    /// restore lease. Retry once that drop finishes or its seal expires.
    Sealed,
    /// The row is placed, or a restore is about to take it: an active node,
    /// an evacuation claim or an active execution.
    Placed,
    /// The pin isn't a `full` `suspend` artifact.
    NotFullSuspendPin,
    /// No ready, unorphaned snapshot row holds the pinned artifact.
    NoDurableCopy,
    /// A newer full snapshot of the sandbox exists, by timestamp and then id,
    /// other than a failed retry of the pinned artifact, so the pinned one
    /// wouldn't be the newest full snapshot retention keeps.
    NewerFullSnapshot,
    /// The node the row last ran on is still registered, or no execution
    /// names one.
    NodeNotGone,
}

impl MemoryDropRefusal {
    /// A stable snake_case reason for the API and the audit record.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotFound => "not_found",
            Self::NotKubernetes => "not_kubernetes",
            Self::AlreadyDropped => "already_dropped",
            Self::NotSuspended => "not_suspended",
            Self::Sealed => "memory_drop_in_progress",
            Self::Placed => "placed",
            Self::NotFullSuspendPin => "not_full_suspend_pin",
            Self::NoDurableCopy => "no_durable_copy",
            Self::NewerFullSnapshot => "newer_full_snapshot",
            Self::NodeNotGone => "node_not_gone",
        }
    }
}

/// Unplaced and without an active Kubernetes execution on `s`.
pub(super) const UNPLACED: &str = "s.active_node_id IS NULL
            AND s.evacuation_restore_target IS NULL
            AND NOT EXISTS (
                SELECT 1
                  FROM sandbox_k8s_executions ske
                 WHERE ske.sandbox_id = s.id
                   AND ske.active
            )";

/// Pinned to a `full` `suspend` artifact on `s`.
pub(super) const FULL_SUSPEND_PIN: &str = "s.current_local_artifact_kind = 'full'
            AND s.current_local_artifact_origin = 'suspend'";

/// No live restore lease on `s`: none, or one past its expiry on the database
/// wall clock (`clock_timestamp()`, matching [`seal`], [`renew`], and [`sealed`]).
pub(super) const LEASE_EXPIRED: &str =
    "(s.restore_lease_expires_at IS NULL OR s.restore_lease_expires_at <= clock_timestamp())";

/// The node checks: neither the placement's node nor the node of the newest
/// execution that names one has a `node_k8s` mapping, and an execution names a
/// node.
pub(super) const NODE_GONE: &str = "NOT EXISTS (
                SELECT 1 FROM node_k8s nk WHERE nk.node_id = s.target_node_id
            )
            AND EXISTS (
                SELECT 1
                  FROM sandbox_k8s_executions ske
                 WHERE ske.sandbox_id = s.id
                   AND ske.k8s_node_name IS NOT NULL
            )
            AND NOT EXISTS (
                SELECT 1
                  FROM node_k8s nk
                 WHERE nk.k8s_node_name = (
                     SELECT ske.k8s_node_name
                       FROM sandbox_k8s_executions ske
                      WHERE ske.sandbox_id = s.id
                        AND ske.k8s_node_name IS NOT NULL
                      ORDER BY ske.generation DESC
                      LIMIT 1
                 )
            )";

/// `sn` is the sandbox's newest full snapshot in retention's order: no full
/// sibling ranks above it by `(timestamp, id)`, other than a failed retry of
/// the same artifact.
///
/// The exemption is `pplx_space_sandbox_portability`'s
/// `no_newer_full_snapshot_ignoring_failed_retry`, but the order is
/// retention's keep-N floor (`pplx_space_snapshot_store::retention`), which
/// breaks a timestamp tie by id. With a timestamp-only check, a pinned row
/// tied with a sibling of another artifact that has a larger id would pass
/// here, and once the drop repins the row to its disk, retention would count
/// the sibling as newer and could delete the full artifact the drop retains.
pub(super) fn newest_full_snapshot() -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    format!(
        "NOT EXISTS (
                SELECT 1
                  FROM snapshots newer
                 WHERE newer.sandbox_id = s.id
                   AND newer.type = 'full'
                   AND (newer.timestamp, newer.id) > (sn.timestamp, sn.id)
                   AND NOT (
                       sn.local_artifact_id IS NOT NULL
                       AND newer.state = 'failed'
                       AND newer.local_artifact_id = sn.local_artifact_id
                       AND newer.artifact_kind IS NOT DISTINCT FROM sn.artifact_kind
                       AND COALESCE(newer.artifact_origin, '{suspend}') =
                           COALESCE(sn.artifact_origin, '{suspend}')
                   )
            )"
    )
}

/// The conditions on `sn` and `ssl`, a snapshot row of the pinned artifact
/// and its location: durable, and the newest full snapshot.
pub(super) fn durable_copy() -> String {
    let pinned = snapshot_is_current_local_artifact("s", "sn");
    format!(
        "{pinned}
            AND sn.type = 'full'
            AND sn.state = 'ready'
            AND ssl.orphaned_at IS NULL"
    )
}

pub(super) type CandidateRow = (
    OrgId,
    LocalArtifactId,
    SnapshotId,
    String,
    bool,
    Option<String>,
    Option<String>,
);

pub(super) fn candidate_from_row(
    (
        org_id,
        pinned_artifact_id,
        full_snapshot_id,
        storage_connection_string,
        volume_encryption,
        sandbox_content_hash,
        snapshot_content_hash,
    ): CandidateRow,
) -> MemoryDropCandidate {
    MemoryDropCandidate {
        org_id,
        pinned_artifact_id,
        full_snapshot_id,
        storage_connection_string,
        volume_encryption,
        sandbox_content_hash,
        snapshot_content_hash,
    }
}

pub(super) fn refusal_from_tail(
    (unplaced, full_suspend_pin, durable, newest, node_gone): (bool, bool, bool, bool, bool),
) -> Option<MemoryDropRefusal> {
    [
        (unplaced, MemoryDropRefusal::Placed),
        (full_suspend_pin, MemoryDropRefusal::NotFullSuspendPin),
        (durable, MemoryDropRefusal::NoDurableCopy),
        (newest, MemoryDropRefusal::NewerFullSnapshot),
        (node_gone, MemoryDropRefusal::NodeNotGone),
    ]
    .into_iter()
    .find_map(|(holds, refusal)| (!holds).then_some(refusal))
}

static CANDIDATE_PLAIN_SQL: LazyLock<String> = LazyLock::new(|| {
    let durable = durable_copy();
    let newest = newest_full_snapshot();
    sql!(format!(
        "SELECT s.org_id, s.current_local_artifact_id, sn.id, ssl.storage_connection_string,
                COALESCE(s.volume_encryption, FALSE), s.content_hash, sn.content_hash
           FROM sandboxes s
           JOIN snapshots sn ON sn.sandbox_id = s.id
           JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
          WHERE s.id = $1
            AND s.managed_by = $2
            AND s.lifecycle = 'suspended'
            AND {LEASE_EXPIRED}
            AND {UNPLACED}
            AND {FULL_SUSPEND_PIN}
            AND {durable}
            AND {newest}
            AND {NODE_GONE}
          ORDER BY sn.timestamp DESC, sn.id DESC, ssl.created_at DESC, ssl.id DESC
          LIMIT 1"
    ))
});

static SEAL_UPDATE_SQL: LazyLock<String> = LazyLock::new(|| {
    sql!(format!(
        "UPDATE sandboxes s
            SET restore_lease_token = $2,
                restore_lease_expires_at =
                    clock_timestamp() + ($3::bigint * INTERVAL '1 millisecond')
          WHERE s.id = $1
            AND s.lifecycle = 'suspended'
            AND {LEASE_EXPIRED}
            AND {UNPLACED}
            AND {NODE_GONE}"
    ))
});

static COMMIT_SQL: LazyLock<String> = LazyLock::new(|| {
    sql!(format!(
        "UPDATE sandboxes s
            SET current_local_artifact_id = $2,
                current_local_artifact_kind = 'disk',
                current_local_artifact_origin = 'stop',
                restore_lease_token = NULL,
                restore_lease_expires_at = NULL
          WHERE s.id = $1
            AND s.lifecycle = 'suspended'
            AND {UNPLACED}
            AND s.restore_lease_token = $4
            AND s.current_local_artifact_id = $3
            AND s.current_local_artifact_kind = 'full'
            AND COALESCE(s.volume_encryption, FALSE) = $5
            AND s.content_hash IS NOT DISTINCT FROM $6
            AND {NODE_GONE}"
    ))
});

static REFUSAL_SQL: LazyLock<String> = LazyLock::new(|| {
    let durable = durable_copy();
    let newest = newest_full_snapshot();
    sql!(format!(
        "SELECT COALESCE((s.managed_by = $2), FALSE) AS kubernetes,
                COALESCE((s.lifecycle = 'suspended' AND s.current_local_artifact_kind = 'disk'), FALSE) AS dropped,
                COALESCE((s.lifecycle = 'suspended'), FALSE) AS suspended,
                COALESCE(({LEASE_EXPIRED}), FALSE) AS unsealed,
                COALESCE(({UNPLACED}), FALSE) AS unplaced,
                COALESCE(({FULL_SUSPEND_PIN}), FALSE) AS full_suspend_pin,
                EXISTS (
                    SELECT 1
                      FROM snapshots sn
                      JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
                     WHERE sn.sandbox_id = s.id
                       AND {durable}
                ) AS durable,
                EXISTS (
                    SELECT 1
                      FROM snapshots sn
                      JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
                     WHERE sn.sandbox_id = s.id
                       AND {durable}
                       AND {newest}
                ) AS newest,
                COALESCE(({NODE_GONE}), FALSE) AS node_gone
           FROM sandboxes s
          WHERE s.id = $1"
    ))
});

/// Read the memory-drop candidate of one sandbox. `None` when the row isn't
/// eligible; [`refusal`] says why.
///
/// Eligible means all of:
///
/// * a Kubernetes row, `suspended`, with no live restore lease (no other drop
///   holds its seal), no active node, no evacuation claim and no active
///   execution: nothing is restoring it or about to;
/// * pinned to a `full` `suspend` artifact with a ready, unorphaned snapshot
///   row: the bytes the pin names are durable;
/// * that snapshot row is the sandbox's newest full snapshot by `(timestamp,
///   id)`, retention's order, ignoring a failed retry of the same artifact.
///   Retention's keep-N floor always keeps the newest ready full snapshot in
///   that order, so the artifact this retains survives for as long as the row
///   stays dropped;
/// * the node the row last ran on is gone: neither its placement's node nor
///   the node of the newest execution that names one has a `node_k8s`
///   mapping. The terminate path deletes the `nodes` row, which cascades to
///   `node_k8s`. With the node gone, no node holds a local copy that a later
///   restore could prefer over the disk artifact this writes, and none can
///   publish a newer one. An execution must name a node: without one, the
///   absence checks would pass on no evidence.
///
/// Newest snapshot first, with an `sn.id` tiebreak: a retried backup of one
/// artifact mints a fresh `snapshots` row per attempt, so the pin can match
/// several rows.
pub async fn candidate(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    read: CandidateRead,
) -> Result<Option<MemoryDropCandidate>, DbError> {
    let query = match read {
        CandidateRead::Plain => CANDIDATE_PLAIN_SQL.as_str(),
    };
    let row: Option<CandidateRow> = sqlx::query_as(sqlx::AssertSqlSafe(query))
        .bind(sandbox_id)
        // A bind, not a `'k8s'` literal: the label's spelling stays with
        // `SubstrateKind`.
        .bind(SubstrateKind::Kubernetes)
        .fetch_optional(executor.into_sqlx())
        .await?;
    Ok(row.map(candidate_from_row))
}

/// Why the row isn't a [`candidate`], or `None` when it is one. A plain read:
/// the answer can change as soon as it returns, so the caller reports it and
/// decides nothing else from it.
pub async fn refusal(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<MemoryDropRefusal>, DbError> {
    type Row = (bool, bool, bool, bool, bool, bool, bool, bool, bool);
    let row: Option<Row> = sqlx::query_as(sqlx::AssertSqlSafe(REFUSAL_SQL.as_str()))
        .bind(sandbox_id)
        .bind(SubstrateKind::Kubernetes)
        .fetch_optional(executor.into_sqlx())
        .await?;
    let Some((
        kubernetes,
        dropped,
        suspended,
        unsealed,
        unplaced,
        full_suspend_pin,
        durable,
        newest,
        node_gone,
    )) = row
    else {
        return Ok(Some(MemoryDropRefusal::NotFound));
    };
    let head = [
        (kubernetes, MemoryDropRefusal::NotKubernetes),
        (!dropped, MemoryDropRefusal::AlreadyDropped),
        (suspended, MemoryDropRefusal::NotSuspended),
        (unsealed, MemoryDropRefusal::Sealed),
    ];
    if let Some(refusal) = head
        .into_iter()
        .find_map(|(holds, refusal)| (!holds).then_some(refusal))
    {
        return Ok(Some(refusal));
    }
    Ok(refusal_from_tail((
        unplaced,
        full_suspend_pin,
        durable,
        newest,
        node_gone,
    )))
}

/// **Guarded transition.** Seal the row for a memory drop: lock `sandboxes`
/// `FOR UPDATE`, read its [`candidate`] on a fresh `READ COMMITTED` statement
/// snapshot, and take its restore lease with `token`, expiring `ttl` from now,
/// without moving its lifecycle. "Now" is the clock at this write,
/// `clock_timestamp()`, not the transaction's start, `NOW()`: the transaction
/// may have waited on the fork-source or sandbox row lock for longer than `ttl`,
/// and a seal written from its start time would already be expired. Returns the
/// candidate, or `None` when the row isn't one and nothing was written;
/// [`refusal`] says why.
///
/// Taking `FOR UPDATE` on `sandboxes` in its own statement before [`candidate`]
/// runs is load-bearing: in PostgreSQL `READ COMMITTED`, `FOR UPDATE OF s`
/// re-reads only the locked `sandboxes` tuple after a lock wait and still
/// evaluates `EXISTS` / `NOT EXISTS` subqueries over unlocked tables
/// (`sandbox_k8s_executions`, `node_k8s`, `snapshots`) against the pre-wait
/// statement snapshot. Separating the lock statement gives [`candidate`] and
/// the `UPDATE` a post-lock statement snapshot, and this function rejects
/// `REPEATABLE READ` / `SERIALIZABLE` transactions where later statements reuse
/// the transaction snapshot.
///
/// The caller runs this in an open `READ COMMITTED` transaction that already
/// holds the fork-source lock (`crate::fork_source_lifecycle`) and found no
/// active fork, the order a delete takes them in, and commits it before
/// copying. The candidate allows an expired lease, which this replaces: a drop
/// that died mid-copy leaves its seal to expire, and a retry takes the row over
/// with a new token.
pub async fn seal<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    token: Uuid,
    ttl: Duration,
) -> Result<Option<MemoryDropCandidate>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let read_committed: bool = sqlx::query_scalar(sql!(
        "SELECT current_setting('transaction_isolation') = 'read committed'"
    ))
    .fetch_one((&mut *tx).into_sqlx())
    .await?;
    if !read_committed {
        return Err(DbError::from(sqlx::Error::InvalidArgument(
            "memory_drop::seal requires a READ COMMITTED transaction".to_owned(),
        )));
    }
    if !crate::row_locks::lock_exists(&mut *tx, sandbox_id).await? {
        return Ok(None);
    }
    let Some(candidate) = candidate(&mut *tx, sandbox_id, CandidateRead::Plain).await? else {
        return Ok(None);
    };
    let sealed = sqlx::query(sqlx::AssertSqlSafe(SEAL_UPDATE_SQL.as_str()))
        .bind(sandbox_id)
        .bind(token)
        .bind(millis(ttl))
        .execute(tx.into_sqlx())
        .await?;
    Ok((sealed.rows_affected() == 1).then_some(candidate))
}

/// **Guarded transition.** Push the seal's expiry to `ttl` from this write,
/// if the row still holds `token` and is `suspended`. Returns whether it
/// does; `false` means the drop lost its seal and must not commit. Like
/// [`seal`], it locks the row before it reads `clock_timestamp()`, so a
/// renewal that waited on the row lock doesn't write an expiry that's already
/// spent. A plain `UPDATE` computes its new values before it waits on a row
/// another transaction holds `FOR UPDATE` without changing, so the `locked`
/// CTE takes the lock first and the expiry is computed on the joined row.
///
/// An expired seal that nothing replaced is still the drop's, so this renews
/// it too: the token, not the expiry, is the guard.
pub async fn renew(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    token: Uuid,
    ttl: Duration,
) -> Result<bool, DbError> {
    let renewed = sqlx::query(sql!(
        "WITH locked AS (
             SELECT id
               FROM sandboxes
              WHERE id = $1
                AND lifecycle = 'suspended'
                AND restore_lease_token = $2
                FOR UPDATE
         )
         UPDATE sandboxes s
            SET restore_lease_expires_at = clock_timestamp() + ($3::bigint * INTERVAL '1 millisecond')
           FROM locked
          WHERE s.id = locked.id"
    ))
    .bind(sandbox_id)
    .bind(token)
    .bind(millis(ttl))
    .execute(executor.into_sqlx())
    .await?;
    Ok(renewed.rows_affected() == 1)
}

/// **Guarded transition.** Lift the seal without dropping anything, if the row
/// still holds `token`: the drop refused after sealing, or its copy failed.
/// Returns whether it did; `false` means the seal was already gone.
pub async fn release(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    token: Uuid,
) -> Result<bool, DbError> {
    let released = sqlx::query(sql!(
        "UPDATE sandboxes
            SET restore_lease_token = NULL,
                restore_lease_expires_at = NULL
          WHERE id = $1
            AND lifecycle = 'suspended'
            AND restore_lease_token = $2"
    ))
    .bind(sandbox_id)
    .bind(token)
    .execute(executor.into_sqlx())
    .await?;
    Ok(released.rows_affected() == 1)
}

/// **Guarded transition.** Re-pin the row to the `disk` `stop` artifact
/// `disk_artifact_id` and lift the seal, if the row still holds `token` and
/// `candidate`'s pin. The lifecycle stays `suspended`, and the lifecycle clock
/// doesn't move. Returns whether the row was written; `false` is an outcome
/// (the drop lost its seal, or the pin moved), not an error.
///
/// The token proves nothing else claimed the row since [`seal`]: every
/// restore claim refuses a live lease or replaces it, and every write that
/// moves the lifecycle clears it. Placement and node checks run again, so an
/// active execution or a node registered under the gone node's name during the
/// copy makes this refuse.
///
/// The caller runs this in the transaction that registers the disk snapshot
/// row.
pub async fn commit(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    token: Uuid,
    candidate: &MemoryDropCandidate,
    disk_artifact_id: LocalArtifactId,
) -> Result<bool, DbError> {
    let result = sqlx::query(sqlx::AssertSqlSafe(COMMIT_SQL.as_str()))
        .bind(sandbox_id)
        .bind(disk_artifact_id)
        .bind(candidate.pinned_artifact_id)
        .bind(token)
        .bind(candidate.volume_encryption)
        .bind(&candidate.sandbox_content_hash)
        .execute(executor.into_sqlx())
        .await?;
    Ok(result.rows_affected() == 1)
}

/// Whether a memory drop holds the row's seal: it's `suspended` with a live
/// restore lease on the database wall clock (`clock_timestamp()`, matching
/// [`seal`] and [`renew`]). Only [`seal`] writes a lease on a `suspended` row.
///
/// Fork admission, delete, evacuation, and execution materialization claims ask
/// this to refuse such a row with a retryable error rather than a final one;
/// user restores join the wait on the row's restore lease instead.
pub async fn sealed(executor: impl Executor<'_>, sandbox_id: SandboxId) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
             SELECT 1
               FROM sandboxes
              WHERE id = $1
                AND lifecycle = 'suspended'
                AND restore_lease_expires_at > clock_timestamp()
         )"
    ))
    .bind(sandbox_id)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Whether the row's memory is dropped: `suspended` and pinned to a disk.
///
/// Only the memory drop writes that shape, and the restore claims refuse it
/// (`restore_lease`), so it holds until an operator points the row back at its
/// retained full artifact or deletes the sandbox.
pub async fn dropped(executor: impl Executor<'_>, sandbox_id: SandboxId) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
             SELECT 1
               FROM sandboxes
              WHERE id = $1
                AND lifecycle = 'suspended'
                AND current_local_artifact_kind = 'disk'
         )"
    ))
    .bind(sandbox_id)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Whether a `suspended` or VM-`restoring` row is pinned to a disk artifact.
///
/// Used as a defense-in-depth guard before resolving a full suspend snapshot
/// for a VM restore pod: even if a row entered `restoring` before or across a
/// pin change, a disk pin must never boot the retained full checkpoint. A
/// `stopped` sandbox re-placing under `evacuation_restore_target = 'stopped'`
/// legitimately enters `restoring` pinned to its stop disk and is excluded.
pub async fn pinned_to_disk(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
             SELECT 1
               FROM sandboxes
              WHERE id = $1
                AND (
                    lifecycle = 'suspended'
                    OR (
                        lifecycle = 'restoring'
                        AND evacuation_restore_target IS DISTINCT FROM 'stopped'
                    )
                )
                AND current_local_artifact_kind = 'disk'
         )"
    ))
    .bind(sandbox_id)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Whether the row is still pinned to `candidate`'s artifact.
///
/// A caller that lost [`commit`] asks this before giving the disk prefix it
/// wrote to the storage sweeper. The prefix is named after the pinned
/// artifact alone, so a later drop of the same pin copies into the same
/// prefix again; handing it to the sweeper then would delete bytes that drop
/// registers. Once the pin moves, nothing drops that artifact again, so its
/// prefix is garbage.
pub async fn pin_held(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    candidate: &MemoryDropCandidate,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
             SELECT 1
               FROM sandboxes
              WHERE id = $1
                AND current_local_artifact_id = $2
         )"
    ))
    .bind(sandbox_id)
    .bind(candidate.pinned_artifact_id)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Take `FOR UPDATE` on the sandbox row, so no snapshot of it registers until
/// the caller's transaction ends: a snapshot insert's foreign-key check takes
/// `FOR KEY SHARE` on the row, which conflicts with `FOR UPDATE` but not with
/// the `FOR NO KEY UPDATE` an ordinary `UPDATE` of the row takes. An insert
/// still in flight finishes first, and this waits for it, so a read after
/// this sees every snapshot registered before the caller commits.
///
/// The drop's commit takes it right after the fork-source lock, before it
/// touches the row, so [`retained_full_snapshot`]'s answer still holds at
/// `COMMIT`. A missing row locks nothing.
///
/// It's [`crate::row_locks::lock_exists`] under the name of what the drop
/// needs from it. The same lock also holds off inserts into every other
/// table that references the row, such as port exposures and sessions, until
/// the commit ends; the commit runs no I/O, so that's brief.
pub async fn hold_snapshot_registration<C>(
    conn: &mut C,
    sandbox_id: SandboxId,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    crate::row_locks::lock_exists(conn, sandbox_id).await?;
    Ok(())
}

/// The full snapshot a dropped row retains: the newest ready snapshot of
/// `pinned_artifact_id` with an attached location, in retention's
/// `(timestamp, id)` order, provided it's still the sandbox's newest full
/// snapshot by the rule eligibility applies ([`newest_full_snapshot`]).
///
/// Once the row is pinned to a disk, the full artifact is no longer a live
/// restore source, and retention's keep-N floor ranks full snapshots across
/// the whole sandbox. A backup registered while the drop copied can outrank
/// the one eligibility read: a retried backup of the same pin is fine, and
/// this returns it, but a full snapshot of another artifact would leave the
/// retained one to be pruned. So the drop reads this in its commit, after
/// [`hold_snapshot_registration`], and
/// refuses with [`MemoryDropRefusal::NewerFullSnapshot`] in that case, or
/// [`MemoryDropRefusal::NoDurableCopy`] when no ready copy of the pin is left.
pub async fn retained_full_snapshot(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    pinned_artifact_id: LocalArtifactId,
) -> Result<Result<SnapshotId, MemoryDropRefusal>, DbError> {
    let newest = newest_full_snapshot();
    let query = sql!(format!(
        "SELECT sn.id,
                {newest} AS newest
           FROM snapshots sn
           JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
           JOIN sandboxes s ON s.id = sn.sandbox_id
          WHERE sn.sandbox_id = $1
            AND sn.local_artifact_id = $2
            AND sn.type = 'full'
            AND sn.state = 'ready'
            AND ssl.orphaned_at IS NULL
          ORDER BY sn.timestamp DESC, sn.id DESC
          LIMIT 1"
    ));
    let row: Option<(SnapshotId, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(query))
        .bind(sandbox_id)
        .bind(pinned_artifact_id)
        .fetch_optional(executor.into_sqlx())
        .await?;
    Ok(match row {
        Some((id, true)) => Ok(id),
        Some((_, false)) => Err(MemoryDropRefusal::NewerFullSnapshot),
        None => Err(MemoryDropRefusal::NoDurableCopy),
    })
}

/// `duration` in whole milliseconds for a SQL bind, saturating.
pub(super) fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests;
