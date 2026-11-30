//! The stranded-sandbox census's reads: which nodes outside a drain may still
//! hold Kubernetes sandbox state, and, for the suspects among them, how many
//! sandboxes keyed on `active_node_id` would be stranded if the node is gone.
//!
//! The at-rest half keyed on `target_node_id` is the admin console's
//! `local_snapshots`, read through [`crate::admin_occupancy::fleet_occupancy`].

use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_portability::{
    current_disk_artifact_backup_ready, snapshot_durable_for_source_release,
};
use pplx_space_sandbox_residency::{
    ResidencyEvidence, occupies_node_predicate, resident_lifecycle,
};
use pplx_space_sql_locator::sql;

/// One node from [`node_residents`].
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct NodeResidentsRow {
    pub node_id: NodeId,
    /// Whether the `nodes` row still exists.
    pub node_row_exists: bool,
    /// The node's Kubernetes name, when the row and its `node_k8s` row exist.
    pub k8s_node_name: Option<String>,
    /// Every row the node may hold state for.
    pub residents: i64,
    /// The residents, plus only the suspends and uploads from within the
    /// window.
    pub recent_residents: i64,
}

/// `$1` = [`SubstrateKind::Kubernetes`], `$2` = the at-rest window in
/// seconds.
///
/// Three populations, each keyed on the column that names its node:
///
/// - residents by `active_node_id`, in [`resident_lifecycle`] or `stopped`;
/// - `suspended` rows by `target_node_id`. A suspend clears `active_node_id`
///   and leaves the source in `target_node_id`, which is where
///   `admin_occupancy` and the drain gate look for a local snapshot;
/// - in-flight full uploads by `source_node_id`, the admin console's other
///   local-snapshot source.
static NODE_RESIDENTS: LazyLock<String> = LazyLock::new(|| {
    let resident = resident_lifecycle("s");
    sql!(
        format!(
            "WITH held AS (
                 SELECT s.active_node_id AS node_id, TRUE AS recent
                   FROM sandboxes s
                  WHERE s.managed_by = $1
                    AND s.active_node_id IS NOT NULL
                    AND ({resident} OR s.lifecycle = 'stopped')
                 UNION ALL
                 SELECT s.target_node_id,
                        s.lifecycle_changed_at
                            >= NOW() - make_interval(secs => $2::DOUBLE PRECISION)
                   FROM sandboxes s
                  WHERE s.managed_by = $1
                    AND s.target_node_id IS NOT NULL
                    AND s.lifecycle = 'suspended'
                 UNION ALL
                 SELECT sn.source_node_id,
                        COALESCE(sn.last_attempt_at, sn.timestamp)
                            >= NOW() - make_interval(secs => $2::DOUBLE PRECISION)
                   FROM snapshots sn
                   JOIN sandboxes s ON s.id = sn.sandbox_id
                  WHERE sn.type = 'full'
                    AND sn.state = 'creating'
                    AND sn.source_node_id IS NOT NULL
                    AND s.managed_by = $1
             )
             SELECT h.node_id,
                    n.id IS NOT NULL AS node_row_exists,
                    nk.k8s_node_name,
                    COUNT(*) AS residents,
                    COUNT(*) FILTER (WHERE h.recent) AS recent_residents
               FROM held h
               LEFT JOIN nodes n ON n.id = h.node_id
               LEFT JOIN node_k8s nk ON nk.node_id = n.id
              WHERE n.id IS NULL OR (n.managed_by = $1 AND n.drain_phase IS NULL)
              GROUP BY h.node_id, n.id, nk.k8s_node_name
              ORDER BY h.node_id"
        )
        .as_str()
    )
});

/// The census's cheap first pass: per node outside a drain, including nodes
/// whose row is gone, how many Kubernetes sandboxes it may still hold state
/// for, ordered by node id.
///
/// `recent_residents` counts the residents plus only the suspends and
/// uploads from within `at_rest_window`: the suspend's
/// `lifecycle_changed_at`, the upload's heartbeat. `target_node_id` has no
/// foreign key and nothing clears it, so most suspended rows name nodes
/// deleted long ago, nearly all of them durable. The census uses
/// `recent_residents` for a deleted node it didn't see deleted, so those
/// nodes don't become suspects every tick.
///
/// The count is an upper bound with no durability check, only used to skip
/// nodes holding nothing; [`active_node_counts`] and the admin console's
/// local snapshots apply the real definitions. Drain phases are excluded
/// because `node_drain` and `drained_node_terminator` own those residents.
pub async fn node_residents(
    executor: impl Executor<'_>,
    at_rest_window: Duration,
) -> Result<Vec<NodeResidentsRow>, DbError> {
    Ok(sqlx::query_as(sqlx::AssertSqlSafe(NODE_RESIDENTS.as_str()))
        .bind(SubstrateKind::Kubernetes)
        .bind(at_rest_window.as_secs_f64())
        .fetch_all(executor.into_sqlx())
        .await?)
}

/// One suspect node from [`active_node_counts`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, sqlx::FromRow)]
pub struct ActiveNodeCounts {
    #[sqlx(rename = "active_node_id")]
    pub node_id: NodeId,
    /// Residents whose state lived only on the node.
    pub running: i64,
    /// `stopped` residents whose pinned disk artifact has no ready backup.
    pub stopped_without_copy: i64,
}

/// `$1` = [`SubstrateKind::Kubernetes`], `$2` = suspect node ids.
fn active_node_counts_query(residency: ResidencyEvidence) -> String {
    let resident = resident_lifecycle("s");
    let occupies = occupies_node_predicate("s", "s.active_node_id", residency);
    let durable = current_disk_artifact_backup_ready("s");
    let upload_durable = snapshot_durable_for_source_release("s");
    sql!(
        format!(
            "SELECT s.active_node_id,
                    COUNT(*) FILTER (
                        WHERE {resident} AND {occupies}
                          -- Classify each sandbox once per node: the admin
                          -- console's local snapshots, the other half of the
                          -- second pass, already count a resident whose
                          -- current-placement full upload from this node is in
                          -- flight with no durable copy.
                          AND NOT CASE
                              WHEN EXISTS (
                                  SELECT 1
                                    FROM snapshots up
                                   WHERE up.sandbox_id = s.id
                                     AND up.source_node_id = s.active_node_id
                                     AND up.type = 'full'
                                     AND up.state = 'creating'
                                     AND (s.placement_changed_at IS NULL
                                          OR up.timestamp >= s.placement_changed_at)
                              ) THEN NOT {upload_durable}
                              ELSE FALSE
                          END
                    ) AS running,
                    COUNT(*) FILTER (
                        WHERE s.lifecycle = 'stopped' AND NOT {durable}
                    ) AS stopped_without_copy
               FROM sandboxes s
              WHERE s.managed_by = $1
                AND s.active_node_id = ANY($2::UUID[])
                AND ({resident} OR s.lifecycle = 'stopped')
              GROUP BY s.active_node_id"
        )
        .as_str()
    )
}

static ACTIVE_NODE_COUNTS: LazyLock<String> =
    LazyLock::new(|| active_node_counts_query(ResidencyEvidence::LifecycleOnly));
static ACTIVE_NODE_COUNTS_CENSUS_AWARE: LazyLock<String> =
    LazyLock::new(|| active_node_counts_query(ResidencyEvidence::NodeCensusAware));

/// The half of the census's second pass keyed on `active_node_id`, under
/// `residency`, for the suspect `node_ids`:
///
/// - `running`: the drain gate's residents, [`resident_lifecycle`] and
///   [`occupies_node_predicate`], whose state lived only on the node, minus
///   those the admin console's local snapshots already count: a resident
///   (say `suspending`) with a current-placement full upload from this node
///   in flight and no durable copy ([`snapshot_durable_for_source_release`]);
/// - `stopped_without_copy`: `stopped` residents whose pinned disk artifact
///   has no ready backup ([`current_disk_artifact_backup_ready`], the proof
///   a stopped evacuation releases its node on). A stopped sandbox keeps its
///   filesystem on the node, and neither the resident include-list nor the
///   admin console's local snapshots count it. A full suspend snapshot is
///   not a copy of it: the rootfs moved on after the wake.
///
/// A node with neither has no row.
pub async fn active_node_counts(
    executor: impl Executor<'_>,
    node_ids: &[NodeId],
    residency: ResidencyEvidence,
) -> Result<Vec<ActiveNodeCounts>, DbError> {
    let statement = match residency {
        ResidencyEvidence::LifecycleOnly => ACTIVE_NODE_COUNTS.as_str(),
        ResidencyEvidence::NodeCensusAware => ACTIVE_NODE_COUNTS_CENSUS_AWARE.as_str(),
    };
    Ok(sqlx::query_as(sqlx::AssertSqlSafe(statement))
        .bind(SubstrateKind::Kubernetes)
        .bind(node_ids)
        .fetch_all(executor.into_sqlx())
        .await?)
}
