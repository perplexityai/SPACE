//! A node's sandbox state publication, written to `sandbox_observed_states`.
//! Each write is fenced on placement: it accepts a sandbox only when the row
//! is gone or places the sandbox on the publishing node, through the Direct
//! route identity's node when there is one, else the row's active node.
//!
//! These are observed projections, not transitions. Each verb runs on the
//! executor its caller passes; internal-api-server runs them inside its
//! publication transaction and keeps everything around them.

use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use serde::Serialize;
use sqlx::types::{Json, JsonValue};

use crate::observed_states::{
    FACET_SANDBOX_INVENTORY, SANDBOX_GUEST_EXECUTION_KEY, publish_carries_execution,
};

const CONFIRMATION_REFRESH: Duration = Duration::from_mins(1);

#[cfg(test)]
mod tests;

/// One sandbox whose publication was degraded to a status alone, as
/// [`write_degraded_observed_states`] writes it. It is bound as one element
/// of a JSON array, serialized `{"sandbox_id", "status"}` in field order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DegradedObservedState {
    pub sandbox_id: SandboxId,
    /// Serialized as JSON `null` when absent, which keeps a stored status on
    /// the same node.
    pub status: Option<String>,
}

/// Observed projection: records the status of sandboxes whose publication
/// was degraded to a status alone, and returns the ids it wrote.
///
/// A sandbox not placed on `node_id` is skipped. Execution fields are cleared
/// because a degraded publication doesn't carry them; a row already on
/// `node_id` keeps its other non-execution columns (and its status when the
/// published one is NULL), while a row moving from another node resets them.
/// Does not refresh usable guest confirmation in `node_facet_observed_status`,
/// and clears a stored confirmation whose status no longer matches.
pub async fn write_degraded_observed_states(
    executor: impl Executor<'_>,
    node_id: NodeId,
    states: &[DegradedObservedState],
) -> Result<Vec<SandboxId>, DbError> {
    Ok(sqlx::query_scalar::<_, SandboxId>(sql!(
        "WITH input AS (
                 SELECT *
                 FROM jsonb_to_recordset($2::jsonb) AS input(
                     sandbox_id UUID,
                     status TEXT
                 )
             ),
             publishable AS (
                 SELECT input.*
                 FROM input
                 LEFT JOIN sandboxes s ON s.id = input.sandbox_id
                 LEFT JOIN sandbox_direct_route_identities direct_route
                   ON direct_route.sandbox_id = s.id
                 WHERE s.id IS NULL
                    OR COALESCE(direct_route.current_node_id, s.active_node_id) = $1
             ),
             cleared_guest_execution AS (
                 UPDATE node_facet_observed_status nfos
                 SET observed_payload = COALESCE(nfos.observed_payload, '{}'::JSONB) - $4::TEXT,
                     updated_at = NOW()
                 FROM publishable
                 WHERE nfos.node_id = $1
                   AND nfos.facet = $3
                   AND nfos.element = publishable.sandbox_id::TEXT
                   AND publishable.status IS NOT NULL
                   AND nfos.observed_payload -> $4::TEXT IS NOT NULL
                   AND nfos.observed_payload -> $4::TEXT ->> 'status' IS DISTINCT FROM publishable.status
             )
             INSERT INTO sandbox_observed_states (
                 sandbox_id, node_id, status, snapshots_enabled,
                 missing_publish_count, observed_at, updated_at
             )
             SELECT sandbox_id, $1, status, FALSE, 0, NOW(), NOW()
             FROM publishable
             ON CONFLICT (sandbox_id) DO UPDATE
             SET node_id = EXCLUDED.node_id,
                 status = CASE
                     WHEN sandbox_observed_states.node_id = EXCLUDED.node_id
                         THEN COALESCE(EXCLUDED.status, sandbox_observed_states.status)
                     ELSE EXCLUDED.status
                 END,
                 runtime = NULL,
                 spaced_version = NULL,
                 runtime_version = NULL,
                 guest_os = NULL,
                 guest_arch = NULL,
                 state_format_name = NULL,
                 state_format_version = NULL,
                 execution_metadata = NULL,
                 pid = CASE WHEN sandbox_observed_states.node_id = EXCLUDED.node_id THEN sandbox_observed_states.pid END,
                 namespace = CASE WHEN sandbox_observed_states.node_id = EXCLUDED.node_id THEN sandbox_observed_states.namespace END,
                 uptime = CASE WHEN sandbox_observed_states.node_id = EXCLUDED.node_id THEN sandbox_observed_states.uptime END,
                 sandbox_owner = CASE WHEN sandbox_observed_states.node_id = EXCLUDED.node_id THEN sandbox_observed_states.sandbox_owner END,
                 sandbox_user = CASE WHEN sandbox_observed_states.node_id = EXCLUDED.node_id THEN sandbox_observed_states.sandbox_user END,
                 image_hash = CASE WHEN sandbox_observed_states.node_id = EXCLUDED.node_id THEN sandbox_observed_states.image_hash END,
                 snapshots_enabled = CASE
                     WHEN sandbox_observed_states.node_id = EXCLUDED.node_id
                         THEN sandbox_observed_states.snapshots_enabled
                     ELSE FALSE
                 END,
                 template = CASE WHEN sandbox_observed_states.node_id = EXCLUDED.node_id THEN sandbox_observed_states.template END,
                 pool_template = CASE WHEN sandbox_observed_states.node_id = EXCLUDED.node_id THEN sandbox_observed_states.pool_template END,
                 failure_reason = CASE WHEN sandbox_observed_states.node_id = EXCLUDED.node_id THEN sandbox_observed_states.failure_reason END,
                 observed_created_at = CASE WHEN sandbox_observed_states.node_id = EXCLUDED.node_id THEN sandbox_observed_states.observed_created_at END,
                 network_tx_bytes = CASE WHEN sandbox_observed_states.node_id = EXCLUDED.node_id THEN sandbox_observed_states.network_tx_bytes END,
                 network_rx_bytes = CASE WHEN sandbox_observed_states.node_id = EXCLUDED.node_id THEN sandbox_observed_states.network_rx_bytes END,
                 disk_usage_bytes = CASE WHEN sandbox_observed_states.node_id = EXCLUDED.node_id THEN sandbox_observed_states.disk_usage_bytes END,
                 auto_lifecycle_authority = CASE WHEN sandbox_observed_states.node_id = EXCLUDED.node_id THEN sandbox_observed_states.auto_lifecycle_authority END,
                 network_policy_authority = CASE WHEN sandbox_observed_states.node_id = EXCLUDED.node_id THEN sandbox_observed_states.network_policy_authority END,
                 missing_publish_count = 0,
                 observed_at = EXCLUDED.observed_at,
                 updated_at = NOW()
             RETURNING sandbox_id"
    ))
    .bind(node_id)
    .bind(Json(states))
    .bind(FACET_SANDBOX_INVENTORY)
    .bind(SANDBOX_GUEST_EXECUTION_KEY)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// One sandbox's published observation, as [`write_published_observed_states`]
/// writes it.
#[derive(Debug, Clone, Copy)]
pub struct PublishedObservedState<'a> {
    pub sandbox_id: SandboxId,
    pub status: Option<&'a str>,
    /// An RFC 3339 timestamp, cast by the statement.
    pub state_changed_at: Option<&'a str>,
    pub template: Option<&'a str>,
    pub runtime: Option<&'a str>,
    pub spaced_version: Option<&'a str>,
    pub runtime_version: Option<&'a str>,
    pub guest_os: Option<&'a str>,
    pub guest_arch: Option<&'a str>,
    pub state_format_name: Option<&'a str>,
    pub state_format_version: Option<&'a str>,
    /// Written as SQL NULL when absent or JSON `null`.
    pub execution_metadata: Option<&'a JsonValue>,
    pub pid: Option<i32>,
    pub namespace: Option<&'a str>,
    pub uptime: Option<&'a str>,
    pub sandbox_owner: Option<&'a str>,
    pub sandbox_user: Option<&'a str>,
    pub image_hash: Option<&'a str>,
    pub snapshots_enabled: bool,
    pub pool_template: Option<&'a str>,
    pub failure_reason: Option<&'a str>,
    pub observed_created_at: Option<&'a str>,
    pub network_tx_bytes: Option<i64>,
    pub network_rx_bytes: Option<i64>,
    pub disk_usage_bytes: Option<i64>,
    pub auto_lifecycle_authority: Option<&'a str>,
    pub execution_generation: Option<i64>,
    pub pod_uid: Option<&'a str>,
}

/// What [`write_published_observed_states`] did with one accepted sandbox.
#[derive(Debug, sqlx::FromRow)]
pub struct AcceptedSandboxPublishRow {
    pub sandbox_id: SandboxId,
    pub assigned_to_node: bool,
    pub inserted: bool,
    pub updated: bool,
    pub first_seen: bool,
    pub published_status: Option<String>,
    pub state_changed_at: Option<time::OffsetDateTime>,
    pub status_changed: bool,
}

/// Observed projection: applies `node_id`'s published observations, writing
/// only the `sandbox_observed_states` rows that differ from what is stored,
/// refreshing usable guest confirmation in `node_facet_observed_status`, and
/// returning one row per accepted sandbox (one placed on `node_id`, or with no
/// `sandboxes` row).
///
/// Usable reports (`status` present, execution evidence on live rows, and
/// matching active `(generation, pod_uid)` on Kubernetes) record and bound-refresh
/// `guest_execution` in `node_facet_observed_status`; reports carrying an
/// execution identity from a retired Kubernetes pod are skipped rather than
/// accepted, leaving the active execution's stored observation and snapshot
/// inventory untouched. A published NULL disk usage keeps the stored value, and
/// a write resets the missing-publish count.
pub async fn write_published_observed_states(
    executor: impl Executor<'_>,
    node_id: NodeId,
    rows: &[PublishedObservedState<'_>],
) -> Result<Vec<AcceptedSandboxPublishRow>, DbError> {
    // Typed arrays avoid decoding the entire publication JSON for this hot write.
    static WRITE_PUBLISHED: LazyLock<String> = LazyLock::new(|| {
        sql!(format!(
            "WITH input AS (
             SELECT input.sandbox_id,
                    input.status,
                    input.state_changed_at::TIMESTAMPTZ AS state_changed_at,
                    input.template,
                    input.runtime,
                    input.spaced_version,
                    input.runtime_version,
                    input.guest_os,
                    input.guest_arch,
                    input.state_format_name,
                    input.state_format_version,
                    input.execution_metadata,
                    input.pid,
                    input.namespace,
                    input.uptime,
                    input.sandbox_owner,
                    input.sandbox_user,
                    input.image_hash,
                    input.snapshots_enabled,
                    input.pool_template,
                    input.failure_reason,
                    input.observed_created_at,
                    input.network_tx_bytes,
                    input.network_rx_bytes,
                    input.disk_usage_bytes,
                    input.auto_lifecycle_authority,
                    input.execution_generation,
                    NULLIF(BTRIM(input.pod_uid), '') AS pod_uid,
                    input.is_terminal_status
             FROM UNNEST(
                 $2::UUID[],
                 $3::TEXT[],
                 $4::TEXT[],
                 $5::TEXT[],
                 $6::TEXT[],
                 $7::TEXT[],
                 $8::TEXT[],
                 $9::TEXT[],
                 $10::TEXT[],
                 $11::TEXT[],
                 $12::TEXT[],
                 $13::JSONB[],
                 $14::INTEGER[],
                 $15::TEXT[],
                 $16::TEXT[],
                 $17::TEXT[],
                 $18::TEXT[],
                 $19::TEXT[],
                 $20::BOOLEAN[],
                 $21::TEXT[],
                 $22::TEXT[],
                 $23::TEXT[],
                 $24::BIGINT[],
                 $25::BIGINT[],
                 $26::BIGINT[],
                 $27::TEXT[],
                 $28::BIGINT[],
                 $29::TEXT[],
                 $34::BOOLEAN[]
             ) AS input(
                 sandbox_id,
                 status,
                 state_changed_at,
                 template,
                 runtime,
                 spaced_version,
                 runtime_version,
                 guest_os,
                 guest_arch,
                 state_format_name,
                 state_format_version,
                 execution_metadata,
                 pid,
                 namespace,
                 uptime,
                 sandbox_owner,
                 sandbox_user,
                 image_hash,
                 snapshots_enabled,
                 pool_template,
                 failure_reason,
                 observed_created_at,
                 network_tx_bytes,
                 network_rx_bytes,
                 disk_usage_bytes,
                 auto_lifecycle_authority,
                 execution_generation,
                 pod_uid,
                 is_terminal_status
             )
         ),
         publishable AS (
             SELECT input.*,
                    s.id IS NOT NULL AS assigned_to_node,
                    CASE WHEN s.id IS NOT NULL
                              AND input.status IS NOT NULL
                              AND (input.is_terminal_status OR {0})
                              AND (s.managed_by <> $30
                                  OR (cur.id IS NULL AND input.is_terminal_status)
                                  OR (cur.id IS NOT NULL AND cur.terminated_at IS NULL
                                      AND NULLIF(BTRIM(cur.pod_uid), '') IS NOT NULL
                                      AND input.execution_generation = cur.generation
                                      AND input.pod_uid = cur.pod_uid))
                         THEN jsonb_strip_nulls(jsonb_build_object(
                             'status', input.status,
                             'execution_generation', CASE WHEN s.managed_by = $30 AND cur.id IS NOT NULL THEN cur.generation END,
                             'pod_uid', CASE WHEN s.managed_by = $30 AND cur.id IS NOT NULL THEN NULLIF(BTRIM(cur.pod_uid), '') END
                         ))
                    END AS guest_execution,
                    prior_nfos.observed_payload -> $33::TEXT AS prior_guest_execution,
                    prior_nfos.observed_at AS prior_confirmed_at,
                    GREATEST(
                        s.lifecycle_changed_at,
                        CASE WHEN s.managed_by = $30 THEN cur.created_at END
                    ) AS confirm_floor
             FROM input
             LEFT JOIN sandboxes s ON s.id = input.sandbox_id
             LEFT JOIN sandbox_direct_route_identities direct_route
               ON direct_route.sandbox_id = s.id
             LEFT JOIN sandbox_k8s_executions cur
               ON s.managed_by = $30 AND cur.sandbox_id = s.id AND cur.active
             LEFT JOIN node_facet_observed_status prior_nfos
               ON prior_nfos.node_id = $1 AND prior_nfos.facet = $32 AND prior_nfos.element = input.sandbox_id::TEXT
             WHERE s.id IS NULL
                OR (COALESCE(direct_route.current_node_id, s.active_node_id) = $1
                    AND NOT (s.managed_by = $30 AND (
                        (cur.id IS NULL AND (input.execution_generation IS NOT NULL OR input.pod_uid IS NOT NULL)
                         AND NOT input.is_terminal_status)
                        OR (cur.id IS NOT NULL AND (
                            (input.execution_generation IS NOT NULL AND cur.generation <> input.execution_generation)
                            OR (input.pod_uid IS NOT NULL AND NULLIF(BTRIM(cur.pod_uid), '') IS NOT NULL AND cur.pod_uid <> input.pod_uid)
                        ))
                    )))
         ),
         observed_current AS MATERIALIZED (
             SELECT sos.*
             FROM sandbox_observed_states sos
             JOIN publishable ON publishable.sandbox_id = sos.sandbox_id
         ),
         existing AS (
             SELECT DISTINCT sandbox_id
             FROM observed_current
             WHERE node_id = $1
         ),
         changed_or_missing AS MATERIALIZED (
             SELECT publishable.*
             FROM publishable
             LEFT JOIN observed_current ON observed_current.sandbox_id = publishable.sandbox_id
             WHERE observed_current.sandbox_id IS NULL
                OR (observed_current.node_id,
                 observed_current.status,
                 observed_current.runtime,
                 observed_current.spaced_version,
                 observed_current.runtime_version,
                 observed_current.guest_os,
                 observed_current.guest_arch,
                 observed_current.state_format_name,
                 observed_current.state_format_version,
                 observed_current.execution_metadata,
                 observed_current.pid,
                 observed_current.namespace,
                 observed_current.uptime,
                 observed_current.sandbox_owner,
                 observed_current.sandbox_user,
                 observed_current.image_hash,
                 observed_current.snapshots_enabled,
                 observed_current.template,
                 observed_current.pool_template,
                 observed_current.failure_reason,
                 observed_current.observed_created_at,
                 observed_current.network_tx_bytes,
                 observed_current.network_rx_bytes,
                 observed_current.disk_usage_bytes,
                 observed_current.auto_lifecycle_authority,
                 observed_current.missing_publish_count) IS DISTINCT FROM ($1,
                 publishable.status,
                 publishable.runtime,
                 publishable.spaced_version,
                 publishable.runtime_version,
                 publishable.guest_os,
                 publishable.guest_arch,
                 publishable.state_format_name,
                 publishable.state_format_version,
                 publishable.execution_metadata,
                 publishable.pid,
                 publishable.namespace,
                 publishable.uptime,
                 publishable.sandbox_owner,
                 publishable.sandbox_user,
                 publishable.image_hash,
                 COALESCE(publishable.snapshots_enabled, FALSE),
                 publishable.template,
                 publishable.pool_template,
                 publishable.failure_reason,
                 publishable.observed_created_at,
                 publishable.network_tx_bytes,
                 publishable.network_rx_bytes,
                 COALESCE(publishable.disk_usage_bytes, observed_current.disk_usage_bytes),
                 publishable.auto_lifecycle_authority,
                 0)
         ),
         guest_execution_recorded AS (
             INSERT INTO node_facet_observed_status (node_id, facet, element, observed_payload, observed_at, updated_at)
             SELECT $1, $32, publishable.sandbox_id::TEXT,
                    CASE WHEN publishable.guest_execution IS NOT NULL THEN jsonb_build_object($33::TEXT, publishable.guest_execution) ELSE '{{}}'::JSONB END,
                    NOW(), NOW()
             FROM publishable
             WHERE (publishable.guest_execution IS NOT NULL AND (
                       publishable.prior_guest_execution IS DISTINCT FROM publishable.guest_execution
                       OR publishable.prior_confirmed_at IS NULL
                       OR publishable.prior_confirmed_at <= NOW() - make_interval(secs => $31::DOUBLE PRECISION)
                       OR (publishable.confirm_floor IS NOT NULL AND publishable.prior_confirmed_at < publishable.confirm_floor)
                   ))
                OR (publishable.guest_execution IS NULL AND publishable.prior_guest_execution IS NOT NULL)
             ON CONFLICT (node_id, facet, element) DO UPDATE
             SET observed_payload = (COALESCE(node_facet_observed_status.observed_payload, '{{}}'::JSONB) - $33::TEXT) || EXCLUDED.observed_payload,
                 observed_at = CASE WHEN EXCLUDED.observed_payload ? $33::TEXT THEN EXCLUDED.observed_at ELSE node_facet_observed_status.observed_at END,
                 updated_at = NOW()
         ),
         upserted AS (
             INSERT INTO sandbox_observed_states (
                 sandbox_id, node_id, status, runtime, spaced_version, runtime_version, guest_os, guest_arch,
                 state_format_name, state_format_version, execution_metadata, pid, namespace, uptime,
                 sandbox_owner, sandbox_user, image_hash,
                 snapshots_enabled, template, pool_template, failure_reason,
                 observed_created_at, network_tx_bytes, network_rx_bytes, disk_usage_bytes,
                 auto_lifecycle_authority,
                 missing_publish_count, observed_at, updated_at
             )
             SELECT
                 changed_or_missing.sandbox_id,
                 $1,
                status,
                runtime,
                spaced_version,
                runtime_version,
                 guest_os,
                 guest_arch,
                 state_format_name,
                 state_format_version,
                 execution_metadata,
                 pid,
                 namespace,
                 uptime,
                 sandbox_owner,
                 sandbox_user,
                 image_hash,
                 COALESCE(snapshots_enabled, FALSE),
                 template,
                 pool_template,
                 failure_reason,
                 observed_created_at,
                network_tx_bytes,
                network_rx_bytes,
                disk_usage_bytes,
                auto_lifecycle_authority,
                0,
                NOW(),
                NOW()
             FROM changed_or_missing
             ON CONFLICT (sandbox_id) DO UPDATE
             SET node_id = EXCLUDED.node_id,
                 status = EXCLUDED.status,
                 runtime = EXCLUDED.runtime,
                 spaced_version = EXCLUDED.spaced_version,
                 runtime_version = EXCLUDED.runtime_version,
                 guest_os = EXCLUDED.guest_os,
                 guest_arch = EXCLUDED.guest_arch,
                 state_format_name = EXCLUDED.state_format_name,
                 state_format_version = EXCLUDED.state_format_version,
                 execution_metadata = EXCLUDED.execution_metadata,
                 pid = EXCLUDED.pid,
                 namespace = EXCLUDED.namespace,
                 uptime = EXCLUDED.uptime,
                 sandbox_owner = EXCLUDED.sandbox_owner,
                 sandbox_user = EXCLUDED.sandbox_user,
                 image_hash = EXCLUDED.image_hash,
                 snapshots_enabled = EXCLUDED.snapshots_enabled,
                 template = EXCLUDED.template,
                 pool_template = EXCLUDED.pool_template,
                 failure_reason = EXCLUDED.failure_reason,
                 observed_created_at = EXCLUDED.observed_created_at,
                 network_tx_bytes = EXCLUDED.network_tx_bytes,
                 network_rx_bytes = EXCLUDED.network_rx_bytes,
                 disk_usage_bytes = COALESCE(
                     EXCLUDED.disk_usage_bytes,
                     sandbox_observed_states.disk_usage_bytes
                 ),
                 auto_lifecycle_authority = EXCLUDED.auto_lifecycle_authority,
                 missing_publish_count = 0,
                 observed_at = EXCLUDED.observed_at,
                 updated_at = NOW()
            WHERE (sandbox_observed_states.node_id,
                 sandbox_observed_states.status,
                 sandbox_observed_states.runtime,
                 sandbox_observed_states.spaced_version,
                 sandbox_observed_states.runtime_version,
                 sandbox_observed_states.guest_os,
                 sandbox_observed_states.guest_arch,
                 sandbox_observed_states.state_format_name,
                 sandbox_observed_states.state_format_version,
                 sandbox_observed_states.execution_metadata,
                 sandbox_observed_states.pid,
                 sandbox_observed_states.namespace,
                 sandbox_observed_states.uptime,
                 sandbox_observed_states.sandbox_owner,
                 sandbox_observed_states.sandbox_user,
                 sandbox_observed_states.image_hash,
                 sandbox_observed_states.snapshots_enabled,
                 sandbox_observed_states.template,
                 sandbox_observed_states.pool_template,
                 sandbox_observed_states.failure_reason,
                 sandbox_observed_states.observed_created_at,
                 sandbox_observed_states.network_tx_bytes,
                 sandbox_observed_states.network_rx_bytes,
                 sandbox_observed_states.disk_usage_bytes,
                 sandbox_observed_states.auto_lifecycle_authority,
                 sandbox_observed_states.missing_publish_count) IS DISTINCT FROM (EXCLUDED.node_id,
                 EXCLUDED.status,
                 EXCLUDED.runtime,
                 EXCLUDED.spaced_version,
                 EXCLUDED.runtime_version,
                 EXCLUDED.guest_os,
                 EXCLUDED.guest_arch,
                 EXCLUDED.state_format_name,
                 EXCLUDED.state_format_version,
                 EXCLUDED.execution_metadata,
                 EXCLUDED.pid,
                 EXCLUDED.namespace,
                 EXCLUDED.uptime,
                 EXCLUDED.sandbox_owner,
                 EXCLUDED.sandbox_user,
                 EXCLUDED.image_hash,
                 EXCLUDED.snapshots_enabled,
                 EXCLUDED.template,
                 EXCLUDED.pool_template,
                 EXCLUDED.failure_reason,
                 EXCLUDED.observed_created_at,
                 EXCLUDED.network_tx_bytes,
                 EXCLUDED.network_rx_bytes,
                 COALESCE(EXCLUDED.disk_usage_bytes, sandbox_observed_states.disk_usage_bytes),
                 EXCLUDED.auto_lifecycle_authority,
                 0)
            RETURNING sandbox_id, (xmax = 0) AS inserted
        )
         SELECT publishable.sandbox_id,
                publishable.assigned_to_node,
                COALESCE(upserted.inserted, FALSE) AS inserted,
                COALESCE(NOT upserted.inserted, FALSE) AS updated,
                NOT EXISTS (
                    SELECT 1
                    FROM existing
                    WHERE existing.sandbox_id = publishable.sandbox_id
                ) AS first_seen,
                publishable.status AS published_status,
                publishable.state_changed_at,
                observed_current.sandbox_id IS NULL
                    OR observed_current.status IS DISTINCT FROM publishable.status
                    AS status_changed
         FROM publishable
         LEFT JOIN upserted ON upserted.sandbox_id = publishable.sandbox_id
         LEFT JOIN observed_current ON observed_current.sandbox_id = publishable.sandbox_id",
            publish_carries_execution("input")
        ))
    });
    let query = sqlx::AssertSqlSafe(WRITE_PUBLISHED.as_str());
    macro_rules! col {
        ($field:ident) => {
            rows.iter().map(|row| row.$field).collect::<Vec<_>>()
        };
    }
    Ok(sqlx::query_as::<_, AcceptedSandboxPublishRow>(query)
        .bind(node_id)
        .bind(col!(sandbox_id))
        .bind(col!(status))
        .bind(col!(state_changed_at))
        .bind(col!(template))
        .bind(col!(runtime))
        .bind(col!(spaced_version))
        .bind(col!(runtime_version))
        .bind(col!(guest_os))
        .bind(col!(guest_arch))
        .bind(col!(state_format_name))
        .bind(col!(state_format_version))
        // jsonb_to_recordset treated both an absent value and JSON null as SQL NULL.
        .bind(
            rows.iter()
                .map(|row| row.execution_metadata.filter(|v| !v.is_null()).map(Json))
                .collect::<Vec<_>>(),
        )
        .bind(col!(pid))
        .bind(col!(namespace))
        .bind(col!(uptime))
        .bind(col!(sandbox_owner))
        .bind(col!(sandbox_user))
        .bind(col!(image_hash))
        .bind(col!(snapshots_enabled))
        .bind(col!(pool_template))
        .bind(col!(failure_reason))
        .bind(col!(observed_created_at))
        .bind(col!(network_tx_bytes))
        .bind(col!(network_rx_bytes))
        .bind(col!(disk_usage_bytes))
        .bind(col!(auto_lifecycle_authority))
        .bind(col!(execution_generation))
        .bind(col!(pod_uid))
        .bind(SubstrateKind::Kubernetes)
        .bind(CONFIRMATION_REFRESH.as_secs_f64())
        .bind(FACET_SANDBOX_INVENTORY)
        .bind(SANDBOX_GUEST_EXECUTION_KEY)
        .bind(
            rows.iter()
                .map(|row| {
                    row.status.is_some_and(|status| {
                        let status = status.trim();
                        status.eq_ignore_ascii_case("stopped")
                            || status.eq_ignore_ascii_case("failed")
                            || status.eq_ignore_ascii_case("deleted")
                    })
                })
                .collect::<Vec<_>>(),
        )
        .fetch_all(executor.into_sqlx())
        .await?)
}
