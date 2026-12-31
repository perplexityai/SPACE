//! Writes of an owner's requested settings onto `sandboxes`: the network
//! policy override and the snapshot opt-in. Each records what the caller
//! asked for; the node converges on it through the reconcile the caller
//! enqueues in the same transaction.
//!
//! The caller owns the transaction and reconcile enqueue.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use sqlx::types::JsonValue;

/// SQL NULL means unknown provenance. A known document with no tenant
/// policy inherits the template; a replacement never follows its revisions.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct NetworkSources {
    pub tenant: Option<pplx_space_net_common::NetworkPolicyV1>,
    pub template_revision: Option<i64>,
    pub profile_revisions: std::collections::BTreeMap<String, String>,
    pub generation: i64,
}

#[derive(sqlx::FromRow)]
pub struct PolicyDependency {
    pub id: SandboxId,
    pub egress_profiles: Vec<String>,
    pub sources: Option<sqlx::types::Json<NetworkSources>>,
    pub network_policy_generation: i64,
}

#[derive(sqlx::FromRow)]
pub struct ActivationPolicy {
    pub lifecycle: sqlx::types::Json<pplx_space_auto_lifecycle::AutoLifecyclePolicy>,
    pub current: bool,
    pub required_generation: Option<i64>,
}

/// Read the source fence and lifecycle in one snapshot. A missing definition
/// matches only after refresh has removed its effective contribution.
pub async fn activation_policy(
    executor: impl Executor<'_>,
    id: SandboxId,
    revisions: &std::collections::BTreeMap<String, String>,
) -> Result<Option<ActivationPolicy>, DbError> {
    Ok(sqlx::query_as(sql!(
        "SELECT s.auto_lifecycle_json AS lifecycle,
            CASE WHEN s.network_policy_sources IS NULL THEN cardinality(s.egress_profiles) = 0
                ELSE COALESCE((s.network_policy_sources->>'generation')::bigint = s.network_policy_generation
                AND (s.network_policy_sources->'tenant' <> 'null'::jsonb
                    OR s.network_policy_override_json IS NULL
                    OR (s.network_policy_sources->>'template_revision')::bigint = t.network_policy_generation)
                AND NOT EXISTS (SELECT 1 FROM unnest(s.egress_profiles) AS selected(name)
                    WHERE s.network_policy_sources->'profile_revisions'->>selected.name
                        IS DISTINCT FROM $2::jsonb->>selected.name), false) END AS current,
            CASE WHEN cardinality(s.egress_profiles) > 0 OR
                (s.network_policy_sources->'tenant' = 'null'::jsonb AND s.network_policy_override_json IS NOT NULL)
                THEN s.network_policy_generation END AS required_generation
         FROM sandboxes s LEFT JOIN templates t ON t.name = s.template_id WHERE s.id = $1"
    )).bind(id).bind(sqlx::types::Json(revisions)).fetch_optional(executor.into_sqlx()).await?)
}

/// A fork freezes the same generation that supplied its other source fields.
pub async fn fork_sources(
    executor: impl Executor<'_>,
    id: SandboxId,
    generation: i64,
    managed_by: &str,
) -> Result<Option<NetworkSources>, DbError> {
    Ok(
        sqlx::query_scalar::<_, Option<sqlx::types::Json<NetworkSources>>>(sql!(
            "SELECT network_policy_sources FROM sandboxes
         WHERE id = $1 AND network_policy_generation = $2 AND managed_by = $3
           AND (network_policy_sources IS NULL OR (network_policy_sources->>'generation')::bigint = $2)"
        ))
        .bind(id)
        .bind(generation)
        .bind(managed_by)
        .fetch_one(executor.into_sqlx())
        .await?
        .map(|value| value.0),
    )
}

/// Backfill only provable inheritance, at most one page per pass. A missing
/// operator definition is not a new revision. Never infer an owner's base
/// from materialized rules or rewrite it while another writer holds the row.
pub async fn policy_dependencies(
    executor: impl Executor<'_>,
    after: Option<SandboxId>,
    revisions: &std::collections::BTreeMap<String, String>,
    managed_by: &str,
) -> Result<Vec<PolicyDependency>, DbError> {
    Ok(sqlx::query_as(sql!(
        "WITH inherited AS (
            SELECT s.id, t.network_policy_generation AS revision
            FROM sandboxes s JOIN templates t ON s.template_id = t.name
            WHERE s.managed_by = $3 AND s.network_policy_override_json IS NULL AND s.network_policy_sources IS NULL
              AND cardinality(s.egress_profiles) = 0
            ORDER BY s.id LIMIT 100 FOR UPDATE OF s SKIP LOCKED
         ), backfill AS (
            UPDATE sandboxes s SET network_policy_sources = jsonb_build_object(
                'tenant', NULL, 'template_revision', i.revision,
                'generation', s.network_policy_generation, 'profile_revisions', '{}'::jsonb)
            FROM inherited i WHERE s.id = i.id AND s.managed_by = $3
         )
         SELECT s.id, s.egress_profiles, s.network_policy_sources AS sources,
                s.network_policy_generation
         FROM sandboxes s LEFT JOIN templates t ON t.name = s.template_id
         WHERE s.managed_by = $3 AND ($1::uuid IS NULL OR s.id > $1)
           AND s.network_policy_sources IS NOT NULL
           AND (EXISTS (SELECT 1 FROM unnest(s.egress_profiles) AS selected(name)
                 WHERE s.network_policy_sources->'profile_revisions'->>selected.name
                       IS DISTINCT FROM $2::jsonb->>selected.name)
                OR
                (s.network_policy_sources->'tenant' = 'null'::jsonb
                 AND s.network_policy_override_json IS NOT NULL
                 AND (s.network_policy_sources->>'template_revision')::bigint
                       IS DISTINCT FROM t.network_policy_generation))
         ORDER BY s.id LIMIT 100"
    ))
    .bind(after)
    .bind(sqlx::types::Json(revisions))
    .bind(managed_by)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// **Intent.** Replace the sandbox's network policy override
/// (`policy_override_json`, `None` to inherit the template default) and
/// return the row's `network_policy_generation` afterwards. The generation
/// advances only when the projection or its sources change, so rewriting the same
/// value is idempotent. Returns `None` when the row is gone or
/// `expected_generation` (the caller's `If-Match`, `None` for no
/// precondition) no longer matches.
///
/// The generation check is the only guard: there is no lifecycle predicate,
/// so the override is recorded on a row in any lifecycle.
pub async fn set_network_policy_override(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    policy_override_json: Option<JsonValue>,
    sources: Option<&NetworkSources>,
    expected_generation: Option<i64>,
    managed_by: &str,
) -> Result<Option<i64>, DbError> {
    Ok(sqlx::query_scalar::<_, i64>(sql!(
        "UPDATE sandboxes
             SET network_policy_override_json = $1,
                 (network_policy_generation, network_policy_sources) = (
                     SELECT next_gen, jsonb_set($4::jsonb, '{generation}', to_jsonb(next_gen))
                     FROM (SELECT network_policy_generation + (
                         network_policy_override_json IS DISTINCT FROM $1 OR
                         (network_policy_sources - 'generation') IS DISTINCT FROM ($4::jsonb - 'generation')
                     )::int AS next_gen) AS revision)
             WHERE id = $2 AND managed_by = $5
               AND ($3::BIGINT IS NULL OR network_policy_generation = $3)
             RETURNING network_policy_generation"
    ))
    .bind(policy_override_json)
    .bind(sandbox_id)
    .bind(expected_generation)
    .bind(sources.map(sqlx::types::Json))
    .bind(managed_by)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// **Intent.** Record whether the owner wants snapshots taken for the
/// sandbox (`snapshots_enabled_desired`).
///
/// No guard beyond the id, and the row count is not reported: a missing row
/// writes nothing and is not an error, as before the move.
pub async fn set_snapshots_enabled_desired(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    enabled: bool,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE sandboxes
             SET snapshots_enabled_desired = $1
             WHERE id = $2"
    ))
    .bind(enabled)
    .bind(sandbox_id)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}
