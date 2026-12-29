//! Per-sandbox guest configuration desired and observed state on `sandboxes`.

use pplx_space_accounts::NodeId;
use pplx_space_guest_config::{
    ApplyState, EffectiveGuestConfig, GuestConfigV1, ObservedGuestCapabilities, PrivilegeElevation,
    StoredGuestConfigV1, resolve_guest_config,
};
use pplx_space_postgres_pool::Executor;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use sqlx::FromRow;
use sqlx::types::Json;

use crate::SandboxStoreError;
use crate::policy_escalation::next_policy_escalation_expires_at;

/// Desired and observed guest configuration for a sandbox, including its
/// template's default configuration.
#[derive(Debug, Clone)]
pub struct SandboxGuestConfigRow {
    pub template_config: GuestConfigV1,
    pub sandbox_override: Option<GuestConfigV1>,
    pub generation: i64,
    pub applied_generation: i64,
    pub apply_state: Option<ApplyState>,
    pub apply_error: Option<String>,
    pub service_generation: Option<String>,
    pub guest_capabilities: Option<ObservedGuestCapabilities>,
}

impl SandboxGuestConfigRow {
    /// Last confirmed level, never inferred from access state or the image.
    pub fn confinement_level(&self) -> Option<pplx_space_guest_config::registry::ConfinementLevel> {
        let profile = self.sandbox_override.as_ref()?.confinement.as_ref()?;
        let ack = self.guest_capabilities.as_ref()?.confinement.as_ref()?;
        (self.apply_state == Some(ApplyState::Applied)
            && self.generation > 0
            && self.generation == self.applied_generation
            && u64::try_from(self.generation).ok()? == ack.generation
            && !ack.service_generation.is_empty()
            && self.service_generation.as_ref() == Some(&ack.service_generation)
            && ack.level.satisfies(profile.minimum_level))
        .then_some(ack.level)
    }

    /// Effective guest configuration resolved from platform default, template
    /// defaults, and sandbox overrides.
    pub fn effective(
        &self,
        platform_default: PrivilegeElevation,
        org_ceiling: Option<&GuestConfigV1>,
    ) -> EffectiveGuestConfig {
        resolve_guest_config(
            platform_default,
            org_ceiling,
            Some(&self.template_config),
            self.sandbox_override.as_ref(),
        )
    }
}

#[derive(FromRow)]
struct RawGuestConfigRow {
    template_config: Option<Json<StoredGuestConfigV1>>,
    sandbox_override: Option<Json<StoredGuestConfigV1>>,
    generation: i64,
    applied_generation: i64,
    apply_state: Option<String>,
    apply_error: Option<String>,
    service_generation: Option<String>,
    guest_capabilities: Option<Json<ObservedGuestCapabilities>>,
}

pub fn parse_apply_state(raw: &str) -> Option<ApplyState> {
    raw.parse().ok()
}

pub fn apply_state_as_str(state: ApplyState) -> &'static str {
    state.as_str()
}

/// Read a sandbox's guest configuration and apply status, or `None` if the
/// sandbox does not exist.
pub async fn get(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<SandboxGuestConfigRow>, SandboxStoreError> {
    let row = sqlx::query_as::<_, RawGuestConfigRow>(sql!(
        "SELECT t.guest_config AS template_config,
                s.guest_config_override AS sandbox_override,
                s.guest_config_generation + CASE WHEN (t.guest_config->'template_revision')::text ~ '^[0-9]{1,15}$'
                    THEN (t.guest_config->>'template_revision')::bigint ELSE 0 END AS generation,
                s.guest_config_applied_generation AS applied_generation,
                s.guest_config_apply_state AS apply_state,
                s.guest_config_apply_error AS apply_error,
                s.guest_config_service_generation AS service_generation,
                s.guest_capabilities AS guest_capabilities
         FROM sandboxes s
         LEFT JOIN templates t ON t.name = s.template_id
         WHERE s.id = $1"
    ))
    .bind(sandbox_id)
    .fetch_optional(executor.into_sqlx())
    .await?;

    Ok(row.map(|row| SandboxGuestConfigRow {
        template_config: row.template_config.map(|json| json.0.0).unwrap_or_default(),
        sandbox_override: row.sandbox_override.map(|json| json.0.0),
        generation: row.generation,
        applied_generation: row.applied_generation,
        apply_state: match row.apply_state.as_deref().and_then(parse_apply_state) {
            Some(ApplyState::Applied) | None if row.applied_generation < row.generation => {
                Some(ApplyState::Pending)
            }
            state => state,
        },
        apply_error: row.apply_error,
        service_generation: row.service_generation,
        guest_capabilities: row.guest_capabilities.map(|json| json.0),
    }))
}

/// Update a sandbox's `guest_config_override`, bump `guest_config_generation`,
/// mark apply state `pending`, and recompute
/// `next_policy_escalation_expires_at`. Returns the new generation, or `None`
/// if the sandbox does not exist.
pub async fn set_override(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    override_config: Option<&GuestConfigV1>,
) -> Result<Option<i64>, SandboxStoreError> {
    let next_expiry = next_policy_escalation_expires_at(override_config);
    let generation = sqlx::query_scalar::<_, i64>(sql!(
        "UPDATE sandboxes
         SET guest_config_override = $2,
             guest_config_generation = guest_config_generation + 1,
             guest_config_apply_state = 'pending',
             guest_config_apply_error = NULL,
             next_policy_escalation_expires_at = $3,
             updated_at = NOW()
         WHERE id = $1
         RETURNING guest_config_generation"
    ))
    .bind(sandbox_id)
    .bind(override_config.map(Json))
    .bind(next_expiry)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(generation)
}

/// One node-reported apply result for a sandbox's guest configuration.
#[derive(Debug, Clone)]
pub struct GuestConfigApplyReport<'a> {
    pub sandbox_id: SandboxId,
    pub attempted_generation: i64,
    pub applied_generation: i64,
    pub apply_state: ApplyState,
    pub error: Option<&'a str>,
    pub service_generation: Option<&'a str>,
    pub guest_capabilities: Option<&'a ObservedGuestCapabilities>,
}

/// Record node-reported guest configuration apply outcomes, fenced on the
/// sandbox being assigned to `node_id` and guarded against stale generation
/// regressions. Returns sandbox IDs that were not updated: missing, not
/// assigned to `node_id`, stale, or reporting another SSH host key.
///
/// The first reported SSH host key is pinned. The comparison is part of the
/// `UPDATE`, which PostgreSQL re-evaluates against the row a concurrent report
/// just wrote, so two first reports cannot replace each other. A report without
/// a key keeps the pinned one.
pub async fn record_apply_states(
    executor: impl Executor<'_>,
    node_id: NodeId,
    reports: &[GuestConfigApplyReport<'_>],
) -> Result<Vec<SandboxId>, SandboxStoreError> {
    if reports.is_empty() {
        return Ok(Vec::new());
    }

    let sandbox_ids: Vec<SandboxId> = reports.iter().map(|r| r.sandbox_id).collect();
    let attempted_generations: Vec<i64> = reports.iter().map(|r| r.attempted_generation).collect();
    let applied_generations: Vec<i64> = reports.iter().map(|r| r.applied_generation).collect();
    let apply_states: Vec<&str> = reports
        .iter()
        .map(|r| apply_state_as_str(r.apply_state))
        .collect();
    let errors: Vec<Option<&str>> = reports.iter().map(|r| r.error).collect();
    let service_generations: Vec<Option<&str>> =
        reports.iter().map(|r| r.service_generation).collect();
    let guest_capabilities: Vec<Option<Json<ObservedGuestCapabilities>>> = reports
        .iter()
        .map(|r| r.guest_capabilities.cloned().map(Json))
        .collect();

    let updated: Vec<SandboxId> = sqlx::query_scalar::<_, SandboxId>(sql!(
        "WITH input AS (
             SELECT u.*, CASE WHEN (t.guest_config->'template_revision')::text ~ '^[0-9]{1,15}$'
                    THEN (t.guest_config->>'template_revision')::bigint ELSE 0 END AS template_revision
             FROM UNNEST($2::uuid[], $3::bigint[], $4::bigint[], $5::text[], $6::text[], $7::text[], $8::jsonb[])
                 AS u(sandbox_id, attempted_generation, applied_generation, apply_state, apply_error, service_generation, guest_capabilities)
             JOIN sandboxes current_row ON current_row.id = u.sandbox_id
             LEFT JOIN templates t ON t.name = current_row.template_id
         )
         UPDATE sandboxes s
         SET guest_config_applied_generation = GREATEST(s.guest_config_applied_generation, i.applied_generation),
             guest_config_apply_state = CASE
                 WHEN i.attempted_generation >= s.guest_config_generation + i.template_revision
                 THEN i.apply_state
                 ELSE s.guest_config_apply_state
             END,
             guest_config_apply_error = CASE
                 WHEN i.attempted_generation >= s.guest_config_generation + i.template_revision
                 THEN i.apply_error
                 ELSE s.guest_config_apply_error
             END,
             guest_config_service_generation = CASE
                 WHEN i.attempted_generation >= s.guest_config_generation + i.template_revision
                 THEN COALESCE(i.service_generation, s.guest_config_service_generation)
                 ELSE s.guest_config_service_generation
             END,
             guest_capabilities = CASE
                 WHEN i.attempted_generation >= s.guest_config_generation + i.template_revision
                 THEN CASE
                     WHEN i.guest_capabilities IS NULL THEN s.guest_capabilities
                     WHEN s.guest_capabilities->>'ssh_host_key_fingerprint' IS NULL
                       OR (i.guest_capabilities->>'ssh_host_key_fingerprint' IS NOT NULL
                           AND i.guest_capabilities->>'ssh_host_instance' >
                               COALESCE(s.guest_capabilities->>'ssh_host_instance', ''))
                     THEN i.guest_capabilities
                     ELSE i.guest_capabilities || jsonb_strip_nulls(jsonb_build_object(
                         'ssh_host_key_public', s.guest_capabilities->>'ssh_host_key_public',
                         'ssh_host_key_fingerprint', s.guest_capabilities->>'ssh_host_key_fingerprint',
                         'ssh_host_instance', s.guest_capabilities->>'ssh_host_instance',
                         'ssh_identity_conflict', CASE
                             WHEN i.guest_capabilities->>'ssh_host_key_fingerprint' IS NULL
                               OR COALESCE(i.guest_capabilities->>'ssh_host_instance','') <
                                  COALESCE(s.guest_capabilities->>'ssh_host_instance','')
                             THEN s.guest_capabilities->'ssh_identity_conflict'
                             ELSE to_jsonb(i.guest_capabilities->>'ssh_host_key_fingerprint'
                                    <> s.guest_capabilities->>'ssh_host_key_fingerprint')
                         END
                     ))
                 END
                 ELSE s.guest_capabilities
             END,
             updated_at = NOW()
         FROM input i
         WHERE s.id = i.sandbox_id
           AND s.active_node_id = $1
           AND i.applied_generation >= s.guest_config_applied_generation
           AND i.applied_generation <= s.guest_config_generation + i.template_revision
           AND i.attempted_generation <= s.guest_config_generation + i.template_revision
           AND (i.apply_state <> 'applied' OR i.applied_generation = i.attempted_generation)
         RETURNING s.id"
    ))
    .bind(node_id)
    .bind(&sandbox_ids)
    .bind(&attempted_generations)
    .bind(&applied_generations)
    .bind(&apply_states)
    .bind(&errors)
    .bind(&service_generations)
    .bind(&guest_capabilities)
    .fetch_all(executor.into_sqlx())
    .await?;

    let updated_set: std::collections::HashSet<SandboxId> = updated.into_iter().collect();
    Ok(sandbox_ids
        .into_iter()
        .filter(|id| !updated_set.contains(id))
        .collect())
}
