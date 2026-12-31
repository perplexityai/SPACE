//! The desired state a node reads back for the sandboxes it holds local state
//! for.

use pplx_space_accounts::NodeId;
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_guest_config::{
    GuestAccessConfigV1, GuestConfigV1, PrivilegeElevation, StoredGuestConfigV1,
    resolve_guest_config,
};
use pplx_space_postgres_pool::Executor;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use sqlx::FromRow;
use sqlx::types::Json;

use crate::SandboxStoreError;

/// One row per requested id that exists. The desired-state payload
/// columns are conditionally projected: populated only when the row is
/// assigned to the querying node, NULL otherwise — rows that exist but
/// live elsewhere are fetched solely for the exists/deleted partition,
/// and shipping their jsonb policy fleet-wide would multiply the result
/// bytes ~30x for data the handler discards.
#[derive(Debug, Clone)]
pub struct SandboxDesiredStateRow {
    pub sandbox_id: SandboxId,
    pub assigned_here: bool,
    pub snapshots_enabled_desired: Option<bool>,
    pub auto_lifecycle_json: Option<AutoLifecyclePolicy>,
    pub guest_config: Option<GuestConfigV1>,
    pub guest_config_generation: i64,
}

/// [`SandboxDesiredStateRow`] as Postgres returns it: the policy still
/// wrapped for decoding.
#[derive(FromRow)]
struct DesiredStateRow {
    sandbox_id: SandboxId,
    assigned_here: bool,
    snapshots_enabled_desired: Option<bool>,
    auto_lifecycle_json: Option<Json<AutoLifecyclePolicy>>,
    template_guest_config: Option<Json<StoredGuestConfigV1>>,
    guest_config_override: Option<Json<StoredGuestConfigV1>>,
    guest_config_generation: Option<i64>,
}

fn merge_guest_config_layers(
    template_default: Option<&GuestConfigV1>,
    sandbox_override: Option<&GuestConfigV1>,
) -> GuestConfigV1 {
    if let Some(config) = sandbox_override.filter(|c| c.has_confinement()) {
        // Close both access paths even if the profile cannot be delivered.
        let mut projected = GuestConfigV1 {
            access: Some(GuestAccessConfigV1 {
                privilege_elevation: Some(PrivilegeElevation::Disabled),
                ssh: Some(pplx_space_guest_config::SshAccessPolicy::disabled().into()),
                ..Default::default()
            }),
            ..Default::default()
        };
        if config.valid_confinement() {
            projected.confinement.clone_from(&config.confinement);
            projected
                .maximum_confinement
                .clone_from(&config.maximum_confinement);
        } else {
            projected
                .extra
                .insert(GuestConfigV1::UNREADABLE_CONFINEMENT.into(), true.into());
        }
        return projected;
    }
    let (privilege_elevation, privilege_elevation_expires_at) =
        if let Some(value) = sandbox_override.and_then(GuestConfigV1::privilege_elevation) {
            (
                Some(value),
                sandbox_override.and_then(GuestConfigV1::privilege_elevation_expires_at),
            )
        } else {
            (
                template_default.and_then(GuestConfigV1::privilege_elevation),
                None,
            )
        };
    // The value and its expiry come from the same layer: a template default never
    // inherits a sandbox grant's deadline, or the reverse.
    let (ssh, ssh_expires_at) = match sandbox_override
        .and_then(|config| config.access.as_ref())
        .filter(|access| access.ssh.is_some())
    {
        Some(access) => (access.ssh.as_ref(), access.ssh_expires_at),
        None => (
            template_default
                .and_then(|config| config.access.as_ref())
                .and_then(|access| access.ssh.as_ref()),
            None,
        ),
    };
    let access = GuestAccessConfigV1 {
        privilege_elevation,
        privilege_elevation_expires_at,
        // Without the unknown fields, whose size the owner chooses.
        ssh: ssh.map(|ssh| ssh.policy().into()),
        ssh_expires_at,
        ..Default::default()
    };
    GuestConfigV1 {
        access: (!access.is_empty()).then_some(access),
        ..Default::default()
    }
}

impl From<DesiredStateRow> for SandboxDesiredStateRow {
    fn from(row: DesiredStateRow) -> Self {
        let generation = row.guest_config_generation.unwrap_or(0);
        let guest_config = if row.assigned_here {
            let template_default = row.template_guest_config.as_ref().map(|j| &j.0.0);
            let sandbox_override = row.guest_config_override.as_ref().map(|j| &j.0.0);
            let merged = merge_guest_config_layers(template_default, sandbox_override);
            if merged.is_empty() && generation == 0 {
                None
            } else if merged.is_empty() {
                // An explicit override was previously applied and then cleared
                // (`inherit_template_default`) on a template with no explicit
                // `guest_config`. Resolve the control-plane platform default
                // (`Enabled` until the image default flip) so the node restores
                // the same effective state that `GET guest-config` reports.
                let resolved = resolve_guest_config(
                    PrivilegeElevation::Enabled,
                    None,
                    template_default,
                    sandbox_override,
                );
                Some(GuestConfigV1 {
                    access: Some(GuestAccessConfigV1 {
                        privilege_elevation: Some(resolved.access.privilege_elevation.value),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
            } else {
                Some(merged)
            }
        } else {
            None
        };
        Self {
            sandbox_id: row.sandbox_id,
            assigned_here: row.assigned_here,
            snapshots_enabled_desired: row.snapshots_enabled_desired,
            auto_lifecycle_json: row.auto_lifecycle_json.map(|json| json.0),
            guest_config,
            guest_config_generation: generation,
        }
    }
}

/// Every one of `sandbox_ids` that has a `sandboxes` row, whichever node it is
/// on, with its desired state when it is active on `node_id`. Deliberately
/// unfiltered by node, so one consistent read partitions the requested ids
/// into assigned-here, exists-elsewhere or unplaced, and absent (no row at
/// all).
pub async fn partition(
    executor: impl Executor<'_>,
    sandbox_ids: &[SandboxId],
    node_id: NodeId,
) -> Result<Vec<SandboxDesiredStateRow>, SandboxStoreError> {
    Ok(sqlx::query_as::<_, DesiredStateRow>(sql!(
        "SELECT s.id AS sandbox_id,
                    (s.active_node_id = $2) IS TRUE AS assigned_here,
                    CASE WHEN s.active_node_id = $2
                         THEN s.snapshots_enabled_desired END AS snapshots_enabled_desired,
                    CASE WHEN s.active_node_id = $2
                         THEN s.auto_lifecycle_json END AS auto_lifecycle_json,
                    CASE WHEN s.active_node_id = $2
                         THEN t.guest_config END AS template_guest_config,
                    CASE WHEN s.active_node_id = $2
                         THEN s.guest_config_override END AS guest_config_override,
                    CASE WHEN s.active_node_id = $2
                         THEN s.guest_config_generation + CASE WHEN (t.guest_config->'template_revision')::text ~ '^[0-9]{1,15}$'
                              THEN (t.guest_config->>'template_revision')::bigint ELSE 0 END
                         END AS guest_config_generation
             FROM sandboxes s
             LEFT JOIN templates t ON t.name = s.template_id
             WHERE s.id = ANY($1)"
    ))
    .bind(sandbox_ids)
    .bind(node_id)
    .fetch_all(executor.into_sqlx())
    .await?
    .into_iter()
    .map(SandboxDesiredStateRow::from)
    .collect())
}

#[cfg(test)]
mod tests {
    use pplx_space_guest_config::SshAccessPolicy;

    use super::*;

    fn row_with_guest_config(
        template_guest_config: Option<GuestConfigV1>,
        guest_config_override: Option<GuestConfigV1>,
        generation: i64,
    ) -> SandboxDesiredStateRow {
        SandboxDesiredStateRow::from(DesiredStateRow {
            sandbox_id: SandboxId::new(),
            assigned_here: true,
            snapshots_enabled_desired: None,
            auto_lifecycle_json: None,
            template_guest_config: template_guest_config
                .map(|config| Json(StoredGuestConfigV1(config))),
            guest_config_override: guest_config_override
                .map(|config| Json(StoredGuestConfigV1(config))),
            guest_config_generation: Some(generation),
        })
    }

    #[test]
    fn confinement_level_requires_current_evidence_at_the_requested_strength() {
        use pplx_space_guest_config::registry::{
            ConfinementLevel, ObservedConfinement, ObservedGuestCapabilities,
        };
        use pplx_space_guest_config::{ApplyState, SandboxConfinement};
        let observed = |level, generation| ObservedGuestCapabilities {
            confinement: Some(ObservedConfinement {
                generation,
                service_generation: "guest".into(),
                level,
            }),
            ..ObservedGuestCapabilities::default_hardware_vm_linux()
        };
        let mut row = crate::guest_config::SandboxGuestConfigRow {
            template_config: GuestConfigV1::default(),
            sandbox_override: Some(GuestConfigV1 {
                confinement: Some(SandboxConfinement::default()),
                ..Default::default()
            }),
            generation: 3,
            applied_generation: 3,
            apply_state: Some(ApplyState::Applied),
            apply_error: None,
            service_generation: Some("guest".into()),
            guest_capabilities: None,
        };
        assert_eq!(row.confinement_level(), None);
        row.guest_capabilities = Some(observed(ConfinementLevel::RpcOnly, 3));
        assert_eq!(row.confinement_level(), Some(ConfinementLevel::RpcOnly));
        row.sandbox_override
            .as_mut()
            .unwrap()
            .confinement
            .as_mut()
            .unwrap()
            .minimum_level = ConfinementLevel::ProcessTree;
        assert_eq!(row.confinement_level(), None);
        row.guest_capabilities = Some(observed(ConfinementLevel::ProcessTree, 2));
        assert_eq!(row.confinement_level(), None);
        row.guest_capabilities = Some(observed(ConfinementLevel::ProcessTree, 3));
        assert_eq!(row.confinement_level(), Some(ConfinementLevel::ProcessTree));
        row.apply_state = Some(ApplyState::Failed);
        assert_eq!(row.confinement_level(), None);
        row.apply_state = Some(ApplyState::Applied);
        row.service_generation = Some("replacement".into());
        assert_eq!(row.confinement_level(), None);
    }

    #[test]
    fn unknown_profile_closes_access_in_both_authorization_and_delivery() {
        let stored: StoredGuestConfigV1 = serde_json::from_value(serde_json::json!({
            "access": {"privilege_elevation": "enabled", "ssh": {"state": "enabled"}},
            "confinement": {"future": "x".repeat(4096)}
        }))
        .unwrap();
        let access =
            resolve_guest_config(PrivilegeElevation::Enabled, None, None, Some(&stored.0)).access;
        assert_eq!(access.ssh.value, SshAccessPolicy::disabled());
        assert_eq!(
            access.privilege_elevation.value,
            PrivilegeElevation::Disabled
        );
        let row = row_with_guest_config(None, Some(stored.0), 3);
        let wire = serde_json::to_string(&row.guest_config.unwrap()).unwrap();
        assert!(wire.len() < 256);
        let config: GuestConfigV1 = serde_json::from_str(&wire).unwrap();
        assert!(
            config
                .extra
                .contains_key(GuestConfigV1::UNREADABLE_CONFINEMENT)
        );
        assert_eq!(
            config.privilege_elevation(),
            Some(PrivilegeElevation::Disabled)
        );
        assert_eq!(config.ssh(), Some(SshAccessPolicy::disabled()));
    }

    #[test]
    fn only_the_sandbox_can_supply_a_confinement_profile() {
        use pplx_space_guest_config::registry::ConfinementLevel::ProcessTree;
        let normal = pplx_space_guest_config::SandboxConfinement {
            minimum_level: ProcessTree,
            execute: vec!["/usr/bin/tool".into()],
            ..Default::default()
        };
        let mut ceiling = normal.clone();
        ceiling.execute.push("/usr/bin/export".into());
        let rpc = pplx_space_guest_config::SandboxConfinement {
            minimum_level: Default::default(),
            ..normal.clone()
        };
        for (profile, maximum_confinement) in
            [(rpc, None), (normal.clone(), None), (normal, Some(ceiling))]
        {
            let config = GuestConfigV1 {
                confinement: Some(profile),
                maximum_confinement,
                ..Default::default()
            };
            let template = row_with_guest_config(Some(config.clone()), None, 0);
            assert!(template.guest_config.is_none());
            let row = row_with_guest_config(None, Some(config.clone()), 3);
            let projected = row.guest_config.unwrap();
            assert_eq!(projected.confinement, config.confinement);
            assert_eq!(projected.maximum_confinement, config.maximum_confinement);
            assert_eq!(row.guest_config_generation, 3);
        }
    }

    #[test]
    fn untouched_empty_guest_config_stays_none() {
        let row = row_with_guest_config(None, None, 0);
        assert!(row.guest_config.is_none());
        assert_eq!(row.guest_config_generation, 0);
    }

    #[test]
    fn cleared_override_on_empty_template_resolves_platform_default() {
        let row = row_with_guest_config(Some(GuestConfigV1::default()), None, 4);
        let config = row
            .guest_config
            .expect("cleared override must emit resolved default");
        assert_eq!(
            config.privilege_elevation(),
            Some(PrivilegeElevation::Enabled)
        );
        assert_eq!(row.guest_config_generation, 4);
    }

    #[test]
    fn timed_sandbox_override_preserves_expiry_for_node_local_enforcement() {
        let expiry = time::OffsetDateTime::from_unix_timestamp(1_800_000_300).expect("timestamp");
        let override_cfg = GuestConfigV1 {
            access: Some(GuestAccessConfigV1 {
                privilege_elevation: Some(PrivilegeElevation::Enabled),
                privilege_elevation_expires_at: Some(expiry),
                ..Default::default()
            }),
            ..Default::default()
        };
        let row = row_with_guest_config(None, Some(override_cfg), 2);
        let config = row.guest_config.expect("override emitted");
        assert_eq!(
            config.privilege_elevation(),
            Some(PrivilegeElevation::Enabled)
        );
        assert_eq!(config.privilege_elevation_expires_at(), Some(expiry));
    }

    fn ssh_config(allow_root: bool, expiry: Option<time::OffsetDateTime>) -> GuestConfigV1 {
        GuestConfigV1 {
            access: Some(GuestAccessConfigV1 {
                ssh: Some(SshAccessPolicy::enabled(allow_root).into()),
                ssh_expires_at: expiry,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn ssh_policy_and_expiry_reach_the_node_from_the_winning_layer() {
        let expiry = time::OffsetDateTime::from_unix_timestamp(1_800_000_300).expect("timestamp");
        let template = ssh_config(true, None);
        let sandbox = ssh_config(false, Some(expiry));
        for (template, sandbox, policy, expires_at) in [
            (
                None,
                Some(sandbox.clone()),
                SshAccessPolicy::enabled(false),
                Some(expiry),
            ),
            (
                Some(template.clone()),
                None,
                SshAccessPolicy::enabled(true),
                None,
            ),
            (
                Some(template),
                Some(sandbox),
                SshAccessPolicy::enabled(false),
                Some(expiry),
            ),
        ] {
            let config = row_with_guest_config(template, sandbox, 3)
                .guest_config
                .expect("ssh policy emitted");
            assert_eq!(config.ssh(), Some(policy));
            assert_eq!(config.ssh_expires_at(), expires_at);
        }
    }
}
