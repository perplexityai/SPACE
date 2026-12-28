//! Delivery of declarative `GuestConfigV1` to a running sandbox's `spaced`
//! host bridge and persistence of the observed apply outcome in SQLite.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use pplx_space_guest_config::{
    ApplyState, GuestConfigV1, GuestSettingKey, ObservedGuestCapabilities, PrivilegeElevation,
};
use pplx_space_sbx_mgr_store::db;

const GUEST_CONFIG_RPC_TIMEOUT: Duration = Duration::from_secs(10);

/// Serialize `guest_config` persistence and `spaced` delivery per sandbox so
/// concurrent `SetGuestConfig` RPCs and post-activation hooks cannot interleave
/// and apply an older generation after a newer one.
pub(crate) async fn lock_sandbox_guest_config(
    sandbox_id: &str,
) -> tokio::sync::OwnedMutexGuard<()> {
    static LOCKS: OnceLock<Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>> = OnceLock::new();
    let lock = {
        let mut map = LOCKS
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.retain(|_, weak| weak.strong_count() > 0);
        if let Some(existing) = map.get(sandbox_id).and_then(Weak::upgrade) {
            existing
        } else {
            let fresh = Arc::new(tokio::sync::Mutex::new(()));
            map.insert(sandbox_id.to_owned(), Arc::downgrade(&fresh));
            fresh
        }
    };
    lock.lock_owned().await
}

#[derive(Debug, Clone)]
pub(crate) struct GuestConfigApplyOutcome {
    pub applied_generation: u64,
    pub apply_state: ApplyState,
    pub error: Option<String>,
    pub service_generation: Option<String>,
    pub guest_capabilities: Option<ObservedGuestCapabilities>,
}

/// What the guest reported when it last applied a config, so a repeated
/// `SetGuestConfig` answers with observed capabilities rather than assumed
/// ones. Process-local: after a restart the config is applied once more, which
/// is idempotent and also recovers a report that never reached the cluster.
struct AppliedEvidence {
    generation: u64,
    config_json: String,
    capabilities: ObservedGuestCapabilities,
}

/// Bounds entries left behind by deleted sandboxes. Clearing only costs one
/// repeated apply per sandbox.
const MAX_APPLIED_EVIDENCE: usize = 8192;

fn applied_evidence() -> std::sync::MutexGuard<'static, HashMap<String, AppliedEvidence>> {
    static EVIDENCE: OnceLock<Mutex<HashMap<String, AppliedEvidence>>> = OnceLock::new();
    EVIDENCE
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Remember an applied outcome. Any other outcome forgets the previous one.
pub(crate) fn remember_applied(
    sandbox_id: &str,
    generation: u64,
    config_json: &str,
    outcome: &GuestConfigApplyOutcome,
) {
    let mut evidence = applied_evidence();
    match &outcome.guest_capabilities {
        Some(capabilities) if outcome.apply_state == ApplyState::Applied => {
            if evidence.len() >= MAX_APPLIED_EVIDENCE && !evidence.contains_key(sandbox_id) {
                evidence.clear();
            }
            evidence.insert(
                sandbox_id.to_owned(),
                AppliedEvidence {
                    generation,
                    config_json: config_json.to_owned(),
                    capabilities: capabilities.clone(),
                },
            );
        }
        _ => {
            evidence.remove(sandbox_id);
        }
    }
}

/// Capabilities to answer a repeated apply with, or `None` when the config
/// must be applied again: nothing was observed for it, or it enables SSH. The
/// guest daemon holds its SSH policy in memory, so a daemon restart turns SSH
/// off without any signal here. An expired grant is applied again too: what was
/// observed is the grant, not its end.
pub(crate) fn repeat_apply_capabilities(
    sandbox_id: &str,
    generation: u64,
    config_json: &str,
    config: &GuestConfigV1,
) -> Option<ObservedGuestCapabilities> {
    if config
        .ssh()
        .is_some_and(|ssh| ssh.state == pplx_space_guest_config::SshAccess::Enabled)
    {
        return None;
    }
    applied_evidence()
        .get(sandbox_id)
        .filter(|seen| seen.generation == generation && seen.config_json == config_json)
        .map(|seen| seen.capabilities.clone())
}

/// The SSH host instance to publish a route for when `state` opened SSH during
/// activation. `None` unless this process saw that exact config applied, so a
/// route is never published from a stale report.
pub(crate) fn activated_ssh_instance(
    sandbox_id: &str,
    state: &db::guest_config::SandboxGuestConfigLocalState,
) -> Option<String> {
    let config_json = state.config_json.as_deref()?;
    let config = serde_json::from_str::<GuestConfigV1>(config_json).ok()?;
    if state.apply_state.as_deref() != Some(ApplyState::Applied.as_str())
        || !config.effective_ssh_now()?.state.is_enabled()
    {
        return None;
    }
    applied_evidence()
        .get(sandbox_id)
        .filter(|seen| seen.generation == state.generation && seen.config_json == config_json)
        .and_then(|seen| seen.capabilities.ssh_host_instance.clone())
}

/// Probe the sandbox's running `spaced` guest version string for
/// `not_applicable` cache invalidation across live `spaced` upgrades.
pub(crate) async fn probe_spaced_guest_version(sandbox_id: &str) -> Option<String> {
    let socket_path = pplx_space_host_layout::paths::spaced_host_socket(sandbox_id);
    let client_config = pplx_space_spaced_host_client::SpacedHostClientConfig::default()
        .with_socket_path(socket_path);
    let client = tokio::time::timeout(
        GUEST_CONFIG_RPC_TIMEOUT,
        pplx_space_spaced_host_client::SpacedHostClient::new_with_config(client_config),
    )
    .await
    .ok()?
    .ok()?;
    let status = tokio::time::timeout(GUEST_CONFIG_RPC_TIMEOUT, client.get_status())
        .await
        .ok()?
        .ok()?;
    let version = status.guest_version?.version;
    (!version.is_empty()).then_some(version)
}

/// Apply `config` at `generation` to the sandbox's running `spaced` host
/// bridge. Returns the structured apply outcome without failing the caller so
/// both `SetGuestConfig` and post-activation hooks can persist and report it.
pub(crate) async fn apply_guest_config_to_spaced(
    sandbox_id: &str,
    config: &GuestConfigV1,
    generation: u64,
) -> GuestConfigApplyOutcome {
    let socket_path = pplx_space_host_layout::paths::spaced_host_socket(sandbox_id);
    let client_config = pplx_space_spaced_host_client::SpacedHostClientConfig::default()
        .with_socket_path(socket_path);
    let connect_result = tokio::time::timeout(
        GUEST_CONFIG_RPC_TIMEOUT,
        pplx_space_spaced_host_client::SpacedHostClient::new_with_config(client_config),
    )
    .await;
    let client = match connect_result {
        Ok(Ok(client)) => client,
        Ok(Err(error)) => {
            return GuestConfigApplyOutcome {
                applied_generation: 0,
                apply_state: ApplyState::Failed,
                error: Some(format!("connect spaced host bridge: {error}")),
                service_generation: None,
                guest_capabilities: None,
            };
        }
        Err(_) => {
            return GuestConfigApplyOutcome {
                applied_generation: 0,
                apply_state: ApplyState::Failed,
                error: Some("connect spaced host bridge timed out".to_string()),
                service_generation: None,
                guest_capabilities: None,
            };
        }
    };

    apply_to_host(&client, sandbox_id, config, generation).await
}

pub(crate) async fn apply_to_host(
    client: &pplx_space_spaced_host_client::SpacedHostClient,
    sandbox_id: &str,
    config: &GuestConfigV1,
    generation: u64,
) -> GuestConfigApplyOutcome {
    // Match the control-plane platform default (`Enabled` until the image
    // default flip) if an older control plane sends an empty `GuestConfigV1`.
    // Expired time-bound grants immediately evaluate to `Disabled`.
    let privilege_elevation = config
        .effective_privilege_elevation_now()
        .unwrap_or(PrivilegeElevation::Enabled);
    let ssh_policy = config.effective_ssh_now().unwrap_or_default();
    let ssh_proto = pplx_space_spaced_host_client::proto::SshAccessConfig {
        expires_at: config
            .ssh_expires_at()
            .map(|at| prost_types::Timestamp::from(std::time::SystemTime::from(at))),
        state: match ssh_policy.state {
            pplx_space_guest_config::SshAccess::Disabled => {
                pplx_space_spaced_host_client::proto::SshAccessState::Disabled as i32
            }
            pplx_space_guest_config::SshAccess::Enabled => {
                pplx_space_spaced_host_client::proto::SshAccessState::Enabled as i32
            }
        },
        allow_root: ssh_policy.allow_root,
        user_ca_public_key: std::env::var("SPACE_SSH_USER_CA_PUBLIC_KEY").unwrap_or_default(),
        sandbox_id: sandbox_id.to_string(),
    };
    let call = tokio::time::timeout(
        GUEST_CONFIG_RPC_TIMEOUT,
        client.configure_guest_with_ssh(privilege_elevation, Some(ssh_proto), generation),
    )
    .await;

    match call {
        // An access acknowledgement can confirm revocation, not installation.
        Ok(Ok(_))
            if config.has_confinement()
                || config
                    .extra
                    .contains_key(GuestConfigV1::UNREADABLE_CONFINEMENT) =>
        {
            GuestConfigApplyOutcome {
                applied_generation: 0,
                apply_state: ApplyState::Failed,
                error: Some("access disabled but confinement not installed".into()),
                service_generation: None,
                guest_capabilities: None,
            }
        }
        Ok(Ok(response)) => {
            // The guest chose these, and one oversized report would fail the
            // node's whole batch.
            let bounded = |text: String| (1..=256).contains(&text.len()).then_some(text);
            let ssh_host_key_public = bounded(response.ssh_host_key_public);
            let ssh_host_key_fingerprint = bounded(response.ssh_host_key_fingerprint);
            // A guest that predates SSH ignores the section and still reports
            // success. Only a host key shows the policy was understood.
            if ssh_policy.state.is_enabled()
                && (!response.ssh_grant_enforced
                    || response.ssh_host_instance.is_empty()
                    || ssh_host_key_public.is_none()
                    || ssh_host_key_fingerprint.is_none())
            {
                return GuestConfigApplyOutcome {
                    applied_generation: 0,
                    apply_state: ApplyState::Failed,
                    error: Some("the running guest agent does not support access.ssh".to_string()),
                    service_generation: None,
                    guest_capabilities: Some(ObservedGuestCapabilities {
                        supported_settings: vec![GuestSettingKey::PrivilegeElevation],
                        ..ObservedGuestCapabilities::default_hardware_vm_linux()
                    }),
                };
            }
            let mut supported_settings = vec![GuestSettingKey::PrivilegeElevation];
            if ssh_host_key_fingerprint.is_some() {
                supported_settings.push(GuestSettingKey::Ssh);
            }
            GuestConfigApplyOutcome {
                applied_generation: response.applied_generation,
                apply_state: ApplyState::Applied,
                error: None,
                service_generation: (!response.service_generation.is_empty())
                    .then_some(response.service_generation),
                guest_capabilities: Some(ObservedGuestCapabilities {
                    supported_settings,
                    ssh_host_instance: (!response.ssh_host_instance.is_empty()
                        && ssh_host_key_public.is_some())
                    .then_some(response.ssh_host_instance),
                    ssh_host_key_public,
                    ssh_host_key_fingerprint,
                    ..ObservedGuestCapabilities::default_hardware_vm_linux()
                }),
            }
        }
        Ok(Err(status)) if status.code() == tonic::Code::Unimplemented => {
            // Capture the guest spaced version as `service_generation` so a
            // live spaced upgrade invalidates the cached `not_applicable` state.
            let guest_version = tokio::time::timeout(GUEST_CONFIG_RPC_TIMEOUT, client.get_status())
                .await
                .ok()
                .and_then(Result::ok)
                .and_then(|resp| resp.guest_version)
                .map(|info| info.version)
                .filter(|version| !version.is_empty());
            GuestConfigApplyOutcome {
                applied_generation: generation,
                apply_state: ApplyState::NotApplicable,
                error: Some(status.message().to_string()),
                service_generation: guest_version,
                guest_capabilities: Some(ObservedGuestCapabilities {
                    supported_settings: Vec::new(),
                    ..ObservedGuestCapabilities::default_hardware_vm_linux()
                }),
            }
        }
        Ok(Err(status)) => GuestConfigApplyOutcome {
            applied_generation: 0,
            apply_state: ApplyState::Failed,
            error: Some(format!("{}: {}", status.code(), status.message())),
            service_generation: None,
            guest_capabilities: None,
        },
        Err(_) => GuestConfigApplyOutcome {
            applied_generation: 0,
            apply_state: ApplyState::Failed,
            error: Some("spaced ConfigureGuest RPC timed out".to_string()),
            service_generation: None,
            guest_capabilities: None,
        },
    }
}

/// Best-effort post-activation hook: if SQLite holds a desired `guest_config`
/// for `sandbox_id`, apply it to the newly ready `spaced` and record the
/// outcome.
pub(crate) async fn apply_persisted_guest_config_if_present(
    db: &db::SharedConnection,
    sandbox_id: &str,
) {
    let _apply_guard = lock_sandbox_guest_config(sandbox_id).await;
    let desired = {
        let Ok(conn) = crate::node_state_sync::connection_or_signal_failure(db) else {
            return;
        };
        match db::guest_config::get_guest_config(&conn, sandbox_id) {
            Ok(Some(state)) => state,
            _ => return,
        }
    };
    let Some(config_json) = desired.config_json.as_deref() else {
        return;
    };
    let Ok(config) = serde_json::from_str::<GuestConfigV1>(config_json) else {
        tracing::warn!(
            sandbox_id,
            "stored guest_config_json could not be parsed during activation"
        );
        return;
    };

    let outcome = apply_guest_config_to_spaced(sandbox_id, &config, desired.generation).await;
    if outcome.apply_state == ApplyState::Failed {
        tracing::warn!(
            sandbox_id,
            generation = desired.generation,
            error = outcome.error.as_deref().unwrap_or("unknown"),
            "failed to apply persisted guest_config after activation"
        );
    }
    remember_applied(sandbox_id, desired.generation, config_json, &outcome);
    if let Ok(conn) = crate::node_state_sync::connection_or_signal_failure(db) {
        let _ = db::guest_config::record_guest_config_apply(
            &conn,
            sandbox_id,
            desired.generation,
            outcome.applied_generation,
            outcome.apply_state.as_str(),
            outcome.error.as_deref(),
            outcome.service_generation.as_deref(),
        );
    }
}

/// Scan locally running sandboxes in SQLite and revoke any expired time-bound
/// guest-config escalations directly in `spaced`. Keeps local/desktop mode
/// self-contained and cloud worker nodes fail-safe during control-plane
/// partitions.
pub(crate) async fn enforce_expired_guest_configs_once(db: &db::SharedConnection) {
    let candidates = {
        let Ok(conn) = crate::node_state_sync::connection_or_signal_failure(db) else {
            return;
        };
        match db::guest_config::list_running_guest_configs(&conn) {
            Ok(rows) => rows,
            Err(error) => {
                tracing::debug!(%error, "failed to list running guest configs for expiry check");
                return;
            }
        }
    };

    for (sandbox_id, state) in candidates {
        let Some(config_json) = state.config_json.as_deref() else {
            continue;
        };
        let Ok(mut config) = serde_json::from_str::<GuestConfigV1>(config_json) else {
            continue;
        };
        if !config.revoke_expired_escalations_now() {
            continue;
        }

        let _apply_guard = lock_sandbox_guest_config(&sandbox_id).await;
        // Re-check SQLite under the per-sandbox lock so we never clobber a
        // newer generation pushed concurrently by the control plane.
        let fresh = {
            let Ok(conn) = crate::node_state_sync::connection_or_signal_failure(db) else {
                continue;
            };
            match db::guest_config::get_guest_config(&conn, &sandbox_id) {
                Ok(Some(fresh)) if fresh.generation == state.generation => fresh,
                _ => continue,
            }
        };
        let Some(fresh_json) = fresh.config_json.as_deref() else {
            continue;
        };
        let Ok(mut fresh_config) = serde_json::from_str::<GuestConfigV1>(fresh_json) else {
            continue;
        };
        if !fresh_config.revoke_expired_escalations_now() {
            continue;
        }

        let outcome =
            apply_guest_config_to_spaced(&sandbox_id, &fresh_config, fresh.generation).await;
        if outcome.apply_state == ApplyState::Applied {
            if let Ok(updated_json) = serde_json::to_string(&fresh_config)
                && let Ok(conn) = crate::node_state_sync::connection_or_signal_failure(db)
            {
                let _ = db::guest_config::update_guest_config_json_for_generation(
                    &conn,
                    &sandbox_id,
                    fresh.generation,
                    &updated_json,
                );
            }
            tracing::info!(
                sandbox_id,
                generation = fresh.generation,
                "revoked expired guest_config escalation locally in spaced"
            );
        } else {
            tracing::warn!(
                sandbox_id,
                generation = fresh.generation,
                state = outcome.apply_state.as_str(),
                error = outcome.error.as_deref().unwrap_or("unknown"),
                "failed to revoke expired guest_config escalation locally; will retry"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_route_follows_only_the_config_this_process_saw_open_ssh() {
        const OPEN: &str = r#"{"access":{"ssh":{"state":"enabled"}}}"#;
        const CLOSED: &str = r#"{"access":{"ssh":{"state":"disabled"}}}"#;
        // Also open, but not what was applied.
        const OTHER: &str = r#"{"access":{"ssh":{"state":"enabled","allow_root":true}}}"#;
        let id = "activated-ssh-instance";
        let state = |config: &str, generation, apply_state: &str| {
            db::guest_config::SandboxGuestConfigLocalState {
                config_json: Some(config.to_owned()),
                generation,
                applied_generation: generation,
                apply_state: Some(apply_state.to_owned()),
                apply_error: None,
                service_generation: None,
            }
        };
        let observe = |config| {
            let outcome = GuestConfigApplyOutcome {
                applied_generation: 2,
                apply_state: ApplyState::Applied,
                error: None,
                service_generation: None,
                guest_capabilities: Some(ObservedGuestCapabilities {
                    ssh_host_instance: Some("host".to_owned()),
                    ..ObservedGuestCapabilities::default_hardware_vm_linux()
                }),
            };
            remember_applied(id, 2, config, &outcome);
        };
        assert_eq!(activated_ssh_instance(id, &state(OPEN, 2, "applied")), None);
        observe(OPEN);
        for (state, instance) in [
            (state(OPEN, 2, "applied"), Some("host")),
            (state(OPEN, 2, "failed"), None),
            (state(OPEN, 3, "applied"), None),
            (state(CLOSED, 2, "applied"), None),
            (state(OTHER, 2, "applied"), None),
        ] {
            assert_eq!(activated_ssh_instance(id, &state).as_deref(), instance);
        }
        observe(CLOSED);
        assert_eq!(activated_ssh_instance(id, &state(OPEN, 2, "applied")), None);
    }
}
