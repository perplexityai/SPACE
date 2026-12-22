//! Delivery of declarative `GuestConfigV1` to a running sandbox's `spaced`
//! host bridge and persistence of the observed apply outcome in SQLite.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use pplx_space_execution_spec::{GuestOperatingSystem, IsolationClass};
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
    // Match the control-plane platform default (`Enabled` until the image
    // default flip) if an older control plane sends an empty `GuestConfigV1`.
    // Expired time-bound grants immediately evaluate to `Disabled`.
    let privilege_elevation = config
        .effective_privilege_elevation_now()
        .unwrap_or(PrivilegeElevation::Enabled);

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

    let call = tokio::time::timeout(
        GUEST_CONFIG_RPC_TIMEOUT,
        client.configure_guest(privilege_elevation, generation),
    )
    .await;

    match call {
        Ok(Ok(response)) => GuestConfigApplyOutcome {
            applied_generation: response.applied_generation,
            apply_state: ApplyState::Applied,
            error: None,
            service_generation: (!response.service_generation.is_empty())
                .then_some(response.service_generation),
            guest_capabilities: Some(ObservedGuestCapabilities {
                isolation_class: IsolationClass::HardwareVm,
                guest_os: Some(GuestOperatingSystem::Linux),
                supported_settings: vec![GuestSettingKey::PrivilegeElevation],
                ssh_host_key_public: None,
                ssh_host_key_fingerprint: None,
            }),
        },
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
                    isolation_class: IsolationClass::HardwareVm,
                    guest_os: Some(GuestOperatingSystem::Linux),
                    supported_settings: Vec::new(),
                    ssh_host_key_public: None,
                    ssh_host_key_fingerprint: None,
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
