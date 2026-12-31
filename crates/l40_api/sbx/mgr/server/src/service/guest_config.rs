//! `SetGuestConfig` RPC handler on `SandboxManagerService`.

use pplx_space_guest_config::{ApplyState, GuestConfigV1, ObservedGuestCapabilities};
use pplx_space_sbx_mgr_store::db;
use pplx_space_sbx_mgr_store::state::{SandboxState, SandboxStatus};
use tonic::{Request, Response, Status};

use crate::proto::{SetGuestConfigRequest, SetGuestConfigResponse};

use super::SandboxManagerService;
use super::peer_allow_lists::ALLOW_SANDBOX_GUEST_CONFIG_OPERATOR;

/// Capabilities of a guest whose agent has no `ConfigureGuest` at all.
fn unsupported_capabilities_json() -> Option<String> {
    let caps = ObservedGuestCapabilities {
        supported_settings: Vec::new(),
        ..ObservedGuestCapabilities::default_hardware_vm_linux()
    };
    serde_json::to_string(&caps).ok()
}

impl SandboxManagerService {
    /// Replay locally known intent. Maintenance can precede first desired
    /// state; it never certifies confinement. A managed daemon stays closed
    /// until SetGuestConfig supplies the profile even after hold release.
    pub(super) async fn replay_confinement(
        &self,
        id: &str,
        execution: pplx_space_sandbox_model::SandboxActivationAttemptId,
    ) -> Result<(), Status> {
        let read = || -> Result<_, Status> {
            let Some(desired) = db::guest_config::get_guest_config(&*self.db_conn()?, id)
                .map_err(|error| Status::internal(format!("read guest_config: {error}")))?
            else {
                return Ok(None);
            };
            let Some(json) = desired.config_json else {
                return Ok(None);
            };
            let config: GuestConfigV1 = serde_json::from_str(&json)
                .map_err(|_| Status::failed_precondition("invalid stored guest configuration"))?;
            Ok(config
                .confinement
                .is_some()
                .then_some((config, desired.generation)))
        };
        // First delivery owns a missing profile. Re-read positive intent under
        // the installer lock so a delayed replay cannot undo a narrowing.
        if read()?.is_none() {
            return Ok(());
        }
        let _guard = crate::guest_config::lock_sandbox_guest_config(id).await;
        let Some((config, generation)) = read()? else {
            return Ok(());
        };
        let sandbox = self.confined_execution(id, Some(execution))?;
        let client = self.connect_spaced_host(&sandbox).await?;
        self.confined_execution(id, Some(execution))?;
        crate::guest_config::install_confinement(&client, &config, generation).await?;
        self.confined_execution(id, Some(execution))?;
        Ok(())
    }

    pub(super) fn confined_execution(
        &self,
        id: &str,
        expected: Option<pplx_space_sandbox_model::SandboxActivationAttemptId>,
    ) -> Result<db::SandboxRow, Status> {
        let current = self.lookup_sandbox(id)?;
        if expected.is_none()
            || current.node_execution_id != expected
            || !current.state.is_unowned(SandboxState::Started)
            || current.cleanup_completion.is_some()
        {
            return Err(Status::aborted("confinement execution changed"));
        }
        Ok(current)
    }

    pub(in crate::service) async fn set_guest_config(
        &self,
        request: Request<SetGuestConfigRequest>,
    ) -> Result<Response<SetGuestConfigResponse>, Status> {
        self.authorize_peer(
            &request,
            "SetGuestConfig",
            ALLOW_SANDBOX_GUEST_CONFIG_OPERATOR,
        )?;
        let req = request.into_inner();
        if req.sandbox_id.trim().is_empty() {
            return Err(Status::invalid_argument("sandbox_id is required"));
        }
        let config: GuestConfigV1 = serde_json::from_str(&req.config_json).map_err(|error| {
            Status::invalid_argument(format!("invalid guest_config JSON: {error}"))
        })?;

        let _apply_guard = crate::guest_config::lock_sandbox_guest_config(&req.sandbox_id).await;

        let (sandbox, is_running, cached_not_applicable) = {
            let conn = self.db_conn()?;
            let sandbox = db::read::sandbox(&conn, &req.sandbox_id)
                .map_err(|error| Status::internal(format!("db error: {error}")))?
                .ok_or_else(|| {
                    Status::not_found(format!("sandbox {} not found", req.sandbox_id))
                })?;
            let existing = db::guest_config::get_guest_config(&conn, &req.sandbox_id)
                .map_err(|error| Status::internal(format!("read guest_config: {error}")))?;
            let is_running = sandbox.state == SandboxStatus::Unowned(SandboxState::Started);
            crate::guest_config::validate_transition(
                existing
                    .as_ref()
                    .and_then(|state| state.config_json.as_deref()),
                &config,
                req.generation,
            )?;
            // A stopped sandbox keeps its stored state, and omitting the
            // capabilities keeps the ones the cluster already has.
            let capabilities = crate::guest_config::repeat_apply_capabilities(
                &req.sandbox_id,
                req.generation,
                &req.config_json,
                &config,
            );
            if let Some(ref existing) = existing
                && config.confinement.is_none()
                && existing.generation == req.generation
                && existing.config_json.as_deref() == Some(req.config_json.as_str())
                && existing.apply_state.as_deref() == Some("applied")
                && (!is_running || capabilities.is_some())
            {
                return Ok(Response::new(SetGuestConfigResponse {
                    applied_generation: existing.applied_generation,
                    apply_state: ApplyState::Applied.as_str().to_string(),
                    error: existing.apply_error.clone(),
                    service_generation: existing.service_generation.clone(),
                    guest_capabilities_json: capabilities
                        .and_then(|caps| serde_json::to_string(&caps).ok()),
                }));
            }
            let cached_not_applicable = existing.filter(|existing| {
                config.confinement.is_none()
                    && existing.generation == req.generation
                    && existing.config_json.as_deref() == Some(req.config_json.as_str())
                    && existing.apply_state.as_deref() == Some("not_applicable")
            });
            (sandbox, is_running, cached_not_applicable)
        };

        if let Some(existing) = cached_not_applicable {
            if !is_running {
                return Ok(Response::new(SetGuestConfigResponse {
                    applied_generation: existing.applied_generation,
                    apply_state: ApplyState::NotApplicable.as_str().to_string(),
                    error: existing.apply_error,
                    service_generation: existing.service_generation,
                    guest_capabilities_json: unsupported_capabilities_json(),
                }));
            }
            if existing.service_generation.is_some() {
                let live_version =
                    crate::guest_config::probe_spaced_guest_version(&req.sandbox_id).await;
                if live_version.is_some() && live_version == existing.service_generation {
                    return Ok(Response::new(SetGuestConfigResponse {
                        applied_generation: existing.applied_generation,
                        apply_state: ApplyState::NotApplicable.as_str().to_string(),
                        error: existing.apply_error,
                        service_generation: existing.service_generation,
                        guest_capabilities_json: unsupported_capabilities_json(),
                    }));
                }
            }
        }

        let (
            accepted,
            existing_applied,
            existing_service_gen,
            stored_apply_state,
            stored_apply_error,
        ) = {
            let conn = self.db_conn()?;
            let accepted = db::guest_config::set_guest_config_desired(
                &conn,
                &req.sandbox_id,
                &req.config_json,
                req.generation,
            )
            .map_err(|error| Status::internal(format!("persist guest_config: {error}")))?;
            let local = db::guest_config::get_guest_config(&conn, &req.sandbox_id)
                .map_err(|error| Status::internal(format!("read guest_config: {error}")))?;
            (
                accepted,
                local.as_ref().map_or(0, |s| s.applied_generation),
                // A previous daemon's identity is never evidence for a new
                // confinement attempt, including a stopped or stale request.
                local
                    .as_ref()
                    .filter(|_| config.confinement.is_none())
                    .and_then(|s| s.service_generation.clone()),
                local.as_ref().and_then(|s| s.apply_state.clone()),
                local.as_ref().and_then(|s| s.apply_error.clone()),
            )
        };

        if !accepted {
            if config.confinement.is_some() {
                return Err(Status::aborted("sandbox confinement generation superseded"));
            }
            return Ok(Response::new(SetGuestConfigResponse {
                applied_generation: existing_applied,
                apply_state: stored_apply_state
                    .unwrap_or_else(|| ApplyState::Pending.as_str().to_string()),
                error: stored_apply_error,
                service_generation: existing_service_gen,
                guest_capabilities_json: None,
            }));
        }

        if !is_running {
            return Ok(Response::new(SetGuestConfigResponse {
                applied_generation: existing_applied,
                apply_state: ApplyState::Pending.as_str().to_string(),
                error: None,
                service_generation: existing_service_gen,
                guest_capabilities_json: None,
            }));
        }

        let mut outcome = match self.connect_spaced_host(&sandbox).await {
            Ok(client) if config.confinement.is_some() => {
                self.confined_execution(&req.sandbox_id, sandbox.node_execution_id)?;
                crate::guest_config::install_confinement(&client, &config, req.generation)
                    .await
                    .unwrap_or_else(crate::guest_config::GuestConfigApplyOutcome::failed)
            }
            Ok(client) => {
                crate::guest_config::apply_access(&client, &req.sandbox_id, &config, req.generation)
                    .await
            }
            Err(error) if config.confinement.is_some() => {
                crate::guest_config::GuestConfigApplyOutcome::failed(error)
            }
            Err(error) => return Err(error),
        };
        if config.confinement.is_some() {
            self.confined_execution(&req.sandbox_id, sandbox.node_execution_id)?;
        }
        if outcome.apply_state == ApplyState::Applied
            && config
                .effective_ssh_now()
                .is_some_and(|policy| policy.state.is_enabled())
            && let Err(error) = self
                .publish_ssh_route(
                    &sandbox,
                    outcome
                        .guest_capabilities
                        .as_ref()
                        .and_then(|caps| caps.ssh_host_instance.as_deref()),
                )
                .await
        {
            outcome.guest_capabilities = None;
            outcome.apply_state = ApplyState::Failed;
            outcome.applied_generation = existing_applied;
            outcome.error = Some(error.message().to_owned());
        }
        crate::guest_config::remember_applied(
            &req.sandbox_id,
            req.generation,
            &req.config_json,
            &outcome,
        );

        {
            let conn = self.db_conn()?;
            let _ = db::guest_config::record_guest_config_apply(
                &conn,
                &req.sandbox_id,
                req.generation,
                outcome.applied_generation,
                outcome.apply_state.as_str(),
                outcome.error.as_deref(),
                outcome.service_generation.as_deref(),
            )
            .map_err(|error| Status::internal(format!("record guest_config apply: {error}")))?;
        }

        let guest_capabilities_json = outcome
            .guest_capabilities
            .as_ref()
            .and_then(|caps| serde_json::to_string(caps).ok());

        Ok(Response::new(SetGuestConfigResponse {
            applied_generation: existing_applied.max(outcome.applied_generation),
            apply_state: outcome.apply_state.as_str().to_string(),
            error: outcome.error,
            service_generation: outcome.service_generation.or(existing_service_gen),
            guest_capabilities_json,
        }))
    }

    /// Background loop that locally enforces time-bound `guest_config`
    /// escalation expirations against `spaced` from node-local SQLite state.
    pub(crate) fn start_guest_config_expiry_enforcer(
        &self,
        shutdown_token: tokio_util::sync::CancellationToken,
        task_tracker: &tokio_util::task::TaskTracker,
    ) {
        const POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(2);
        let service = self.clone();
        task_tracker.spawn(async move {
            let mut interval = tokio::time::interval(POLL_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    () = shutdown_token.cancelled() => break,
                    _ = interval.tick() => {
                        crate::guest_config::enforce_expired_guest_configs_once(&service.db).await;
                        service.publish_missing_ssh_routes().await;
                    }
                }
            }
        });
    }
}
