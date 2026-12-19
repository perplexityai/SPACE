//! `SetGuestConfig` RPC handler on `SandboxManagerService`.

use pplx_space_guest_config::{ApplyState, GuestConfigV1};
use pplx_space_sbx_mgr_store::db;
use pplx_space_sbx_mgr_store::state::{SandboxState, SandboxStatus};
use tonic::{Request, Response, Status};

use crate::proto::{SetGuestConfigRequest, SetGuestConfigResponse};

use super::SandboxManagerService;
use super::peer_allow_lists::ALLOW_SANDBOX_GUEST_CONFIG_OPERATOR;

impl SandboxManagerService {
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

        let (
            accepted,
            is_running,
            existing_applied,
            existing_service_gen,
            stored_apply_state,
            stored_apply_error,
        ) = {
            let conn = self.db_conn()?;
            let sandbox = db::read::sandbox(&conn, &req.sandbox_id)
                .map_err(|error| Status::internal(format!("db error: {error}")))?
                .ok_or_else(|| {
                    Status::not_found(format!("sandbox {} not found", req.sandbox_id))
                })?;
            if let Some(existing) = db::guest_config::get_guest_config(&conn, &req.sandbox_id)
                .map_err(|error| Status::internal(format!("read guest_config: {error}")))?
                && existing.generation == req.generation
                && existing.config_json.as_deref() == Some(req.config_json.as_str())
                && matches!(
                    existing.apply_state.as_deref(),
                    Some("applied" | "not_applicable")
                )
            {
                return Ok(Response::new(SetGuestConfigResponse {
                    applied_generation: existing.applied_generation,
                    apply_state: existing
                        .apply_state
                        .unwrap_or_else(|| ApplyState::Applied.as_str().to_string()),
                    error: existing.apply_error,
                    service_generation: existing.service_generation,
                }));
            }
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
                sandbox.state == SandboxStatus::Unowned(SandboxState::Started),
                local.as_ref().map_or(0, |s| s.applied_generation),
                local.as_ref().and_then(|s| s.service_generation.clone()),
                local.as_ref().and_then(|s| s.apply_state.clone()),
                local.as_ref().and_then(|s| s.apply_error.clone()),
            )
        };

        if !accepted {
            return Ok(Response::new(SetGuestConfigResponse {
                applied_generation: existing_applied,
                apply_state: stored_apply_state
                    .unwrap_or_else(|| ApplyState::Pending.as_str().to_string()),
                error: stored_apply_error,
                service_generation: existing_service_gen,
            }));
        }

        if !is_running {
            return Ok(Response::new(SetGuestConfigResponse {
                applied_generation: existing_applied,
                apply_state: ApplyState::Pending.as_str().to_string(),
                error: None,
                service_generation: existing_service_gen,
            }));
        }

        let outcome = crate::guest_config::apply_guest_config_to_spaced(
            &req.sandbox_id,
            &config,
            req.generation,
        )
        .await;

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

        Ok(Response::new(SetGuestConfigResponse {
            applied_generation: existing_applied.max(outcome.applied_generation),
            apply_state: outcome.apply_state.as_str().to_string(),
            error: outcome.error,
            service_generation: outcome.service_generation.or(existing_service_gen),
        }))
    }
}
