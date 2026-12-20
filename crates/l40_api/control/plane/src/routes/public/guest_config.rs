//! Read-only public (sandbox-owner) guest configuration API:
//! `GET /v1/sandboxes/{sandbox_id}/guest-config`.
//!
//! `GET` returns the sandbox's effective desired guest configuration alongside
//! its template default, sandbox override, generation, and node-reported apply
//! state. Mutations use sandbox create and update (`POST /v1/sandboxes`,
//! `PATCH /v1/sandboxes/{sandbox_id}`).

use axum::{
    Extension, Json,
    extract::{Path, State},
};
use pplx_space_accounts::OrgId;
use pplx_space_guest_config::PrivilegeElevation;
use pplx_space_postgres_pool::Db;
use pplx_space_public_api::{PublicSandboxId, SandboxGuestConfigResponse};
use pplx_space_sandbox_model::SandboxId;

use crate::middleware::auth::AuthOrg;
use crate::routes::AppState;
use crate::routes::public::error::database_error;

use super::{error::PublicApiError, sandboxes::parse_public_sandbox_id};

pub async fn get_sandbox_guest_config(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    Path(sandbox_id): Path<String>,
) -> Result<Json<SandboxGuestConfigResponse>, PublicApiError> {
    let sandbox_id = parse_public_sandbox_id(&sandbox_id)?;
    ensure_sandbox_owner(&state.pool, org.id, sandbox_id).await?;
    let Some(row) =
        pplx_space_sandbox_store::guest_config::get(&state.pool, SandboxId::from(sandbox_id))
            .await
            .map_err(
                |pplx_space_sandbox_store::SandboxStoreError::Database(err)| {
                    tracing::debug!(
                        %err,
                        sandbox_id = %SandboxId::from(sandbox_id),
                        "failed to load sandbox guest configuration"
                    );
                    database_error(err)
                },
            )?
    else {
        return Err(PublicApiError::not_found("sandbox not found"));
    };

    // Match the platform default used by `node_desired_state::fetch_for_node`
    // (`PrivilegeElevation::Enabled` until image default flip).
    let effective = row.effective(PrivilegeElevation::Enabled, None);
    let generation = u64::try_from(row.generation).unwrap_or_default();
    let applied_generation = u64::try_from(row.applied_generation).unwrap_or_default();

    Ok(Json(SandboxGuestConfigResponse {
        effective,
        sandbox_override: row.sandbox_override,
        template_default: row.template_config,
        generation,
        applied_generation,
        apply_state: row.apply_state,
        apply_error: row.apply_error,
        service_generation: row.service_generation,
    }))
}

async fn ensure_sandbox_owner(
    db: &Db,
    org_id: OrgId,
    sandbox_id: PublicSandboxId,
) -> Result<(), PublicApiError> {
    let found =
        pplx_space_sandbox_store::row_reads::org_owns(db, SandboxId::from(sandbox_id), org_id)
            .await
            .map_err(database_error)?;
    if !found {
        return Err(PublicApiError::not_found("sandbox not found"));
    }
    Ok(())
}
