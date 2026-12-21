//! Sandbox binding keys: a caller-chosen key that names at most one sandbox
//! create, for a client that drives sandboxes under identifiers of its own
//! and may lose its memory of a create between sending it and reading the
//! answer.
//!
//! `POST` creates the key's sandbox, or answers with the create the key
//! already holds for as long as the key exists, not only while an
//! idempotency record is retained. `DELETE` releases the key: it returns the
//! sandbox the key holds for the caller to delete, and from then on the key
//! takes no create, so a create still in flight when the caller gave the
//! key up cannot leave a sandbox the caller no longer knows about.
//!
//! The routes serve local organization credentials only; `owner_scope`
//! refuses every other caller before a handler runs.

use axum::{
    Extension, Json,
    extract::{Path, State},
    response::IntoResponse,
};
use pplx_space_guest_process::IdempotencyKey;
use pplx_space_public_api::{CreateSandboxRequest, ReleaseSandboxBindingResponse};
use pplx_space_public_api_http::PublicJson;
use pplx_space_tenant::Tenant;

use super::{error::PublicApiError, sandboxes};
use crate::{
    middleware::auth::{AuthOrg, AuthUser},
    public_operations::PublicOperationStore,
    routes::AppState,
};

/// The longest binding key, in bytes. Only this handler keeps the bound:
/// the `public_sandbox_bindings` table stores whatever key it is given.
const MAX_BINDING_KEY_BYTES: usize = 128;

/// A binding key travels in the request path, so it is an opaque token of
/// unreserved URL characters.
fn parse_binding_key(raw: &str) -> Result<IdempotencyKey, PublicApiError> {
    let invalid = || {
        PublicApiError::bad_request(
            "sandbox binding key must be 1 to 128 characters of A-Z, a-z, 0-9, '-', '_' or '.'",
        )
    };
    if raw.is_empty()
        || raw.len() > MAX_BINDING_KEY_BYTES
        || !raw
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err(invalid());
    }
    IdempotencyKey::parse(raw).map_err(|_| invalid())
}

pub async fn create_bound_sandbox(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    Extension(tenant): Extension<Tenant>,
    Path(binding_key): Path<String>,
    PublicJson(request): PublicJson<CreateSandboxRequest>,
) -> Result<impl IntoResponse, PublicApiError> {
    let binding_key = parse_binding_key(&binding_key)?;
    sandboxes::admit_native_create(
        &state,
        org.id,
        actor.id,
        sandboxes::NativeCreateKey::binding(&binding_key),
        request,
        None,
        None,
        tenant,
    )
    .await
}

pub async fn release_sandbox_binding(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    Path(binding_key): Path<String>,
) -> Result<Json<ReleaseSandboxBindingResponse>, PublicApiError> {
    let binding_key = parse_binding_key(&binding_key)?;
    let bound = PublicOperationStore::new(state.pool.clone())
        .release_sandbox_binding(org.id, &binding_key)
        .await?;
    Ok(Json(ReleaseSandboxBindingResponse {
        sandbox_id: bound.map(|bound| bound.sandbox_id),
    }))
}
