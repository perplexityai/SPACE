//! Native authorization is applied to the whole mounted resource, before its
//! handler can read, mutate, mint a data-plane capability, or replay a response.
//! ECW's legacy-org bridge is intentionally not part of this contract.

use crate::routes::public::error::database_error;
use pplx_space_accounts::{OrgId, UserId};

use axum::{
    extract::{FromRequestParts, Path, Request, State},
    http::{HeaderMap, HeaderValue},
    middleware::Next,
    response::{IntoResponse, Response},
};
use pplx_space_accounts::SandboxOwnerSource;
use pplx_space_postgres_pool::Db;
use pplx_space_public_api::PublicSandboxId;
use sha2::{Digest, Sha256};
use std::collections::HashMap;

use super::error::PublicApiError;
use crate::{
    controllers::sandbox::{SandboxAccessScope, fetch_sandbox},
    federated_identity::{
        FEDERATED_SERVICE_GRANT_EXPIRES_AT_HEADER, FEDERATED_SERVICE_GRANT_HEADER,
        FEDERATED_SERVICE_GRANT_ISSUED_AT_HEADER, FederatedOwner, FederatedServiceGrant,
        federated_service_grant_from_headers,
    },
    middleware::auth::{AuthFederatedOwner, AuthOrg, AuthUser},
    models::Sandbox,
    public_operations::PublicOperationStore,
    routes::AppState,
};

/// The sandbox row [`authorize`] loaded and admitted for this request.
///
/// Sandbox-scoped handlers reuse it through [`authorized_sandbox`] instead of
/// loading the same row again microseconds later. Only the authorization read
/// is shared: handlers still apply their own org check to it, and controller
/// paths that need authoritative routing or lifecycle state keep re-reading it.
#[derive(Debug, Clone)]
pub(crate) struct AuthorizedSandbox(Sandbox);

/// The handler-side owner check for a sandbox-scoped route.
///
/// Uses the row [`authorize`] already admitted when it is for the same sandbox;
/// otherwise (a handler reached without that layer) loads the row exactly as
/// the handlers did before. Either way the row must belong to `org_id`, and a
/// missing or foreign row is the same 404.
pub(super) async fn authorized_sandbox(
    authorized: Option<axum::Extension<AuthorizedSandbox>>,
    db: &Db,
    org_id: OrgId,
    sandbox_id: PublicSandboxId,
) -> Result<Sandbox, PublicApiError> {
    let sandbox = match authorized {
        Some(axum::Extension(AuthorizedSandbox(sandbox)))
            if PublicSandboxId::from(sandbox.id) == sandbox_id =>
        {
            sandbox
        }
        _ => fetch_sandbox(db, sandbox_id.into())
            .await
            .map_err(database_error)?
            .ok_or_else(|| PublicApiError::not_found("sandbox not found"))?,
    };
    if sandbox.org_id != org_id {
        return Err(PublicApiError::not_found("sandbox not found"));
    }
    Ok(sandbox)
}

/// Require an [`AuthorizedSandbox`] row admitted by [`authorize`] for
/// `sandbox_id` and `org_id` without falling back to an org-only lookup.
///
/// Used by handlers that [`authorize`] can also pass through solely for
/// idempotent replay (where no `AuthorizedSandbox` is attached) so a replay
/// pass-through whose idempotency record expired before locked admission cannot
/// fall through to creating a new operation against an out-of-scope sandbox.
pub(super) fn require_authorized_sandbox(
    authorized: Option<axum::Extension<AuthorizedSandbox>>,
    org_id: OrgId,
    sandbox_id: PublicSandboxId,
) -> Result<Sandbox, PublicApiError> {
    let Some(axum::Extension(AuthorizedSandbox(sandbox))) = authorized else {
        return Err(PublicApiError::not_found("sandbox not found"));
    };
    if PublicSandboxId::from(sandbox.id) != sandbox_id || sandbox.org_id != org_id {
        return Err(PublicApiError::not_found("sandbox not found"));
    }
    Ok(sandbox)
}

pub(super) async fn authorize(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    match authorize_request(&state, request).await {
        Ok(request) => next.run(request).await,
        Err(error) => error.into_response(),
    }
}

async fn authorize_request(state: &AppState, request: Request) -> Result<Request, PublicApiError> {
    let (mut parts, body) = request.into_parts();
    if parts
        .extensions
        .get::<axum::extract::MatchedPath>()
        .is_none()
    {
        return Err(PublicApiError::not_found("route not found"));
    }
    let org_id = parts
        .extensions
        .get::<AuthOrg>()
        .ok_or_else(PublicApiError::internal)?
        .0
        .id;
    let owner = parts
        .extensions
        .get::<AuthFederatedOwner>()
        .map(|owner| owner.0.clone());
    let subject_id = owner
        .as_ref()
        .map(|_| {
            parts
                .extensions
                .get::<AuthUser>()
                .map(|actor| actor.0.id)
                .ok_or_else(PublicApiError::internal)
        })
        .transpose()?;
    // A create lookup reads what a create admitted, so it needs the same local
    // owner as the create itself.
    let create_lookup =
        pplx_space_public_api::routes::LOOKUP_SANDBOX_CREATE.relative_runtime_path();
    if owner.is_none()
        && parts.method == axum::http::Method::POST
        && let Some(path) = parts.extensions.get::<axum::extract::MatchedPath>()
        && (path.as_str().ends_with("/sandboxes")
            || path.as_str().ends_with("/volumes")
            || path.as_str().ends_with(create_lookup))
        && !pplx_space_accounts_store::organizations::organization_has_local_owner(
            &state.pool,
            org_id,
        )
        .await
        .map_err(database_error)?
    {
        return Err(PublicApiError::forbidden(
            if path.as_str().ends_with("/volumes") {
                "federated volume creation requires an asserted owner"
            } else if path.as_str().ends_with(create_lookup) {
                "create lookup requires a local organization"
            } else {
                "federated sandbox creation requires an asserted owner and grant"
            },
        ));
    }
    let Path(params) = Path::<HashMap<String, String>>::from_request_parts(&mut parts, state)
        .await
        .map_err(|_| PublicApiError::bad_request("invalid resource path"))?;
    if let Some(raw) = params.get("sandbox_id") {
        // Lifecycle actions share the {sandbox_id} mount with point reads.
        let (raw, custom_action) = match raw.split_once(':') {
            Some((id, action)) => (id, Some(action)),
            None => (raw.as_str(), None),
        };
        // A malformed id names no sandbox, so rejecting it as the handlers do
        // reveals nothing; only a well-formed id is withheld as not found.
        let sandbox_id = super::sandboxes::parse_public_sandbox_id(raw)?;
        let scope = match &owner {
            Some(owner) => SandboxAccessScope::FederatedSubject {
                owner: owner.clone(),
                // The scope's legacy bridge is filtered out below, even if a
                // local row were ever attached to this materialized org.
                legacy_org_id: org_id,
            },
            None => SandboxAccessScope::LocalOrg { org_id },
        };
        let mut sandbox = state
            .sandbox_controller
            .scoped_sandbox(&state.pool, &scope, sandbox_id.into())
            .await
            .map_err(super::sandboxes::controller_error)?;
        if sandbox.is_none() {
            let matched = parts
                .extensions
                .get::<axum::extract::MatchedPath>()
                .ok_or_else(PublicApiError::internal)?
                .as_str();
            let relative = matched
                .strip_prefix(crate::routes::PUBLIC_API_SHARED_ROOT)
                .or_else(|| matched.strip_prefix("/v1"));
            if parts.method == axum::http::Method::DELETE
                && relative
                    == Some(pplx_space_public_api::routes::DELETE_SANDBOX.relative_runtime_path())
            {
                // Deleted targets have no live owner row, and neither has a
                // target whose create has yet to record it. Only an exact
                // replay of an operation in the caller's owner scope, or a
                // create in flight there, may pass. The handler rechecks the
                // replay under its admission lock and the create org-wide.
                let namespaced = subject_id
                    .map(|subject_id| {
                        let mut headers = parts.headers.clone();
                        namespace_idempotency_key(&mut headers, subject_id).map(|()| headers)
                    })
                    .transpose()?;
                let headers = namespaced.as_ref().unwrap_or(&parts.headers);
                let replay = async || {
                    super::sandboxes::delete_replay_in_owner_scope(
                        &state.pool,
                        org_id,
                        subject_id,
                        headers,
                        sandbox_id,
                    )
                    .await
                };
                let mut admitted = replay().await?
                    || PublicOperationStore::new(state.pool.clone())
                        .sandbox_create_in_flight_in_owner_scope(org_id, subject_id, sandbox_id)
                        .await?;
                if !admitted {
                    // A create that succeeds commits its row before it leaves
                    // queued or running, so one that finished since the first
                    // read has a row by now.
                    sandbox = state
                        .sandbox_controller
                        .scoped_sandbox(&state.pool, &scope, sandbox_id.into())
                        .await
                        .map_err(super::sandboxes::controller_error)?;
                    // A delete with this key that canceled the create recorded
                    // the key in the same commit, so a retry that saw the
                    // create end sees the key.
                    admitted = sandbox.is_none() && replay().await?;
                }
                if admitted {
                    if let Some(headers) = namespaced {
                        parts.headers = headers;
                    }
                    return Ok(Request::from_parts(parts, body));
                }
            } else if parts.method == axum::http::Method::POST
                && custom_action == Some("fork")
                && relative
                    == Some(pplx_space_public_api::routes::FORK_SANDBOX.relative_runtime_path())
            {
                // A fork that already committed can be retried after the source
                // sandbox is deleted. Allow pass-through only when the key names
                // an existing Native `:fork` operation in the caller's owner
                // scope; the fork handler then verifies the exact request
                // fingerprint (returning 202 on match or 409 on mismatch) while
                // unknown keys continue to return 404.
                let namespaced = subject_id
                    .map(|subject_id| {
                        let mut headers = parts.headers.clone();
                        namespace_idempotency_key(&mut headers, subject_id).map(|()| headers)
                    })
                    .transpose()?;
                let headers = namespaced.as_ref().unwrap_or(&parts.headers);
                if super::fork::fork_replay_in_owner_scope(&state.pool, org_id, subject_id, headers)
                    .await?
                {
                    if let Some(headers) = namespaced {
                        parts.headers = headers;
                    }
                    return Ok(Request::from_parts(parts, body));
                }
            }
        }
        let Some(sandbox) = sandbox else {
            return Err(PublicApiError::not_found("sandbox not found"));
        };
        if owner.is_some() && sandbox.owner_source != SandboxOwnerSource::FederatedIdentity {
            return Err(PublicApiError::not_found("sandbox not found"));
        }
        if let Some(owner) = &owner
            && let Some(grant) = optional_grant(&parts.headers)?
        {
            // This precedes wake/restore enqueue and command/file access that
            // may wake a suspended sandbox. Never renew another subject's grant.
            state
                .sandbox_controller
                .upsert_federated_service_grant(&state.pool, sandbox.id, owner, &grant)
                .await
                .map_err(super::sandboxes::controller_error)?;
        }
        // The grant lives in its own table, so the row is unchanged by the upsert.
        parts.extensions.insert(AuthorizedSandbox(sandbox));
    } else if let Some(raw) = params.get("volume_id") {
        let owner = owner.as_ref().zip(subject_id);
        let volume = super::volumes::authorize_volume(state, org_id, owner, raw).await?;
        parts.extensions.insert(volume);
    } else if let Some(raw) = params.get("operation_id") {
        // As for sandboxes: malformed is the handler's 400, unseen is 404.
        let operation_id = super::operations::parse_operation_id(raw)?;
        if !PublicOperationStore::new(state.pool.clone())
            .operation_in_owner_scope(org_id, subject_id, operation_id)
            .await?
        {
            return Err(PublicApiError::not_found("operation not found"));
        }
    } else if owner.is_some() {
        let matched = parts
            .extensions
            .get::<axum::extract::MatchedPath>()
            .ok_or_else(PublicApiError::internal)?
            .as_str();
        let relative = matched
            .strip_prefix(crate::routes::PUBLIC_API_SHARED_ROOT)
            .or_else(|| matched.strip_prefix("/v1"))
            .ok_or_else(PublicApiError::internal)?;
        // Do not implicitly grant org-wide credential/admin surfaces to an
        // asserted subject. All sandbox-scoped routes were checked above.
        // POST /volumes binds the new volume to the asserted owner and
        // namespaces retries by subject; it grants no access to existing volumes.
        if !matches!(
            relative,
            "/sandboxes" | "/templates" | "/templates/{template_name}" | "/volumes"
        ) {
            return Err(PublicApiError::forbidden(
                "operation does not support an asserted owner",
            ));
        }
    }
    if let Some(subject_id) = subject_id {
        namespace_idempotency_key(&mut parts.headers, subject_id)?;
    }
    Ok(Request::from_parts(parts, body))
}

pub(super) fn required_grant(
    headers: &HeaderMap,
    owner: Option<&FederatedOwner>,
) -> Result<Option<FederatedServiceGrant>, PublicApiError> {
    owner
        .map(|_| {
            federated_service_grant_from_headers(headers)
                .map_err(|_| PublicApiError::forbidden("invalid federated service grant"))
        })
        .transpose()
}

fn optional_grant(headers: &HeaderMap) -> Result<Option<FederatedServiceGrant>, PublicApiError> {
    if [
        FEDERATED_SERVICE_GRANT_HEADER,
        FEDERATED_SERVICE_GRANT_EXPIRES_AT_HEADER,
        FEDERATED_SERVICE_GRANT_ISSUED_AT_HEADER,
    ]
    .iter()
    .any(|name| headers.contains_key(*name))
    {
        federated_service_grant_from_headers(headers)
            .map(Some)
            .map_err(|_| PublicApiError::forbidden("invalid federated service grant"))
    } else {
        Ok(None)
    }
}

fn namespace_idempotency_key(
    headers: &mut HeaderMap,
    subject_id: UserId,
) -> Result<(), PublicApiError> {
    if !headers.contains_key("idempotency-key") {
        return Ok(());
    }
    // Check the caller's key before it is replaced by its hash, so a
    // federated caller meets the same header limits as every other caller.
    let key = crate::routes::mirror::idempotency_key(headers)?;
    let key = key.as_str();
    // The existing store namespace is org + route + key. Add the durable
    // materialized subject without a schema change; never hash mutable flags.
    let mut hash = Sha256::new();
    hash.update(subject_id.as_uuid().as_bytes());
    hash.update(key.as_bytes());
    let value = format!("native-owner-{}", hex::encode(hash.finalize()));
    headers.insert(
        "idempotency-key",
        HeaderValue::from_str(&value).map_err(|_| PublicApiError::internal())?,
    );
    Ok(())
}

#[cfg(test)]
mod tests;
