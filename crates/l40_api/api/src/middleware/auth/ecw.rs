use pplx_space_accounts::OrgId;

use super::core::{AuthApiKey, AuthFederatedOwner, AuthOrg};
use crate::api_surface::ApiSurface;
use crate::e2b::errors::E2bApiError;
use crate::federated_identity::{federated_owner_from_headers, owner_headers_present};
use crate::models::User;
use crate::routes::AppState;
use axum::{
    extract::{Request, State},
    http::HeaderMap,
    middleware::Next,
    response::{IntoResponse, Response},
};

/// Actor resolved alongside the API key, as `ApiKeyAuthContext::actor`
/// describes. Handlers that need an actor are responsible for deciding
/// whether the missing-actor case is fatal and returning a domain error.
#[derive(Debug, Clone)]
pub struct AuthEcwActor(pub Option<User>);

/// Authenticated caller identity for the ECW request-complete log line.
/// Inserted into *response* extensions by [`require_e2b_api_key`] because
/// the request-logging middleware wraps the auth layer and therefore only
/// sees auth-derived context on the response side. Carries opaque ids only
/// — never the API key material itself.
#[derive(Debug, Clone, Copy)]
pub struct EcwCallerIdentity {
    pub api_key_id: uuid::Uuid,
    pub org_id: OrgId,
}

fn api_key(headers: &HeaderMap) -> Option<&str> {
    headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .filter(|v| !v.is_empty())
}

pub async fn require_e2b_api_key(
    State(state): State<AppState>,
    mut request: Request,
    next: Next,
) -> Response {
    let key = api_key(request.headers());

    let Some(key) = key else {
        return E2bApiError::unauthorized().into_response();
    };

    match crate::auth::get_api_key_org(&state.pool, key, ApiSurface::Ecw).await {
        Ok(Some(context)) => {
            let identity = EcwCallerIdentity {
                api_key_id: context.api_key.id,
                org_id: context.org.id,
            };
            let federated = &state.federated_identity;
            let mut federated_owner = None;
            if federated.enabled {
                let has_owner_headers = owner_headers_present(request.headers());
                if context.api_key.federated_owner_assertions_enabled && has_owner_headers {
                    match federated_owner_from_headers(federated, request.headers()) {
                        Ok(owner) => federated_owner = Some(owner),
                        Err(err) => {
                            tracing::warn!(
                                error = %err,
                                api_key_id = %context.api_key.id,
                                "rejected trusted federated ECW request with invalid owner tuple"
                            );
                            return E2bApiError::unauthorized().into_response();
                        }
                    }
                } else if has_owner_headers {
                    // Owner assertions are authorization input only on the
                    // trusted federated integration; reject spoof attempts loudly
                    // instead of silently ignoring the headers.
                    tracing::warn!(
                        api_key_id = %context.api_key.id,
                        "rejected owner assertion headers on untrusted ECW path"
                    );
                    return E2bApiError::unauthorized().into_response();
                }
            }

            request.extensions_mut().insert(AuthApiKey(context.api_key));
            request.extensions_mut().insert(AuthOrg(context.org));
            request.extensions_mut().insert(AuthEcwActor(context.actor));
            if let Some(owner) = federated_owner {
                request.extensions_mut().insert(AuthFederatedOwner(owner));
            }
            let mut response = next.run(request).await;
            response.extensions_mut().insert(identity);
            response
        }
        Ok(None) => E2bApiError::unauthorized().into_response(),
        // Classified for the same reason as `require_auth`, and this
        // gate matters more: it runs before *every* ECW handler, so a lock
        // race on the api-key/org lookup 500s the request before any of the
        // handler-level contention mappings can be reached.
        Err(error) => {
            if error.is_lock_contention() {
                tracing::warn!(%error, "ecw api-key lookup lost a lock race; retryable");
                return E2bApiError::lock_contention().into_response();
            }
            tracing::error!(%error, "ecw api-key lookup failed");
            E2bApiError::internal("Internal server error").into_response()
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod federated_ingress_tests;
