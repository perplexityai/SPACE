use crate::routes::public::error::database_error;

use crate::external_console::ExternalConsoleAuth;
use crate::federated_identity::FederatedOwner;
use crate::models::{ApiKey, Organization, User};
use crate::routes::AppState;
use crate::routes::public::error::PublicApiError;
use axum::{
    extract::{Request, State},
    http::HeaderMap,
    middleware::Next,
    response::{IntoResponse, Response},
};

/// Authenticated user, inserted into request extensions by the auth middleware.
#[derive(Debug, Clone)]
pub struct AuthUser(pub User);

/// Authenticated user's organization, inserted into request extensions by the auth middleware.
#[derive(Debug, Clone)]
pub struct AuthOrg(pub Organization);

/// Authenticated service credential, inserted into request extensions by the
/// ECW auth middleware and by [`super::require_native_auth`].
#[derive(Debug, Clone)]
pub struct AuthApiKey(pub ApiKey);

/// Upstream owner asserted by a trusted federated integration, inserted into
/// request extensions only when federated identity is enabled and the request
/// authenticated with a trusted federated API key.
#[derive(Debug, Clone)]
pub struct AuthFederatedOwner(pub FederatedOwner);

pub(crate) fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .filter(|v| !v.is_empty())
}

/// Insert the principal a console gate resolved and continue.
pub(super) async fn run_as_console_user(
    mut request: Request,
    next: Next,
    user: User,
    org: Organization,
) -> Response {
    request.extensions_mut().insert(AuthUser(user));
    request.extensions_mut().insert(AuthOrg(org));
    next.run(request).await
}

/// Console session auth for the `/auth/v1` routes.
///
/// With an external console authenticator installed, a console request
/// passes only with an admitted assertion. Any other request is refused, and a
/// bearer session token is ignored so an old password session cannot bypass
/// the mode, unless some account is listed for password sessions: then a
/// request without the console header authenticates with a session of a
/// listed account as in password mode, and any other session is invalid.
pub async fn require_auth(State(state): State<AppState>, request: Request, next: Next) -> Response {
    if let Some(external_console) = &state.external_console {
        let method = request.method().clone();
        match external_console
            .resolve(&state.pool, &method, request.headers())
            .await
        {
            ExternalConsoleAuth::Principal(principal) => {
                let (user, org) = *principal;
                return run_as_console_user(request, next, user, org).await;
            }
            ExternalConsoleAuth::NotConsole if state.password_sessions_possible() => {}
            ExternalConsoleAuth::NotConsole => {
                return PublicApiError::unauthorized("Console sign-in is required").into_response();
            }
            ExternalConsoleAuth::Denied(error) => return error.into_response(),
        }
    }

    let token = bearer_token(request.headers());

    let Some(token) = token else {
        return crate::routes::public::error::PublicApiError::unauthorized(
            "Missing or invalid Authorization header",
        )
        .into_response();
    };

    match state.session_user(token).await {
        Ok(Some((user, org))) => run_as_console_user(request, next, user, org).await,
        Ok(None) => {
            crate::routes::public::error::PublicApiError::unauthorized("Invalid or expired session")
                .into_response()
        }
        // Classified rather than a bare `internal()`: this gate runs before
        // every authenticated console request, so a lock race on the session
        // lookup would 500 the request before the handler's own 503 could ever
        // be reached.
        Err(error) => database_error(error).into_response(),
    }
}

#[cfg(test)]
mod tests;
