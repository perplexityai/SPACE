use axum::{
    Json, Router,
    extract::{Extension, State},
    http::{HeaderMap, StatusCode},
    middleware,
    response::{IntoResponse, Response},
};
use pplx_space_accounts_store::{NewSession, clusters, organizations, sessions, users};
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{Db, DbError};
use serde::Serialize;
use uuid::Uuid;

use super::AppState;
use crate::{
    auth::{generate_session_token, hash_token},
    external_console::{ConsoleAuthConfig, is_console_request},
    middleware::auth::{AuthExternalEmail, AuthOrg, AuthUser, bearer_token, require_auth},
    models::{Cluster, ConsoleSignIn, LoginRequest, LoginResponse, Organization, User},
};

const SESSION_TTL_SECONDS: i64 = 60 * 60 * 24 * 7;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
enum ConsoleSubstrate {
    Space,
    K8s,
}

impl ConsoleSubstrate {
    fn from_managed_by(managed_by: &str) -> Self {
        match managed_by.parse::<SubstrateKind>() {
            Ok(SubstrateKind::Kubernetes) => Self::K8s,
            Ok(SubstrateKind::Space) | Err(_) => Self::Space,
        }
    }
}

#[derive(Serialize)]
struct ExternalIdentity {
    email: String,
}

#[derive(Serialize)]
struct MeResponse {
    user: User,
    org: Organization,
    substrate: ConsoleSubstrate,
    #[serde(skip_serializing_if = "Option::is_none")]
    external_identity: Option<ExternalIdentity>,
}

#[derive(Debug, thiserror::Error)]
enum AuthRouteError {
    #[error("Invalid email or password")]
    InvalidCredentials,
    #[error("Missing or invalid Authorization header")]
    MissingBearerToken,
    /// External console mode, for a console request or an account not
    /// listed for password sessions: identity comes from the console's
    /// sign-in provider, so this process issues it no password session.
    #[error("Password sign-in is disabled; sign in through the console's identity provider")]
    PasswordLoginDisabled,
    #[error("Internal server error")]
    Internal(#[source] DbError),
    /// The signed-in user's organization row is missing at login.
    #[error("Internal server error")]
    MissingOrganization(#[source] MissingRow),
    /// The `clusters` row is missing.
    #[error("Internal server error")]
    MissingCluster(#[source] MissingRow),
    #[error("Internal server error")]
    Password(#[from] bcrypt::BcryptError),
    #[error("Internal server error")]
    Verifier(#[from] crate::auth::VerifierUnavailable),
    /// A statement lost a race for a lock. The login path reads `users` and
    /// inserts a `sessions` row, and the session delete takes a row lock, so
    /// any of them can abort with `55P03` under the role-level bound; the
    /// identical request succeeds on retry.
    ///
    /// The whole contention set answers 503 here, unlike the `/admin` surface
    /// (see `admin::support::db_error`), which reserves a 409 for
    /// `40001`/`40P01`. That 409 says "your write raced another admin write",
    /// which is not something to tell someone trying to log in.
    #[error("operation conflicted with a concurrent change; retry the request")]
    Contended,
}

/// A row these routes read unconditionally is missing: the organization of
/// the user signing in, or the `clusters` row. It displays as the driver's
/// missing-row error.
#[derive(Debug, thiserror::Error)]
#[error("no rows returned by a query that expected to return at least one row")]
struct MissingRow;

/// Classify rather than derive `#[from]`: the derive would send every SQLSTATE
/// to `Internal`, and a lost lock race is not an internal failure.
impl From<DbError> for AuthRouteError {
    fn from(error: DbError) -> Self {
        if error.is_lock_contention() {
            tracing::warn!(%error, "session auth statement lost a lock race; retryable");
            return Self::Contended;
        }
        Self::Internal(error)
    }
}

impl AuthRouteError {
    fn status(&self) -> StatusCode {
        match self {
            Self::InvalidCredentials | Self::MissingBearerToken => StatusCode::UNAUTHORIZED,
            Self::PasswordLoginDisabled => StatusCode::FORBIDDEN,
            Self::Internal(_)
            | Self::MissingOrganization(_)
            | Self::MissingCluster(_)
            | Self::Password(_)
            | Self::Verifier(_) => StatusCode::INTERNAL_SERVER_ERROR,
            Self::Contended => StatusCode::SERVICE_UNAVAILABLE,
        }
    }
}

impl IntoResponse for AuthRouteError {
    fn into_response(self) -> Response {
        // Delegated for the contention case only: `ControllerError`'s renderer
        // already produces this surface's `{"error": …}` body, attaches the
        // paced `Retry-After` (an un-hinted retryable 503 makes the console
        // retry at RTT against the row that is already contended), and records
        // `otel.status_description` on the span. Hand-rolling it here dropped
        // the last of those.
        if matches!(self, Self::Contended) {
            return crate::controllers::ControllerError::lock_contention().into_response();
        }
        let status = self.status();
        (
            status,
            Json(serde_json::json!({ "error": self.to_string() })),
        )
            .into_response()
    }
}

pub(super) const ROOT: &str = "/auth/v1";

catalog_routes! {
    public_routes, PUBLIC_OPERATIONS;
    "/config" => GET(auth_config);
    "/sessions" => POST(create_session);
}

catalog_routes! {
    protected_routes, PROTECTED_OPERATIONS;
    "/me" => GET(me);
    "/cluster" => GET(cluster);
    "/session" => DELETE(delete_current_session);
}

pub fn router(state: AppState) -> Router<AppState> {
    let protected = protected_routes().layer(middleware::from_fn_with_state(state, require_auth));
    Router::new().nest(ROOT, public_routes().merge(protected))
}

/// Unauthenticated auth-mode discovery, so the console can choose between its
/// password form and the external sign-in flow before it holds a credential.
async fn auth_config(State(state): State<AppState>) -> Response {
    let config = state
        .external_console
        .as_ref()
        .map_or(ConsoleAuthConfig::Password, |external_console| {
            external_console.auth_config()
        });
    (
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(config),
    )
        .into_response()
}

async fn create_session(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<LoginRequest>,
) -> Result<Json<LoginResponse>, AuthRouteError> {
    if state.external_console.is_none() {
        return Ok(Json(
            create_session_for_password(&state.pool, request).await?,
        ));
    }
    // A console request in external mode authenticates with its assertion
    // alone, so it never obtains a password session. Any other login must
    // name a listed account; that is decided before the database is read, so
    // an unlisted email is refused the same way and in the same time whether
    // or not the account exists.
    if is_console_request(&headers) || !state.password_session_allowed(&request.email) {
        crate::metrics::auth::external_console_password_session("login_refused");
        return Err(AuthRouteError::PasswordLoginDisabled);
    }
    let result = create_session_for_password(&state.pool, request).await;
    match &result {
        Ok(_) => crate::metrics::auth::external_console_password_session("login_accepted"),
        Err(AuthRouteError::InvalidCredentials) => {
            crate::metrics::auth::external_console_password_session("login_invalid");
        }
        Err(_) => {}
    }
    Ok(Json(result?))
}

async fn me(
    State(state): State<AppState>,
    Extension(AuthUser(user)): Extension<AuthUser>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    external_email: Option<Extension<AuthExternalEmail>>,
) -> Json<MeResponse> {
    Json(MeResponse {
        user,
        org,
        substrate: ConsoleSubstrate::from_managed_by(state.sandbox_controller.managed_by()),
        external_identity: external_email
            .map(|Extension(AuthExternalEmail(email))| ExternalIdentity { email }),
    })
}

async fn cluster(State(state): State<AppState>) -> Result<Json<Cluster>, AuthRouteError> {
    Ok(Json(fetch_cluster(&state.pool).await?))
}

async fn delete_current_session(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<StatusCode, AuthRouteError> {
    // A console request in external mode has no SPACE session to revoke: the
    // console ends the provider session through its logout URL. A bearer
    // token sent anyway is left alone, because this request did not
    // authenticate with it. With accounts listed for password sessions, a
    // request without the console header authenticated with a listed
    // account's bearer session in `require_auth`, so that session is the one
    // to revoke.
    if state.external_console.is_some()
        && (is_console_request(&headers) || !state.password_sessions_possible())
    {
        return Ok(StatusCode::NO_CONTENT);
    }
    let token = bearer_token(&headers).ok_or(AuthRouteError::MissingBearerToken)?;
    delete_session(&state.pool, token).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn create_session_for_password(
    db: &Db,
    request: LoginRequest,
) -> Result<LoginResponse, AuthRouteError> {
    // Taken before the transaction, so a login waiting for a slot holds no
    // connection or lock; released when the password check ends.
    let slot = crate::auth::password_verification_slot().await?;
    let mut tx = db.begin().await?;
    // Hold the password read through session insertion so resets revoke every
    // session authenticated with the old password.
    let Some(user) = users::share_lock_user_by_email(&mut tx, &request.email).await? else {
        return Err(AuthRouteError::InvalidCredentials);
    };

    if !user.password_login_configured()
        || !crate::auth::verify_password_blocking(
            request.password,
            user.password_hash.clone(),
            slot,
        )
        .await??
    {
        return Err(AuthRouteError::InvalidCredentials);
    }

    let org = organizations::get_organization(&mut tx, user.org_id)
        .await?
        .ok_or(AuthRouteError::MissingOrganization(MissingRow))?;

    let (token, token_hash) = generate_session_token();
    sessions::create_session(
        &mut tx,
        NewSession {
            id: Uuid::now_v7(),
            user_id: user.id,
            token_hash: &token_hash,
            ttl_seconds: SESSION_TTL_SECONDS,
        },
    )
    .await?;
    tx.commit().await?;

    Ok(LoginResponse { token, user, org })
}

async fn delete_session(db: &Db, raw_token: &str) -> Result<(), AuthRouteError> {
    let token_hash = hash_token(raw_token);
    sessions::delete_session_by_token_hash(db, &token_hash).await?;
    Ok(())
}

async fn fetch_cluster(db: &Db) -> Result<Cluster, AuthRouteError> {
    clusters::get_cluster(db)
        .await?
        .ok_or(AuthRouteError::MissingCluster(MissingRow))
}

#[cfg(test)]
mod tests;
