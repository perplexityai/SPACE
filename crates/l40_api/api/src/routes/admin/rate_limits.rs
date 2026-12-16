//! `GET` and `PUT /rate-limits`: the cluster-wide request-rate limits, as
//! kept in the ConfigMap space-api's pods read at startup
//! (`pplx-space-request-rate-limits-configmap`). A `PUT` stores them and
//! rotates the API pods, so it answers once the rotation is requested, not
//! once it is done.

use axum::{
    Extension, Json,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::json;

use crate::middleware::auth::AuthUser;
use crate::routes::AppState;
use crate::routes::admin::support::require_managing_org_admin;

/// The admin API's handle on the stored limits: none unless the process names
/// a ConfigMap, which takes a build with the `kubernetes` feature.
#[derive(Clone, Default)]
pub struct RateLimitSettings {
    #[cfg(feature = "kubernetes")]
    store: Option<pplx_space_request_rate_limits_configmap::LimitsStore>,
}

impl RateLimitSettings {
    #[cfg(feature = "kubernetes")]
    pub async fn from_env() -> Result<Self, String> {
        use pplx_space_request_rate_limits_configmap::{LimitsStore, LimitsStoreConfig};
        let Some(config) = LimitsStoreConfig::from_env().map_err(|error| error.to_string())? else {
            return Ok(Self::default());
        };
        Ok(Self {
            store: Some(LimitsStore::connect(config).await?),
        })
    }

    #[cfg(not(feature = "kubernetes"))]
    pub async fn from_env() -> Result<Self, String> {
        const CONFIGMAP_ENV: &str = "SPACE_API_RATE_LIMITS_CONFIGMAP";
        match std::env::var(CONFIGMAP_ENV) {
            Ok(name) if !name.trim().is_empty() => Err(format!(
                "{CONFIGMAP_ENV} needs a build with the kubernetes feature"
            )),
            _ => Ok(Self::default()),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
// Only a `kubernetes` build reads the fields; elsewhere the route answers 404.
#[cfg_attr(not(feature = "kubernetes"), expect(dead_code))]
pub(super) struct ReplaceRateLimitsRequest {
    /// The limits document, as JSON text: `{"default": <rps>, "<METHOD
    /// /route>": <rps>}`.
    limits: String,
    /// The `version` the editor loaded; `null` when nothing was stored.
    version: Option<String>,
}

pub(super) async fn get_rate_limits(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
) -> Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    #[cfg(feature = "kubernetes")]
    if let Some(store) = &state.rate_limit_settings.store {
        return match store.get().await {
            Ok(stored) => kube::response(stored),
            Err(error) => kube::store_error(&error),
        };
    }
    unconfigured()
}

pub(super) async fn replace_rate_limits(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    Json(request): Json<ReplaceRateLimitsRequest>,
) -> Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    #[cfg(feature = "kubernetes")]
    if let Some(store) = &state.rate_limit_settings.store {
        return match store
            .replace(&request.limits, request.version.as_deref(), &actor.email)
            .await
        {
            Ok(stored) => kube::response(stored),
            Err(error) => kube::store_error(&error),
        };
    }
    let _ = request;
    unconfigured()
}

fn unconfigured() -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "error": "rate limit editing is not configured on this cluster" })),
    )
        .into_response()
}

#[cfg(feature = "kubernetes")]
mod kube {
    use axum::{
        Json,
        http::StatusCode,
        response::{IntoResponse, Response},
    };
    use pplx_space_request_rate_limits::DEFAULT_RPS;
    use pplx_space_request_rate_limits_configmap::{LimitsStoreError, StoredLimits};
    use serde::Serialize;
    use serde_json::json;

    #[derive(Debug, Serialize)]
    struct RateLimitsResponse {
        #[serde(flatten)]
        stored: StoredLimits,
        /// The limit of a route not listed when the document has no
        /// `default`, and of every route when no document is stored.
        default_rps: f64,
    }

    pub(super) fn response(stored: StoredLimits) -> Response {
        Json(RateLimitsResponse {
            stored,
            default_rps: DEFAULT_RPS,
        })
        .into_response()
    }

    pub(super) fn store_error(error: &LimitsStoreError) -> Response {
        let status = match error {
            LimitsStoreError::Invalid(_) => StatusCode::BAD_REQUEST,
            LimitsStoreError::Conflict => StatusCode::CONFLICT,
            LimitsStoreError::RotationFailed { .. } | LimitsStoreError::Kubernetes(_) => {
                tracing::warn!(%error, "rate limit settings request failed");
                // Not a 502: an edge proxy in front of the console may
                // replace that with its own page, losing the message.
                StatusCode::SERVICE_UNAVAILABLE
            }
        };
        (status, Json(json!({ "error": error.to_string() }))).into_response()
    }
}
