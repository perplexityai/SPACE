pub mod admin;
pub mod debug;

pub use pplx_space_control_plane::routes::{
    ApiHttpSpanMetadata, AppState, AppStateError, AuthLookupFailure, E2B_API_PATH_ROOT,
    PUBLIC_API_SHARED_ROOT, authz, e2b, e2b_dedicated_host_router, e2b_path_router,
    hidden_operations, internal_router, m1_openapi_document, metrics, mirror, public,
    public_api_router, public_docs, public_v1_router, rate_limit, rate_limited, router,
    service_router, session_auth, session_auth_router, validate_public_cursor_secret,
};

use axum::{Router, middleware};
use pplx_space_http_server::{HttpServerMakeSpan, http_trace_layer};
use tower_http::cors::CorsLayer;

fn admin_shared_host_router(state: AppState) -> Router<AppState> {
    admin::shared_host_router(state)
}

pub fn shared_host_router(state: AppState) -> Router {
    let public = rate_limited(
        &state,
        public_api_router(state.clone())
            .merge(session_auth_router(state.clone()))
            .merge(e2b_dedicated_host_router(state.clone()))
            .nest(E2B_API_PATH_ROOT, e2b_path_router(state.clone())),
    );
    service_router()
        .merge(internal_router())
        .merge(public)
        .merge(admin_shared_host_router(state.clone()))
        .with_state(state.clone())
        .layer(middleware::from_fn_with_state(
            state,
            metrics::record_sandbox_route_metrics,
        ))
        .layer(http_trace_layer(HttpServerMakeSpan::new(
            ApiHttpSpanMetadata,
        )))
        .layer(CorsLayer::permissive())
}

pub fn dedicated_admin_router(state: AppState) -> Router {
    service_router()
        .merge(session_auth_router(state.clone()))
        .merge(admin::dedicated_host_router(state.clone()))
        .merge(admin::shared_host_router(state.clone()))
        .with_state(state)
        .layer(http_trace_layer(HttpServerMakeSpan::new(
            ApiHttpSpanMetadata,
        )))
        .layer(CorsLayer::permissive())
}
