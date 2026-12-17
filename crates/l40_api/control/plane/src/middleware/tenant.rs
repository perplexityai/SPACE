//! The tenant layer for the native `/v1` and ECW APIs; see
//! `pplx-space-tenant-http`.
//!
//! Mounted inside key auth (`require_native_auth`, `require_e2b_api_key` and
//! the file-upload capability check), so an unauthenticated request is
//! refused for its credentials first. Every route on both routers runs it.

use axum::response::{IntoResponse, Response};
use pplx_space_tenant_http::{InvalidTenant, TenantLayer};

/// The native `/v1` API: 400 in the public error envelope.
pub const NATIVE: TenantLayer = TenantLayer::new("native", refuse_native);

/// The E2B-compatible API: 400 in the E2B error envelope.
pub const ECW: TenantLayer = TenantLayer::new("ecw", refuse_ecw);

fn refuse_native(error: InvalidTenant) -> Response {
    crate::routes::public::error::PublicApiError::bad_request(error.to_string()).into_response()
}

fn refuse_ecw(error: InvalidTenant) -> Response {
    crate::e2b::errors::E2bApiError::bad_request(error.to_string()).into_response()
}
