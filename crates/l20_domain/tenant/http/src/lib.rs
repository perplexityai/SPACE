//! `x-tenant-id` at the HTTP edge: the tenant layer every native, ECW and
//! data plane API route runs, shared by `space-api` and the data plane.
//!
//! The layer parses the header with [`Tenant::from_header_values`]. No
//! header is [`Tenant::Unset`] and the request goes on; one hyphenated,
//! non-nil UUID is [`Tenant::Named`]; an empty, repeated, non-UUID or nil
//! value is refused with 400 in the surface's own error envelope. SPACE
//! trusts the caller and runs no other check on the value. See
//! `docs/space/rfcs/2026-12-07-tenant-identity.md`.
//!
//! The resolved [`Tenant`] goes into the request extensions and onto the
//! request span (never a metric tag: a tag per tenant is unbounded
//! cardinality), and `space.api.tenant_resolved{surface,source}` counts it.

use axum::{
    extract::{Request, State},
    http::{HeaderMap, HeaderValue},
    middleware::Next,
    response::Response,
};
use pplx_space_metrics_emit::{counter, metric_vocabulary, tag};
pub use pplx_space_tenant::{InvalidTenant, TENANT_ID_HEADER, Tenant, TenantId};
use tracing::Instrument;

#[cfg(test)]
mod tests;

metric_vocabulary! {
    /// Where a request's tenant came from.
    TenantSource {
        /// The caller sent `x-tenant-id`.
        Header => "header",
        /// The caller sent none: [`Tenant::Unset`].
        Unset => "unset",
    }
}

/// The tenant `headers` name; see [`Tenant::from_header_values`].
pub fn tenant_from_headers(headers: &HeaderMap) -> Result<Tenant, InvalidTenant> {
    Tenant::from_header_values(
        headers
            .get_all(TENANT_ID_HEADER)
            .iter()
            .map(HeaderValue::as_bytes),
    )
}

/// The client-facing message for a refused value, as a `&'static str` for
/// envelopes that only take static messages.
#[must_use]
pub const fn invalid_tenant_message(error: InvalidTenant) -> &'static str {
    match error {
        InvalidTenant::Empty => "x-tenant-id must not be empty",
        InvalidTenant::Repeated => "x-tenant-id must be sent at most once",
        InvalidTenant::NotUuid => "x-tenant-id must be a hyphenated UUID",
        InvalidTenant::Nil => {
            "x-tenant-id must not be the nil UUID; omit the header to send no tenant"
        }
    }
}

/// One mount of the tenant layer: the surface it serves, which is its metric
/// tag, and how that surface refuses a bad value.
#[derive(Debug, Clone, Copy)]
pub struct TenantLayer {
    surface: &'static str,
    refuse: fn(InvalidTenant) -> Response,
}

impl TenantLayer {
    /// A layer for `surface` (a fixed, low-cardinality tag such as `native`)
    /// that answers a refused value with `refuse`, which should be a 400 in
    /// the surface's envelope.
    #[must_use]
    pub const fn new(surface: &'static str, refuse: fn(InvalidTenant) -> Response) -> Self {
        Self { surface, refuse }
    }

    /// The surface tag.
    #[must_use]
    pub const fn surface(self) -> &'static str {
        self.surface
    }
}

/// The tenant layer: mount with
/// `axum::middleware::from_fn_with_state(layer, resolve_tenant)`.
pub async fn resolve_tenant(
    State(layer): State<TenantLayer>,
    mut request: Request,
    next: Next,
) -> Response {
    let tenant = match tenant_from_headers(request.headers()) {
        Ok(tenant) => tenant,
        Err(error) => return (layer.refuse)(error),
    };
    let (source, span) = match tenant {
        Tenant::Named(id) => (
            TenantSource::Header,
            tracing::info_span!("tenant", tenant_id = %id),
        ),
        Tenant::Unset => (
            TenantSource::Unset,
            tracing::info_span!("tenant", tenant_id = "unset"),
        ),
    };
    counter(
        "space.api.tenant_resolved",
        1,
        &[tag("surface", layer.surface), tag("source", source)],
    );
    request.extensions_mut().insert(tenant);
    next.run(request).instrument(span).await
}
