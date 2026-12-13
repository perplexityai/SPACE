//! The Native error contract lives in `pplx-space-public-api-http`; this
//! module answers api's own store and database errors.
//! `pplx-space-public-operation-engine` and `pplx-space-data-plane-sessions`
//! convert their own store errors.

pub use pplx_space_public_api_http::{
    PublicApiError, normalize_public_error_response, public_route_not_found, with_retry_after_hint,
};

#[cfg(test)]
pub(crate) use pplx_space_public_api_http::error_contract;

/// A retryable-contention response for `error`, or `None` if it is a real
/// failure. Logged here so a bounded lock wait lands at `warn` rather than the
/// `error` level a genuine fault deserves.
///
/// `pub(crate)` for the `PublicApiError`-shaped call sites outside this module
/// — the `/admin` session and authz middleware and the admin sandbox lookup —
/// which keep their own per-site `error!` (it carries the actor and target ids
/// this one does not) and so branch on this rather than going through
/// [`database_error`].
///
/// This and [`database_error`] take any [`crate::controllers::DbErrorLike`]:
/// a store's `DbError`, or a [`crate::routes::AuthLookupFailure`] from a
/// session user lookup.
pub(crate) fn lock_contention_error(
    error: &impl crate::controllers::DbErrorLike,
) -> Option<PublicApiError> {
    if !error.is_lock_contention() {
        return None;
    }
    tracing::warn!(error = %error, "public api statement lost a lock race; retryable");
    Some(PublicApiError::lock_contention())
}

/// The public answer for a failed database statement: a retryable 503 for a
/// lost lock race, otherwise a logged 500.
pub(crate) fn database_error(error: impl crate::controllers::DbErrorLike) -> PublicApiError {
    if let Some(contended) = lock_contention_error(&error) {
        return contended;
    }
    tracing::error!(error = %error, "public api database error");
    PublicApiError::internal()
}

#[cfg(test)]
mod tests;
