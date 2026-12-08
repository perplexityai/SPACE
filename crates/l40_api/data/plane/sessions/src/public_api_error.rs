//! The public API's answer for the session store's errors. The conversion
//! lives here, beside the error, because neither that error nor
//! `PublicApiError` belongs to the api crate that returns it.

use pplx_space_public_api_http::PublicApiError;
use pplx_space_public_operation_engine::public_api_error::database_error;

impl From<crate::PublicSessionStoreError> for PublicApiError {
    fn from(error: crate::PublicSessionStoreError) -> Self {
        match error {
            crate::PublicSessionStoreError::IdempotencyConflict => Self::idempotency_conflict(
                "idempotency key was already used with a different request",
            ),
            crate::PublicSessionStoreError::SessionEnded => Self::conflict_with_reason(
                "session was revoked or has ended; create a new session with a new idempotency key",
                pplx_space_public_api::CONFLICT_REASON_SESSION_ENDED,
            ),
            crate::PublicSessionStoreError::Sql(error) => database_error(error),
            other => {
                tracing::error!(error = %other, "public session store error");
                Self::internal()
            }
        }
    }
}
