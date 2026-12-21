//! The public API's answer for the engine's store and admission errors. The
//! conversions live here, beside the errors, because neither those errors nor
//! `PublicApiError` belong to the api crate that returns them.
//! `pplx-space-data-plane-sessions` answers its session store's database
//! errors through [`database_error`] too.

use pplx_space_public_api_http::PublicApiError;
use pplx_space_substrate::controller_error::DbErrorLike;

impl From<crate::public_operations::PublicOperationStoreError> for PublicApiError {
    fn from(error: crate::public_operations::PublicOperationStoreError) -> Self {
        if let crate::public_operations::PublicOperationStoreError::Sql(error) = &error
            && let Some(contended) = lock_contention_error(error)
        {
            return contended;
        }
        // The loser of a race for a sandbox binding key recorded nothing;
        // its retry reads what the winner left.
        if matches!(
            error,
            crate::public_operations::PublicOperationStoreError::SandboxBindingTaken
        ) {
            return Self::lock_contention();
        }
        tracing::error!(error = %error, "public operation store error");
        Self::internal()
    }
}

impl From<crate::public_operations::ResponseAdmissionError> for PublicApiError {
    fn from(error: crate::public_operations::ResponseAdmissionError) -> Self {
        match error {
            crate::public_operations::ResponseAdmissionError::Store(error) => Self::from(error),
            crate::public_operations::ResponseAdmissionError::Sql(error) => database_error(error),
            crate::public_operations::ResponseAdmissionError::Conflict => {
                Self::idempotency_conflict(error.to_string())
            }
        }
    }
}

/// A retryable-contention response for `error`, or `None` if it is a real
/// failure. Logged here so a bounded lock wait lands at `warn` rather than the
/// `error` level a genuine fault deserves. The api crate's
/// `routes::public::error` has the same helper for its own errors.
fn lock_contention_error(error: &impl DbErrorLike) -> Option<PublicApiError> {
    if !error.is_lock_contention() {
        return None;
    }
    tracing::warn!(error = %error, "public api statement lost a lock race; retryable");
    Some(PublicApiError::lock_contention())
}

/// The public answer for a failed database statement: a retryable 503 for a
/// lost lock race, otherwise a logged 500.
pub fn database_error(error: impl DbErrorLike) -> PublicApiError {
    if let Some(contended) = lock_contention_error(&error) {
        return contended;
    }
    tracing::error!(error = %error, "public api database error");
    PublicApiError::internal()
}
