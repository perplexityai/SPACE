//! Classification for results that still carry the driver's `sqlx::Error`.
//!
//! Transitional. [`crate::controllers::substrate::DbContext`] is implemented
//! only for the store errors (`DbError` and the warm-pool store's
//! `PoolError`), because the substrate core it lives in takes no driver
//! dependency. The orphan rule keeps this crate from implementing that trait
//! for `Result<T, sqlx::Error>` once the trait lives in another crate, so the
//! driver's results get this crate-local extension instead. Delete this module
//! when the last driver handle converts and no call site holds a
//! `sqlx::Error`.

use pplx_space_postgres_pool::DbError;

use crate::controllers::substrate::{SubstrateError, substrate_db_error};

/// [`crate::controllers::substrate::DbContext`] for a result that carries the
/// driver's `sqlx::Error`, such as a driver pool's `begin()` or a driver
/// transaction's `commit()`.
///
/// Transitional: it goes when the last driver handle converts. Each method
/// converts the error once with [`DbError::from`] and classifies it with
/// [`substrate_db_error`], as `DbContext`'s `DbError` impl does. `DbError`
/// displays as the driver's error does and classifies the same failure the
/// same way, so the message, disposition and log line are those of the
/// `DbError` path.
pub(crate) trait DriverDbContext<T> {
    /// [`crate::controllers::substrate::DbContext::db_context`] for a driver
    /// result.
    fn db_context(self, what: &'static str) -> Result<T, SubstrateError>;

    /// [`crate::controllers::substrate::DbContext::db_context_with`] for a
    /// driver result.
    fn db_context_with<F: FnOnce() -> String>(self, what: F) -> Result<T, SubstrateError>;
}

impl<T> DriverDbContext<T> for Result<T, sqlx::Error> {
    fn db_context(self, what: &'static str) -> Result<T, SubstrateError> {
        self.map_err(|error| substrate_db_error(what, &DbError::from(error)))
    }

    fn db_context_with<F: FnOnce() -> String>(self, what: F) -> Result<T, SubstrateError> {
        self.map_err(|error| substrate_db_error(&what(), &DbError::from(error)))
    }
}
