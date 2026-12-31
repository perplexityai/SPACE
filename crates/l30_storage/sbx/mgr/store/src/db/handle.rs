//! The store's handle types: the shared connection and its lock guard, the
//! connection view every `db` function takes, transactions, and the error
//! they return. Callers outside `db` name only these; the rusqlite types they
//! wrap stay inside the store.

use std::ops::Deref;
use std::sync::{Arc, LockResult, Mutex, MutexGuard, PoisonError};

use ref_cast::{RefCastCustom, ref_cast_custom};

use super::store_job_failures::{StoreJobFailure, TransactionFailures, log_committed};

/// A function or method that returns or takes rusqlite values, or that only
/// `db` calls in production: public with the `test-support` feature, for
/// sbx-mgr's fixtures and tripwires outside the store, and private to `db`
/// otherwise, so production code outside the store cannot reach a raw
/// connection, statement or error, or a function only tests need. The readers
/// that `db::read` and `db::scan` consolidate are declared through it: tests
/// outside the store still compare against them, production reads through
/// the consolidated API.
macro_rules! db_private_outside_tests {
    ($(#[$attr:meta])* fn $name:ident $($rest:tt)*) => {
        $(#[$attr])*
        #[cfg(any(test, feature = "test-support"))]
        pub fn $name $($rest)*

        $(#[$attr])*
        #[cfg(not(any(test, feature = "test-support")))]
        pub(in crate::db) fn $name $($rest)*
    };
}
pub(in crate::db) use db_private_outside_tests;

/// A failed SQLite operation. `Display` and `source` are the underlying
/// rusqlite error's, unchanged.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct Error(#[from] rusqlite::Error);

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// A guarded write's precondition failed: the store's "stale or
    /// conflicting" refusal.
    pub fn invalid_query() -> Self {
        Self(rusqlite::Error::InvalidQuery)
    }

    /// The value in `column` of SQL type `kind` did not decode.
    pub(in crate::db) fn decode(
        column: usize,
        kind: rusqlite::types::Type,
        error: impl Into<Box<dyn std::error::Error + Send + Sync>>,
    ) -> Self {
        Self(rusqlite::Error::FromSqlConversionFailure(
            column,
            kind,
            error.into(),
        ))
    }

    db_private_outside_tests! {
        /// The statement matched no row.
        fn no_rows() -> Self {
            Self(rusqlite::Error::QueryReturnedNoRows)
        }
    }

    /// A lock protecting store state was poisoned; `message` says which.
    pub fn poisoned(message: String) -> Self {
        Self(rusqlite::Error::InvalidParameterName(message))
    }

    /// A value could not be converted for storage.
    pub fn to_sql_conversion(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self(rusqlite::Error::ToSqlConversionFailure(error.into()))
    }

    /// The statement matched no row.
    pub fn is_no_rows(&self) -> bool {
        matches!(self.0, rusqlite::Error::QueryReturnedNoRows)
    }

    /// SQLite reported the database busy.
    #[cfg(any(test, feature = "test-support"))]
    pub fn is_database_busy(&self) -> bool {
        self.0.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy)
    }

    /// The column and SQL type of a value that failed to decode.
    #[cfg(any(test, feature = "test-support"))]
    pub fn conversion_failure(&self) -> Option<(usize, rusqlite::types::Type)> {
        match &self.0 {
            rusqlite::Error::FromSqlConversionFailure(column, kind, _) => Some((*column, *kind)),
            _ => None,
        }
    }

    /// See [`Self::invalid_query`].
    pub fn is_invalid_query(&self) -> bool {
        matches!(self.0, rusqlite::Error::InvalidQuery)
    }

    db_private_outside_tests! {
        fn raw(&self) -> &rusqlite::Error {
            &self.0
        }
    }

    #[cfg(test)]
    pub(crate) fn into_raw(self) -> rusqlite::Error {
        self.0
    }
}

/// [`rusqlite::OptionalExtension`] for the store's [`Result`].
pub trait OptionalExtension<T> {
    /// `Ok(None)` when the statement matched no row.
    fn optional(self) -> Result<Option<T>>;
}

impl<T> OptionalExtension<T> for Result<T> {
    fn optional(self) -> Result<Option<T>> {
        match self {
            Ok(value) => Ok(Some(value)),
            Err(error) if error.is_no_rows() => Ok(None),
            Err(error) => Err(error),
        }
    }
}

/// A connection to sbx-mgr's database, as `db` functions take it: `&Connection`
/// views the connection held through a [`ConnectionGuard`] or a
/// [`Transaction`], and statements run through it join any transaction open on
/// that connection.
#[derive(RefCastCustom)]
#[repr(transparent)]
pub struct Connection(rusqlite::Connection);

impl Connection {
    #[ref_cast_custom]
    fn view(raw: &rusqlite::Connection) -> &Self;

    pub(in crate::db) fn from_raw(raw: rusqlite::Connection) -> Self {
        Self(raw)
    }

    /// An empty in-memory database, without the schema.
    #[cfg(any(test, feature = "test-support"))]
    #[allow(
        clippy::expect_used,
        reason = "an in-memory database that does not open is a broken test setup"
    )]
    pub fn open_in_memory() -> Self {
        Self(rusqlite::Connection::open_in_memory().expect("open an in-memory SQLite database"))
    }

    /// A connection to the database file at `path`, without the production
    /// open's settings, and with `synchronous=OFF`.
    ///
    /// A commit still reaches the operating system before it returns, so
    /// every connection in the host, including one opened after this one
    /// closes, reads it: a test modelling a process restart, a lock race or a
    /// second reader observes what it would with fsyncs. Only a host crash
    /// could lose it. Without this, each commit waits on one or more fsyncs,
    /// which a busy disk can stretch to seconds. A test about crash
    /// durability sets `synchronous` back itself. Setting the pragma reads the
    /// schema, so the open itself reads the file: it fails on a non-empty file
    /// that is not a SQLite database and, in rollback-journal mode, waits up to
    /// the busy timeout behind a connection holding a pending or exclusive lock.
    #[cfg(any(test, feature = "test-support"))]
    pub fn open_at(path: impl AsRef<std::path::Path>) -> Result<Self> {
        let conn = rusqlite::Connection::open(path)?;
        conn.pragma_update(None, "synchronous", "OFF")?;
        Ok(Self(conn))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn pragma_update<V: rusqlite::ToSql>(
        &self,
        schema: Option<&str>,
        name: &str,
        value: V,
    ) -> Result<()> {
        Ok(self.0.pragma_update(schema, name, value)?)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn pragma_query_value<T, F>(&self, schema: Option<&str>, name: &str, f: F) -> Result<T>
    where
        F: FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    {
        Ok(self.0.pragma_query_value(schema, name, f)?)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn busy_timeout(&self, timeout: std::time::Duration) -> Result<()> {
        Ok(self.0.busy_timeout(timeout)?)
    }

    /// [`rusqlite::Connection::trace_v2`], for tests that observe the
    /// statements a store operation runs.
    #[cfg(any(test, feature = "test-support"))]
    pub fn trace_v2(
        &mut self,
        mask: rusqlite::trace::TraceEventCodes,
        trace: Option<fn(rusqlite::trace::TraceEvent<'_>)>,
    ) -> Result<()> {
        Ok(self.0.trace_v2(mask, trace)?)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn serialize_main_database(&mut self) -> Result<Vec<u8>> {
        Ok(self.0.serialize(rusqlite::MAIN_DB)?.to_vec())
    }

    db_private_outside_tests! {
        fn raw(&self) -> &rusqlite::Connection {
            &self.0
        }
    }

    db_private_outside_tests! {
        fn execute<P: rusqlite::Params>(&self, sql: &str, params: P) -> Result<usize> {
            Ok(self.0.execute(sql, params)?)
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn execute_batch(&self, sql: &str) -> Result<()> {
        Ok(self.0.execute_batch(sql)?)
    }

    db_private_outside_tests! {
        fn prepare(&self, sql: &str) -> Result<rusqlite::Statement<'_>> {
            Ok(self.0.prepare(sql)?)
        }
    }

    db_private_outside_tests! {
        fn prepare_cached(&self, sql: &str) -> Result<rusqlite::CachedStatement<'_>> {
            Ok(self.0.prepare_cached(sql)?)
        }
    }

    db_private_outside_tests! {
        fn query_row<T, P, F>(&self, sql: &str, params: P, f: F) -> Result<T>
        where
            P: rusqlite::Params,
            F: FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
        {
            Ok(self.0.query_row(sql, params, f)?)
        }
    }

    db_private_outside_tests! {
        fn is_autocommit(&self) -> bool {
            self.0.is_autocommit()
        }
    }
}

/// A transaction on a [`Connection`], rolled back when dropped uncommitted.
/// It derefs to the connection, so `db` functions run inside it. Jobs the
/// store fails permanently inside it are logged once it commits.
pub struct Transaction<'c> {
    inner: rusqlite::Transaction<'c>,
    failures: TransactionFailures,
}

impl<'c> Transaction<'c> {
    /// `BEGIN IMMEDIATE`: takes the write lock up front.
    pub fn immediate(conn: &'c Connection) -> Result<Self> {
        Ok(Self {
            inner: rusqlite::Transaction::new_unchecked(
                &conn.0,
                rusqlite::TransactionBehavior::Immediate,
            )?,
            failures: TransactionFailures::begin(&conn.0),
        })
    }

    /// `BEGIN DEFERRED`: takes locks as its statements need them.
    pub fn deferred(conn: &'c Connection) -> Result<Self> {
        Ok(Self {
            inner: conn.0.unchecked_transaction()?,
            failures: TransactionFailures::begin(&conn.0),
        })
    }

    pub fn commit(self) -> Result<()> {
        log_committed(&self.commit_taking_failures()?);
        Ok(())
    }

    /// Commits, returning the jobs the store failed permanently inside the
    /// transaction for the caller to log.
    pub(super) fn commit_taking_failures(self) -> Result<Vec<StoreJobFailure>> {
        let Self { inner, failures } = self;
        inner.commit()?;
        Ok(failures.take())
    }

    pub(super) fn rollback(self) -> Result<()> {
        Ok(self.inner.rollback()?)
    }
}

impl Deref for Transaction<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        Connection::view(&self.inner)
    }
}

/// The process's connection to sbx-mgr's database, shared behind one mutex
/// by every writer, including the jobs worker. A panic while it is locked
/// poisons it, as for any [`Mutex`].
#[derive(Clone)]
pub struct SharedConnection(Arc<Mutex<rusqlite::Connection>>);

impl SharedConnection {
    pub fn new(conn: Connection) -> Self {
        Self(Arc::new(Mutex::new(conn.0)))
    }

    /// [`Mutex::lock`]: a poisoned mutex still yields its guard through the
    /// [`PoisonError`].
    pub fn lock(&self) -> LockResult<ConnectionGuard<'_>> {
        match self.0.lock() {
            Ok(guard) => Ok(ConnectionGuard(guard)),
            Err(poisoned) => Err(PoisonError::new(ConnectionGuard(poisoned.into_inner()))),
        }
    }

    /// [`Mutex::is_poisoned`].
    pub fn is_poisoned(&self) -> bool {
        self.0.is_poisoned()
    }

    /// [`Mutex::try_lock`].
    pub fn try_lock(&self) -> std::sync::TryLockResult<ConnectionGuard<'_>> {
        use std::sync::TryLockError;
        match self.0.try_lock() {
            Ok(guard) => Ok(ConnectionGuard(guard)),
            Err(TryLockError::Poisoned(poisoned)) => Err(TryLockError::Poisoned(PoisonError::new(
                ConnectionGuard(poisoned.into_inner()),
            ))),
            Err(TryLockError::WouldBlock) => Err(TryLockError::WouldBlock),
        }
    }

    /// A jobs worker over this connection, sharing its mutex.
    pub fn background_worker<E: super::jobs::JobExecutor>(
        &self,
        executor: E,
        config: super::jobs::WorkerConfig,
    ) -> super::jobs::JobWorker<E> {
        super::jobs::JobWorker::new(pplx_space_common_jobs::BackgroundWorker::new(
            Arc::clone(&self.0),
            executor,
            config,
        ))
    }
}

/// A held [`SharedConnection`] lock.
pub struct ConnectionGuard<'a>(MutexGuard<'a, rusqlite::Connection>);

#[cfg(any(test, feature = "test-support"))]
impl ConnectionGuard<'_> {
    pub fn trace_v2(
        &mut self,
        mask: rusqlite::trace::TraceEventCodes,
        trace: Option<fn(rusqlite::trace::TraceEvent<'_>)>,
    ) -> Result<()> {
        Ok(self.0.trace_v2(mask, trace)?)
    }
}

impl Deref for ConnectionGuard<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        Connection::view(&self.0)
    }
}
