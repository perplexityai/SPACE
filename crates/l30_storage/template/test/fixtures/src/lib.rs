//! Raw writes of the template tables' rows for tests: the template store's
//! `templates`, build grants, publication grants, build blobs, release tags
//! and encryption sidecar, and the release store's `template_releases`,
//! storage locations and their encryption sidecar, for the states that are
//! real but that no `pplx-space-template-store` or
//! `pplx-space-template-release-store` verb can put a row into from a test.
//!
//! Each function is one statement, named for the state it leaves, in a
//! module named for why no verb reaches that state:
//!
//! - [`aged`]: **time passed.** A grant issued eight days ago, a release
//!   registered an hour or a few days ago, a tag moved a minute ago,
//!   releases registered a millisecond or more apart, some without
//!   execution metadata. The stores' writers stamp these rows with the
//!   database clock when they write them; production reaches an older one
//!   by waiting, and a test dates the row instead.
//! - [`other_release`]: **a row another release writes.** A shape this
//!   build reads but no writer it ships produces: one an older release
//!   wrote, such as a hash stored without its `sha256:` prefix or a build
//!   blob with no owner, or an encryption sidecar whose writer is still to
//!   come.
//!
//! A crash between two production writes, the stored-lifecycle sweeps and
//! values no release writes are the other reasons a raw seed is kept; this
//! crate has no module for them until a template seed needs one.
//!
//! A test should reach a state through the stores' verbs whenever a chain of
//! them can produce it, and use these only for what none can: a fixture
//! write proves nothing about the path that would have written the row, and
//! a guard the verbs keep is a guard a fixture skips. Each function's docs
//! name the production writes it stands in for and why no verb reaches its
//! state. Reads stay in the stores (`pplx-space-template-store`'s
//! `test_support`); this crate holds only writes.
//!
//! Any other kind of crate in the stack reaches this crate only through
//! `[dev-dependencies]`: it is a test-fixtures crate beside the stores whose
//! rows it writes (`crates/l30_storage/AGENTS.md`). The stores' own tests
//! can't use it without a dependency cycle. Every statement is whole at its
//! query site with a `sql!` locator, and runs on `pplx-space-postgres-pool`'s
//! [`Executor`]: the pool, an open [`Tx`](pplx_space_postgres_pool::Tx), a
//! connection, or a test's `sqlx` pool. A function fails with
//! `DbErrorKind::NotFound` when its statement writes no row at all; one
//! that writes a set of rows says in its docs which rows it requires.
//!
//! # Timestamps
//!
//! A time measured against the database clock is a [`DbTime`], an offset
//! from `NOW()`, not an absolute instant. The states these fixtures stand in
//! for are ages ("issued eight days ago") that the code under test measures
//! against the database clock, as `granted_at > NOW() - INTERVAL '7 days'`
//! does; an `OffsetDateTime` from the test process would compare two
//! clocks. A statement that takes an age binds it as an interval
//! (`NOW() - $n::INTERVAL`). A function that stands for one fixed age writes
//! it in its statement, as `NOW() - INTERVAL '8 days'`, and names it.

use std::time::Duration;

pub use pplx_space_postgres_pool::{DbError, Executor};
use sqlx::postgres::types::PgInterval;

pub mod aged;
pub mod other_release;

/// A timestamp relative to the database clock: `NOW()`, the start time of
/// the transaction that writes it, moved back or forward by a duration. See
/// the crate docs for why a fixture takes an offset rather than an instant.
///
/// Copied from `pplx-space-snapshot-test-fixtures`, keeping only the
/// interval form these statements bind.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DbTime {
    /// `NOW()` itself, what a column default writes.
    #[default]
    Now,
    /// That long before `NOW()`: an age, such as a grant's.
    Ago(Duration),
    /// That long after `NOW()`: a time still ahead.
    FromNow(Duration),
}

impl DbTime {
    /// How far before `NOW()` this is, in microseconds, the unit of a
    /// Postgres `timestamptz`; negative for a time ahead.
    fn micros_before_now(self) -> i64 {
        let micros = |duration: Duration| i64::try_from(duration.as_micros()).unwrap_or(i64::MAX);
        match self {
            Self::Now => 0,
            Self::Ago(age) => micros(age),
            Self::FromNow(ahead) => -micros(ahead),
        }
    }

    /// The interval a statement subtracts from `NOW()`, in microseconds
    /// alone: a fixed length, whatever the session's time zone.
    fn interval_before_now(self) -> PgInterval {
        PgInterval {
            months: 0,
            days: 0,
            microseconds: self.micros_before_now(),
        }
    }
}

/// `Ok` when the statement wrote a row; otherwise `DbErrorKind::NotFound`,
/// so a scenario on a missing row fails its caller.
fn wrote_a_row(result: sqlx::postgres::PgQueryResult) -> Result<(), DbError> {
    if result.rows_affected() == 0 {
        return Err(sqlx::Error::RowNotFound.into());
    }
    Ok(())
}

#[cfg(test)]
mod tests;
