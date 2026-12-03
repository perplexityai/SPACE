//! Raw writes of `public_operations` and `public_idempotency_records` rows
//! for tests, for the states that are real but that no
//! `pplx-space-public-operation-store` verb can put a row into from a test.
//!
//! Each module is one reason a test needs such a write, so a call site says
//! why it writes raw through the module it calls:
//!
//! - [`aged`]: **time passing.** A claim nobody renewed for ten minutes, a
//!   backoff that has run out, an idempotency record past its retention, an
//!   operation requested half an hour ago. Production reaches these by
//!   waiting; a test backdates a timestamp instead.
//! - [`other_release`]: **another release's writes.** A statement an older
//!   release runs against this release's rows while both are deployed.
//!
//! Each function's docs name the store verbs, by their paths in
//! `pplx-space-public-operation-store`, whose writes it stands in for.
//!
//! A test should reach a state through the store's verbs whenever a chain of
//! them can produce it, and use these only for what none can: a fixture
//! write proves nothing about the path that would have written the row, and
//! a guard the verbs keep is a guard a fixture skips. Reads stay in the
//! store's `test_support` module; this crate holds only writes.
//!
//! Any other kind of crate in the stack reaches this crate only through
//! `[dev-dependencies]`: it is a test-fixtures crate beside the store whose
//! rows it writes (`crates/l30_storage/AGENTS.md`). The store's own tests
//! write their rows themselves.
//! Every function is one statement, whole at its query site with a `sql!`
//! locator, and runs on `pplx-space-postgres-pool`'s [`Executor`]: the pool,
//! an open [`Tx`](pplx_space_postgres_pool::Tx), a test's `sqlx` pool or a
//! connection of it.
//!
//! # Timestamps
//!
//! An age is measured on the database clock, not given as an absolute
//! instant: the code under test measures it against the database clock, as a
//! claim's staleness (`claimed_at <= NOW() - stale_after`) is, and an
//! `OffsetDateTime` from the test process would compare two clocks. A claim
//! age the caller chooses is a [`DbTime`], an offset from `NOW()`; the other
//! ages callers choose are whole seconds before `NOW()` (`age_secs`), bound
//! as the statements these replace bound them. A function whose callers all
//! wrote the same age keeps it in its statement, and its name says what it
//! is.

pub use pplx_space_postgres_pool::{DbError, Executor};

pub mod aged;
pub mod other_release;

use std::time::Duration;

/// A timestamp relative to the database clock: `NOW()`, the start time of
/// the transaction that writes it, moved back or forward by a duration. See
/// the crate docs for why a fixture takes an offset rather than an instant.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DbTime {
    /// `NOW()` itself.
    #[default]
    Now,
    /// That long before `NOW()`: an age, such as a stale claim's.
    Ago(Duration),
    /// That long after `NOW()`: a time still ahead.
    FromNow(Duration),
}

impl DbTime {
    /// The offset from `NOW()` in microseconds, the unit of a Postgres
    /// `timestamptz`, which a statement binds as
    /// `NOW() + $n::BIGINT * INTERVAL '1 microsecond'`. An offset that puts
    /// the time outside `timestamptz`'s range fails the statement.
    fn offset_micros(self) -> i64 {
        let micros = |duration: Duration| i64::try_from(duration.as_micros()).unwrap_or(i64::MAX);
        match self {
            Self::Now => 0,
            Self::Ago(age) => -micros(age),
            Self::FromNow(ahead) => micros(ahead),
        }
    }
}

#[cfg(test)]
mod tests;
