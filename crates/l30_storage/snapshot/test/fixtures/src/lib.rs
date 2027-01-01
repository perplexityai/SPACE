//! Raw writes of the snapshot catalog's rows for tests: `snapshots`,
//! `snapshot_storage_locations` and
//! `snapshot_storage_location_encrypted_fields`, for the states that are
//! real but that no `pplx-space-snapshot-store` verb can put a row into from
//! a test.
//!
//! Each function is one statement, named for the state it leaves, in a
//! module named for why no verb reaches that state:
//!
//! - [`aged`]: **time passed.** A snapshot taken two hours ago, an upload
//!   quiet past the settle window, a snapshot taken a minute after its
//!   sandbox's last lifecycle change. The store's writers stamp a snapshot
//!   with `NOW()` when they register it; production reaches an older one by
//!   waiting, and a test dates the row instead.
//! - [`other_release`]: **a row another release writes.** A shape this
//!   build reads but no writer it ships produces, such as an encrypted
//!   storage location, whose writer is still to come.
//! - [`corrupt`]: **a value no release writes**, kept because a reader has a
//!   refusal arm that a test covers.
//!
//! A crash between two production writes and the stored-lifecycle sweeps
//! are the other reasons a raw seed is kept; this crate has no module for
//! either until a snapshot seed needs one.
//!
//! A test should reach a state through the store's verbs whenever one can
//! produce it, and use these only for what none can: a fixture write proves
//! nothing about the path that would have written the row, and a guard the
//! verbs keep is a guard a fixture skips. Each function's docs name the
//! production writes it stands in for and why no verb reaches its state.
//!
//! Any other kind of crate in the stack reaches this crate only through
//! `[dev-dependencies]`: it is a test-fixtures crate beside the store whose
//! rows it writes (`crates/l30_storage/AGENTS.md`). The store's own tests
//! can't use it without a dependency cycle. Every statement is whole at its
//! query site with a `sql!` locator, and runs on `pplx-space-postgres-pool`'s
//! [`Executor`]: the pool, an open [`Tx`](pplx_space_postgres_pool::Tx), a
//! connection, or a test's `sqlx` pool. A function that updates rows returns
//! how many it changed, for the caller to check.
//!
//! # Timestamps
//!
//! A time measured against the database clock is a [`DbTime`], an offset
//! from `NOW()`, not an absolute instant. The states these fixtures stand in
//! for are ages ("taken two hours ago") that the code under test measures
//! against the database clock, as `NOW() - make_interval(...)` predicates
//! do; an `OffsetDateTime` from the test process would compare two clocks.
//! Each statement binds the offset in the unit its SQL takes: whole
//! seconds, minutes or hours, fractional seconds, or an interval. A
//! statement that counts whole units refuses, before it runs, a
//! [`DbTime`] whose microseconds aren't a whole number of them; a part of
//! a microsecond, finer than a `timestamptz` holds, is dropped. A time
//! measured from another column, such as a sandbox's `lifecycle_changed_at`,
//! is a signed count of that statement's unit.

use std::time::Duration;

pub use pplx_space_postgres_pool::{DbError, Executor};
use sqlx::postgres::types::PgInterval;

pub mod aged;
pub mod corrupt;
pub mod other_release;

/// A timestamp relative to the database clock: `NOW()`, the start time of
/// the transaction that writes it, moved back or forward by a duration. See
/// the crate docs for why a fixture takes an offset rather than an instant.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DbTime {
    /// `NOW()` itself, what a column default writes.
    #[default]
    Now,
    /// That long before `NOW()`: an age, such as a snapshot's.
    Ago(Duration),
    /// That long after `NOW()`: a time still ahead.
    FromNow(Duration),
}

const SECOND: Duration = Duration::from_secs(1);
const MINUTE: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(60 * 60);

impl DbTime {
    /// `secs` seconds before `NOW()`, or after it when negative: the age a
    /// test that counts in seconds already holds.
    pub fn seconds_ago(secs: i64) -> Self {
        let duration = Duration::from_secs(secs.unsigned_abs());
        if secs < 0 {
            Self::FromNow(duration)
        } else {
            Self::Ago(duration)
        }
    }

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

    /// How many whole `unit`s before `NOW()` this is, for a statement that
    /// subtracts a count of them.
    ///
    /// # Panics
    ///
    /// If this isn't a whole number of `unit`s: the statement would round
    /// it.
    fn whole_before_now(self, unit: Duration, unit_name: &str) -> i64 {
        let micros = self.micros_before_now();
        let unit_micros = i64::try_from(unit.as_micros()).unwrap_or(i64::MAX);
        assert!(
            micros % unit_micros == 0,
            "{self:?} is not a whole number of {unit_name}, which the statement binds"
        );
        micros / unit_micros
    }

    fn secs_before_now(self) -> i64 {
        self.whole_before_now(SECOND, "seconds")
    }

    fn secs_before_now_i32(self) -> i32 {
        i32::try_from(self.secs_before_now()).expect("an age the statement's INTEGER can hold")
    }

    fn fractional_secs_before_now(self) -> f64 {
        // An `f64` holds every microsecond count a test uses exactly.
        #[allow(
            clippy::cast_precision_loss,
            reason = "an `f64` holds every microsecond count a test uses exactly"
        )]
        let micros = self.micros_before_now() as f64;
        micros / 1_000_000.0
    }

    fn minutes_before_now(self) -> i32 {
        i32::try_from(self.whole_before_now(MINUTE, "minutes"))
            .expect("an age the statement's INTEGER can hold")
    }

    fn hours_before_now(self) -> i32 {
        i32::try_from(self.whole_before_now(HOUR, "hours"))
            .expect("an age the statement's INTEGER can hold")
    }

    fn interval_before_now(self) -> PgInterval {
        PgInterval {
            months: 0,
            days: 0,
            microseconds: self.micros_before_now(),
        }
    }
}

#[cfg(test)]
mod tests;
