//! Writes of `sandboxes` and `sandbox_k8s_executions` rows for tests: raw
//! writes, for the states that are real but that no store verb can put a row
//! into from a test, and the verb compositions below that two crates' tests
//! share.
//!
//! Five kinds of state need a raw write:
//!
//! - **Time passed.** A tombstone eight days old, a transition stuck for two
//!   hours, an execution created an hour ago. Production code reaches these
//!   by waiting; a test backdates a timestamp instead.
//! - **A crash mid-transition.** A row left half-way by a process that died
//!   between two writes, which no single verb leaves behind.
//! - **A row another release wrote.** A value or column combination the
//!   current code no longer writes but still reads, such as a lifecycle
//!   outside the stored vocabulary, or one a newer release adds and this
//!   one reads after a rollback.
//! - **A stored-lifecycle matrix.** Every value of the stored vocabulary on
//!   an otherwise fixed row, which verbs reach only on rows shaped
//!   differently.
//! - **A value or row no release writes.** One a reader still has a
//!   refusal, acceptance or decode-failure arm for, which a test covers by
//!   writing it.
//!
//! [`seed_sandbox`] and [`seed_execution`] insert a row with whatever columns
//! the test gives. The crate's own tests also patch an existing row with no
//! guard (`force_sandbox`, `force_execution`). Those are crate-private: outside
//! this crate, the only raw writes it offers to an existing row are the
//! scenarios in its reason modules, each named for why.
//!
//! At the top level, three helpers compose the verbs instead: for the
//! Kubernetes rows that `pplx-space-api`'s tests and the Kubernetes
//! adapter's tests share, [`insert_unplaced_k8s_sandbox`] and
//! [`insert_running_k8s_execution`]; and for the warm-pool adoption that the
//! lifecycle controller's tests in `pplx-space-sandbox-lifecycle` and
//! `pplx-space-api` share, [`insert_pooled_sandbox`]. They reach a state the
//! verbs can produce, in the order production writes it, rather than a raw
//! write.
//!
//! The top-level verb compositions return `TestDbResult`, naming the step
//! that refused; the seeds in the reason modules, single statements, return
//! [`DbError`], `NotFound` when nothing matched.
//!
//! # Scenarios
//!
//! The scenario modules name the reason a seed is raw, so a call site says
//! it through the function it calls. Each function is one state, its
//! statements whole, and its doc names the production writes it stands in
//! for and why no verb reaches the state:
//!
//! - [`aged`]: time passed, the first kind above;
//! - [`other_release`]: another release wrote the row, the third kind;
//! - [`matrix`]: a stored-lifecycle matrix stores each value of the
//!   vocabulary on an otherwise fixed row;
//! - [`corrupt`]: a value no release writes, or a row no verb chain builds,
//!   the fifth kind.
//!
//! A test should reach a state through `pplx-space-sandbox-store`'s verbs
//! whenever one can produce it, and use these only for what none can: a
//! fixture write proves nothing about the path that would have written the
//! row, and a guard the verbs keep is a guard a fixture skips.
//!
//! Any other kind of crate in the stack reaches this crate only through
//! `[dev-dependencies]`: it is a test-fixtures crate beside the store whose
//! rows it writes (`crates/l30_storage/AGENTS.md`). Every statement is whole
//! at its query site with a `sql!` locator, and runs on
//! `pplx-space-postgres-pool`'s [`Executor`]: the pool, an open
//! [`Tx`](pplx_space_postgres_pool::Tx), or a test's `sqlx` pool.
//!
//! # Timestamps
//!
//! A timestamp is a [`DbTime`], an offset from the database's `NOW()`, not
//! an absolute instant. The states these fixtures stand in for are ages
//! ("deleted eight days ago", "stuck in `suspending` for two hours") that the
//! code under test measures against the database clock, as
//! `NOW() - retention` and similar predicates do. An offset keeps the fixture
//! on that clock, as the `NOW() - INTERVAL '8 days'` statements it replaces
//! were; an `OffsetDateTime` from the test process would compare two clocks.
//! All offsets in one statement share its `NOW()`, so two ages of one row
//! differ by exactly the difference of their offsets.
//!
//! A scenario that stands for one fixed age writes it in its statement, as
//! `NOW() - INTERVAL '1 hour'`, and names it: the same database clock, with
//! nothing to bind. A matrix that holds a stamp fixed puts back the stamp
//! its caller read from the row, which came from the database clock. The
//! only other absolute instants are those of `aged::created_at`,
//! `aged::placement_changed_at` and `aged::active_execution_last_updated_at`,
//! for clocks a reader only orders or compares with each other, with no
//! `NOW()`.
//! The `aged` and `matrix` scenarios that keep the statement they replaced
//! take their age as a `Duration`, or as a signed `f64` offset in seconds
//! from the row's last lifecycle change, and bind it as that statement
//! did: in whole minutes, whole or fractional seconds, or whole
//! milliseconds, against the same `NOW()` or that change.
//!
//! # Triggers
//!
//! The fixtures write through the tables' triggers: each write is a real
//! `INSERT` or `UPDATE`. The `sandboxes` triggers fire on `UPDATE` only, so an
//! `INSERT` such as [`seed_sandbox`]'s keeps the timestamps it writes. An
//! `UPDATE` that changes `lifecycle` also stamps `lifecycle_changed_at` with
//! `NOW()` and may clear the restore lease and
//! `preserve_local_artifact_on_restore_failure`, the evacuation restore target
//! with its restore attempt count and next attempt time, and
//! `command_ready_pending`; and an `UPDATE` after which any column other
//! than `updated_at` and the activity clocks (`last_used_at`,
//! `last_access_at`, `last_command_at`, `next_auto_event_at`) differs,
//! including one another trigger changed, moves `updated_at` to `NOW()`
//! unless it sets `updated_at` to a value other than the row's current one.
//! `NOW()` is the start time of the transaction, so inside one transaction,
//! setting `updated_at` to the value the row already holds does not count.
//! To backdate a timestamp a trigger stamps, write it in a second statement
//! after the change.

use std::time::Duration;

pub use pplx_space_postgres_pool::{DbError, Executor};

pub mod aged;
pub mod corrupt;
mod executions;
mod kubernetes;
pub mod matrix;
pub mod other_release;
mod pooled;
mod sandboxes;

pub use executions::{ExecutionSeed, seed_execution};
pub use kubernetes::{insert_running_k8s_execution, insert_unplaced_k8s_sandbox};
pub use pooled::insert_pooled_sandbox;
pub use sandboxes::{Lifecycle, Placement, SandboxSeed, seed_sandbox};

/// A timestamp relative to the database clock: `NOW()`, the start time of
/// the transaction that writes it, moved back or forward by a duration. See
/// the crate docs for why a fixture takes an offset rather than an instant.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DbTime {
    /// `NOW()` itself, what a column default writes.
    #[default]
    Now,
    /// That long before `NOW()`: an age, such as a tombstone's.
    Ago(Duration),
    /// That long after `NOW()`: a time still ahead.
    FromNow(Duration),
}

impl DbTime {
    /// The offset from `NOW()` in microseconds, the unit of a Postgres
    /// `timestamptz`, which every statement here binds as
    /// `NOW() + $n * INTERVAL '1 microsecond'`. An offset that puts the time
    /// outside `timestamptz`'s range fails the statement.
    fn offset_micros(self) -> i64 {
        let micros = |duration: Duration| i64::try_from(duration.as_micros()).unwrap_or(i64::MAX);
        match self {
            Self::Now => 0,
            Self::Ago(age) => -micros(age),
            Self::FromNow(ahead) => micros(ahead),
        }
    }
}

/// `age` in whole seconds, as a scenario binds it to
/// `make_interval(secs => $n::BIGINT)`; an age past `i64::MAX` seconds
/// saturates, and the interval it builds overflows, so the statement fails.
fn whole_secs(age: Duration) -> i64 {
    i64::try_from(age.as_secs()).unwrap_or(i64::MAX)
}

/// `Ok` when the statement wrote a row; otherwise `DbErrorKind::NotFound`, so
/// a scenario on a missing row fails its caller.
fn wrote_a_row(result: sqlx::postgres::PgQueryResult) -> Result<(), DbError> {
    if result.rows_affected() == 0 {
        return Err(sqlx::Error::RowNotFound.into());
    }
    Ok(())
}

#[cfg(test)]
mod tests;
