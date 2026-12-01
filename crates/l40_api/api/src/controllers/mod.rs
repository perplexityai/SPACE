pub use pplx_space_sbx_mgr_client::auto_lifecycle::policy as auto_lifecycle;
pub mod sandbox;
pub mod substrate;
pub mod template;

#[cfg(test)]
mod test_fixtures;

use std::fmt;

#[cfg(test)]
pub(crate) use pplx_space_substrate::controller_error::NODE_DRAIN_RETRY_AFTER;
pub use pplx_space_substrate::controller_error::{ControllerError, ControllerRetryAfterCause};
pub(crate) use pplx_space_substrate::controller_error::{
    DbErrorLike, SandboxNotRunning, SnapshotUploadCheck, SnapshotUploadInFlight,
    TemplateReleaseMiss, is_activation_sealed,
};

pub(crate) fn internal_error(message: &'static str, error: impl fmt::Display) -> ControllerError {
    ControllerError::internal(format!("{message}: {error}"))
}

/// [`internal_error`]'s contention-aware sibling, for statements that acquire a
/// lock.
///
/// The application logins can carry a role-level `lock_timeout` (see
/// `db/README.md`), so a statement that waits for a lock — a
/// `SELECT ... FOR UPDATE` guard, an advisory lock, or a plain read that
/// collided with DDL on its table — aborts with `55P03` where it previously
/// blocked until the peer transaction committed. That is a lost race, not a
/// failure: the identical statement succeeds on retry. Reporting it as a 500
/// tells the caller the opposite, and at the ECW boundary a 500 and a 503 are
/// not interchangeable.
///
/// Use this wherever a statement can block on another transaction. That is
/// wider than `FOR UPDATE`: an `INSERT ... ON CONFLICT` waits on a concurrent
/// unfinished insert of the same key, and an ordinary `UPDATE`/`DELETE` takes a
/// row lock — all three raise `55P03` the same way, and only the first
/// announces itself in the SQL.
///
/// Strictly, then, *every* statement can block: a plain `SELECT` blocks when
/// DDL holds `ACCESS EXCLUSIVE` on its table. The call sites that produce a
/// [`ControllerError`] are converted accordingly, so the plain constructors
/// here are left for the errors that are not database errors at all — a `tonic::Status`
/// from a node RPC, a malformed stored id, a failed parse, an out-of-range
/// integer.
///
/// The one remaining class of `sqlx` error that still takes a plain
/// constructor is the post-side-effect exception described below, where
/// reporting retryable would tell the caller to provision a second sandbox or
/// replay a completed mutation. Those are deliberate, and each says so at its
/// call site.
///
/// That is a claim about *this* error type, not about the crate: several
/// `/admin` and `/debug` handlers carry their own error shapes and still answer
/// a contention SQLSTATE with a 500. Reaching for a plain constructor on an
/// unguarded `sqlx::Error` is a call site that will report a lost lock race as
/// permanent.
///
/// Two things make that easy to do by accident, both observed while converting:
/// a message with no `{error}` interpolation doesn't look like an error mapper
/// at a glance, and classifying a transaction's `begin`/`UPDATE`/`commit` while
/// missing one statement in the middle leaves the classification unreachable —
/// the missed one 500s first. Grep by *what the statement does*, not by the
/// mapper's shape.
///
/// Apply it to **every** blocking statement on the path, not just the guard,
/// and not just the ones inside a transaction — a read that runs before
/// `begin()` and decides whether the transaction happens at all is as able to
/// block as anything inside it. Classifying a guard while leaving an earlier blocking statement
/// on [`internal_error`] means the earlier one 500s and the guard is never
/// reached; leaving a *later* one means the guard's classification is undone by
/// the next statement that contends. Taking a row lock does not protect the
/// rest of the transaction either — a write to a different table is contended
/// by anyone who writes that table without holding this lock.
///
/// **The one exception, and it is not optional: a statement that runs after
/// irreversible work must NOT be classified.** "Retryable" is an instruction to
/// the caller, and where the caller's retry re-does a side effect that already
/// landed, that instruction is worse than a 500. The concrete cases, all of
/// which say so in their own message: `sandbox::queries`' "Sandbox started
/// but DB … failed" statements run once the sandbox is live, and `create`
/// mints a fresh `SandboxId` per request with no idempotency key, so a retry
/// provisions a second sandbox the caller never learns about;
/// `template::start_build`'s job-mapping write runs after build-manager
/// accepted the job, and a retry starts a second build; the `/admin` audit
/// insert runs after the mutation succeeded, so a retry replays it. Each keeps
/// a plain constructor on purpose, and reverting one to this helper
/// reintroduces a duplicate-provisioning bug, not a mis-labelled status.
///
/// Do not audit that set by grepping [`internal_error`]: the three use three
/// different constructors, because each is on a different surface —
/// [`internal_error`] in `sandbox::queries` / `sandbox::responses`,
/// `ControllerError::internal` in `template::start_build`, and
/// `PublicApiError::internal` at the `/admin` audit layer. Nor is every
/// [`internal_error`] call site an exception: `template`'s
/// `build_jobs_store_error` uses it for the malformed-stored-id arm, which is
/// a parse failure that cannot contend at all.
///
/// The test for whether a site qualifies is not "can this statement contend"
/// but "if the caller does what this response tells them, what happens twice".
///
/// That includes the terminal `commit()`. No schema here declares a
/// `DEFERRABLE` constraint, so at READ COMMITTED a COMMIT cannot currently
/// raise any of these codes — but that exemption would be silent and would rest
/// on a schema property no reader of this function can see, so the commit is
/// classified like every other statement.
///
/// The logging lives here so the level tracks the disposition: a bounded lock
/// wait is an expected outcome of enabling the bound, not something to page on.
/// The client-facing message deliberately carries no database detail — the log
/// has it.
pub(crate) fn db_contention_error(message: &str, error: &impl DbErrorLike) -> ControllerError {
    // SQLSTATEs only — deliberately *not* `Io`/`PoolTimedOut`, even though the
    // sibling predicates in `direct.rs` and `lifecycle.rs` accept them. Those
    // two gate bounded in-process retry loops, where a transport failure is
    // worth one more attempt on a fresh connection. This is an HTTP
    // disposition, and it carries a `Retry-After` (see
    // `ControllerError::lock_contention`): classifying a drained pool as
    // retryable would tell every stalled caller to come back on the same
    // unjittered one-second tick, re-arriving as a synchronised wave against a
    // pool that is still exhausted. That is the failure this bound exists to
    // prevent, made self-amplifying. A pool timeout stays a 500.
    if error.is_lock_contention() {
        tracing::warn!(%error, message, "database statement lost a lock race; retryable");
        return ControllerError::lock_contention();
    }
    // Not [`internal_error`], whose `&'static str` this widens: two call sites
    // name the row they were reading, both `failed to load builder node
    // {node_id}` (`substrate::kubernetes::adapter` and `substrate::direct`).
    // The rendering is identical.
    ControllerError::internal(format!("{message}: {error}"))
}

/// The release a create of `template`'s build at `content_hash` runs, where
/// creates boot the twin they resolve to (`boots_template_twins`,
/// [`substrate::Substrate::boots_template_twins`]): the one
/// `pplx_space_template_release_store::resolved_release_sql` picks, which may
/// be the original or a twin. `None` anywhere else, and when no release of
/// the build qualifies, so the caller keeps the release its tag or digest
/// names.
pub(crate) async fn resolved_create_release(
    executor: impl pplx_space_postgres_pool::Executor<'_>,
    template: &str,
    content_hash: &str,
    boots_template_twins: bool,
) -> Result<Option<uuid::Uuid>, ControllerError> {
    if !boots_template_twins {
        return Ok(None);
    }
    let resolved = pplx_space_template_release_store::resolved_release(
        executor,
        template,
        content_hash,
        pplx_space_execution_catalog::catalog::initial_environment_reference(),
    )
    .await
    .map_err(|err| db_contention_error("failed to resolve the release a create runs", &err))?;
    Ok(resolved.map(|(release, _)| release))
}

/// [`db_contention_error`] for the warm-pool store's errors.
///
/// Used mostly in `substrate::kubernetes::pool`, and in `sandbox::queries`
/// and the admin sandbox list. A `.map_err(…)?` call site could equally call
/// [`substrate::DbContext::db_context`], since
/// `From<SubstrateError> for ControllerError` converts; this function exists
/// for those that cannot (see [`substrate::pool_error`] for why).
///
/// The variant split lives once, on [`substrate::pool_error`]; this only
/// converts. The two are equivalent because
/// `From<SubstrateError> for ControllerError` maps `Failed { message }` to
/// `internal(message)` and `LockContention` to
/// [`ControllerError::lock_contention`] — the same two outcomes
/// [`db_contention_error`] produces.
pub(crate) fn pool_store_error(
    message: &str,
    error: &pplx_space_cluster_pool::PoolError,
) -> ControllerError {
    substrate::pool_error(message, error).into()
}

/// The process switch that lets the admin API's `:drain` start a v2 node
/// drain, which the cluster controller also reads at startup: with it on,
/// the controller starts none of v1's drain writers (its node-drain loop and
/// the drained-node terminator). The drain gates don't read it: they follow
/// the drain a node records.
pub struct DrainV2Switch;

impl DrainV2Switch {
    /// The environment variable that turns the switch on.
    pub const ENV: &'static str = "SPACE_DRAIN_V2_ENABLED";
}

pub(crate) use pplx_space_public_api_http::retry_after_header_value;

impl From<crate::federated_identity::MaterializeOwnerError> for ControllerError {
    fn from(error: crate::federated_identity::MaterializeOwnerError) -> Self {
        db_contention_error(error.context(), error.database_error())
    }
}

#[cfg(test)]
mod tests;
