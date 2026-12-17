use std::{fmt, time::Duration};

use axum::{
    Json,
    http::{StatusCode, header},
    response::IntoResponse,
};

#[derive(Debug, Clone, thiserror::Error)]
#[error("{message}")]
pub struct ControllerError {
    status: StatusCode,
    message: String,
    kind: ControllerErrorKind,
    #[source]
    transport_source:
        Option<std::sync::Arc<pplx_space_common_grpc::internal_transport::TransportError>>,
    /// When set, the response carries a `Retry-After: <secs>` header AND marks
    /// this error as a "converging, retry the same resource" transient outcome.
    /// The ECW boundary keys the E2B SDK's recoverable `sandbox_timeout` (502)
    /// shape off this marker, so only set it for waits whose underlying work is
    /// still progressing in the background (create/restore/wake exhausting
    /// their ALB-aware budget) — not for genuine overload/quota 503s, where a
    /// resume+retry would be wrong.
    retry_after: Option<Duration>,
    /// Header-only retry hint for overload/quota errors. This renders
    /// `Retry-After` but does not mark the error as a converging sandbox
    /// operation for ECW translation.
    retry_after_header: Option<Duration>,
    retry_after_cause: Option<ControllerRetryAfterCause>,
    /// The backend refused this request before doing any of its work, as its
    /// status said (`pplx_space_common_grpc::is_refused_before_start`).
    refused_before_start: bool,
    /// Sandbox-manager's restart handoff refused this call before dispatch
    /// (`pplx_space_sbx_mgr_protocol::is_restart_retry_on_successor`).
    refused_for_successor: bool,
    /// The guest reported the requested path missing, as its status said
    /// (`pplx_space_rpc_status_protocol::is_guest_path_not_found`).
    guest_path_not_found: bool,
    /// A connection on the way to the sandbox was lost before it answered
    /// (`pplx_space_native_files::FileCallFailure::is_transport_lost`).
    transport_lost: bool,
    /// Why the request was refused, for the Native error's telemetry
    /// ([`pplx_space_public_api_http::metrics::ErrorReason`]).
    error_reason: Option<pplx_space_public_api_http::metrics::ErrorReason>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ControllerErrorKind {
    General,
    SandboxAlreadyExists,
    /// A database statement lost a race for a lock. Carried so the public and
    /// ECW translators can keep the 503 attributed to this service's own
    /// database: they otherwise re-label every controller 503 as a fleet
    /// condition — capacity-unavailable/`Cluster` or backend-status/`Node` —
    /// which blames the sandbox fleet for a Postgres lock race and puts the
    /// wrong `origin` on the response metrics.
    LockContention,
    /// A template the caller may use resolved to no release. The status stays
    /// the plain 404, so surfaces that answer synchronously are unchanged;
    /// the operation executors read the kind to fail with a template-specific
    /// reason.
    TemplateReleaseMiss(TemplateReleaseMiss),
    /// A DELETE refused because a snapshot upload is still in flight.
    /// Carried so the native delete executor can wait for the upload to
    /// finalize instead of failing the operation.
    SnapshotUploadInFlight(SnapshotUploadInFlight),
    /// Cluster activation admission refused this request, and why: the
    /// limiter was out of tokens, the cluster had no eligible node, or no
    /// eligible node had a free slot. Set only by
    /// [`crate::ActivationRejectionKind::controller_error`]. Request
    /// metrics count the refusal from it without reading the status or the
    /// retry cause, and a caller with a fallback passes it through rather
    /// than retrying under a weaker charge.
    ClusterAdmissionRejection(crate::ActivationRejectionKind),
    /// The client's live-sandbox cap refused this activation. Carried so the
    /// reconnect series records a per-client refusal as `rate_limited`, like
    /// the concurrency limiter's, rather than as the cluster saturation a
    /// bare 429 with a `Retry-After` would read as.
    LiveCapRefusal,
    /// Work refused because the sandbox is at rest and its wake policy does
    /// not let this request wake it. Carried so the Native translators can
    /// answer with the details `createCommand` gives the same refusal. Boxed
    /// to keep `ControllerError` small: it rides in other errors' variants.
    SandboxNotRunning(Box<SandboxNotRunning>),
}

/// The sandbox a [`ControllerError::sandbox_not_running`] refusal is about,
/// in the lifecycle state it was refused in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SandboxNotRunning {
    pub sandbox_id: pplx_space_sandbox_model::SandboxId,
    pub lifecycle: pplx_space_sandbox_model::SandboxLifecycle,
}

/// Why a template the caller may use resolved to no release.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TemplateReleaseMiss {
    /// The template has no release at all, as when its only build failed.
    NoRelease,
    /// The template has releases, but none matches the requested tag or
    /// digest and runtime.
    NoMatchingRelease,
}

/// The in-flight snapshot upload a delete check refused a DELETE for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotUploadInFlight {
    pub check: SnapshotUploadCheck,
    /// Whole seconds, which keeps `ControllerError` small.
    idle_secs: u32,
}

impl SnapshotUploadInFlight {
    pub fn new(check: SnapshotUploadCheck, idle_for: Duration) -> Self {
        Self {
            check,
            idle_secs: u32::try_from(idle_for.as_secs()).unwrap_or(u32::MAX),
        }
    }

    /// How long the stalest blocking upload has gone without activity, as
    /// [`pplx_space_snapshot_store::upload::in_flight_idle_for`] reports it.
    pub fn idle_for(self) -> Duration {
        Duration::from_secs(u64::from(self.idle_secs))
    }
}

/// Which delete check found a snapshot upload in flight.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotUploadCheck {
    /// The pre-flight check, before any runtime teardown.
    Preflight,
    /// The locked check at finalize, after the runtime was torn down.
    Locked,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControllerRetryAfterCause {
    RestoreInFlight,
    PodNeverReady,
    ProxyUnreachable,
    GuestNotReady,
    /// Cluster-wide sandbox-activation admission shed this request (429 + a
    /// header-only `Retry-After`). Distinct from a converging reconnect wait:
    /// the async dispatcher keys backpressure off this cause so it re-queues
    /// behind the limiter without spending its transient-error retry budget.
    ClusterActivationAdmission,
    /// A create admitted against a warm-pool slot is waiting for the pool to
    /// collect a slot that still holds its sandbox ID. Workflow progress, not
    /// a failure: the async dispatcher re-queues it without spending its
    /// transient-error retry budget.
    PoolSlotRelease,
    /// A node drain refuses this call for now ([`ControllerError::node_draining`]):
    /// the drain is still making the sandbox durable, or the node is being
    /// undrained. The wait is the drain's, which routinely outlasts the
    /// transient-error retry budget, so the async dispatcher defers it
    /// without spending that budget.
    NodeDrain,
    /// A node drain refuses this call until the node is undrained
    /// ([`ControllerError::node_draining_until_undrained`]): a stop, a kill
    /// or a rollback without restart, or a call on a stopped sandbox, which
    /// a drain never moves, so its progress doesn't end the refusal. So does
    /// a wake a node sealed with no drain recorded refuses (an orphaned
    /// seal), which only an operator ends, and a sealed node's own refusal
    /// of a call the drain gate let through (`From<tonic::Status>`). The
    /// async dispatcher retries it on the transient-error budget: a deferred
    /// stop would hold the sandbox's later operations behind it, and one
    /// that lands after the user restarts the sandbox elsewhere would stop
    /// the new execution.
    NodeDrainUntilUndrained,
}

impl ControllerError {
    pub fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
            kind: ControllerErrorKind::General,
            transport_source: None,
            retry_after: None,
            retry_after_header: None,
            retry_after_cause: None,
            refused_before_start: false,
            refused_for_successor: false,
            guest_path_not_found: false,
            transport_lost: false,
            error_reason: None,
        }
    }

    /// Mark this error as an activation admission refusal of `kind`. Leaves
    /// the status and every retry hint as they are.
    pub(crate) fn with_activation_rejection(
        mut self,
        kind: crate::ActivationRejectionKind,
    ) -> Self {
        self.kind = ControllerErrorKind::ClusterAdmissionRejection(kind);
        self
    }

    /// The activation admission refusal this error carries, if it is one.
    pub const fn activation_rejection(&self) -> Option<crate::ActivationRejectionKind> {
        match self.kind {
            ControllerErrorKind::ClusterAdmissionRejection(kind) => Some(kind),
            _ => None,
        }
    }

    /// Whether the backend said it refused this request before doing any of
    /// its work. Only a backend status sets it; a retry hint alone does not.
    pub fn is_refused_before_start(&self) -> bool {
        self.refused_before_start
    }

    /// Whether this 404 is the guest reporting the requested path missing, not
    /// a sandbox or runtime that could not be found. Only a backend status
    /// sets it.
    pub fn is_guest_path_not_found(&self) -> bool {
        self.guest_path_not_found
    }

    pub(crate) fn node_api_transport(
        error: pplx_space_common_grpc::internal_transport::TransportError,
    ) -> Self {
        let mut result = Self::service_unavailable(error.to_string());
        result.transport_source = Some(std::sync::Arc::new(error));
        result
    }

    /// Attach a `Retry-After` hint, signalling a retryable transient outcome.
    pub fn with_retry_after(mut self, retry_after: Duration) -> Self {
        self.retry_after = Some(retry_after);
        self
    }

    /// Attach an HTTP `Retry-After` hint without signalling ECW convergence.
    pub fn with_retry_after_header(mut self, retry_after: Duration) -> Self {
        self.retry_after_header = Some(retry_after);
        self
    }

    pub fn with_retry_after_cause(mut self, cause: ControllerRetryAfterCause) -> Self {
        self.retry_after_cause = Some(cause);
        self
    }

    /// Strip the retryable disposition from an error raised *after*
    /// irreversible work landed.
    ///
    /// This is the path-level form of the exception documented on
    /// [`db_contention_error`], and it exists because the statement-level form
    /// does not hold. Once an external side effect has fired — a warm slot
    /// adopted on a worker, a pod created and readied — *every* later statement
    /// on that path shares the hazard, including the transaction's own
    /// `begin` and `commit`. Exempting the one statement that looked most
    /// obviously post-side-effect left its five siblings in the same
    /// transaction still telling the caller to retry, which is the same
    /// duplicate-provisioning bug reached one statement over.
    ///
    /// So callers apply this once, where they know the side effect landed,
    /// rather than reasoning per statement. [`Self::without_retry_after`] is
    /// not sufficient: it clears the hints but leaves
    /// [`ControllerErrorKind::LockContention`] set, and the public and ECW
    /// translators rebuild a retryable 503 from the kind alone.
    pub fn demoted_after_side_effect(mut self) -> Self {
        if matches!(self.kind, ControllerErrorKind::LockContention) {
            self.kind = ControllerErrorKind::General;
            self.status = StatusCode::INTERNAL_SERVER_ERROR;
        }
        self.retry_after = None;
        self.retry_after_header = None;
        self.retry_after_cause = None;
        self
    }

    /// Drop any `Retry-After` / "converging, retry the same resource" marker.
    /// Used where a timeout did NOT leave work converging — e.g. a create that
    /// rolled back and deleted the sandbox — so the client isn't told to
    /// retry/resume a sandbox that no longer exists.
    pub fn without_retry_after(mut self) -> Self {
        self.retry_after = None;
        self.retry_after_header = None;
        self.retry_after_cause = None;
        self
    }

    /// Drop the same-sandbox convergence marker (`retry_after` and
    /// `retry_after_cause`) while preserving any header-only `Retry-After`
    /// capacity hint (`retry_after_header`). Used when a create rolled back
    /// cleanly after a capacity rejection: the client must not resume the
    /// deleted sandbox, but still benefits from the capacity backoff header.
    pub fn without_convergence_retry_after(mut self) -> Self {
        self.retry_after = None;
        self.retry_after_cause = None;
        self
    }

    /// The `Retry-After` hint, if this error is a retryable transient outcome.
    pub fn retry_after(&self) -> Option<Duration> {
        self.retry_after
    }

    /// The HTTP/client retry hint, including header-only overload hints.
    pub fn retry_after_header(&self) -> Option<Duration> {
        self.retry_after_header.or(self.retry_after)
    }

    pub fn retry_after_cause(&self) -> Option<ControllerRetryAfterCause> {
        self.retry_after_cause
    }

    /// HTTP status this error maps to.
    pub fn status(&self) -> StatusCode {
        self.status
    }

    /// Mark this error as a lock race, for tests that exercise a surface
    /// translator without standing up Postgres to produce a real `55P03`.
    ///
    /// Replaces the whole disposition with [`Self::lock_contention`]'s,
    /// keeping only the caller's message, rather than re-listing the fields it
    /// sets. An earlier version assigned `kind` and `retry_after_header` by
    /// hand and had already drifted once — marking only the kind produced an
    /// error that claimed to be a lock race while lacking the header, which
    /// silently passed a test asserting the header's absence. Delegating means
    /// a field added to `lock_contention` cannot leave the fixtures asserting
    /// against a shape production never builds.
    #[cfg(any(test, feature = "test-support"))]
    pub fn mark_lock_contention_for_test(&mut self) {
        let message = std::mem::take(&mut self.message);
        *self = Self::lock_contention();
        self.message = message;
    }

    /// Whether this is a database lock race rather than a fleet condition.
    ///
    /// The surface translators need it because they key off the status code,
    /// and a contention 503 is indistinguishable from an out-of-capacity 503
    /// without it.
    pub fn is_lock_contention(&self) -> bool {
        matches!(self.kind, ControllerErrorKind::LockContention)
    }

    pub(crate) fn restore_context_unavailable(message: impl Into<String>) -> Self {
        Self::precondition_failed(message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, message)
    }

    pub fn service_unavailable(message: impl Into<String>) -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, message)
    }

    /// A 503 for a statement that lost a race for a database lock, marked
    /// [`ControllerErrorKind::LockContention`] so the public and ECW
    /// translators keep the attribution on this service's database.
    ///
    /// The client-facing message carries no database detail on purpose: a
    /// caller cannot act on a SQLSTATE, and the `warn` at the classification
    /// site has it.
    pub fn lock_contention() -> Self {
        let mut error = Self::service_unavailable(
            "operation conflicted with a concurrent change; retry the request",
        )
        // Header-only, not [`Self::with_retry_after`], because that marker
        // means "work is still converging in the background, retry the same
        // resource" and a lost lock race left nothing converging. The pacing
        // is still wanted: an un-hinted retryable 503 replaces one sub-second
        // lock wait with a burst of round-trips against the row that is
        // already contended.
        //
        // Be precise about what this does *not* rest on. The production
        // reader of `retry_after()` can't observe the difference for a
        // contention error today: `translate::controller_error` returns on
        // `is_lock_contention()` before reaching its `retry_after` branch.
        // So this is the semantically correct choice rather than a load-bearing
        // one — and it is one deletion away from being load-bearing: were this
        // hint set with `with_retry_after` instead, removing that guard would
        // route every contention error into the SDK's `sandbox_timeout`. That
        // is what the assertions in `controllers::tests` pin.
        .with_retry_after_header(crate::LOCK_CONTENTION_RETRY_AFTER);
        error.kind = ControllerErrorKind::LockContention;
        error
    }

    pub fn rate_limited(message: impl Into<String>) -> Self {
        Self::new(StatusCode::TOO_MANY_REQUESTS, message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, message)
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, message)
    }

    pub fn sandbox_already_exists() -> Self {
        let mut error = Self::conflict("sandbox already exists");
        error.kind = ControllerErrorKind::SandboxAlreadyExists;
        error
    }

    /// Mark a release-not-found error with why the caller's template resolved
    /// to no release. Only for a template the caller is authorized to use: an
    /// absent or cross-org template must stay indistinguishable from one
    /// another.
    pub fn with_template_release_miss(mut self, miss: TemplateReleaseMiss) -> Self {
        self.kind = ControllerErrorKind::TemplateReleaseMiss(miss);
        self
    }

    pub const fn template_release_miss(&self) -> Option<TemplateReleaseMiss> {
        match self.kind {
            ControllerErrorKind::TemplateReleaseMiss(miss) => Some(miss),
            _ => None,
        }
    }

    pub const fn is_sandbox_already_exists(&self) -> bool {
        matches!(self.kind, ControllerErrorKind::SandboxAlreadyExists)
    }

    /// A 409 for access the sandbox cannot serve until the caller wakes or
    /// starts it: it is at rest and its wake policy does not let the request
    /// wake it.
    pub fn sandbox_not_running(refusal: SandboxNotRunning, message: impl Into<String>) -> Self {
        let mut error = Self::conflict(message);
        error.kind = ControllerErrorKind::SandboxNotRunning(Box::new(refusal));
        error
    }

    /// The sandbox this error refused access to because it is not running,
    /// if that is what it is.
    pub fn sandbox_not_running_refusal(&self) -> Option<SandboxNotRunning> {
        match &self.kind {
            ControllerErrorKind::SandboxNotRunning(refusal) => Some(**refusal),
            _ => None,
        }
    }

    pub fn snapshot_upload_in_flight(
        upload: SnapshotUploadInFlight,
        message: impl Into<String>,
    ) -> Self {
        let mut error = Self::conflict(message);
        error.kind = ControllerErrorKind::SnapshotUploadInFlight(upload);
        error
    }

    /// The in-flight snapshot upload this DELETE was refused for, if that is
    /// what it is.
    pub const fn snapshot_upload_in_flight_details(&self) -> Option<SnapshotUploadInFlight> {
        match self.kind {
            ControllerErrorKind::SnapshotUploadInFlight(upload) => Some(upload),
            _ => None,
        }
    }

    pub fn precondition_failed(message: impl Into<String>) -> Self {
        Self::new(StatusCode::PRECONDITION_FAILED, message)
    }

    /// Name why this error refuses the request, for the Native error's
    /// telemetry. Leaves the status and message as they are.
    pub fn with_error_reason(
        mut self,
        reason: pplx_space_public_api_http::metrics::ErrorReason,
    ) -> Self {
        self.error_reason = Some(reason);
        self
    }

    /// The reason [`Self::with_error_reason`] set, or the one the backend's
    /// status named.
    pub const fn error_reason(&self) -> Option<pplx_space_public_api_http::metrics::ErrorReason> {
        self.error_reason
    }

    /// Whether cluster activation admission refused this request.
    pub const fn is_cluster_admission_rejection(&self) -> bool {
        self.activation_rejection().is_some()
    }

    /// A 429 from the client's live-sandbox cap, at request entry or where
    /// the substrate creates a pod, with its header-only `Retry-After`. It
    /// carries no retry cause: a cap lifts when the client releases a
    /// sandbox, so the async dispatcher retries it against its budget.
    pub fn live_cap_refused(message: impl Into<String>, retry_after: Option<Duration>) -> Self {
        let mut error = Self::rate_limited(message);
        if let Some(retry_after) = retry_after {
            error = error.with_retry_after_header(retry_after);
        }
        error.kind = ControllerErrorKind::LiveCapRefusal;
        error
    }

    /// Whether the client's live-sandbox cap refused this request.
    pub const fn is_live_cap_refusal(&self) -> bool {
        matches!(self.kind, ControllerErrorKind::LiveCapRefusal)
    }
}

/// A database error pplx-space-api's and this crate's shared classification
/// helpers accept:
/// [`db_contention_error`], [`crate::substrate_db_error`] and
/// [`crate::DbContext`], `routes::public::error`'s `lock_contention_error`
/// and `database_error`, and `routes::admin::support`'s
/// `contention_disposition`.
///
/// It is implemented for postgres-pool's [`DbError`] and for pplx-space-api's
/// crate-private `routes::AuthLookupFailure`. A caller still holding the
/// driver's `sqlx::Error` converts it with `DbError::from` at the call, which
/// changes no status, message or log line: `DbError` displays as the driver's
/// error does and classifies the same failure the same way. A substrate result
/// that carries one converts it the same way before classifying it.
///
/// pplx-space-api's crate-private `routes::AuthLookupFailure` impl delegates
/// to `pplx_space_accounts_auth::auth::AuthLookupError`'s own
/// `is_lock_contention` / `is_lock_not_available`, which classify the
/// [`DbError`] it wraps and answer `false` for its `MissingOrganization`
/// variant, which has no [`DbError`] beneath it. Callers holding one must
/// handle its missing-organization case themselves, passing on only the
/// wrapped [`DbError`], before the helper signatures can narrow to take
/// [`DbError`] alone.
///
/// [`DbError`]: pplx_space_postgres_pool::DbError
pub trait DbErrorLike: fmt::Display {
    /// `40001`, `40P01` or `55P03`: the statement lost a race and can succeed
    /// on retry.
    fn is_lock_contention(&self) -> bool;

    /// `55P03`: a lock wait exceeded `lock_timeout`, or a `NOWAIT` acquisition
    /// found the lock held.
    fn is_lock_not_available(&self) -> bool;

    /// `57014`: a `statement_timeout` cancellation or a client-issued cancel.
    /// Only [`db_lock_wait_error`] reads it. An error that never comes from a
    /// statement keeps the default.
    fn is_query_canceled(&self) -> bool {
        false
    }
}

impl DbErrorLike for pplx_space_postgres_pool::DbError {
    fn is_lock_contention(&self) -> bool {
        pplx_space_postgres_pool::DbError::is_lock_contention(self)
    }

    fn is_lock_not_available(&self) -> bool {
        self.kind() == pplx_space_postgres_pool::DbErrorKind::LockNotAvailable
    }

    fn is_query_canceled(&self) -> bool {
        self.kind() == pplx_space_postgres_pool::DbErrorKind::QueryCanceled
    }
}

/// The contention-aware sibling of `pplx_space_api::controllers::internal_error`,
/// for statements that acquire a lock.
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
/// [`ControllerError`] are converted accordingly, so its plain constructors
/// (in this module) are left for the errors that are not database errors at
/// all — a `tonic::Status` from a node RPC, a malformed stored id, a failed
/// parse, an out-of-range integer.
///
/// The one remaining class of database error that still takes a plain
/// constructor is the post-side-effect exception described below, where
/// reporting retryable would tell the caller to provision a second sandbox or
/// replay a completed mutation. Those are deliberate, and each says so at its
/// call site.
///
/// That is a claim about *this* error type, not about the crate: several
/// `/admin` and `/debug` handlers carry their own error shapes and still answer
/// a contention SQLSTATE with a 500. Reaching for a plain constructor on an
/// unguarded database error is a call site that will report a lost lock race
/// as permanent.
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
/// on `internal_error` means the earlier one 500s and the guard is never
/// reached; leaving a *later* one means the guard's classification is undone by
/// the next statement that contends. Taking a row lock does not protect the
/// rest of the transaction either — a write to a different table is contended
/// by anyone who writes that table without holding this lock.
///
/// **The one exception, and it is not optional: a statement that runs after
/// irreversible work must NOT be classified.** "Retryable" is an instruction to
/// the caller, and where the caller's retry re-does a side effect that already
/// landed, that instruction is worse than a 500. The concrete cases, all in
/// `pplx-space-api` and all of which say so in their own message:
/// `sandbox::queries`' "Sandbox started but DB … failed" statements run once
/// the sandbox is live, and `create`
/// mints a fresh `SandboxId` per request with no idempotency key, so a retry
/// provisions a second sandbox the caller never learns about;
/// `template::start_build`'s job-mapping write runs after build-manager
/// accepted the job, and a retry starts a second build; the `/admin` audit
/// insert runs after the mutation succeeded, so a retry replays it. Each keeps
/// a plain constructor on purpose, and reverting one to this helper
/// reintroduces a duplicate-provisioning bug, not a mis-labelled status.
///
/// Do not audit that set by grepping `internal_error`: the three use three
/// different constructors, because each is on a different surface —
/// `internal_error` in `sandbox::queries` / `sandbox::responses`,
/// `ControllerError::internal` in `template::start_build`, and
/// `PublicApiError::internal` at the `/admin` audit layer. Nor is every
/// `internal_error` call site an exception: `template`'s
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
///
/// The `warn` keeps the `pplx_space_api::controllers` target it had when this
/// lived there, so a filter on that target still matches it.
pub fn db_contention_error(message: &str, error: &impl DbErrorLike) -> ControllerError {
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
        tracing::warn!(
            target: "pplx_space_api::controllers",
            %error,
            message,
            "database statement lost a lock race; retryable"
        );
        return ControllerError::lock_contention();
    }
    // Not `internal_error`, whose `&'static str` this widens: two call sites
    // name the row they were reading, both `failed to load builder node
    // {node_id}` (`substrate::kubernetes::adapter` and `substrate::direct`).
    // The rendering is identical.
    ControllerError::internal(format!("{message}: {error}"))
}

/// [`db_contention_error`] for a statement whose only slow path is a lock wait:
/// a primary-key `SELECT ... FOR UPDATE`, or a keyed upsert of a row that
/// concurrent requests for the same sandbox also write.
///
/// Where the role-level `lock_timeout` is off, such a statement that waits
/// behind a concurrent transaction ends in `57014` when `statement_timeout`
/// expires, not `55P03`. For these statements that is the same lost race, so
/// it gets the same retryable answer. [`db_contention_error`] leaves `57014`
/// out on purpose, because a statement that is slow for its own work will be
/// slow again. Use this only where the statement does no work worth waiting
/// for.
pub fn db_lock_wait_error(message: &str, error: &impl DbErrorLike) -> ControllerError {
    if error.is_query_canceled() {
        tracing::warn!(
            target: "pplx_space_api::controllers",
            %error,
            message,
            "database lock wait reached the statement timeout; retryable"
        );
        return ControllerError::lock_contention();
    }
    db_contention_error(message, error)
}

/// The release a create of `template`'s build at `content_hash` runs, where
/// creates boot the twin they resolve to (`boots_template_twins`, the
/// substrate's `Substrate::boots_template_twins`): the one
/// `pplx_space_template_release_store::resolved_release_sql` picks, which may
/// be the original or a twin. `None` anywhere else, and when no release of
/// the build qualifies, so the caller keeps the release its tag or digest
/// names.
pub async fn resolved_create_release(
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

/// How long a call refused while its sandbox's node drain still makes the
/// sandbox durable is told to wait before it asks again: once the drain has,
/// the same call lands on another node.
pub const NODE_DRAIN_RETRY_AFTER: Duration = Duration::from_secs(10);

impl ControllerError {
    /// The retryable 503 of a call a node drain refuses for now, with
    /// [`NODE_DRAIN_RETRY_AFTER`] and [`ControllerRetryAfterCause::NodeDrain`].
    pub fn node_draining(message: impl Into<String>) -> Self {
        Self::service_unavailable(message)
            .with_retry_after_header(NODE_DRAIN_RETRY_AFTER)
            .with_retry_after_cause(ControllerRetryAfterCause::NodeDrain)
    }

    /// [`Self::node_draining`]'s 503 for a call the drain refuses until the
    /// node is undrained, with [`ControllerRetryAfterCause::NodeDrainUntilUndrained`].
    pub fn node_draining_until_undrained(message: impl Into<String>) -> Self {
        Self::service_unavailable(message)
            .with_retry_after_header(NODE_DRAIN_RETRY_AFTER)
            .with_retry_after_cause(ControllerRetryAfterCause::NodeDrainUntilUndrained)
    }
}

/// Whether `status` is a node's refusal of a VM activation because a drain
/// sealed it ([`pplx_space_rpc_contracts::wake_signals::ACTIVATIONS_SEALED_MARKER`]).
pub fn is_activation_sealed(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::FailedPrecondition
        && status
            .message()
            .contains(pplx_space_rpc_contracts::wake_signals::ACTIVATIONS_SEALED_MARKER)
}

impl From<tonic::Status> for ControllerError {
    fn from(status: tonic::Status) -> Self {
        use pplx_space_native_files::FileCallFailure as _;
        // A sealed node refuses before any VM work, so the call is retried,
        // as the drain gate's own refusal is, but on the attempt budget. The
        // gate refuses, as one to defer, the activations a recorded drain
        // makes wait for the sandbox to be durable, and the wake paths read
        // the node's drain before they answer a seal
        // (`SubstrateError::NodeSealed`). A call that meets the seal here
        // went past both: the seal is orphaned, the drain isn't recorded yet,
        // or the node refuses the work until it is unsealed. Deferred, it
        // would hold the sandbox's later operations behind it.
        if is_activation_sealed(&status) {
            return Self::node_draining_until_undrained(format!(
                "sandbox cannot be activated yet: a node drain sealed its node, which refuses \
                 this until it is unsealed, by the drain's end or an undrain, or by an \
                 operator for a seal with no drain recorded: {}",
                status.message()
            ));
        }
        let failure = pplx_space_native_files::WorkerFailure::from_status(&status);
        let http_status = failure.status();
        let retry_after = failure.retry_after();
        let refused_before_start = failure.is_refused_before_start();
        let refused_for_successor = failure.is_refused_for_successor();
        let guest_path_not_found = failure.is_guest_path_not_found();
        let transport_lost = failure.is_transport_lost();
        let error_reason = failure.error_reason();
        let mut error = Self::new(http_status, failure.into_message());
        error.refused_before_start = refused_before_start;
        error.refused_for_successor = refused_for_successor;
        error.guest_path_not_found = guest_path_not_found;
        error.transport_lost = transport_lost;
        error.error_reason = error_reason;
        match retry_after {
            Some(try_again) => error.with_retry_after_header(try_again),
            None => error,
        }
    }
}

impl IntoResponse for ControllerError {
    fn into_response(self) -> axum::response::Response {
        let status = self.status;
        let retry_after = self.retry_after_header();
        // The span keeps the real message even when the 500 body below is
        // redacted: the span is internal telemetry (the message is already
        // logged via `tracing::error!`), and without a status description
        // the Datadog exporter falls back to the bare HTTP status code as
        // `error.message`.
        tracing::Span::current().record("otel.status_description", self.message.as_str());
        let message = if status == StatusCode::INTERNAL_SERVER_ERROR {
            tracing::error!(error = %self.message, "controller returned internal error");
            "Internal server error".to_string()
        } else {
            self.message
        };

        let mut response = (status, Json(serde_json::json!({"error": message}))).into_response();
        if let Some(retry_after) = retry_after
            && let Some(value) = retry_after_header_value(retry_after)
        {
            response.headers_mut().insert(header::RETRY_AFTER, value);
        }
        response
    }
}

pub(crate) use pplx_space_public_api_http::retry_after_header_value;

impl pplx_space_native_files::FileCallFailure for ControllerError {
    fn status(&self) -> StatusCode {
        ControllerError::status(self)
    }

    fn retry_after(&self) -> Option<std::time::Duration> {
        self.retry_after_header()
    }

    fn is_guest_path_not_found(&self) -> bool {
        ControllerError::is_guest_path_not_found(self)
    }

    fn is_refused_before_start(&self) -> bool {
        ControllerError::is_refused_before_start(self)
    }

    fn is_lock_contention(&self) -> bool {
        ControllerError::is_lock_contention(self)
    }

    fn is_refused_for_successor(&self) -> bool {
        self.refused_for_successor
    }

    fn is_transport_lost(&self) -> bool {
        self.transport_lost
    }

    fn error_reason(&self) -> Option<pplx_space_public_api_http::metrics::ErrorReason> {
        self.error_reason
    }

    fn sandbox_not_running(
        &self,
    ) -> Option<(
        pplx_space_sandbox_model::SandboxId,
        pplx_space_sandbox_model::SandboxLifecycle,
    )> {
        self.sandbox_not_running_refusal()
            .map(|refusal| (refusal.sandbox_id, refusal.lifecycle))
    }
}

#[cfg(test)]
mod tests;
