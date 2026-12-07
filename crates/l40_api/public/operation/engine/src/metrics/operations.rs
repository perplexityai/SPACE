use std::time::Instant;

use pplx_space_metrics_emit::{counter, distribution, elapsed_ms, gauge, metric_vocabulary, tag};

pub fn created(api_product: &str, kind: &str, target_type: &str) {
    counter(
        "operations.created",
        1,
        &[
            tag("api_product", api_product),
            tag("kind", kind),
            tag("target_type", target_type),
        ],
    );
}

pub fn claimed(api_product: &str, kind: &str) {
    counter(
        "operations.claimed",
        1,
        &[tag("api_product", api_product), tag("kind", kind)],
    );
}

metric_vocabulary!(
    /// Which process ran a claimed operation: the cluster-controller
    /// dispatcher, or the API process that admitted it (see
    /// `operations.inline.admission`). The `executor` tag.
    OperationExecutor {
        Dispatcher => "dispatcher",
        Inline => "inline",
    }
);

/// [`claimed`], tagged with the executor that took the claim.
pub fn claimed_by(api_product: &str, kind: &str, executor: OperationExecutor) {
    counter(
        "operations.claimed",
        1,
        &[
            tag("api_product", api_product),
            tag("kind", kind),
            tag("executor", executor),
        ],
    );
}

/// [`completed`], tagged with the executor that recorded the result.
pub fn completed_by(api_product: &str, kind: &str, state: &str, executor: OperationExecutor) {
    counter(
        "operations.completed",
        1,
        &[
            tag("api_product", api_product),
            tag("kind", kind),
            tag("state", state),
            tag("executor", executor),
        ],
    );
}

pub fn completed(api_product: &str, kind: &str, state: &str) {
    counter(
        "operations.completed",
        1,
        &[
            tag("api_product", api_product),
            tag("kind", kind),
            tag("state", state),
        ],
    );
}

pub fn failed(api_product: &str, kind: &str, error_code: &str, executor: OperationExecutor) {
    counter(
        "operations.failed",
        1,
        &[
            tag("api_product", api_product),
            tag("kind", kind),
            tag("error_code", error_code),
            tag("executor", executor),
        ],
    );
}

pub fn requeued(api_product: &str, kind: &str, reason: &str, executor: OperationExecutor) {
    counter(
        "operations.requeued",
        1,
        &[
            tag("api_product", api_product),
            tag("kind", kind),
            tag("reason", reason),
            tag("executor", executor),
        ],
    );
}

pub fn deadline_exceeded(api_product: &str, kind: &str, last_requeue_reason: &str) {
    counter(
        "operations.deadline_exceeded",
        1,
        &[
            tag("api_product", api_product),
            tag("kind", kind),
            tag("last_requeue_reason", last_requeue_reason),
        ],
    );
}

/// An executor found its claim taken when it went to record a result: the
/// claim had gone stale and another claimant took the operation.
pub fn stale_claim(api_product: &str, kind: &str, executor: OperationExecutor) {
    counter(
        "operations.stale_claim",
        1,
        &[
            tag("api_product", api_product),
            tag("kind", kind),
            tag("executor", executor),
        ],
    );
}

metric_vocabulary!(
    /// How one claimed execution of an operation ended: the `outcome` tag on
    /// `operations.execution_ms`.
    ExecutionOutcome {
        Succeeded => "succeeded",
        Failed => "failed",
        /// Released to the queue for another attempt.
        Requeued => "requeued",
        /// A later delete superseded the create, which ended instead of
        /// retrying.
        Canceled => "canceled",
        /// Another claimant took the operation, during the execution or
        /// before its result was recorded; nothing was recorded.
        Lost => "lost",
        /// A store call failed, such as a claim renewal or the result write
        /// that could not get a database connection; nothing was recorded,
        /// so the claim goes stale and the operation is re-driven.
        Error => "error",
    }
);

/// How long one claimed execution took, from the claim to its recorded
/// outcome: a terminal result, a requeue, or the claim being lost. An
/// operation expired at its claim never ran and is not recorded.
pub fn execution(
    api_product: &str,
    kind: &str,
    executor: OperationExecutor,
    outcome: ExecutionOutcome,
    started_at: Instant,
) {
    distribution(
        "operations.execution_ms",
        elapsed_ms(started_at),
        &[
            tag("api_product", api_product),
            tag("kind", kind),
            tag("executor", executor),
            tag("outcome", outcome),
        ],
    );
}

/// How long an operation took end-to-end from creation (`created_at`) to
/// reaching a terminal state (`completed_at`), measured by the database clock.
///
/// Emitted once per terminalized operation alongside [`completed_by`], with an
/// optional `template_name` tag for `create_sandbox` operations.
pub fn duration_by(
    api_product: &str,
    kind: &str,
    state: &str,
    executor: OperationExecutor,
    template_name: Option<&str>,
    duration_ms: f64,
) {
    if let Some(template_name) = template_name {
        distribution(
            "operations.duration_ms",
            duration_ms,
            &[
                tag("api_product", api_product),
                tag("kind", kind),
                tag("state", state),
                tag("executor", executor),
                tag("template_name", template_name),
            ],
        );
    } else {
        distribution(
            "operations.duration_ms",
            duration_ms,
            &[
                tag("api_product", api_product),
                tag("kind", kind),
                tag("state", state),
                tag("executor", executor),
            ],
        );
    }
}

/// [`duration_by`] without an `executor` tag, for operations terminalized
/// without an executor (such as queued expiry sweeps, expiry at first claim,
/// or enqueue-time cancellation).
pub fn duration(
    api_product: &str,
    kind: &str,
    state: &str,
    template_name: Option<&str>,
    duration_ms: f64,
) {
    if let Some(template_name) = template_name {
        distribution(
            "operations.duration_ms",
            duration_ms,
            &[
                tag("api_product", api_product),
                tag("kind", kind),
                tag("state", state),
                tag("template_name", template_name),
            ],
        );
    } else {
        distribution(
            "operations.duration_ms",
            duration_ms,
            &[
                tag("api_product", api_product),
                tag("kind", kind),
                tag("state", state),
            ],
        );
    }
}

/// Whether a dispatcher claim is an operation's first attempt or a retry after
/// a requeue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimAttempt {
    First,
    Retry,
}

impl ClaimAttempt {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::First => "first",
            Self::Retry => "retry",
        }
    }
}

/// How long a queued operation waited between becoming claimable and being
/// claimed by the cluster-controller dispatcher.
pub fn queue_wait(api_product: &str, kind: &str, attempt: ClaimAttempt, wait_ms: f64) {
    distribution(
        "operations.queue_wait_ms",
        wait_ms,
        &[
            tag("api_product", api_product),
            tag("kind", kind),
            tag("attempt", attempt.as_str()),
        ],
    );
}

metric_vocabulary!(
    /// Which route offered an operation for inline execution in the API: the
    /// `path` tag on `operations.inline.admission`.
    InlineAdmissionPath {
        /// A native create that won an admission-time warm-pool claim.
        WarmPoolCreate => "warm_pool_create",
        /// A native create that takes no warm-pool slot.
        ColdCreate => "cold_create",
        /// A caller's `:wake`, `:resume` or `:start`.
        LifecycleAction => "lifecycle_action",
        /// The wake the system queues for a command, process session or
        /// attach on a sandbox at rest.
        ImplicitWake => "implicit_wake",
    }
);

metric_vocabulary!(
    /// Whether the API ran an offered operation inline: the `reason` tag on
    /// `operations.inline.admission`. Every reason but `admitted` records
    /// the operation queued for the dispatcher.
    InlineAdmissionReason {
        Admitted => "admitted",
        /// Not offered: `SPACE_NATIVE_INLINE_OPERATIONS_ENABLED` is off or
        /// `SPACE_NATIVE_INLINE_KINDS` does not list the kind, or, for a
        /// `warm_pool_create`, `SPACE_NATIVE_CREATE_INLINE_ENABLED` is off.
        /// Counted only for a kind that can run inline, once admission
        /// records the operation new.
        EnvOff => "env_off",
        /// Not offered: the `space-native-inline-operations` flag holds the
        /// organization back. Counted as `env_off` is.
        FlagOff => "flag_off",
        /// `SPACE_NATIVE_INLINE_MAX_CONCURRENT` is `0`.
        Disabled => "disabled",
        /// The process has no route-signing authority to execute with.
        RouteSigningMissing => "route_signing_missing",
        /// The process is shutting down.
        Draining => "draining",
        /// Every one of the process's inline permits is held.
        Saturated => "saturated",
        /// Other work for the operation's sandbox is queued or running.
        Busy => "busy",
        /// The organization is at `SPACE_NATIVE_INLINE_ORG_LIMIT`.
        OrgLimit => "org_limit",
        /// An idempotent replay, which records nothing new.
        Replay => "replay",
        /// Joined an operation already queued or running, which records
        /// nothing new.
        Joined => "joined",
    }
);

/// One operation the API could run inline, and whether it ran it inline or
/// left it queued: `env_off` and `flag_off` count the ones the switches
/// kept from being offered, every other reason the ones offered.
pub fn inline_admission(path: InlineAdmissionPath, reason: InlineAdmissionReason) {
    counter(
        "operations.inline.admission",
        1,
        &[tag("path", path), tag("reason", reason)],
    );
}

/// Operations the API process is executing inline, against its permits:
/// sampled from startup on a timer, with capacity `0` where the process can
/// run nothing inline.
pub fn inline_slots(in_flight: usize, capacity: usize) {
    gauge("operations.inline.in_flight", in_flight as f64, &[]);
    gauge("operations.inline.capacity", capacity as f64, &[]);
}

pub use pplx_space_substrate::metrics::operations::retry_wait_deferred;

metric_vocabulary!(
    /// How a native create's live-sandbox limits answered it: the `outcome`
    /// tag on `operations.sandbox_quota`.
    SandboxQuotaOutcome {
        Admit => "admit",
        /// The organization's limit refused it.
        RefuseOrg => "refuse_org",
        /// The caller's per-user limit refused it.
        RefuseSubject => "refuse_subject",
        /// Its count moved into the headroom while it waited for the lock, or
        /// the lock wait timed out; it answered a retryable 503.
        Contended => "contended",
    }
);

metric_vocabulary!(
    /// The strongest quota lock a checked create took: the `lock_mode` tag on
    /// `operations.sandbox_quota`.
    SandboxQuotaLockMode {
        /// Refused at the lock-free count, before taking any lock.
        None => "none",
        Shared => "shared",
        Exclusive => "exclusive",
    }
);

/// A genuinely new native create checked against its live-sandbox limits.
/// Creates without a limit, replays and key conflicts are not recorded.
pub fn sandbox_quota(outcome: SandboxQuotaOutcome, lock_mode: SandboxQuotaLockMode) {
    counter(
        "operations.sandbox_quota",
        1,
        &[tag("outcome", outcome), tag("lock_mode", lock_mode)],
    );
}
