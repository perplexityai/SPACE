//! Wall-clock budgets a [`KubernetesSubstrate`](super::KubernetesSubstrate)
//! carries as values so tests can shorten them without changing the behavior
//! of Postgres, the scripted apiserver, or the scripted worker.

use std::time::Duration;

use tokio::time::Instant;

/// Wall-clock bound on the best-effort `DELETE /pods/{name}` step (including
/// throttling retries) during failed-create cleanup in `create_execution`.
/// Runs after `CREATE_READY_BUDGET` and up to `PRESERVE_DECISION_BUDGET` have
/// elapsed, and alongside `POST_CLEANUP_STORE_WRITE_BUDGET` inside the
/// post-budget response margin (`5s + 5s + 2s = 12s < 15s`).
pub(super) const FAILED_CREATE_CLEANUP_BUDGET: Duration = Duration::from_secs(5);

/// Wall-clock bound on post-readiness / failed-create Postgres execution-row
/// retirement writes (`forget_created_pod_tracking`,
/// `execution_generation_retired`, and `forget_pod_tracking_if_generation_and_attempt`)
/// so database lock contention during cleanup cannot push `create_execution`
/// past `NODE_RPC_TIMEOUT`.
pub(super) const POST_CLEANUP_STORE_WRITE_BUDGET: Duration = Duration::from_secs(2);

const _: () = assert!(
    super::PRESERVE_DECISION_BUDGET.as_millis()
        + FAILED_CREATE_CLEANUP_BUDGET.as_millis()
        + POST_CLEANUP_STORE_WRITE_BUDGET.as_millis()
        < pplx_space_substrate::NODE_RPC_TIMEOUT
            .as_millis()
            .saturating_sub(super::CREATE_READY_BUDGET.as_millis()),
    "preserve decision, failed-create cleanup DELETE, and post-cleanup store writes must fit inside the post-budget response margin",
);

/// The budgets of `create_execution`'s readiness wait, preserve decision, and
/// failed-create cleanup, `suspend_execution`'s durability wait, started
/// warm-pool adoption's split-receipt and command-readiness waits, warm-pool
/// adoption's label write, teardown's worker connect, pod reads during
/// readiness and a deferring restore claim's in-place retry grace.
///
/// Production uses [`Default`]; tests can shorten individual budgets.
/// Other paths that share a constant (wake, start and access readiness, and
/// the other warm-pool setup RPCs) still read it directly.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct SubstrateBudgets {
    /// [`super::CREATE_READY_BUDGET`]: the outer bound on a create's
    /// readiness wait. Its phase deadline also bounds the readiness phases of
    /// a create that joins an in-flight activation; that joined wait has no
    /// outer bound.
    pub(super) create_ready: Duration,
    /// [`super::READY_WAIT_PHASE_MARGIN`], as reserved inside
    /// [`Self::create_ready`].
    pub(super) create_ready_phase_margin: Duration,
    /// [`super::PRESERVE_DECISION_BUDGET`].
    pub(super) preserve_decision: Duration,
    /// [`FAILED_CREATE_CLEANUP_BUDGET`]: wall-clock cap on the pod `DELETE`
    /// (including throttling retries) during failed-create cleanup.
    pub(super) failed_create_cleanup: Duration,
    /// [`POST_CLEANUP_STORE_WRITE_BUDGET`]: wall-clock cap on Postgres
    /// execution-tracking retirement writes during failed-create cleanup.
    pub(super) post_cleanup_store_write: Duration,
    /// [`super::adapter::TEARDOWN_SUSPEND_DURABILITY_BUDGET`].
    pub(super) suspend_durability: Duration,
    /// [`super::adapter::WARM_POOL_SETUP_RPC_TIMEOUT`], as the deadline for a
    /// started adoption's worker to advertise split operation receipts.
    pub(super) pooled_split_receipt_wait: Duration,
    /// [`super::adapter::POOLED_COMMAND_READY_BUDGET`]: how long a started
    /// adoption waits for its guest to report command readiness after the
    /// pool's Wake, within the adoption's own readiness budget.
    pub(super) pooled_command_ready: Duration,
    /// [`super::adapter::ADOPTION_LABEL_TIMEOUT`]: the bound on each label
    /// write warm-pool adoption makes, throttling retries included.
    pub(super) adoption_label: Duration,
    /// [`super::POD_WORKER_CONNECT_TIMEOUT`], as teardown's connect bound for
    /// the pod's worker.
    pub(super) teardown_worker_connect: Duration,
    /// [`super::adapter::TEARDOWN_NODE_DELETE_WAIT_BUDGET`]: how long a Delete
    /// teardown waits for durable admission of a nonblocking sbx-mgr Delete.
    pub(super) teardown_node_delete_wait: Duration,
    /// [`super::REFLECTOR_WAIT_BUDGET`]: how long a pod read waits for a
    /// reflector event before it falls back to an apiserver GET, and the
    /// re-check interval of a scheduling-outcome wait.
    pub(super) reflector_wait: Duration,
    /// Maximum duration of a direct pod GET during IP readiness, further
    /// clamped to the time left in that phase.
    pub(super) readiness_pod_get: Duration,
    /// [`super::READINESS_QUIET_REFLECTOR`]: how long a faulted or re-listing
    /// pod reflector watch stays quiet before readiness opens gated fallback
    /// `GET /pods/{name}` reads.
    pub(super) readiness_quiet_reflector: Duration,
    /// [`super::READINESS_UNSEEN_POD_FALLBACK`]: grace window for a newly
    /// created pod to enter the reflector store on a healthy watch before
    /// readiness issues a single fallback `GET /pods/{name}`.
    pub(super) readiness_unseen_pod_fallback: Duration,
    /// [`super::execution::RETRY_DEFERRAL_GRACE`]: how long a caller under
    /// the dispatcher's retry deferral keeps retrying a fenced restore claim
    /// in place before it hands the wait back.
    pub(super) retry_deferral_grace: Duration,
}

impl SubstrateBudgets {
    pub(super) const DEFAULT: Self = Self {
        create_ready: super::CREATE_READY_BUDGET,
        create_ready_phase_margin: super::READY_WAIT_PHASE_MARGIN,
        preserve_decision: super::PRESERVE_DECISION_BUDGET,
        failed_create_cleanup: FAILED_CREATE_CLEANUP_BUDGET,
        post_cleanup_store_write: POST_CLEANUP_STORE_WRITE_BUDGET,
        suspend_durability: super::adapter::TEARDOWN_SUSPEND_DURABILITY_BUDGET,
        pooled_split_receipt_wait: super::adapter::WARM_POOL_SETUP_RPC_TIMEOUT,
        pooled_command_ready: super::adapter::POOLED_COMMAND_READY_BUDGET,
        adoption_label: super::adapter::ADOPTION_LABEL_TIMEOUT,
        teardown_worker_connect: super::POD_WORKER_CONNECT_TIMEOUT,
        teardown_node_delete_wait: super::adapter::TEARDOWN_NODE_DELETE_WAIT_BUDGET,
        reflector_wait: super::REFLECTOR_WAIT_BUDGET,
        // Leave headroom for a slow single-object read without letting it
        // displace the watch that can observe readiness independently.
        readiness_pod_get: Duration::from_secs(5),
        readiness_quiet_reflector: super::READINESS_QUIET_REFLECTOR,
        readiness_unseen_pod_fallback: super::READINESS_UNSEEN_POD_FALLBACK,
        retry_deferral_grace: super::execution::RETRY_DEFERRAL_GRACE,
    };

    /// The outer backstop and the phase-aware inner deadline for a readiness
    /// wait of `requested`. The inner wait is clamped to
    /// `create_ready − create_ready_phase_margin`, and the outer backstop is
    /// one margin later, so it never exceeds `create_ready` while the margin
    /// fits inside it.
    pub(super) fn ready_wait_bounds(&self, requested: Duration) -> (Duration, Instant) {
        // The defaults are statically asserted to leave room. A test-shortened
        // pair must too, or the backstop would outlast `create_ready`.
        debug_assert!(
            self.create_ready_phase_margin <= self.create_ready,
            "the phase margin must fit inside the create budget"
        );
        let inner = requested.min(
            self.create_ready
                .saturating_sub(self.create_ready_phase_margin),
        );
        let outer = inner + self.create_ready_phase_margin;
        (outer, Instant::now() + inner)
    }
}

impl Default for SubstrateBudgets {
    fn default() -> Self {
        Self::DEFAULT
    }
}
