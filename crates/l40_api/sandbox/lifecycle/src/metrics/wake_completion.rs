//! The cancelled-wake shield's counters.

use pplx_space_metrics_emit::counter;

/// Which lifecycle action's completion the wake shield was guarding — the
/// `action` tag on [`wake_completion_cancelled`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeCompletionAction {
    Wake,
    Restore,
}

impl WakeCompletionAction {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Wake => "wake",
            Self::Restore => "restore",
        }
    }
}

impl std::fmt::Display for WakeCompletionAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Terminal outcome of one shielded wake-completion redrive — the `outcome`
/// tag on [`wake_completion_redrive`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeCompletionRedriveOutcome {
    /// The redrive hydrated the execution and ran the fenced
    /// `restoring -> started` CAS: the row converged as if the cancelled
    /// request had survived.
    Completed,
    /// Another actor — a client retry, the node published-state
    /// convergence, the sweeper — moved the row first; nothing written.
    AlreadyResolved,
    /// The execution never became routable (or an unexpired restore lease
    /// kept another attempt's ownership) within the budget; the row stays
    /// `restoring` and the sweeper remains the backstop.
    Abandoned,
    /// The concurrent-redrive cap was full when the cancellation fired; no
    /// redrive was spawned and the sweeper backstops the row. A sustained
    /// rate means a cancel storm is in progress.
    Shed,
}

impl WakeCompletionRedriveOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::AlreadyResolved => "already_resolved",
            Self::Abandoned => "abandoned",
            Self::Shed => "shed",
        }
    }
}

impl std::fmt::Display for WakeCompletionRedriveOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A wake/restore request was cancelled mid-flight (client disconnect
/// dropped the handler future) after the restore had been dispatched to the
/// node, and the shielded completion redrive was spawned (or shed) in its
/// place. Before the shield existed these deaths were invisible (an APM
/// span with no HTTP status) and each one left the row stuck at `restoring`
/// until the transient-lifecycle sweeper's age threshold passed.
pub fn wake_completion_cancelled(action: WakeCompletionAction) {
    counter(
        "sandbox.api.wake_completion.cancelled",
        1,
        &[pplx_space_metrics_emit::tag("action", action.as_str())],
    );
}

/// Terminal outcome of one shielded wake-completion redrive; see
/// [`WakeCompletionRedriveOutcome`] for the closed outcome set. A sustained
/// `abandoned` rate means node-side restores are failing after their
/// callers hang up; a sustained `shed` rate means a cancel storm exhausted
/// the concurrent-redrive cap.
pub fn wake_completion_redrive(outcome: WakeCompletionRedriveOutcome) {
    counter(
        "sandbox.api.wake_completion.redrive",
        1,
        &[pplx_space_metrics_emit::tag("outcome", outcome.as_str())],
    );
}
