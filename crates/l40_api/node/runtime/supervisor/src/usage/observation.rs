//! What the node reports about one VM's usage, and where it goes.

use jiff::Timestamp;
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use uuid::Uuid;

use super::meter::Counters;

/// The cumulative counters of one epoch at one instant.
///
/// Each observation replaces the ones before it with the same epoch, so a
/// repeated one costs nothing and the next makes up for a lost one. Nothing
/// makes up for a lost final. Totals of different epochs are independent and
/// add up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Observation {
    pub(crate) event_id: Uuid,
    pub(crate) usage_owner_json: Option<String>,
    /// When the counters were last brought up to date, not when this was sent.
    pub(crate) observed_at: Timestamp,
    /// The epoch has ended and nothing more follows for it. Usually the VM
    /// stopped, but it can run on under a new epoch. An epoch whose supervisor
    /// crashed has no final, and its last observation stands.
    pub(crate) is_final: bool,
    pub(crate) sandbox: SandboxId,
    pub(crate) execution: SandboxActivationAttemptId,
    pub(crate) counters: Counters,
}

/// Called with the VM's meter locked, so it must not wait for
/// anything slower than the log.
pub(crate) trait ObservationSink: Send + Sync {
    fn observe(&self, observation: Observation);
}

/// Writes observations to the supervisor's log.
pub(crate) struct LogSink;

impl ObservationSink for LogSink {
    fn observe(&self, observation: Observation) {
        let counters = observation.counters;
        // A counter that is not known is left out of the event.
        tracing::info!(
            event_id = %observation.event_id,
            observed_at = %observation.observed_at,
            is_final = observation.is_final,
            sandbox_id = %observation.sandbox,
            execution_id = %observation.execution,
            counter_epoch = %counters.counter_epoch,
            segment_id = counters.segment_id,
            cpu_usage_usec = counters.cpu_usage_usec,
            allocated_vcpu_ms = counters.allocated_vcpu_ms,
            allocated_memory_mib_ms = counters.allocated_memory_mib_ms,
            running_ms = counters.running_ms,
            "sandbox usage observed"
        );
    }
}
