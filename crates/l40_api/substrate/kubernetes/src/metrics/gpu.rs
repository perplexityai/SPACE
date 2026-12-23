//! GPU sandbox admission metrics emitted by the Kubernetes substrate.

use pplx_space_metrics_emit::{counter, tag};

/// Outcome of a GPU sandbox admission attempt (`gpu_count > 0`).
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum GpuAdmissionOutcome {
    /// Pod created and admitted onto a GPU node.
    Admitted,
    /// Admission failed due to GPU capacity exhaustion / Kueue timeout.
    CapacityUnavailable,
    /// Admission failed for a non-capacity substrate or infrastructure error.
    Error,
}

impl GpuAdmissionOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Admitted => "admitted",
            Self::CapacityUnavailable => "capacity_unavailable",
            Self::Error => "error",
        }
    }
}

/// Emit `space.gpu.admission{outcome:<outcome>}` for a GPU sandbox create.
pub fn admission(outcome: GpuAdmissionOutcome) {
    counter("gpu.admission", 1, &[tag("outcome", outcome.as_str())]);
}
