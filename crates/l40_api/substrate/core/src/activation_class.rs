//! The class a cluster activation token is charged as. The substrate's
//! `ActivationAdmission::admit` takes the equivalent `ActivationAdmissionClass`,
//! which `ClusterSandboxAdmission` maps onto this one.

use pplx_space_sandbox_metrics::admission::AdmissionOperationClass;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterActivationClass {
    Cold,
    Restore,
}

impl ClusterActivationClass {
    pub const fn metric_class(self) -> AdmissionOperationClass {
        match self {
            Self::Cold => AdmissionOperationClass::ColdActivation,
            Self::Restore => AdmissionOperationClass::RestoreActivation,
        }
    }
}
