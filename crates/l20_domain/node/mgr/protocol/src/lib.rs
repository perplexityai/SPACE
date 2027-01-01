//! Node-manager wire contract: the generated `space.node.v1` protobuf types
//! and service stubs; the execution-fence and instance-target domain types
//! with their proto conversions; `execution_preflight_result` with its limit
//! and the deprecated execution-authority header constant; the cache-disk
//! scheduling effect with the `CacheDiskStatus` methods that derive it; the
//! words that say why a disk slot call was refused; and the compare of the
//! node's list of a sandbox's volumes with the control plane's stamp.
//!
//! It is its own crate so code that speaks the contract without dialing
//! node-manager's socket need not link the client's connection and retry
//! code. `pplx-space-node-mgr-client` re-exports these items so existing paths
//! keep working.

pub mod proto {
    #![allow(
        clippy::allow_attributes_without_reason,
        reason = "tonic and prost emit bare allows"
    )]
    /// Nonempty start token rejected safely by servers predating diagnostic scans.
    pub const DIAGNOSTIC_ORPHAN_START: &str = "diagnostic-start-v1";
    /// `ResourceExhausted` text of a node diagnostic refused before it ran,
    /// when every diagnostic slot is taken; retryable. Old node-managers send
    /// the same text.
    pub const NODE_DIAGNOSTIC_CAPACITY_REFUSAL: &str = "node diagnostic capacity exhausted; retry";
    /// `ResourceExhausted` text of an orphan inventory page refused while
    /// another caller's page is served; retryable with the same token. Old
    /// node-managers send the same text.
    pub const ORPHAN_INVENTORY_BUSY_REFUSAL: &str = "orphan inventory is busy; retry";
    tonic::include_proto!("space.node.v1");
}

pub mod capture_receipt;
pub mod execution_fence;
pub mod volume_slot_refusal;
pub mod volume_stamp;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheDiskSchedulingEffect {
    Open,
    WarnOnly,
    Full,
    Unavailable,
}

impl proto::CacheDiskStatus {
    pub fn admission_state_enum(&self) -> proto::CacheDiskAdmissionState {
        proto::CacheDiskAdmissionState::try_from(self.admission_state).unwrap_or_default()
    }

    pub fn scheduling_effect(&self) -> CacheDiskSchedulingEffect {
        match self.admission_state_enum() {
            proto::CacheDiskAdmissionState::Ready => CacheDiskSchedulingEffect::Open,
            proto::CacheDiskAdmissionState::Warning => CacheDiskSchedulingEffect::WarnOnly,
            proto::CacheDiskAdmissionState::Full => CacheDiskSchedulingEffect::Full,
            proto::CacheDiskAdmissionState::Unavailable
            | proto::CacheDiskAdmissionState::Unspecified => CacheDiskSchedulingEffect::Unavailable,
        }
    }
}
