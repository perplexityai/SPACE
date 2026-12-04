//! [`SandboxPortExposure`]: a sandbox's port exposure row as the API returns
//! it, which the lifecycle controller re-arms after a wake.

use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxId;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SandboxPortExposure {
    pub sandbox_id: SandboxId,
    pub protocol: String,
    pub guest_port: i32,
    pub visibility: String,
    pub source: String,
    pub desired_state: String,
    pub apply_state: String,
    pub last_applied_node_id: Option<NodeId>,
    pub last_error: Option<String>,
    /// Last observed in-VM loopback bridge status. One of `direct`,
    /// `loopback_forwarded`, `waiting_for_listener`, `bind_conflict`,
    /// `failed`, or NULL when the bridge has never been observed (e.g., a
    /// `failed` apply that didn't reach the in-VM agent).
    pub last_bridge_status: Option<String>,
    /// Last observed `service_generation` from `spaced-guest-svc`. A change
    /// between successive observations means the guest agent restarted; the
    /// reconciler treats that as a forced re-application.
    pub last_applied_bridge_generation: Option<String>,
    #[serde(with = "time::serde::rfc3339::option")]
    pub last_observed_at: Option<OffsetDateTime>,
    #[serde(with = "time::serde::rfc3339")]
    pub created_at: OffsetDateTime,
    #[serde(with = "time::serde::rfc3339")]
    pub updated_at: OffsetDateTime,
}

impl From<pplx_space_sandbox_store::port_exposures::PortExposureRecord> for SandboxPortExposure {
    fn from(record: pplx_space_sandbox_store::port_exposures::PortExposureRecord) -> Self {
        let pplx_space_sandbox_store::port_exposures::PortExposureRecord {
            sandbox_id,
            protocol,
            guest_port,
            visibility,
            source,
            desired_state,
            apply_state,
            last_applied_node_id,
            last_error,
            last_bridge_status,
            last_applied_bridge_generation,
            last_observed_at,
            created_at,
            updated_at,
        } = record;
        Self {
            sandbox_id,
            protocol,
            guest_port,
            visibility,
            source,
            desired_state,
            apply_state,
            last_applied_node_id,
            last_error,
            last_bridge_status,
            last_applied_bridge_generation,
            last_observed_at,
            created_at,
            updated_at,
        }
    }
}
