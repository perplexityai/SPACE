//! Opt-in egress decision records shaped as OCSF Network Activity events
//! (`class_uid` 4001, <https://schema.ocsf.io/classes/network_activity>), so a
//! log pipeline can forward them to a SIEM without a per-field remap.
//!
//! Records are off unless the gateway starts with
//! [`OCSF_DECISIONS_ENV`](pplx_space_net_gateway_client::OCSF_DECISIONS_ENV)
//! set; Sandbox Manager forwards it. When on, each record is an `INFO` event on
//! [`TARGET`] in the gateway's stdout log stream.
//!
//! TCP records are written when the flow ends, where the proxy learns its
//! outcome, so `time` is the close time. UDP records are written per refused
//! datagram and once per admitted session. Bytes and durations stay in the
//! existing metrics.

use std::net::SocketAddr;
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

use pplx_space_net_common::DenyReason;

use crate::egress::EgressProtocol;

/// Tracing target for decision records, so a log pipeline can select them.
pub const TARGET: &str = "space_net_gateway::ocsf";

/// OCSF schema version the field names and enum values follow.
pub const SCHEMA_VERSION: &str = "1.4.0";

const CLASS_UID: u32 = 4001;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Disposition {
    Allowed,
    Blocked,
}

/// One egress decision for one guest flow.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Decision {
    pub sandbox_id: &'static str,
    pub protocol: EgressProtocol,
    /// The guest's address, when the transport exposes it.
    pub src: Option<SocketAddr>,
    pub dst: SocketAddr,
    pub disposition: Disposition,
    /// Gateway reason label, the OCSF `status_detail`.
    pub reason: &'static str,
    /// The control that decided the flow, the OCSF `firewall_rule.name`. Only
    /// platform guardrails carry an identifier today.
    pub rule: Option<&'static str>,
}

impl Decision {
    pub const fn allowed(
        sandbox_id: &'static str,
        protocol: EgressProtocol,
        src: Option<SocketAddr>,
        dst: SocketAddr,
        reason: &'static str,
    ) -> Self {
        Self {
            sandbox_id,
            protocol,
            src,
            dst,
            disposition: Disposition::Allowed,
            reason,
            rule: None,
        }
    }

    pub const fn blocked(
        sandbox_id: &'static str,
        protocol: EgressProtocol,
        src: Option<SocketAddr>,
        dst: SocketAddr,
        reason: &'static str,
        rule: Option<&'static str>,
    ) -> Self {
        Self {
            sandbox_id,
            protocol,
            src,
            dst,
            disposition: Disposition::Blocked,
            reason,
            rule,
        }
    }

    /// Emit the record if the gateway started with records turned on.
    pub fn emit(&self) {
        if enabled() {
            self.record();
        }
    }

    fn record(&self) {
        // OCSF enum values: activity Open (1) / Refuse (5); action, disposition
        // and status all use 1 for the allowed case and 2 for the refused one.
        let (activity_id, activity_name, outcome_id, action, disposition, status) =
            match self.disposition {
                Disposition::Allowed => (1_u8, "Open", 1_u8, "Allowed", "Allowed", "Success"),
                Disposition::Blocked => (5, "Refuse", 2, "Denied", "Blocked", "Failure"),
            };
        let protocol_num: u8 = match self.protocol {
            EgressProtocol::Tcp => 6,
            EgressProtocol::Udp => 17,
        };
        tracing::info!(
            target: TARGET,
            class_uid = CLASS_UID,
            class_name = "Network Activity",
            category_uid = 4,
            category_name = "Network Activity",
            activity_id,
            activity_name,
            type_uid = CLASS_UID * 100 + u32::from(activity_id),
            action_id = outcome_id,
            action,
            disposition_id = outcome_id,
            disposition,
            status_id = outcome_id,
            status,
            status_detail = self.reason,
            severity_id = 1,
            time = epoch_millis(),
            "metadata.version" = SCHEMA_VERSION,
            "metadata.product.name" = "SPACE net-gateway",
            "metadata.product.vendor_name" = "SPACE",
            "src_endpoint.ip" = self.src.map(|src| tracing::field::display(src.ip())),
            "src_endpoint.port" = self.src.map(|src| src.port()),
            "dst_endpoint.ip" = %self.dst.ip(),
            "dst_endpoint.port" = self.dst.port(),
            "connection_info.protocol_name" = self.protocol.as_str(),
            "connection_info.protocol_num" = protocol_num,
            "firewall_rule.name" = self.rule,
            "unmapped.sandbox_id" = self.sandbox_id,
            "egress decision"
        );
    }
}

/// The guardrail that refused a flow, when a platform guardrail decided it.
pub const fn guardrail_rule(reason: DenyReason) -> Option<&'static str> {
    match reason {
        DenyReason::PlatformGuardrail { guardrail_id } => Some(guardrail_id),
        DenyReason::Rule | DenyReason::Default => None,
    }
}

/// Read once: the switch is a launch-time setting, and the hot path must not
/// consult the environment per flow.
fn enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        pplx_space_env_vars::env_flag_var(pplx_space_net_gateway_client::OCSF_DECISIONS_ENV, false)
    })
}

fn epoch_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

#[cfg(test)]
mod tests;
