//! Opt-in egress decision records shaped as OCSF Network Activity events.
//!
//! The gateway already meters every egress verdict and logs denials, but those
//! records use gateway-specific field names and are not emitted for admitted
//! flows. This module emits one record per decided flow under a dedicated
//! tracing target, with field names taken from the Open Cybersecurity Schema
//! Framework (OCSF) Network Activity class (`class_uid` 4001,
//! <https://schema.ocsf.io/classes/network_activity>), so a log pipeline can
//! forward the records to a SIEM without a per-field remap.
//!
//! Records are off unless the gateway starts with
//! [`OCSF_DECISIONS_ENV`](pplx_space_net_gateway_client::OCSF_DECISIONS_ENV)
//! set to a truthy value; Sandbox Manager forwards that variable from its own
//! environment. When on, records are `INFO` events on [`TARGET`] and reach the
//! gateway's stdout log stream with its other logs.
//!
//! TCP records are written when the flow ends, because that is where the proxy
//! learns its terminal outcome, so `time` is the close time of a long-lived
//! admitted flow. UDP records are written per refused datagram and once per new
//! admitted session; reserved-resolver DNS datagrams that pass are not recorded.
//!
//! The record covers the admission decision only. Bytes, durations and the
//! per-request outcomes of an admitted plaintext HTTP flow stay in the
//! existing metrics.

use std::net::SocketAddr;
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

use pplx_space_net_common::DenyReason;

use crate::egress::{EgressProtocol, TcpAdmissionDenial};

/// Tracing target for decision records, so a log pipeline can select them.
pub const TARGET: &str = "space_net_gateway::ocsf";

/// OCSF schema version the field names and enum values follow.
pub const SCHEMA_VERSION: &str = "1.4.0";

const CLASS_UID: u32 = 4001;
const CATEGORY_UID: u32 = 4;
const SEVERITY_INFORMATIONAL: u8 = 1;
const PRODUCT_NAME: &str = "SPACE net-gateway";
const VENDOR_NAME: &str = "SPACE";

/// Whether the gateway let the flow leave the sandbox.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Disposition {
    Allowed,
    Blocked,
}

impl Disposition {
    /// OCSF `activity_id`: 1 = Open for an admitted flow, 5 = Refuse for a
    /// refused one.
    pub const fn activity_id(self) -> u8 {
        match self {
            Self::Allowed => 1,
            Self::Blocked => 5,
        }
    }

    pub const fn activity_name(self) -> &'static str {
        match self {
            Self::Allowed => "Open",
            Self::Blocked => "Refuse",
        }
    }

    /// OCSF `action_id` (Security Control profile): 1 = Allowed, 2 = Denied.
    pub const fn action_id(self) -> u8 {
        match self {
            Self::Allowed => 1,
            Self::Blocked => 2,
        }
    }

    pub const fn action(self) -> &'static str {
        match self {
            Self::Allowed => "Allowed",
            Self::Blocked => "Denied",
        }
    }

    /// OCSF `disposition_id` (Security Control profile): 1 = Allowed,
    /// 2 = Blocked.
    pub const fn disposition_id(self) -> u8 {
        match self {
            Self::Allowed => 1,
            Self::Blocked => 2,
        }
    }

    pub const fn disposition(self) -> &'static str {
        match self {
            Self::Allowed => "Allowed",
            Self::Blocked => "Blocked",
        }
    }

    /// OCSF `status_id`: 1 = Success, 2 = Failure.
    pub const fn status_id(self) -> u8 {
        match self {
            Self::Allowed => 1,
            Self::Blocked => 2,
        }
    }

    pub const fn status(self) -> &'static str {
        match self {
            Self::Allowed => "Success",
            Self::Blocked => "Failure",
        }
    }

    /// OCSF `type_uid`: `class_uid * 100 + activity_id`.
    pub const fn type_uid(self) -> u32 {
        CLASS_UID * 100 + self.activity_id() as u32
    }
}

/// IANA protocol number, the OCSF `connection_info.protocol_num`.
const fn protocol_num(protocol: EgressProtocol) -> u8 {
    match protocol {
        EgressProtocol::Tcp => 6,
        EgressProtocol::Udp => 17,
    }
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
    /// Gateway reason label, the OCSF `status_detail`. For an admitted flow
    /// this names how the flow was relayed.
    pub reason: &'static str,
    /// The control that decided the flow, the OCSF `firewall_rule.name`.
    /// Only platform guardrails carry an identifier today; tenant rules do
    /// not yet report which entry matched.
    pub rule: Option<&'static str>,
}

impl Decision {
    pub fn allowed(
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

    pub fn blocked(
        sandbox_id: &'static str,
        protocol: EgressProtocol,
        src: Option<SocketAddr>,
        dst: SocketAddr,
        reason: &'static str,
    ) -> Self {
        Self {
            disposition: Disposition::Blocked,
            ..Self::allowed(sandbox_id, protocol, src, dst, reason)
        }
    }

    /// A refusal by the policy evaluator, carrying the guardrail identifier
    /// when a platform guardrail decided it.
    pub fn denied(
        sandbox_id: &'static str,
        protocol: EgressProtocol,
        src: Option<SocketAddr>,
        dst: SocketAddr,
        reason: DenyReason,
    ) -> Self {
        Self {
            rule: deny_rule(reason),
            ..Self::blocked(sandbox_id, protocol, src, dst, reason.label())
        }
    }

    /// A TCP admission refusal.
    pub fn tcp_admission_denied(
        sandbox_id: &'static str,
        src: Option<SocketAddr>,
        dst: SocketAddr,
        denial: TcpAdmissionDenial,
    ) -> Self {
        let rule = match denial {
            TcpAdmissionDenial::DnsAttribution(reason) => deny_rule(reason),
            TcpAdmissionDenial::PolicyChanged => None,
        };
        Self {
            rule,
            ..Self::blocked(sandbox_id, EgressProtocol::Tcp, src, dst, denial.label())
        }
    }

    /// Emit the record if the gateway started with records turned on.
    pub fn emit(&self) {
        if enabled() {
            self.record();
        }
    }

    /// Write the record unconditionally. [`Self::emit`] is the production
    /// entry point.
    fn record(&self) {
        let disposition = self.disposition;
        tracing::info!(
            target: TARGET,
            class_uid = CLASS_UID,
            class_name = "Network Activity",
            category_uid = CATEGORY_UID,
            category_name = "Network Activity",
            activity_id = disposition.activity_id(),
            activity_name = disposition.activity_name(),
            type_uid = disposition.type_uid(),
            action_id = disposition.action_id(),
            action = disposition.action(),
            disposition_id = disposition.disposition_id(),
            disposition = disposition.disposition(),
            status_id = disposition.status_id(),
            status = disposition.status(),
            status_detail = self.reason,
            severity_id = SEVERITY_INFORMATIONAL,
            time = epoch_millis(),
            "metadata.version" = SCHEMA_VERSION,
            "metadata.product.name" = PRODUCT_NAME,
            "metadata.product.vendor_name" = VENDOR_NAME,
            "src_endpoint.ip" = self.src.map(|src| tracing::field::display(src.ip())),
            "src_endpoint.port" = self.src.map(|src| src.port()),
            "dst_endpoint.ip" = %self.dst.ip(),
            "dst_endpoint.port" = self.dst.port(),
            "connection_info.protocol_name" = self.protocol.as_str(),
            "connection_info.protocol_num" = protocol_num(self.protocol),
            "firewall_rule.name" = self.rule,
            "unmapped.sandbox_id" = self.sandbox_id,
            "egress decision"
        );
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

const fn deny_rule(reason: DenyReason) -> Option<&'static str> {
    match reason {
        DenyReason::PlatformGuardrail { guardrail_id } => Some(guardrail_id),
        DenyReason::Rule | DenyReason::Default => None,
    }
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
