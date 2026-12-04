//! The net-gateway as sbx-mgr sees it: route verification bundles, route security pushes, liveness,
//! inventory and sync cycles.

use super::*;

metric_vocabulary! {
    RouteVerificationBundleReloadResult {
        Updated => "updated",
        Unchanged => "unchanged",
        Absent => "absent",
        Missing => "missing",
        Invalid => "invalid",
        Stale => "stale",
        Conflict => "conflict",
    }
}

pub fn route_verification_bundle_reload(result: RouteVerificationBundleReloadResult) {
    counter(
        "sandbox.worker.route_verification_bundle.reload",
        1,
        &[tag("result", result.as_str())],
    );
}

pub fn route_verification_bundle_generation(generation: u64) {
    gauge(
        "sandbox.worker.route_verification_bundle.generation",
        generation as f64,
        &[],
    );
}

metric_vocabulary! {
    #[derive(Hash)]
    NetGatewayRouteVerificationStatus {
        Disabled => "disabled",
        Matched => "matched",
        Probing => "probing",
        Converging => "converging",
        Mismatched => "mismatched",
        Unsupported => "unsupported",
        Unknown => "unknown",
    }
}

pub fn net_gateway_route_verification(value: usize, status: NetGatewayRouteVerificationStatus) {
    gauge(
        "sandbox.worker.net_gateway.route_verification",
        value as f64,
        &[tag("status", status.as_str())],
    );
}

metric_vocabulary! {
    NetGatewayRouteSecurityPushOperation {
        Identity => "identity",
        VerificationKeys => "verification_keys",
    }
}

metric_vocabulary! {
    NetGatewayRouteSecurityPushOutcome {
        Applied => "applied",
        /// There is no local route identity to push at all.
        Absent => "absent",
        Diverged => "diverged",
        Unsupported => "unsupported",
        Failed => "failed",
    }
}

pub fn net_gateway_route_security_push(
    operation: NetGatewayRouteSecurityPushOperation,
    outcome: NetGatewayRouteSecurityPushOutcome,
) {
    counter(
        "sandbox.worker.net_gateway.route_security_push",
        1,
        &[
            tag("operation", operation.as_str()),
            tag("outcome", outcome.as_str()),
        ],
    );
}

/// `gateway_sha` value for a gateway running a binary that reports no sha, and
/// for one that has not answered a stats probe yet.
pub const NET_GATEWAY_SHA_UNKNOWN: &str = "unknown";

/// Placeholder for template metadata absent from the local sandbox row.
pub const NET_GATEWAY_INVENTORY_UNKNOWN: &str = "unknown";

/// Live net-gateway sidecars by gateway build and sandbox lifecycle.
pub fn net_gateway_live(value: usize, gateway_sha: &str, lifecycle: &str) {
    gauge(
        "sandbox.worker.net_gateway.live",
        value as f64,
        &[tag("gateway_sha", gateway_sha), tag("lifecycle", lifecycle)],
    );
}

metric_vocabulary! {
    #[derive(Hash)]
    NetGatewayTlsInterceptionMode {
        Off => "off",
        On => "on",
        Unknown => "unknown",
    }
}

/// Live net-gateway sidecars by accepted TLS mode, gateway build, pinned
/// template content identity, and sandbox lifecycle.
pub fn net_gateway_inventory(
    value: usize,
    tls_interception_mode: NetGatewayTlsInterceptionMode,
    gateway_sha: &str,
    template_content_hash: &str,
    lifecycle: &str,
) {
    gauge(
        "sandbox.worker.net_gateway.inventory",
        value as f64,
        &[
            tag("tls_interception_mode", tls_interception_mode.as_str()),
            tag("gateway_sha", gateway_sha),
            tag("template_content_hash", template_content_hash),
            tag("lifecycle", lifecycle),
        ],
    );
}

metric_vocabulary! {
    /// Terminal outcome of one deliberate operator-triggered net-gateway cycle.
    NetGatewayCycleResult {
        Ok => "ok",
        Error => "error",
    }
}

/// One deliberate operator-triggered net-gateway cycle (kill + relaunch of the
/// gateway sidecar) reaching a terminal outcome.
pub fn net_gateway_cycle(result: NetGatewayCycleResult) {
    counter(
        "sandbox.worker.net_gateway.cycles",
        1,
        &[tag("result", result.as_str())],
    );
}
