use std::net::SocketAddr;

use pplx_space_net_common::DenyReason;
use pplx_space_observability::test_capture::{CapturedEvent, CapturedEventsLayer, field_value};
use tracing_subscriber::layer::SubscriberExt as _;

use super::{Decision, TARGET, guardrail_rule};
use crate::egress::EgressProtocol;

const SANDBOX: &str = "sbx-test";

fn guest() -> SocketAddr {
    "10.0.0.2:40000".parse().unwrap()
}

fn destination() -> SocketAddr {
    "192.0.2.10:443".parse().unwrap()
}

fn capture(emit: impl FnOnce()) -> Vec<CapturedEvent> {
    let layer = CapturedEventsLayer::new().with_target(TARGET);
    let events = layer.events();
    let subscriber = tracing_subscriber::registry()
        .with(tracing::level_filters::LevelFilter::INFO)
        .with(layer);
    tracing::subscriber::with_default(subscriber, emit);
    events.events()
}

#[test]
fn guardrail_denial_names_the_guardrail_as_the_firewall_rule() {
    let events = capture(|| {
        let reason = DenyReason::PlatformGuardrail {
            guardrail_id: "imds",
        };
        Decision::blocked(
            SANDBOX,
            EgressProtocol::Tcp,
            Some(guest()),
            destination(),
            reason.label(),
            guardrail_rule(reason),
        )
        .record();
    });

    let [event] = events.as_slice() else {
        panic!("expected one decision record, got {events:?}");
    };
    for (field, expected) in [
        ("class_uid", "4001"),
        ("category_uid", "4"),
        ("activity_id", "5"),
        ("type_uid", "400105"),
        ("action_id", "2"),
        ("disposition_id", "2"),
        ("status_id", "2"),
        ("action", "Denied"),
        ("disposition", "Blocked"),
        ("status_detail", "platform_guardrail"),
        ("firewall_rule.name", "imds"),
        ("src_endpoint.ip", "10.0.0.2"),
        ("src_endpoint.port", "40000"),
        ("dst_endpoint.ip", "192.0.2.10"),
        ("dst_endpoint.port", "443"),
        ("connection_info.protocol_num", "6"),
        ("unmapped.sandbox_id", SANDBOX),
    ] {
        assert_eq!(field_value(event, field), Some(expected), "{field}");
    }
}

#[test]
fn tenant_denials_and_admitted_flows_carry_no_rule() {
    let events = capture(|| {
        Decision::blocked(
            SANDBOX,
            EgressProtocol::Udp,
            Some(guest()),
            destination(),
            DenyReason::Rule.label(),
            guardrail_rule(DenyReason::Rule),
        )
        .record();
        Decision::allowed(
            SANDBOX,
            EgressProtocol::Tcp,
            None,
            destination(),
            "tunnelled",
        )
        .record();
    });

    let [denied, allowed] = events.as_slice() else {
        panic!("expected two decision records, got {events:?}");
    };
    assert_eq!(field_value(denied, "status_detail"), Some("explicit_deny"));
    assert_eq!(
        field_value(denied, "connection_info.protocol_num"),
        Some("17")
    );
    assert_eq!(field_value(denied, "firewall_rule.name"), None);

    assert_eq!(field_value(allowed, "activity_id"), Some("1"));
    assert_eq!(field_value(allowed, "type_uid"), Some("400101"));
    assert_eq!(field_value(allowed, "disposition"), Some("Allowed"));
    assert_eq!(field_value(allowed, "status_detail"), Some("tunnelled"));
    assert_eq!(field_value(allowed, "src_endpoint.ip"), None);
    assert_eq!(field_value(allowed, "firewall_rule.name"), None);
}

#[test]
fn records_are_off_without_the_switch() {
    // The test process never sets the switch, so `emit` must stay silent even
    // though the subscriber would accept the record.
    assert!(!super::enabled());
    let events = capture(|| {
        Decision::allowed(
            SANDBOX,
            EgressProtocol::Tcp,
            None,
            destination(),
            "tunnelled",
        )
        .emit();
    });
    assert!(events.is_empty(), "{events:?}");
}
