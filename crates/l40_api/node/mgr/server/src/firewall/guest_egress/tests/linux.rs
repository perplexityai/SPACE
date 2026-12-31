//! The exceptions against nftables in a disposable network namespace. Needs
//! root, iproute2 and nftables; listed in the nextest privileged group.
use super::*;
use crate::firewall::{
    PRE_TPROXY_GUARDRAILS_CHAIN, SANDBOX_TABLE, apply_nft_json, namespace_rules_json,
    nft_chain_json, packaged_pre_tproxy_guardrails_policy_for_test,
};
use crate::netns_tests::TestNamespace;

// nft rewrites some expressions when it lists them, such as a /32 prefix and
// a one-element `ct state` set. Catches a rendering that nft accepts but lists
// differently, which would fail every namespace built with it.
#[test]
fn installed_exceptions_validate_against_the_nft_listing() {
    if !pplx_space_test_env::root_or_skip("create network namespaces and nftables tables") {
        return;
    }
    let configured = exceptions(
        &["10.0.0.5:443", "100.64.1.7:8080"],
        &["100.64.0.0/10", "203.0.113.9/32"],
    );
    let namespace = TestNamespace::create();
    let ns = namespace.name();
    let rules = namespace_rules_json(
        "vpeer-000001",
        "10.12.0.1",
        crate::net::GUEST_IP,
        &configured
            .wrap_pre_tproxy_policy(packaged_pre_tproxy_guardrails_policy_for_test())
            .unwrap(),
    );
    apply_nft_json(&rules, Some(ns)).unwrap();
    let chain = nft_chain_json(Some(ns), "ip", SANDBOX_TABLE, PRE_TPROXY_GUARDRAILS_CHAIN)
        .unwrap()
        .unwrap();

    configured.validate_chain(&chain).unwrap();
    assert!(GuestEgressExceptions::default().validate_chain(&chain).is_err());
}
