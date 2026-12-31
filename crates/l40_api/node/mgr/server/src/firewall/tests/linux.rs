//! Namespace rule installation against nftables in a disposable network
//! namespace. Needs root, iproute2 and nftables; listed in the nextest
//! privileged group.
use std::io::ErrorKind;
use std::net::UdpSocket;
use std::time::Duration;

use super::super::*;
use crate::netns_tests::{TestNamespace, inside, link_guest};

const VPEER: &str = "vpeer-000001";
const VPEER_IP: &str = "10.12.0.1";

fn sandbox_table(namespace: &TestNamespace) -> serde_json::Value {
    let output = nft_output(
        Some(namespace.name()),
        &["-j", "list", "table", "ip", SANDBOX_TABLE],
    )
    .unwrap();
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn reinstall_over_a_leftover_sandbox_table_fails_whole() {
    if !pplx_space_test_env::root_or_skip("create network namespaces and nftables tables") {
        return;
    }
    let namespace = TestNamespace::create();
    let ns = namespace.name();
    let rules = namespace_rules_json(
        VPEER,
        VPEER_IP,
        crate::net::GUEST_IP,
        super::packaged_pre_tproxy_guardrails_policy(),
    );
    apply_nft_json(&rules, Some(ns)).unwrap();
    let installed = sandbox_table(&namespace);

    // As after a teardown that failed to delete the table: appending would
    // duplicate every rule, so the transaction is refused and nothing changes.
    let error = apply_nft_json(&rules, Some(ns)).unwrap_err();
    assert!(matches!(error, FirewallError::Apply { .. }), "{error}");
    assert_eq!(sandbox_table(&namespace), installed);
}

fn has_table(namespace: &TestNamespace, family: &str, name: &str) -> bool {
    nft_output(Some(namespace.name()), &["list", "table", family, name])
        .unwrap()
        .status
        .success()
}

// The in-place slot reset removes the firewall-rules table with the other
// owned tables, so the next occupant starts like a fresh slot. Catches a
// reset that leaves an installed or half-installed table behind, and one that
// removes more than SPACE's tables or fails on an absent one.
#[test]
fn scrub_removes_every_owned_table_including_firewall_rules() {
    if !pplx_space_test_env::root_or_skip("create network namespaces and nftables tables") {
        return;
    }
    let namespace = TestNamespace::create();
    let ns = Some(namespace.name());
    apply_nft_json(
        &namespace_rules_json(
            VPEER,
            VPEER_IP,
            crate::net::GUEST_IP,
            super::packaged_pre_tproxy_guardrails_policy(),
        ),
        ns,
    )
    .unwrap();
    apply_nft_script(&guest_l2_ingress_policy_script(), ns).unwrap();
    apply_nft_script(
        "add table ip proxy
add table ip space_firewall_rules
add chain ip space_firewall_rules guest_drop { type filter hook prerouting priority -176; }
add table ip unrelated
",
        ns,
    )
    .unwrap();
    for (family, table) in [
        ("ip", SANDBOX_TABLE),
        ("netdev", SANDBOX_L2_TABLE),
        ("ip", "proxy"),
        ("ip", "space_firewall_rules"),
        ("ip", "unrelated"),
    ] {
        assert!(has_table(&namespace, family, table), "{family} {table}");
    }

    scrub_namespace_tables(namespace.name()).unwrap();

    for (family, table) in [
        ("ip", SANDBOX_TABLE),
        ("netdev", SANDBOX_L2_TABLE),
        ("ip", "proxy"),
        ("ip", "space_firewall_rules"),
    ] {
        assert!(!has_table(&namespace, family, table), "{family} {table}");
    }
    assert!(has_table(&namespace, "ip", "unrelated"));

    // A slot whose tables are already gone scrubs cleanly.
    scrub_namespace_tables(namespace.name()).unwrap();
}

// Catches a packaged policy that does not drop untracked guest packets.
#[test]
fn packaged_policy_drops_untracked_guest_packets() {
    if !pplx_space_test_env::root_or_skip("create network namespaces and nftables tables") {
        return;
    }
    let target = TestNamespace::create();
    let guest = TestNamespace::create();
    link_guest(&target, &guest);
    let listener = inside(target.name(), || UdpSocket::bind("10.0.0.1:53").unwrap());
    listener
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let sender = inside(guest.name(), || UdpSocket::bind("10.0.0.2:0").unwrap());
    let mut buffer = [0; 16];

    // The path works before installation.
    sender.send_to(b"before", "10.0.0.1:53").unwrap();
    assert_eq!(listener.recv(&mut buffer).unwrap(), 6);

    let ns = Some(target.name());
    apply_nft_json(
        &namespace_rules_json(
            VPEER,
            VPEER_IP,
            "10.0.0.2",
            super::packaged_pre_tproxy_guardrails_policy(),
        ),
        ns,
    )
    .unwrap();
    apply_nft_script(
        "add table ip untracked
add chain ip untracked prerouting { type filter hook prerouting priority -300; }
add rule ip untracked prerouting iifname tap0 notrack
",
        ns,
    )
    .unwrap();

    sender.send_to(b"untracked", "10.0.0.1:53").unwrap();
    listener
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    assert_eq!(
        listener.recv(&mut buffer).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
}

// Catches a live lease that keeps passing guest packets conntrack calls
// invalid because startup did not add the drop to its namespace.
#[test]
fn live_namespace_gains_the_drop_for_invalid_guest_packets() {
    if !pplx_space_test_env::root_or_skip("create network namespaces and nftables tables") {
        return;
    }
    let target = TestNamespace::create();
    let guest = TestNamespace::create();
    link_guest(&target, &guest);
    let ns = Some(target.name());
    apply_nft_json(
        &namespace_rules_json(
            VPEER,
            VPEER_IP,
            "10.0.0.2",
            super::packaged_pre_tproxy_guardrails_policy(),
        ),
        ns,
    )
    .unwrap();
    let chain = || {
        nft_chain_json(ns, "ip", SANDBOX_TABLE, PRE_TPROXY_GUARDRAILS_CHAIN)
            .unwrap()
            .unwrap()
    };
    // The namespace as an earlier release built it.
    let removals = owned_rule_removals(
        Some(&chain()),
        SANDBOX_TABLE,
        PRE_TPROXY_GUARDRAILS_CHAIN,
        UNTRACKED_GUEST_DROP_COMMENT,
    )
    .unwrap();
    apply_nft_json(&serde_json::json!({ "nftables": removals }).to_string(), ns).unwrap();
    validate_untracked_guest_drop(Some(&chain())).unwrap_err();

    ensure_untracked_guest_drop(target.name()).unwrap();
    ensure_untracked_guest_drop(target.name()).unwrap();

    let rules = || {
        chain()["nftables"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|entry| entry.get("rule").cloned())
            .collect::<Vec<_>>()
    };
    let positions = |comment: &str| {
        rules()
            .iter()
            .enumerate()
            .filter(|(_, rule)| rule["comment"] == comment)
            .map(|(position, _)| position)
            .collect::<Vec<_>>()
    };
    let established = positions(ESTABLISHED_RETURN_COMMENT)[0];
    assert_eq!(positions(UNTRACKED_GUEST_DROP_COMMENT), [established + 1]);
    validate_untracked_guest_drop(Some(&chain())).unwrap();

    // An echo reply that answers no request is invalid to conntrack.
    inside(guest.name(), || {
        let socket = socket2::Socket::new(
            socket2::Domain::IPV4,
            socket2::Type::RAW,
            Some(socket2::Protocol::ICMPV4),
        )
        .unwrap();
        let address: std::net::SocketAddr = "10.0.0.1:0".parse().unwrap();
        socket
            .send_to(&[0, 0, 0xff, 0xfd, 0, 1, 0, 1], &address.into())
            .unwrap();
    });
    let dropped = || {
        rules()
            .iter()
            .filter(|rule| rule["comment"] == UNTRACKED_GUEST_DROP_COMMENT)
            .flat_map(|rule| rule["expr"].as_array().unwrap().clone())
            .find_map(|expr| expr["counter"]["packets"].as_u64())
            .unwrap()
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while dropped() == 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(dropped(), 1);
}
