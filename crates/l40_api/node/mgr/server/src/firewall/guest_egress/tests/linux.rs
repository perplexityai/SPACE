//! The exceptions against nftables in a disposable network namespace. Needs
//! root, iproute2 and nftables; listed in the nextest privileged group.
use std::io::ErrorKind;
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::time::Duration;

use super::*;
use crate::firewall::{
    PRE_TPROXY_GUARDRAILS_CHAIN, SANDBOX_TABLE, apply_nft_json, namespace_rules_json,
    nft_chain_json, packaged_pre_tproxy_guardrails_policy_for_test, scrub_namespace_tables,
};
use crate::netns_tests::{TestNamespace, inside, ip, link_guest};

const PRIVILEGE: &str = "create network namespaces and nftables tables";
/// The guest side of [`link_guest`], which the source guard admits.
const GUEST: &str = "10.0.0.2";
const DENIED: &str = "100.64.1.1:53";
/// Outside every packaged and operator drop.
const OPEN: &str = "198.51.100.1:53";

// nft rewrites some expressions when it lists them, such as a /32 prefix and
// a one-element `ct state` set. Catches a rendering that nft accepts but lists
// differently, which would fail every namespace built with it.
#[test]
fn installed_exceptions_validate_against_the_nft_listing() {
    if !pplx_space_test_env::root_or_skip(PRIVILEGE) {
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
    assert!(
        GuestEgressExceptions::default()
            .validate_chain(&chain)
            .is_err()
    );
}

/// Replaces the namespace's tables with the rules a slot gets for
/// `configured`, as a reset does.
fn install(namespace: &TestNamespace, configured: &GuestEgressExceptions) {
    let ns = namespace.name();
    scrub_namespace_tables(ns).unwrap();
    let rules = namespace_rules_json(
        "vpeer-000001",
        "10.12.0.1",
        GUEST,
        &configured
            .wrap_pre_tproxy_policy(packaged_pre_tproxy_guardrails_policy_for_test())
            .unwrap(),
    );
    apply_nft_json(&rules, Some(ns)).unwrap();
}

/// A guest linked to `target` over tap0, with [`DENIED`] and [`OPEN`] on
/// `target` and routed from the guest.
fn linked() -> (TestNamespace, TestNamespace) {
    let target = TestNamespace::create();
    let guest = TestNamespace::create();
    link_guest(&target, &guest);
    for address in [DENIED, OPEN] {
        let address = address.parse::<SocketAddr>().unwrap().ip().to_string();
        ip(&[
            "-n",
            target.name(),
            "addr",
            "add",
            &format!("{address}/32"),
            "dev",
            "tap0",
        ]);
        ip(&[
            "-n",
            guest.name(),
            "route",
            "add",
            &address,
            "via",
            "10.0.0.1",
        ]);
    }
    (target, guest)
}

fn receiver(target: &TestNamespace, address: &str) -> UdpSocket {
    let socket = inside(target.name(), || UdpSocket::bind(address).unwrap());
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    socket
}

/// Sends `datagram` to [`DENIED`], then a marker to [`OPEN`] over the same
/// link, and says whether `denied` got the datagram: once the later marker
/// is in, a delivered datagram is too.
fn delivered(sender: &UdpSocket, denied: &UdpSocket, open: &UdpSocket, datagram: &[u8]) -> bool {
    sender.send_to(datagram, DENIED).unwrap();
    sender.send_to(b"marker", OPEN).unwrap();
    let mut buffer = [0; 16];
    let received = open.recv(&mut buffer).unwrap();
    assert_eq!(buffer.get(..received), Some(&b"marker"[..]));
    denied.set_nonblocking(true).unwrap();
    let result = match denied.recv(&mut buffer) {
        Ok(received) => {
            assert_eq!(buffer.get(..received), Some(datagram));
            true
        }
        Err(error) if error.kind() == ErrorKind::WouldBlock => false,
        Err(error) => panic!("{error}"),
    };
    denied.set_nonblocking(false).unwrap();
    result
}

// Catches rules that validate but do not act on traffic from tap0: a denied
// range outside RFC1918 that stays reachable, or an allowed private
// destination that stays unreachable.
#[test]
fn operator_exceptions_hold_for_real_guest_packets() {
    if !pplx_space_test_env::root_or_skip(PRIVILEGE) {
        return;
    }
    let (target, guest) = linked();
    install(&target, &exceptions(&["10.0.0.1:8080"], &["100.64.0.0/10"]));
    let denied = receiver(&target, DENIED);
    let open = receiver(&target, OPEN);
    let allowed = inside(target.name(), || {
        TcpListener::bind("10.0.0.1:8080").unwrap()
    });
    let _private = inside(target.name(), || {
        TcpListener::bind("10.0.0.1:8081").unwrap()
    });
    let sender = inside(guest.name(), || UdpSocket::bind("10.0.0.2:0").unwrap());

    assert!(!delivered(&sender, &denied, &open, b"denied"));
    let connect = |port: u16| {
        inside(guest.name(), || {
            TcpStream::connect_timeout(
                &SocketAddr::from(([10, 0, 0, 1], port)),
                Duration::from_secs(1),
            )
        })
    };
    connect(8080).unwrap();
    allowed.accept().unwrap();
    let error = connect(8081).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::TimedOut, "{error}");
}

// Catches a reset that keeps the namespace's connection tracking entries: a
// flow from before the reset still reaches a range the new rules deny.
#[test]
fn a_reset_stops_a_flow_that_a_new_deny_covers() {
    if !pplx_space_test_env::root_or_skip(PRIVILEGE) {
        return;
    }
    let (target, guest) = linked();
    install(&target, &GuestEgressExceptions::default());
    let denied = receiver(&target, DENIED);
    let open = receiver(&target, OPEN);
    let sender = inside(guest.name(), || UdpSocket::bind("10.0.0.2:0").unwrap());
    sender
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    assert!(delivered(&sender, &denied, &open, b"first"));
    // A reply completes the flow in connection tracking.
    denied
        .send_to(b"reply", sender.local_addr().unwrap())
        .unwrap();
    let mut buffer = [0; 16];
    sender.recv(&mut buffer).unwrap();

    install(&target, &exceptions(&[], &["100.64.0.0/10"]));
    // The new tables alone do not stop the flow.
    assert!(delivered(&sender, &denied, &open, b"kept"));
    crate::net::flush_namespace_transient_state(target.name()).unwrap();
    assert!(!delivered(&sender, &denied, &open, b"after"));
}
