#[cfg(feature = "kept-connections")]
use std::time::Instant;

#[cfg(feature = "kept-connections")]
use pplx_space_common_grpc::ConnectionWatch;

use super::*;

#[test]
fn blocking_budget_sits_below_node_rpc_timeout_which_sits_below_alb_idle() {
    // The timeout hierarchy the whole change rests on:
    //   blocking budget  <  node-RPC channel timeout  <  ALB idle timeout
    // The budget must finish (and a structured response flush) before tonic
    // severs the channel; the channel timeout must stay well below the ALB.
    const { assert!(BLOCKING_WAIT_MARGIN_SECS > 0, "margin must leave headroom") };
    assert!(
        NODE_RPC_BLOCKING_BUDGET < NODE_RPC_TIMEOUT,
        "blocking budget {NODE_RPC_BLOCKING_BUDGET:?} must be below the node-RPC timeout {NODE_RPC_TIMEOUT:?}",
    );
    assert_eq!(
        NODE_RPC_BLOCKING_BUDGET,
        Duration::from_secs(NODE_RPC_TIMEOUT_SECS - BLOCKING_WAIT_MARGIN_SECS),
    );
    const { assert!(NODE_RPC_TIMEOUT_SECS < ALB_IDLE_TIMEOUT_SECS) };
}

#[test]
fn node_api_endpoint_is_scheme_aware() {
    if !pplx_space_test_env::enter_test_process(&[("SPACE_INTERNAL_RPC_INSECURE_DEV", None)]) {
        return;
    }

    let connect = Duration::from_secs(3);
    let request = Duration::from_secs(10);

    // Bare host/port inputs advertise the secure default.
    let bare = node_api_endpoint("worker-1:9800", connect, request).unwrap();
    assert_eq!(bare.uri().scheme_str(), Some("https"));
    assert_eq!(bare.uri().host(), Some("worker-1"));
    assert_eq!(bare.uri().port_u16(), Some(9800));

    // An `http://`-qualified input is not double-prefixed.
    let http = node_api_endpoint("http://worker-1:9800", connect, request).unwrap();
    assert_eq!(http.uri().scheme_str(), Some("http"));
    assert_eq!(http.uri().host(), Some("worker-1"));
    assert_eq!(http.uri().port_u16(), Some(9800));

    // Endpoint construction handles addressing; the shared TLS tests own
    // connection policy and server-identity validation.
    let https = node_api_endpoint("https://worker-1:9800", connect, request).unwrap();
    assert_eq!(https.uri().scheme_str(), Some("https"));
}

#[cfg(feature = "kept-connections")]
#[test]
fn a_native_client_describes_its_connection_only_after_a_long_hold() {
    let watch = ConnectionWatch::default();
    let report = |held: Duration| KeptCallReport {
        handed_out: Instant::now() - held,
        kept: true,
        connection_age: Duration::from_secs(40),
        idle: Duration::from_millis(30),
        connections_at_handout: watch.connections_opened(),
        watch: watch.clone(),
    };
    assert_eq!(report(Duration::ZERO).slow_call(), None);

    watch.close();
    let slow = report(SLOW_KEPT_CALL + Duration::from_millis(1))
        .slow_call()
        .expect("a long hold is described");
    assert!(slow.kept);
    assert_eq!(slow.connection_age, Duration::from_secs(40));
    assert_eq!(slow.idle, Duration::from_millis(30));
    assert_eq!(slow.redials, 0);
    assert!(
        slow.connection_closed,
        "the connection ended while it was held"
    );
}
