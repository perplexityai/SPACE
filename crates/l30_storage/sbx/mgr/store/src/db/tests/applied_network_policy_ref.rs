//! The reference of the policy a gateway installed is recorded with the
//! applied record and goes with it when the gateway changes.

use super::*;

fn applied_reference(conn: &Connection) -> String {
    get_sandbox(conn, "sandbox-1")
        .unwrap()
        .unwrap()
        .applied_network_policy_ref
}

fn started_with_gateway(netgtw_pid: u32) -> Connection {
    let conn = test_conn();
    insert_test_sandbox(
        &conn,
        TestSandboxInsert::new("sandbox-1", "sandbox1", SandboxState::Started),
    );
    update_netgtw_pid(&conn, "sandbox-1", 10_042, netgtw_pid).unwrap();
    conn
}

fn mark(conn: &Connection, netgtw_pid: u32, reference: &str) -> bool {
    mark_network_policy_applied(
        conn,
        "sandbox-1",
        NetworkPolicyAppliedSource::Override,
        3,
        Some(netgtw_pid),
        reference,
    )
    .unwrap()
}

#[test]
fn marking_records_the_installed_reference() {
    let conn = started_with_gateway(4_242);

    assert!(mark(&conn, 4_242, "installed-a"));
    assert_eq!(applied_reference(&conn), "installed-a");
    assert!(
        mark(&conn, 4_242, "installed-b"),
        "another reference at the same generation and source is recorded"
    );
    assert_eq!(applied_reference(&conn), "installed-b");
    assert!(!mark(&conn, 4_242, "installed-b"));
    assert!(
        !mark(&conn, 4_243, "installed-c"),
        "another gateway's confirmation records nothing"
    );
    assert_eq!(applied_reference(&conn), "installed-b");
}

#[test]
fn a_new_gateway_clears_the_installed_reference() {
    let conn = started_with_gateway(4_242);
    assert!(mark(&conn, 4_242, "installed-a"));

    update_netgtw_pid(&conn, "sandbox-1", 10_042, 4_242).unwrap();
    assert_eq!(applied_reference(&conn), "installed-a");
    update_netgtw_pid(&conn, "sandbox-1", 10_042, 4_243).unwrap();
    assert_eq!(applied_reference(&conn), "");

    assert!(mark(&conn, 4_243, "installed-b"));
    replace_netgtw_pid(&conn, "sandbox-1", 10_042, Some(4_243), 4_243).unwrap();
    assert_eq!(applied_reference(&conn), "installed-b");
    replace_netgtw_pid(&conn, "sandbox-1", 10_042, Some(4_243), 4_244).unwrap();
    assert_eq!(applied_reference(&conn), "");
}
