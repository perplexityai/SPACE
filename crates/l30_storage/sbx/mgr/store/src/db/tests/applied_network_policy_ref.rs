//! The reference of the policy a gateway installed is recorded with the
//! applied record and goes with it when the gateway changes. Each sandbox here
//! has an override, so its gateway confirms the override.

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
    set_network_policy_fields(
        &conn,
        "sandbox-1",
        Some(&NetworkPolicyV1::deny_all()),
        3,
        PolicyAuthority::Cluster,
    )
    .unwrap();
    update_netgtw_pid(&conn, "sandbox-1", 10_042, netgtw_pid).unwrap();
    conn
}

fn mark(conn: &Connection, netgtw_pid: u32, reference: &str) -> bool {
    mark_generation(conn, 3, netgtw_pid, reference)
}

fn mark_generation(conn: &Connection, generation: u64, netgtw_pid: u32, reference: &str) -> bool {
    mark_owned(
        conn,
        generation,
        PolicyAuthority::Cluster,
        netgtw_pid,
        reference,
    )
}

fn mark_owned(
    conn: &Connection,
    generation: u64,
    authority: PolicyAuthority,
    netgtw_pid: u32,
    reference: &str,
) -> bool {
    mark_network_policy_applied(
        conn,
        "sandbox-1",
        NetworkPolicyAppliedSource::Override,
        generation,
        authority,
        Some(netgtw_pid),
        reference,
    )
    .unwrap()
}

fn override_at(conn: &Connection, generation: u64) {
    set_network_policy_fields(
        conn,
        "sandbox-1",
        Some(&NetworkPolicyV1::deny_all()),
        generation,
        PolicyAuthority::Cluster,
    )
    .unwrap();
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

#[test]
fn a_late_confirmation_of_an_older_generation_records_nothing() {
    let conn = started_with_gateway(4_242);
    override_at(&conn, 6);
    assert!(mark_generation(&conn, 6, 4_242, "installed-6"));

    assert!(!mark_generation(&conn, 5, 4_242, "installed-5"));
    let sandbox = get_sandbox(&conn, "sandbox-1").unwrap().unwrap();
    assert_eq!(sandbox.applied_network_policy_generation, 6);
    assert_eq!(sandbox.applied_network_policy_ref, "installed-6");
}

#[test]
fn a_reference_counts_only_for_the_gateway_that_recorded_it() {
    let conn = started_with_gateway(4_242);
    assert!(mark(&conn, 4_242, "installed-a"));

    // A release that doesn't know the reference replaces the gateway and
    // leaves the reference as it was.
    conn.execute(
        "UPDATE sandboxes SET netgtw_pid = 4243 WHERE id = 'sandbox-1'",
        [],
    )
    .unwrap();
    assert_eq!(applied_reference(&conn), "");

    assert!(
        mark(&conn, 4_243, "installed-a"),
        "the new gateway's confirmation of the same reference is recorded"
    );
    assert_eq!(applied_reference(&conn), "installed-a");
}

#[test]
fn a_confirmation_from_a_source_the_sandbox_no_longer_has_records_nothing() {
    let conn = started_with_gateway(4_242);
    override_at(&conn, 6);
    assert!(mark_generation(&conn, 6, 4_242, "override-6"));

    assert!(
        !mark_network_policy_applied(
            &conn,
            "sandbox-1",
            NetworkPolicyAppliedSource::Template,
            5,
            PolicyAuthority::Cluster,
            Some(4_242),
            "template-5",
        )
        .unwrap(),
        "a late confirmation of the default the sandbox no longer inherits records nothing"
    );
    let sandbox = get_sandbox(&conn, "sandbox-1").unwrap().unwrap();
    assert_eq!(
        sandbox.applied_network_policy_source,
        NetworkPolicyAppliedSource::Override
    );
    assert_eq!(sandbox.applied_network_policy_ref, "override-6");
}

#[test]
fn a_local_override_after_a_cluster_override_records_its_confirmation() {
    let conn = started_with_gateway(4_242);
    assert!(mark(&conn, 4_242, "cluster-3"));
    set_network_policy_fields(
        &conn,
        "sandbox-1",
        Some(&NetworkPolicyV1::allow_all()),
        0,
        PolicyAuthority::Local,
    )
    .unwrap();

    assert!(
        mark_owned(&conn, 0, PolicyAuthority::Local, 4_242, "local-a"),
        "the local override's confirmation is recorded below the cluster generation"
    );
    let sandbox = get_sandbox(&conn, "sandbox-1").unwrap().unwrap();
    assert_eq!(sandbox.applied_network_policy_generation, 0);
    assert_eq!(sandbox.applied_network_policy_ref, "local-a");
    assert!(
        !mark(&conn, 4_242, "cluster-3"),
        "a late confirmation of the replaced cluster override records nothing"
    );
    assert_eq!(applied_reference(&conn), "local-a");
}

#[test]
fn a_reference_counts_only_for_the_applied_record_it_was_recorded_with() {
    let conn = started_with_gateway(4_242);
    assert!(mark(&conn, 4_242, "installed-3"));
    set_network_policy_fields(
        &conn,
        "sandbox-1",
        Some(&NetworkPolicyV1::allow_all()),
        4,
        PolicyAuthority::Cluster,
    )
    .unwrap();

    // A release that doesn't know the reference records generation 4 on the
    // same gateway, as its writer does, and leaves the reference as it was.
    conn.execute(
        "UPDATE sandboxes SET applied_network_policy_generation = 4 WHERE id = 'sandbox-1'",
        [],
    )
    .unwrap();
    assert_eq!(applied_reference(&conn), "");

    assert!(mark_generation(&conn, 4, 4_242, "installed-4"));
    assert_eq!(applied_reference(&conn), "installed-4");

    // It can also change the source without the reference.
    conn.execute(
        "UPDATE sandboxes SET applied_network_policy_source = 'template' WHERE id = 'sandbox-1'",
        [],
    )
    .unwrap();
    assert_eq!(applied_reference(&conn), "");
}

#[test]
fn a_local_template_default_after_a_cluster_one_records_its_confirmation() {
    let conn = started_with_gateway(4_242);
    set_network_policy_fields(&conn, "sandbox-1", None, 0, PolicyAuthority::Cluster).unwrap();
    let template = |generation, authority, reference| {
        mark_network_policy_applied(
            &conn,
            "sandbox-1",
            NetworkPolicyAppliedSource::Template,
            generation,
            authority,
            Some(4_242),
            reference,
        )
        .unwrap()
    };

    assert!(template(7, PolicyAuthority::Cluster, "cluster-7"));
    assert!(
        template(2, PolicyAuthority::Local, "local-2"),
        "a locally owned default numbered below the cluster one is recorded"
    );
    assert!(
        !template(1, PolicyAuthority::Local, "local-1"),
        "an older generation from the same owner records nothing"
    );
    assert_eq!(applied_reference(&conn), "local-2");
}

/// An orphaned sandbox without an override has a generation-0, locally owned
/// deny-all that isn't inherited, so its gateway confirms it as an override.
#[test]
fn an_orphans_deny_all_without_an_override_records_its_confirmation() {
    let conn = started_with_gateway(4_242);
    set_network_policy_fields(&conn, "sandbox-1", None, 0, PolicyAuthority::Local).unwrap();

    assert!(mark_owned(
        &conn,
        0,
        PolicyAuthority::Local,
        4_242,
        "deny-all"
    ));

    let sandbox = get_sandbox(&conn, "sandbox-1").unwrap().unwrap();
    assert_eq!(
        sandbox.applied_network_policy_source,
        NetworkPolicyAppliedSource::Override
    );
    assert_eq!(sandbox.applied_network_policy_ref, "deny-all");
    assert!(
        !mark_owned(&conn, 3, PolicyAuthority::Cluster, 4_242, "override-3"),
        "an override confirmation for a sandbox with no override records nothing"
    );
}
