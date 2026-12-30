//! The oldest-first donor scan that pool adoption walks.

use super::*;

#[test]
fn pool_donors_lists_paused_members_of_the_build_oldest_first_up_to_the_limit() {
    let conn = test_conn();
    for (id, label, state, hash, created_at) in [
        (
            "donor-b",
            "donorb",
            SandboxState::Paused,
            "sha256:build",
            "2026-01-02T00:00:00Z",
        ),
        (
            "donor-a",
            "donora",
            SandboxState::Paused,
            "sha256:build",
            "2026-01-01T00:00:00Z",
        ),
        (
            "donor-c",
            "donorc",
            SandboxState::Paused,
            "sha256:build",
            "2026-01-03T00:00:00Z",
        ),
        (
            "started",
            "started",
            SandboxState::Started,
            "sha256:build",
            "2026-01-01T00:00:00Z",
        ),
        (
            "other-build",
            "otherbld",
            SandboxState::Paused,
            "sha256:other",
            "2026-01-01T00:00:00Z",
        ),
    ] {
        insert_test_sandbox(
            &conn,
            TestSandboxInsert {
                pool_template: Some("pool-seed".to_string()),
                ..TestSandboxInsert::new(id, label, state)
            },
        );
        conn.execute(
            "UPDATE sandboxes SET template_hash = ?1, created_at = ?2 WHERE id = ?3",
            rusqlite::params![hash, created_at, id],
        )
        .unwrap();
    }
    let ids = |limit| -> Vec<String> {
        crate::db::scan::pool_donors(&conn, "pool-seed", Some("sha256:build"), None, false, limit)
            .unwrap()
            .into_iter()
            .map(|row| row.id)
            .collect()
    };
    assert_eq!(ids(8), ["donor-a", "donor-b", "donor-c"]);
    assert_eq!(ids(2), ["donor-a", "donor-b"]);
    // The single-donor scan agrees on the head of that order.
    assert_eq!(
        crate::db::scan::pool_donor(&conn, "pool-seed", Some("sha256:build"), None)
            .unwrap()
            .map(|row| row.id),
        Some("donor-a".to_owned())
    );
}

/// Paused members of "pool-seed" at build "hash", in insert order, each
/// stored under `authority` and created on the day given.
fn insert_pool_members(conn: &Connection, members: &[(&str, &str, PolicyAuthority, &str)]) {
    for &(id, label, authority, created_at) in members {
        insert_test_sandbox(
            conn,
            TestSandboxInsert {
                pool_template: Some("pool-seed".to_string()),
                ..TestSandboxInsert::new(id, label, SandboxState::Paused)
            },
        );
        conn.execute(
            "UPDATE sandboxes
             SET network_policy_authority = ?1, created_at = ?2
             WHERE id = ?3",
            rusqlite::params![authority.as_str(), created_at, id],
        )
        .unwrap();
    }
}

#[test]
fn a_cluster_policy_only_scan_leaves_local_members_out_before_the_limit() {
    let conn = test_conn();
    insert_pool_members(
        &conn,
        &[
            (
                "local-a",
                "locala",
                PolicyAuthority::Local,
                "2026-01-01T00:00:00Z",
            ),
            (
                "local-b",
                "localb",
                PolicyAuthority::Local,
                "2026-01-02T00:00:00Z",
            ),
            (
                "cluster",
                "cluster",
                PolicyAuthority::Cluster,
                "2026-01-03T00:00:00Z",
            ),
        ],
    );
    let ids = |cluster_policy_only| -> Vec<String> {
        crate::db::scan::pool_donors(&conn, "pool-seed", None, None, cluster_policy_only, 2)
            .unwrap()
            .into_iter()
            .map(|row| row.id)
            .collect()
    };
    assert_eq!(ids(false), ["local-a", "local-b"]);
    assert_eq!(ids(true), ["cluster"]);
}

#[test]
fn a_cluster_policy_only_claim_leaves_a_local_member_pooled() {
    let conn = test_conn();
    insert_pool_members(
        &conn,
        &[(
            "local",
            "local",
            PolicyAuthority::Local,
            "2026-01-01T00:00:00Z",
        )],
    );
    let claim = |cluster_policy_only| {
        claim_pool_sandbox(
            &conn,
            "local",
            "pool-seed",
            None,
            None,
            cluster_policy_only,
            &adopter_owner(),
            &BTreeMap::new(),
        )
        .unwrap()
    };

    assert!(claim(true).is_none());
    let row = get_sandbox(&conn, "local").unwrap().unwrap();
    assert_eq!(row.pool_template.as_deref(), Some("pool-seed"));
    assert_ne!(row.user, adopter_owner());

    assert_eq!(claim(false).unwrap().id, "local");
    let row = get_sandbox(&conn, "local").unwrap().unwrap();
    assert_eq!(row.pool_template, None);
    assert_eq!(row.user, adopter_owner());
}
