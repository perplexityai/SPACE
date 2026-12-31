use super::*;

#[test]
fn operation_snapshots_are_internal() {
    assert!(is_internal_snapshot_name("d-stop-current"));
    assert!(
        is_internal_snapshot_name("d-operation-019f9ce3-2370-7a33-8706-fda0d0496d33"),
        "operation snapshots must not be exposed to list, delete, or rollback"
    );
    assert!(!is_internal_snapshot_name("d-manual-20260804T180000Z"));
    // GC staging in either shape: `.gc-pending-<id>` as the whole name, or as
    // the suffix of the snapshot's own name.
    for staging in [
        ".gc-pending-019f9ce3-2370-7a33-8706-fda0d0496d33",
        "d-manual-20260804T180000Z.gc-pending-019f9ce3-2370-7a33-8706-fda0d0496d33",
    ] {
        assert!(is_internal_snapshot_name(staging), "{staging}");
    }
    // The marker without an artifact id after it is part of an ordinary name,
    // which the orphan sweep would never reclaim.
    for ordinary in [
        "run.gc-pending-1",
        "d-x.gc-pending-note",
        ".gc-pending-",
        "d-x.gc-pending-019f9ce3-2370-7a33-8706-fda0d0496d33.old",
    ] {
        assert!(!is_internal_snapshot_name(ordinary), "{ordinary}");
    }
}

#[test]
fn disk_snapshot_rollback_delegates_generation_minting() {
    let request = disk_snapshot_rollback_start_request(
        "019f8000-0000-7000-8000-000000000001".to_string(),
        Some("/var/run/netns/sns-test".to_string()),
        Some("owner".to_string()),
    );

    assert_eq!(request.route_identity, None);
    assert_eq!(request.usage_owner_json.as_deref(), Some("owner"));
}
