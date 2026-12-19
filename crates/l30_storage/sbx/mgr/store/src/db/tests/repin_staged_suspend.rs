//! Repinning an already-`suspended` row after in-place remote checkpoint staging.

use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};

use super::state_write_fixtures::{
    assert_unchanged, insert_row, insert_suspended_with_artifact, snapshot,
};
use crate::db::{
    claim_deleted_suspended_sandbox_for_eviction, get_local_artifact, get_sandbox,
    repin_staged_suspended_local_artifact, test_conn,
};
use crate::state::SandboxState;

#[test]
fn repins_stale_suspended_artifact_and_clears_when_staged_snapshot_has_no_id() {
    let conn = test_conn();
    let (id, stale) = insert_suspended_with_artifact(&conn);
    let path = format!("/cache/{id}/snapshot");
    let fresh = LocalArtifactId::new();

    repin_staged_suspended_local_artifact(&conn, &id, Some(fresh), &path).unwrap();

    let row = get_sandbox(&conn, &id).unwrap().unwrap();
    assert_eq!(row.current_local_artifact_id, Some(fresh));
    assert_eq!(row.current_local_artifact_kind, Some(ArtifactKind::Full));
    assert_eq!(
        row.current_local_artifact_origin,
        Some(ArtifactOrigin::Suspend)
    );
    assert!(get_local_artifact(&conn, stale).unwrap().is_none());
    let fresh_row = get_local_artifact(&conn, fresh).unwrap().unwrap();
    assert_eq!(fresh_row.local_path, path);

    repin_staged_suspended_local_artifact(&conn, &id, None, &path).unwrap();

    let cleared = get_sandbox(&conn, &id).unwrap().unwrap();
    assert_eq!(cleared.current_local_artifact_id, None);
    assert_eq!(cleared.current_local_artifact_kind, None);
    assert_eq!(cleared.current_local_artifact_origin, None);
    assert!(get_local_artifact(&conn, fresh).unwrap().is_none());
}

#[test]
fn refuses_non_suspended_or_cleanup_owned_rows() {
    let conn = test_conn();
    let started = insert_row(&conn, SandboxState::Started);
    let before = snapshot(&conn);
    assert!(
        repin_staged_suspended_local_artifact(
            &conn,
            &started,
            Some(LocalArtifactId::new()),
            &format!("/cache/{started}/snapshot"),
        )
        .is_err()
    );
    assert_unchanged("started row refuses repin", &before, &conn);

    let (cleanup_owned, cleanup_pin) = insert_suspended_with_artifact(&conn);
    assert!(
        claim_deleted_suspended_sandbox_for_eviction(
            &conn,
            &cleanup_owned,
            Some(&cleanup_pin.to_string()),
            None,
        )
        .unwrap()
    );
    let before_cleanup = snapshot(&conn);
    assert!(
        repin_staged_suspended_local_artifact(
            &conn,
            &cleanup_owned,
            Some(LocalArtifactId::new()),
            &format!("/cache/{cleanup_owned}/snapshot"),
        )
        .is_err()
    );
    assert_unchanged("cleanup-owned row refuses repin", &before_cleanup, &conn);
}
