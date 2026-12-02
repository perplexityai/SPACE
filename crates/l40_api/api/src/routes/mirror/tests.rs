use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::SnapshotId;
use uuid::Uuid;

use axum::{http::StatusCode, response::IntoResponse};
use pplx_space_guest_process::MAX_GUEST_USER_NAME_BYTES;

use super::*;

fn snapshot_row(id: SnapshotId, created_at: OffsetDateTime) -> SnapshotRow {
    SnapshotRow {
        id,
        sandbox_id: SandboxId::new(),
        snapshot_type: "full".to_string(),
        state: "ready".to_string(),
        created_at,
        label: None,
        retention_tier: None,
        size_bytes: None,
        vcpu: None,
        memory_mib: None,
        template_id: None,
        content_hash: None,
        failure_reason: None,
    }
}

#[test]
fn list_snapshots_query_defaults_and_caps_limit() {
    assert_eq!(
        ListSnapshotsQuery {
            cursor: None,
            limit: None,
        }
        .limit(),
        DEFAULT_SNAPSHOT_LIST_LIMIT
    );
    assert_eq!(
        ListSnapshotsQuery {
            cursor: None,
            limit: Some(0),
        }
        .limit(),
        DEFAULT_SNAPSHOT_LIST_LIMIT
    );
    assert_eq!(
        ListSnapshotsQuery {
            cursor: None,
            limit: Some(MAX_SNAPSHOT_LIST_LIMIT + 1),
        }
        .limit(),
        MAX_SNAPSHOT_LIST_LIMIT
    );
}

#[test]
fn snapshot_page_cursor_requires_overfetch_row() {
    let first = Uuid::now_v7();
    let second = SnapshotId::new();
    let third = Uuid::now_v7();
    let timestamp = OffsetDateTime::from_unix_timestamp(1_765_800_000).expect("valid timestamp");

    let (rows, next_cursor) = snapshot_page_rows(
        vec![
            snapshot_row(SnapshotId::from_uuid(first), timestamp),
            snapshot_row(second, timestamp - time::Duration::seconds(1)),
        ],
        2,
    )
    .unwrap();
    assert_eq!(rows.len(), 2);
    assert!(next_cursor.is_none());

    let (rows, next_cursor) = snapshot_page_rows(
        vec![
            snapshot_row(SnapshotId::from_uuid(first), timestamp),
            snapshot_row(second, timestamp - time::Duration::seconds(1)),
            snapshot_row(
                SnapshotId::from_uuid(third),
                timestamp - time::Duration::seconds(2),
            ),
        ],
        2,
    )
    .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(
        next_cursor
            .as_ref()
            .and_then(|cursor| decode_cursor(CursorKind::Snapshot, cursor.as_str()).ok())
            .and_then(|payload| parse_snapshot_cursor(&payload).ok()),
        Some((timestamp - time::Duration::seconds(1), second))
    );
}

#[test]
fn snapshot_cursor_round_trips_timestamp_and_id() {
    let timestamp = OffsetDateTime::from_unix_timestamp(1_765_800_000).expect("valid timestamp");
    let snapshot_id = SnapshotId::new();
    let cursor = snapshot_cursor(timestamp, snapshot_id).expect("cursor");
    let payload = decode_cursor(CursorKind::Snapshot, cursor.as_str()).unwrap();

    assert_eq!(
        parse_snapshot_cursor(&payload).expect("parsed cursor"),
        (timestamp, snapshot_id)
    );
}

#[test]
fn public_snapshot_maps_closed_state_and_type() {
    let snapshot_id = SnapshotId::new();
    let sandbox_id = SandboxId::new();
    let created_at = OffsetDateTime::from_unix_timestamp(1_765_800_000).expect("valid timestamp");

    let snapshot = public_snapshot_from_row(SnapshotRow {
        id: snapshot_id,
        sandbox_id,
        snapshot_type: "full".to_string(),
        state: "ready".to_string(),
        created_at,
        label: Some("checkpoint".to_string()),
        retention_tier: None,
        size_bytes: Some(-1),
        vcpu: Some(2),
        memory_mib: Some(1024),
        template_id: Some("seed".to_string()),
        content_hash: Some("sha256:abc".to_string()),
        failure_reason: None,
    })
    .expect("snapshot");

    assert_eq!(snapshot.id, PublicSnapshotId::from(snapshot_id));
    assert_eq!(snapshot.sandbox_id, PublicSandboxId::from(sandbox_id));
    assert_eq!(snapshot.snapshot_type, PublicSnapshotType::Full);
    assert_eq!(snapshot.state, PublicSnapshotState::Ready);
    assert_eq!(snapshot.size_bytes, None);
    assert_eq!(snapshot.resources.vcpu, Some(2));
}

const LINUX_CWD: &str = "/workspace";
const WINDOWS_DRIVE_CWD: &str = "C:\\Users\\me";
const WINDOWS_UNC_CWD: &str = "\\\\server\\share";

fn process_request_with_cwd(cwd: &str) -> CreateProcessRequest {
    process_request(Some(cwd.to_string()), None)
}

fn process_request(cwd: Option<String>, user: Option<String>) -> CreateProcessRequest {
    CreateProcessRequest {
        command: vec!["echo".to_string()],
        cwd,
        env: Default::default(),
        pty: None,
        stdin: None,
        user,
        timeout: None,
    }
}

#[test]
fn process_request_user_is_optional_and_bounded() {
    validate_process_request(&process_request(None, None)).expect("absent user accepted");
    validate_process_request(&process_request(None, Some("root".to_string())))
        .expect("named user accepted");

    for rejected in [
        String::new(),
        "u".repeat(MAX_GUEST_USER_NAME_BYTES + 1),
        "ro\0ot".to_string(),
    ] {
        let error = validate_process_request(&process_request(None, Some(rejected)))
            .expect_err("invalid user rejected");
        assert_eq!(error.into_response().status(), StatusCode::BAD_REQUEST);
    }
}

#[test]
fn terminal_size_validation_accepts_absent_or_nonzero_size() {
    validate_terminal_size(None).expect("absent size accepted");
    validate_terminal_size(Some(&TerminalSize { rows: 24, cols: 80 }))
        .expect("nonzero size accepted");
}

#[test]
fn terminal_size_validation_rejects_zero_dimensions() {
    let rows = validate_terminal_size(Some(&TerminalSize { rows: 0, cols: 80 }))
        .expect_err("zero rows rejected");
    assert_eq!(rows.into_response().status(), StatusCode::BAD_REQUEST);

    let cols = validate_terminal_size(Some(&TerminalSize { rows: 24, cols: 0 }))
        .expect_err("zero cols rejected");
    assert_eq!(cols.into_response().status(), StatusCode::BAD_REQUEST);
}

#[test]
fn process_request_cwd_requires_a_nonempty_linux_guest_path() {
    validate_process_request(&process_request_with_cwd(LINUX_CWD))
        .expect("Linux guest path accepted");

    for cwd in ["", WINDOWS_DRIVE_CWD, WINDOWS_UNC_CWD] {
        let error = validate_process_request(&process_request_with_cwd(cwd))
            .expect_err("non-Linux guest path rejected");
        assert_eq!(error.into_response().status(), StatusCode::BAD_REQUEST);
    }
}
