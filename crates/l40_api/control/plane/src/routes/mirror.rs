//! Helpers the admin routes share with the native `/v1` routes they mirror: the
//! `:rollback` body, the `Idempotency-Key` header, command and terminal session
//! creation, and one page of a sandbox's snapshots. The session,
//! `Idempotency-Key` and snapshot helpers return [`PublicApiError`];
//! [`parse_rollback_body`] returns [`RollbackBodyError`], which each surface
//! maps to its own 400 response.

use axum::http::HeaderMap;
use pplx_space_accounts::{OrgId, UserId};
use pplx_space_guest_process::{
    GuestUserName, IdempotencyKey, ProcessCommand, validate_linux_guest_path_input,
};
use pplx_space_postgres_pool::Db;
use pplx_space_public_api::{
    CreateCommandRequest, CreateProcessRequest, CreateTerminalSessionRequest, PageCursor,
    PublicCommand, PublicPage, PublicSandboxId, PublicSession, PublicSnapshot, PublicSnapshotId,
    PublicSnapshotState, PublicSnapshotType, RollbackSandboxRequest, SandboxLifecycleAction,
    SandboxResources, SessionKind, SessionTargetProtocol, TerminalSize,
};
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_snapshot_store::public::PublicSnapshotRow as SnapshotRow;
use serde::Deserialize;
use time::OffsetDateTime;

use super::AppState;
use super::public::cursors::{CursorKind, decode_cursor, encode_cursor};
use super::public::error::{PublicApiError, database_error};
use crate::public_operations::{HttpOperationMethod, OperationPathTemplate};
use crate::public_sessions::{
    CreatePublicSession, CreatePublicSessionIdempotency, PublicSessionStore,
    session_fingerprint_payload,
};

pub const IDEMPOTENCY_KEY_HEADER: &str = "idempotency-key";

/// Why a lifecycle action's body is not a valid `:rollback` body.
#[derive(Debug, thiserror::Error)]
pub enum RollbackBodyError {
    #[error("rollback requires snapshot_name")]
    Missing,
    #[error("invalid rollback request: {0}")]
    Invalid(#[source] serde_json::Error),
}

/// The `:rollback` body for a rollback, `None` for any other action, whose
/// body is ignored. Shared with the admin `:force-rollback`.
pub fn parse_rollback_body(
    action: SandboxLifecycleAction,
    body: &[u8],
) -> Result<Option<RollbackSandboxRequest>, RollbackBodyError> {
    if action != SandboxLifecycleAction::Rollback {
        return Ok(None);
    }
    if body.is_empty() {
        return Err(RollbackBodyError::Missing);
    }
    serde_json::from_slice::<RollbackSandboxRequest>(body)
        .map(Some)
        .map_err(RollbackBodyError::Invalid)
}

/// The native `Idempotency-Key` header, shared by every `/v1` route that
/// requires one so all of them match the published parameter.
pub fn idempotency_key(headers: &HeaderMap) -> Result<IdempotencyKey, PublicApiError> {
    let Some(value) = headers.get(IDEMPOTENCY_KEY_HEADER) else {
        return Err(PublicApiError::bad_request(
            "Idempotency-Key header is required",
        ));
    };
    IdempotencyKey::parse_header(value.as_bytes())
        .map_err(|error| PublicApiError::bad_request(error.to_string()))
}

/// Create a terminal session in a sandbox `org_id` owns, after the caller has
/// established that it does. Shared with the admin route, which resolves the
/// owning organization itself; both mint the same session-scoped attach token.
/// `path_template` scopes `idempotency_key`, so each route replays only its own
/// sessions.
pub async fn create_terminal_session_for_sandbox(
    state: &AppState,
    org_id: OrgId,
    actor_user_id: UserId,
    sandbox_id: PublicSandboxId,
    request: CreateTerminalSessionRequest,
    idempotency_key: IdempotencyKey,
    path_template: OperationPathTemplate,
) -> Result<PublicSession, PublicApiError> {
    validate_terminal_size(request.size.as_ref())?;
    let request_json = serde_json::to_value(&request).map_err(|error| {
        tracing::error!(error = %error, "failed to serialize terminal session request");
        PublicApiError::internal()
    })?;
    let fingerprint_payload = session_fingerprint_payload(
        sandbox_id,
        SessionKind::Terminal,
        None,
        None,
        None,
        &request_json,
    );
    create_session(
        state,
        RouteSessionCreate {
            org_id,
            actor_user_id,
            sandbox_id,
            kind: SessionKind::Terminal,
            target_port: None,
            target_protocol: None,
            target_path: None,
            request_json,
            fingerprint_payload,
            idempotency_key,
            path_template,
        },
        || Ok(()),
    )
    .await
}

/// A request's `Idempotency-Key` and the route scope it is unique within.
pub struct RouteIdempotency {
    pub key: IdempotencyKey,
    pub path_template: OperationPathTemplate,
}

/// Create a command (one-shot process) data-plane session for `sandbox_id`,
/// scoped to `org_id` and attributed to `actor_user_id`.
///
/// The org scope is a parameter rather than the caller's authenticated org so
/// the operator (admin) surface can run a command against a sandbox owned by
/// any org by deriving `org_id` from the sandbox row — the same way the admin
/// lifecycle dispatch derives its operation org from the sandbox. The public
/// surface passes its own authenticated org after an ownership check, so this
/// helper never weakens the public org boundary. The returned attach token is
/// session-scoped (independent of `org_id`), so the data-plane stream that the
/// caller connects to authenticates on the token alone. The `idempotency`
/// path template scopes its key, so the public and admin routes replay only
/// their own sessions.
pub async fn create_command_session(
    store: &PublicSessionStore,
    org_id: OrgId,
    actor_user_id: UserId,
    sandbox_id: PublicSandboxId,
    request: CreateCommandRequest,
    idempotency: RouteIdempotency,
    admit: impl FnOnce() -> Result<(), PublicApiError> + Send,
) -> Result<PublicCommand, PublicApiError> {
    command_with_approval(
        store,
        (org_id, actor_user_id),
        sandbox_id,
        request,
        idempotency,
        None,
        admit,
    )
    .await
}

pub(crate) async fn command_with_approval(
    store: &PublicSessionStore,
    (org_id, actor_user_id): (OrgId, UserId),
    sandbox_id: PublicSandboxId,
    request: CreateCommandRequest,
    idempotency: RouteIdempotency,
    approval: Option<&crate::public_sessions::grants::Reservation>,
    admit: impl FnOnce() -> Result<(), PublicApiError> + Send,
) -> Result<PublicCommand, PublicApiError> {
    let request = CreateProcessRequest::from(request);
    validate_process_request(&request)?;
    let request_json = serde_json::to_value(&request).map_err(|error| {
        tracing::error!(error = %error, "failed to serialize command request");
        PublicApiError::internal()
    })?;
    let fingerprint_payload = session_fingerprint_payload(
        sandbox_id,
        SessionKind::Process,
        None,
        None,
        None,
        &request_json,
    );
    let session = store
        .create_with_reservation(
            CreatePublicSession {
                org_id,
                actor_user_id: Some(actor_user_id),
                sandbox_id,
                kind: SessionKind::Process,
                target_port: None,
                target_protocol: None,
                target_path: None,
                adapter_state: request_json,
                fingerprint_payload: &fingerprint_payload,
                idempotency: CreatePublicSessionIdempotency {
                    method: HttpOperationMethod::Post,
                    path_template: idempotency.path_template,
                    key: &idempotency.key,
                },
            },
            approval,
            admit,
        )
        .await
        .map_err(PublicApiError::from)??;

    Ok(PublicCommand::from(session))
}

pub async fn create_session(
    state: &AppState,
    input: RouteSessionCreate<'_>,
    admit: impl FnOnce() -> Result<(), PublicApiError> + Send,
) -> Result<PublicSession, PublicApiError> {
    let store = state.public_session_store();
    store
        .create_session(
            CreatePublicSession {
                org_id: input.org_id,
                actor_user_id: Some(input.actor_user_id),
                sandbox_id: input.sandbox_id,
                kind: input.kind,
                target_port: input.target_port,
                target_protocol: input.target_protocol,
                target_path: input.target_path,
                adapter_state: input.request_json,
                fingerprint_payload: &input.fingerprint_payload,
                idempotency: CreatePublicSessionIdempotency {
                    method: HttpOperationMethod::Post,
                    path_template: input.path_template,
                    key: &input.idempotency_key,
                },
            },
            admit,
        )
        .await
        .map_err(PublicApiError::from)?
}

pub struct RouteSessionCreate<'a> {
    pub org_id: OrgId,
    pub actor_user_id: UserId,
    pub sandbox_id: PublicSandboxId,
    pub kind: SessionKind,
    pub target_port: Option<u16>,
    pub target_protocol: Option<SessionTargetProtocol>,
    pub target_path: Option<&'a str>,
    pub request_json: serde_json::Value,
    pub fingerprint_payload: serde_json::Value,
    pub idempotency_key: IdempotencyKey,
    pub path_template: OperationPathTemplate,
}

pub fn validate_terminal_size(size: Option<&TerminalSize>) -> Result<(), PublicApiError> {
    let Some(size) = size else {
        return Ok(());
    };
    if size.rows == 0 || size.cols == 0 {
        return Err(PublicApiError::bad_request(
            "terminal size rows and cols must be non-zero",
        ));
    }
    Ok(())
}

pub fn validate_process_request(request: &CreateProcessRequest) -> Result<(), PublicApiError> {
    ProcessCommand::new(request.command.clone())
        .map_err(|error| PublicApiError::bad_request(error.to_string()))?;
    if let Some(cwd) = request.cwd.as_deref() {
        if cwd.is_empty() {
            return Err(PublicApiError::bad_request("guest path must be non-empty"));
        }
        validate_linux_guest_path_input(cwd)
            .map_err(|error| PublicApiError::bad_request(error.to_string()))?;
    }
    if let Some(user) = request.user.clone() {
        GuestUserName::parse(user)
            .map_err(|error| PublicApiError::bad_request(error.to_string()))?;
    }
    validate_terminal_size(request.pty.as_ref())
}

const DEFAULT_SNAPSHOT_LIST_LIMIT: u16 = 100;

const MAX_SNAPSHOT_LIST_LIMIT: u16 = 1000;

#[derive(Debug, Deserialize)]
pub struct ListSnapshotsQuery {
    cursor: Option<String>,
    limit: Option<u16>,
}

impl ListSnapshotsQuery {
    fn cursor_parts(&self) -> Result<Option<(OffsetDateTime, SnapshotId)>, PublicApiError> {
        let Some(cursor) = self.cursor.as_deref() else {
            return Ok(None);
        };
        let cursor = decode_cursor(CursorKind::Snapshot, cursor)?;
        parse_snapshot_cursor(&cursor).map(Some)
    }

    const fn limit(&self) -> u16 {
        match self.limit {
            Some(0) | None => DEFAULT_SNAPSHOT_LIST_LIMIT,
            Some(limit) if limit > MAX_SNAPSHOT_LIST_LIMIT => MAX_SNAPSHOT_LIST_LIMIT,
            Some(limit) => limit,
        }
    }
}

/// One page of the snapshots of a sandbox `org_id` owns. Shared with the
/// admin route, which resolves the owning organization itself.
pub async fn snapshot_page(
    db: &Db,
    org_id: OrgId,
    sandbox_id: PublicSandboxId,
    query: &ListSnapshotsQuery,
) -> Result<PublicPage<PublicSnapshot>, PublicApiError> {
    let limit = query.limit();
    let cursor = query.cursor_parts()?;
    let rows = fetch_snapshot_rows(db, org_id, sandbox_id, cursor, limit)
        .await
        .map_err(database_error)?;
    let (rows, next_cursor) = snapshot_page_rows(rows, limit)?;
    let data = rows
        .into_iter()
        .map(public_snapshot_from_row)
        .collect::<Result<Vec<_>, _>>()?;

    Ok(PublicPage { data, next_cursor })
}

async fn fetch_snapshot_rows(
    db: &Db,
    org_id: OrgId,
    sandbox_id: PublicSandboxId,
    cursor: Option<(OffsetDateTime, SnapshotId)>,
    limit: u16,
) -> Result<Vec<SnapshotRow>, pplx_space_postgres_pool::DbError> {
    pplx_space_snapshot_store::public::page(
        db,
        org_id,
        sandbox_id.into(),
        cursor,
        i64::from(limit) + 1,
    )
    .await
}

pub fn public_snapshot_from_row(row: SnapshotRow) -> Result<PublicSnapshot, PublicApiError> {
    let snapshot_type = row
        .snapshot_type
        .parse::<PublicSnapshotType>()
        .map_err(|_| PublicApiError::internal())?;
    let state = row
        .state
        .parse::<PublicSnapshotState>()
        .map_err(|_| PublicApiError::internal())?;
    Ok(PublicSnapshot {
        id: PublicSnapshotId::from(row.id),
        sandbox_id: PublicSandboxId::from(row.sandbox_id),
        snapshot_type,
        state,
        label: row.label,
        retention_tier: row.retention_tier,
        size_bytes: non_negative_u64(row.size_bytes),
        resources: SandboxResources {
            vcpu: positive_u32(row.vcpu),
            memory_mib: positive_u32(row.memory_mib),
            disk_mib: None,
        },
        template: row.template_id,
        template_digest: row.content_hash,
        failure_reason: row.failure_reason,
        created_at: row.created_at,
    })
}

fn snapshot_page_rows(
    mut rows: Vec<SnapshotRow>,
    limit: u16,
) -> Result<(Vec<SnapshotRow>, Option<PageCursor>), PublicApiError> {
    let has_more = rows.len() > usize::from(limit);
    if has_more {
        rows.truncate(usize::from(limit));
    }
    let next_cursor = if has_more {
        rows.last()
            .map(|snapshot| snapshot_cursor(snapshot.created_at, snapshot.id))
            .transpose()?
    } else {
        None
    };

    Ok((rows, next_cursor))
}

fn snapshot_cursor(
    created_at: OffsetDateTime,
    snapshot_id: SnapshotId,
) -> Result<PageCursor, PublicApiError> {
    encode_cursor(
        CursorKind::Snapshot,
        format!("{}:{snapshot_id}", created_at.unix_timestamp_nanos()),
    )
}

fn parse_snapshot_cursor(value: &str) -> Result<(OffsetDateTime, SnapshotId), PublicApiError> {
    let Some((created_at, snapshot_id)) = value.split_once(':') else {
        return Err(PublicApiError::bad_request("invalid cursor"));
    };
    let created_at = created_at
        .parse::<i128>()
        .map_err(|_| PublicApiError::bad_request("invalid cursor"))
        .and_then(|created_at| {
            OffsetDateTime::from_unix_timestamp_nanos(created_at)
                .map_err(|_| PublicApiError::bad_request("invalid cursor"))
        })?;
    let snapshot_id = snapshot_id
        .parse::<SnapshotId>()
        .map_err(|_| PublicApiError::bad_request("invalid cursor"))?;
    Ok((created_at, snapshot_id))
}

fn non_negative_u64(value: Option<i64>) -> Option<u64> {
    value.and_then(|value| u64::try_from(value).ok())
}

fn positive_u32(value: Option<i32>) -> Option<u32> {
    value
        .and_then(|value| u32::try_from(value).ok())
        .filter(|value| *value > 0)
}

#[cfg(test)]
mod command_session_tests;
#[cfg(test)]
mod tests;
