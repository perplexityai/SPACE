//! Public (sandbox-owner) guest configuration and SSH access API:
//! - `GET /v1/sandboxes/{sandbox_id}/guest-config`
//! - `PUT /v1/sandboxes/{sandbox_id}/guest-config/privilege-elevation`
//! - `PUT /v1/sandboxes/{sandbox_id}/guest-config/ssh`
//! - `POST /v1/sandboxes/{sandbox_id}/ssh-sessions`
//! - `GET /v1/sandboxes/{sandbox_id}/ssh/relay` (authenticated WebSocket byte relay)
//!
//! `GET /guest-config` returns the sandbox's effective desired guest
//! configuration alongside its template default, sandbox override, generation,
//! node-reported apply state, and pinned SSH host key identity. Live mutations
//! use focused sub-resource endpoints.

use std::time::Duration;

use axum::{
    Extension, Json,
    extract::{
        Path, State,
        ws::{Message, WebSocket, WebSocketUpgrade, rejection::WebSocketUpgradeRejection},
    },
    response::IntoResponse,
};
use futures_util::{SinkExt, Stream, StreamExt};
use pplx_space_accounts::OrgId;
use pplx_space_guest_config::{PrivilegeElevation, SshAccess};
use pplx_space_postgres_pool::Db;
use pplx_space_public_api::{
    CreateSandboxSshSessionRequest, CreateSandboxSshSessionResponse, PublicSandboxId,
    SandboxGuestConfigResponse, SetSandboxPrivilegeElevationRequest, SetSandboxSshAccessRequest,
};
use pplx_space_public_api_http::PublicJson;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sbx_mgr_client::proto::SshRelayChunk;
use tokio_stream::wrappers::ReceiverStream;
use uuid::Uuid;

use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use crate::middleware::auth::AuthOrg;
use crate::routes::AppState;
use crate::routes::public::error::database_error;
use crate::ssh_ca::{DEFAULT_SSH_SESSION_TTL_SECS, MAX_SSH_SESSION_TTL_SECS, SshCaError};

use super::{
    error::PublicApiError,
    sandboxes::{controller_error, parse_public_sandbox_id},
};

pub async fn get_sandbox_guest_config(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    Path(sandbox_id): Path<String>,
) -> Result<Json<SandboxGuestConfigResponse>, PublicApiError> {
    let sandbox_id = parse_public_sandbox_id(&sandbox_id)?;
    ensure_sandbox_owner(&state.pool, org.id, sandbox_id).await?;
    load_sandbox_guest_config(&state.pool, SandboxId::from(sandbox_id))
        .await
        .map(Json)
}

pub async fn set_sandbox_privilege_elevation(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    Path(sandbox_id): Path<String>,
    PublicJson(request): PublicJson<SetSandboxPrivilegeElevationRequest>,
) -> Result<Json<SandboxGuestConfigResponse>, PublicApiError> {
    let patch = request.into_patch().map_err(PublicApiError::bad_request)?;
    let sandbox_id = parse_public_sandbox_id(&sandbox_id)?;
    ensure_sandbox_owner(&state.pool, org.id, sandbox_id).await?;
    let internal_id = SandboxId::from(sandbox_id);
    state
        .sandbox_controller
        .set_guest_config(&state.pool, internal_id, patch)
        .await
        .map_err(controller_error)?;
    load_sandbox_guest_config(&state.pool, internal_id)
        .await
        .map(Json)
}

pub async fn set_sandbox_ssh_access(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    Path(sandbox_id): Path<String>,
    PublicJson(request): PublicJson<SetSandboxSshAccessRequest>,
) -> Result<Json<SandboxGuestConfigResponse>, PublicApiError> {
    let patch = request.into_patch().map_err(PublicApiError::bad_request)?;
    let sandbox_id = parse_public_sandbox_id(&sandbox_id)?;
    ensure_sandbox_owner(&state.pool, org.id, sandbox_id).await?;
    let internal_id = SandboxId::from(sandbox_id);
    state
        .sandbox_controller
        .set_guest_config(&state.pool, internal_id, patch)
        .await
        .map_err(controller_error)?;
    load_sandbox_guest_config(&state.pool, internal_id)
        .await
        .map(Json)
}

pub async fn create_sandbox_ssh_session(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    Path(raw_sandbox_id): Path<String>,
    PublicJson(request): PublicJson<CreateSandboxSshSessionRequest>,
) -> Result<Json<CreateSandboxSshSessionResponse>, PublicApiError> {
    let sandbox_id = parse_public_sandbox_id(&raw_sandbox_id)?;
    ensure_sandbox_owner(&state.pool, org.id, sandbox_id).await?;
    let internal_id = SandboxId::from(sandbox_id);

    let Some(row) = pplx_space_sandbox_store::guest_config::get(&state.pool, internal_id)
        .await
        .map_err(
            |pplx_space_sandbox_store::SandboxStoreError::Database(err)| database_error(err),
        )?
    else {
        return Err(PublicApiError::not_found("sandbox not found"));
    };

    let effective = row.effective(PrivilegeElevation::Enabled, None);
    if effective.access.ssh.value.state != SshAccess::Enabled {
        return Err(PublicApiError::conflict(
            "SSH access is disabled for this sandbox; enable it via PUT /v1/sandboxes/{sandbox_id}/guest-config/ssh",
        ));
    }

    let user = request
        .user
        .as_deref()
        .map(str::trim)
        .filter(|u| !u.is_empty())
        .unwrap_or("user")
        .to_string();
    if user == "root" && !effective.access.ssh.value.allow_root {
        return Err(PublicApiError::forbidden(
            "root SSH login is disabled for this sandbox",
        ));
    }

    let ttl_secs = request
        .ttl_seconds
        .unwrap_or(DEFAULT_SSH_SESSION_TTL_SECS)
        .clamp(1, MAX_SSH_SESSION_TTL_SECS);

    // Without the pinned host key the caller could not tell the sandbox from
    // anything else that answers. The node reports it when it applies SSH.
    if row
        .guest_capabilities
        .as_ref()
        .is_some_and(|caps| caps.ssh_identity_conflict)
    {
        return Err(PublicApiError::conflict(
            "SSH host identity changed within the running sandbox",
        ));
    }
    let Some((host_key_public, host_key_fingerprint)) = row
        .guest_capabilities
        .and_then(|caps| caps.ssh_host_key_public.zip(caps.ssh_host_key_fingerprint))
    else {
        return Err(PublicApiError::conflict(
            "SSH access is enabled but the sandbox has not applied it yet; retry once GET /v1/sandboxes/{sandbox_id}/guest-config reports a host key",
        ));
    };

    let session_id = Uuid::now_v7().to_string();
    let ca = crate::ssh_ca::global_ssh_ca().map_err(|error| {
        tracing::error!(%error, "SSH User CA is unavailable");
        PublicApiError::service_unavailable("SSH access is not configured on this deployment")
            .not_retryable()
    })?;
    let signed = ca
        .sign_user_certificate(
            &request.public_key,
            &internal_id.to_string(),
            &session_id,
            &user,
            Duration::from_secs(ttl_secs),
            effective.access.ssh.expires_at,
        )
        .map_err(|err| match err {
            SshCaError::InvalidPublicKey(msg) | SshCaError::InvalidUsername(msg) => {
                PublicApiError::bad_request(msg)
            }
            SshCaError::WindowExpired => {
                PublicApiError::conflict("SSH access window for this sandbox has expired")
            }
            SshCaError::SignFailed(msg) => {
                tracing::error!(%msg, "failed to sign SSH user certificate");
                PublicApiError::internal()
            }
        })?;

    tracing::info!(
        audit = "ssh",
        event = "ssh_session_minted",
        org_id = %org.id,
        sandbox_id = %internal_id,
        session_id = %session_id,
        user = %user,
        expires_at = %signed.expires_at,
        "minted short-lived OpenSSH user certificate"
    );

    Ok(Json(CreateSandboxSshSessionResponse {
        session_id,
        certificate: signed.certificate_openssh,
        user,
        expires_at: signed.expires_at.to_string(),
        host_key_public: Some(host_key_public),
        host_key_fingerprint: Some(host_key_fingerprint),
        relay_url: format!("/v1/sandboxes/{raw_sandbox_id}/ssh/relay"),
    }))
}

pub async fn relay_sandbox_ssh(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    authorized: Option<Extension<super::owner_scope::AuthorizedSandbox>>,
    Path(raw_sandbox_id): Path<String>,
    ws: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Result<impl IntoResponse, PublicApiError> {
    let sandbox_id = parse_public_sandbox_id(&raw_sandbox_id)?;
    let sandbox =
        super::owner_scope::authorized_sandbox(authorized, &state.pool, org.id, sandbox_id).await?;
    // Taken as a `Result` so the sandbox id is answered first, and a plain GET
    // gets the API's error body rather than axum's text.
    let ws =
        ws.map_err(|_| PublicApiError::bad_request("ssh relay must be a WebSocket upgrade"))?;
    let internal_id = sandbox.id;

    let Some(row) = pplx_space_sandbox_store::guest_config::get(&state.pool, internal_id)
        .await
        .map_err(
            |pplx_space_sandbox_store::SandboxStoreError::Database(err)| database_error(err),
        )?
    else {
        return Err(PublicApiError::not_found("sandbox not found"));
    };
    let effective = row.effective(PrivilegeElevation::Enabled, None);
    if effective.access.ssh.value.state != SshAccess::Enabled {
        return Err(PublicApiError::conflict(
            "SSH access is disabled for this sandbox",
        ));
    }

    let (to_worker_tx, to_worker_rx) = tokio::sync::mpsc::channel::<SshRelayChunk>(4);
    let _ = to_worker_tx
        .send(SshRelayChunk {
            sandbox_id: internal_id.to_string(),
            data: Vec::new(),
        })
        .await;

    let relay_fut: std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        tonic::Streaming<SshRelayChunk>,
                        crate::controllers::ControllerError,
                    >,
                > + Send
                + '_,
        >,
    > = Box::pin(state.sandbox_controller.relay_ssh(
        &state.pool,
        &sandbox,
        SandboxApiMetricIdentity::native("ssh_relay"),
        ReceiverStream::new(to_worker_rx),
    ));
    let worker_stream = relay_fut.await.map_err(controller_error)?;

    let org_id = org.id;
    let ws = ws
        .max_message_size(SSH_RELAY_MAX_MESSAGE_BYTES)
        .max_frame_size(SSH_RELAY_MAX_MESSAGE_BYTES);
    Ok(ws.on_upgrade(move |socket| async move {
        bridge_ssh_websocket(socket, to_worker_tx, worker_stream, org_id, internal_id).await;
    }))
}

/// How often the relay writes to the client even when there is nothing to send.
const SSH_RELAY_PING_INTERVAL: Duration = Duration::from_secs(15);
const SSH_RELAY_WRITE_TIMEOUT: Duration = Duration::from_secs(30);
/// Up to 4 messages wait for the worker, so this bounds a relay's memory. The
/// largest SSH packet is about 35,000 bytes.
const SSH_RELAY_MAX_MESSAGE_BYTES: usize = 64 * 1024;

async fn bridge_ssh_websocket(
    socket: WebSocket,
    to_worker_tx: tokio::sync::mpsc::Sender<SshRelayChunk>,
    mut from_worker: impl Stream<Item = Result<SshRelayChunk, tonic::Status>> + Unpin,
    org_id: OrgId,
    sandbox_id: SandboxId,
) {
    tracing::info!(
        audit = "ssh",
        event = "ssh_relay_open",
        org_id = %org_id,
        sandbox_id = %sandbox_id,
        "opened authenticated SSH WebSocket relay"
    );

    let (mut ws_write, mut ws_read) = socket.split();

    let ws_to_grpc = async {
        while let Some(msg) = ws_read.next().await {
            match msg {
                Ok(Message::Binary(bytes)) => {
                    if !bytes.is_empty()
                        && to_worker_tx
                            .send(SshRelayChunk {
                                sandbox_id: String::new(),
                                data: bytes.to_vec(),
                            })
                            .await
                            .is_err()
                    {
                        break;
                    }
                }
                Ok(Message::Close(_)) | Err(_) => break,
                Ok(Message::Ping(_) | Message::Pong(_) | Message::Text(_)) => {}
            }
        }
    };

    let grpc_to_ws = async {
        // While the sandbox is not taking input, the other direction does not
        // read the socket and cannot see it close. A failed ping can.
        let mut ping = tokio::time::interval(SSH_RELAY_PING_INTERVAL);
        ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let message = tokio::select! {
                chunk = from_worker.next() => match chunk {
                    Some(Ok(chunk)) if chunk.data.is_empty() => continue,
                    Some(Ok(chunk)) => Message::Binary(chunk.data.into()),
                    None | Some(Err(_)) => break,
                },
                _ = ping.tick() => Message::Ping(Vec::new().into()),
            };
            // A client that stops reading must not hold the worker stream open.
            let sent = tokio::time::timeout(SSH_RELAY_WRITE_TIMEOUT, ws_write.send(message)).await;
            if !matches!(sent, Ok(Ok(()))) {
                break;
            }
        }
    };

    // Run in this task, not in spawned ones: dropping the connection drops
    // both directions, and with them the worker stream.
    tokio::select! {
        () = ws_to_grpc => {}
        () = grpc_to_ws => {}
    }
    // The close below waits for the client, which must not hold the worker.
    drop(to_worker_tx);
    drop(from_worker);

    // Send our close frame, or the reply to the client's, then read until the
    // client's side of the handshake ends.
    let _ = tokio::time::timeout(SSH_RELAY_WRITE_TIMEOUT, async {
        if ws_write.close().await.is_ok() {
            while let Some(Ok(_)) = ws_read.next().await {}
        }
    })
    .await;

    tracing::info!(
        audit = "ssh",
        event = "ssh_relay_close",
        org_id = %org_id,
        sandbox_id = %sandbox_id,
        "closed authenticated SSH WebSocket relay"
    );
}

async fn load_sandbox_guest_config(
    db: &Db,
    sandbox_id: SandboxId,
) -> Result<SandboxGuestConfigResponse, PublicApiError> {
    let Some(row) = pplx_space_sandbox_store::guest_config::get(db, sandbox_id)
        .await
        .map_err(
            |pplx_space_sandbox_store::SandboxStoreError::Database(err)| {
                tracing::debug!(
                    %err,
                    sandbox_id = %sandbox_id,
                    "failed to load sandbox guest configuration"
                );
                database_error(err)
            },
        )?
    else {
        return Err(PublicApiError::not_found("sandbox not found"));
    };

    // Match the platform default used by `node_desired_state::fetch_for_node`
    // (`PrivilegeElevation::Enabled` until image default flip).
    let effective = row.effective(PrivilegeElevation::Enabled, None);
    let generation = u64::try_from(row.generation).unwrap_or_default();
    let applied_generation = u64::try_from(row.applied_generation).unwrap_or_default();
    let confinement_level = row.confinement_level();
    let (ssh_host_key_public, ssh_host_key_fingerprint) = row
        .guest_capabilities
        .map(|caps| (caps.ssh_host_key_public, caps.ssh_host_key_fingerprint))
        .unwrap_or((None, None));

    Ok(SandboxGuestConfigResponse {
        confinement_level,
        effective,
        sandbox_override: row.sandbox_override,
        template_default: row.template_config,
        generation,
        applied_generation,
        apply_state: row.apply_state,
        apply_error: row.apply_error,
        service_generation: row.service_generation,
        ssh_host_key_public,
        ssh_host_key_fingerprint,
    })
}

async fn ensure_sandbox_owner(
    db: &Db,
    org_id: OrgId,
    sandbox_id: PublicSandboxId,
) -> Result<(), PublicApiError> {
    let found =
        pplx_space_sandbox_store::row_reads::org_owns(db, SandboxId::from(sandbox_id), org_id)
            .await
            .map_err(database_error)?;
    if !found {
        return Err(PublicApiError::not_found("sandbox not found"));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
