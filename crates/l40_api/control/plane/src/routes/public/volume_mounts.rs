//! The native call that mounts a volume in a running sandbox.
//!
//! The call starts an `attach_volume` operation and answers with its id. The
//! mount is done when that operation succeeds.

use axum::{
    Extension, Json,
    extract::{FromRequestParts, Path, State},
    http::{HeaderMap, StatusCode, request::Parts},
    response::IntoResponse,
};
use pplx_space_public_api::{
    PublicSandboxId, PublicVolumeId, SandboxOperationResponse,
    mounts::{
        MountAccess, MountAdmissionError, MountAdmissionPolicy, MountSource, MountSourceType,
        RequestedMount, admit_volume_mounts,
    },
    routes as native,
};
use pplx_space_public_api_http::PublicJson;
use serde::Serialize;

use super::{
    error::PublicApiError,
    owner_scope::{self, AuthorizedSandbox},
    volumes::{self, VolumeAccess},
};
use crate::{
    middleware::auth::{AuthFederatedOwner, AuthOrg, AuthUser},
    public_operations::{HttpOperationMethod, OperationPathTemplate},
    public_volume_mount_operations::admission::{
        MOUNT_LIMIT_REACHED_MESSAGE, MountAdmission, MountAdmissionRequest, MountRefusal,
        VolumeMountAdmission,
    },
    routes::{AppState, mirror},
};

/// The source types this call builds. A request for another one is refused.
const SERVED_SOURCE_TYPES: &[MountSourceType] = &[MountSourceType::Volume];

/// How admission names the fields of the one mount of this call.
const ENTRY_PREFIX: &str = "mounts[0].";

/// The admission of a deployment that serves this call. The router does not
/// mount the call in a deployment that lacks it, or the volume store that the
/// call reads the volume from. A request that reaches the handler in such a
/// deployment all the same gets the answer of an unknown route before its
/// body is read.
pub(super) struct SwitchedOn(VolumeMountAdmission);

impl FromRequestParts<AppState> for SwitchedOn {
    type Rejection = PublicApiError;

    async fn from_request_parts(
        _parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        match (&state.volume_store, &state.volume_mounts) {
            (Some(_), Some(admission)) => Ok(Self(admission.clone())),
            _ => Err(PublicApiError::not_found("route not found")),
        }
    }
}

/// The answer to a body that admission refused. It names the field as the
/// body of this call has it, which is one mount and not a list.
fn refused_body(error: &MountAdmissionError) -> PublicApiError {
    let Some(field) = error.field() else {
        // Only a protected path that is not a valid path has no field, and
        // that is a fault of the deployment.
        tracing::error!(%error, "the protected paths of the mount route are not valid");
        return PublicApiError::internal();
    };
    let message = error.to_string();
    let mut answer = PublicApiError::bad_request(message.replacen(ENTRY_PREFIX, "", 1));
    if let Some(reason) = error.reason() {
        answer = answer.with_reason(reason.as_str());
    }
    answer.with_field(field.replacen(ENTRY_PREFIX, "", 1))
}

/// What makes two requests under one idempotency key the same request.
#[derive(Serialize)]
struct MountFingerprint<'a> {
    sandbox_id: PublicSandboxId,
    volume_id: PublicVolumeId,
    path: &'a str,
    subpath: Option<&'a str>,
    access: VolumeAccess,
}

/// The one mount of the request, as admission returned it.
struct AdmittedVolumeMount {
    volume_id: PublicVolumeId,
    path: String,
    subpath: Option<String>,
    access: VolumeAccess,
}

fn admitted_volume_mount(
    body: RequestedMount,
    protected_paths: &[String],
) -> Result<AdmittedVolumeMount, PublicApiError> {
    let protected_paths: Vec<&str> = protected_paths.iter().map(String::as_str).collect();
    let policy = MountAdmissionPolicy {
        protected_paths: &protected_paths,
        served_source_types: SERVED_SOURCE_TYPES,
    };
    let admitted = admit_volume_mounts(&[body], &policy).map_err(|error| refused_body(&error))?;
    admitted
        .iter()
        .next()
        .and_then(|mount| match (mount.source(), mount.access()) {
            (MountSource::Volume { volume_id }, MountAccess::Write) => Some(AdmittedVolumeMount {
                volume_id: *volume_id,
                path: mount.path().expose().to_owned(),
                subpath: mount.subpath().map(|subpath| subpath.expose().to_owned()),
                access: VolumeAccess::Write,
            }),
            // Admission returns one entry for one, and only the source types
            // and the access of its policy.
            _ => None,
        })
        .ok_or_else(PublicApiError::internal)
}

#[expect(
    clippy::too_many_arguments,
    reason = "the mount call's request-scoped inputs; bundling them only moves the list"
)]
pub(super) async fn mount_volume(
    SwitchedOn(admission): SwitchedOn,
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    Extension(AuthUser(user)): Extension<AuthUser>,
    authorized: Option<Extension<AuthorizedSandbox>>,
    federated_owner: Option<Extension<AuthFederatedOwner>>,
    headers: HeaderMap,
    Path(sandbox_id): Path<String>,
    PublicJson(body): PublicJson<RequestedMount>,
) -> Result<impl IntoResponse, PublicApiError> {
    let sandbox_id = super::sandboxes::parse_public_sandbox_id(&sandbox_id)?;
    owner_scope::authorized_sandbox(authorized, &state.pool, org.id, sandbox_id).await?;
    let idempotency_key = mirror::idempotency_key(&headers)?;

    let mount = admitted_volume_mount(body, &admission.protected_paths)?;
    let owner = federated_owner
        .as_ref()
        .map(|Extension(AuthFederatedOwner(owner))| (owner, user.id));
    volumes::authorize_volume(&state, org.id, owner, &mount.volume_id.to_string()).await?;

    let request_fingerprint = super::sandboxes::request_fingerprint(&MountFingerprint {
        sandbox_id,
        volume_id: mount.volume_id,
        path: &mount.path,
        subpath: mount.subpath.as_deref(),
        access: mount.access.clone(),
    })?;
    let request = MountAdmissionRequest {
        org_id: org.id,
        actor_user_id: user.id,
        sandbox_id,
        volume_id: mount.volume_id,
        path: mount.path,
        subpath: mount.subpath,
        access: mount.access,
        method: HttpOperationMethod::Post,
        path_template: OperationPathTemplate::new(native::MOUNT_VOLUME.path()),
        idempotency_key,
        request_fingerprint,
    };

    // Every answer of the call after its checks of the body and of the
    // caller is a row of this match.
    let answer = admission
        .store
        .admit(request)
        .await
        .map_err(|_| PublicApiError::service_unavailable("Storage temporarily unavailable."))?;
    match answer {
        MountAdmission::Accepted { operation_id } | MountAdmission::Replayed { operation_id } => {
            Ok((
                StatusCode::ACCEPTED,
                Json(SandboxOperationResponse {
                    operation_id,
                    sandbox_id,
                    operation: None,
                }),
            ))
        }
        MountAdmission::IdempotencyConflict => Err(PublicApiError::idempotency_conflict(
            "Idempotency-Key was already used with a different request payload",
        )),
        MountAdmission::SandboxNotFound => Err(PublicApiError::not_found("sandbox not found")),
        MountAdmission::VolumeNotFound => Err(PublicApiError::not_found("Resource not found.")),
        MountAdmission::Refused(refusal) => Err(match refusal {
            MountRefusal::LiveAttachUnsupported => {
                PublicApiError::failed_precondition("Runtime does not support live mounts.")
                    .with_reason(refusal.reason())
            }
            MountRefusal::SandboxNotRunning(lifecycle) => PublicApiError::sandbox_not_running(
                sandbox_id,
                &crate::public_sandbox_projection::public_lifecycle_state(lifecycle),
            ),
            MountRefusal::VolumeInUse => PublicApiError::conflict_with_reason(
                "Volume is already reserved or attached.",
                refusal.reason(),
            ),
            MountRefusal::PathOverlap => {
                PublicApiError::bad_request("path overlaps another mount of the sandbox")
                    .with_reason(refusal.reason())
                    .with_field("path".to_owned())
            }
            MountRefusal::MountLimitReached => {
                PublicApiError::conflict_with_reason(MOUNT_LIMIT_REACHED_MESSAGE, refusal.reason())
            }
        }),
    }
}

#[cfg(test)]
mod tests;
