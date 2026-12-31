use axum::{
    Extension, Json,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use pplx_space_accounts::{OrgId, UserId};
use pplx_space_public_api::limits::MAX_VOLUME_MIB;
use pplx_space_public_api::{
    IdempotencyKey, OperationId, PublicSandboxId, PublicVolumeId, RequestFingerprint,
    routes as native,
};
use pplx_space_public_api_http::PublicJson;
use pplx_space_tenant_http::Tenant;
use serde::{Deserialize, Serialize, de};
use std::{future::Future, pin::Pin};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

use super::error::PublicApiError;

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the Postgres store is not wired into the service yet"
    )
)]
mod postgres;
use crate::{
    federated_identity::FederatedOwner,
    middleware::auth::{AuthFederatedOwner, AuthOrg, AuthUser},
    public_operations::HttpOperationMethod,
    routes::{AppState, mirror},
};
#[cfg(test)]
use postgres::PostgresVolumeStore;

#[derive(Debug, Clone, Serialize)]
pub(crate) struct CreateVolumeRequest {
    pub limit_mib: u64,
}

// A derived struct also accepts positional arrays. Read only a map, without
// collecting into a JSON value that would discard duplicate keys.
impl<'de> Deserialize<'de> for CreateVolumeRequest {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Object;

        impl<'de> de::Visitor<'de> for Object {
            type Value = CreateVolumeRequest;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a volume creation object")
            }

            fn visit_map<M: de::MapAccess<'de>>(self, map: M) -> Result<Self::Value, M::Error> {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Fields {
                    limit_mib: u64,
                    #[serde(default)]
                    lifetime: SandboxLifetime,
                }

                // The lifetime is read and dropped: it is the one every volume
                // has, so a request that names it is the same request as one
                // that leaves it out, with the same fingerprint.
                let Fields {
                    limit_mib,
                    lifetime: SandboxLifetime,
                } = Fields::deserialize(de::value::MapAccessDeserializer::new(map))?;
                Ok(CreateVolumeRequest { limit_mib })
            }
        }

        deserializer.deserialize_map(Object)
    }
}

/// The one lifetime a create may name, and the one it gets when it names none.
#[derive(Default)]
struct SandboxLifetime;

impl<'de> Deserialize<'de> for SandboxLifetime {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Name;

        impl de::Visitor<'_> for Name {
            type Value = SandboxLifetime;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("the string `sandbox`")
            }

            fn visit_str<E: de::Error>(self, name: &str) -> Result<Self::Value, E> {
                match name {
                    "sandbox" => Ok(SandboxLifetime),
                    _ => Err(E::unknown_variant(name, &["sandbox"])),
                }
            }
        }

        // Not an `Option`, which would read `null` as the field left out.
        deserializer.deserialize_str(Name)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VolumeOwner {
    Local,
    FederatedIdentity(FederatedOwner),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeRecord {
    pub id: PublicVolumeId,
    pub org_id: OrgId,
    pub owner: VolumeOwner,
    // Neither tenant nor creator attribution grants access.
    pub tenant_id: Option<Uuid>,
    pub created_by: Option<String>,
    pub limit_mib: u64,
    pub created_at: OffsetDateTime,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VolumeAccess {
    Write,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct VolumeAttachment {
    pub sandbox_id: PublicSandboxId,
    pub path: String,
    pub subpath: Option<String>,
    pub access: VolumeAccess,
    pub operation_id: OperationId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VolumeFailureReason {
    DeviceAttachFailed,
    MountFailed,
    AttachOutcomeUnknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VolumeState {
    Available {
        latest_operation_id: Option<OperationId>,
    },
    Attaching {
        latest_operation_id: OperationId,
        attachments: Vec<VolumeAttachment>,
    },
    Attached {
        latest_operation_id: OperationId,
        attachments: Vec<VolumeAttachment>,
    },
    FailedBound {
        latest_operation_id: OperationId,
        attachments: Vec<VolumeAttachment>,
        failure_reason: VolumeFailureReason,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredVolume {
    pub record: VolumeRecord,
    /// The user of the volume. A read with an asserted owner needs it to be
    /// the caller; the API never returns it.
    pub owner_user_id: UserId,
    pub state: VolumeState,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum VolumeStatus {
    Available,
    Attaching,
    Attached,
    FailedBound,
}

#[derive(Debug, Serialize)]
struct VolumeResponse {
    id: PublicVolumeId,
    created_by: Option<String>,
    limit_mib: u64,
    lifetime: &'static str,
    state: VolumeStatus,
    failure_reason: Option<VolumeFailureReason>,
    latest_operation_id: Option<OperationId>,
    created_at: String,
    attachments: Vec<VolumeAttachment>,
}

impl VolumeResponse {
    fn from_record(record: VolumeRecord, state: VolumeState) -> Result<Self, PublicApiError> {
        let (state, latest_operation_id, failure_reason, attachments) = match state {
            VolumeState::Available {
                latest_operation_id,
            } => (
                VolumeStatus::Available,
                latest_operation_id,
                None,
                Vec::new(),
            ),
            VolumeState::Attaching {
                latest_operation_id,
                attachments,
            } => (
                VolumeStatus::Attaching,
                Some(latest_operation_id),
                None,
                attachments,
            ),
            VolumeState::Attached {
                latest_operation_id,
                attachments,
            } => (
                VolumeStatus::Attached,
                Some(latest_operation_id),
                None,
                attachments,
            ),
            VolumeState::FailedBound {
                latest_operation_id,
                attachments,
                failure_reason,
            } => (
                VolumeStatus::FailedBound,
                Some(latest_operation_id),
                Some(failure_reason),
                attachments,
            ),
        };
        let created_at = record
            .created_at
            .format(&Rfc3339)
            .map_err(|_| PublicApiError::internal())?;
        Ok(Self {
            id: record.id,
            created_by: record.created_by,
            limit_mib: record.limit_mib,
            lifetime: "sandbox",
            state,
            failure_reason,
            latest_operation_id,
            created_at,
            attachments,
        })
    }
}

#[derive(Debug, Clone)]
pub struct CreateVolumeStoreInput {
    pub org_id: OrgId,
    // The effective user, a member of `org_id`. A durable store keeps it with
    // the organization, as sandboxes do. It is never returned by the API.
    pub owner_user_id: UserId,
    pub owner: VolumeOwner,
    pub tenant: Tenant,
    pub method: &'static str,
    pub path: &'static str,
    pub idempotency_key: IdempotencyKey,
    pub request_fingerprint: RequestFingerprint,
    pub created_by: Option<String>,
    pub limit_mib: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VolumeStoreError {
    IdempotencyConflict,
    /// The volume would need a customer key, which volumes cannot use yet.
    ByokUnsupported,
    ServiceUnavailable,
}

#[derive(Debug, thiserror::Error)]
#[error("volume service temporarily unavailable")]
pub struct VolumeUnavailable;

#[derive(Debug, thiserror::Error)]
pub enum DeleteVolumeError {
    #[error("volume not found")]
    NotFound,
    #[error("volume is already reserved or attached")]
    InUse,
    #[error(transparent)]
    Unavailable(#[from] VolumeUnavailable),
}

pub type VolumeStoreFuture<'a, T = VolumeRecord, E = VolumeStoreError> =
    Pin<Box<dyn Future<Output = Result<T, E>> + Send + 'a>>;

pub trait VolumeStore: Send + Sync {
    /// Create the volume and record the request under the effective
    /// organization, method, path and idempotency key, as one atomic step.
    /// For a request with an asserted owner, the route has already made the
    /// key that owner's own, so the same key from another owner is another
    /// request. Within 24 hours of the volume's `created_at`, a call of the
    /// same organization with the same key and request fingerprint must
    /// return the first record as stored, also when the client never received
    /// the first response. The reply comes from the record of the first
    /// request and does not read the volume, so it is the same when the
    /// volume no longer exists. In that time, the same key with another
    /// fingerprint must return an idempotency conflict. Tenant attribution is
    /// not part of the key. A store that replicas share must hold this across
    /// replicas and restarts. The in-memory test store holds it within one
    /// process: it keeps only the record, and a key replays there for as long
    /// as the store lives.
    ///
    /// The handler builds the response from four fields of the record: `id`,
    /// `created_by`, `limit_mib` and `created_at`. The other five fields are
    /// constants in `VolumeResponse::from_record`, so a change of one of them
    /// changes the body of a replay.
    fn create_volume(&self, input: CreateVolumeStoreInput) -> VolumeStoreFuture<'_>;

    /// The volume `volume_id` of `org_id`, or `None`. Expiry is the store's
    /// rule alone: a store returns no expired volume, and the handler shows
    /// what it returns without a clock of its own.
    fn get_volume(
        &self,
        org_id: OrgId,
        volume_id: PublicVolumeId,
    ) -> VolumeStoreFuture<'_, Option<StoredVolume>, VolumeUnavailable>;

    /// Delete the volume `volume_id` of `org_id` if its user is
    /// `owner_user_id` and it is available. `owner_user_id` is the user of
    /// the volume that the caller authorized the request against, as
    /// [`Self::get_volume`] returned it. The store locks the volume, reads
    /// it again, checks it and deletes it, as one step: nothing changes the
    /// volume between the check and the delete.
    ///
    /// `NotFound`: [`Self::get_volume`] would return `None`, or the volume
    /// has another user than `owner_user_id`, so it is not the volume that
    /// the caller authorized. The user is checked first: a volume with
    /// another user is `NotFound` also when it is in use. `InUse`: the
    /// volume is reserved or attached. Neither of these two deletes
    /// anything. `Unavailable` does not say whether the volume is deleted: a
    /// failure before the commit of the delete leaves the volume, and a
    /// connection that drops after the commit gives this error for a volume
    /// that is deleted. A delete keeps the record that replays the create.
    fn delete_available_volume(
        &self,
        org_id: OrgId,
        volume_id: PublicVolumeId,
        owner_user_id: UserId,
    ) -> VolumeStoreFuture<'_, (), DeleteVolumeError>;
}

fn volume_store(state: &AppState) -> Result<&dyn VolumeStore, PublicApiError> {
    state
        .volume_store
        .as_deref()
        .ok_or_else(|| PublicApiError::not_found("route not found"))
}

fn volume_not_found() -> PublicApiError {
    PublicApiError::not_found("Resource not found.")
}

fn parse_volume_id(raw: &str) -> Result<PublicVolumeId, PublicApiError> {
    raw.parse()
        .map_err(|_| PublicApiError::bad_request("invalid volume id"))
}

#[derive(Clone)]
pub(super) struct AuthorizedVolume(StoredVolume);

pub(super) async fn authorize_volume(
    state: &AppState,
    org_id: OrgId,
    owner: Option<(&FederatedOwner, UserId)>,
    raw: &str,
) -> Result<AuthorizedVolume, PublicApiError> {
    let id = parse_volume_id(raw)?;
    volume_store(state)?
        .get_volume(org_id, id)
        .await
        .map_err(|_| PublicApiError::service_unavailable("Storage temporarily unavailable."))?
        .filter(|volume| {
            volume.record.org_id == org_id
                && volume.record.id == id
                && match (&volume.record.owner, owner) {
                    (VolumeOwner::Local, None) => true,
                    (VolumeOwner::FederatedIdentity(stored), Some((owner, user_id))) => {
                        // Two users in two organizations can have one issuer
                        // and one subject, so the three fields alone do not
                        // tell that the volume's user is the caller.
                        volume.owner_user_id == user_id
                            && crate::controllers::sandbox::matches_federated_owner(
                                owner,
                                Some(stored.issuer.as_str()),
                                Some(stored.org_id.as_str()),
                                Some(stored.subject_id.as_str()),
                            )
                    }
                    _ => false,
                }
        })
        .map(AuthorizedVolume)
        .ok_or_else(volume_not_found)
}

pub(super) async fn get_volume(
    Extension(AuthorizedVolume(volume)): Extension<AuthorizedVolume>,
) -> Result<impl IntoResponse, PublicApiError> {
    Ok(Json(VolumeResponse::from_record(
        volume.record,
        volume.state,
    )?))
}

/// `authorize_volume` ran first. With an asserted owner, the caller is the
/// owner of the volume it read. With none, the volume it read has no owner,
/// and any key of its organization may delete it. The store deletes the
/// volume only if it still has the user of that read, which the store reads
/// again under a lock on the volume:
/// [`VolumeStore::delete_available_volume`].
pub(super) async fn delete_volume(
    State(state): State<AppState>,
    Extension(AuthorizedVolume(volume)): Extension<AuthorizedVolume>,
) -> Result<StatusCode, PublicApiError> {
    let record = volume.record;
    match volume_store(&state)?
        .delete_available_volume(record.org_id, record.id, volume.owner_user_id)
        .await
    {
        Ok(()) => Ok(StatusCode::NO_CONTENT),
        // The volume went away after the read: another delete won, it got
        // another user, or the store found it expired: it was old enough
        // when the store's delete began, or a concurrent change of
        // `created_at` made it old enough.
        Err(DeleteVolumeError::NotFound) => Err(volume_not_found()),
        Err(DeleteVolumeError::InUse) => Err(PublicApiError::conflict_with_reason(
            "Volume is already reserved or attached.",
            "volume_in_use",
        )),
        Err(DeleteVolumeError::Unavailable(_)) => Err(PublicApiError::service_unavailable(
            "Storage temporarily unavailable.",
        )),
    }
}

pub(super) async fn create_volume(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    Extension(AuthUser(user)): Extension<AuthUser>,
    Extension(tenant): Extension<Tenant>,
    federated_owner: Option<Extension<AuthFederatedOwner>>,
    headers: HeaderMap,
    PublicJson(body): PublicJson<CreateVolumeRequest>,
) -> Result<impl IntoResponse, PublicApiError> {
    if body.limit_mib == 0 {
        return Err(PublicApiError::bad_request("Size must be positive."));
    }
    if body.limit_mib > MAX_VOLUME_MIB {
        return Err(PublicApiError::bad_request(format!(
            "Size must be at most {MAX_VOLUME_MIB} MiB."
        )));
    }

    let idempotency_key = mirror::idempotency_key(&headers)?;
    let store = volume_store(&state)?;

    let (owner, created_by) = match federated_owner {
        Some(Extension(AuthFederatedOwner(owner))) => {
            let subject = owner.subject_id.to_string();
            (VolumeOwner::FederatedIdentity(owner), Some(subject))
        }
        None => (VolumeOwner::Local, None),
    };

    let input = CreateVolumeStoreInput {
        org_id: org.id,
        owner_user_id: user.id,
        owner,
        tenant,
        method: HttpOperationMethod::Post.as_str(),
        path: native::CREATE_VOLUME.path(),
        idempotency_key,
        request_fingerprint: super::sandboxes::request_fingerprint(&body)?,
        created_by,
        limit_mib: body.limit_mib,
    };

    match store.create_volume(input).await {
        Ok(record) => Ok((
            StatusCode::CREATED,
            Json(VolumeResponse::from_record(
                record,
                VolumeState::Available {
                    latest_operation_id: None,
                },
            )?),
        )),
        Err(VolumeStoreError::IdempotencyConflict) => Err(PublicApiError::idempotency_conflict(
            "Idempotency-Key was already used with a different request payload",
        )),
        Err(VolumeStoreError::ByokUnsupported) => Err(PublicApiError::not_implemented(
            "Volumes cannot be encrypted with a customer-managed key yet.",
        )),
        Err(VolumeStoreError::ServiceUnavailable) => Err(PublicApiError::service_unavailable(
            "volume service temporarily unavailable",
        )),
    }
}

#[cfg(test)]
pub(super) mod tests;
