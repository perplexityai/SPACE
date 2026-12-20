use axum::{
    Extension, Json,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use pplx_space_accounts::{OrgId, UserId};
use pplx_space_public_api::limits::MAX_VOLUME_MIB;
use pplx_space_public_api::{IdempotencyKey, PublicVolumeId, RequestFingerprint, routes as native};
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
                }

                let Fields { limit_mib } =
                    Fields::deserialize(de::value::MapAccessDeserializer::new(map))?;
                Ok(CreateVolumeRequest { limit_mib })
            }
        }

        deserializer.deserialize_map(Object)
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct VolumeResponse {
    id: PublicVolumeId,
    created_by: Option<String>,
    limit_mib: u64,
    lifetime: &'static str,
    state: &'static str,
    failure_reason: Option<String>,
    latest_operation_id: Option<String>,
    created_at: String,
    attachments: Vec<serde_json::Value>,
}

impl VolumeResponse {
    fn from_record(record: VolumeRecord) -> Result<Self, PublicApiError> {
        let created_at = record
            .created_at
            .format(&Rfc3339)
            .map_err(|_| PublicApiError::internal())?;
        Ok(Self {
            id: record.id,
            created_by: record.created_by,
            limit_mib: record.limit_mib,
            lifetime: "sandbox",
            state: "available",
            failure_reason: None,
            latest_operation_id: None,
            created_at,
            attachments: Vec::new(),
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
    ServiceUnavailable,
}

pub type VolumeStoreFuture<'a> =
    Pin<Box<dyn Future<Output = Result<VolumeRecord, VolumeStoreError>> + Send + 'a>>;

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
    let Some(store) = state.volume_store.as_ref() else {
        return Err(PublicApiError::not_found("route not found"));
    };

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
            Json(VolumeResponse::from_record(record)?),
        )),
        Err(VolumeStoreError::IdempotencyConflict) => Err(PublicApiError::idempotency_conflict(
            "Idempotency-Key was already used with a different request payload",
        )),
        Err(VolumeStoreError::ServiceUnavailable) => Err(PublicApiError::service_unavailable(
            "volume service temporarily unavailable",
        )),
    }
}

#[cfg(test)]
mod tests;
