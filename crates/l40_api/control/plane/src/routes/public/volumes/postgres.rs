//! The durable volume store: [`VolumeStore`] on Postgres.
//!
//! A create is refused, before it writes anything, where the volume would
//! need a customer key: the deployment's BYOK switch is on, or the
//! organization has BYOK. Volumes cannot use such a key yet.
//!
//! A create is one transaction. It takes the advisory lock of the
//! idempotency key, deletes an expired record of the key and locks a live
//! one, and then either replays the live record or inserts the volume row
//! and the record together. A volume therefore never exists without the
//! record that replays it, and a retry after a lost response returns the
//! first volume.
//!
//! The record is a `public_idempotency_records` row of the native product,
//! under the method and path template of the create route. Its
//! `response_json` is a [`Replay`], not a response body, so no other code
//! may read or write records under that path template. A replay does not
//! read `volumes`: it returns the record of the first request, and it is
//! the same when the volume row no longer exists.
//!
//! A delete is one transaction and keeps the record. It locks the volume
//! row and reads, under that lock, the user of the row and whether the
//! volume is free: the row says `available`, it names no sandbox, and no
//! mount row names the volume. It deletes the row only when that user is
//! the user of the volume that the request was authorized against and the
//! volume is free. When the row went away, is expired or got another user
//! after the read of the request, the delete changes nothing and answers
//! that there is no such volume. When the row has that user and the volume
//! is not free, the delete changes nothing and answers that the volume is
//! in use. When the row has that user and is free, and the store's delete
//! then removes no row, the answer is that there is no such volume: that
//! delete leaves a row only by a condition for which a read finds no
//! volume. Until the record expires, a retry of the create replays the
//! first 201, for a volume that a read no longer finds. The key makes a new
//! volume only after that.
//!
//! The delete judges expiry by the database's `now()`. That is the start
//! time of its transaction, and it stays the same while the delete waits
//! for the row lock. So the row is expired for the delete when it was old
//! enough at that start, or when a concurrent change of `created_at`,
//! committed during the wait, made it old enough.
//!
//! A read is one statement: the volume row of the id in the caller's
//! organization, with the identity of its owner from the `users` row and the
//! `organizations` row. A row that is expired by the database clock is
//! absent. The read does not look at the bind state yet, and no release
//! writes one, so every volume reads as available.
//!
//! Nothing outside tests constructs this store yet.

use pplx_space_accounts::{OrgId, SandboxOwnerSource, UserId};
use pplx_space_accounts_store::organizations::organization_byok_enabled;
use pplx_space_postgres_pool::{Db, DbError};
use pplx_space_public_api::PublicVolumeId;
use pplx_space_public_operation_store::idempotency::{self, IdempotencyKeyRef};
use pplx_space_volume_store::{InsertVolumeError, LiveVolume, NewVolume};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

use super::{
    CreateVolumeStoreInput, DeleteVolumeError, StoredVolume, VolumeOwner, VolumeRecord,
    VolumeState, VolumeStore, VolumeStoreError, VolumeStoreFuture, VolumeUnavailable,
};
use crate::federated_identity::FederatedOwner;

const API_PRODUCT: &str = "native";
/// How long a key replays its volume, as for the other native creates.
const REPLAY_TTL_HOURS: i64 = 24;
const REPLAY_VERSION: u32 = 1;

/// What a create records under its idempotency key: the whole
/// [`VolumeRecord`], which holds more than the response returns. Replicas of
/// two releases read each other's records during a deploy, so a changed
/// layout takes a new version, and a version this release does not know is
/// refused rather than guessed at.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Replay {
    version: u32,
    volume_id: Uuid,
    org_id: Uuid,
    /// `None` for a local owner.
    federated_owner: Option<ReplayOwner>,
    tenant_id: Option<Uuid>,
    created_by: Option<String>,
    limit_mib: u64,
    #[serde(with = "time::serde::rfc3339")]
    created_at: OffsetDateTime,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplayOwner {
    issuer: String,
    org_id: String,
    subject_id: String,
}

impl Replay {
    fn of(record: &VolumeRecord) -> Self {
        Self {
            version: REPLAY_VERSION,
            volume_id: record.id.as_uuid(),
            org_id: record.org_id.as_uuid(),
            federated_owner: match &record.owner {
                VolumeOwner::Local => None,
                VolumeOwner::FederatedIdentity(owner) => Some(ReplayOwner {
                    issuer: owner.issuer.to_string(),
                    org_id: owner.org_id.to_string(),
                    subject_id: owner.subject_id.to_string(),
                }),
            },
            tenant_id: record.tenant_id,
            created_by: record.created_by.clone(),
            limit_mib: record.limit_mib,
            created_at: record.created_at,
        }
    }

    /// The record a stored replay holds, or why it cannot be read.
    pub(super) fn read(stored: Option<serde_json::Value>) -> Result<VolumeRecord, String> {
        let stored = stored.ok_or("the record holds no response")?;
        let replay: Self = serde_json::from_value(stored).map_err(|error| error.to_string())?;
        if replay.version != REPLAY_VERSION {
            return Err(format!("unknown replay version {}", replay.version));
        }
        let owner = match replay.federated_owner {
            None => VolumeOwner::Local,
            Some(owner) => VolumeOwner::FederatedIdentity(FederatedOwner {
                issuer: owner.issuer.parse().map_err(|_| "invalid issuer")?,
                org_id: owner.org_id.parse().map_err(|_| "invalid upstream org")?,
                subject_id: owner.subject_id.parse().map_err(|_| "invalid subject")?,
            }),
        };
        Ok(VolumeRecord {
            id: PublicVolumeId::from_uuid(replay.volume_id),
            org_id: OrgId::from_uuid(replay.org_id),
            owner,
            tenant_id: replay.tenant_id,
            created_by: replay.created_by,
            limit_mib: replay.limit_mib,
            created_at: replay.created_at,
        })
    }
}

/// What a delete did, by the row as it was under the lock.
enum Deleted {
    Yes,
    /// No live row of the organization has the id, or the row has another
    /// user than the one of the request, or the row has that user and is
    /// free and the store's delete removed no row.
    NotFound,
    /// The row has that user and the volume is not free.
    InUse,
}

enum CreateError {
    Conflict,
    ByokUnsupported,
    Database(DbError),
    /// A size outside the range of the volume insert, or a record that cannot
    /// be read.
    Unusable(String),
}

impl From<DbError> for CreateError {
    fn from(error: DbError) -> Self {
        Self::Database(error)
    }
}

impl From<InsertVolumeError> for CreateError {
    fn from(error: InsertVolumeError) -> Self {
        match error {
            InsertVolumeError::Database(error) => Self::Database(error),
            InsertVolumeError::LimitOutOfRange { .. } => Self::Unusable(error.to_string()),
        }
    }
}

/// The record of a volume row, or why the row cannot be read. The owner is
/// the user's: a federated user with the upstream id of its organization, or
/// a local user, also in a federated organization.
fn record_of(row: LiveVolume) -> Result<VolumeRecord, String> {
    let upstream = (
        row.upstream_issuer,
        row.upstream_org_id,
        row.upstream_subject_id,
    );
    let owner = match (row.owner_source, upstream) {
        (SandboxOwnerSource::Local, _) => VolumeOwner::Local,
        (SandboxOwnerSource::FederatedIdentity, (Some(issuer), Some(org_id), Some(subject_id))) => {
            VolumeOwner::FederatedIdentity(FederatedOwner {
                issuer: issuer.parse().map_err(|_| "invalid issuer")?,
                org_id: org_id.parse().map_err(|_| "invalid upstream org")?,
                subject_id: subject_id.parse().map_err(|_| "invalid subject")?,
            })
        }
        (source @ SandboxOwnerSource::FederatedIdentity, _) => {
            return Err(format!("owner source {source} lacks an upstream identity"));
        }
    };
    Ok(VolumeRecord {
        id: PublicVolumeId::from_uuid(row.id),
        org_id: row.org_id,
        owner,
        tenant_id: row.tenant_id,
        created_by: row.created_by,
        limit_mib: u64::try_from(row.limit_mib).map_err(|error| error.to_string())?,
        created_at: row.created_at,
    })
}

pub struct PostgresVolumeStore {
    db: Db,
    pub(super) byok_volume_encryption: bool,
}

impl PostgresVolumeStore {
    pub fn new(db: Db) -> Self {
        Self {
            db,
            byok_volume_encryption: pplx_space_volume_settings::byok_volume_encryption(
                &pplx_space_env_vars::ProcessEnvironment,
            ),
        }
    }

    async fn create(&self, input: CreateVolumeStoreInput) -> Result<VolumeRecord, CreateError> {
        let key = IdempotencyKeyRef {
            org_id: input.org_id,
            method: input.method,
            path_template: input.path,
            idempotency_key: input.idempotency_key.as_str(),
        };
        let fingerprint = input.request_fingerprint.as_str();
        let limit_mib = i64::try_from(input.limit_mib)
            .map_err(|error| CreateError::Unusable(error.to_string()))?;

        // Ahead of every write and of the replay of an earlier create. A
        // failed read of the organization refuses the create too.
        if self.byok_volume_encryption {
            return Err(CreateError::ByokUnsupported);
        }
        match organization_byok_enabled(&self.db, input.org_id).await? {
            Some(false) => {}
            Some(true) => return Err(CreateError::ByokUnsupported),
            None => return Err(CreateError::Unusable("organization not found".to_owned())),
        }

        // An early return drops the transaction, which rolls it back.
        let mut tx = self.db.begin().await?;
        idempotency::lock_key(&mut tx, idempotency::advisory_lock_key(API_PRODUCT, &key)).await?;
        if let Some(live) =
            idempotency::delete_expired_and_lock_live(&mut tx, API_PRODUCT, key).await?
        {
            if live.request_fingerprint != fingerprint {
                return Err(CreateError::Conflict);
            }
            let record = Replay::read(live.response_json).map_err(CreateError::Unusable)?;
            tx.commit().await?;
            return Ok(record);
        }

        let id = PublicVolumeId::new();
        let created_at = pplx_space_volume_store::insert_volume(
            &mut tx,
            &NewVolume {
                id: id.as_uuid(),
                org_id: input.org_id,
                user_id: input.owner_user_id,
                tenant_id: input.tenant.stored(),
                created_by: input.created_by.as_deref(),
                limit_mib,
            },
        )
        .await?;
        let record = VolumeRecord {
            id,
            org_id: input.org_id,
            owner: input.owner,
            tenant_id: input.tenant.stored(),
            created_by: input.created_by,
            limit_mib: input.limit_mib,
            created_at,
        };
        idempotency::insert_for_response_with_ttl(
            &mut tx,
            Uuid::now_v7(),
            API_PRODUCT,
            key,
            fingerprint,
            &Replay::of(&record),
            REPLAY_TTL_HOURS,
        )
        .await?;
        tx.commit().await?;
        Ok(record)
    }

    /// Delete the volume `id` of `org_id` if its user is `owner_user_id` and
    /// it is free. The user is checked first: a row of another user is
    /// `NotFound` also when it is in use. A free row of that user that the
    /// store's delete leaves is `NotFound` too.
    async fn delete(
        &self,
        org_id: OrgId,
        id: Uuid,
        owner_user_id: UserId,
    ) -> Result<Deleted, DbError> {
        // An early return drops the transaction, which rolls it back.
        let mut tx = self.db.begin().await?;
        // The row is locked from this read to the end of the transaction,
        // so the user and the state read here are those of the row that is
        // deleted. The store's delete does not test either of them.
        let locked = pplx_space_volume_store::lock_volume_owner(&mut tx, org_id, id).await?;
        let Some(row) = locked.filter(|row| row.user_id == owner_user_id) else {
            return Ok(Deleted::NotFound);
        };
        // The row is there, it is the caller's and it is locked. Only this
        // read says that a volume is in use, so that answer is given before
        // any delete.
        if !row.free {
            return Ok(Deleted::InUse);
        }
        // The store's delete removes no row in three cases: no row has the
        // id, the row is of another organization, the row is expired. A
        // read finds no volume in each of them, so each is `NotFound`, the
        // answer of the read. None of them is `InUse`.
        let removed = pplx_space_volume_store::delete_volume(&mut tx, org_id, id).await?;
        tx.commit().await?;
        Ok(if removed {
            Deleted::Yes
        } else {
            Deleted::NotFound
        })
    }
}

impl VolumeStore for PostgresVolumeStore {
    fn create_volume(&self, input: CreateVolumeStoreInput) -> VolumeStoreFuture<'_> {
        Box::pin(async move {
            self.create(input).await.map_err(|error| match error {
                CreateError::Conflict => VolumeStoreError::IdempotencyConflict,
                CreateError::ByokUnsupported => VolumeStoreError::ByokUnsupported,
                // The caller may retry with the same key and body. The retry replays the
                // volume if this attempt's commit did land, and creates it if not.
                CreateError::Database(error) => {
                    tracing::warn!(error = %error, "volume create failed in the database");
                    VolumeStoreError::ServiceUnavailable
                }
                CreateError::Unusable(reason) => {
                    tracing::error!(reason, "volume create refused a size or a stored replay");
                    VolumeStoreError::ServiceUnavailable
                }
            })
        })
    }
    fn get_volume(
        &self,
        org_id: OrgId,
        volume_id: PublicVolumeId,
    ) -> VolumeStoreFuture<'_, Option<StoredVolume>, VolumeUnavailable> {
        Box::pin(async move {
            let id = volume_id.as_uuid();
            let row = pplx_space_volume_store::volume_by_id(&self.db, org_id, id)
                .await
                .map_err(|error| {
                    tracing::warn!(error = %error, "volume read failed in the database");
                    VolumeUnavailable
                })?;
            let Some(row) = row else {
                return Ok(None);
            };
            let owner_user_id = row.user_id;
            let record = record_of(row).map_err(|reason| {
                tracing::error!(reason, "volume read refused a stored row");
                VolumeUnavailable
            })?;
            Ok(Some(StoredVolume {
                record,
                owner_user_id,
                state: VolumeState::Available {
                    latest_operation_id: None,
                },
            }))
        })
    }

    fn delete_available_volume(
        &self,
        org_id: OrgId,
        volume_id: PublicVolumeId,
        owner_user_id: UserId,
    ) -> VolumeStoreFuture<'_, (), DeleteVolumeError> {
        Box::pin(async move {
            let deleted = self
                .delete(org_id, volume_id.as_uuid(), owner_user_id)
                .await
                .map_err(|error| {
                    tracing::warn!(error = %error, "volume delete failed in the database");
                    VolumeUnavailable
                })?;
            match deleted {
                Deleted::Yes => Ok(()),
                Deleted::NotFound => Err(DeleteVolumeError::NotFound),
                Deleted::InUse => Err(DeleteVolumeError::InUse),
            }
        })
    }
}
