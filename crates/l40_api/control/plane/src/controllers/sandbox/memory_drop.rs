//! Dropping the memory of a suspended Kubernetes sandbox whose node is gone,
//! without a node.
//!
//! A suspended Kubernetes sandbox's only copy is its durable full suspend
//! artifact. Its memory and VM state load only on the runtime that captured
//! them; its rootfs doesn't depend on that runtime, and is already the disk a
//! stop would publish. This seals the row, copies that rootfs object
//! server-side into a new disk prefix with a projected `metadata.json`, then
//! in one transaction registers the disk snapshot row, re-pins the sandbox to
//! it and lifts the seal. The row stays `suspended` and its lifecycle clock
//! doesn't move. The full artifact's snapshot rows and prefixes stay as they
//! were, so an operator can point the row back at them
//! (`pplx_space_sandbox_store::memory_drop` says why retention keeps them).
//!
//! The seal is the row's restore lease, taken in a transaction that holds the
//! fork-source lock a delete takes and the row's `FOR UPDATE` lock, and
//! refused while a fork of the sandbox is queued or running: the fork would
//! copy the full artifact's memory into a new sandbox. The copy runs after
//! that transaction commits, so no row lock is held across object-store
//! calls; the lease is renewed while it runs. A user restore refuses a live
//! lease, and fork admission, the delete and the drain's restore claim refuse
//! a sealed row with a retryable error, so nothing else takes the row before
//! the commit, which requires the seal's token and the pin unchanged.
//!
//! The disk ids are derived from the pinned artifact alone, so a retried
//! attempt copies into the same prefix instead of leaking a new one each
//! time, even when it reads a newer backup of the same pin. The disk row
//! takes the full snapshot's `timestamp`, so it orders with the artifact it
//! was copied from rather than with the drop.
//!
//! The cluster controller constructs [`MemoryDrop`] via [`MemoryDrop::from_env`]
//! and runs [`MemoryDrop::drop_memory`] for the `drop_sandbox_memory` operation
//! an admin route enqueues; [`MemoryDrop::drop_for_restore`] exposes the
//! restore-lease-guarded entry point for inline drops when a restore arrives
//! for an environment whose checkpoint memory was retired before a campaign
//! reached the row.

mod objects;
mod restore;

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::BoxFuture;
use pplx_space_artifact_model::{ExactStorageUri, SnapshotArtifact as SnapshotFile, StorageUri};
use pplx_space_execution_spec::SnapshotExecutionMetadata;
use pplx_space_postgres_pool::{Db, Tx};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::fork_source_lifecycle::{
    active_fork_source_operation_exists, lock_fork_source_lifecycle,
};
use pplx_space_sandbox_store::memory_drop::{self, MemoryDropCandidate, MemoryDropRefusal};
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId, SnapshotKind, SnapshotState,
};
use pplx_space_snapshot_store::orphan_locations::StagedLocation;
use pplx_space_snapshot_store::{InsertSnapshotError, NewSnapshot, SnapshotArtifact};
use serde_json::Value;
use uuid::Uuid;

use crate::controllers::ControllerError;

/// The switch, read by the API (whether its route accepts a drop) and the
/// cluster controller (whether its executor runs one). Off by default.
pub const MEMORY_DROP_ENABLED_VAR: &str = "SPACE_MEMORY_DROP_ENABLED";

/// Lets the cluster controller's drop send its signed object-store requests
/// to the endpoint a snapshot location names, for S3-compatible storage such
/// as the Kind object store. Off by default: a node registers the location,
/// so without this the drop refuses any location that overrides the
/// endpoint rather than sign requests for an origin a node chose.
pub const MEMORY_DROP_ALLOW_ENDPOINT_OVERRIDES_VAR: &str =
    "SPACE_MEMORY_DROP_ALLOW_ENDPOINT_OVERRIDES";

/// Lets the drop send its signed requests to a location's plain `http://`
/// endpoint, for local S3-compatible storage such as the Kind object store.
/// Off by default; it allows endpoint overrides too, since a plaintext
/// endpoint is always one. [`MEMORY_DROP_ALLOW_ENDPOINT_OVERRIDES_VAR`]
/// alone allows only an `https://` one.
pub const MEMORY_DROP_ALLOW_PLAINTEXT_ENDPOINTS_VAR: &str =
    "SPACE_MEMORY_DROP_ALLOW_PLAINTEXT_ENDPOINTS";

/// How long a seal lasts without renewal. A drop that dies mid-copy leaves
/// the row sealed this long before a retry can take it over.
const SEAL_TTL: Duration = Duration::from_secs(60);

/// How often the copy renews its seal: a third of [`SEAL_TTL`], so two
/// renewals can stall before the seal lapses. A renewal that fails ends the
/// drop, and the seal lapses. While a drop is live it holds the seal for the
/// whole copy, so a delete or restore of the row answers a retryable 503 until
/// the copy ends.
const SEAL_RENEW_EVERY: Duration = Duration::from_secs(20);

/// The `metadata.json` schema version projected disk artifacts write, and the
/// legacy version accepted when upload normalization already populated
/// `execution`.
const SNAPSHOT_METADATA_VERSION: u64 = 2;
const LEGACY_NORMALIZED_SNAPSHOT_METADATA_VERSION: u64 = 1;

/// The `rootfs_diff_format` that names the `rootfs.btrfs-send` object.
const ROOTFS_DIFF_FORMAT_BTRFS_SEND_V1: &str = "btrfs-send-v1";

/// An object-store operation failed.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct MemoryDropObjectsError(pub String);

/// What [`MemoryDropObjects::head`] reports about an object: its stored size
/// and, when the store gives one, its ETag, which the copy pins.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredObject {
    pub size: u64,
    pub etag: Option<String>,
}

/// The four object-store operations the memory drop needs, on the files of
/// one snapshot prefix.
///
/// A trait object rather than a generic so [`SandboxController`] stays one
/// concrete type: the cluster controller plugs in S3, tests plug in a map.
/// The methods return [`BoxFuture`] because `async fn` in a trait isn't
/// usable through `dyn` yet; the `'a` lifetime ties each future to the
/// borrowed arguments it reads.
///
/// [`SandboxController`]: super::SandboxController
pub trait MemoryDropObjects: Send + Sync + 'static {
    /// What the store reports about `file` under `prefix`, or `None` when
    /// it's absent.
    fn head<'a>(
        &'a self,
        prefix: &'a StorageUri,
        file: SnapshotFile,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, MemoryDropObjectsError>>;

    /// The decoded bytes of a small `file` under `prefix`. A node may have
    /// zstd-compressed it on upload; the implementation undoes that.
    fn read<'a>(
        &'a self,
        prefix: &'a StorageUri,
        file: SnapshotFile,
    ) -> BoxFuture<'a, Result<Vec<u8>, MemoryDropObjectsError>>;

    /// Copy `file` from `source` to `dest` server-side. `stored` is what
    /// [`Self::head`] read of the source; when it has an ETag, the copy
    /// fails rather than read a different revision.
    fn copy<'a>(
        &'a self,
        source: &'a StorageUri,
        dest: &'a StorageUri,
        file: SnapshotFile,
        stored: &'a StoredObject,
    ) -> BoxFuture<'a, Result<(), MemoryDropObjectsError>>;

    /// Write `body` as `file` under `prefix`, replacing any object there.
    fn write<'a>(
        &'a self,
        prefix: &'a StorageUri,
        file: SnapshotFile,
        body: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), MemoryDropObjectsError>>;
}

/// The object key of `file` under `prefix`.
pub fn object_key(prefix: &StorageUri, file: SnapshotFile) -> String {
    if prefix.key_prefix.is_empty() {
        file.file_name().to_string()
    } else {
        format!("{}/{}", prefix.key_prefix, file.file_name())
    }
}

/// The memory drop and its object store.
#[derive(Clone)]
pub struct MemoryDrop {
    // `Arc<dyn ...>` so cloning shares one store instead of requiring the
    // store itself to be `Clone`.
    objects: Arc<dyn MemoryDropObjects>,
    seal: SealTiming,
    /// Whether a location that overrides the endpoint is copied
    /// ([`MEMORY_DROP_ALLOW_ENDPOINT_OVERRIDES_VAR`]).
    allow_endpoint_overrides: bool,
    /// Whether a location's plain `http://` endpoint is copied
    /// ([`MEMORY_DROP_ALLOW_PLAINTEXT_ENDPOINTS_VAR`]).
    allow_plaintext_endpoints: bool,
}

/// How long a seal lasts and how often the copy renews it. Tests shorten
/// both to exercise renewal and expiry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SealTiming {
    ttl: Duration,
    renew_every: Duration,
}

/// The ids a committed drop wrote and kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryDropped {
    /// The new `disk` `stop` snapshot row the sandbox is pinned to.
    pub disk_snapshot_id: SnapshotId,
    pub disk_artifact_id: LocalArtifactId,
    /// The full suspend snapshot the sandbox was pinned to, retained.
    pub retained_snapshot_id: SnapshotId,
    pub retained_artifact_id: LocalArtifactId,
}

/// Why a sandbox's memory can't be dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryDropIneligible {
    /// The row fails a condition `memory_drop::candidate` checks.
    Row(MemoryDropRefusal),
    /// A fork of the sandbox is queued or running.
    ForkActive,
    /// The suspend artifact's location isn't a per-attempt prefix.
    UnsupportedLocation,
    /// The suspend artifact's location overrides the object-store endpoint,
    /// and overrides aren't allowed
    /// ([`MEMORY_DROP_ALLOW_ENDPOINT_OVERRIDES_VAR`]).
    EndpointOverride,
    /// The suspend artifact's location names a plain `http://` endpoint, and
    /// plaintext endpoints aren't allowed
    /// ([`MEMORY_DROP_ALLOW_PLAINTEXT_ENDPOINTS_VAR`]).
    PlaintextEndpoint,
    /// The suspend artifact's `metadata.json` can't project to a disk.
    Metadata(&'static str),
}

impl MemoryDropIneligible {
    /// A stable snake_case reason for the API and the audit record.
    pub fn reason(self) -> String {
        match self {
            Self::Row(refusal) => refusal.as_str().to_string(),
            Self::ForkActive => "fork_active".to_string(),
            Self::UnsupportedLocation => "unsupported_location".to_string(),
            Self::EndpointOverride => "endpoint_override".to_string(),
            Self::PlaintextEndpoint => "plaintext_endpoint".to_string(),
            Self::Metadata(why) => format!("metadata: {why}"),
        }
    }

    /// Whether retrying later without changing the sandbox or its snapshot can
    /// clear this refusal (an in-flight fork or seal).
    pub const fn is_retryable(self) -> bool {
        match self {
            Self::ForkActive | Self::Row(MemoryDropRefusal::Sealed) => true,
            Self::UnsupportedLocation
            | Self::EndpointOverride
            | Self::PlaintextEndpoint
            | Self::Metadata(_)
            | Self::Row(
                MemoryDropRefusal::NotFound
                | MemoryDropRefusal::NotKubernetes
                | MemoryDropRefusal::NotSuspended
                | MemoryDropRefusal::AlreadyDropped
                | MemoryDropRefusal::Placed
                | MemoryDropRefusal::Encrypted
                | MemoryDropRefusal::NotFullSuspendPin
                | MemoryDropRefusal::NoDurableCopy
                | MemoryDropRefusal::NewerFullSnapshot
                | MemoryDropRefusal::NodeNotGone,
            ) => false,
        }
    }

    /// Like [`Self::is_retryable`] on the inline restore path: a `Placed`
    /// refusal on a `restoring` row means an earlier execution or placement
    /// record hasn't finished retiring yet, which clears on retry rather than
    /// permanently stranding the sandbox with a 412.
    pub const fn is_retryable_for_restore(self) -> bool {
        matches!(self, Self::Row(MemoryDropRefusal::Placed)) || self.is_retryable()
    }
}

/// What [`MemoryDrop::drop_memory`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryDropOutcome {
    /// The row is `suspended`, pinned to the new disk artifact.
    Dropped(MemoryDropped),
    /// The row was already dropped: a retry after a commit that this attempt
    /// didn't see.
    AlreadyDropped,
    /// Nothing was committed, though a fork that started mid-copy leaves the
    /// copied bytes under the disk prefix.
    NotEligible(MemoryDropIneligible),
}

impl MemoryDrop {
    pub fn new(objects: Arc<dyn MemoryDropObjects>) -> Self {
        Self {
            objects,
            seal: SealTiming {
                ttl: SEAL_TTL,
                renew_every: SEAL_RENEW_EVERY,
            },
            allow_endpoint_overrides: false,
            allow_plaintext_endpoints: false,
        }
    }

    /// Copy locations that override the object-store endpoint too
    /// ([`MEMORY_DROP_ALLOW_ENDPOINT_OVERRIDES_VAR`]).
    pub fn allowing_endpoint_overrides(mut self) -> Self {
        self.allow_endpoint_overrides = true;
        self
    }

    /// Copy locations whose endpoint is plain `http://` too, and so any
    /// endpoint override ([`MEMORY_DROP_ALLOW_PLAINTEXT_ENDPOINTS_VAR`]).
    pub fn allowing_plaintext_endpoints(mut self) -> Self {
        self.allow_endpoint_overrides = true;
        self.allow_plaintext_endpoints = true;
        self
    }

    /// Read the active object-store `endpoint=` policy from
    /// [`MEMORY_DROP_ALLOW_ENDPOINT_OVERRIDES_VAR`] and
    /// [`MEMORY_DROP_ALLOW_PLAINTEXT_ENDPOINTS_VAR`].
    pub fn endpoint_policy_from_env()
    -> pplx_space_sandbox_store::memory_drop::coverage::MemoryDropEndpointPolicy {
        use pplx_space_sandbox_store::memory_drop::coverage::MemoryDropEndpointPolicy;

        if pplx_space_env_vars::env_flag_var(MEMORY_DROP_ALLOW_PLAINTEXT_ENDPOINTS_VAR, false) {
            MemoryDropEndpointPolicy::AllowPlaintextEndpoints
        } else if pplx_space_env_vars::env_flag_var(MEMORY_DROP_ALLOW_ENDPOINT_OVERRIDES_VAR, false)
        {
            MemoryDropEndpointPolicy::AllowHttpsOverrides
        } else {
            MemoryDropEndpointPolicy::DefaultEndpoints
        }
    }

    /// Apply `endpoint_policy` to this [`MemoryDrop`].
    pub fn with_endpoint_policy(
        self,
        endpoint_policy: pplx_space_sandbox_store::memory_drop::coverage::MemoryDropEndpointPolicy,
    ) -> Self {
        use pplx_space_sandbox_store::memory_drop::coverage::MemoryDropEndpointPolicy;

        match endpoint_policy {
            MemoryDropEndpointPolicy::DefaultEndpoints => self,
            MemoryDropEndpointPolicy::AllowHttpsOverrides => self.allowing_endpoint_overrides(),
            MemoryDropEndpointPolicy::AllowPlaintextEndpoints => {
                self.allowing_plaintext_endpoints()
            }
        }
    }

    /// Why `location`'s endpoint isn't allowed, if it isn't. Anything that
    /// doesn't start with `https://` counts as plaintext, so an endpoint
    /// without a scheme fails closed rather than relying on the SDK to refuse it.
    fn refused_endpoint(&self, location: &StorageUri) -> Option<MemoryDropIneligible> {
        let endpoint = location.endpoint.as_deref()?;
        let tls = endpoint
            .get(..8)
            .is_some_and(|scheme| scheme.eq_ignore_ascii_case("https://"));
        if !tls && !self.allow_plaintext_endpoints {
            Some(MemoryDropIneligible::PlaintextEndpoint)
        } else if !self.allow_endpoint_overrides {
            Some(MemoryDropIneligible::EndpointOverride)
        } else {
            None
        }
    }

    #[cfg(test)]
    fn with_seal_timing(mut self, ttl: Duration, renew_every: Duration) -> Self {
        self.seal = SealTiming { ttl, renew_every };
        self
    }

    /// Why the sandbox's memory can't be dropped now, or `None` when it can.
    /// A plain read for a caller deciding whether to ask; the drop itself
    /// re-checks everything.
    pub async fn eligibility(
        db: &Db,
        sandbox_id: SandboxId,
    ) -> Result<Option<MemoryDropIneligible>, ControllerError> {
        if let Some(refusal) = memory_drop::refusal(db, sandbox_id)
            .await
            .map_err(|error| db_error("read the memory drop eligibility", &error))?
        {
            return Ok(Some(MemoryDropIneligible::Row(refusal)));
        }
        if fork_active(db, sandbox_id).await? {
            return Ok(Some(MemoryDropIneligible::ForkActive));
        }
        Ok(None)
    }

    /// Drop the sandbox's memory. `Err` is retryable: a database or
    /// object-store failure, another drop holding the row's seal, or a row
    /// that moved during the copy.
    pub async fn drop_memory(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
    ) -> Result<MemoryDropOutcome, ControllerError> {
        // UUIDv7, like the restore claims' tokens: unique per attempt, so a
        // token-guarded write matches only the seal this attempt took.
        let token = Uuid::now_v7();
        let candidate = match self.seal(db, sandbox_id, token).await? {
            Sealed::Candidate(candidate) => candidate,
            Sealed::Outcome(outcome) => return Ok(outcome),
        };
        let plan = match self.plan_checked_copy(sandbox_id, &candidate, "memory drop") {
            Ok(plan) => plan,
            Err(ineligible) => {
                self.release(db, sandbox_id, token).await;
                return Ok(MemoryDropOutcome::NotEligible(ineligible));
            }
        };
        let earlier = match self.earlier_disk(db, &plan).await {
            Ok(earlier) => earlier,
            Err(error) => {
                // Lift the seal so a retry doesn't meet it for a minute.
                self.release(db, sandbox_id, token).await;
                return Err(error);
            }
        };
        let disk = match earlier {
            EarlierDisk::None => {
                match self
                    .copy_disk(db, sandbox_id, token, &candidate, &plan)
                    .await?
                {
                    Copied::Written { rootfs_size, stage } => {
                        CommitDisk::Copied { rootfs_size, stage }
                    }
                    Copied::Outcome(outcome) => return Ok(outcome),
                }
            }
            // An earlier drop of this pin copied and registered these exact
            // bytes, and an operator has since pointed the row back at its
            // full artifact. Copying again would rewrite objects retention may
            // claim at any time; reusing them leaves nothing to race. The
            // commit refuses if retention claimed or deleted the disk in the
            // meantime.
            EarlierDisk::Ready => CommitDisk::Reused,
            // The bytes under the prefix are being deleted, so a copy written
            // there now could lose objects to that delete after it registers.
            // Once the delete finishes its row is gone, and a retry copies.
            EarlierDisk::Retiring => {
                self.release(db, sandbox_id, token).await;
                return Err(ControllerError::service_unavailable(
                    "an earlier drop's disk for this snapshot is still being deleted; retry the memory drop",
                ));
            }
        };
        let copied_stage = disk.copied_stage();

        let committed = match self
            .commit(db, sandbox_id, token, &candidate, &plan, disk)
            .await
        {
            Ok(committed) => committed,
            // Usually the transaction rolled back, so the row is still on its
            // full pin and the copied prefix stays for a retry, which derives
            // the same one. Lift the seal so that retry doesn't meet it. If the
            // error came after the commit applied, the repin already cleared
            // the token, so this token-guarded release matches nothing.
            Err(error) => {
                self.release(db, sandbox_id, token).await;
                return Err(error);
            }
        };
        match committed {
            CommitOutcome::Committed {
                retained_snapshot_id,
            } => {
                return Ok(MemoryDropOutcome::Dropped(MemoryDropped {
                    disk_snapshot_id: plan.disk_snapshot_id,
                    disk_artifact_id: plan.disk_artifact_id,
                    retained_snapshot_id,
                    retained_artifact_id: candidate.pinned_artifact_id,
                }));
            }
            // A fork started while this copied, which only an API release that
            // predates the seal admits: this release's fork admission refuses a
            // sealed row. The copy stays under the disk prefix,
            // as after an object-store failure above.
            CommitOutcome::ForkActive => {
                self.release(db, sandbox_id, token).await;
                return Ok(MemoryDropOutcome::NotEligible(
                    MemoryDropIneligible::ForkActive,
                ));
            }
            // A full snapshot registered during the copy outranks the pinned
            // one, or no ready copy of it is left. The row stays on its full
            // pin, so the copied prefix stays for a retry, as above.
            CommitOutcome::Refused(refusal) => {
                self.release(db, sandbox_id, token).await;
                return Ok(MemoryDropOutcome::NotEligible(MemoryDropIneligible::Row(
                    refusal,
                )));
            }
            // The seal is gone, or the pin moved under it. In the second case
            // the seal is still this attempt's, so lift it rather than leave
            // the row sealed until it expires.
            CommitOutcome::Lost => self.release(db, sandbox_id, token).await,
            // Retention owns the earlier disk's bytes, so leave the prefix to
            // it; once it has deleted the row, a retry registers a fresh one.
            CommitOutcome::DiskRetiring => {
                self.release(db, sandbox_id, token).await;
                return Err(ControllerError::service_unavailable(
                    "an earlier drop's disk for this snapshot is still being deleted; retry the memory drop",
                ));
            }
        }
        self.release_lost_prefix(db, sandbox_id, &candidate, &plan, copied_stage)
            .await?;
        Err(ControllerError::service_unavailable(
            "the sandbox changed while its disk was being written; retry the memory drop",
        ))
    }

    /// Derive the destination prefix and enforce the endpoint policy for `candidate`.
    ///
    /// Every object request is signed with the controller's credentials and sent
    /// to the location's endpoint; `dest` is derived from `source`, so checking
    /// `source` covers both.
    fn plan_checked_copy(
        &self,
        sandbox_id: SandboxId,
        candidate: &MemoryDropCandidate,
        label: &str,
    ) -> Result<CopyPlan, MemoryDropIneligible> {
        let Some(plan) = CopyPlan::new(sandbox_id, candidate) else {
            tracing::warn!(
                %sandbox_id,
                snapshot_id = %candidate.full_snapshot_id,
                "{label} refused: the suspend artifact's location isn't a per-attempt prefix"
            );
            return Err(MemoryDropIneligible::UnsupportedLocation);
        };
        if let Some(refused) = self.refused_endpoint(plan.source.parsed()) {
            tracing::warn!(
                %sandbox_id,
                snapshot_id = %candidate.full_snapshot_id,
                reason = %refused.reason(),
                "{label} refused: the suspend artifact's location names an object-store \
                 endpoint that isn't allowed ({MEMORY_DROP_ALLOW_ENDPOINT_OVERRIDES_VAR}, \
                 {MEMORY_DROP_ALLOW_PLAINTEXT_ENDPOINTS_VAR})"
            );
            return Err(refused);
        }
        Ok(plan)
    }

    /// What an earlier drop of the same pin left under the disk ids, read
    /// after the seal so no other drop of this row is copying.
    ///
    /// Retention claims a disk (`ready` to `deleting`), deletes its prefix,
    /// and only then deletes its rows; the storage sweeper deletes an
    /// orphaned prefix before its row. So no row and no pending orphan means
    /// nothing is deleting the prefix, and nothing can start to: retention
    /// claims only a registered row, and a drop that lost this pin orphans
    /// the prefix only while the pin isn't held, under the fork-source lock
    /// the seal also took ([`Self::release_lost_prefix`]).
    async fn earlier_disk(&self, db: &Db, plan: &CopyPlan) -> Result<EarlierDisk, ControllerError> {
        let registered = pplx_space_snapshot_store::get(db, plan.disk_snapshot_id)
            .await
            .map_err(|error| match error {
                pplx_space_snapshot_store::GetSnapshotError::Database(db_err) => {
                    db_error("load an earlier drop's disk snapshot", &db_err)
                }
                other => ControllerError::internal(format!(
                    "failed to load an earlier drop's disk snapshot: {other}"
                )),
            })?;
        if let Some(registered) = registered {
            return Ok(if disk_usable(&registered) {
                EarlierDisk::Ready
            } else {
                EarlierDisk::Retiring
            });
        }
        let pending = pplx_space_snapshot_store::orphan_locations::orphan_pending(db, &plan.dest)
            .await
            .map_err(|error| db_error("check for an unswept disk prefix", &error))?;
        Ok(if pending {
            EarlierDisk::Retiring
        } else {
            EarlierDisk::None
        })
    }

    /// Copy the disk under a renewing seal. Returns its rootfs size and staged
    /// location token, or the outcome when the copy can't go ahead; every path
    /// but [`Copied::Written`] lifts or has lost the seal.
    async fn copy_disk(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        token: Uuid,
        candidate: &MemoryDropCandidate,
        plan: &CopyPlan,
    ) -> Result<Copied, ControllerError> {
        let disk_snapshot_id = plan.disk_snapshot_id;
        let staged_slot: Arc<Mutex<Option<StagedLocation>>> = Arc::new(Mutex::new(None));
        let staged_for_renew = Arc::clone(&staged_slot);
        let written = match self
            .renewing(
                write_disk(
                    Arc::clone(&self.objects),
                    db.clone(),
                    sandbox_id,
                    candidate.clone(),
                    plan.clone(),
                    Arc::clone(&staged_slot),
                ),
                move |ttl| {
                    let staged = Arc::clone(&staged_for_renew);
                    let db = db.clone();
                    async move {
                        let renewed = memory_drop::renew(&db, sandbox_id, token, ttl)
                            .await
                            .map_err(|error| db_error("renew the memory drop seal", &error))?;
                        if !renewed {
                            return Ok(false);
                        }
                        refresh_staged_on_renew(&db, disk_snapshot_id, &staged).await
                    }
                },
            )
            .await
        {
            Ok(written) => written,
            // A renewal failed in the database. The seal may still be this
            // attempt's, so lift it rather than leave it until it expires;
            // the row stays on its full pin, so the prefix stays for a retry.
            Err(error) => {
                self.release(db, sandbox_id, token).await;
                return Err(error);
            }
        };
        match written {
            Some(Ok(Ok(rootfs_size))) => {
                let stage = staged_slot
                    .lock()
                    .expect("staged slot")
                    .expect("write_disk stages destination before copying");
                Ok(Copied::Written {
                    rootfs_size: Some(rootfs_size),
                    stage,
                })
            }
            Some(Ok(Err(why))) => {
                self.release(db, sandbox_id, token).await;
                Ok(Copied::Outcome(MemoryDropOutcome::NotEligible(
                    MemoryDropIneligible::Metadata(why),
                )))
            }
            Some(Err(error)) => {
                // The row stays on its full pin, so a retry derives the same
                // disk prefix and re-stages it; if the pin moves later without
                // another drop claiming the stage, `expire_abandoned_staged_locations`
                // hands the staged prefix to the sweeper once its lease ages out.
                tracing::warn!(
                    %sandbox_id,
                    snapshot_id = %candidate.full_snapshot_id,
                    %error,
                    "memory drop failed: writing the disk artifact failed"
                );
                self.release(db, sandbox_id, token).await;
                Err(ControllerError::service_unavailable(format!(
                    "writing the disk artifact failed; retry: {error}"
                )))
            }
            // The seal or staged location was lost mid-copy: lift our seal if
            // we still hold `token` (for example after `renew` succeeded and
            // `refresh_staged_on_renew` saw the staged row gone), then retire
            // the prefix when the pin moved.
            None => {
                let stage = *staged_slot.lock().expect("staged slot");
                self.release(db, sandbox_id, token).await;
                self.release_lost_prefix(db, sandbox_id, candidate, plan, stage)
                    .await?;
                Err(ControllerError::service_unavailable(
                    "the memory drop lost its seal or staged disk prefix while its disk was being written; retry",
                ))
            }
        }
    }

    /// Seal the row with `token`, under the fork-source lock and the row
    /// lock, and commit the seal. Returns the candidate to copy, or the
    /// outcome when the row can't be sealed.
    ///
    /// The fork-source lock comes first, then the row lock, the order a
    /// delete takes them in (`begin_delete_against_active_fork`). A fork
    /// queued or running copies the full artifact, memory included, so the
    /// drop refuses rather than race it.
    async fn seal(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        token: Uuid,
    ) -> Result<Sealed, ControllerError> {
        let mut tx = db
            .begin()
            .await
            .map_err(|error| db_error("begin the memory drop seal", &error))?;
        lock_fork_source_lifecycle(&mut tx, sandbox_id)
            .await
            .map_err(|error| db_error("lock the fork source lifecycle", &error))?;
        if active_fork_source_operation_exists(&mut tx, sandbox_id)
            .await
            .map_err(|error| db_error("check for an active fork", &error))?
        {
            // `tx` is dropped unwritten on return, which rolls it back and
            // releases its transaction-scoped locks.
            return Ok(Sealed::Outcome(MemoryDropOutcome::NotEligible(
                MemoryDropIneligible::ForkActive,
            )));
        }
        let sealed = memory_drop::seal(&mut tx, sandbox_id, token, self.seal.ttl)
            .await
            .map_err(|error| db_error("seal the sandbox", &error))?;
        let Some(candidate) = sealed else {
            drop(tx);
            return match memory_drop::refusal(db, sandbox_id)
                .await
                .map_err(|error| db_error("read the memory drop eligibility", &error))?
            {
                Some(MemoryDropRefusal::AlreadyDropped) => {
                    Ok(Sealed::Outcome(MemoryDropOutcome::AlreadyDropped))
                }
                // Another attempt is copying, or died mid-copy and its seal
                // hasn't expired yet.
                Some(MemoryDropRefusal::Sealed) => Err(ControllerError::service_unavailable(
                    "another memory drop of the sandbox is in progress; retry",
                )),
                Some(refusal) => Ok(Sealed::Outcome(MemoryDropOutcome::NotEligible(
                    MemoryDropIneligible::Row(refusal),
                ))),
                // It became eligible between the two reads.
                None => Err(ControllerError::service_unavailable(
                    "the sandbox changed while its memory drop was being checked; retry",
                )),
            };
        };
        tx.commit()
            .await
            .map_err(|error| db_error("commit the memory drop seal", &error))?;
        Ok(Sealed::Candidate(candidate))
    }

    /// Run `work` on a spawned task while calling `renew(ttl)` every
    /// `renew_every`. Returns `work`'s output, or `None` when a renewal finds
    /// the seal, lease or staged location gone; on `None` or renewal error the
    /// spawned task is aborted and joined before returning so no in-flight S3
    /// copy or metadata write outlives stage retirement.
    async fn renewing<T, R>(
        &self,
        work: impl Future<Output = T> + Send + 'static,
        mut renew: impl FnMut(Duration) -> R,
    ) -> Result<Option<T>, ControllerError>
    where
        T: Send + 'static,
        R: Future<Output = Result<bool, ControllerError>>,
    {
        struct AbortOnDrop(tokio::task::AbortHandle);
        impl Drop for AbortOnDrop {
            fn drop(&mut self) {
                self.0.abort();
            }
        }

        let mut task = tokio::spawn(work);
        let _abort_on_drop = AbortOnDrop(task.abort_handle());
        let mut renewals = tokio::time::interval(self.seal.renew_every);
        renewals.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // The first tick completes at once; the seal or lease was just taken.
        renewals.tick().await;
        loop {
            tokio::select! {
                joined = &mut task => {
                    return joined.map(Some).map_err(|error| {
                        ControllerError::internal(format!(
                            "memory drop copy task failed: {error}"
                        ))
                    });
                }
                _ = renewals.tick() => {
                    match renew(self.seal.ttl).await {
                        Ok(true) => {}
                        Ok(false) => {
                            task.abort();
                            let _ = (&mut task).await;
                            return Ok(None);
                        }
                        Err(error) => {
                            task.abort();
                            let _ = (&mut task).await;
                            return Err(error);
                        }
                    }
                }
            }
        }
    }

    /// Lift the seal after a refusal or a failed copy. Best effort: a seal
    /// that can't be lifted expires after its TTL, and a retry takes it over.
    async fn release(&self, db: &Db, sandbox_id: SandboxId, token: Uuid) {
        if let Err(error) = memory_drop::release(db, sandbox_id, token).await {
            tracing::warn!(
                %sandbox_id,
                %error,
                "memory drop: lifting the seal failed; it lapses when it expires"
            );
        }
    }

    /// Register the disk snapshot, re-pin the row to it and lift the seal, if
    /// the row still holds the seal's `token` and `candidate`'s pin and no
    /// fork depends on the full artifact. Anything but
    /// [`CommitOutcome::Committed`] rolls everything back.
    ///
    /// The fork check repeats the seal's for a release that predates the
    /// seal: its fork admission doesn't refuse a sealed row, so it can queue a
    /// fork after the seal was taken.
    ///
    /// Right after the fork-source lock, it locks the row against snapshot
    /// registration ([`memory_drop::hold_snapshot_registration`]), so a full
    /// snapshot of another artifact can't register between the
    /// retained-snapshot check and `COMMIT`.
    ///
    /// The disk checks run under the fork-source lock, which retention's
    /// claim and [`Self::release_lost_prefix`] also take, so neither can
    /// land between them and the re-pin. With [`CommitDisk::Reused`], the disk an earlier
    /// drop registered must still be `ready` with an attached location: if
    /// retention deleted it after [`Self::earlier_disk`] read it, inserting
    /// would register a fresh row over a prefix with no objects. Either way,
    /// a prefix handed to the storage sweeper isn't published.
    async fn commit(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        token: Uuid,
        candidate: &MemoryDropCandidate,
        plan: &CopyPlan,
        disk: CommitDisk,
    ) -> Result<CommitOutcome, ControllerError> {
        let mut tx = db
            .begin()
            .await
            .map_err(|error| db_error("begin the memory drop", &error))?;
        if let Some(outcome) =
            prepare_commit_disk(&mut tx, sandbox_id, candidate, plan, disk).await?
        {
            tx.rollback()
                .await
                .map_err(|error| db_error("roll back the memory drop", &error))?;
            return Ok(outcome);
        }
        self.repin(tx, sandbox_id, token, candidate, plan).await
    }

    /// Re-pin the row to the disk and lift the seal in `tx`, then commit it,
    /// if the row still holds the seal's `token` and `candidate`'s pin.
    async fn repin(
        &self,
        mut tx: Tx<'_>,
        sandbox_id: SandboxId,
        token: Uuid,
        candidate: &MemoryDropCandidate,
        plan: &CopyPlan,
    ) -> Result<CommitOutcome, ControllerError> {
        if !memory_drop::commit(&mut tx, sandbox_id, token, candidate, plan.disk_artifact_id)
            .await
            .map_err(|error| db_error("re-pin the sandbox", &error))?
        {
            tx.rollback()
                .await
                .map_err(|error| db_error("roll back the lost memory drop", &error))?;
            return Ok(CommitOutcome::Lost);
        }
        finish_repin(tx, sandbox_id, candidate, "memory drop").await
    }

    /// After a lost commit, give the disk prefix to the storage sweeper unless
    /// another attempt may still use it.
    ///
    /// Two cases keep it. While the row is still pinned to the same artifact,
    /// a later attempt derives the same prefix and copies into it again. And
    /// a concurrent attempt that won registered a snapshot row for it, which
    /// [`pplx_space_snapshot_store::orphan_locations::orphan_staged_or_unowned_location`]
    /// and [`pplx_space_snapshot_store::orphan_locations::orphan_unowned_location`]
    /// check in the same statement that registers the orphan.
    ///
    /// Both checks and the orphan's insert run in one transaction under the
    /// fork-source lock, which a drop's seal and commit also take. Another
    /// drop copies into this prefix only under a seal on this pin, so either
    /// it sealed first and the pin reads as held here, or this orphan commits
    /// first and that drop's [`Self::earlier_disk`] and commit both see it
    /// pending and stop rather than publish bytes the sweeper will delete.
    /// That holds while the other drop's seal is live: once a seal lapses,
    /// its drop's next renewal or its commit refuses anyway, so nothing it
    /// copied is published.
    async fn release_lost_prefix(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        candidate: &MemoryDropCandidate,
        plan: &CopyPlan,
        stage: Option<StagedLocation>,
    ) -> Result<(), ControllerError> {
        let mut tx = db
            .begin()
            .await
            .map_err(|error| db_error("begin the disk prefix release", &error))?;
        lock_fork_source_lifecycle(&mut tx, sandbox_id)
            .await
            .map_err(|error| db_error("lock the fork source lifecycle", &error))?;
        let pin_held = memory_drop::pin_held(&mut tx, sandbox_id, candidate)
            .await
            .map_err(|error| db_error("re-read the pin", &error))?;
        if pin_held {
            return Ok(());
        }
        if let Some(stage) = stage {
            pplx_space_snapshot_store::orphan_locations::orphan_staged_or_unowned_location(
                &mut tx,
                plan.disk_snapshot_id,
                &plan.dest,
                candidate.org_id,
                stage,
            )
            .await
            .map_err(|error| db_error("hand the staged disk prefix to the sweeper", &error))?;
        } else {
            pplx_space_snapshot_store::orphan_locations::orphan_unowned_location(
                &mut tx,
                plan.disk_snapshot_id,
                &plan.dest,
                candidate.org_id,
            )
            .await
            .map_err(|error| db_error("hand the disk prefix to the sweeper", &error))?;
        }
        tx.commit()
            .await
            .map_err(|error| db_error("commit the disk prefix release", &error))?;
        Ok(())
    }
}

/// Stage the destination prefix in `snapshot_storage_locations`, copy the
/// rootfs into it, and write `metadata.json` last as the publication marker.
/// Returns the rootfs's logical size, or `Ok(Err(why))` when the full
/// artifact's metadata can't project to a disk.
async fn write_disk(
    objects: Arc<dyn MemoryDropObjects>,
    db: Db,
    sandbox_id: SandboxId,
    candidate: MemoryDropCandidate,
    plan: CopyPlan,
    staged_slot: Arc<Mutex<Option<StagedLocation>>>,
) -> Result<Result<u64, &'static str>, MemoryDropObjectsError> {
    let metadata = objects
        .read(plan.source.parsed(), SnapshotFile::Metadata)
        .await?;
    let projection =
        match project_disk_metadata(&metadata, sandbox_id, &candidate, plan.disk_artifact_id) {
            Ok(projection) => projection,
            Err(reason) => {
                tracing::warn!(
                    %sandbox_id,
                    snapshot_id = %candidate.full_snapshot_id,
                    reason,
                    "memory drop refused: the suspend artifact's metadata can't project to a disk"
                );
                return Ok(Err(reason));
            }
        };
    let stored = objects
        .head(plan.source.parsed(), projection.rootfs)
        .await?
        .ok_or_else(|| {
            MemoryDropObjectsError(format!("no {} object", projection.rootfs.file_name()))
        })?;
    let stage = pplx_space_snapshot_store::orphan_locations::stage_unowned_location(
        &db,
        plan.disk_snapshot_id,
        &plan.dest,
        candidate.org_id,
    )
    .await
    .map_err(|error| MemoryDropObjectsError(format!("failed to stage disk location: {error}")))?
    .ok_or_else(|| {
        MemoryDropObjectsError("destination prefix is already owned or pending sweep".to_string())
    })?;
    *staged_slot.lock().expect("staged slot") = Some(stage);
    objects
        .copy(
            plan.source.parsed(),
            plan.dest.parsed(),
            projection.rootfs,
            &stored,
        )
        .await?;
    objects
        .write(
            plan.dest.parsed(),
            SnapshotFile::Metadata,
            // Moved, not cloned: `projection` isn't used for its bytes again,
            // only for the `Copy` size read after this.
            projection.metadata,
        )
        .await?;
    Ok(Ok(projection.rootfs_size))
}

/// Refresh the staged destination prefix on each seal or lease renewal tick so
/// `expire_abandoned_staged_locations` never sweeps a live long-running copy,
/// and return `Ok(false)` to abort the copy if another writer retired or
/// replaced the stage.
async fn refresh_staged_on_renew(
    db: &Db,
    disk_snapshot_id: SnapshotId,
    staged_slot: &Mutex<Option<StagedLocation>>,
) -> Result<bool, ControllerError> {
    let current = *staged_slot.lock().expect("staged slot");
    let Some(stage) = current else {
        return Ok(true);
    };
    match pplx_space_snapshot_store::orphan_locations::refresh_staged_unowned_location(
        db,
        disk_snapshot_id,
        stage,
    )
    .await
    .map_err(|error| db_error("refresh the staged disk prefix", &error))?
    {
        Some(next) => {
            *staged_slot.lock().expect("staged slot") = Some(next);
            Ok(true)
        }
        None => {
            *staged_slot.lock().expect("staged slot") = None;
            Ok(false)
        }
    }
}

/// Shared commit pre-checks and disk-snapshot registration under `tx`: locks
/// the fork-source lifecycle, checks for an active fork, holds snapshot
/// registration, verifies the prefix isn't pending sweep, and ensures a usable
/// disk `snapshots` row exists. Returns `Some(outcome)` when the commit must
/// stop before re-pinning, or `None` when the caller should proceed to re-pin.
async fn prepare_commit_disk(
    tx: &mut Tx<'_>,
    sandbox_id: SandboxId,
    candidate: &MemoryDropCandidate,
    plan: &CopyPlan,
    disk: CommitDisk,
) -> Result<Option<CommitOutcome>, ControllerError> {
    lock_fork_source_lifecycle(&mut *tx, sandbox_id)
        .await
        .map_err(|error| db_error("lock the fork source lifecycle", &error))?;
    if active_fork_source_operation_exists(&mut *tx, sandbox_id)
        .await
        .map_err(|error| db_error("check for an active fork", &error))?
    {
        return Ok(Some(CommitOutcome::ForkActive));
    }
    memory_drop::hold_snapshot_registration(&mut *tx, sandbox_id)
        .await
        .map_err(|error| db_error("hold snapshot registration", &error))?;
    if pplx_space_snapshot_store::orphan_locations::orphan_pending(&mut *tx, &plan.dest)
        .await
        .map_err(|error| db_error("check for an unswept disk prefix", &error))?
    {
        return Ok(Some(CommitOutcome::DiskRetiring));
    }
    let (rootfs_size, stage) = match disk {
        CommitDisk::Copied { rootfs_size, stage } => (rootfs_size, stage),
        CommitDisk::Reused => {
            let earlier = pplx_space_snapshot_store::get(&mut *tx, plan.disk_snapshot_id)
                .await
                .map_err(|error| match error {
                    pplx_space_snapshot_store::GetSnapshotError::Database(db_err) => {
                        db_error("load an earlier drop's disk snapshot", &db_err)
                    }
                    other => ControllerError::internal(format!(
                        "failed to load an earlier drop's disk snapshot: {other}"
                    )),
                })?;
            return Ok(
                (!earlier.as_ref().is_some_and(disk_usable)).then_some(CommitOutcome::DiskRetiring)
            );
        }
    };
    if !insert_disk_snapshot(tx, sandbox_id, candidate, plan, rootfs_size, stage).await? {
        return Ok(Some(CommitOutcome::DiskRetiring));
    }
    Ok(None)
}

async fn insert_disk_snapshot(
    tx: &mut Tx<'_>,
    sandbox_id: SandboxId,
    candidate: &MemoryDropCandidate,
    plan: &CopyPlan,
    rootfs_size: Option<u64>,
    stage: StagedLocation,
) -> Result<bool, ControllerError> {
    let full = pplx_space_snapshot_store::get(&mut *tx, candidate.full_snapshot_id)
        .await
        .map_err(|error| match error {
            pplx_space_snapshot_store::GetSnapshotError::Database(db_err) => {
                db_error("load the suspend snapshot", &db_err)
            }
            other => {
                ControllerError::internal(format!("failed to load the suspend snapshot: {other}"))
            }
        })?
        .ok_or_else(|| {
            ControllerError::internal("the pinned suspend snapshot disappeared".to_string())
        })?;
    let artifact = SnapshotArtifact::new(
        Some(plan.disk_artifact_id),
        ArtifactKind::Disk,
        ArtifactOrigin::Stop,
        None,
    )
    .map_err(|error| ControllerError::internal(format!("disk artifact identity: {error}")))?;
    let mut snapshot = NewSnapshot::new(
        plan.disk_snapshot_id,
        sandbox_id,
        SnapshotKind::Disk,
        SnapshotState::Ready,
        candidate.org_id,
        plan.dest.clone(),
    )
    .with_staged_location(stage)
    .with_resources(full.vcpu(), full.memory_mib())
    .with_size_bytes(rootfs_size.and_then(|size| i64::try_from(size).ok()))
    .with_template(full.template_id().cloned(), full.content_hash().cloned())
    .with_artifact(artifact)
    .with_generation(full.generation())
    // The bytes are the full snapshot's, so the row orders with it.
    .with_timestamp(full.timestamp())
    // The control plane wrote this disk, not a node: no node holds a local
    // copy of it.
    .written_off_node();
    if let Some(execution) = full.execution_metadata() {
        // A disk carries no vCPU state, so no capture CPU constrains where
        // it boots.
        snapshot = snapshot.with_execution_metadata(execution.clone().with_host_cpu(None));
    }
    match pplx_space_snapshot_store::insert(&mut *tx, &snapshot).await {
        Ok((registered, _)) => Ok(disk_usable(&registered)),
        Err(
            InsertSnapshotError::LocationOrphaned { .. }
            | InsertSnapshotError::StorageLocationConflict { .. },
        ) => Ok(false),
        Err(
            InsertSnapshotError::Database(db_err)
            | InsertSnapshotError::Load {
                source: pplx_space_snapshot_store::GetSnapshotError::Database(db_err),
                ..
            },
        ) => Err(db_error("register the disk snapshot", &db_err)),
        Err(error) => Err(ControllerError::internal(format!(
            "failed to register the disk snapshot: {error}"
        ))),
    }
}

/// Verify the retained full snapshot still outranks every other full snapshot
/// of `sandbox_id` and commit `tx` after the caller's re-pin `UPDATE` matched.
async fn finish_repin(
    mut tx: Tx<'_>,
    sandbox_id: SandboxId,
    candidate: &MemoryDropCandidate,
    label: &str,
) -> Result<CommitOutcome, ControllerError> {
    // A backup may have registered during the copy. A newer one of the same
    // pin is the snapshot retention keeps, so report it; a newer one of
    // another artifact would outrank the retained artifact once the row is on
    // its disk, so roll back and refuse, as eligibility would.
    let retained_snapshot_id = match memory_drop::retained_full_snapshot(
        &mut tx,
        sandbox_id,
        candidate.pinned_artifact_id,
    )
    .await
    .map_err(|error| db_error("read the retained full snapshot", &error))?
    {
        Ok(id) => id,
        Err(refusal) => {
            tx.rollback()
                .await
                .map_err(|error| db_error(&format!("roll back the {label}"), &error))?;
            return Ok(CommitOutcome::Refused(refusal));
        }
    };
    tx.commit()
        .await
        .map_err(|error| db_error(&format!("commit the {label}"), &error))?;
    Ok(CommitOutcome::Committed {
        retained_snapshot_id,
    })
}

/// What [`MemoryDrop::seal`] decided.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Sealed {
    /// The row is sealed; copy this.
    Candidate(MemoryDropCandidate),
    /// The row wasn't sealed, and this is the drop's answer.
    Outcome(MemoryDropOutcome),
}

/// What [`MemoryDrop::commit`] decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommitOutcome {
    /// The row is pinned to the disk; `retained_snapshot_id` is the newest
    /// ready full snapshot of the artifact it was pinned to, and the
    /// sandbox's newest full snapshot.
    Committed { retained_snapshot_id: SnapshotId },
    /// The commit rolled back: the pinned artifact is no longer the newest
    /// full snapshot retention keeps, or no ready copy of it is left.
    Refused(MemoryDropRefusal),
    /// The row lost the seal or moved off the pin since it was sealed.
    Lost,
    /// A fork of the sandbox is queued or running.
    ForkActive,
    /// The disk prefix is being deleted: an earlier drop of the same pin
    /// registered this disk and it's no longer `ready`, its location was
    /// given to the sweeper, or it's gone; or an orphan for the prefix is
    /// pending.
    DiskRetiring,
}

/// What an earlier drop of the same pin left under the disk ids
/// ([`MemoryDrop::earlier_disk`]).
enum EarlierDisk {
    /// No row and no orphan: the drop copies.
    None,
    /// A `ready` disk with an attached location. Its bytes are complete, so
    /// the drop re-pins to it without copying.
    Ready,
    /// Retention or the storage sweeper is deleting the prefix.
    Retiring,
}

/// Where the disk [`MemoryDrop::commit`] pins came from.
#[derive(Clone, Copy)]
enum CommitDisk {
    /// This drop copied it under `stage`, with the rootfs's logical size when
    /// known; the commit registers it.
    Copied {
        rootfs_size: Option<u64>,
        stage: StagedLocation,
    },
    /// An earlier drop of the same pin registered it; the commit re-checks
    /// that it's still usable.
    Reused,
}

impl CommitDisk {
    fn copied_stage(self) -> Option<StagedLocation> {
        match self {
            Self::Copied { stage, .. } => Some(stage),
            Self::Reused => None,
        }
    }
}

/// Whether an earlier drop's disk row is `ready` with an attached location,
/// so its bytes are complete and nothing is deleting them.
fn disk_usable(disk: &pplx_space_snapshot_store::SnapshotRecord) -> bool {
    disk.state().is_ready()
        && disk
            .storage_location()
            .is_some_and(|location| location.orphaned_at().is_none())
}

/// The result of [`MemoryDrop::copy_disk`].
enum Copied {
    /// The disk's bytes are in place under `stage`, with the rootfs's logical
    /// size when known.
    Written {
        rootfs_size: Option<u64>,
        stage: StagedLocation,
    },
    /// The drop ends here with this outcome.
    Outcome(MemoryDropOutcome),
}

/// Where the copy reads and writes, and the ids it registers.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CopyPlan {
    source: ExactStorageUri,
    dest: ExactStorageUri,
    disk_snapshot_id: SnapshotId,
    disk_artifact_id: LocalArtifactId,
}

impl CopyPlan {
    /// `None` when the candidate's location isn't the
    /// `.../<sandbox_id>/<snapshot_id>` prefix a node uploads each attempt
    /// under. The destination swaps the last segment for the disk snapshot
    /// id, so a location of any other shape could address another artifact.
    fn new(sandbox_id: SandboxId, candidate: &MemoryDropCandidate) -> Option<Self> {
        let source = ExactStorageUri::parse(&candidate.storage_connection_string).ok()?;
        let attempt_suffix = format!("{sandbox_id}/{}", candidate.full_snapshot_id);
        let key_prefix = source.parsed().key_prefix.as_str();
        let parent = if key_prefix == attempt_suffix {
            ""
        } else {
            key_prefix.strip_suffix(&format!("/{attempt_suffix}"))?
        };
        let disk_snapshot_id = SnapshotId::from_uuid(derived_id(candidate, b"snapshot"));
        let disk_artifact_id = LocalArtifactId::from_uuid(derived_id(candidate, b"artifact"));
        let disk_suffix = format!("{sandbox_id}/{disk_snapshot_id}");
        let mut dest = source.parsed().clone();
        dest.key_prefix = if parent.is_empty() {
            disk_suffix
        } else {
            format!("{parent}/{disk_suffix}")
        };
        let dest = ExactStorageUri::parse(&dest.to_string()).ok()?;
        Some(Self {
            source,
            dest,
            disk_snapshot_id,
            disk_artifact_id,
        })
    }
}

/// A UUID that only drops of this candidate's pinned artifact derive:
/// version 5, namespaced by the pinned artifact id, named by `kind`.
///
/// A pin is dropped at most once: a committed drop moves the pin to the
/// disk, and nothing pins that full artifact again but an operator pointing
/// the row back at it, after which a second drop finds the same ids already
/// registered and reuses them. Not by the full snapshot id: a retried backup
/// of the pinned artifact mints a new snapshot row, and an attempt that read
/// the older row would otherwise leave its copy under a prefix no later
/// attempt derives. Every backup of one pin carries that one artifact's
/// rootfs, so two attempts copying into one prefix write the same disk.
fn derived_id(candidate: &MemoryDropCandidate, kind: &[u8]) -> Uuid {
    let mut name = b"memory-drop/".to_vec();
    name.extend_from_slice(kind);
    Uuid::new_v5(&candidate.pinned_artifact_id.as_uuid(), &name)
}

/// The disk artifact's `metadata.json` and the rootfs object it describes.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DiskProjection {
    metadata: Vec<u8>,
    rootfs: SnapshotFile,
    rootfs_size: u64,
}

/// Project the full artifact's `metadata.json` onto the disk artifact, the
/// way a fork projects a disk: same rootfs and environment, `disk` `stop`
/// identity, sizes of the rootfs alone, and nothing that names the full
/// artifact's node-local bundle. Fields this doesn't know are kept.
///
/// `Err` names why the artifact can't be projected; the drop then refuses.
fn project_disk_metadata(
    bytes: &[u8],
    sandbox_id: SandboxId,
    candidate: &MemoryDropCandidate,
    disk_artifact_id: LocalArtifactId,
) -> Result<DiskProjection, &'static str> {
    let mut metadata: Value = serde_json::from_slice(bytes).map_err(|_| "not JSON")?;
    let object = metadata.as_object_mut().ok_or("not a JSON object")?;
    if !matches!(
        object.get("version").and_then(Value::as_u64),
        Some(SNAPSHOT_METADATA_VERSION | LEGACY_NORMALIZED_SNAPSHOT_METADATA_VERSION)
    ) {
        return Err("unsupported metadata version");
    }
    if object.get("sandbox_id").and_then(Value::as_str) != Some(sandbox_id.to_string().as_str()) {
        return Err("metadata names another sandbox");
    }
    if object.get("encrypted").and_then(Value::as_bool) == Some(true) {
        return Err("encrypted artifact");
    }
    if object.get("artifact_kind").and_then(Value::as_str) != Some(ArtifactKind::Full.as_str()) {
        return Err("not a full artifact");
    }
    let pinned = object
        .get("local_artifact_id")
        .and_then(Value::as_str)
        .and_then(|id| Uuid::parse_str(id).ok());
    if pinned != Some(candidate.pinned_artifact_id.as_uuid()) {
        return Err("metadata names another local artifact");
    }
    let rootfs_size = object
        .get("rootfs_size_bytes")
        .and_then(Value::as_u64)
        .ok_or("rootfs size unknown")?;
    let rootfs = match object.get("rootfs_diff_format") {
        None | Some(Value::Null) => SnapshotFile::Rootfs,
        Some(Value::String(format)) if format == ROOTFS_DIFF_FORMAT_BTRFS_SEND_V1 => {
            SnapshotFile::RootfsBtrfsSend
        }
        Some(_) => return Err("unknown rootfs format"),
    };
    let execution: SnapshotExecutionMetadata = object
        .get("execution")
        .cloned()
        .map(serde_json::from_value)
        .ok_or("no execution metadata")?
        .map_err(|_| "invalid execution metadata")?;
    let execution = serde_json::to_value(execution.with_host_cpu(None))
        .map_err(|_| "invalid execution metadata")?;

    object.insert("version".to_string(), SNAPSHOT_METADATA_VERSION.into());
    object.insert("execution".to_string(), execution);
    object.insert("size_bytes".to_string(), rootfs_size.into());
    object.insert(
        "artifact_kind".to_string(),
        ArtifactKind::Disk.as_str().into(),
    );
    object.insert(
        "artifact_origin".to_string(),
        ArtifactOrigin::Stop.as_str().into(),
    );
    object.insert(
        "local_artifact_id".to_string(),
        disk_artifact_id.to_string().into(),
    );
    // The disk has the stream, never the full artifact's node-local bundle.
    object.remove("rootfs_send_source_id");
    object.remove("artifact_snapshot_name");
    let metadata = serde_json::to_vec_pretty(&metadata).map_err(|_| "unserializable")?;
    Ok(DiskProjection {
        metadata,
        rootfs,
        rootfs_size,
    })
}

/// Whether a queued or running fork of the sandbox may read its full
/// artifact, for [`MemoryDrop::eligibility`]; the seal checks again under the
/// lock.
async fn fork_active(db: &Db, sandbox_id: SandboxId) -> Result<bool, ControllerError> {
    let mut tx = db
        .begin()
        .await
        .map_err(|error| db_error("begin the memory drop fork check", &error))?;
    lock_fork_source_lifecycle(&mut tx, sandbox_id)
        .await
        .map_err(|error| db_error("lock the fork source lifecycle", &error))?;
    // `tx` is dropped unwritten at the end of this function, which rolls it
    // back and releases the transaction-scoped advisory lock.
    active_fork_source_operation_exists(&mut tx, sandbox_id)
        .await
        .map_err(|error| db_error("check for an active fork", &error))
}

fn db_error(what: &str, error: &impl crate::controllers::DbErrorLike) -> ControllerError {
    crate::controllers::db_contention_error(&format!("failed to {what}"), error)
}

#[cfg(test)]
mod restore_tests;
#[cfg(test)]
mod tests;
