//! [`SandboxProvisioning`]: what the operation executors need from the api's
//! sandbox controller, which are the creates and the update with the
//! federated grant they record, and the lifecycle controller it holds. The
//! api implements it for its `SandboxController` with one-line forwards, so
//! the executors reach the controller through this trait and never name it.
//!
//! Beside it are what its methods take and the rules both sides apply:
//!
//! - the controller's inputs, [`CreateSandboxRequest`] with its
//!   [`FileChangeTrackingRequest`] and [`UpdateSandboxRequest`] with its
//!   [`SandboxNetworkPolicyPatch`];
//! - the create contexts, [`FederatedSandboxCreateContext`] and
//!   [`RestoreForkDiskAsNewContext`];
//! - the reads and the ownership guard that the executors share with the
//!   api's controller: [`load_egress_profiles`] (also its update path),
//!   [`sandbox_matches_federated_owner`] (also its owner-scope check) and
//!   [`org_byok_enabled`] (also its create path).
//!
//! The api re-exports the types at their old paths.

use std::collections::BTreeMap;

use pplx_space_accounts::{OrgId, SandboxOwnerSource};
use pplx_space_accounts_store::User;
use pplx_space_auto_lifecycle::{AutoLifecyclePolicy, SandboxAutoLifecyclePatch};
use pplx_space_federated_identity_resolver::{FederatedOwner, FederatedServiceGrant};
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_net_egress_profiles::EgressProfileSelection;
use pplx_space_node_model::NodePoolName;
use pplx_space_postgres_pool::Db;
use pplx_space_public_api::OperationId;
use pplx_space_sandbox_lifecycle::controller::LifecycleController;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::SandboxMetadata;
use pplx_space_sandbox_store::direct::sandbox_listing::Sandbox;
use pplx_space_substrate::controller_error::{ControllerError, db_contention_error};
use pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity;
use pplx_space_substrate::{ActivationClient, AdmittedPoolClaim, SnapshotRef};
use pplx_space_template_model::TemplateReference;
use serde::Deserialize;

/// The sandbox controller calls the operation executors make, and the
/// lifecycle controller it holds, which serves the rest. The create executor
/// reads the lifecycle the creates answer, the one field of the controller's
/// response an executor reads.
#[async_trait::async_trait]
pub trait SandboxProvisioning: Send + Sync {
    /// The controller's lifecycle controller, so an executor's lifecycle
    /// calls and its creates share one feature-flag client and substrate.
    fn lifecycle(&self) -> &LifecycleController;

    /// Create under the planned `sandbox_id`, pinned.
    async fn create_with_sandbox_id(
        &self,
        db: &Db,
        actor: &User,
        req: &CreateSandboxRequest,
        metric_identity: SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        federated: FederatedSandboxCreateContext<'_>,
    ) -> Result<Option<String>, ControllerError>;

    /// Create under `sandbox_id`, the warm-pool slot `admitted` claimed when
    /// the create was admitted.
    // `create_with_sandbox_id`'s arguments plus the admitted claim.
    #[allow(clippy::too_many_arguments)]
    async fn create_with_admitted_pool_claim(
        &self,
        db: &Db,
        actor: &User,
        req: &CreateSandboxRequest,
        metric_identity: SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        admitted: AdmittedPoolClaim,
        federated: FederatedSandboxCreateContext<'_>,
    ) -> Result<Option<String>, ControllerError>;

    /// Create a fork target from the fork's copied disk.
    async fn restore_fork_disk_as_new(
        &self,
        db: &Db,
        actor: &User,
        req: &CreateSandboxRequest,
        metric_identity: SandboxApiMetricIdentity,
        restore: RestoreForkDiskAsNewContext<'_>,
    ) -> Result<(), ControllerError>;

    /// Apply `req` to the sandbox; answers the network policy generation it
    /// wrote, if it wrote one.
    async fn update(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        id: SandboxId,
        req: UpdateSandboxRequest,
        expected_network_policy_generation: Option<u64>,
    ) -> Result<Option<u64>, ControllerError>;

    /// Record the federated owner's service grant on an existing sandbox.
    async fn upsert_federated_service_grant(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        owner: &FederatedOwner,
        grant: &FederatedServiceGrant,
    ) -> Result<(), ControllerError>;
}

/// The sandbox's persisted egress-profile selection.
pub async fn load_egress_profiles(
    db: &Db,
    sandbox_id: SandboxId,
) -> Result<EgressProfileSelection, ControllerError> {
    let value = pplx_space_sandbox_store::egress_profiles(db, sandbox_id)
        .await
        .map_err(|error| {
            let pplx_space_sandbox_store::SandboxStoreError::Database(error) = error;
            db_contention_error("failed to read sandbox egress profiles", &error)
        })?
        .ok_or_else(|| ControllerError::not_found("sandbox egress profiles not found"))?;
    EgressProfileSelection::from_persisted(value).map_err(|error| {
        ControllerError::internal(format!("invalid persisted egress profiles: {error}"))
    })
}

/// Strict native identity matching intentionally excludes the ECW legacy bridge.
pub fn sandbox_matches_federated_owner(sandbox: &Sandbox, owner: &FederatedOwner) -> bool {
    sandbox.owner_source == SandboxOwnerSource::FederatedIdentity
        && sandbox.upstream_issuer.as_deref() == Some(owner.issuer.as_str())
        && sandbox.upstream_org_id.as_deref() == Some(owner.org_id.as_str())
        && sandbox.upstream_subject_id.as_deref() == Some(owner.subject_id.as_str())
}

/// Whether the owner org has BYOK (per-sandbox volume encryption) enabled.
/// BYOK sandboxes must cold-create with an encrypted rootfs, so they bypass the
/// warm pool.
/// A missing org row defaults to `false` (pool-eligible); the create's own
/// owner resolution is the authority on whether the org exists.
pub async fn org_byok_enabled(db: &Db, org_id: OrgId) -> Result<bool, ControllerError> {
    let enabled = pplx_space_accounts_store::organizations::organization_byok_enabled(db, org_id)
        .await
        .map_err(|err| db_contention_error("failed to read org BYOK flag", &err))?;
    Ok(enabled.unwrap_or(false))
}

/// The api `SandboxController`'s create input. The api's ECW create
/// translation and this crate's create and fork executors build it
/// ([`public_sandbox_operations::controller_create_request`] and the fork
/// executor's target request); it is never parsed from an HTTP body.
///
/// [`public_sandbox_operations::controller_create_request`]: crate::public_sandbox_operations::controller_create_request
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateSandboxRequest {
    pub name: Option<String>,
    pub template: Option<TemplateReference>,
    pub runtime: Option<String>,
    #[serde(default)]
    pub boot_mode: Option<String>, // "cold", "snapshot", "pool" (default: unspecified = fallthrough)
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub metadata: SandboxMetadata,
    #[serde(default)]
    pub vcpu: Option<u32>,
    #[serde(default)]
    pub memory_mib: Option<u32>,
    #[serde(default)]
    pub disk_mib: Option<u32>,
    #[serde(default)]
    pub file_changes: Option<FileChangeTrackingRequest>,
    #[serde(default)]
    pub auto_lifecycle: Option<AutoLifecyclePolicy>,
    #[serde(default)]
    pub wait_until_ready: bool,
    /// How long a `wait_until_ready` create on the Kubernetes substrate waits
    /// for its guest to answer before it returns the sandbox started but not
    /// yet command-ready, at most the substrate's own bound
    /// (`SPACE_CREATE_COMMAND_READY_TIMEOUT_SECS`). `None` waits that bound.
    /// Set by the caller; never read from a request body.
    #[serde(skip)]
    pub command_ready_wait: Option<std::time::Duration>,
    #[serde(default)]
    pub network_policy: Option<NetworkPolicyV1>,
    /// Internal-only: pin this sandbox to a named isolation node pool at create
    /// time. Honored only when `SPACE_ALLOW_SANDBOX_PLACEMENT` is on; set only
    /// via the admin surface. Not exposed on the public or ECW/E2B surfaces.
    #[serde(default)]
    pub node_pool: Option<NodePoolName>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileChangeTrackingRequest {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub roots: Vec<String>,
    #[serde(default)]
    pub include_globs: Vec<String>,
    #[serde(default)]
    pub exclude_globs: Vec<String>,
    #[serde(default)]
    pub use_default_excludes: Option<bool>,
}

fn default_true() -> bool {
    true
}

/// The api `SandboxController`'s update input. This crate's update executor
/// builds it from the public request (`controller_update_request`); it is
/// never parsed from an HTTP body.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateSandboxRequest {
    #[serde(default)]
    pub metadata: Option<SandboxMetadata>,
    #[serde(default)]
    pub vcpu: Option<u32>,
    #[serde(default)]
    pub memory_mib: Option<u32>,
    #[serde(default)]
    pub pids_max: Option<u32>,
    #[serde(default)]
    pub auto_lifecycle: Option<SandboxAutoLifecyclePatch>,
    #[serde(default)]
    pub network_policy: Option<SandboxNetworkPolicyPatch>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum SandboxNetworkPolicyPatch {
    Set { policy: NetworkPolicyV1 },
    InheritTemplateDefault,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct FederatedSandboxCreateContext<'a> {
    owner: Option<&'a FederatedOwner>,
    service_grant: Option<&'a FederatedServiceGrant>,
    egress_profiles: Option<&'a EgressProfileSelection>,
}

impl<'a> FederatedSandboxCreateContext<'a> {
    pub fn new(
        owner: Option<&'a FederatedOwner>,
        service_grant: Option<&'a FederatedServiceGrant>,
    ) -> Self {
        Self {
            owner,
            service_grant,
            egress_profiles: None,
        }
    }

    pub fn with_egress_profiles(mut self, profiles: Option<&'a EgressProfileSelection>) -> Self {
        self.egress_profiles = profiles;
        self
    }

    pub fn owner(&self) -> Option<&'a FederatedOwner> {
        self.owner
    }

    pub fn service_grant(&self) -> Option<&'a FederatedServiceGrant> {
        self.service_grant
    }

    pub fn egress_profiles(&self) -> Option<&'a EgressProfileSelection> {
        self.egress_profiles
    }
}

pub struct RestoreForkDiskAsNewContext<'a> {
    sandbox_id: SandboxId,
    federated: FederatedSandboxCreateContext<'a>,
    snapshot: SnapshotRef<'a>,
    operation_id: OperationId,
    restore_lease_seconds: u32,
    volume_encryption: bool,
    /// Profiles the fork added beyond the source's selection; composed onto the
    /// source's saved effective policy.
    added_egress_profiles: &'a EgressProfileSelection,
    /// Whose fork this is, from the persisted operation.
    activating_client: ActivationClient,
}

impl<'a> RestoreForkDiskAsNewContext<'a> {
    #[allow(
        clippy::too_many_arguments,
        reason = "takes each of the context's fields, which callers named in a struct literal"
    )]
    pub fn new(
        sandbox_id: SandboxId,
        federated: FederatedSandboxCreateContext<'a>,
        snapshot: SnapshotRef<'a>,
        operation_id: OperationId,
        restore_lease_seconds: u32,
        volume_encryption: bool,
        added_egress_profiles: &'a EgressProfileSelection,
        activating_client: ActivationClient,
    ) -> Self {
        Self {
            sandbox_id,
            federated,
            snapshot,
            operation_id,
            restore_lease_seconds,
            volume_encryption,
            added_egress_profiles,
            activating_client,
        }
    }

    pub fn sandbox_id(&self) -> SandboxId {
        self.sandbox_id
    }

    pub fn federated(&self) -> FederatedSandboxCreateContext<'a> {
        self.federated
    }

    pub fn snapshot(&self) -> SnapshotRef<'a> {
        self.snapshot
    }

    pub fn operation_id(&self) -> OperationId {
        self.operation_id
    }

    pub fn restore_lease_seconds(&self) -> u32 {
        self.restore_lease_seconds
    }

    pub fn volume_encryption(&self) -> bool {
        self.volume_encryption
    }

    pub fn added_egress_profiles(&self) -> &'a EgressProfileSelection {
        self.added_egress_profiles
    }

    pub fn activating_client(&self) -> &ActivationClient {
        &self.activating_client
    }
}
