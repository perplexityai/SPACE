//! [`SandboxProvisioning`]: what the operation executors need from the api's
//! sandbox controller beyond the lifecycle controller, which are the creates,
//! the update and the federated and egress-profile reads around them. The api
//! implements it for its `SandboxController` with one-line forwards, so the
//! executors reach the controller through this trait and never name it.
//!
//! The create contexts the trait's methods take,
//! [`FederatedSandboxCreateContext`] and [`RestoreForkDiskAsNewContext`],
//! live here beside it; the api re-exports them at their old paths.

use pplx_space_accounts_store::User;
use pplx_space_federated_identity_resolver::{FederatedOwner, FederatedServiceGrant};
use pplx_space_net_egress_profiles::EgressProfileSelection;
use pplx_space_postgres_pool::Db;
use pplx_space_public_api::OperationId;
use pplx_space_sandbox_lifecycle::requests::{CreateSandboxRequest, UpdateSandboxRequest};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::direct::sandbox_listing::Sandbox;
use pplx_space_substrate::controller_error::ControllerError;
use pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity;
use pplx_space_substrate::{ActivationClient, AdmittedPoolClaim, SnapshotRef};

/// The sandbox controller calls the operation executors make that the
/// lifecycle controller doesn't own. Each create answers the created
/// sandbox's lifecycle, the one field of the controller's response an
/// executor reads.
#[async_trait::async_trait]
pub trait SandboxProvisioning: Send + Sync {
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
    ) -> Result<Option<String>, ControllerError>;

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

    /// The sandbox's persisted egress-profile selection.
    async fn load_egress_profiles(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
    ) -> Result<EgressProfileSelection, ControllerError>;

    /// Whether the sandbox is owned by exactly this federated subject.
    fn sandbox_matches_federated_owner(&self, sandbox: &Sandbox, owner: &FederatedOwner) -> bool;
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
