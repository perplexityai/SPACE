use pplx_space_accounts::ClientId;
use pplx_space_accounts::{OrgId, UserId};
use pplx_space_snapshot_model::SnapshotId;

use std::{collections::BTreeMap, str::FromStr, time::Duration};

use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};

use pplx_space_accounts::{UpstreamIssuer, UpstreamOrgId, UpstreamSubjectId};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_guest_process::IdempotencyKey;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_public_api::{
    OperationId, OperationKind, OperationTargetType, PublicApiParseError, RequestFingerprint,
};
use pplx_space_sandbox_model::{
    EcwCredentialEpoch, SandboxId, SandboxLifecycle, SandboxLifecycleParseError,
};
use pplx_space_snapshot_model::{
    BackupAttemptId, LocalArtifactId, SANDBOX_FORK_SNAPSHOT_RETENTION_DEFAULT_GRACE_SECONDS,
    SNAPSHOT_STORAGE_SWEEPER_DEFAULT_MIN_AGE_SECONDS,
};
use pplx_space_template_model::TemplateReference;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::public_operations::{
    ApiProduct, CreatePublicOperation, CreatePublicOperationIdempotency,
    CreatePublicOperationResult, HttpOperationMethod, OperationPathTemplate,
    PublicOperationAdmission, PublicOperationPayloadScrubRule, PublicOperationStore,
    PublicOperationStoreError,
};

pub const DEFAULT_FORK_COUNT: u32 = 1;
pub const DEFAULT_FORK_TIMEOUT_SECONDS: u32 = 300;
pub const DEFAULT_FORK_HARD_DEADLINE_SECONDS: u64 = 240;
const FORK_RESTORE_ACTIVATION_LEASE_MIN_SECONDS: u64 = 600;

pub fn fork_restore_activation_lease_seconds(hard_deadline: Duration) -> u32 {
    let lease = Duration::from_secs(FORK_RESTORE_ACTIVATION_LEASE_MIN_SECONDS).max(hard_deadline);
    u32::try_from(lease.as_secs()).unwrap_or(u32::MAX)
}

pub(crate) const FORK_FEDERATED_SERVICE_GRANT_JSON_PATH: &[&str] =
    &["payload", "federated_create", "service_grant_base64"];

pub const FORK_OPERATION_PAYLOAD_SCRUB_RULES: &[PublicOperationPayloadScrubRule] =
    &[PublicOperationPayloadScrubRule::new(
        OperationKind::ForkSandbox,
        FORK_FEDERATED_SERVICE_GRANT_JSON_PATH,
    )];

const FORK_PATH_TEMPLATE: OperationPathTemplate =
    OperationPathTemplate::new("/sandboxes/{sandboxID}/fork");

pub const NATIVE_FORK_PATH_TEMPLATE: OperationPathTemplate =
    OperationPathTemplate::new(pplx_space_public_api::routes::FORK_SANDBOX.path());

/// The switch for recording a new fork's source sandbox in `target_id` as
/// `sbx_<uuid>`, the form every other sandbox operation records: `1`, `true`,
/// `yes`, `on` or `enabled`, in any case, turns it on; unset or anything else
/// keeps the bare UUID. Releases before this one match a fork's source by the
/// bare UUID alone, in the delete guard, snapshot retention and the capture
/// leader election, so they cannot see a fork recorded in the `sbx_` form.
/// Turn it on only once every `space-api` and `space-cluster-controller`
/// replica runs a release that matches both forms. Before rolling either
/// back, turn it off on every API replica, let the admissions already in
/// flight finish, and wait until no queued or running fork names its source
/// in the `sbx_` form; `docs/configuration.md` gives the check.
pub(crate) const FORK_PUBLIC_TARGET_ID_ENV: &str = "SPACE_FORK_PUBLIC_TARGET_ID_ENABLED";

/// The `target_id` a new fork operation records for its source; see
/// [`FORK_PUBLIC_TARGET_ID_ENV`].
fn fork_operation_target_id(source: SandboxId, public_form: bool) -> String {
    if public_form {
        pplx_space_public_api::PublicSandboxId::from(source).to_string()
    } else {
        source.to_string()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ForkAvailabilityConfig {
    hard_deadline: std::time::Duration,
}

/// Fork admission defaults on; an explicit false value stops new admissions.
const FORK_ENABLED_ENV: &str = "SPACE_SANDBOX_FORK_ENABLED";

impl ForkAvailabilityConfig {
    pub fn from_env() -> Result<Self, ForkAvailabilityError> {
        Self::from_environment(&pplx_space_env_vars::ProcessEnvironment)
    }

    pub(crate) fn from_environment(
        env: &dyn pplx_space_env_vars::Environment,
    ) -> Result<Self, ForkAvailabilityError> {
        if !pplx_space_env_vars::env_flag(env.var(FORK_ENABLED_ENV).ok().as_deref(), true) {
            return Err(ForkAvailabilityError::Disabled);
        }
        let hard_deadline = match env.var(FORK_HARD_DEADLINE_ENV) {
            Ok(value) => value
                .trim()
                .parse::<u64>()
                .ok()
                .filter(|seconds| *seconds > 0)
                .ok_or(ForkAvailabilityError::InvalidSeconds {
                    name: FORK_HARD_DEADLINE_ENV,
                })?,
            Err(_) => DEFAULT_FORK_HARD_DEADLINE_SECONDS,
        };
        let retention_grace = SANDBOX_FORK_SNAPSHOT_RETENTION_DEFAULT_GRACE_SECONDS;
        let storage_grace = SNAPSHOT_STORAGE_SWEEPER_DEFAULT_MIN_AGE_SECONDS;
        Self::validate(hard_deadline, retention_grace, storage_grace)
    }

    pub fn validate(
        hard_deadline_seconds: u64,
        retention_grace_seconds: u64,
        storage_grace_seconds: u64,
    ) -> Result<Self, ForkAvailabilityError> {
        if hard_deadline_seconds == 0 {
            return Err(ForkAvailabilityError::ZeroDeadline);
        }
        let restore_activation_lease_seconds = u64::from(fork_restore_activation_lease_seconds(
            Duration::from_secs(hard_deadline_seconds),
        ));
        if retention_grace_seconds <= restore_activation_lease_seconds {
            return Err(ForkAvailabilityError::GraceTooShort {
                grace: ForkArtifactGrace::Retention,
            });
        }
        if storage_grace_seconds <= restore_activation_lease_seconds {
            return Err(ForkAvailabilityError::GraceTooShort {
                grace: ForkArtifactGrace::Storage,
            });
        }
        Ok(Self {
            hard_deadline: std::time::Duration::from_secs(hard_deadline_seconds),
        })
    }

    pub const fn hard_deadline(self) -> std::time::Duration {
        self.hard_deadline
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForkArtifactGrace {
    Retention,
    Storage,
}

impl std::fmt::Display for ForkArtifactGrace {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Retention => "snapshot retention",
            Self::Storage => "snapshot storage",
        })
    }
}

const FORK_HARD_DEADLINE_ENV: &str = "SPACE_SANDBOX_FORK_HARD_DEADLINE_SECS";

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ForkAvailabilityError {
    #[error("sandbox fork is disabled")]
    Disabled,
    #[error("{name} must be a positive integer number of seconds")]
    InvalidSeconds { name: &'static str },
    #[error("sandbox fork hard deadline must be greater than zero")]
    ZeroDeadline,
    #[error("sandbox fork restore activation lease must be shorter than {grace} grace")]
    GraceTooShort { grace: ForkArtifactGrace },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u32", into = "u32")]
pub struct ForkCount(u8);

impl ForkCount {
    pub const fn get(self) -> u8 {
        self.0
    }
}

impl TryFrom<u32> for ForkCount {
    type Error = ForkRequestError;

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        if value != DEFAULT_FORK_COUNT {
            return Err(ForkRequestError::UnsupportedCount { value });
        }
        Ok(Self(value as u8))
    }
}

impl From<ForkCount> for u32 {
    fn from(value: ForkCount) -> Self {
        u32::from(value.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u32", into = "u32")]
pub struct ForkSandboxLifetimeSeconds(u32);

impl ForkSandboxLifetimeSeconds {
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl TryFrom<u32> for ForkSandboxLifetimeSeconds {
    type Error = ForkRequestError;

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        if value == 0 {
            return Err(ForkRequestError::ZeroTimeout);
        }
        Ok(Self(value))
    }
}

impl From<ForkSandboxLifetimeSeconds> for u32 {
    fn from(value: ForkSandboxLifetimeSeconds) -> Self {
        value.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForkRequest {
    timeout: ForkSandboxLifetimeSeconds,
    count: ForkCount,
    delete_after_seconds: Option<u64>,
    network_policy: Option<NetworkPolicyV1>,
}

impl ForkRequest {
    pub fn from_wire(timeout: Option<u32>, count: Option<u32>) -> Result<Self, ForkRequestError> {
        Ok(Self {
            timeout: timeout.unwrap_or(DEFAULT_FORK_TIMEOUT_SECONDS).try_into()?,
            count: count.unwrap_or(DEFAULT_FORK_COUNT).try_into()?,
            delete_after_seconds: None,
            network_policy: None,
        })
    }

    /// Gives the target an access-idle Delete stage this long after the
    /// suspend; `None` keeps the source's.
    pub fn with_delete_after_seconds(mut self, seconds: Option<u64>) -> Self {
        self.delete_after_seconds = seconds;
        self
    }

    /// Replaces the target sandbox's network policy; `None` keeps the source's.
    pub fn with_network_policy(mut self, network_policy: Option<NetworkPolicyV1>) -> Self {
        self.network_policy = network_policy;
        self
    }

    pub const fn timeout(&self) -> ForkSandboxLifetimeSeconds {
        self.timeout
    }

    pub const fn count(&self) -> ForkCount {
        self.count
    }

    pub const fn delete_after_seconds(&self) -> Option<u64> {
        self.delete_after_seconds
    }

    pub fn network_policy(&self) -> Option<&NetworkPolicyV1> {
        self.network_policy.as_ref()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ForkRequestError {
    #[error("fork count must be 1, got {value}")]
    UnsupportedCount { value: u32 },
    #[error("fork sandbox timeout must be greater than zero")]
    ZeroTimeout,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkSandboxPayloadV1 {
    source_sandbox_id: SandboxId,
    requested_timeout_seconds: ForkSandboxLifetimeSeconds,
    requested_count: ForkCount,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    requested_delete_after_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    requested_network_policy: Option<NetworkPolicyV1>,
    hard_deadline_seconds: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ecw_host_domain: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    federated_create: Option<ForkFederatedCreateContext>,
    #[serde(default, skip_serializing_if = "is_zero")]
    source_refreeze_count: u8,
    target_sandbox_id: SandboxId,
    workflow: ForkWorkflowState,
    /// The forking ECW client's id, so the executor attributes the target's
    /// activation to it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    client_id: Option<ClientId>,
    /// Optional caller-asserted tenant (`x-tenant-id`) carried from Native fork
    /// admission to the child sandbox row. Omitted when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tenant_id: Option<uuid::Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", content = "state", rename_all = "snake_case")]
enum ForkWorkflowState {
    AwaitingSource,
    MaterializingArtifact(ForkMaterializingArtifact),
    RestoringTarget(ForkRestoringTarget),
    TargetCompleted(ForkCompletedTarget),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ForkMaterializingArtifact {
    source: ForkFrozenSource,
    capture_id: Uuid,
    progress: ForkArtifactProgress,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ForkFrozenSource {
    execution_generation: i64,
    lifecycle: ForkSourceLifecycle,
    target_config: ForkTargetConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "progress", rename_all = "snake_case")]
enum ForkArtifactProgress {
    Live(ForkLiveCaptureProgress),
    Suspended(ForkSuspendedArtifact),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ForkLiveCaptureProgress {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    capture_operation_id: Option<OperationId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    local_artifact_id: Option<LocalArtifactId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    backup_attempt_id: Option<BackupAttemptId>,
    #[serde(default, skip_serializing_if = "is_zero")]
    backup_attempt_count: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ForkSuspendedArtifact {
    source_snapshot_id: SnapshotId,
    source_snapshot_storage_location_id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ForkRestoringTarget {
    source: ForkFrozenSource,
    /// Per-fork copy artifact identity (live capture or legacy suspended copy).
    /// When borrowing a suspended source snapshot directly, this carries the
    /// operation's deterministic copy IDs rather than the source sandbox's
    /// suspend snapshot IDs so a mixed-version merge-base executor can never
    /// retire the source sandbox's suspend checkpoint.
    fork_snapshot_id: SnapshotId,
    fork_snapshot_storage_location_id: Uuid,
    /// When present, restore disk-only directly from this frozen published
    /// suspend snapshot owned by the source sandbox without copying it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    borrowed_source_artifact: Option<ForkSuspendedArtifact>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ForkCompletedTarget {
    restore: ForkRestoringTarget,
    result: ForkTargetOutcome,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForkWorkflowPhase {
    SourceFreeze,
    ArtifactMaterialization,
    TargetRestore,
    Completed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ForkTargetOutcome {
    Succeeded {
        sandbox_id: SandboxId,
        template_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ecw_host_domain: Option<String>,
        credential_epoch: EcwCredentialEpoch,
    },
    Failed {
        code: i32,
        message: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForkCaptureProgress {
    Capture,
    EnqueueBackup(LocalArtifactId),
    ObserveBackup {
        local_artifact_id: LocalArtifactId,
        attempt_id: BackupAttemptId,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkFederatedCreateContext {
    /// Names chosen at admission; execution resolves current definitions. For a
    /// native create, the full selection. For a fork, only the names the request
    /// added to the source's selection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub egress_profiles: Option<crate::egress_profiles::EgressProfileSelection>,
    issuer: UpstreamIssuer,
    org_id: UpstreamOrgId,
    subject_id: UpstreamSubjectId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    service_grant_base64: Option<String>,
    /// The credential provider's expiry for the grant above, in unix seconds. Travels
    /// with the blob so the deferred create stores the same lifetime the request
    /// asserted. Not scrubbed: unlike the blob it is not a secret, and keeping it lets
    /// a restore distinguish "grant already consumed" from "payload predates the
    /// expiry".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    service_grant_expires_at_unix: Option<i64>,
    /// The credential provider's mint moment for the grant, in unix seconds. Carried so
    /// a restored fork-create persists with producer ordering intact; `default` keeps
    /// payloads queued before the field existed deserializable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    service_grant_issued_at_unix: Option<i64>,
}

impl ForkFederatedCreateContext {
    pub fn owner(&self) -> pplx_space_federated_identity_resolver::FederatedOwner {
        pplx_space_federated_identity_resolver::FederatedOwner {
            issuer: self.issuer.clone(),
            org_id: self.org_id.clone(),
            subject_id: self.subject_id.clone(),
        }
    }

    pub fn from_request(
        owner: &pplx_space_federated_identity_resolver::FederatedOwner,
        service_grant: &pplx_space_federated_identity_resolver::FederatedServiceGrant,
    ) -> Self {
        Self {
            egress_profiles: None,
            issuer: owner.issuer.clone(),
            org_id: owner.org_id.clone(),
            subject_id: owner.subject_id.clone(),
            service_grant_base64: Some(BASE64_STANDARD.encode(service_grant.as_bytes())),
            service_grant_expires_at_unix: Some(service_grant.expires_at_unix()),
            service_grant_issued_at_unix: service_grant
                .issued_at()
                .map(|issued_at| issued_at.unix_timestamp()),
        }
    }

    pub fn restore(
        &self,
    ) -> Result<
        (
            pplx_space_federated_identity_resolver::FederatedOwner,
            pplx_space_federated_identity_resolver::FederatedServiceGrant,
        ),
        ForkFederatedCreateContextError,
    > {
        let encoded = self
            .service_grant_base64
            .as_deref()
            .ok_or(ForkFederatedCreateContextError::MissingGrant)?;
        let expires_at_unix = self
            .service_grant_expires_at_unix
            .ok_or(ForkFederatedCreateContextError::MissingGrantExpiry)?;
        let service_grant = BASE64_STANDARD
            .decode(encoded)
            .map_err(ForkFederatedCreateContextError::Decode)?;
        let mut grant =
            pplx_space_federated_identity_resolver::FederatedServiceGrant::from_unix_expiry(
                service_grant,
                expires_at_unix,
            )
            .map_err(ForkFederatedCreateContextError::Grant)?;
        if let Some(issued_at_unix) = self.service_grant_issued_at_unix {
            grant = grant
                .with_issued_at_unix(issued_at_unix)
                .map_err(ForkFederatedCreateContextError::Grant)?;
        }
        Ok((
            pplx_space_federated_identity_resolver::FederatedOwner {
                issuer: self.issuer.clone(),
                org_id: self.org_id.clone(),
                subject_id: self.subject_id.clone(),
            },
            grant,
        ))
    }

    fn scrub_service_grant(&mut self) {
        self.service_grant_base64 = None;
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ForkFederatedCreateContextError {
    #[error("federated service grant was already consumed")]
    MissingGrant,
    #[error("federated service grant payload carries no expiry")]
    MissingGrantExpiry,
    #[error("federated service grant encoding is invalid: {0}")]
    Decode(#[source] base64::DecodeError),
    #[error("federated service grant is invalid: {0}")]
    Grant(#[source] pplx_space_federated_identity_resolver::FederatedServiceGrantError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForkSourceLifecycle {
    Started,
    Paused,
    Suspended,
}

#[derive(Debug, thiserror::Error)]
pub enum ForkSourceLifecycleParseError {
    #[error(transparent)]
    Invalid(#[from] SandboxLifecycleParseError),
    #[error("sandbox lifecycle {lifecycle} cannot be forked")]
    Unsupported { lifecycle: SandboxLifecycle },
}

impl FromStr for ForkSourceLifecycle {
    type Err = ForkSourceLifecycleParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.parse::<SandboxLifecycle>()? {
            SandboxLifecycle::Started => Ok(Self::Started),
            SandboxLifecycle::Paused => Ok(Self::Paused),
            SandboxLifecycle::Suspended => Ok(Self::Suspended),
            lifecycle => Err(ForkSourceLifecycleParseError::Unsupported { lifecycle }),
        }
    }
}

impl ForkSourceLifecycle {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Paused => "paused",
            Self::Suspended => "suspended",
        }
    }
}

impl std::fmt::Display for ForkSourceLifecycle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkTargetConfig {
    /// The saved policy is uncomposed tenant intent (absent means inherit).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub uncomposed_policy: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub volume_encryption: bool,
    #[serde(
        default,
        skip_serializing_if = "crate::egress_profiles::EgressProfileSelection::is_empty"
    )]
    pub egress_profiles: crate::egress_profiles::EgressProfileSelection,
    /// Profiles the fork request added beyond the source's selection. Restore
    /// composes only these onto the source's saved effective policy.
    #[serde(
        default,
        skip_serializing_if = "crate::egress_profiles::EgressProfileSelection::is_empty"
    )]
    pub added_egress_profiles: crate::egress_profiles::EgressProfileSelection,
    pub template: TemplateReference,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_template_id: Option<String>,
    pub runtime: Option<String>,
    pub env: BTreeMap<String, String>,
    pub metadata: pplx_space_sandbox_store::SandboxMetadata,
    pub vcpu: Option<u32>,
    pub memory_mib: Option<u32>,
    pub disk_mib: Option<u32>,
    pub auto_lifecycle: AutoLifecyclePolicy,
    pub network_policy: Option<NetworkPolicyV1>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "version", content = "payload")]
pub enum ForkSandboxPayload {
    #[serde(rename = "1")]
    V1(ForkSandboxPayloadV1),
}

impl ForkSandboxPayload {
    pub fn into_v1(self) -> ForkSandboxPayloadV1 {
        let Self::V1(payload) = self;
        payload
    }

    pub fn v1(payload: ForkSandboxPayloadV1) -> Self {
        Self::V1(payload)
    }
}

#[derive(Debug, thiserror::Error)]
#[error("failed to deserialize fork payload: {0}")]
pub struct ForkPayloadDecodeError(#[from] serde_json::Error);

pub fn decode_fork_payload(
    value: serde_json::Value,
) -> Result<ForkSandboxPayloadV1, ForkPayloadDecodeError> {
    Ok(serde_json::from_value::<ForkSandboxPayload>(value)?.into_v1())
}

impl ForkSandboxPayloadV1 {
    pub fn new(
        source_sandbox_id: SandboxId,
        request: ForkRequest,
        ecw_host_domain: String,
    ) -> Self {
        Self::new_with_deadline(
            source_sandbox_id,
            request,
            ecw_host_domain,
            std::time::Duration::from_secs(DEFAULT_FORK_HARD_DEADLINE_SECONDS),
        )
    }

    pub fn new_with_deadline(
        source_sandbox_id: SandboxId,
        request: ForkRequest,
        ecw_host_domain: String,
        hard_deadline: std::time::Duration,
    ) -> Self {
        Self::new_with_optional_host_and_deadline(
            source_sandbox_id,
            request,
            Some(ecw_host_domain),
            hard_deadline,
        )
    }

    pub fn new_with_optional_host_and_deadline(
        source_sandbox_id: SandboxId,
        request: ForkRequest,
        ecw_host_domain: Option<String>,
        hard_deadline: std::time::Duration,
    ) -> Self {
        Self {
            source_sandbox_id,
            requested_timeout_seconds: request.timeout(),
            requested_count: request.count(),
            requested_delete_after_seconds: request.delete_after_seconds(),
            requested_network_policy: request.network_policy().cloned(),
            hard_deadline_seconds: hard_deadline.as_secs(),
            ecw_host_domain,
            federated_create: None,
            source_refreeze_count: 0,
            target_sandbox_id: SandboxId::new(),
            workflow: ForkWorkflowState::AwaitingSource,
            client_id: None,
            tenant_id: None,
        }
    }

    pub const fn source_sandbox_id(&self) -> SandboxId {
        self.source_sandbox_id
    }

    pub const fn requested_timeout_seconds(&self) -> ForkSandboxLifetimeSeconds {
        self.requested_timeout_seconds
    }

    pub const fn requested_count(&self) -> ForkCount {
        self.requested_count
    }

    pub const fn requested_delete_after_seconds(&self) -> Option<u64> {
        self.requested_delete_after_seconds
    }

    pub fn requested_network_policy(&self) -> Option<&NetworkPolicyV1> {
        self.requested_network_policy.as_ref()
    }

    pub const fn hard_deadline(&self) -> Duration {
        Duration::from_secs(self.hard_deadline_seconds)
    }

    pub fn ecw_host_domain(&self) -> Option<&str> {
        self.ecw_host_domain.as_deref()
    }

    pub fn federated_create(&self) -> Option<&ForkFederatedCreateContext> {
        self.federated_create.as_ref()
    }

    /// Whose activation the fork target is: the forking ECW client, `Native`
    /// for a Native `:fork` payload (`ecw_host_domain: None`), or, for a legacy
    /// ECW payload written before forks carried their client, an inheriting
    /// activation.
    pub fn activating_client(&self) -> pplx_space_substrate::ActivationClient {
        match (&self.client_id, &self.ecw_host_domain) {
            (Some(client_id), _) => {
                pplx_space_substrate::ActivationClient::Client(client_id.clone())
            }
            (None, None) => pplx_space_substrate::ActivationClient::Native,
            (None, Some(_)) => pplx_space_substrate::ActivationClient::Inherit,
        }
    }

    fn set_federated_create(
        &mut self,
        owner: &pplx_space_federated_identity_resolver::FederatedOwner,
        service_grant: &pplx_space_federated_identity_resolver::FederatedServiceGrant,
        egress_profile_additions: &crate::egress_profiles::EgressProfileSelection,
    ) {
        let mut context = ForkFederatedCreateContext::from_request(owner, service_grant);
        context.egress_profiles =
            (!egress_profile_additions.is_empty()).then(|| egress_profile_additions.clone());
        self.federated_create = Some(context);
    }

    /// Profiles the fork request asked to add to the source's selection.
    pub fn egress_profile_additions(
        &self,
    ) -> Option<&crate::egress_profiles::EgressProfileSelection> {
        self.federated_create
            .as_ref()
            .and_then(|context| context.egress_profiles.as_ref())
    }

    pub fn scrub_federated_service_grant(&mut self) -> bool {
        let Some(context) = self.federated_create.as_mut() else {
            return false;
        };
        if context.service_grant_base64.is_none() {
            return false;
        }
        context.scrub_service_grant();
        true
    }

    pub const fn target_sandbox_id(&self) -> SandboxId {
        self.target_sandbox_id
    }

    pub const fn tenant_id(&self) -> Option<uuid::Uuid> {
        self.tenant_id
    }

    fn frozen_source(&self) -> Option<&ForkFrozenSource> {
        match &self.workflow {
            ForkWorkflowState::AwaitingSource => None,
            ForkWorkflowState::MaterializingArtifact(state) => Some(&state.source),
            ForkWorkflowState::RestoringTarget(state) => Some(&state.source),
            ForkWorkflowState::TargetCompleted(state) => Some(&state.restore.source),
        }
    }

    pub fn workflow_phase(&self) -> ForkWorkflowPhase {
        match self.workflow {
            ForkWorkflowState::AwaitingSource => ForkWorkflowPhase::SourceFreeze,
            ForkWorkflowState::MaterializingArtifact(_) => {
                ForkWorkflowPhase::ArtifactMaterialization
            }
            ForkWorkflowState::RestoringTarget(_) => ForkWorkflowPhase::TargetRestore,
            ForkWorkflowState::TargetCompleted(_) => ForkWorkflowPhase::Completed,
        }
    }

    pub fn source_execution_generation(&self) -> Option<i64> {
        self.frozen_source()
            .map(|source| source.execution_generation)
    }

    pub fn source_lifecycle(&self) -> Option<ForkSourceLifecycle> {
        self.frozen_source().map(|source| source.lifecycle)
    }

    pub fn target_config(&self) -> Option<&ForkTargetConfig> {
        self.frozen_source().map(|source| &source.target_config)
    }

    pub fn capture_id(&self) -> Option<Uuid> {
        match self.workflow {
            ForkWorkflowState::MaterializingArtifact(ref state) => Some(state.capture_id),
            _ => None,
        }
    }

    fn live_capture(&self) -> Option<&ForkLiveCaptureProgress> {
        match &self.workflow {
            ForkWorkflowState::MaterializingArtifact(ForkMaterializingArtifact {
                progress: ForkArtifactProgress::Live(progress),
                ..
            }) => Some(progress),
            _ => None,
        }
    }

    fn live_capture_mut(&mut self) -> Option<&mut ForkLiveCaptureProgress> {
        match &mut self.workflow {
            ForkWorkflowState::MaterializingArtifact(ForkMaterializingArtifact {
                progress: ForkArtifactProgress::Live(progress),
                ..
            }) => Some(progress),
            _ => None,
        }
    }

    pub fn local_artifact_id(&self) -> Option<LocalArtifactId> {
        self.live_capture()
            .and_then(|progress| progress.local_artifact_id)
    }

    pub fn capture_progress(&self) -> ForkCaptureProgress {
        let progress = self.live_capture();
        match (
            progress.and_then(|state| state.local_artifact_id),
            progress.and_then(|state| state.backup_attempt_id),
        ) {
            (None, _) => ForkCaptureProgress::Capture,
            (Some(local_artifact_id), None) => {
                ForkCaptureProgress::EnqueueBackup(local_artifact_id)
            }
            (Some(local_artifact_id), Some(attempt_id)) => ForkCaptureProgress::ObserveBackup {
                local_artifact_id,
                attempt_id,
            },
        }
    }

    fn restore_state(&self) -> Option<&ForkRestoringTarget> {
        match &self.workflow {
            ForkWorkflowState::RestoringTarget(state) => Some(state),
            ForkWorkflowState::TargetCompleted(state) => Some(&state.restore),
            _ => None,
        }
    }

    pub fn fork_snapshot_id(&self) -> Option<SnapshotId> {
        self.restore_state().map(|state| state.fork_snapshot_id)
    }

    fn suspended_artifact(&self) -> Option<&ForkSuspendedArtifact> {
        match &self.workflow {
            ForkWorkflowState::MaterializingArtifact(ForkMaterializingArtifact {
                progress: ForkArtifactProgress::Suspended(artifact),
                ..
            }) => Some(artifact),
            _ => None,
        }
    }

    pub fn source_snapshot_id(&self) -> Option<SnapshotId> {
        self.suspended_artifact()
            .map(|artifact| artifact.source_snapshot_id)
    }

    pub fn source_snapshot_storage_location_id(&self) -> Option<Uuid> {
        self.suspended_artifact()
            .map(|artifact| artifact.source_snapshot_storage_location_id)
    }

    pub fn fork_snapshot_storage_location_id(&self) -> Option<Uuid> {
        self.restore_state()
            .map(|state| state.fork_snapshot_storage_location_id)
    }

    /// Source sandbox suspend snapshot and live location borrowed directly for
    /// disk-only restore, when this operation skips the per-fork S3 copy.
    pub fn borrowed_source_artifact(&self) -> Option<(SnapshotId, Uuid)> {
        self.restore_state()
            .and_then(|state| state.borrowed_source_artifact.as_ref())
            .map(|artifact| {
                (
                    artifact.source_snapshot_id,
                    artifact.source_snapshot_storage_location_id,
                )
            })
    }

    /// True when this operation restores disk-only directly from the source
    /// sandbox's published suspend snapshot rather than a per-fork copy.
    pub fn uses_borrowed_source_artifact(&self) -> bool {
        self.borrowed_source_artifact().is_some()
    }

    /// Snapshot ID actually restored for target creation: the borrowed source
    /// suspend snapshot when skipping copy, or the per-fork copy snapshot.
    pub fn restore_snapshot_id(&self) -> Option<SnapshotId> {
        self.borrowed_source_artifact()
            .map(|(snapshot_id, _)| snapshot_id)
            .or_else(|| self.fork_snapshot_id())
    }

    pub fn capture_operation_id(&self) -> Option<OperationId> {
        self.live_capture()
            .and_then(|progress| progress.capture_operation_id)
    }

    pub fn set_capture_operation_id(&mut self, operation_id: OperationId) {
        self.live_capture_mut()
            .expect("capture leader is selected only for a live artifact")
            .capture_operation_id = Some(operation_id);
    }

    pub fn clear_capture_operation_id(&mut self) {
        self.live_capture_mut()
            .expect("capture leader is cleared only for a live artifact")
            .capture_operation_id = None;
    }

    pub fn freeze_source(
        &mut self,
        execution_generation: i64,
        lifecycle: ForkSourceLifecycle,
        target_config: ForkTargetConfig,
        source_snapshot: Option<(SnapshotId, Uuid)>,
    ) {
        let source = ForkFrozenSource {
            execution_generation,
            lifecycle,
            target_config,
        };
        let progress = match (lifecycle, source_snapshot) {
            (
                ForkSourceLifecycle::Suspended,
                Some((source_snapshot_id, source_snapshot_storage_location_id)),
            ) => ForkArtifactProgress::Suspended(ForkSuspendedArtifact {
                source_snapshot_id,
                source_snapshot_storage_location_id,
            }),
            (ForkSourceLifecycle::Started | ForkSourceLifecycle::Paused, None) => {
                ForkArtifactProgress::Live(ForkLiveCaptureProgress {
                    capture_operation_id: None,
                    local_artifact_id: None,
                    backup_attempt_id: None,
                    backup_attempt_count: 0,
                })
            }
            _ => unreachable!("source artifact identity must match source lifecycle"),
        };
        self.workflow = ForkWorkflowState::MaterializingArtifact(ForkMaterializingArtifact {
            source,
            capture_id: Uuid::now_v7(),
            progress,
        });
    }

    pub fn record_local_artifact(&mut self, local_artifact_id: LocalArtifactId) {
        self.live_capture_mut()
            .expect("local artifacts belong only to live capture")
            .local_artifact_id = Some(local_artifact_id);
    }

    pub fn record_backup_attempt(&mut self, attempt_id: BackupAttemptId) {
        let progress = self
            .live_capture_mut()
            .expect("backup attempts belong only to live capture");
        progress.backup_attempt_id = Some(attempt_id);
        progress.backup_attempt_count = progress.backup_attempt_count.saturating_add(1);
    }

    pub fn backup_attempt_count(&self) -> u8 {
        self.live_capture()
            .map_or(0, |progress| progress.backup_attempt_count)
    }

    pub fn retry_backup(&mut self) {
        self.live_capture_mut()
            .expect("backup retries belong only to live capture")
            .backup_attempt_id = None;
    }

    pub const fn source_refreeze_count(&self) -> u8 {
        self.source_refreeze_count
    }

    pub fn reset_source_for_refreeze(&mut self) {
        self.source_refreeze_count = self.source_refreeze_count.saturating_add(1);
        self.workflow = ForkWorkflowState::AwaitingSource;
    }

    pub fn record_target_result(&mut self, sandbox_id: SandboxId, result: ForkTargetOutcome) {
        assert_eq!(sandbox_id, self.target_sandbox_id);
        self.workflow = match self.workflow.clone() {
            ForkWorkflowState::RestoringTarget(restore) => {
                ForkWorkflowState::TargetCompleted(ForkCompletedTarget { restore, result })
            }
            ForkWorkflowState::TargetCompleted(mut completed) => {
                completed.result = result;
                ForkWorkflowState::TargetCompleted(completed)
            }
            _ => unreachable!("target results follow durable artifact resolution"),
        };
    }

    pub fn target_result(&self, sandbox_id: SandboxId) -> Option<&ForkTargetOutcome> {
        if sandbox_id != self.target_sandbox_id {
            return None;
        }
        match &self.workflow {
            ForkWorkflowState::TargetCompleted(completed) => Some(&completed.result),
            _ => None,
        }
    }

    pub fn completed_target_results(&self) -> Option<Vec<ForkTargetOutcome>> {
        match &self.workflow {
            ForkWorkflowState::TargetCompleted(completed) => Some(vec![completed.result.clone()]),
            _ => None,
        }
    }

    pub fn resolve_fork_snapshot(&mut self, snapshot_id: SnapshotId, storage_location_id: Uuid) {
        self.resolve_artifact_snapshot(snapshot_id, storage_location_id, None);
    }

    pub fn resolve_borrowed_source_snapshot(
        &mut self,
        copied_snapshot_id: SnapshotId,
        copied_storage_location_id: Uuid,
        source_snapshot_id: SnapshotId,
        source_storage_location_id: Uuid,
    ) {
        self.resolve_artifact_snapshot(
            copied_snapshot_id,
            copied_storage_location_id,
            Some(ForkSuspendedArtifact {
                source_snapshot_id,
                source_snapshot_storage_location_id: source_storage_location_id,
            }),
        );
    }

    fn resolve_artifact_snapshot(
        &mut self,
        fork_snapshot_id: SnapshotId,
        fork_snapshot_storage_location_id: Uuid,
        borrowed_source_artifact: Option<ForkSuspendedArtifact>,
    ) {
        let source = match self.workflow.clone() {
            ForkWorkflowState::MaterializingArtifact(materializing) => materializing.source,
            _ => unreachable!("durable artifact resolution follows materialization"),
        };
        self.workflow = ForkWorkflowState::RestoringTarget(ForkRestoringTarget {
            source,
            fork_snapshot_id,
            fork_snapshot_storage_location_id,
            borrowed_source_artifact,
        });
    }
}

const fn is_zero(value: &u8) -> bool {
    *value == 0
}

pub struct AdmitForkOperation<'a> {
    pub org_id: OrgId,
    pub actor_user_id: Option<UserId>,
    pub source_sandbox_id: SandboxId,
    pub request: ForkRequest,
    pub ecw_host_domain: &'a str,
    pub hard_deadline: std::time::Duration,
    pub federated_owner: Option<&'a pplx_space_federated_identity_resolver::FederatedOwner>,
    pub federated_service_grant:
        Option<&'a pplx_space_federated_identity_resolver::FederatedServiceGrant>,
    pub idempotency_key: &'a IdempotencyKey,
    /// The forking ECW client's id.
    pub client_id: &'a ClientId,
    /// Federated forks only: profiles added to the source's selection.
    pub egress_profile_additions: &'a crate::egress_profiles::EgressProfileSelection,
}

pub struct AdmitNativeForkOperation<'a> {
    pub org_id: OrgId,
    pub actor_user_id: Option<UserId>,
    pub source_sandbox_id: SandboxId,
    pub request: ForkRequest,
    pub hard_deadline: std::time::Duration,
    pub federated_owner: Option<&'a pplx_space_federated_identity_resolver::FederatedOwner>,
    pub federated_service_grant:
        Option<&'a pplx_space_federated_identity_resolver::FederatedServiceGrant>,
    pub idempotency_key: &'a IdempotencyKey,
    /// Federated forks only: profiles added to the source's selection.
    pub egress_profile_additions: &'a crate::egress_profiles::EgressProfileSelection,
    /// Optional caller-asserted tenant (`x-tenant-id`).
    pub tenant_id: Option<uuid::Uuid>,
}

#[derive(Debug, thiserror::Error)]
pub enum AdmitForkOperationError {
    #[error("failed to serialize fork operation state: {0}")]
    Serialize(#[from] serde_json::Error),
    #[error("generated fork request fingerprint is invalid: {0}")]
    Fingerprint(#[from] PublicApiParseError),
    #[error("failed to persist fork operation: {0}")]
    Store(#[from] PublicOperationStoreError),
    #[error("federated fork admission requires both owner and service grant")]
    IncompleteFederatedContext,
    /// A memory drop holds the source sealed; the fork can be retried once
    /// the drop commits or its seal lapses.
    #[error("a memory drop of the source sandbox is in progress")]
    SourceMemoryDropInProgress,
}

#[cfg(test)]
async fn admit_fork_operation(
    store: &PublicOperationStore,
    input: AdmitForkOperation<'_>,
) -> Result<CreatePublicOperationResult, AdmitForkOperationError> {
    let prepared = prepare_fork_operation(&input)?;
    store
        .create_operation(fork_operation_input(&input, &prepared))
        .await
        .map_err(Into::into)
}

pub async fn admit_locked_fork_operation(
    admission: PublicOperationAdmission,
    input: AdmitForkOperation<'_>,
) -> Result<CreatePublicOperationResult, AdmitForkOperationError> {
    let prepared = prepare_fork_operation_inner(
        input.source_sandbox_id,
        &input.request,
        Some(input.ecw_host_domain),
        input.hard_deadline,
        Some(input.client_id),
        input.federated_owner,
        input.federated_service_grant,
        input.egress_profile_additions,
        None,
    )?;
    admit_locked_prepared_fork_operation(
        admission,
        input.org_id,
        input.actor_user_id,
        input.source_sandbox_id,
        FORK_PATH_TEMPLATE,
        input.idempotency_key,
        &prepared,
    )
    .await
}

pub async fn admit_locked_native_fork_operation(
    admission: PublicOperationAdmission,
    input: AdmitNativeForkOperation<'_>,
) -> Result<(CreatePublicOperationResult, SandboxId), AdmitForkOperationError> {
    let prepared = prepare_fork_operation_inner(
        input.source_sandbox_id,
        &input.request,
        None,
        input.hard_deadline,
        None,
        input.federated_owner,
        input.federated_service_grant,
        input.egress_profile_additions,
        input.tenant_id,
    )?;
    let target_sandbox_id = prepared.target_sandbox_id;
    let result = admit_locked_prepared_fork_operation(
        admission,
        input.org_id,
        input.actor_user_id,
        input.source_sandbox_id,
        NATIVE_FORK_PATH_TEMPLATE,
        input.idempotency_key,
        &prepared,
    )
    .await?;
    Ok((result, target_sandbox_id))
}

async fn admit_locked_prepared_fork_operation(
    mut admission: PublicOperationAdmission,
    org_id: OrgId,
    actor_user_id: Option<UserId>,
    source_sandbox_id: SandboxId,
    path_template: OperationPathTemplate,
    idempotency_key: &IdempotencyKey,
    prepared: &PreparedForkOperation,
) -> Result<CreatePublicOperationResult, AdmitForkOperationError> {
    if matches!(
        admission.observation(),
        crate::public_operations::ObservePublicOperationIdempotency::Missing
    ) {
        if !admission.lock_target_lifecycle(source_sandbox_id).await? {
            return Ok(CreatePublicOperationResult::AdmissionDenied);
        }
        if admission
            .target_memory_drop_sealed(source_sandbox_id)
            .await?
        {
            return Err(AdmitForkOperationError::SourceMemoryDropInProgress);
        }
    }
    admission
        .create(fork_operation_input_with_path(
            org_id,
            actor_user_id,
            path_template,
            idempotency_key,
            prepared,
        ))
        .await
        .map_err(Into::into)
}

struct PreparedForkOperation {
    target_sandbox_id: SandboxId,
    source_id: String,
    payload_json: serde_json::Value,
    fingerprint: RequestFingerprint,
}

#[cfg(test)]
fn prepare_fork_operation(
    input: &AdmitForkOperation<'_>,
) -> Result<PreparedForkOperation, AdmitForkOperationError> {
    prepare_fork_operation_inner(
        input.source_sandbox_id,
        &input.request,
        Some(input.ecw_host_domain),
        input.hard_deadline,
        Some(input.client_id),
        input.federated_owner,
        input.federated_service_grant,
        input.egress_profile_additions,
        None,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "shared fork payload builder across ECW and Native admission inputs"
)]
fn prepare_fork_operation_inner(
    source_sandbox_id: SandboxId,
    request: &ForkRequest,
    ecw_host_domain: Option<&str>,
    hard_deadline: std::time::Duration,
    client_id: Option<&ClientId>,
    federated_owner: Option<&pplx_space_federated_identity_resolver::FederatedOwner>,
    federated_service_grant: Option<&pplx_space_federated_identity_resolver::FederatedServiceGrant>,
    egress_profile_additions: &crate::egress_profiles::EgressProfileSelection,
    tenant_id: Option<uuid::Uuid>,
) -> Result<PreparedForkOperation, AdmitForkOperationError> {
    let mut payload = ForkSandboxPayloadV1::new_with_optional_host_and_deadline(
        source_sandbox_id,
        request.clone(),
        ecw_host_domain.map(str::to_string),
        hard_deadline,
    );
    let target_sandbox_id = payload.target_sandbox_id;
    payload.client_id = client_id.cloned();
    payload.tenant_id = tenant_id;
    match (federated_owner, federated_service_grant) {
        (Some(owner), Some(service_grant)) => {
            payload.set_federated_create(owner, service_grant, egress_profile_additions);
        }
        (None, None) if egress_profile_additions.is_empty() => {}
        _ => return Err(AdmitForkOperationError::IncompleteFederatedContext),
    }
    let fingerprint = fork_request_fingerprint(
        source_sandbox_id,
        request,
        federated_owner.map(|owner| &owner.subject_id),
        egress_profile_additions,
        tenant_id,
    )?;
    let source_id = fork_operation_target_id(
        source_sandbox_id,
        pplx_space_env_vars::env_flag_var(FORK_PUBLIC_TARGET_ID_ENV, false),
    );
    let payload_json = serde_json::to_value(ForkSandboxPayload::v1(payload))?;
    Ok(PreparedForkOperation {
        target_sandbox_id,
        source_id,
        payload_json,
        fingerprint,
    })
}

#[cfg(test)]
fn fork_operation_input<'a>(
    input: &'a AdmitForkOperation<'a>,
    prepared: &'a PreparedForkOperation,
) -> CreatePublicOperation<'a> {
    fork_operation_input_with_path(
        input.org_id,
        input.actor_user_id,
        FORK_PATH_TEMPLATE,
        input.idempotency_key,
        prepared,
    )
}

fn fork_operation_input_with_path<'a>(
    org_id: OrgId,
    actor_user_id: Option<UserId>,
    path_template: OperationPathTemplate,
    idempotency_key: &'a IdempotencyKey,
    prepared: &'a PreparedForkOperation,
) -> CreatePublicOperation<'a> {
    CreatePublicOperation {
        org_id,
        actor_user_id,
        api_product: ApiProduct::Native,
        kind: OperationKind::ForkSandbox,
        target_type: Some(OperationTargetType::Sandbox),
        target_id: Some(&prepared.source_id),
        payload_json: prepared.payload_json.clone(),
        idempotency: Some(CreatePublicOperationIdempotency {
            method: HttpOperationMethod::Post,
            path_template,
            key: idempotency_key,
            request_fingerprint: &prepared.fingerprint,
        }),
        traceparent: crate::public_operations::request_traceparent(),
    }
}

pub async fn begin_fork_operation_admission(
    store: &PublicOperationStore,
    org_id: OrgId,
    source_sandbox_id: SandboxId,
    request: &ForkRequest,
    federated_subject_id: Option<&UpstreamSubjectId>,
    idempotency_key: &IdempotencyKey,
    egress_profile_additions: &crate::egress_profiles::EgressProfileSelection,
) -> Result<PublicOperationAdmission, AdmitForkOperationError> {
    begin_fork_operation_admission_for_path(
        store,
        org_id,
        source_sandbox_id,
        request,
        federated_subject_id,
        FORK_PATH_TEMPLATE,
        idempotency_key,
        egress_profile_additions,
        None,
    )
    .await
}

#[expect(
    clippy::too_many_arguments,
    reason = "native fork admission inputs forwarded from the route handler"
)]
pub async fn begin_native_fork_operation_admission(
    store: &PublicOperationStore,
    org_id: OrgId,
    source_sandbox_id: SandboxId,
    request: &ForkRequest,
    federated_subject_id: Option<&UpstreamSubjectId>,
    idempotency_key: &IdempotencyKey,
    egress_profile_additions: &crate::egress_profiles::EgressProfileSelection,
    tenant_id: Option<uuid::Uuid>,
) -> Result<PublicOperationAdmission, AdmitForkOperationError> {
    begin_fork_operation_admission_for_path(
        store,
        org_id,
        source_sandbox_id,
        request,
        federated_subject_id,
        NATIVE_FORK_PATH_TEMPLATE,
        idempotency_key,
        egress_profile_additions,
        tenant_id,
    )
    .await
}

#[expect(
    clippy::too_many_arguments,
    reason = "shared fork admission helper parameterized by route path template"
)]
async fn begin_fork_operation_admission_for_path(
    store: &PublicOperationStore,
    org_id: OrgId,
    source_sandbox_id: SandboxId,
    request: &ForkRequest,
    federated_subject_id: Option<&UpstreamSubjectId>,
    path_template: OperationPathTemplate,
    idempotency_key: &IdempotencyKey,
    egress_profile_additions: &crate::egress_profiles::EgressProfileSelection,
    tenant_id: Option<uuid::Uuid>,
) -> Result<PublicOperationAdmission, AdmitForkOperationError> {
    let fingerprint = fork_request_fingerprint(
        source_sandbox_id,
        request,
        federated_subject_id,
        egress_profile_additions,
        tenant_id,
    )?;
    store
        .begin_operation_admission(
            org_id,
            ApiProduct::Native,
            &CreatePublicOperationIdempotency {
                method: HttpOperationMethod::Post,
                path_template,
                key: idempotency_key,
                request_fingerprint: &fingerprint,
            },
        )
        .await
        .map_err(Into::into)
}

pub async fn observe_fork_operation_idempotency(
    store: &PublicOperationStore,
    org_id: OrgId,
    source_sandbox_id: SandboxId,
    request: &ForkRequest,
    federated_subject_id: Option<&UpstreamSubjectId>,
    idempotency_key: &IdempotencyKey,
    egress_profile_additions: &crate::egress_profiles::EgressProfileSelection,
) -> Result<crate::public_operations::ObservePublicOperationIdempotency, AdmitForkOperationError> {
    let fingerprint = fork_request_fingerprint(
        source_sandbox_id,
        request,
        federated_subject_id,
        egress_profile_additions,
        None,
    )?;
    store
        .observe_operation_idempotency(
            org_id,
            ApiProduct::Native,
            &CreatePublicOperationIdempotency {
                method: HttpOperationMethod::Post,
                path_template: FORK_PATH_TEMPLATE,
                key: idempotency_key,
                request_fingerprint: &fingerprint,
            },
        )
        .await
        .map_err(Into::into)
}

#[derive(Serialize)]
struct ForkRequestFingerprint<'a> {
    source_sandbox_id: SandboxId,
    requested_timeout_seconds: ForkSandboxLifetimeSeconds,
    requested_count: ForkCount,
    #[serde(skip_serializing_if = "Option::is_none")]
    requested_delete_after_seconds: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    requested_network_policy: Option<&'a NetworkPolicyV1>,
    #[serde(skip_serializing_if = "Option::is_none")]
    federated_subject_id: Option<UpstreamSubjectId>,
    // Omitted when empty so forks without additions keep their fingerprints.
    #[serde(skip_serializing_if = "crate::egress_profiles::EgressProfileSelection::is_empty")]
    egress_profile_additions: crate::egress_profiles::EgressProfileSelection,
    // Omitted when unset so untagged forks keep their fingerprints.
    #[serde(skip_serializing_if = "Option::is_none")]
    tenant_id: Option<uuid::Uuid>,
}

fn fork_request_fingerprint(
    source_sandbox_id: SandboxId,
    request: &ForkRequest,
    federated_subject_id: Option<&UpstreamSubjectId>,
    egress_profile_additions: &crate::egress_profiles::EgressProfileSelection,
    tenant_id: Option<uuid::Uuid>,
) -> Result<RequestFingerprint, AdmitForkOperationError> {
    let bytes = serde_json::to_vec(&ForkRequestFingerprint {
        source_sandbox_id,
        requested_timeout_seconds: request.timeout(),
        requested_count: request.count(),
        requested_delete_after_seconds: request.delete_after_seconds(),
        requested_network_policy: request.network_policy(),
        federated_subject_id: federated_subject_id.cloned(),
        egress_profile_additions: egress_profile_additions.clone(),
        tenant_id,
    })?;
    RequestFingerprint::parse(hex::encode(Sha256::digest(bytes))).map_err(Into::into)
}

#[cfg(test)]
mod golden_tests;
#[cfg(test)]
mod tests;
