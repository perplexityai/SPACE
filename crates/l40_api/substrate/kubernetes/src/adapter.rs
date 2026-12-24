use pplx_space_sandbox_model::SandboxId;

use super::per_sandbox_setup::{NetworkPolicySetup, NodeFilesystemSetup, PerSandboxSetup};
use super::pool::pooled_route_activation_id;
use super::sandbox_pod_view::quantity_as_u64;
use super::store::{ActiveExecutionStatusRow, PlacementRetryDisposition, SuspendExecutionClaim};
use super::support::*;
use super::wait_ready::{
    CommandReadyPod, KueueAdmissionTimeout, OwnedCreatePodProxyOutcome, PodProxyWaitTarget,
};
use super::*;
use pplx_space_accounts::NodeId;
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_cluster_pool::{OpenPoolSlotDeleteLock, WarmPoolStore};
use pplx_space_events::{
    SandboxEvent, SandboxEventBoolField, SandboxEventDetails, SandboxEventSource, SandboxEventType,
};
use pplx_space_k8s_ids::PodUid;
use pplx_space_node_model::{NodeAddress, NodeManagedBy as SpaceNodeManagedBy};
use pplx_space_policy_authority::PolicyAuthority;
use pplx_space_sandbox_model::{
    ExecutionGeneration, SandboxLifecycle, SandboxTransitionTargetState,
};
use pplx_space_snapshot_model::{ArtifactKind, BackupSource};
use pplx_space_substrate::DbContext;
use pplx_space_substrate::PooledClaimRefusal;
use pplx_space_substrate::controller_error::db_contention_error;
use pplx_space_substrate::models::{
    ClusterPoolConfigRequest, ClusterPoolConfigResponse, PoolConfigDisableScope,
};
use pplx_space_substrate::{
    AdmissionPoolClaim, AdmittedPoolClaim, AdmittedPoolClaimLookup, CreateBootMode,
    PooledExecutionClaim, PooledExecutionClaimAttempt, PooledExecutionClaimRequest,
    PooledPrepareFailureCleanup, PublishedLocalArtifact, create_wait_should_preserve_node_work,
    enqueue_artifact_backup_with_client,
};
use pplx_space_substrate_placement::node_group_placement::{
    NodeGroupPlacementResolveError, PlacementSubject, ResolvePath as NodeGroupResolvePath,
    ResolvedPlacement,
};
use rand::RngExt;

mod create_execution;
mod node_eligibility;
mod pooled;
mod pooled_claim;
mod stopped_runtime_upgrade;
#[cfg(test)]
pub(super) use stopped_runtime_upgrade::{BootedPod, unretired_settled_failure};
mod substrate_adapter;
mod suspend;
mod teardown;
#[cfg(test)]
use create_execution::create_ready_timeout_error;
#[cfg(test)]
pub(crate) use create_execution::{KueueTimeoutCleanupTarget, KueueTimeoutResolution};
pub(super) use node_eligibility::{
    NetworkSlotCapacityPreflight, network_slot_capacity_preflight, network_slot_headroom,
    node_in_node_group, node_network_slot_available, node_not_placement_blocked,
    node_publishes_egress_forward_rules, node_publishes_required_environment, node_schedulable,
    node_services_not_ready,
};
#[cfg(test)]
pub(super) use pooled::PooledPodEnvironment;
#[cfg(test)]
use pooled::pooled_metadata_update_error_is_reclaimable;
pub(super) use pooled::pooled_route_identity_adoption_request;
pub use pooled::{adopted_policy_ref_confirmed, adopted_set_network_policy_request};
use pooled::{pooled_wake_request, wait_for_pooled_split_receipt_capability};
pub use suspend::{GenerationTeardownEvidence, observe_generation_teardown_with_node_api};
#[cfg(test)]
use suspend::{await_suspend_continuation, poll_generation_suspend};
#[cfg(test)]
pub(super) use suspend::{
    failed_teardown_observation, generation_suspend_rpc_should_retry, generation_teardown_evidence,
    published_generation_suspend_artifact, suspend_pod_deletion_confirmation,
};
pub use teardown::{CreateRollbackTeardownLock, ReleasedAttemptProbe, ReleasedAttemptProof};
use teardown::{FenceReadFreshness, PodFenceCheck};

const MAX_STALE_POOL_CLAIMS_PER_REQUEST: usize = 3;
const NODE_API_ENDPOINT_RESOLVE_TIMEOUT: Duration = Duration::from_secs(15);
const NODE_API_ENDPOINT_RESOLVE_RETRY_INTERVAL: Duration = Duration::from_millis(250);
pub(super) const WARM_POOL_SETUP_RPC_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a started warm-pool adoption waits after the pool's Wake for the
/// guest to report command readiness. A pool member was booted and ready
/// before it was claimed, so a healthy one reports within the first probe or
/// two. Without this cap a guest that never reports, or a node that stops
/// answering, holds the create for the rest of its readiness budget before a
/// fallthrough create starts its cold create.
pub(super) const POOLED_COMMAND_READY_BUDGET: Duration = Duration::from_secs(10);
/// Bound on one warm-pool adoption label write, throttling retries included.
/// The kube client sets no read timeout and the create route has no request
/// timeout, so without it an apiserver that stops answering would hold the
/// create, and its claimed slot, until the stale-claim sweep. A write
/// abandoned at the bound may still land later, so its slot is invalidated
/// rather than given back to the pool.
pub(super) const ADOPTION_LABEL_TIMEOUT: Duration = Duration::from_secs(5);
// Planned teardown waits for the exact snapshot upload to become remotely
// durable before retiring the pod. Full-codec artifacts can outlive the
// generic node-RPC budget, so this path needs its own outer deadline.
pub(super) const TEARDOWN_SUSPEND_DURABILITY_BUDGET: Duration = Duration::from_secs(300);
/// Bound on acknowledging a nonblocking Delete, not on executing cleanup.
/// sbx-mgr persists admission before replying and its durable executor owns
/// cleanup independently of the request. A healthy node replies immediately
/// after admission; an overloaded node must not hold a dispatcher slot while
/// waiting for admission capacity or storage.
pub(super) const TEARDOWN_NODE_DELETE_WAIT_BUDGET: Duration = Duration::from_secs(2);
/// Bound on recovering an ambiguous admission reply. The state read takes no
/// cleanup request permit; an unanswered probe cannot authorize teardown.
pub(super) const TEARDOWN_NODE_DELETE_ADMISSION_PROBE: Duration = Duration::from_secs(2);
const MAX_LOGGED_SUSPEND_PENDING_REASON_BYTES: usize = 512;
const MAX_SUSPEND_PENDING_REASON_LOGS: u8 = 3;
const SUSPEND_PENDING_REASON_LOG_INTERVAL: Duration = Duration::from_secs(30);
const NETWORK_SLOT_CAPACITY_UNAVAILABLE_REASON: &str = "network_slot_capacity_unavailable";
const EGRESS_FORWARD_RULES_NODE_UNAVAILABLE_REASON: &str = "egress_forward_rules_node_unavailable";
const SUSPEND_TRIGGER_METADATA: &str = "x-space-suspend-trigger";

#[cfg(test)]
mod tests;
