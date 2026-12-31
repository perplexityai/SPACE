//! The Direct substrate: [`DirectSubstrate`] dials each worker's node-api at
//! `node_direct.node_api_endpoint`, with no sandbox pods. The rules for
//! changing it are in `crates/l40_api/api/src/controllers/substrate/AGENTS.md`.
//! Below is what it does today: a selection, not a complete classification.
//!
//! # Operations
//!
//! - Create/delete, start, suspend/restore and wake go through
//!   [`SubstrateAdapter`]. Stop, kill, pause/resume and checkpoint go through
//!   the shared controller over Direct's runtime clients, which never recreate
//!   an execution.
//! - A node's idle suspend clears `active_node_id` and keeps `target_node_id`
//!   on the node holding the local artifact. Waking such a `suspended` or
//!   `restoring` row, implicit or explicit, first reads that node's record.
//!   An implicit wake refuses when the record is dormant under a Local
//!   auto-lifecycle override that denies it. A live record (a wake raced the
//!   suspend) is adopted when it runs on the route identity's node, at or
//!   above that identity's execution generation, and no restore owner can
//!   still record a newer one: the row is placed back on that node and woken
//!   there. A running record ahead of the route identity is woken before the
//!   row is placed, so its receipt lands before the row reads `started`.
//!   Otherwise the wake restores through the restore lease, whose
//!   candidates try that node first; a read that fails or does not answer in
//!   time restores under the cluster policy. A `started` row left with no
//!   active node by that race is adopted the same way when its worker is
//!   looked up, including by `probe_runtime_client`. A cross-node restore
//!   deletes the source copy only when it reads a record there whose
//!   lifecycle is outside the live set (`lifecycle_holds_live_runtime`); it
//!   keeps a live, undecodable or unreadable record. Delete reaches the active
//!   node, else that target node, clearing the stored route identity on success
//!   or `NotFound` (which surfaces as [`SubstrateError::NotFound`]); with
//!   neither it returns `Unavailable` and the caller removes the row without
//!   node-local teardown. Fenced create-rollback teardown
//!   ([`DirectSubstrate::delete_created_execution`]) claims `deleting` under
//!   the create's row, provenance, and route-identity witnesses, and
//!   route-generation reservation refuses `deleting`.
//! - The post-action stamps (`action_stamp` in `pplx-space-sandbox-store`)
//!   refuse `deleting`, `stopping`, `suspending`, `failed`, `quarantined` and
//!   the tombstones for every action. A resume, pause or suspend stamp, and
//!   the pooled post-wake update, also refuse `stopped` and `restoring`: none
//!   begins from a stop, and none claims or joins a restore here, so a
//!   `restoring` row is a restore lease's. Every start writes over
//!   `suspended`, since its node cold-boots a suspended sandbox and the row
//!   stays `suspended` until the stamp. A start and a stop also write over
//!   `stopped` and `restoring`, so a start or stop that races a restore lease
//!   can make the lease's completion miss.
//! - A restore's source is the shared rule
//!   (`pplx_space_sandbox_store::restore_source::select_restore_source`).
//!   The source-node candidate sends no URI, and reads its compatibility
//!   metadata from the pinned artifact's snapshot row, else the source node's
//!   published execution observation (`sandbox_observed_states`), else that
//!   source node's suspend captures (generated captures ahead of ungenerated
//!   ones), in any upload state. A remote candidate restores the pinned
//!   artifact's ready backup, or for an unpinned row the newest suspend
//!   capture by capture generation, from a live storage location, and a
//!   retry restores the source its restore claimed.
//! - Warm-pool claims adopt node-side, so `label_adopted_execution` has no
//!   pod to label and answers `Labeled`.
//! - Create, pool-adoption and restore candidates evaluate the environment
//!   placement gate
//!   (`crates/l40_api/substrate/placement/src/environment_placement.rs`) for bound
//!   work, by mode: off ignores it, shadow counts and logs the candidates it
//!   would refuse, and on leaves them out and lets the environment match
//!   stand in for the state-format major-version check, the legacy runtime
//!   and guest projections, and for creates and pool adoption the bound
//!   environment's stock kernel check. Pinned custom guest kernels remain
//!   checked against `node_artifact_components` across cached, last-known,
//!   pooled and pull-on-create candidates, and in an environment that allows
//!   them a worker whose policy allows the environment, whose usable
//!   environments certify the same managed runtime release digest, and that
//!   stages the custom kernel SHA-256 is admitted without the stock kernel.
//!   Those checks survive, for unbound work and while the gate isn't on: the
//!   format check in the cached-ready and last-known create candidates and the
//!   source and remote restore candidates, the projections in every candidate
//!   statement, the kernel check in the two create statements and the pool
//!   statement. Other recorded components are checked in every mode. The two
//!   create statements are filtered in Rust, so when on refuses every holder a
//!   create that may pull (it names a build and needs neither a base snapshot
//!   nor a pool) goes on to pull-on-create; one no holder was refused for fails
//!   as off.
//! - With `SPACE_ACTIVATION_CLIENT_ATTRIBUTION_ENABLED` on
//!   ([`pplx_space_substrate::ActivationClientAttribution`], read in
//!   `Substrate::from_env_with_lifecycle`), a create records its activating
//!   client in `sandboxes.activating_client_id` when it inserts the row. Off,
//!   the default, nothing records it. Because the worker creates each later
//!   runtime, Direct also writes the record from its receipts, in the
//!   transaction that commits the route identity: an owned restore, a
//!   resident start charged here or upstream, and a wake whose transition
//!   started or restored the VM. A reconnect, an adoption of a record still
//!   running (including the route catch-up, after which the record lags if
//!   the wake that started the VM never committed its receipt), an exempt
//!   start, a rollback, a refused receipt, a start or wake
//!   through a worker from before route-identity receipts (it returns none)
//!   and an inheriting activation that found no record leave it as it was. An
//!   owned restore through such a worker still writes, with the identity the
//!   API supplied.
//! - Custom vCPU or memory uses separate create and start calls: only
//!   `StartRequest` carries those fields. A readiness wait still blocks on
//!   start. Default shapes and disk-only overrides can use one-shot create,
//!   whose `CreateRequest` forwards disk size as `rootfs_size_mb`.
//! - No-ops returning `None` or nothing: `list_inventory_nodes` (Postgres is
//!   the inventory), `retire_fence_mismatch` and `observe_pod_identities`.
//! - Direct-only: the node registry and the template pull and delete routes in
//!   `crates/l40_api/api/src/routes/admin/node_maintenance.rs` (501 on
//!   Kubernetes).
//!
//! # Gaps
//!
//! | Refused or missing | Effect today | Owner | Removed by |
//! |---|---|---|---|
//! | Node-pool placement | [`SubstrateError::Unsupported`] from `create_execution` and `check_node_pool_placement`: a create naming a node pool is refused, and the admin create answers 400 before enqueueing it | ac-pplx | Node-pool membership for registered nodes, read by core placement |
//! | Forks (restoring a durable fork disk as a new sandbox) | `Unsupported`: the create is refused | ac-pplx | A Direct launch that stages the fork disk on the chosen node |
//! | Cluster pool configs (`list_pool_configs`, `upsert_pool_config`, `disable_pool_config`) | `Unsupported` from the trait defaults | ac-pplx | Pool-config handling in the core for both substrates |
//! | Cold create shape ([`SubstrateCapabilities::resolves_cold_create_shape`] is false) | The controller resolves no shape for a create that adopts no warm-pool sandbox, so no such create records a shape source on its `create_completed` event or a compute sample in the requested-size metrics, even one that names both vCPU and memory. A fallthrough create takes neither an enabled, non-encryptable pool config's nor the template's warm-pool policy's vCPU, memory, disk size and disk I/O limits; it asks the worker for a base-snapshot boot, which falls back to a cold boot. A create that leaves vCPU or memory unset keeps them unset on its row. Booting cold, the worker takes unset vCPU and memory from the template's metadata (2 vCPU and 1024 MiB when it has none) and caps memory by the node's memory policy | ac-pplx | Cold create shape resolution in the core for both substrates, after which `resolves_cold_create_shape` is deleted |
//! | Warm-pool claims with custom vCPU or memory, or with volume encryption | The claim misses and the create boots cold | ac-pplx | Pool members of that shape, or an adoption that applies it |
//! | Admission-time pool slot claims (`claim_admission_pool_slot`) | Always miss | ac-pplx | A Direct warm-pool slot store the core claims from at admission |
//! | Retire fence | `retire_execution` ignores its fence, but still stops the sandbox and clears its routing | ac-pplx | A fence check against the Direct execution it names |
//! | Stopped-disk backup on retire | `retire_execution` enqueues none; the stopped disk stays on the node (see below) | ac-pplx | A retried Direct retire (next row), then the enqueue |
//! | Retire retry | Nothing retries a failed Direct retire (see below) | ac-pplx | The sweeper's failed-cleanup retry running for both substrates |
//! | Drain and evacuation | [`SubstrateCapabilities::supports_node_drain`] is false. Admin `:drain`, `:terminate`, `:cordon`, `:uncordon` and `:force-upload-local-snapshots` return 501 before reading or writing the node. `:undrain` clears a `draining` or `drained` phase an earlier drain left, without a substrate call | ac-pplx | Core drain and evacuation for both substrates over a Direct `set_node_schedulability` |
//! | Per-client live cap | `DirectSubstrate::live_sandboxes_for_client` answers `Unknown(Unsupported)`: Direct keeps no per-client inventory, so the cap admits every activation (reason `unsupported` while attribution is on). Direct also has no point that reserves for a `ReserveAtClaim` charge or checks a `Check` one, so a restore of a suspended sandbox, and a start or restore that reserved nothing at entry, go uncapped either way | the-gigi-pplx | A per-client count of Direct's live executions from its node records, plus reserving for `ReserveAtClaim` at Direct's restore entry and checking `Check` where Direct launches an execution, with `RecoveryCharge`'s live-cap methods built without the `kubernetes` feature |
//! | Kubernetes-only state loops (drain, orphan, failed-row repair, node sync and others, listed in the cluster controller's `reconcilers.rs` module doc) | Not started on Direct (below) | ac-pplx | Those loops running for both substrates through the adapter |
//! | Booting a create's required environment | [`SubstrateCapabilities::boots_required_environment`] is false: a Direct create names no environment, so its worker boots the legacy partition's build, so creates, placement and pools keep the release a tag or digest names rather than a twin | the-gigi-pplx | A Direct create that carries the required environment (`CreateRequest.required_environment`), with direct pools preferring the resolved release's partition |
//! | Runtime-environment memory retirement (`memory_retired` / activation runtime upgrade) | [`SubstrateError::Unsupported`] from `DirectSubstrate::check_environment_memory_retirement`: `DirectSubstrate` doesn't run activation runtime-upgrade planning or restore-time memory drop, so `PUT /runtime-environments/{environment_ref}/memory` (`action: "retire"`) answers 501; `unretire` still clears an existing flag | the-gigi-pplx | Activation runtime-upgrade planning and restore-time memory drop in the core for both substrates |
//! | Runtime upgrades (`observe_or_fence_runtime_upgrade`) | [`SubstrateError::Unsupported`] from `observe_or_fence_runtime_upgrade`: Direct does not yet dispatch activation runtime upgrades, record `sandbox_runtime_upgrade_dispatches`, or call `GetRuntimeUpgrade`/`AbandonRuntimeUpgrade` on workers | the-gigi-pplx | Direct activation runtime-upgrade dispatch and worker observation/abandonment over `node_direct.node_api_endpoint` |
//! | Network-slot headroom (`Substrate::network_slot_headroom`) | Reads `Unknown(Unsupported)`, so the activation limiter's slot check (`SPACE_CLUSTER_ACTIVATION_ADMISSION_SLOT_CHECK_ENABLED`) admits every Direct cold create | ac-pplx | Slot capacity of registered nodes, read by an admission check that runs for both substrates |
//! | Unscheduled-pod backlog (`Substrate::unscheduled_pod_backlog`) | Reads `Unknown(Unsupported)`: Direct launches VMs directly on registered nodes with no pod or `kube-scheduler` queue, so `SPACE_CLUSTER_ACTIVATION_ADMISSION_MAX_UNSCHEDULED_PODS` admits every Direct cold create (`backlog:unsupported`) | the-gigi-pplx | Core placement backlog accounting if Direct gains queued placement, or retiring the pod-queue check once pod-less hosting replaces per-sandbox pods |
//! | Runtime upgrade of a stopped sandbox without starting it (`upgrade_stopped_runtime`) | `Unsupported`. Direct decides no runtime upgrades at all: its starts and restores run as recorded | the-gigi-pplx | The runtime-upgrade decision running for Direct, and a boot of the upgrade on the node holding the disk |
//!
//! # Kubernetes-only reconcilers
//!
//! The cluster controller's `run_reconcilers` starts its drain, orphan,
//! failed-row repair, node-sync and other state loops only for Kubernetes;
//! its module doc classifies each Kubernetes-only loop. The loops it
//! starts for both substrates include the public-operation dispatcher, which
//! retries transient failures of the create, lifecycle and delete operations
//! it executes. Direct reaches `retire_execution` only through the
//! transient-lifecycle sweeper's best-effort `cleanup_after_sweep`, and the
//! sweeper's failed-cleanup retry does nothing unless the running substrate is
//! Kubernetes, so nothing retries a failed Direct retire. That is also why
//! Direct's retire enqueues no stopped-disk backup: the Kubernetes teardown
//! fails its retire when a retryable enqueue fails and relies on that retry,
//! and even a best-effort enqueue is not a cheap side call, since sbx-mgr
//! refuses it with `FailedPrecondition` on a node without cluster-api wiring
//! and otherwise takes a btrfs snapshot of the stopped sandbox.

mod worker_channels;

use pplx_space_postgres_pool::{Db, DbError, DbErrorKind, Tx};
use std::{fmt, time::Duration};

use pplx_space_accounts::NodeId;
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_direct_store::{route_identities, route_provenance};
use pplx_space_k8s_ids::{PodUid, PodUidParseError};
use pplx_space_net_common::{NetworkPolicyV1, proto::NetworkPolicyV1 as NetworkPolicyProto};
use pplx_space_node_model::{
    NodeManagedBy, NodePoolName, NodeRole as SpaceNodeRole, SubstrateKind,
};
use pplx_space_policy_authority::PolicyAuthority;
use pplx_space_sandbox_model::{
    ExecutionGeneration, ExecutionGenerationParseError, RouteGeneration, RouteGenerationParseError,
    SandboxActivationAttemptId, SandboxId, SandboxLifecycle, SandboxRouteIdentity,
    SandboxRouteIdentityInvariantError,
};
use pplx_space_sandbox_store::{direct as sandbox_direct, restore_source};
use pplx_space_sbx_mgr_client::proto::{
    BootMode, StartRequest, SuspendRequest, WakeResponse, WakeTransition,
};
use pplx_space_snapshot_model::ArtifactOrigin;
use tonic::{Code, transport::Endpoint};
use tracing::Instrument;
use uuid::Uuid;

use pplx_space_sandbox_store::direct::sandbox_listing::Sandbox;
use pplx_space_sbx_mgr_client::auto_lifecycle::policy::{policy_from_proto, policy_to_proto};
use pplx_space_substrate::ControllerError;
use pplx_space_substrate::controller_error::db_contention_error;
use pplx_space_substrate::{
    ActivationOptions, AppliedSandboxResources, BuilderClient, CreateBootMode,
    CreateExecutionOutcome, CreateExecutionRequest, DbContext, ExecutionActivation,
    ExecutionActivityKind, ExecutionBinding, NodeApiTarget, NodeInventoryEntry, OwnedNodeApiTarget,
    PooledExecutionClaim, PooledExecutionClaimAttempt, PooledExecutionClaimRequest,
    PooledExecutionPoolShape, RetireExecutionOutcome, RetireExecutionRequest, RuntimeClient,
    SandboxResources, SubstrateAdapter, SubstrateCapabilities, SubstrateError, connect_builder,
    connect_worker, node_api_endpoint, restore_claim_error, substrate_db_error,
};
use pplx_space_substrate::{ChargeState, KeyResolution, RecoveryCharge};
use pplx_space_substrate_placement::environment_placement::{
    BindingScope, EnvironmentPlacementGate,
};
use pplx_space_substrate_placement::metrics::environment_placement::EnvironmentPlacementPath;

use pplx_space_accounts::ClientId;
use pplx_space_node_registration_store::direct::{
    endpoints as direct_endpoints, placement_candidates,
};
use pplx_space_sandbox_store::attribute_runtime::set_activating_client;

fn network_policy_to_proto(policy: &NetworkPolicyV1) -> NetworkPolicyProto {
    NetworkPolicyProto::from(policy)
}

use pplx_space_substrate::override_request_policy;

mod environment_kernels;

#[derive(Debug, Clone)]
struct DirectNode {
    id: NodeId,
    node_api_endpoint: String,
}

/// A candidate from a statement the environment gate evaluates, with what
/// the gate would refuse it for (an `EnvironmentRefusal` wire value); NULL
/// when there's nothing to refuse.
#[derive(Debug, Clone)]
struct GatedDirectNode {
    id: NodeId,
    node_api_endpoint: String,
    environment_refusal: Option<String>,
}

impl From<sandbox_direct::node_endpoints::DirectNodeEndpoint> for DirectNode {
    fn from(node: sandbox_direct::node_endpoints::DirectNodeEndpoint) -> Self {
        Self {
            id: node.id,
            node_api_endpoint: node.node_api_endpoint,
        }
    }
}

impl From<direct_endpoints::NodeEndpoint> for DirectNode {
    fn from(row: direct_endpoints::NodeEndpoint) -> Self {
        Self {
            id: row.id,
            node_api_endpoint: row.node_api_endpoint,
        }
    }
}

impl From<placement_candidates::GatedCandidateRow> for GatedDirectNode {
    fn from(row: placement_candidates::GatedCandidateRow) -> Self {
        Self {
            id: row.id,
            node_api_endpoint: row.node_api_endpoint,
            environment_refusal: row.environment_refusal,
        }
    }
}

impl From<GatedDirectNode> for DirectNode {
    fn from(row: GatedDirectNode) -> Self {
        Self {
            id: row.id,
            node_api_endpoint: row.node_api_endpoint,
        }
    }
}

#[derive(Debug, Clone)]
struct DirectPoolCandidate {
    id: NodeId,
    node_api_endpoint: String,
    content_hash: String,
    vcpu: Option<i32>,
    memory_mib: Option<i32>,
    /// As [`GatedDirectNode::environment_refusal`].
    environment_refusal: Option<String>,
}

impl From<placement_candidates::PooledCandidateRow> for DirectPoolCandidate {
    fn from(row: placement_candidates::PooledCandidateRow) -> Self {
        Self {
            id: row.id,
            node_api_endpoint: row.node_api_endpoint,
            content_hash: row.content_hash,
            vcpu: row.vcpu,
            memory_mib: row.memory_mib,
            environment_refusal: row.environment_refusal,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DirectRestoreCandidateKind {
    SourceNode,
    RemoteSnapshot,
}

impl DirectRestoreCandidateKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::SourceNode => "source_node",
            Self::RemoteSnapshot => "remote_snapshot",
        }
    }
}

#[derive(Debug, Clone)]
struct DirectRestoreCandidate {
    node: DirectNode,
    storage_uri: Option<String>,
    source_node_id: Option<NodeId>,
    kind: DirectRestoreCandidateKind,
}

struct DirectRestoreResult {
    endpoint: Endpoint,
    execution_generation: u64,
    effective_shape: Option<AppliedSandboxResources>,
}

impl DirectRestoreCandidate {
    fn source_node(row: sandbox_direct::restore_candidates::RestoreCandidateRow) -> Self {
        Self {
            node: DirectNode {
                id: row.id,
                node_api_endpoint: row.node_api_endpoint,
            },
            storage_uri: None,
            source_node_id: row.source_node_id,
            kind: DirectRestoreCandidateKind::SourceNode,
        }
    }

    fn remote_snapshot(row: sandbox_direct::restore_candidates::RestoreCandidateRow) -> Self {
        Self {
            node: DirectNode {
                id: row.id,
                node_api_endpoint: row.node_api_endpoint,
            },
            storage_uri: row.storage_uri,
            source_node_id: row.source_node_id,
            kind: DirectRestoreCandidateKind::RemoteSnapshot,
        }
    }
}

/// One refusal shadow recorded: the statement, the reason label and the node.
#[cfg(test)]
type RecordedRefusal = (EnvironmentPlacementPath, &'static str, NodeId);

#[derive(Clone)]
pub struct DirectSubstrate {
    pool: Db,
    worker_channels: std::sync::Arc<crate::worker_channels::WorkerChannels>,
    builder_connect_retry_policy: pplx_space_common_grpc::GrpcRetryPolicy,
    rollback_delete_timeout: Duration,
    /// Whether placement requires evidence for bound work.
    environment_placement: EnvironmentPlacementGate,
    /// Every refusal shadow recorded, so a test can compare what shadow
    /// classifies with what on leaves out without reading telemetry.
    #[cfg(test)]
    recorded_refusals: std::sync::Arc<std::sync::Mutex<Vec<RecordedRefusal>>>,
    /// Whether creates record their activating client; off unless set.
    activation_client_attribution: pplx_space_substrate::ActivationClientAttribution,
}

const DIRECT_NODE_CREATE_FAILURE_TTL_SECS: i64 = 10;
const DIRECT_NODE_RPC_TIMEOUT: Duration = pplx_space_substrate::NODE_RPC_TIMEOUT;
const DIRECT_NODE_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const DIRECT_PULL_ON_CREATE_RPC_TIMEOUT: Duration = Duration::from_secs(600);
const DIRECT_REMOTE_RESTORE_CANDIDATE_LIMIT: i64 = 7;
/// Reading the record on the node that holds an unplaced sandbox's local
/// state is advisory, so a slow or dead node costs a wake, a worker lookup or
/// a source cleanup this much. On a wake or a lookup it bounds the whole
/// read: finding that node, connecting to it and its `StateRequest`. On a
/// cross-node restore's source cleanup it bounds only the `StateRequest`.
const DIRECT_SOURCE_RECORD_READ_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DirectRestoreLease {
    token: Uuid,
    restore_retry: bool,
}

fn unassigned_worker_error(sandbox_id: SandboxId) -> SubstrateError {
    SubstrateError::Unavailable {
        message: format!("sandbox {sandbox_id} is not assigned to an active worker node"),
    }
}

fn direct_delete_error(sandbox_id: SandboxId, error: tonic::Status) -> SubstrateError {
    if pplx_space_sbx_mgr_client::is_retained_filesystem_only_copy_status(&error) {
        SubstrateError::RetainedFilesystemOnlyCopy {
            message: format!(
                "sandbox {sandbox_id} node-local delete refused because the retained filesystem may be the only copy: {error}"
            ),
        }
    } else if pplx_space_sbx_mgr_client::is_suspend_publication_pending_status(&error) {
        SubstrateError::SuspendInFlight {
            message: format!(
                "sandbox {sandbox_id} direct node-local delete deferred while suspend publication is pending: {error}"
            ),
        }
    } else if error.code() == tonic::Code::NotFound {
        SubstrateError::NotFound {
            message: format!("node-api delete error: {error}"),
        }
    } else {
        SubstrateError::Failed {
            message: format!("node-api delete error: {error}"),
        }
    }
}

type WorkerCreateSelection = (
    DirectNode,
    Endpoint,
    RuntimeClient,
    pplx_space_sbx_mgr_client::proto::CreateResponse,
);

fn direct_create_boot_mode(boot_mode: CreateBootMode) -> Result<i32, SubstrateError> {
    match boot_mode {
        // API-level pool creation owns pool adoption. If that path misses, the
        // normal direct create path may still fall through from base-snapshot
        // to cold, but it must not adopt a different node-local pool member.
        CreateBootMode::Fallthrough | CreateBootMode::BaseSnapshot => {
            Ok(BootMode::BaseSnapshot.into())
        }
        CreateBootMode::Cold => Ok(BootMode::Cold.into()),
        CreateBootMode::Pool => Err(SubstrateError::Unavailable {
            message: "boot_mode=pool requested but no direct warm-pool sandbox is available"
                .to_string(),
        }),
    }
}

fn use_one_shot_create(
    wait_until_ready: bool,
    boot_mode: CreateBootMode,
    resources: &SandboxResources,
) -> bool {
    // CreateRequest cannot carry CPU or memory; StartRequest can.
    resources.vcpu.is_none()
        && resources.memory_mib.is_none()
        && wait_until_ready
        && matches!(
            boot_mode,
            CreateBootMode::BaseSnapshot | CreateBootMode::Cold
        )
}

fn pull_on_create_allowed(content_hash: Option<&str>, boot_mode: CreateBootMode) -> bool {
    content_hash.is_some()
        && !matches!(
            boot_mode,
            CreateBootMode::BaseSnapshot | CreateBootMode::Pool
        )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DirectDeleteProbe {
    Missing,
    Deleting,
    Present,
    Inconclusive,
}

fn is_idempotent_pool_rollback_delete(error: &tonic::Status) -> bool {
    error.code() == Code::NotFound
        || (error.code() == Code::FailedPrecondition
            && error
                .message()
                .to_ascii_lowercase()
                .contains(SandboxLifecycle::Deleting.as_str()))
}

fn should_try_next_worker_candidate(error: &tonic::Status) -> bool {
    matches!(
        error.code(),
        Code::ResourceExhausted
            | Code::NotFound
            | Code::Unavailable
            | Code::DeadlineExceeded
            | Code::Aborted
            | Code::Internal
            | Code::Unknown
    )
}

fn should_try_next_restore_candidate(error: &tonic::Status) -> bool {
    // A refused restore source is terminal: every node asks the control plane
    // the same question. The candidate loop handles a source node's refusal
    // first, since the remote candidates carry the selector's own pick.
    if pplx_space_credmgr_client::status_is_invalid_key_reference(error)
        || pplx_space_sbx_mgr_client::status_is_restore_source_unordered(error)
    {
        return false;
    }
    matches!(
        error.code(),
        Code::FailedPrecondition
            | Code::Unavailable
            | Code::DeadlineExceeded
            | Code::ResourceExhausted
            | Code::Internal
    )
}

/// A source node's Start refused because its own lookup, the one it makes
/// when it holds no local copy, found no source: the history is unordered,
/// or the restore's claim window holds no ready capture (`NotFound`), while a
/// first attempt's selector, which the claim doesn't bound, may have chosen
/// one registered since. The candidate loop then tries the remote
/// candidates, which carry the selector's pick, and ends the restore with
/// the refusal only when the selector chose no remote source: one it chose
/// means it found an ordered source, so a failure to restore it, or no
/// worker able to take it now, ends the attempt as retryable. From a remote
/// candidate the unordered refusal is terminal at once
/// ([`should_try_next_restore_candidate`]).
fn source_node_refusal(kind: &DirectRestoreCandidateKind, status: &tonic::Status) -> bool {
    matches!(kind, DirectRestoreCandidateKind::SourceNode)
        && (pplx_space_sbx_mgr_client::status_is_restore_source_unordered(status)
            || status.code() == Code::NotFound)
}

/// The source node's refusal ([`source_node_refusal`]) that ends a restore
/// whose candidates all failed: only when the selector chose no remote
/// source.
fn terminal_source_refusal(
    source_refusal: Option<tonic::Status>,
    remote_source_selected: bool,
) -> Option<tonic::Status> {
    source_refusal.filter(|_| !remote_source_selected)
}

fn direct_route_generation_reservation_error(error: DbError) -> SubstrateError {
    // Retryable but not a lock race, so these three keep the unmarked
    // `Unavailable` rather than joining the contention set: `57014` counts
    // because this reservation is a short CAS, so a statement-timeout
    // cancellation means the row was contended rather than the statement being
    // inherently slow, and a transport error or a drained pool is worth one
    // more attempt on a fresh connection. None of the three should reach the
    // client as `LockContention`, whose one-second `Retry-After` would answer
    // pool exhaustion by synchronising the stalled callers' return
    // (see `pplx_space_substrate::controller_error::db_contention_error`).
    if matches!(
        error.kind(),
        DbErrorKind::Io | DbErrorKind::PoolTimedOut | DbErrorKind::QueryCanceled
    ) {
        return SubstrateError::Unavailable {
            message: format!("failed to reserve Direct route identity: {error}"),
        };
    }
    // The contention SQLSTATEs, and every other database error, from here.
    substrate_db_error("failed to reserve Direct route identity", &error)
}

fn restore_status_error(status: &tonic::Status) -> SubstrateError {
    if pplx_space_sbx_mgr_client::status_is_restore_source_unordered(status) {
        return SubstrateError::RestoreContextUnavailable {
            message: status.message().to_owned(),
        };
    }
    let message = format!("node-api restore error: {status}");
    if pplx_space_credmgr_client::status_is_invalid_key_reference(status) {
        SubstrateError::FailedPrecondition { message }
    } else if status.code() == Code::Aborted {
        SubstrateError::Unavailable { message }
    } else {
        SubstrateError::Failed { message }
    }
}

fn split_restore_attempt_timeout(total: Duration, candidate_count: usize) -> Duration {
    if candidate_count <= 1 {
        return total;
    }
    let nanos = total
        .as_nanos()
        .saturating_div(candidate_count as u128)
        .max(1);
    Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX))
}

fn timeout_secs_ceil(timeout: Duration) -> u32 {
    let seconds = timeout
        .as_secs()
        .saturating_add(u64::from(timeout.subsec_nanos() > 0))
        .max(1);
    u32::try_from(seconds).unwrap_or(u32::MAX)
}

#[derive(Debug, thiserror::Error)]
enum DirectRouteIdentityReceiptError {
    #[error(
        "node-api returned invalid direct route identity: sandbox_id does not match the requested sandbox"
    )]
    SandboxBinding,
    #[error("node-api returned invalid direct route identity: missing route_generation")]
    MissingRouteGeneration,
    #[error("node-api returned invalid direct route identity: {0}")]
    InvalidRouteGeneration(#[from] RouteGenerationParseError),
    #[error("node-api returned invalid direct route identity: missing current_node_id")]
    MissingCurrentNodeId,
    #[error("node-api returned invalid direct route identity: invalid current_node_id: {0}")]
    InvalidCurrentNodeId(#[source] pplx_space_accounts::AuthIdParseError),
    #[error("node-api returned invalid direct route identity: missing execution_generation")]
    MissingExecutionGeneration,
    #[error("node-api returned invalid direct route identity: {0}")]
    InvalidExecutionGeneration(#[from] ExecutionGenerationParseError),
    #[error("node-api returned invalid direct route identity: missing activation_attempt_id")]
    MissingActivationAttemptId,
    #[error("node-api returned invalid direct route identity: invalid activation_attempt_id: {0}")]
    InvalidActivationAttemptId(#[source] uuid::Error),
    #[error("node-api returned invalid direct route identity: unknown substrate_kind {0}")]
    UnknownSubstrateKind(i32),
    #[error("node-api returned invalid direct route identity: expected direct substrate, got {0}")]
    WrongSubstrateKind(&'static str),
    #[error("node-api returned invalid direct route identity: invalid pod_uid: {0}")]
    InvalidPodUid(#[from] PodUidParseError),
    #[error("node-api returned invalid direct route identity: {0}")]
    InvalidIdentity(#[from] SandboxRouteIdentityInvariantError),
}

fn parse_direct_route_identity(
    sandbox_id: SandboxId,
    identity: pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity,
) -> Result<SandboxRouteIdentity, DirectRouteIdentityReceiptError> {
    if identity
        .sandbox_id
        .as_deref()
        .is_some_and(|bound| bound.parse::<SandboxId>().ok() != Some(sandbox_id))
    {
        return Err(DirectRouteIdentityReceiptError::SandboxBinding);
    }
    let route_generation = identity
        .route_generation
        .ok_or(DirectRouteIdentityReceiptError::MissingRouteGeneration)?
        .try_into()?;
    let current_node_id = identity
        .current_node_id
        .as_deref()
        .ok_or(DirectRouteIdentityReceiptError::MissingCurrentNodeId)?
        .parse::<NodeId>()
        .map_err(DirectRouteIdentityReceiptError::InvalidCurrentNodeId)?;
    let execution_generation = identity
        .execution_generation
        .ok_or(DirectRouteIdentityReceiptError::MissingExecutionGeneration)?
        .try_into()?;
    let activation_attempt_id = identity
        .activation_attempt_id
        .as_deref()
        .ok_or(DirectRouteIdentityReceiptError::MissingActivationAttemptId)?
        .parse::<SandboxActivationAttemptId>()
        .map_err(DirectRouteIdentityReceiptError::InvalidActivationAttemptId)?;
    let substrate_kind =
        pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind::try_from(identity.substrate_kind)
            .map_err(|_| {
            DirectRouteIdentityReceiptError::UnknownSubstrateKind(identity.substrate_kind)
        })?;
    if substrate_kind != pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind::Direct {
        return Err(DirectRouteIdentityReceiptError::WrongSubstrateKind(
            substrate_kind.as_str_name(),
        ));
    }
    let pod_uid = identity.pod_uid.as_deref().map(PodUid::parse).transpose()?;
    Ok(SandboxRouteIdentity::try_new(
        sandbox_id,
        route_generation,
        current_node_id,
        NodeManagedBy::Space,
        execution_generation,
        activation_attempt_id,
        pod_uid,
    )?)
}

/// The sbx-mgr substrate of a stored route identity's `substrate_kind` text,
/// or `None` for text that names no substrate.
fn route_identity_substrate_kind(
    substrate_kind: &str,
) -> Option<pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind> {
    match substrate_kind.parse::<SubstrateKind>() {
        Ok(SubstrateKind::Space) => {
            Some(pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind::Direct)
        }
        Ok(SubstrateKind::Kubernetes) => {
            Some(pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind::Kubernetes)
        }
        Err(_) => None,
    }
}

const LEGACY_DIRECT_EXECUTION_GENERATION: u64 = 1;

fn receipt_execution_generation(identity: Option<&SandboxRouteIdentity>) -> u64 {
    identity
        .and_then(|identity| u64::try_from(identity.execution_generation().get()).ok())
        .unwrap_or(LEGACY_DIRECT_EXECUTION_GENERATION)
}

fn direct_lease_completion(
    confirmed: Option<&SandboxRouteIdentity>,
    reserved: Option<&pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity>,
) -> Option<pplx_space_substrate::ActivationLeaseCompletion> {
    if let Some(id) = confirmed {
        return Some(pplx_space_substrate::ActivationLeaseCompletion {
            generation: id.execution_generation().get(),
            attempt_id: id.activation_attempt_id(),
        });
    }
    let reserved = reserved?;
    let attempt_uuid = Uuid::parse_str(reserved.activation_attempt_id.as_deref()?).ok()?;
    Some(pplx_space_substrate::ActivationLeaseCompletion {
        generation: reserved.execution_generation?,
        attempt_id: SandboxActivationAttemptId::from_uuid(attempt_uuid),
    })
}

fn direct_restore_start_request(
    sandbox_id: SandboxId,
    vcpu: Option<u32>,
    blocking: bool,
    ready_timeout: Duration,
    candidate: &DirectRestoreCandidate,
    route_identity: Option<pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity>,
) -> StartRequest {
    let mut request = pplx_space_sbx_mgr_client::direct_restore_start_request(
        sandbox_id.to_string(),
        blocking,
        Some(timeout_secs_ceil(ready_timeout)),
        candidate.storage_uri.clone(),
        candidate
            .storage_uri
            .as_ref()
            .and_then(|_| candidate.source_node_id.map(|node_id| node_id.to_string())),
    );
    request.route_identity = route_identity;
    request.vcpu = vcpu;
    request
}

fn paused_restore_request(request: StartRequest) -> pplx_space_sbx_mgr_client::proto::WakeRequest {
    use pplx_space_sbx_mgr_client::proto::{WakeRequest, WakeStartContext, WakeTargetState};
    WakeRequest {
        sandbox_id: request.sandbox_id,
        blocking: true,
        target_state: WakeTargetState::Paused as i32,
        start_context: Some(WakeStartContext {
            vcpu: request.vcpu,
            route_identity: request.route_identity,
            suspend_restore_storage_uri: request.suspend_restore_storage_uri,
            suspend_restore_source_node: request.suspend_restore_source_node,
            activation_auto_lifecycle: request.activation_auto_lifecycle,
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn direct_wake_request(
    sandbox_id: SandboxId,
    vcpu: Option<u32>,
    route_identity: Option<pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity>,
    wake_activity: Option<ExecutionActivityKind>,
) -> pplx_space_sbx_mgr_client::proto::WakeRequest {
    pplx_space_sbx_mgr_client::proto::WakeRequest {
        implicit_wake_source: wake_activity.map_or(0, ExecutionActivityKind::wake_source),
        sandbox_id: sandbox_id.to_string(),
        blocking: true,
        start_context: (route_identity.is_some() || vcpu.is_some()).then(|| {
            pplx_space_sbx_mgr_client::proto::WakeStartContext {
                route_identity,
                vcpu,
                ..Default::default()
            }
        }),
        target_state: 0,
        runtime_upgrade: None,
    }
}

/// What a wake does after catching up an unplaced row's route identity to
/// the live record it adopts (`DirectSubstrate::catch_up_route_identity`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RouteCatchUp {
    /// The route identity needs no catch-up: adopt the record as read.
    NotNeeded,
    /// The record's worker returned this receipt: adopt its execution.
    CaughtUp { execution_generation: i64 },
    /// The record no longer runs: restore.
    NotRunning,
}

/// Whether waking `resident` restores or starts it, which sandbox-manager
/// admits only with a reserved route identity.
fn resident_is_dormant(resident: &pplx_space_sbx_mgr_client::proto::SandboxInfo) -> bool {
    use pplx_space_sbx_mgr_client::proto::SandboxLifecycleState;
    matches!(
        resident
            .lifecycle
            .and_then(|state| SandboxLifecycleState::try_from(state).ok()),
        Some(
            SandboxLifecycleState::Suspended
                | SandboxLifecycleState::Stopped
                | SandboxLifecycleState::Created
        )
    )
}

/// Whether `lifecycle` is in the live set: a record running a VM, or moving
/// into or out of one. A lifecycle outside it does not prove the VM stopped:
/// a quarantine after an unconfirmed pause may still hold one. A restore's
/// `Start` always carries a newly reserved execution
/// generation: a started record running another execution refuses it, and a
/// `Restoring` record resumes its interrupted restore instead of starting
/// that one. A restore on another worker would run a second copy, so such a
/// record is adopted when its fence allows
/// (`DirectSubstrate::adopt_live_source_record`), and a cross-node restore's
/// cleanup never deletes a record in this set.
fn lifecycle_holds_live_runtime(
    lifecycle: pplx_space_sbx_mgr_client::proto::SandboxLifecycleState,
) -> bool {
    use pplx_space_sbx_mgr_client::proto::SandboxLifecycleState;
    matches!(
        lifecycle,
        SandboxLifecycleState::Creating
            | SandboxLifecycleState::Starting
            | SandboxLifecycleState::Started
            | SandboxLifecycleState::Stopping
            | SandboxLifecycleState::Pausing
            | SandboxLifecycleState::Paused
            | SandboxLifecycleState::Resuming
            | SandboxLifecycleState::Checkpointing
            | SandboxLifecycleState::Suspending
            | SandboxLifecycleState::Restoring
    )
}

/// The execution generation of a record a wake may adopt
/// (`DirectSubstrate::adopt_live_source_record`): one no operation owns, in
/// a lifecycle that holds a live runtime, that reports its execution.
fn adoptable_execution_generation(
    record: &pplx_space_sbx_mgr_client::proto::SandboxInfo,
) -> Option<i64> {
    record
        .observed_status()
        .is_ok_and(|status| status.unowned().is_some_and(lifecycle_holds_live_runtime))
        .then_some(record.execution_generation)
        .flatten()
}

/// The restore's `Start` checks no wake policy, so an implicit wake of an
/// unplaced row checks the record on the node holding its local state. A
/// dormant record under a Local override that denies `activity` refuses the
/// wake, as that worker's Wake would for a placed row. Under Cluster
/// authority, the caller has already checked the policy.
fn refuse_wake_denied_by_local_override(
    sandbox_id: SandboxId,
    node_id: NodeId,
    record: &pplx_space_sbx_mgr_client::proto::SandboxInfo,
    activity: ExecutionActivityKind,
) -> Result<(), SubstrateError> {
    use pplx_space_sbx_mgr_client::proto::SandboxLifecycleState;

    // The worker refuses a Created, Stopped, Paused or Suspended record its
    // policy denies. Any other record is adopted, and its worker's Wake
    // applies its own policy, or restored.
    if !matches!(
        record
            .lifecycle
            .and_then(|state| SandboxLifecycleState::try_from(state).ok()),
        Some(
            SandboxLifecycleState::Created
                | SandboxLifecycleState::Stopped
                | SandboxLifecycleState::Paused
                | SandboxLifecycleState::Suspended
        )
    ) {
        return Ok(());
    }
    if !matches!(
        PolicyAuthority::from_optional_proto(record.auto_lifecycle_authority),
        Ok(Some(PolicyAuthority::Local))
    ) {
        return Ok(());
    }
    let Some(policy) = record.auto_lifecycle.as_ref() else {
        return Ok(());
    };
    let policy = match policy_from_proto(policy) {
        Ok(policy) => policy,
        Err(error) => {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                node_id = %node_id,
                %error,
                "suspended record reported an invalid local wake policy; waking under the cluster policy"
            );
            return Ok(());
        }
    };
    if activity.allows_implicit_wake(&policy) {
        return Ok(());
    }
    Err(SubstrateError::Conflict {
        message: format!(
            "automatic wake of sandbox {sandbox_id} is disabled by its node's local auto-lifecycle policy"
        ),
    })
}

/// The record `client`'s node holds for `sandbox_id`, if it holds one.
async fn node_sandbox_record(
    client: &mut RuntimeClient,
    sandbox_id: SandboxId,
) -> Result<Option<pplx_space_sbx_mgr_client::proto::SandboxInfo>, SubstrateError> {
    match client
        .sandbox_state(pplx_space_sbx_mgr_client::proto::StateRequest {
            sandbox_ids: vec![sandbox_id.to_string()],
        })
        .await
    {
        Ok(response) => Ok(response
            .into_inner()
            .sandboxes
            .into_iter()
            .find(|row| row.sandbox_id == sandbox_id.to_string())),
        Err(status) if status.code() == Code::NotFound => Ok(None),
        Err(status) => Err(SubstrateError::Unavailable {
            message: format!("node-api state error: {status}"),
        }),
    }
}

fn wake_requires_restore(status: &tonic::Status) -> bool {
    status.code() == Code::NotFound
}

fn wake_rpc_error(
    status: &tonic::Status,
    wake_activity: Option<ExecutionActivityKind>,
) -> SubstrateError {
    // The worker's effective policy refused an implicit wake. That is a
    // terminal policy answer, not a transient runtime failure.
    if wake_activity.is_some() && status.code() == Code::FailedPrecondition {
        return SubstrateError::Conflict {
            message: status.message().to_string(),
        };
    }
    SubstrateError::Failed {
        message: format!("node-api wake error: {status}"),
    }
}

fn wake_lifecycle_allows_restore_fallback(lifecycle: &str) -> bool {
    matches!(
        lifecycle.parse::<SandboxLifecycle>(),
        Ok(SandboxLifecycle::Suspended | SandboxLifecycle::Restoring)
    )
}

fn wake_response_requires_activation_identity(response: &WakeResponse) -> bool {
    response.route_identity.is_none()
        && WakeTransition::try_from(response.transition).is_ok_and(wake_transition_activates)
}

/// Whether a committed receipt writes the record
/// (`sandboxes.activating_client_id`). The record follows the runtime, so only
/// a receipt for a node response that started or restored a VM writes it, with
/// the client id the activation resolved to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReceiptRecord<'a> {
    /// The response created no runtime, or the activation has nothing of its
    /// own to record: an inheriting activation that found the record `NULL`,
    /// or one that never resolved it.
    Unchanged,
    /// Set the record to this client id.
    Write(&'a ClientId),
}

impl<'a> ReceiptRecord<'a> {
    /// The record a runtime this activation created carries.
    fn for_runtime(charge: &'a RecoveryCharge) -> Self {
        match charge.attribution().key() {
            KeyResolution::Resolved(Some(id)) => Self::Write(id),
            KeyResolution::Resolved(None) | KeyResolution::Unresolved => Self::Unchanged,
        }
    }

    /// A resident start writes only when it's charged, here or upstream.
    fn for_start(charge: &'a RecoveryCharge) -> Self {
        match charge.state() {
            ChargeState::Enforce | ChargeState::Paid => Self::for_runtime(charge),
            ChargeState::Exempt => Self::Unchanged,
        }
    }

    /// A wake writes only when it started or restored the VM: `transition` is
    /// the answer whose receipt is committed, and `activated_earlier` says
    /// whether an earlier, identity-free answer in the same wake already did.
    fn for_wake(self, transition: WakeTransition, activated_earlier: bool) -> Self {
        if activated_earlier || wake_transition_activates(transition) {
            self
        } else {
            Self::Unchanged
        }
    }

    /// Write the record, unless attribution is off: then no receipt writes it.
    async fn write(
        self,
        attribution: pplx_space_substrate::ActivationClientAttribution,
        connection: &mut Tx<'_>,
        sandbox_id: SandboxId,
    ) -> Result<(), SubstrateError> {
        if !attribution.is_enabled() {
            return Ok(());
        }
        if let Self::Write(client_id) = self {
            set_activating_client(connection, sandbox_id, Some(client_id))
                .await
                .db_context("failed to record the activating client")?;
        }
        Ok(())
    }
}

fn wake_transition_activates(transition: WakeTransition) -> bool {
    matches!(transition, WakeTransition::Restore | WakeTransition::Start)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DirectRouteIdentityOperation {
    Create,
    Rollback,
    Start,
    Resume,
    Wake,
}

async fn persist_monotonic_direct_route_identity<C>(
    connection: &mut C,
    identity: &SandboxRouteIdentity,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: pplx_space_postgres_pool::Executor<'a>,
{
    if !route_identities::store_unless_newer(&mut *connection, identity).await? {
        return Ok(false);
    }
    route_provenance::retain_generations(
        connection,
        identity.sandbox_id(),
        identity.route_generation(),
        identity.execution_generation(),
    )
    .await?;
    Ok(true)
}

impl DirectRouteIdentityOperation {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Rollback => "rollback",
            Self::Start => "start",
            Self::Resume => "resume",
            Self::Wake => "wake",
        }
    }
}

impl fmt::Display for DirectRouteIdentityOperation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkerCandidateSource {
    CachedTemplate,
    PullOnCreate,
}

impl WorkerCandidateSource {
    fn as_str(self) -> &'static str {
        match self {
            Self::CachedTemplate => "cached_template",
            Self::PullOnCreate => "pull_on_create",
        }
    }

    fn request_timeout(self) -> Duration {
        match self {
            Self::CachedTemplate => DIRECT_NODE_RPC_TIMEOUT,
            Self::PullOnCreate => DIRECT_PULL_ON_CREATE_RPC_TIMEOUT,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CachedWorkerFailure {
    Full,
    Draining,
    Unavailable,
    Degraded,
}

impl CachedWorkerFailure {
    fn scheduling_status(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::Draining => "draining",
            Self::Unavailable => "unavailable",
            Self::Degraded => "degraded",
        }
    }

    fn reachable(self) -> bool {
        !matches!(self, Self::Unavailable)
    }
}

fn cached_worker_failure_from_create_status(status: &tonic::Status) -> Option<CachedWorkerFailure> {
    if pplx_space_credmgr_client::status_is_invalid_key_reference(status)
        || pplx_space_sbx_mgr_client::is_template_policy_dependency(status)
    {
        return None;
    }
    match status.code() {
        Code::ResourceExhausted => {
            if status.message().to_ascii_lowercase().contains("drain") {
                Some(CachedWorkerFailure::Draining)
            } else {
                Some(CachedWorkerFailure::Full)
            }
        }
        Code::Unavailable | Code::DeadlineExceeded => Some(CachedWorkerFailure::Unavailable),
        Code::FailedPrecondition | Code::Internal => Some(CachedWorkerFailure::Degraded),
        _ => None,
    }
}

fn direct_status_error(status: tonic::Status, message: String) -> SubstrateError {
    if pplx_space_credmgr_client::status_is_invalid_key_reference(&status) {
        return SubstrateError::FailedPrecondition { message };
    }
    SubstrateError::Failed { message }
}

fn direct_create_status_error(status: tonic::Status) -> SubstrateError {
    let message = format!("node-api create error: {status}");
    direct_status_error(status, message)
}

fn direct_create_start_status_error(status: tonic::Status) -> SubstrateError {
    let message = format!("node-api start error: {status}");
    direct_status_error(status, message)
}

impl DirectSubstrate {
    async fn activation_vcpu(&self, sandbox_id: SandboxId) -> Result<Option<u32>, SubstrateError> {
        let sandbox = pplx_space_substrate::fetch_sandbox(&self.pool, sandbox_id)
            .await
            .db_context("failed to reload activation CPU allocation")?
            .ok_or_else(|| SubstrateError::NotFound {
                message: format!("sandbox not found: {sandbox_id}"),
            })?;
        Ok(sandbox.vcpu.and_then(|value| u32::try_from(value).ok()))
    }

    async fn wake_request_with_policy(
        &self,
        sandbox: &Sandbox,
        client: &RuntimeClient,
        observed: Option<u64>,
        route_identity: Option<pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity>,
        expected_execution_generation: Option<i64>,
        activity: Option<ExecutionActivityKind>,
    ) -> Result<pplx_space_sbx_mgr_client::proto::WakeRequest, SubstrateError> {
        let sandbox_id = sandbox.id;
        let vcpu = sandbox.vcpu.and_then(|value| u32::try_from(value).ok());
        let mut request = direct_wake_request(sandbox_id, vcpu, route_identity, activity);
        let context = request.start_context.get_or_insert_default();
        context.activation_auto_lifecycle = Some(
            pplx_space_substrate::activation_policy(&self.pool, sandbox_id, client, observed)
                .await?
                .into(),
        );
        context.expected_execution_generation = expected_execution_generation;
        Ok(request)
    }

    pub fn new(pool: impl Into<Db>) -> Self {
        Self {
            pool: pool.into(),
            worker_channels: std::sync::Arc::new(crate::worker_channels::WorkerChannels::new(
                DIRECT_NODE_CONNECT_TIMEOUT,
                DIRECT_NODE_RPC_TIMEOUT,
            )),
            builder_connect_retry_policy:
                pplx_space_common_grpc::DEFAULT_TCP_GRPC_CONNECT_RETRY_POLICY,
            rollback_delete_timeout: DIRECT_NODE_RPC_TIMEOUT,
            environment_placement: EnvironmentPlacementGate::default(),
            #[cfg(test)]
            recorded_refusals: Default::default(),
            activation_client_attribution:
                pplx_space_substrate::ActivationClientAttribution::Disabled,
        }
    }

    pub fn environment_placement(&self) -> EnvironmentPlacementGate {
        self.environment_placement
    }

    /// Place bound work under `gate`.
    pub fn with_environment_placement_gate(mut self, gate: EnvironmentPlacementGate) -> Self {
        self.environment_placement = gate;
        self
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_rollback_delete_timeout(mut self, timeout: Duration) -> Self {
        self.rollback_delete_timeout = timeout;
        self
    }

    /// [`record_refusals`](pplx_space_substrate_placement::environment_placement::record_refusals)
    /// under this substrate's gate.
    fn record_environment_refusals<'a>(
        &self,
        path: EnvironmentPlacementPath,
        candidates: impl IntoIterator<Item = (NodeId, Option<&'a str>)>,
    ) {
        let recorded = pplx_space_substrate_placement::environment_placement::record_refusals(
            self.environment_placement,
            path,
            candidates,
        );
        #[cfg(test)]
        self.recorded_refusals
            .lock()
            .expect("recorded refusals")
            .extend(
                recorded
                    .into_iter()
                    .map(|(label, node)| (path, label, node)),
            );
        #[cfg(not(test))]
        drop(recorded);
    }

    /// What [`Self::record_environment_refusals`] has recorded so far, as
    /// (statement, reason label, node).
    #[cfg(test)]
    pub(crate) fn recorded_refusals(
        &self,
    ) -> Vec<(EnvironmentPlacementPath, &'static str, NodeId)> {
        self.recorded_refusals
            .lock()
            .expect("recorded refusals")
            .clone()
    }

    /// The `candidates` the environment gate admits on `path`, and whether
    /// any has a refusal: on drops a refused candidate, and shadow records
    /// it.
    fn admit_environment_candidates(
        &self,
        path: EnvironmentPlacementPath,
        candidates: Vec<GatedDirectNode>,
    ) -> (Vec<DirectNode>, bool) {
        let refuses = self.environment_placement.refuses();
        let refused = candidates
            .iter()
            .any(|candidate| candidate.environment_refusal.is_some());
        let candidates = candidates
            .into_iter()
            .filter(|candidate| !refuses || candidate.environment_refusal.is_none())
            .collect();
        (self.take_environment_refusals(path, candidates), refused)
    }

    /// [`Self::record_environment_refusals`] for plain node candidates.
    fn take_environment_refusals(
        &self,
        path: EnvironmentPlacementPath,
        candidates: Vec<GatedDirectNode>,
    ) -> Vec<DirectNode> {
        self.record_environment_refusals(
            path,
            candidates
                .iter()
                .map(|candidate| (candidate.id, candidate.environment_refusal.as_deref())),
        );
        candidates.into_iter().map(DirectNode::from).collect()
    }

    /// Dial builders under `policy`. A test whose builder refuses every
    /// connection sets a short one, so the dial gives up in milliseconds
    /// rather than after the default policy's ten seconds of retries.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_builder_connect_retry_policy(
        mut self,
        policy: pplx_space_common_grpc::GrpcRetryPolicy,
    ) -> Self {
        self.builder_connect_retry_policy = policy;
        self
    }

    pub fn with_activation_client_attribution(
        mut self,
        attribution: pplx_space_substrate::ActivationClientAttribution,
    ) -> Self {
        self.activation_client_attribution = attribution;
        self
    }

    /// Direct keeps no per-client inventory of live executions, so it can't
    /// count a client's live sandboxes (see the gap table above).
    pub fn live_sandboxes_for_client(&self) -> pplx_space_substrate::LiveSandboxCount {
        pplx_space_substrate::LiveSandboxCount::Unknown(
            pplx_space_substrate::LiveSandboxCountUnknown::Unsupported,
        )
    }

    pub fn activation_client_attribution(
        &self,
    ) -> pplx_space_substrate::ActivationClientAttribution {
        self.activation_client_attribution
    }

    async fn persist_route_identity_receipt(
        &self,
        sandbox_id: SandboxId,
        expected_node_id: NodeId,
        response_sandbox_id: &str,
        route_identity: Option<pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity>,
        operation: DirectRouteIdentityOperation,
        record: ReceiptRecord<'_>,
    ) -> Result<Option<SandboxRouteIdentity>, SubstrateError> {
        if response_sandbox_id != sandbox_id.to_string() {
            return self
                .clear_direct_route_identity_then_fail(
                    sandbox_id,
                    SubstrateError::Failed {
                message: format!(
                    "node-api {operation} returned sandbox {response_sandbox_id}, expected {sandbox_id}"
                ),
                    },
                )
                .await;
        }
        let Some(identity) = route_identity else {
            // A successful activation through an older sandbox-manager must
            // not leave a strict receipt from the previous incarnation live.
            // A start or wake writes no record either: the record rides only
            // with an accepted route identity, so the previous one stays.
            self.clear_direct_route_identity(sandbox_id).await?;
            return Ok(None);
        };
        let identity = match parse_direct_route_identity(sandbox_id, identity) {
            Ok(identity) => identity,
            Err(error) => {
                return self
                    .clear_direct_route_identity_then_fail(
                        sandbox_id,
                        SubstrateError::Failed {
                            message: error.to_string(),
                        },
                    )
                    .await;
            }
        };
        if identity.current_node_id() != expected_node_id {
            return self
                .clear_direct_route_identity_then_fail(
                    sandbox_id,
                    SubstrateError::Failed {
                        message: format!(
                            "node-api {operation} route identity targets node {}, expected {expected_node_id}",
                            identity.current_node_id()
                        ),
                    },
                )
                .await;
        }
        let mut transaction = self
            .pool
            .begin()
            .await
            .db_context("failed to begin direct route identity transaction")?;
        // The record first: when it changes, it takes the `sandboxes` row lock
        // before the route identity rows, the order the owned restore receipt
        // uses. A refused upsert below rolls it back with the rest of the
        // transaction.
        record
            .write(
                self.activation_client_attribution(),
                &mut transaction,
                sandbox_id,
            )
            .await?;
        let persisted = route_identities::accept_receipt(&mut transaction, &identity)
            .await
            .db_context("failed to persist direct route identity")?;
        if !persisted {
            return Err(SubstrateError::Failed {
                message: format!(
                    "refused stale direct route identity receipt for sandbox {sandbox_id}"
                ),
            });
        }
        route_provenance::retain_generations(
            &mut transaction,
            identity.sandbox_id(),
            identity.route_generation(),
            identity.execution_generation(),
        )
        .await
        .db_context("failed to retain direct route provenance")?;
        transaction
            .commit()
            .await
            .db_context("failed to commit direct route identity")?;
        Ok(Some(identity))
    }

    async fn persist_owned_restore_route_identity_receipt(
        &self,
        sandbox_id: SandboxId,
        expected_node_id: NodeId,
        response: &pplx_space_sbx_mgr_client::proto::StartResponse,
        supplied_identity: pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity,
        lease: DirectRestoreLease,
        record: ReceiptRecord<'_>,
    ) -> Result<Option<SandboxRouteIdentity>, SubstrateError> {
        // During a rolling deploy, an older sandbox-manager can apply the
        // supplied identity without returning a receipt. The API still owns
        // the exact identity it sent and can persist it under the restore
        // lease; a returned receipt remains authoritative when present.
        let identity = response.route_identity.clone().unwrap_or(supplied_identity);
        let identity = parse_direct_route_identity(sandbox_id, identity).map_err(|error| {
            SubstrateError::Failed {
                message: error.to_string(),
            }
        })?;
        if response.sandbox_id != sandbox_id.to_string() {
            return Err(SubstrateError::Failed {
                message: format!(
                    "node-api restore returned sandbox {}, expected {sandbox_id}",
                    response.sandbox_id
                ),
            });
        }
        if identity.current_node_id() != expected_node_id {
            return Err(SubstrateError::Failed {
                message: format!(
                    "node-api restore route identity targets node {}, expected {expected_node_id}",
                    identity.current_node_id()
                ),
            });
        }
        let mut transaction = self
            .pool
            .begin()
            .await
            .db_context("failed to begin owned direct restore transaction")?;
        let owns_restore =
            sandbox_direct::lock_restore_lease_owner(&mut transaction, sandbox_id, lease.token)
                .await
                .db_context("failed to validate direct restore ownership")?;
        if !owns_restore {
            return Err(SubstrateError::restore_in_flight(format!(
                "direct restore ownership changed for sandbox {sandbox_id}"
            )));
        }
        let persisted = persist_monotonic_direct_route_identity(&mut transaction, &identity)
            .await
            .db_context("failed to persist owned direct restore receipt")?;
        if !persisted {
            return Err(SubstrateError::Failed {
                message: format!("refused stale direct restore receipt for sandbox {sandbox_id}"),
            });
        }
        let placed = sandbox_direct::place_owned_restore_receipt(
            &mut transaction,
            sandbox_id,
            expected_node_id,
            lease.token,
        )
        .await
        .db_context("failed to persist owned direct restore placement")?;
        if !placed {
            return Err(SubstrateError::restore_in_flight(format!(
                "direct restore ownership changed for sandbox {sandbox_id}"
            )));
        }
        record
            .write(
                self.activation_client_attribution(),
                &mut transaction,
                sandbox_id,
            )
            .await?;
        transaction
            .commit()
            .await
            .db_context("failed to commit owned direct restore receipt")?;
        Ok(Some(identity))
    }

    async fn persist_start_route_identity(
        &self,
        sandbox_id: SandboxId,
        expected_node_id: NodeId,
        response: &pplx_space_sbx_mgr_client::proto::StartResponse,
        record: ReceiptRecord<'_>,
    ) -> Result<Option<SandboxRouteIdentity>, SubstrateError> {
        self.persist_route_identity_receipt(
            sandbox_id,
            expected_node_id,
            &response.sandbox_id,
            response.route_identity.clone(),
            DirectRouteIdentityOperation::Start,
            record,
        )
        .await
    }

    async fn load_active_direct_route_identity(
        &self,
        sandbox_id: SandboxId,
        expected_node_id: NodeId,
    ) -> Result<Option<SandboxRouteIdentity>, SubstrateError> {
        let row = route_identities::get(&self.pool, sandbox_id)
            .await
            .db_context_with(|| {
                format!("failed to load current Direct route identity for sandbox {sandbox_id}")
            })?;
        let Some(route_identities::RouteIdentityRow {
            route_generation,
            current_node_id,
            substrate_kind,
            execution_generation,
            activation_attempt_id,
            pod_uid,
        }) = row
        else {
            return Ok(None);
        };
        if current_node_id != expected_node_id.as_uuid() {
            return Err(SubstrateError::Failed {
                message: format!(
                    "current Direct route identity for sandbox {sandbox_id} targets node {current_node_id}, expected {expected_node_id}"
                ),
            });
        }
        let Some(substrate_kind) = route_identity_substrate_kind(&substrate_kind) else {
            return Err(SubstrateError::Failed {
                message: format!(
                    "current Direct route identity for sandbox {sandbox_id} has invalid substrate {substrate_kind:?}"
                ),
            });
        };
        let route_generation = u64::try_from(route_generation).map_err(|_| {
            SubstrateError::Failed {
                message: format!(
                    "current Direct route identity for sandbox {sandbox_id} has invalid route generation {route_generation}"
                ),
            }
        })?;
        parse_direct_route_identity(
            sandbox_id,
            pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity {
                sandbox_id: None,
                route_generation: Some(route_generation),
                current_node_id: Some(current_node_id.to_string()),
                substrate_kind: substrate_kind as i32,
                execution_generation: Some(execution_generation),
                activation_attempt_id: Some(activation_attempt_id.to_string()),
                pod_uid,
            },
        )
        .map(Some)
        .map_err(|error| SubstrateError::Failed {
            message: error.to_string(),
        })
    }

    async fn persist_wake_route_identity(
        &self,
        sandbox_id: SandboxId,
        expected_node_id: NodeId,
        response: &WakeResponse,
        record: ReceiptRecord<'_>,
        activated_earlier: bool,
    ) -> Result<Option<SandboxRouteIdentity>, SubstrateError> {
        let transition =
            WakeTransition::try_from(response.transition).map_err(|_| SubstrateError::Failed {
                message: format!(
                    "node-api wake returned unknown transition {}",
                    response.transition
                ),
            })?;
        let record = record.for_wake(transition, activated_earlier);
        match (transition, response.route_identity.clone()) {
            (WakeTransition::Unspecified, _) => Err(SubstrateError::Failed {
                message: "node-api wake omitted its transition".to_string(),
            }),
            (_, Some(identity)) => {
                self.persist_route_identity_receipt(
                    sandbox_id,
                    expected_node_id,
                    &response.sandbox_id,
                    Some(identity),
                    DirectRouteIdentityOperation::Wake,
                    record,
                )
                .await
            }
            (WakeTransition::Restore | WakeTransition::Start, None) => {
                self.persist_route_identity_receipt(
                    sandbox_id,
                    expected_node_id,
                    &response.sandbox_id,
                    None,
                    DirectRouteIdentityOperation::Wake,
                    record,
                )
                .await
            }
            (WakeTransition::Noop | WakeTransition::Resume | WakeTransition::Wait, None) => {
                if response.sandbox_id != sandbox_id.to_string() {
                    return Err(SubstrateError::Failed {
                        message: format!(
                            "node-api wake returned sandbox {}, expected {sandbox_id}",
                            response.sandbox_id
                        ),
                    });
                }
                self.load_active_direct_route_identity(sandbox_id, expected_node_id)
                    .await
            }
        }
    }

    async fn reserve_direct_activation_route_identity(
        &self,
        sandbox_id: SandboxId,
        target_node_id: NodeId,
    ) -> Result<pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity, SubstrateError> {
        self.recover_direct_route_provenance(sandbox_id).await?;
        let reserved = self
            .advance_direct_activation_route_generation(sandbox_id)
            .await?;
        let (route_generation, execution_generation) =
            reserved.ok_or_else(|| SubstrateError::Failed {
                message: format!("sandbox {sandbox_id} has no recoverable direct route provenance"),
            })?;
        let route_generation =
            u64::try_from(route_generation).map_err(|_| SubstrateError::Failed {
                message: "direct restore route generation is out of range".to_string(),
            })?;
        Ok(pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity {
            sandbox_id: None,
            route_generation: Some(route_generation),
            current_node_id: Some(target_node_id.to_string()),
            substrate_kind: pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind::Direct as i32,
            execution_generation: Some(execution_generation),
            activation_attempt_id: Some(SandboxActivationAttemptId::new().to_string()),
            pod_uid: None,
        })
    }

    pub async fn reserve_rollback_route_identity(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity, SubstrateError> {
        let node = self.sandbox_node(sandbox_id).await?;
        self.reserve_direct_activation_route_identity(sandbox_id, node.id)
            .await
    }

    pub async fn persist_rollback_route_identity(
        &self,
        sandbox_id: SandboxId,
        route_identity: Option<pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity>,
    ) -> Result<(), SubstrateError> {
        let node = self.sandbox_node(sandbox_id).await?;
        self.persist_route_identity_receipt(
            sandbox_id,
            node.id,
            &sandbox_id.to_string(),
            route_identity,
            DirectRouteIdentityOperation::Rollback,
            ReceiptRecord::Unchanged,
        )
        .await?;
        Ok(())
    }

    /// Whether `sandbox_id`'s Direct route provenance and active route identity
    /// in `tx` still belong to `fence` (`None` when a successor generation or
    /// attempt has taken over).
    pub async fn verify_create_rollback_execution_in(
        &self,
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
        fence: pplx_space_sandbox_store::create::CreateRollbackFence,
    ) -> Result<Option<()>, SubstrateError> {
        let provenance_generation =
            route_provenance::last_execution_generation(&mut *tx, sandbox_id)
                .await
                .db_context("failed to inspect direct route provenance for create rollback")?;
        let route_row = route_identities::get(&mut *tx, sandbox_id)
            .await
            .db_context("failed to inspect direct route identity for create rollback")?;
        let generation_matches = fence.execution_generation.is_none_or(|expected| {
            provenance_generation.is_none_or(|actual| actual == expected)
                && route_row
                    .as_ref()
                    .is_none_or(|row| row.execution_generation <= expected)
        });
        let attempt_matches = fence.activation_attempt_id.is_none_or(|expected| {
            route_row.as_ref().is_none_or(|row| {
                fence
                    .execution_generation
                    .is_some_and(|g| row.execution_generation < g)
                    || row.activation_attempt_id == expected.as_uuid()
            })
        });
        Ok((generation_matches && attempt_matches).then_some(()))
    }

    async fn ensure_not_deleting_for_route_reservation(
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
    ) -> Result<(), SubstrateError> {
        let lc = pplx_space_sandbox_store::row_locks::lock_lifecycle_no_key_update(tx, sandbox_id)
            .await
            .map_err(direct_route_generation_reservation_error)?;
        if lc.as_deref() == Some(SandboxLifecycle::Deleting.as_str()) {
            return Err(SubstrateError::Conflict {
                message: format!("sandbox {sandbox_id} is deleting"),
            });
        }
        Ok(())
    }

    async fn advance_direct_activation_route_generation(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<(i64, i64)>, SubstrateError> {
        let err = direct_route_generation_reservation_error;
        let mut tx = self.pool.begin().await.map_err(err)?;
        Self::ensure_not_deleting_for_route_reservation(&mut tx, sandbox_id).await?;
        let reserved = route_provenance::advance_generations(&mut tx, sandbox_id)
            .await
            .map_err(err)?;
        tx.commit().await.map_err(err)?;
        Ok(reserved.map(|r| (r.last_route_generation, r.last_execution_generation)))
    }

    async fn recover_direct_route_provenance(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<(), SubstrateError> {
        let mut transaction = self
            .pool
            .begin()
            .await
            .db_context("failed to begin direct route provenance recovery")?;
        Self::ensure_not_deleting_for_route_reservation(&mut transaction, sandbox_id).await?;
        let active_receipt_retained = self
            .retain_active_direct_route_provenance(&mut transaction, sandbox_id)
            .await?;
        transaction
            .commit()
            .await
            .db_context("failed to commit active direct route provenance")?;
        if active_receipt_retained {
            return Ok(());
        }

        if let Some(source_node) = self.direct_provenance_source_node(sandbox_id).await?
            && let Some((route_generation, execution_generation)) = self
                .load_direct_route_provenance_from_node(sandbox_id, &source_node)
                .await?
        {
            route_provenance::retain_generations_alone(
                &self.pool,
                sandbox_id,
                route_generation,
                execution_generation,
            )
            .await
            .db_context_with(|| {
                format!("failed to recover direct route provenance for sandbox {sandbox_id}")
            })?;
            return Ok(());
        }

        // Historical Direct activations before this allocator all used
        // generation 1. Initialize only this requested sandbox after active
        // and node-local sources have been exhausted; never scan the hot
        // sandboxes table from a startup migration.
        route_provenance::initialize(&self.pool, sandbox_id)
            .await
            .map_err(direct_route_generation_reservation_error)?;
        Ok(())
    }

    async fn load_direct_route_provenance_from_node(
        &self,
        sandbox_id: SandboxId,
        source_node: &DirectNode,
    ) -> Result<Option<(RouteGeneration, ExecutionGeneration)>, SubstrateError> {
        let endpoint = Self::endpoint(&source_node.node_api_endpoint)?;
        let mut client = connect_worker(endpoint.clone()).await.map_err(|error| {
            SubstrateError::Unavailable {
                message: format!(
                    "cannot recover direct route provenance for sandbox {sandbox_id} from source node {} at {endpoint:?}: {error}",
                    source_node.id
                ),
            }
        })?;
        let response = client
            .sandbox_state(pplx_space_sbx_mgr_client::proto::StateRequest {
                sandbox_ids: vec![sandbox_id.to_string()],
            })
            .await
            .map_err(|error| SubstrateError::Unavailable {
                message: format!(
                    "source node {} could not report direct route provenance for sandbox {sandbox_id}: {error}",
                    source_node.id
                ),
            })?
            .into_inner();
        let Some(provenance) = response
            .sandboxes
            .into_iter()
            .find(|provenance| provenance.sandbox_id == sandbox_id.to_string())
        else {
            return Ok(None);
        };
        let substrate_kind = pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind::try_from(
            provenance.route_provenance_substrate_kind,
        )
        .map_err(|_| SubstrateError::Failed {
            message: format!(
                "source node {} returned an invalid route substrate for sandbox {sandbox_id}",
                source_node.id
            ),
        })?;
        // Schema 044 retained aligned generations before it retained the
        // substrate kind. Unspecified is usable only from this sandbox's
        // registered Direct source; explicit Kubernetes remains a hard fence.
        if substrate_kind == pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind::Kubernetes {
            return Err(SubstrateError::Failed {
                message: format!(
                    "source node {} reports Kubernetes route ownership for Direct sandbox {sandbox_id}",
                    source_node.id
                ),
            });
        }
        let Some(route_generation) = provenance
            .route_provenance_generation
            .filter(|generation| *generation > 0)
        else {
            return Ok(None);
        };
        let Some(execution_generation) = provenance
            .route_provenance_execution_generation
            .filter(|generation| *generation > 0)
        else {
            return Ok(None);
        };
        let route_generation =
            RouteGeneration::try_from(route_generation).map_err(|_| SubstrateError::Failed {
                message: format!(
                    "source node {} returned an out-of-range route generation for sandbox {sandbox_id}",
                    source_node.id
                ),
            })?;
        let execution_generation = ExecutionGeneration::try_from(execution_generation).map_err(
            |_| SubstrateError::Failed {
                message: format!(
                    "source node {} returned an invalid execution generation for sandbox {sandbox_id}",
                    source_node.id
                ),
            },
        )?;
        Ok(Some((route_generation, execution_generation)))
    }

    async fn initialize_direct_activation_route_identity(
        &self,
        sandbox_id: SandboxId,
        target_node_id: NodeId,
    ) -> Result<pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity, SubstrateError> {
        let inserted = route_provenance::initialize(&self.pool, sandbox_id)
            .await
            .map_err(direct_route_generation_reservation_error)?;
        if !inserted {
            return Err(SubstrateError::Failed {
                message: format!(
                    "sandbox {sandbox_id} already has direct route provenance before its initial activation"
                ),
            });
        }
        self.reserve_direct_activation_route_identity(sandbox_id, target_node_id)
            .await
    }

    async fn persist_created_route_identity_or_cleanup(
        &self,
        client: &mut RuntimeClient,
        sandbox_id: SandboxId,
        expected_node_id: NodeId,
        response_sandbox_id: &str,
        route_identity: Option<pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity>,
        operation: DirectRouteIdentityOperation,
    ) -> Result<Option<SandboxRouteIdentity>, SubstrateError> {
        let error = match self
            .persist_route_identity_receipt(
                sandbox_id,
                expected_node_id,
                response_sandbox_id,
                route_identity,
                operation,
                // The row insert recorded the create's client.
                ReceiptRecord::Unchanged,
            )
            .await
        {
            Ok(identity) => return Ok(identity),
            Err(error) => error,
        };
        let delete_outcome = client
            .delete_sandbox(pplx_space_sbx_mgr_client::proto::DeleteRequest {
                sandbox_id: sandbox_id.to_string(),
                template_filter: None,
                blocking: false,
                discard_retained_filesystem_reason: None,
            })
            .await;
        // `NotFound`, or `FailedPrecondition` naming a delete already in
        // progress, both mean there is nothing left to leak — the same reading
        // `is_idempotent_pool_rollback_delete` gives every other compensating
        // delete in this file. Treating them as a failed cleanup would demote a
        // contention abort that is safe to retry, which is the availability
        // cost this change exists to remove.
        if let Err(delete_error) = delete_outcome
            && !is_idempotent_pool_rollback_delete(&delete_error)
        {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                %operation,
                %error,
                %delete_error,
                "best-effort sandbox delete RPC failed after create receipt persistence failure"
            );
            let _ =
                pplx_space_sandbox_store::create::record_created_placement_if_unplaced_creating(
                    &self.pool,
                    sandbox_id,
                    expected_node_id,
                )
                .await;
            return Err(error.demoted_after_side_effect());
        }
        Err(error)
    }

    async fn retain_active_direct_route_provenance(
        &self,
        transaction: &mut Tx<'_>,
        sandbox_id: SandboxId,
    ) -> Result<bool, SubstrateError> {
        route_provenance::retain_route_identity_generations(&mut *transaction, sandbox_id)
            .await
            .db_context_with(|| {
                format!("failed to retain active direct route provenance for sandbox {sandbox_id}")
            })
    }

    async fn clear_direct_route_identity(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<(), SubstrateError> {
        self.clear_direct_route_identity_up_to(sandbox_id, None)
            .await
            .map(|_| ())
    }

    async fn clear_direct_route_identity_up_to(
        &self,
        sandbox_id: SandboxId,
        max_generation: Option<i64>,
    ) -> Result<bool, SubstrateError> {
        let mut transaction = self
            .pool
            .begin()
            .await
            .db_context("failed to begin direct route identity clear")?;
        if let Some(max_gen) = max_generation {
            if pplx_space_sandbox_store::row_locks::lock_lifecycle(&mut transaction, sandbox_id)
                .await
                .db_context("failed to lock sandbox lifecycle before direct route identity clear")?
                .is_none()
            {
                return Ok(true);
            }
            if route_provenance::last_execution_generation(&mut transaction, sandbox_id)
                .await
                .db_context("failed to inspect direct route provenance before clear")?
                .is_some_and(|generation| generation > max_gen)
                || route_identities::get(&mut transaction, sandbox_id)
                    .await
                    .db_context("failed to inspect direct route identity before clear")?
                    .is_some_and(|row| row.execution_generation > max_gen)
            {
                return Ok(false);
            }
        }
        self.retain_active_direct_route_provenance(&mut transaction, sandbox_id)
            .await?;
        route_identities::delete(&mut transaction, sandbox_id)
            .await
            .db_context("failed to clear direct route identity")?;
        transaction
            .commit()
            .await
            .db_context("failed to commit direct route identity clear")?;
        Ok(true)
    }

    async fn clear_direct_route_identity_then_fail<T>(
        &self,
        sandbox_id: SandboxId,
        error: SubstrateError,
    ) -> Result<T, SubstrateError> {
        match self.clear_direct_route_identity(sandbox_id).await {
            Ok(()) => Err(error),
            Err(clear_error) => Err(SubstrateError::Failed {
                message: format!(
                    "{error}; additionally failed to clear stale direct route identity: {clear_error}"
                ),
            }),
        }
    }

    fn endpoint(addr: &str) -> Result<Endpoint, SubstrateError> {
        Self::endpoint_with_timeout(addr, DIRECT_NODE_RPC_TIMEOUT)
    }

    fn endpoint_with_timeout(
        addr: &str,
        request_timeout: Duration,
    ) -> Result<Endpoint, SubstrateError> {
        Ok(node_api_endpoint(
            addr,
            DIRECT_NODE_CONNECT_TIMEOUT,
            request_timeout,
        )?)
    }

    async fn random_ready_nodes(
        &self,
        role: SpaceNodeRole,
    ) -> Result<Vec<DirectNode>, SubstrateError> {
        direct_endpoints::random_ready(&self.pool, role, SubstrateKind::Space)
            .await
            .db_context_with(|| format!("failed to select cached-ready {role} node"))
            .and_then(|nodes| {
                if nodes.is_empty() {
                    Err(SubstrateError::Unavailable {
                        message: format!("no cached-ready {role} node-api nodes"),
                    })
                } else {
                    Ok(nodes.into_iter().map(DirectNode::from).collect())
                }
            })
    }

    pub async fn eligible_start_node_count(&self) -> Result<u64, SubstrateError> {
        // Mirror the *tolerance* of direct placement's last-known-worker
        // fallback (LEFT JOIN, no `stale_after`, exclude only
        // full/draining/unavailable), not the strict cached-ready predicate.
        // A worker with template inventory but a missing/stale heartbeat is
        // still placement-eligible via that fallback, so counting only fresh
        // snapshots here would falsely reject creates as `empty_cluster`. This
        // is template-agnostic by design — it gates before request-specific
        // template/runtime constraints — so only genuinely-absent workers
        // (zero rows) read as an empty cluster.
        let count =
            placement_candidates::count_start_eligible_workers(&self.pool, SubstrateKind::Space)
                .await
                .db_context("failed to count eligible direct start nodes")?;
        Ok(u64::try_from(count).unwrap_or(0))
    }

    /// The cached create candidates, or `Unavailable` when there are none,
    /// whether or not the gate refused any: what tests of the statements read.
    #[cfg(test)]
    async fn cached_worker_create_candidates(
        &self,
        template: &str,
        content_hash: Option<&str>,
        runtime: &str,
        boot_mode: CreateBootMode,
    ) -> Result<Vec<DirectNode>, SubstrateError> {
        let (candidates, _) = self
            .gated_cached_worker_create_candidates(template, content_hash, runtime, boot_mode)
            .await?;
        if candidates.is_empty() {
            return Err(SubstrateError::Unavailable {
                message: format!("no cached-ready worker node-api nodes host template {template}"),
            });
        }
        Ok(candidates)
    }

    /// The cached-ready create candidates, else the last-known fallback's.
    /// With none, also whether the environment gate refused a holder. The
    /// gate filters these two statements here rather than in their `WHERE`,
    /// so a create can tell a template the gate kept off every holder from
    /// one no worker holds. The last-known statement's answer is enough: it
    /// differs from the cached-ready one only in what it asks of a node's
    /// snapshot, so it returns every node that one does, with the same rows
    /// when the create names a build.
    async fn gated_cached_worker_create_candidates(
        &self,
        template: &str,
        content_hash: Option<&str>,
        runtime: &str,
        boot_mode: CreateBootMode,
    ) -> Result<(Vec<DirectNode>, bool), SubstrateError> {
        let require_base_snapshot = matches!(boot_mode, CreateBootMode::BaseSnapshot);
        let refuse = self.environment_placement.refuses();
        let environment = self
            .work_environment(template, content_hash, BindingScope::Release)
            .await?;
        let release_kernel_digest = self.work_kernel_digest(template, content_hash).await?;
        // A candidate is gated by its own inventory row's binding, the build a
        // create with no environment preference runs when the node has a
        // legacy-partition one, and by the release's environment
        // (`work_environment`) when the row names none.
        let binds = placement_candidates::CreateCandidateBinds {
            template,
            content_hash,
            runtime,
            require_base_snapshot,
            managed_by: SubstrateKind::Space,
            refuse,
            release_environment: environment.as_deref(),
            release_kernel_digest: release_kernel_digest.as_deref(),
            catalog: environment_kernels::catalog_binds(),
        };
        let cached_ready =
            placement_candidates::cached_ready_worker_create_candidates(&self.pool, binds)
                .await
                .db_context("failed to select cached-ready worker node")?
                .into_iter()
                .map(GatedDirectNode::from)
                .collect();
        let (cached_ready, _) =
            self.admit_environment_candidates(EnvironmentPlacementPath::CachedCreate, cached_ready);

        if !cached_ready.is_empty() {
            return Ok((cached_ready, false));
        }

        // Tolerates a missing or stale snapshot (LEFT JOIN), with the same
        // binds as the cached-ready statement. With the environment gate on,
        // bound work still needs a snapshot that's evidence.
        let last_known =
            placement_candidates::last_known_worker_create_candidates(&self.pool, binds)
                .await
                .db_context("failed to select last-known worker node")?
                .into_iter()
                .map(GatedDirectNode::from)
                .collect();
        let (last_known, refused_last_known) = self
            .admit_environment_candidates(EnvironmentPlacementPath::LastKnownCreate, last_known);

        if !last_known.is_empty() {
            tracing::warn!(
                template,
                content_hash,
                runtime,
                candidate_count = last_known.len(),
                "no cached-ready worker candidates; falling back to last-known worker inventory"
            );
            return Ok((last_known, false));
        }

        Ok((Vec::new(), refused_last_known))
    }

    /// The cached candidates a create tries first. When the environment
    /// placement gate refused every one, that's a cache miss rather than a
    /// failure: a node with evidence could still pull the template. With no
    /// candidate the gate refused, the error stands, as before the gate.
    async fn create_candidates_from_cache(
        &self,
        template: &str,
        content_hash: Option<&str>,
        runtime: &str,
        boot_mode: CreateBootMode,
    ) -> Result<Vec<DirectNode>, SubstrateError> {
        let (candidates, refused) = self
            .gated_cached_worker_create_candidates(template, content_hash, runtime, boot_mode)
            .await?;
        if candidates.is_empty() && !refused {
            return Err(SubstrateError::Unavailable {
                message: format!("no cached-ready worker node-api nodes host template {template}"),
            });
        }
        Ok(candidates)
    }

    /// [`work_environment`](pplx_space_substrate_placement::environment_placement::work_environment)
    /// under this substrate's gate.
    async fn work_environment(
        &self,
        template: &str,
        content_hash: Option<&str>,
        scope: BindingScope,
    ) -> Result<Option<String>, SubstrateError> {
        pplx_space_substrate_placement::environment_placement::work_environment(
            self.environment_placement,
            &self.pool,
            template,
            content_hash,
            scope,
        )
        .await
        .db_context("failed to read the template build's environment")
    }

    /// [`work_kernel_digest`](pplx_space_substrate_placement::environment_placement::work_kernel_digest)
    /// under this substrate's gate.
    async fn work_kernel_digest(
        &self,
        template: &str,
        content_hash: Option<&str>,
    ) -> Result<Option<String>, SubstrateError> {
        pplx_space_substrate_placement::environment_placement::work_kernel_digest(
            self.environment_placement,
            &self.pool,
            template,
            content_hash,
        )
        .await
        .db_context("failed to read the template build's kernel digest")
    }

    /// Workers that can pull `template` at `content_hash` and create from it,
    /// holders of the build included. A holder is gated as a cached candidate
    /// is: by its own row's binding, else the release's. Any other candidate
    /// is gated by the build's binding (`work_environment`): its release's,
    /// or for a release recorded without one, the one every holder whose row
    /// names a binding agrees on.
    async fn pull_on_create_worker_candidates(
        &self,
        template: &str,
        content_hash: Option<&str>,
        runtime: &str,
    ) -> Result<Vec<DirectNode>, SubstrateError> {
        let candidates = environment_kernels::pull_on_create_candidates(
            &self.pool,
            self.environment_placement,
            template,
            content_hash,
            runtime,
        )
        .await
        .db_context("failed to select pull-on-create worker node")?
        .into_iter()
        .map(GatedDirectNode::from)
        .collect();
        Ok(self.take_environment_refusals(EnvironmentPlacementPath::PullCreate, candidates))
    }

    async fn pooled_worker_candidates(
        &self,
        template: &str,
        content_hash: Option<&str>,
        runtime: &str,
    ) -> Result<Vec<DirectPoolCandidate>, ControllerError> {
        // A candidate is gated by its own inventory row's binding, and by the
        // release's environment (`work_environment`) when the row names none.
        let environment = self
            .work_environment(template, content_hash, BindingScope::Release)
            .await
            .map_err(ControllerError::from)?;
        let release_kernel_digest = self
            .work_kernel_digest(template, content_hash)
            .await
            .map_err(ControllerError::from)?;
        let candidates: Vec<DirectPoolCandidate> = placement_candidates::pooled_worker_candidates(
            &self.pool,
            placement_candidates::PooledCandidateBinds {
                template,
                content_hash,
                runtime,
                managed_by: SubstrateKind::Space,
                refuse: self.environment_placement.refuses(),
                release_environment: environment.as_deref(),
                release_kernel_digest: release_kernel_digest.as_deref(),
                catalog: environment_kernels::catalog_binds(),
            },
        )
        .await
        .map_err(|err| db_contention_error("failed to select direct pool candidates", &err))?
        .into_iter()
        .map(DirectPoolCandidate::from)
        .collect();
        self.record_environment_refusals(
            EnvironmentPlacementPath::PoolAdoption,
            candidates
                .iter()
                .map(|candidate| (candidate.id, candidate.environment_refusal.as_deref())),
        );
        Ok(candidates)
    }

    fn pool_resource_value(
        value: Option<i32>,
        field: &'static str,
    ) -> Result<Option<u32>, ControllerError> {
        value
            .map(u32::try_from)
            .transpose()
            .map_err(|err| ControllerError::internal(format!("pooled {field} is invalid: {err}")))
    }

    fn pool_candidate_shape(
        candidate: &DirectPoolCandidate,
    ) -> Result<Option<PooledExecutionPoolShape>, ControllerError> {
        let vcpu = Self::pool_resource_value(candidate.vcpu, "vcpu")?;
        let memory_mib = Self::pool_resource_value(candidate.memory_mib, "memory_mib")?;
        Ok(match (vcpu, memory_mib) {
            (Some(vcpu), Some(memory_mib)) => Some(PooledExecutionPoolShape::new(
                vcpu,
                memory_mib,
                pplx_space_execution_spec::DiskIoLimits::default(),
            )),
            (None, None) => None,
            _ => {
                return Err(ControllerError::internal(
                    "pooled inventory vcpu and memory_mib must be provided together",
                ));
            }
        })
    }

    async fn delete_adopted_pool_sandbox_best_effort(
        endpoint: Endpoint,
        node_id: NodeId,
        sandbox_id: &str,
        reason: &'static str,
    ) {
        let mut client = match connect_worker(endpoint).await {
            Ok(client) => client,
            Err(error) => {
                tracing::warn!(
                    node_id = %node_id,
                    sandbox_id,
                    reason,
                    %error,
                    "failed to connect for cleanup after direct pool adoption error"
                );
                return;
            }
        };

        match client
            .delete_sandbox(pplx_space_sbx_mgr_client::proto::DeleteRequest {
                sandbox_id: sandbox_id.to_string(),
                template_filter: None,
                blocking: false,
                discard_retained_filesystem_reason: None,
            })
            .await
        {
            Ok(_) => {
                tracing::warn!(
                    node_id = %node_id,
                    sandbox_id,
                    reason,
                    "deleted adopted direct pool sandbox after claim construction failed"
                );
            }
            Err(error) if is_idempotent_pool_rollback_delete(&error) => {
                tracing::debug!(
                    node_id = %node_id,
                    sandbox_id,
                    reason,
                    %error,
                    "adopted direct pool sandbox was already gone during cleanup"
                );
            }
            Err(error) => {
                tracing::warn!(
                    node_id = %node_id,
                    sandbox_id,
                    reason,
                    %error,
                    "failed to clean up adopted direct pool sandbox after claim construction failed"
                );
            }
        }
    }

    async fn sandbox_node(&self, sandbox_id: SandboxId) -> Result<DirectNode, SubstrateError> {
        if let Some(node) = self.active_sandbox_node(sandbox_id).await? {
            return Ok(node);
        }
        // A wake through a placed row's worker can finish after that node's
        // suspend projection cleared `active_node_id`; its completion then
        // writes `started` over the projected `suspended`, with no active
        // node while the record runs. Adopt that record as a wake would.
        let started = pplx_space_sandbox_store::get(&self.pool, sandbox_id)
            .await
            .map_err(|pplx_space_sandbox_store::SandboxStoreError::Database(error)| error)
            .db_context_with(|| format!("failed to load lifecycle for sandbox {sandbox_id}"))?
            .is_some_and(|row| {
                matches!(
                    row.lifecycle.parse::<SandboxLifecycle>(),
                    Ok(SandboxLifecycle::Started)
                )
            });
        if started
            && let Some((node, record)) = self
                .unplaced_source_record(sandbox_id, DIRECT_SOURCE_RECORD_READ_TIMEOUT)
                .await?
            && let Some(node) = self
                .adopt_live_source_record(sandbox_id, SandboxLifecycle::Started, &node, &record)
                .await?
        {
            return Ok(node);
        }
        Err(unassigned_worker_error(sandbox_id))
    }

    /// The registered worker named by the row's `active_node_id`. This is
    /// not `Sandbox::active_node_id`, which prefers the Direct route
    /// identity's node over this column; a node's own suspend publication
    /// clears the column but leaves that identity.
    async fn active_sandbox_node(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<DirectNode>, SubstrateError> {
        sandbox_direct::node_endpoints::active_node(&self.pool, sandbox_id)
            .await
            .map(|node| node.map(DirectNode::from))
            .db_context_with(|| format!("failed to load worker placement for sandbox {sandbox_id}"))
    }

    /// The worker holding a sandbox's node-local state: its active node, or,
    /// once a suspend has released it (`active_node_id` cleared), the
    /// `target_node_id` the suspend kept on the node holding its artifact.
    /// The columns name the same node on a placed Direct row; should they
    /// differ, delete prefers the node running the execution, while
    /// [`Self::direct_provenance_source_node`] prefers the artifact's node.
    async fn sandbox_local_state_node(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<DirectNode, SubstrateError> {
        sandbox_direct::node_endpoints::local_state_node(&self.pool, sandbox_id)
            .await
            .map(|node| node.map(DirectNode::from))
            .db_context_with(|| {
                format!("failed to load local-state node for sandbox {sandbox_id}")
            })?
            .ok_or_else(|| SubstrateError::Unavailable {
                message: format!("sandbox {sandbox_id} has no worker node holding its local state"),
            })
    }

    /// Tear down a failed create's Direct execution, falling back to
    /// `fallback_node_id` when the row aged to `failed` before placement was
    /// recorded on `sandboxes`. Returns `Ok(false)` without contacting a worker
    /// when `local_state_node` moved away from `fallback_node_id`.
    pub async fn delete_created_execution(
        &self,
        sandbox_id: SandboxId,
        fallback_node_id: Option<NodeId>,
        expected_generation: Option<i64>,
        claim_slot: Option<&pplx_space_sandbox_store::create::CreateRollbackClaimSlot>,
    ) -> Result<bool, SubstrateError> {
        let local = sandbox_direct::node_endpoints::local_state_node(&self.pool, sandbox_id)
            .await
            .db_context_with(|| {
                format!("failed to load local-state node for sandbox {sandbox_id}")
            })?;
        let node = match (local, fallback_node_id) {
            (Some(node), Some(expected)) if node.id != expected => return Ok(false),
            (Some(node), _) => DirectNode::from(node),
            (None, Some(node_id)) => self.direct_node_by_id(node_id).await?,
            (None, None) => {
                return Err(SubstrateError::Unavailable {
                    message: format!(
                        "sandbox {sandbox_id} has no worker node holding its local state"
                    ),
                });
            }
        };
        self.delete_execution_on_node(sandbox_id, &node, expected_generation, claim_slot)
            .await
    }

    async fn probe_direct_delete_state(
        client: &mut pplx_space_substrate::RuntimeClient,
        sandbox_id: SandboxId,
    ) -> DirectDeleteProbe {
        use pplx_space_sbx_mgr_client::proto::{SandboxLifecycleState, StateRequest};
        let id_str = sandbox_id.to_string();
        let req = StateRequest {
            sandbox_ids: vec![id_str.clone()],
        };
        let Some(resp) = tokio::time::timeout(Duration::from_secs(3), client.sandbox_state(req))
            .await
            .ok()
            .and_then(Result::ok)
            .map(tonic::Response::into_inner)
        else {
            return DirectDeleteProbe::Inconclusive;
        };
        if let Some(s) = resp.sandboxes.into_iter().find(|s| s.sandbox_id == id_str) {
            if s.lifecycle() == SandboxLifecycleState::Deleting {
                DirectDeleteProbe::Deleting
            } else {
                DirectDeleteProbe::Present
            }
        } else if resp.missing_ids.iter().any(|m| m == &id_str) {
            DirectDeleteProbe::Missing
        } else {
            DirectDeleteProbe::Inconclusive
        }
    }

    async fn delete_execution_on_node(
        &self,
        sandbox_id: SandboxId,
        node: &DirectNode,
        max_generation: Option<i64>,
        claim_slot: Option<&pplx_space_sandbox_store::create::CreateRollbackClaimSlot>,
    ) -> Result<bool, SubstrateError> {
        let (_, mut client) = self.worker_client_for_node(node).await?;
        if let Some(slot) = claim_slot {
            if slot.has_uncertain_dispatch() || slot.is_worker_delete_admitted() {
                match Self::probe_direct_delete_state(&mut client, sandbox_id).await {
                    DirectDeleteProbe::Missing => {}
                    DirectDeleteProbe::Deleting => {
                        slot.mark_worker_delete_admitted();
                        return Err(SubstrateError::NodeDeleteNotAdmitted {
                            message: format!(
                                "sandbox {sandbox_id} direct delete admitted on prior attempt"
                            ),
                        });
                    }
                    DirectDeleteProbe::Present
                        if slot.is_worker_delete_admitted()
                            || slot.uncertain_dispatch_remaining().is_none() => {}
                    DirectDeleteProbe::Present | DirectDeleteProbe::Inconclusive => {
                        return Err(SubstrateError::NodeDeleteNotAdmitted {
                            message: format!(
                                "sandbox {sandbox_id} prior direct delete dispatch still uncertain"
                            ),
                        });
                    }
                }
            }
            if !slot.try_mark_destructive_dispatched() {
                return Err(SubstrateError::Failed {
                    message: "create rollback cancelled".to_string(),
                });
            }
        }
        // Delete must reach sbx-mgr's suspend-publication fence directly.
        let mut del_req = tonic::Request::new(pplx_space_sbx_mgr_client::proto::DeleteRequest {
            sandbox_id: sandbox_id.to_string(),
            template_filter: None,
            blocking: true,
            discard_retained_filesystem_reason: None,
        });
        del_req.set_timeout(self.rollback_delete_timeout);
        let mut timed_out = false;
        let del_res =
            tokio::time::timeout(self.rollback_delete_timeout, client.delete_sandbox(del_req))
                .await
                .unwrap_or_else(|_| {
                    timed_out = true;
                    Err(tonic::Status::deadline_exceeded(
                        "direct rollback delete timed out",
                    ))
                });
        if let Err(err) = del_res {
            if err.code() == tonic::Code::NotFound {
                if let Some(slot) = claim_slot {
                    slot.mark_teardown_confirmed();
                }
                if !self
                    .clear_direct_route_identity_up_to(sandbox_id, max_generation)
                    .await?
                {
                    return Ok(false);
                }
            } else if is_idempotent_pool_rollback_delete(&err) {
                if let Some(slot) = claim_slot {
                    slot.mark_worker_delete_admitted();
                }
                return Err(SubstrateError::NodeDeleteNotAdmitted {
                    message: format!("sandbox {sandbox_id} direct delete already admitted: {err}"),
                });
            } else if let Some(slot) = claim_slot {
                use tonic::Code as TC;
                let worker_refused =
                    pplx_space_sbx_mgr_client::is_retained_filesystem_only_copy_status(&err)
                        || pplx_space_sbx_mgr_client::is_suspend_publication_pending_status(&err);
                let never_sent_or_pre_adm = pplx_space_common_grpc::is_client_connect_failure(&err)
                    || pplx_space_common_grpc::is_refused_before_start(&err)
                    || matches!(
                        err.code(),
                        TC::InvalidArgument
                            | TC::Unauthenticated
                            | TC::PermissionDenied
                            | TC::Unimplemented
                    );
                let may_still_admit = !never_sent_or_pre_adm
                    && (timed_out
                        || pplx_space_common_grpc::is_client_transport_failure(&err)
                        || matches!(
                            err.code(),
                            TC::DeadlineExceeded | TC::Cancelled | TC::Unknown
                        )
                        || err
                            .message()
                            .to_ascii_lowercase()
                            .contains("transport error"));
                if worker_refused {
                    slot.clear_fence_serialized_uncertain_dispatch();
                } else if never_sent_or_pre_adm {
                    slot.clear_unconfirmed_dispatch();
                    if slot.blocks_claim_release() {
                        return Err(SubstrateError::NodeDeleteNotAdmitted {
                            message: format!(
                                "sandbox {sandbox_id} direct delete retry deferred before admission: {err}"
                            ),
                        });
                    }
                } else {
                    match Self::probe_direct_delete_state(&mut client, sandbox_id).await {
                        DirectDeleteProbe::Missing => {
                            slot.mark_in_flight_uncertain_dispatch(Duration::ZERO);
                            let message = format!(
                                "sandbox {sandbox_id} direct delete pending cache check: {err}"
                            );
                            return Err(SubstrateError::NodeDeleteNotAdmitted { message });
                        }
                        DirectDeleteProbe::Deleting => {
                            slot.mark_worker_delete_admitted();
                            let message =
                                format!("sandbox {sandbox_id} direct delete admitted: {err}");
                            return Err(SubstrateError::NodeDeleteNotAdmitted { message });
                        }
                        DirectDeleteProbe::Present
                            if !may_still_admit && !slot.has_in_flight_ambiguous_dispatch() =>
                        {
                            slot.clear_unconfirmed_dispatch();
                            slot.clear_expired_uncertain_dispatch();
                        }
                        DirectDeleteProbe::Present | DirectDeleteProbe::Inconclusive => {
                            if may_still_admit {
                                slot.mark_in_flight_uncertain_dispatch(
                                    self.rollback_delete_timeout,
                                );
                            } else {
                                slot.mark_uncertain_dispatch(self.rollback_delete_timeout);
                            }
                            let message = format!(
                                "sandbox {sandbox_id} direct delete admission uncertain: {err}"
                            );
                            return Err(SubstrateError::NodeDeleteNotAdmitted { message });
                        }
                    }
                }
            }
            return Err(direct_delete_error(sandbox_id, err));
        }
        if let Some(slot) = claim_slot {
            slot.mark_teardown_confirmed();
        }
        self.clear_direct_route_identity_up_to(sandbox_id, max_generation)
            .await
    }

    async fn direct_provenance_source_node(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<DirectNode>, SubstrateError> {
        sandbox_direct::node_endpoints::provenance_source_node(&self.pool, sandbox_id)
            .await
            .map(|node| node.map(DirectNode::from))
            .db_context_with(|| {
                format!("failed to load provenance source node for sandbox {sandbox_id}")
            })
    }

    async fn worker_client_for_node(
        &self,
        node: &DirectNode,
    ) -> Result<(Endpoint, RuntimeClient), SubstrateError> {
        let endpoint = Self::endpoint(&node.node_api_endpoint)?;
        let client = self
            .worker_channels
            .client(&node.node_api_endpoint)
            .await
            .map_err(|err| SubstrateError::Unavailable {
                message: format!("worker node {} not reachable: {err}", node.id),
            })?;
        Ok((endpoint, client))
    }

    async fn direct_node_by_id(&self, node_id: NodeId) -> Result<DirectNode, SubstrateError> {
        direct_endpoints::live_worker(&self.pool, node_id, SubstrateKind::Space)
            .await
            .db_context_with(|| format!("failed to load direct worker node {node_id}"))?
            .map(DirectNode::from)
            .ok_or_else(|| SubstrateError::Unavailable {
                message: format!("direct worker node {node_id} is not registered"),
            })
    }

    async fn worker_client_for_node_with_timeout(
        &self,
        node: &DirectNode,
        request_timeout: Duration,
    ) -> Result<(Endpoint, RuntimeClient), SubstrateError> {
        let endpoint = Self::endpoint_with_timeout(&node.node_api_endpoint, request_timeout)?;
        let client =
            connect_worker(endpoint.clone())
                .await
                .map_err(|err| SubstrateError::Unavailable {
                    message: format!("worker node {} not reachable: {err}", node.id),
                })?;
        Ok((endpoint, client))
    }

    #[cfg(test)]
    async fn direct_restore_candidates(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Vec<DirectRestoreCandidate>, SubstrateError> {
        self.direct_restore_candidates_for_mode(sandbox_id, false)
            .await
    }

    #[cfg(test)]
    async fn direct_restore_retry_candidates(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Vec<DirectRestoreCandidate>, SubstrateError> {
        self.direct_restore_candidates_for_mode(sandbox_id, true)
            .await
    }

    #[cfg(test)]
    async fn direct_restore_candidates_for_mode(
        &self,
        sandbox_id: SandboxId,
        restore_retry: bool,
    ) -> Result<Vec<DirectRestoreCandidate>, SubstrateError> {
        self.direct_restore_candidate_selection(sandbox_id, restore_retry)
            .await
            .map(|(candidates, _)| candidates)
    }

    /// [`Self::direct_restore_candidates_for_mode`], and whether the shared
    /// selector chose a remote source: it found the history ordered, whether
    /// or not a worker can take that source now.
    async fn direct_restore_candidate_selection(
        &self,
        sandbox_id: SandboxId,
        restore_retry: bool,
    ) -> Result<(Vec<DirectRestoreCandidate>, bool), SubstrateError> {
        let mut candidates = Vec::new();
        let source_candidates = sandbox_direct::restore_candidates::source_candidates(
            &self.pool,
            sandbox_id,
            restore_retry,
            self.environment_placement.refuses(),
        )
        .await
        .db_context("failed to select direct source restore candidate")?;
        self.record_environment_refusals(
            EnvironmentPlacementPath::RestoreSource,
            source_candidates
                .iter()
                .map(|row| (row.id, row.environment_refusal.as_deref())),
        );
        candidates.extend(
            source_candidates
                .into_iter()
                .map(DirectRestoreCandidate::source_node),
        );

        // The remote leg restores the capture the shared rule selects, the
        // same one a Kubernetes restore away from the source node loads.
        let selected = match restore_source::select_restore_source(
            &self.pool,
            sandbox_id,
            restore_source::RestoreSourceMode::or_retry(
                restore_source::RestoreSourceMode::NewestFull,
                restore_retry,
            ),
            restore_source::RestoreSourcePlacement::Any,
        )
        .await
        .db_context("failed to select direct remote restore snapshot")?
        {
            restore_source::RestoreSourceSelection::Selected(selected) => selected,
            restore_source::RestoreSourceSelection::Unavailable => return Ok((candidates, false)),
            // No remote source: capture order can't choose one. The source
            // node's local copy is the state it last suspended with there, so
            // its leg still restores, unless the node refuses too
            // (`status_is_restore_source_unordered`), which is terminal.
            restore_source::RestoreSourceSelection::Unordered if !candidates.is_empty() => {
                return Ok((candidates, false));
            }
            // No source leg now. While the worker that holds the local copy is
            // still registered (its `node_direct` row not deleted, its `nodes`
            // row not a `deleted` tombstone), it may take the restore once
            // it's eligible again, so that's transient; with the node gone or
            // deregistered, nothing can.
            restore_source::RestoreSourceSelection::Unordered => {
                let source_node_registered =
                    sandbox_direct::restore_candidates::source_node_registered(
                        &self.pool, sandbox_id,
                    )
                    .await
                    .db_context("failed to look up the direct restore source node")?;
                let message = restore_source::unordered_restore_source_message(sandbox_id);
                return Err(if source_node_registered {
                    SubstrateError::Unavailable {
                        message: format!(
                            "{message}; the node holding its local copy isn't taking the restore now"
                        ),
                    }
                } else {
                    SubstrateError::RestoreContextUnavailable { message }
                });
            }
        };
        let remote_candidates = sandbox_direct::restore_candidates::remote_candidates_for_selected(
            &self.pool,
            sandbox_id,
            &selected,
            DIRECT_REMOTE_RESTORE_CANDIDATE_LIMIT,
            self.environment_placement.refuses(),
        )
        .await
        .db_context("failed to select direct remote restore candidates")?;
        self.record_environment_refusals(
            EnvironmentPlacementPath::RestoreRemote,
            remote_candidates
                .iter()
                .map(|row| (row.id, row.environment_refusal.as_deref())),
        );
        candidates.extend(
            remote_candidates
                .into_iter()
                .map(DirectRestoreCandidate::remote_snapshot),
        );

        Ok((candidates, true))
    }

    async fn direct_restore_candidates_or_unavailable(
        &self,
        sandbox_id: SandboxId,
        lease: DirectRestoreLease,
    ) -> Result<(Vec<DirectRestoreCandidate>, bool), SubstrateError> {
        self.direct_restore_candidates_for_mode_or_unavailable(sandbox_id, lease.restore_retry)
            .await
    }

    /// The candidates, or `Unavailable` when there are none, and whether the
    /// selector chose a remote source
    /// ([`Self::direct_restore_candidate_selection`]).
    async fn direct_restore_candidates_for_mode_or_unavailable(
        &self,
        sandbox_id: SandboxId,
        restore_retry: bool,
    ) -> Result<(Vec<DirectRestoreCandidate>, bool), SubstrateError> {
        let (candidates, remote_source_selected) = self
            .direct_restore_candidate_selection(sandbox_id, restore_retry)
            .await?;
        if candidates.is_empty() {
            return Err(SubstrateError::Unavailable {
                message: format!(
                    "no compatible direct restore candidates for sandbox {sandbox_id}: \
                     source node is unavailable or incompatible, and no ready full snapshot \
                     storage URI matches a ready worker"
                ),
            });
        }
        Ok((candidates, remote_source_selected))
    }

    async fn direct_restore_preflight_mode(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<bool, SubstrateError> {
        let sandbox_direct::UnexpiredRestoreLease {
            lifecycle,
            remaining_seconds: lease_remaining_seconds,
        } = sandbox_direct::unexpired_restore_lease(&self.pool, sandbox_id)
            .await
            .db_context("failed to inspect direct restore lifecycle")?
            .ok_or_else(|| SubstrateError::NotFound {
                message: format!("sandbox {sandbox_id} not found"),
            })?;
        if let Some(lease_remaining_seconds) = lease_remaining_seconds {
            return Err(SubstrateError::restore_in_flight_with_lease(
                format!("another Direct restore owns sandbox {sandbox_id}"),
                Duration::from_secs_f64(lease_remaining_seconds),
            ));
        }
        match lifecycle.parse::<SandboxLifecycle>() {
            Ok(SandboxLifecycle::Suspended) => Ok(false),
            Ok(SandboxLifecycle::Restoring) => Ok(true),
            Ok(lifecycle) => Err(SubstrateError::Conflict {
                message: format!(
                    "sandbox {sandbox_id} cannot begin Direct restore from lifecycle {lifecycle}"
                ),
            }),
            Err(error) => Err(SubstrateError::Failed {
                message: format!("sandbox {sandbox_id} has invalid lifecycle: {error}"),
            }),
        }
    }

    async fn claim_direct_restore_lease(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<DirectRestoreLease, SubstrateError> {
        let token = Uuid::now_v7();
        let claimed = sandbox_direct::claim_restore_lease_checked(
            &self.pool,
            sandbox_id,
            i64::try_from(DIRECT_NODE_RPC_TIMEOUT.as_secs()).expect("node timeout fits i64"),
            token,
        )
        .await
        .map_err(|error| restore_claim_error("failed to claim direct restore lease", error))?;
        if let Some(sandbox_direct::ClaimedRestoreLease {
            token: claimed_token,
            restore_retry,
        }) = claimed
        {
            debug_assert_eq!(claimed_token, token);
            return Ok(DirectRestoreLease {
                token,
                restore_retry,
            });
        }

        let sandbox_direct::FlooredRestoreLease {
            lifecycle,
            remaining_seconds,
        } = sandbox_direct::floored_restore_lease(&self.pool, sandbox_id)
            .await
            .db_context("failed to inspect direct restore lease")?
            .ok_or_else(|| SubstrateError::NotFound {
                message: format!("sandbox {sandbox_id} not found"),
            })?;
        let lifecycle =
            lifecycle
                .parse::<SandboxLifecycle>()
                .map_err(|error| SubstrateError::Failed {
                    message: format!("sandbox {sandbox_id} has invalid lifecycle: {error}"),
                })?;
        let Some(remaining_seconds) = remaining_seconds else {
            return Err(SubstrateError::Conflict {
                message: format!(
                    "sandbox {sandbox_id} cannot begin Direct restore from lifecycle {lifecycle}"
                ),
            });
        };
        Err(SubstrateError::restore_in_flight_with_lease(
            format!("another Direct restore owns sandbox {sandbox_id}"),
            Duration::from_secs_f64(remaining_seconds),
        ))
    }

    async fn release_direct_restore_lease(
        &self,
        sandbox_id: SandboxId,
        lease: DirectRestoreLease,
    ) -> Result<(), SubstrateError> {
        let released = sandbox_direct::release_restore_lease(
            &self.pool,
            sandbox_id,
            lease.token,
            lease.restore_retry,
        )
        .await
        .db_context("failed to release direct restore lease")?;
        if !released {
            return Err(SubstrateError::restore_in_flight(format!(
                "direct restore ownership changed before release for sandbox {sandbox_id}"
            )));
        }
        Ok(())
    }

    /// Gives back the lease of a restore admission refused, which asked no
    /// worker to start the sandbox. A retry's lease, which a release leaves
    /// to expire on its own, expires now, so the next restore doesn't wait
    /// out a lease nothing runs under.
    async fn release_refused_direct_restore_lease_best_effort(
        &self,
        sandbox_id: SandboxId,
        lease: DirectRestoreLease,
        primary_error: &SubstrateError,
    ) {
        let released = sandbox_direct::release_undispatched_restore_lease(
            &self.pool,
            sandbox_id,
            lease.token,
            lease.restore_retry,
        )
        .await;
        if !matches!(released, Ok(true)) {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                %primary_error,
                ?released,
                "failed to release direct restore lease while preserving the primary restore error"
            );
        }
    }

    async fn release_direct_restore_lease_best_effort(
        &self,
        sandbox_id: SandboxId,
        lease: DirectRestoreLease,
        primary_error: &SubstrateError,
    ) {
        if let Err(release_error) = self.release_direct_restore_lease(sandbox_id, lease).await {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                %primary_error,
                %release_error,
                "failed to release direct restore lease while preserving the primary restore error"
            );
        }
    }

    async fn release_direct_restore_lease_for_attempt(
        &self,
        sandbox_id: SandboxId,
        lease: DirectRestoreLease,
        primary_error: &SubstrateError,
        undispatched_lease: &mut UndispatchedRestoreLease,
    ) {
        // Before the first worker Start is dispatched, no worker can be acting
        // under this lease, so even a retry can release its lease immediately.
        // Once a worker has been asked, keep the fenced release semantics.
        if undispatched_lease.is_held() {
            self.release_refused_direct_restore_lease_best_effort(sandbox_id, lease, primary_error)
                .await;
            undispatched_lease.settled();
        } else {
            self.release_direct_restore_lease_best_effort(sandbox_id, lease, primary_error)
                .await;
        }
    }

    async fn renew_direct_restore_lease(
        &self,
        sandbox_id: SandboxId,
        lease: DirectRestoreLease,
    ) -> Result<(), SubstrateError> {
        let renewed = sandbox_direct::renew_restore_lease(
            &self.pool,
            sandbox_id,
            lease.token,
            i64::try_from(DIRECT_NODE_RPC_TIMEOUT.as_secs() * 2)
                .expect("renewed node timeout fits i64"),
        )
        .await
        .db_context("failed to renew direct restore lease")?;
        if !renewed {
            return Err(SubstrateError::restore_in_flight(format!(
                "direct restore ownership changed for sandbox {sandbox_id}"
            )));
        }
        Ok(())
    }

    async fn complete_direct_restore_lease(
        &self,
        sandbox_id: SandboxId,
        lease: DirectRestoreLease,
    ) -> Result<(), SubstrateError> {
        let completed = sandbox_direct::complete_restore_lease(&self.pool, sandbox_id, lease.token)
            .await
            .db_context("failed to complete direct restore lease")?;
        if !completed {
            return Err(SubstrateError::restore_in_flight(format!(
                "direct restore ownership changed before completion for sandbox {sandbox_id}"
            )));
        }
        Ok(())
    }

    // A new destination has no local policy row to inspect. Restore without
    // thawing, synchronize the gateway, then resume only that execution.
    async fn restore_with_projection(
        &self,
        id: SandboxId,
        client: &mut RuntimeClient,
        request: StartRequest,
        required: u64,
        lease: DirectRestoreLease,
    ) -> Result<tonic::Response<pplx_space_sbx_mgr_client::proto::StartResponse>, SubstrateError>
    {
        use pplx_space_net_common::{
            EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope, network_policy_hash,
        };
        use pplx_space_sbx_mgr_client::proto::{
            ResumeRequest, SetNetworkPolicyRequest, StartResponse,
        };
        let pending = || SubstrateError::Unavailable {
            message: "remote restore network projection pending".into(),
        };
        let expected =
            parse_direct_route_identity(id, request.route_identity.clone().ok_or_else(pending)?)
                .map_err(|_| pending())?;
        let blocking = request.blocking;
        let ready_timeout_secs = request.ready_timeout_secs;
        let paused = client
            .internal_client()
            .wake_sandbox(paused_restore_request(request))
            .await
            .map_err(|_| pending())?
            .into_inner();
        if paused.sandbox_id != id.to_string()
            || parse_direct_route_identity(id, paused.route_identity.clone().ok_or_else(pending)?)
                .map_err(|_| pending())?
                != expected
        {
            return Err(pending());
        }
        let row = pplx_space_substrate::fetch_sandbox(&self.pool, id)
            .await
            .db_context("read remote restore network policy")?
            .ok_or_else(pending)?;
        if u64::try_from(row.network_policy_generation).ok() != Some(required) {
            return Err(pending());
        }
        let (scope, owner, generation, policy) = match row.network_policy.as_ref() {
            Some(policy) => (
                EffectiveNetworkPolicyRefScope::Sandbox,
                id.to_string(),
                required,
                policy,
            ),
            None => (
                EffectiveNetworkPolicyRefScope::Template,
                row.template_id.ok_or_else(pending)?,
                row.template_network_policy_generation
                    .and_then(|g| g.try_into().ok())
                    .ok_or_else(pending)?,
                row.template_network_policy.as_ref().ok_or_else(pending)?,
            ),
        };
        let reference = EffectiveNetworkPolicyRef::cluster(
            scope,
            owner,
            generation,
            network_policy_hash(policy),
        )
        .map_err(|_| pending())?
        .to_string();
        let installed = client
            .set_sandbox_network_policy(SetNetworkPolicyRequest {
                sandbox_id: id.to_string(),
                policy: override_request_policy(row.network_policy.as_ref()),
                inherit_template: row.network_policy.is_none(),
                template_network_policy: row
                    .network_policy
                    .is_none()
                    .then(|| network_policy_to_proto(policy)),
                template_network_policy_generation: if row.network_policy.is_none() {
                    generation
                } else {
                    0
                },
                template_network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
                policy_generation: required,
                authority: PolicyAuthority::Cluster.as_proto_i32(),
                sync_to_gateway: true,
                expected_policy_ref: reference.clone(),
                ..Default::default()
            })
            .await
            .map_err(|_| pending())?
            .into_inner();
        if installed.applied_policy_ref != reference || installed.applied_generation != generation {
            return Err(pending());
        }
        let (lifecycle, current) =
            pplx_space_substrate::activation_snapshot(&self.pool, id).await?;
        if current != Some(required) {
            return Err(pending());
        }
        self.renew_direct_restore_lease(id, lease).await?;
        let resumed = client
            .resume_sandbox(ResumeRequest {
                sandbox_id: id.to_string(),
                blocking,
                ready_timeout_secs,
                activation_auto_lifecycle: Some(lifecycle.into()),
                expected_execution_generation: Some(expected.execution_generation().get()),
            })
            .await
            .map_err(|_| pending())?
            .into_inner();
        if resumed.route_identity != paused.route_identity {
            return Err(pending());
        }
        Ok(tonic::Response::new(StartResponse {
            sandbox_id: paused.sandbox_id,
            route_identity: resumed.route_identity,
            effective_shape: resumed.effective_shape,
            ..Default::default()
        }))
    }

    async fn restore_execution_with_candidates(
        &self,
        sandbox_id: SandboxId,
        options: ActivationOptions,
        charge: &RecoveryCharge,
    ) -> Result<DirectRestoreResult, SubstrateError> {
        // A read-only preflight avoids two lifecycle writes for a wake that
        // has no usable source. It is only an optimization: the candidate set
        // is selected again after the lease claim, which is the serialized
        // correctness boundary shared with retention.
        let restore_retry = self.direct_restore_preflight_mode(sandbox_id).await?;
        self.direct_restore_candidates_for_mode_or_unavailable(sandbox_id, restore_retry)
            .await?;
        let lease = self.claim_direct_restore_lease(sandbox_id).await?;
        // Arm the drop guard immediately after claiming the lease so a caller
        // dropped during post-claim selection, admission wait, or an explicit
        // refusal release doesn't leave the row `restoring` until the lease TTL
        // expires.
        let mut undispatched_lease =
            UndispatchedRestoreLease::held(self.pool.clone(), sandbox_id, lease);
        // Claim the sandbox before selecting a durable restore source. The
        // retention claim takes the same row lock and rechecks lifecycle after
        // it acquires it, so it cannot mark a source `deleting` between
        // candidate selection and restore. The selection follows the claim
        // directly: a first attempt's isn't bound by the claim, so a capture
        // that registers between the two is one it can load and a retry
        // passes over.
        let (candidates, remote_source_selected) = match self
            .direct_restore_candidates_or_unavailable(sandbox_id, lease)
            .await
        {
            Ok(selection) => selection,
            Err(error) => {
                self.release_direct_restore_lease_for_attempt(
                    sandbox_id,
                    lease,
                    &error,
                    &mut undispatched_lease,
                )
                .await;
                return Err(error);
            }
        };
        // The claim winner pays, as on Kubernetes, before it asks a worker
        // for anything: a restore the claim refuses, including the retryable
        // refusal for a capture stamped ahead of the database clock, spends
        // no admission. `charge` is already paid when a resident wake fell
        // back to this restore.
        if let Err(error) = charge.charge_restore_claim().await {
            // Still the guard's lease until this release returns: dropped
            // while the release waits, the guard releases it instead.
            self.release_refused_direct_restore_lease_best_effort(sandbox_id, lease, &error)
                .await;
            undispatched_lease.settled();
            return Err(error);
        }
        let attempt_timeout =
            split_restore_attempt_timeout(options.ready_timeout, candidates.len());
        let mut failures = Vec::new();
        // A source node whose own lookup found no source
        // ([`source_node_refusal`]):
        // the remote candidates the selector chose still get their attempt.
        // The refusal ends the restore only when the selector chose no
        // remote source. When it chose one, it found the history ordered, so
        // remote failures, or no worker able to take that source now, end
        // the attempt with the retryable summary.
        let mut source_refusal: Option<tonic::Status> = None;

        for candidate in candidates {
            let attempt_deadline = tokio::time::Instant::now() + attempt_timeout;
            let worker = self
                .worker_client_for_node_with_timeout(&candidate.node, attempt_timeout)
                .await;
            let (endpoint, mut client) = match worker {
                Ok(worker) => worker,
                Err(error) => {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        node_id = %candidate.node.id,
                        candidate_kind = candidate.kind.as_str(),
                        %error,
                        "direct restore candidate is not reachable; trying another worker"
                    );
                    failures.push(format!(
                        "{} ({}): {error}",
                        candidate.node.id,
                        candidate.kind.as_str()
                    ));
                    continue;
                }
            };

            // No Start has been dispatched, so capability failures can safely
            // try another candidate. Keep one restore lease across attempts.
            let probe_budget =
                attempt_deadline.saturating_duration_since(tokio::time::Instant::now());
            if let Err(error) = client.require_activation_policy_support(probe_budget).await {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    node_id = %candidate.node.id,
                    candidate_kind = candidate.kind.as_str(),
                    %error,
                    "direct restore candidate capability could not be verified; trying another worker"
                );
                failures.push(format!(
                    "{} ({}): {error}",
                    candidate.node.id,
                    candidate.kind.as_str()
                ));
                continue;
            }
            let remote_restore = candidate.storage_uri.is_some();
            self.renew_direct_restore_lease(sandbox_id, lease).await?;
            let route_identity = match self
                .reserve_direct_activation_route_identity(sandbox_id, candidate.node.id)
                .await
            {
                Ok(identity) => identity,
                Err(error) => {
                    self.release_direct_restore_lease_for_attempt(
                        sandbox_id,
                        lease,
                        &error,
                        &mut undispatched_lease,
                    )
                    .await;
                    return Err(error);
                }
            };
            let vcpu = match self.activation_vcpu(sandbox_id).await {
                Ok(vcpu) => vcpu,
                Err(error) => {
                    self.release_direct_restore_lease_for_attempt(
                        sandbox_id,
                        lease,
                        &error,
                        &mut undispatched_lease,
                    )
                    .await;
                    return Err(error);
                }
            };
            let mut request = direct_restore_start_request(
                sandbox_id,
                vcpu,
                options.blocking,
                attempt_timeout,
                &candidate,
                Some(route_identity.clone()),
            );
            let (policy, required) =
                match pplx_space_substrate::activation_snapshot(&self.pool, sandbox_id).await {
                    Ok(policy) => policy,
                    Err(error) => {
                        self.release_direct_restore_lease_for_attempt(
                            sandbox_id,
                            lease,
                            &error,
                            &mut undispatched_lease,
                        )
                        .await;
                        return Err(error);
                    }
                };
            request.activation_auto_lifecycle = Some(policy.into());
            if !remote_restore
                && let Some(generation) = required
                && let Err(error) =
                    pplx_space_substrate::verify_projection(sandbox_id, &client, generation, None)
                        .await
            {
                failures.push(format!("{}: {error}", candidate.node.id));
                continue;
            }
            // Once a worker is asked to start the sandbox, the lease fences
            // what that worker may still be doing and must not be released by
            // the undispatched-lease drop guard.
            undispatched_lease.settled();
            let restore_result = if remote_restore && let Some(generation) = required {
                // Nothing after staging can prove that another destination is
                // safe. Leave ambiguous attempts with the existing lease owner.
                Ok(Ok(tokio::time::timeout_at(
                    attempt_deadline,
                    self.restore_with_projection(
                        sandbox_id,
                        &mut client,
                        request,
                        generation,
                        lease,
                    ),
                )
                .await
                .map_err(|_| SubstrateError::Unavailable {
                    message: "remote projection deadline elapsed".into(),
                })??))
            } else {
                tokio::time::timeout_at(attempt_deadline, client.start_sandbox(request)).await
            };
            match restore_result {
                Ok(Ok(response)) => {
                    let persist_result = self
                        .persist_owned_restore_route_identity_receipt(
                            sandbox_id,
                            candidate.node.id,
                            response.get_ref(),
                            route_identity,
                            lease,
                            ReceiptRecord::for_runtime(charge),
                        )
                        .await;
                    let route_identity = match persist_result {
                        Ok(route_identity) => route_identity,
                        Err(error) => {
                            if remote_restore {
                                match client
                                    .delete_sandbox(
                                        pplx_space_sbx_mgr_client::proto::DeleteRequest {
                                            sandbox_id: sandbox_id.to_string(),
                                            template_filter: None,
                                            blocking: false,
                                            discard_retained_filesystem_reason: None,
                                        },
                                    )
                                    .await
                                {
                                    Ok(_) => {}
                                    Err(cleanup_error) => {
                                        tracing::warn!(
                                            sandbox_id = %sandbox_id,
                                            node_id = %candidate.node.id,
                                            %error,
                                            %cleanup_error,
                                            "failed to clean destination after direct restore receipt persistence failure"
                                        );
                                    }
                                }
                            }
                            // The node reported a successful restore. If the
                            // receipt cannot be committed, retain the lease:
                            // destination cleanup is best-effort and the
                            // execution may still be live.
                            return Err(error);
                        }
                    };
                    if remote_restore && let Some(source_node_id) = candidate.source_node_id {
                        self.delete_source_suspended_sandbox_best_effort(
                            sandbox_id,
                            source_node_id,
                            candidate.node.id,
                            lease,
                        )
                        .await?;
                    }
                    self.complete_direct_restore_lease(sandbox_id, lease)
                        .await?;
                    tracing::info!(
                        sandbox_id = %sandbox_id,
                        node_id = %candidate.node.id,
                        candidate_kind = candidate.kind.as_str(),
                        remote_restore,
                        "direct restore succeeded"
                    );
                    let effective_shape =
                        AppliedSandboxResources::from_proto(response.into_inner().effective_shape);
                    return Ok(DirectRestoreResult {
                        endpoint,
                        execution_generation: receipt_execution_generation(route_identity.as_ref()),
                        effective_shape,
                    });
                }
                Ok(Err(status)) if source_node_refusal(&candidate.kind, &status) => {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        node_id = %candidate.node.id,
                        error = %status,
                        "source node found no restore source; trying the selected remote candidates"
                    );
                    failures.push(format!(
                        "{} ({}): node-api restore error: {status}",
                        candidate.node.id,
                        candidate.kind.as_str()
                    ));
                    source_refusal = Some(status);
                }
                Ok(Err(status)) if should_try_next_restore_candidate(&status) => {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        node_id = %candidate.node.id,
                        candidate_kind = candidate.kind.as_str(),
                        code = ?status.code(),
                        error = %status,
                        "direct restore candidate failed with retryable node status; trying another worker"
                    );
                    failures.push(format!(
                        "{} ({}): node-api restore error: {status}",
                        candidate.node.id,
                        candidate.kind.as_str()
                    ));
                }
                Ok(Err(status)) => {
                    let error = restore_status_error(&status);
                    self.release_direct_restore_lease_best_effort(sandbox_id, lease, &error)
                        .await;
                    return Err(error);
                }
                Err(_) => {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        node_id = %candidate.node.id,
                        candidate_kind = candidate.kind.as_str(),
                        timeout_ms = attempt_timeout.as_millis(),
                        "direct restore candidate timed out; retaining restore ownership for convergence"
                    );
                    return Err(SubstrateError::Unavailable {
                        message: format!(
                            "direct restore candidate {} ({}) timed out after {:?}; the restore may still be active",
                            candidate.node.id,
                            candidate.kind.as_str(),
                            attempt_timeout
                        ),
                    });
                }
            }
        }

        if let Some(status) = terminal_source_refusal(source_refusal, remote_source_selected) {
            let error = restore_status_error(&status);
            self.release_direct_restore_lease_for_attempt(
                sandbox_id,
                lease,
                &error,
                &mut undispatched_lease,
            )
            .await;
            return Err(error);
        }
        let failure_summary = if failures.is_empty() {
            "no eligible candidates".to_string()
        } else {
            failures.join("; ")
        };
        let error = SubstrateError::Unavailable {
            message: format!(
                "no direct restore candidates succeeded for sandbox {sandbox_id}: {failure_summary}"
            ),
        };
        self.release_direct_restore_lease_for_attempt(
            sandbox_id,
            lease,
            &error,
            &mut undispatched_lease,
        )
        .await;
        Err(error)
    }

    async fn restore_for_wake(
        &self,
        sandbox: &Sandbox,
        timeout: Duration,
        charge: &RecoveryCharge,
    ) -> Result<ExecutionActivation, SubstrateError> {
        let restored = self
            .restore_execution_with_candidates(
                sandbox.id,
                ActivationOptions {
                    blocking: true,
                    ready_timeout: timeout,
                },
                charge,
            )
            .await?;
        Ok(ExecutionActivation::owned(ExecutionBinding {
            execution_object_id: sandbox.id.to_string(),
            runtime_endpoint: restored.endpoint,
            execution_generation: restored.execution_generation,
        })
        .with_effective_shape(restored.effective_shape))
    }

    /// The record the node holding an unplaced sandbox's local state
    /// (`target_node_id`) reports, read within `budget`, which covers finding
    /// that node too. `None` when no registered node holds that state, the
    /// node holds no record, or the read fails or does not answer in time.
    async fn unplaced_source_record(
        &self,
        sandbox_id: SandboxId,
        budget: Duration,
    ) -> Result<Option<(DirectNode, pplx_space_sbx_mgr_client::proto::SandboxInfo)>, SubstrateError>
    {
        let read = tokio::time::timeout(budget, async {
            let Some(node) = self.direct_provenance_source_node(sandbox_id).await? else {
                return Ok(None);
            };
            let record = match self.worker_client_for_node(&node).await {
                Ok((_, mut client)) => node_sandbox_record(&mut client, sandbox_id).await,
                Err(error) => Err(error),
            };
            Ok::<_, SubstrateError>(Some((node, record)))
        })
        .await;
        let (node, record) = match read {
            Ok(found) => match found? {
                Some(found) => found,
                None => return Ok(None),
            },
            Err(_) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    budget_ms = budget.as_millis(),
                    "the unplaced sandbox's source record did not answer in time"
                );
                return Ok(None);
            }
        };
        match record {
            Ok(record) => Ok(record.map(|record| (node, record))),
            Err(error) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    node_id = %node.id,
                    %error,
                    "cannot read the unplaced sandbox's source record"
                );
                Ok(None)
            }
        }
    }

    /// Persists the Wake receipt of a `Started` record on `node` before the
    /// wake adopts it, when the route identity on that node trails the
    /// record: a wake that reserved the record's generation stopped before
    /// its receipt. The adoption writes `started` only at the route
    /// identity's execution, and a route token minted from an older identity
    /// is refused by the node. Waking first leaves an interrupted wake with
    /// an unplaced row for the next wake to read again, never a `started` row
    /// whose route identity trails it.
    ///
    /// Only a tokenless row is caught up, since one that holds a
    /// restore-lease token is adopted only at its persisted receipt. The Wake
    /// carries no route identity, so it cannot start a new execution; a
    /// record that left `Started` and now needs one is restored instead.
    async fn catch_up_route_identity(
        &self,
        sandbox: &Sandbox,
        read_lifecycle: SandboxLifecycle,
        node: &DirectNode,
        record: &pplx_space_sbx_mgr_client::proto::SandboxInfo,
        timeout: Duration,
        wake_activity: Option<ExecutionActivityKind>,
    ) -> Result<RouteCatchUp, SubstrateError> {
        use pplx_space_sbx_mgr_client::proto::SandboxLifecycleState;

        let (Some(SandboxLifecycleState::Started), Some(record_generation)) = (
            record
                .observed_status()
                .ok()
                .and_then(|status| status.unowned()),
            record.execution_generation,
        ) else {
            return Ok(RouteCatchUp::NotNeeded);
        };
        let trails = sandbox_direct::adoption::route_identity_trails_record(
            &self.pool,
            sandbox.id,
            node.id,
            record_generation,
            read_lifecycle,
        )
        .await
        .db_context("failed to read the unplaced sandbox's route identity")?;
        if !trails {
            return Ok(RouteCatchUp::NotNeeded);
        }
        let endpoint = Self::endpoint(&node.node_api_endpoint)?;
        let mut observer = connect_worker(endpoint.clone()).await.map_err(|error| {
            SubstrateError::Unavailable {
                message: format!(
                    "worker node {} API is unavailable at {endpoint:?}: {error}",
                    node.id
                ),
            }
        })?;
        observer
            .require_activation_policy_support(timeout)
            .await
            .map_err(|error| SubstrateError::Unavailable {
                message: error.to_string(),
            })?;
        let response = match observer
            .internal_client()
            .wake_sandbox(
                self.wake_request_with_policy(
                    sandbox,
                    &observer,
                    Some(record.network_policy_generation),
                    None,
                    Some(record_generation),
                    wake_activity,
                )
                .await?,
            )
            .await
        {
            Ok(response) => response.into_inner(),
            Err(status)
                if pplx_space_sbx_mgr_client::is_authoritative_route_identity_required(&status)
                    || wake_requires_restore(&status) =>
            {
                return Ok(RouteCatchUp::NotRunning);
            }
            Err(status) => return Err(wake_rpc_error(&status, wake_activity)),
        };
        // Only the worker's own receipt names the execution it runs; without
        // one the adoption keeps the read lifecycle.
        if response.route_identity.is_none() {
            return Ok(RouteCatchUp::NotNeeded);
        }
        // The catch-up adopts a VM that's already running, so it writes no
        // record. The wake that started that VM lost its record write with
        // its receipt, and no client id survives it, so the record lags
        // until the next activation that writes one.
        let receipt = self
            .persist_wake_route_identity(
                sandbox.id,
                node.id,
                &response,
                ReceiptRecord::Unchanged,
                false,
            )
            .await?;
        Ok(match receipt {
            Some(receipt) => RouteCatchUp::CaughtUp {
                execution_generation: receipt.execution_generation().get(),
            },
            None => RouteCatchUp::NotNeeded,
        })
    }

    /// Places a row with no active node back on `node` when the record there
    /// still holds or is moving a VM and no restore owner can still record a
    /// newer execution. A wake that raced that node's suspend leaves such a
    /// record: the projection clears `active_node_id` while the wake runs,
    /// and that wake's receipt can lag the record, or never land if its API
    /// process stops first. Restoring around it would start a second copy
    /// from an older snapshot, so the row adopts the running one instead,
    /// with no new generation.
    ///
    /// One transaction adopts it. After taking the `sandboxes` row lock, it
    /// reads the route identity and the last reservation, and requires the
    /// route identity on `node` at an execution generation at most the
    /// record's, and the record's generation at most the last one reserved.
    /// Its guarded write then fences on the lifecycle the caller read, no
    /// active node, and no live restore lease (whose owner's restore answers
    /// for itself). A row that holds a restore-lease token is adopted only
    /// when the route identity, the record and the last reservation are one
    /// generation:
    ///
    /// - On a tokenless row no restore owner can still persist a receipt or
    ///   complete: both fence on the token, which a claim writes and leaving
    ///   `restoring` clears. A reservation above the record was abandoned, or
    ///   is a wake through this node's Wake, which the adoption joins. An
    ///   abandoned restore may still have started a VM on another worker.
    /// - A newer execution whose receipt landed on another worker would have
    ///   moved the route identity there: a receipt moves it only to the row's
    ///   active node. A restore whose receipt was refused after its lease was
    ///   cleared can leave an untracked copy on another worker; no route
    ///   reaches it, so adopting this node's record is still right.
    /// - A row that still holds a token (`restoring`, its lease expired) may
    ///   have an owner whose Start ran and whose receipt has not landed.
    ///   Adopting clears the token that receipt fences on, and an owner whose
    ///   receipt is refused after a remote-snapshot restore deletes that
    ///   destination, which may be the copy just adopted. Such a row is
    ///   adopted only when its last reservation is the persisted receipt's
    ///   execution.
    /// - A record older than the route identity is not adopted.
    ///
    /// A `Started` record leaves the row `started` only when the route
    /// identity already names the record's execution, so a route token minted
    /// from it reaches that execution. The wake path catches a trailing route
    /// identity up first (`catch_up_route_identity`). Otherwise the row keeps
    /// the read lifecycle for the wake through its worker to finish, and that
    /// Wake's receipt catches the route identity up. A `started` row the
    /// lookup adopts stays `started` with its route identity as it was.
    /// Returns the node the row is placed on, which is another writer's when
    /// that writer placed it first.
    async fn adopt_live_source_record(
        &self,
        sandbox_id: SandboxId,
        read_lifecycle: SandboxLifecycle,
        node: &DirectNode,
        record: &pplx_space_sbx_mgr_client::proto::SandboxInfo,
    ) -> Result<Option<DirectNode>, SubstrateError> {
        use pplx_space_sbx_mgr_client::proto::SandboxLifecycleState;

        let Some(execution_generation) = adoptable_execution_generation(record) else {
            return Ok(None);
        };
        let started = record
            .observed_status()
            .is_ok_and(|status| status.is_unowned(SandboxLifecycleState::Started));
        self.adopt_live_execution(
            sandbox_id,
            read_lifecycle,
            node,
            execution_generation,
            started,
        )
        .await
    }

    /// [`Self::adopt_live_source_record`] for an execution on `node` at
    /// `execution_generation`, `started` when its worker runs it.
    ///
    /// One transaction selects the candidate with the full guard in one
    /// statement, locks only that `sandboxes` row, and makes the guarded
    /// write ([`sandbox_direct::adopt_live_execution`]) with the two facts the
    /// route identity and the last reservation give. The joined `UPDATE ...
    /// FROM` it replaced locked only a row its snapshot matched, and so does
    /// this: a row another restore owns under a live lease returns no row
    /// without waiting, so Wake still reports the restore in flight. The
    /// route rows take no lock and come from the same snapshot. Locking them
    /// would order the adoption against writers that take the route identity
    /// and the provenance in different orders.
    async fn adopt_live_execution(
        &self,
        sandbox_id: SandboxId,
        read_lifecycle: SandboxLifecycle,
        node: &DirectNode,
        execution_generation: i64,
        started: bool,
    ) -> Result<Option<DirectNode>, SubstrateError> {
        let mut transaction = self
            .pool
            .begin()
            .await
            .db_context("failed to begin the live record's adoption")?;
        // The candidate's row lock is the transaction's first statement; see
        // the verb for what it locks and why.
        let route = sandbox_direct::adoption::lock_live_adoption_candidate(
            &mut transaction,
            sandbox_id,
            read_lifecycle,
            node.id,
            execution_generation,
        )
        .await
        .db_context("failed to select the sandbox for the live record's adoption")?;
        let adoptable = route.map(
            |sandbox_direct::adoption::LiveAdoptionGenerations {
                 execution_generation: route_generation,
                 last_execution_generation: last_generation,
             }| {
                (
                    route_generation == execution_generation
                        && last_generation == execution_generation,
                    started && route_generation == execution_generation,
                )
            },
        );
        let adopted = match adoptable {
            Some((one_generation, started_now)) => sandbox_direct::adopt_live_execution(
                &mut transaction,
                sandbox_id,
                node.id,
                read_lifecycle,
                one_generation,
                started_now,
            )
            .await
            .db_context("failed to adopt the live record's placement")?,
            None => false,
        };
        transaction
            .commit()
            .await
            .db_context("failed to commit the live record's adoption")?;
        if adopted {
            tracing::info!(
                sandbox_id = %sandbox_id,
                node_id = %node.id,
                execution_generation,
                from_lifecycle = read_lifecycle.as_str(),
                "placed a sandbox with no active node back on the node still running it"
            );
            return Ok(Some(node.clone()));
        }
        self.active_sandbox_node(sandbox_id).await
    }

    async fn delete_source_suspended_sandbox_best_effort(
        &self,
        sandbox_id: SandboxId,
        source_node_id: NodeId,
        restored_node_id: NodeId,
        lease: DirectRestoreLease,
    ) -> Result<(), SubstrateError> {
        if source_node_id == restored_node_id {
            return Ok(());
        }

        // The source delete cannot carry a fencing token to node-manager, so
        // renew the database lease for twice the bounded RPC window before
        // issuing it. A successor cannot claim the sandbox while this owner
        // can still delete the old source execution.
        let source_node = match self.direct_node_by_id(source_node_id).await {
            Ok(node) => node,
            Err(error) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    source_node_id = %source_node_id,
                    restored_node_id = %restored_node_id,
                    %error,
                    "direct cross-node restore could not resolve source node for cleanup"
                );
                return Ok(());
            }
        };

        let (_, mut client) = match self.worker_client_for_node(&source_node).await {
            Ok(client) => client,
            Err(error) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    source_node_id = %source_node_id,
                    restored_node_id = %restored_node_id,
                    %error,
                    "direct cross-node restore could not reach source node for cleanup"
                );
                return Ok(());
            }
        };

        // A wake that raced the source's suspend can leave a live record
        // there, newer than the snapshot just restored, so the cleanup deletes
        // only a record whose lifecycle it reads as outside the live set.
        match tokio::time::timeout(
            DIRECT_SOURCE_RECORD_READ_TIMEOUT,
            node_sandbox_record(&mut client, sandbox_id),
        )
        .await
        {
            Ok(Ok(None)) => return Ok(()),
            Ok(Ok(Some(record))) => match record.observed_status() {
                Ok(status) if !status.unowned().is_some_and(lifecycle_holds_live_runtime) => {}
                Ok(status) => {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        source_node_id = %source_node_id,
                        restored_node_id = %restored_node_id,
                        lifecycle = status.label(),
                        "leaving the source-node copy after direct cross-node restore because it reports a live record"
                    );
                    return Ok(());
                }
                // sandbox-manager publishes `Unspecified` for a label it
                // cannot parse, and an API older than its nodes cannot decode
                // a newer value; either may still hold a VM.
                Err(error) => {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        source_node_id = %source_node_id,
                        restored_node_id = %restored_node_id,
                        %error,
                        "leaving the source-node copy after direct cross-node restore because its record's lifecycle cannot be decoded"
                    );
                    return Ok(());
                }
            },
            Ok(Err(error)) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    source_node_id = %source_node_id,
                    restored_node_id = %restored_node_id,
                    %error,
                    "leaving the source-node copy after direct cross-node restore because its record cannot be read"
                );
                return Ok(());
            }
            Err(_) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    source_node_id = %source_node_id,
                    restored_node_id = %restored_node_id,
                    "leaving the source-node copy after direct cross-node restore because its record read timed out"
                );
                return Ok(());
            }
        }

        if let Err(error) = self.renew_direct_restore_lease(sandbox_id, lease).await {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                source_node_id = %source_node_id,
                restored_node_id = %restored_node_id,
                %error,
                "skipping old source-node cleanup because the direct restore lease could not be renewed"
            );
            return Ok(());
        }
        let delete = tokio::time::timeout(
            DIRECT_NODE_RPC_TIMEOUT,
            client.delete_sandbox(pplx_space_sbx_mgr_client::proto::DeleteRequest {
                sandbox_id: sandbox_id.to_string(),
                template_filter: None,
                blocking: false,
                discard_retained_filesystem_reason: None,
            }),
        )
        .await;
        match delete {
            Err(_) => tracing::warn!(
                sandbox_id = %sandbox_id,
                source_node_id = %source_node_id,
                restored_node_id = %restored_node_id,
                "timed out cleaning old source-node suspended sandbox after direct cross-node restore"
            ),
            Ok(Ok(_)) => tracing::info!(
                sandbox_id = %sandbox_id,
                source_node_id = %source_node_id,
                restored_node_id = %restored_node_id,
                "deleted old source-node suspended sandbox after direct cross-node restore"
            ),
            Ok(Err(error)) if error.code() == Code::NotFound => tracing::debug!(
                sandbox_id = %sandbox_id,
                source_node_id = %source_node_id,
                restored_node_id = %restored_node_id,
                %error,
                "old source-node suspended sandbox was already absent after direct cross-node restore"
            ),
            Ok(Err(error)) => tracing::warn!(
                sandbox_id = %sandbox_id,
                source_node_id = %source_node_id,
                restored_node_id = %restored_node_id,
                %error,
                "failed to clean up old source-node suspended sandbox after direct cross-node restore"
            ),
        }
        Ok(())
    }

    async fn mark_cached_worker_create_failure(
        &self,
        node: &DirectNode,
        failure: CachedWorkerFailure,
        reason: String,
    ) {
        let scheduling_status = failure.scheduling_status();
        let reachable = failure.reachable();
        if let Err(error) = pplx_space_node_status_store::create_failure::record_create_failure(
            &self.pool,
            node.id,
            reachable,
            &reason,
            DIRECT_NODE_CREATE_FAILURE_TTL_SECS,
            scheduling_status,
        )
        .await
        {
            tracing::warn!(
                node_id = %node.id,
                scheduling_status,
                %error,
                "failed to update cached worker status after create failure"
            );
        }
    }

    async fn try_create_on_worker_candidates<'req>(
        &self,
        request: &CreateExecutionRequest<'req>,
        one_shot_create: bool,
        candidates: Vec<DirectNode>,
        source: WorkerCandidateSource,
        failures: &mut Vec<String>,
    ) -> Result<Option<WorkerCreateSelection>, SubstrateError> {
        let sandbox_id = request.sandbox_id;
        let create_policy = override_request_policy(request.network_policy_override);
        for node in candidates {
            let worker = self
                .worker_client_for_node_with_timeout(&node, source.request_timeout())
                .await;
            match worker {
                Ok((endpoint, mut client)) => {
                    tracing::info!(
                        sandbox_id = %sandbox_id,
                        node_id = %node.id,
                        node_api_endpoint = %node.node_api_endpoint,
                        candidate_source = source.as_str(),
                        "selected direct worker node"
                    );

                    let boot_mode = direct_create_boot_mode(request.template_ref.boot_mode)?;
                    let create_response = client
                        .create_sandbox(pplx_space_sbx_mgr_client::proto::CreateRequest {
                            expected_policy_ref: String::new(),
                            environment: None,
                            template: request.template_ref.template.as_str().to_string(),
                            owner: request.actor.sandbox_owner.to_string(),
                            runtime: request.template_ref.runtime.to_string(),
                            snapshots_enabled: false,
                            autostart: one_shot_create,
                            pool_template: None,
                            volume_encryption: request.volume_encryption,
                            boot_mode,
                            blocking: one_shot_create,
                            sandbox_id: Some(sandbox_id.to_string()),
                            content_hash: request.template_ref.content_hash.map(ToOwned::to_owned),
                            env: request.env.clone().into_iter().collect(),
                            auto_lifecycle: Some(policy_to_proto(request.auto_lifecycle)),
                            rootfs_size_mb: request.resources.disk_mib,
                            network_policy: create_policy.clone(),
                            network_policy_generation: request.network_policy_generation,
                            network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
                            auto_lifecycle_authority: PolicyAuthority::Cluster.as_proto_i32(),
                            template_network_policy: Some(network_policy_to_proto(
                                request.template_network_policy,
                            )),
                            template_network_policy_generation: request
                                .template_network_policy_generation,
                            template_network_policy_authority: PolicyAuthority::Cluster
                                .as_proto_i32(),
                            route_identity: None,
                            disk_io_max_operations_per_sec: Some(
                                request.disk_io_limits.max_operations_per_sec(),
                            ),
                            disk_io_max_bandwidth_mib_per_sec: Some(
                                request.disk_io_limits.max_bandwidth_mib_per_sec(),
                            ),
                            // The gate checked this candidate's own inventory
                            // row, which names the build a create without a
                            // preference resolves.
                            required_environment: None,
                            guest_config_json: None,
                            guest_config_generation: 0,
                            warm_pool_slot: false,
                        })
                        .await;

                    match create_response {
                        Ok(response) => {
                            return Ok(Some((node, endpoint, client, response.into_inner())));
                        }
                        Err(status) => {
                            if pplx_space_sbx_mgr_client::is_template_policy_dependency(&status)
                                && should_try_next_worker_candidate(&status)
                            {
                                // A different worker may already have the owner policy.
                                // Keep failover, without poisoning worker health/capacity
                                // when its template-manager is unavailable or behind.
                                tracing::warn!(
                                    sandbox_id = %sandbox_id,
                                    node_id = %node.id,
                                    error = %status,
                                    "template policy not ready; trying another worker"
                                );
                                failures
                                    .push(format!("{}: template policy error: {status}", node.id));
                                continue;
                            }
                            if let Some(failure) = cached_worker_failure_from_create_status(&status)
                            {
                                let reason = format!("node-api create error: {status}");
                                self.mark_cached_worker_create_failure(
                                    &node,
                                    failure,
                                    reason.clone(),
                                )
                                .await;
                                tracing::warn!(
                                    sandbox_id = %sandbox_id,
                                    node_id = %node.id,
                                    scheduling_status = failure.scheduling_status(),
                                    candidate_source = source.as_str(),
                                    error = %status,
                                    "direct worker create failed with retryable node status; trying another worker"
                                );
                                failures.push(format!("{}: {reason}", node.id));
                                continue;
                            }
                            return Err(direct_create_status_error(status));
                        }
                    }
                }
                Err(error) => {
                    self.mark_cached_worker_create_failure(
                        &node,
                        CachedWorkerFailure::Unavailable,
                        format!("worker connect error: {error}"),
                    )
                    .await;
                    tracing::warn!(
                        node_id = %node.id,
                        candidate_source = source.as_str(),
                        %error,
                        "ready direct worker node is not reachable; trying another worker"
                    );
                    failures.push(format!("{}: {error}", node.id));
                }
            }
        }

        Ok(None)
    }

    async fn worker_client_for_sandbox(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<(DirectNode, Endpoint, RuntimeClient), SubstrateError> {
        let node = self.sandbox_node(sandbox_id).await?;
        self.worker_client_for_node(&node)
            .await
            .map(|(endpoint, client)| (node, endpoint, client))
    }

    async fn node_client(&self, sandbox_id: SandboxId) -> Result<RuntimeClient, ControllerError> {
        let (_, _, client) = self
            .worker_client_for_sandbox(sandbox_id)
            .await
            .map_err(ControllerError::from)?;
        Ok(client)
    }

    async fn builder_node_client(&self) -> Result<BuilderClient, ControllerError> {
        let mut failures = Vec::new();
        for node in self
            .random_ready_nodes(SpaceNodeRole::Builder)
            .await
            .map_err(ControllerError::from)?
        {
            let endpoint = match Self::endpoint(&node.node_api_endpoint) {
                Ok(endpoint) => endpoint,
                Err(error) => {
                    tracing::warn!(
                        node_id = %node.id,
                        %error,
                        "registered direct builder node has invalid endpoint; trying another builder"
                    );
                    failures.push(format!("{}: {error}", node.id));
                    continue;
                }
            };
            match connect_builder(endpoint, self.builder_connect_retry_policy).await {
                Ok(client) => return Ok(client),
                Err(error) => {
                    tracing::warn!(
                        node_id = %node.id,
                        %error,
                        "registered direct builder node is not reachable; trying another builder"
                    );
                    failures.push(format!("{}: {error}", node.id));
                }
            }
        }

        Err(ControllerError::service_unavailable(format!(
            "no reachable cached-ready builder node-api nodes: {}",
            failures.join("; ")
        )))
    }
}

impl SubstrateAdapter for DirectSubstrate {
    fn managed_by(&self) -> &'static str {
        "space"
    }

    fn capabilities(&self) -> SubstrateCapabilities {
        SubstrateCapabilities::DIRECT
    }

    fn check_node_pool_placement(&self, node_pool: &NodePoolName) -> Result<(), SubstrateError> {
        refuse_node_pool_placement(node_pool)
    }

    fn check_environment_memory_retirement(&self) -> Result<(), SubstrateError> {
        refuse_environment_memory_retirement()
    }

    fn pool_eligible_for_request(
        &self,
        boot_mode: CreateBootMode,
        backend: &str,
        wait_until_ready: bool,
        disk_mib: Option<u32>,
        file_changes_enabled: bool,
        implicit_wake_enabled: bool,
    ) -> bool {
        pplx_space_substrate::default_pool_eligible_for_request(
            boot_mode,
            backend,
            wait_until_ready,
            disk_mib,
            file_changes_enabled,
            implicit_wake_enabled,
        )
    }

    /// The direct substrate adopts pool sandboxes via `AdoptPoolSandbox`, which
    /// carries `env` and has sbx-mgr update `process_env` before resume, so
    /// env-bearing creates stay pool-eligible here.
    fn pool_supports_request_env(&self) -> bool {
        true
    }

    async fn claim_pooled_execution(
        &self,
        request: &PooledExecutionClaimRequest<'_>,
    ) -> Result<PooledExecutionClaimAttempt, ControllerError> {
        if request.vcpu.is_some() || request.memory_mib.is_some() {
            return Ok(PooledExecutionClaimAttempt::missed(None));
        }
        // Direct pools have no encryptable partition and AdoptPoolSandbox
        // cannot apply encryption to a running plaintext member; miss to the
        // cold path, mirroring the Kubernetes partition filter.
        if request.volume_encryption {
            return Ok(PooledExecutionClaimAttempt::missed(None));
        }

        let adopt_policy = override_request_policy(request.network_policy_override);
        let candidates = self
            .pooled_worker_candidates(request.template, request.content_hash, request.runtime)
            .await?;
        let mut attempted_pool_shape = None;
        for candidate in candidates {
            let pool_shape = match Self::pool_candidate_shape(&candidate) {
                Ok(pool_shape) => pool_shape,
                Err(error) => {
                    tracing::warn!(
                        node_id = %candidate.id,
                        content_hash = %candidate.content_hash,
                        %error,
                        "skipping direct pool candidate with incomplete shape inventory"
                    );
                    continue;
                }
            };
            let (vcpu, memory_mib) = match pool_shape {
                Some(pool_shape) => (Some(pool_shape.vcpu), Some(pool_shape.memory_mib)),
                None => (None, None),
            };
            attempted_pool_shape = pool_shape;
            let endpoint =
                Self::endpoint(&candidate.node_api_endpoint).map_err(ControllerError::from)?;
            let mut runtime = match connect_worker(endpoint.clone()).await {
                Ok(client) => client,
                Err(error) => {
                    tracing::warn!(
                        node_id = %candidate.id,
                        %error,
                        "direct pool candidate is not reachable; trying another worker"
                    );
                    continue;
                }
            };

            if let Err(error) = runtime
                .require_activation_policy_support(DIRECT_NODE_RPC_TIMEOUT)
                .await
            {
                tracing::warn!(node_id = %candidate.id, %error,
                    "direct pool candidate cannot install activation policy; trying another worker");
                continue;
            }
            let mut client = runtime.internal_client();
            let response = client
                .adopt_pool_sandbox(pplx_space_sbx_mgr_client::proto::AdoptPoolSandboxRequest {
                    expected_policy_sha256: String::new(),
                    template: request.template.to_string(),
                    owner: request.actor.sandbox_owner.to_string(),
                    env: request
                        .env
                        .iter()
                        .map(|(key, value)| (key.clone(), value.clone()))
                        .collect(),
                    auto_lifecycle: Some(policy_to_proto(request.auto_lifecycle)),
                    network_policy: adopt_policy.clone(),
                    network_policy_generation: request.network_policy_generation,
                    network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
                    auto_lifecycle_authority: PolicyAuthority::Cluster.as_proto_i32(),
                    content_hash: request.content_hash.map(ToOwned::to_owned),
                    template_network_policy: Some(network_policy_to_proto(
                        request.template_network_policy,
                    )),
                    template_network_policy_generation: request.template_network_policy_generation,
                    template_network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
                    route_identity: None,
                })
                .instrument(tracing::info_span!(
                    "substrate.direct.pool.adopt",
                    template = request.template,
                    content_hash = request.content_hash.unwrap_or(""),
                    node_id = %candidate.id,
                ))
                .await;

            match response {
                Ok(response) => {
                    let response = response.into_inner();
                    let sandbox_id = response.sandbox_id;
                    let sandbox_uuid = match sandbox_id.parse::<SandboxId>() {
                        Ok(sandbox_uuid) => sandbox_uuid,
                        Err(error) => {
                            Self::delete_adopted_pool_sandbox_best_effort(
                                endpoint,
                                candidate.id,
                                &sandbox_id,
                                "adopt_pool_sandbox returned invalid sandbox id",
                            )
                            .await;
                            return Err(ControllerError::internal(format!(
                                "direct pool adopted invalid sandbox id {sandbox_id}: {error}"
                            )));
                        }
                    };
                    let route_identity = match response
                        .route_identity
                        .map(|identity| parse_direct_route_identity(sandbox_uuid, identity))
                        .transpose()
                    {
                        Ok(None) => {
                            Self::delete_adopted_pool_sandbox_best_effort(
                                endpoint,
                                candidate.id,
                                &sandbox_id,
                                "pool adoption omitted its route identity",
                            )
                            .await;
                            return Err(ControllerError::internal(
                                "pool adoption omitted its route identity",
                            ));
                        }
                        Ok(Some(identity)) if identity.current_node_id() == candidate.id => {
                            identity
                        }
                        Ok(Some(identity)) => {
                            Self::delete_adopted_pool_sandbox_best_effort(
                                endpoint,
                                candidate.id,
                                &sandbox_id,
                                "pool adoption route receipt targeted another node",
                            )
                            .await;
                            return Err(ControllerError::internal(format!(
                                "pool adoption route identity targets node {}, expected {}",
                                identity.current_node_id(),
                                candidate.id
                            )));
                        }
                        Err(error) => {
                            Self::delete_adopted_pool_sandbox_best_effort(
                                endpoint,
                                candidate.id,
                                &sandbox_id,
                                "pool adoption route receipt was invalid",
                            )
                            .await;
                            return Err(ControllerError::internal(error.to_string()));
                        }
                    };
                    let claim = PooledExecutionClaim {
                        claim_id: Uuid::now_v7(),
                        pool_slot_id: None,
                        sandbox_id: sandbox_uuid,
                        content_hash: candidate.content_hash,
                        template_release_id: None,
                        pod_name: sandbox_id.clone(),
                        pod_uid: None,
                        execution_generation: route_identity
                            .execution_generation()
                            .get()
                            .cast_unsigned(),
                        pod_ip: String::new(),
                        vcpu,
                        memory_mib,
                        disk_mib: None,
                        disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
                        active_node_id: Some(candidate.id),
                        route_identity: Some(route_identity),
                    };
                    return Ok(match pool_shape {
                        Some(pool_shape) => PooledExecutionClaimAttempt::claimed(claim, pool_shape),
                        None => PooledExecutionClaimAttempt {
                            claim: Some(claim),
                            pool_shape: None,
                            refusal: None,
                        },
                    });
                }
                Err(error) if matches!(error.code(), Code::ResourceExhausted | Code::NotFound) => {
                    tracing::debug!(
                        node_id = %candidate.id,
                        template = request.template,
                        %error,
                        "direct pool candidate had stale inventory; trying another worker"
                    );
                }
                Err(error) if should_try_next_worker_candidate(&error) => {
                    tracing::warn!(
                        node_id = %candidate.id,
                        template = request.template,
                        code = ?error.code(),
                        %error,
                        "direct pool candidate adoption failed; trying another worker"
                    );
                }
                Err(error) => {
                    return Err(ControllerError::internal(format!(
                        "direct pool adoption failed: {error}"
                    )));
                }
            }
        }

        Ok(PooledExecutionClaimAttempt::missed(attempted_pool_shape))
    }

    async fn persist_pooled_execution_claim<C>(
        &self,
        tx: &mut C,
        _request: &PooledExecutionClaimRequest<'_>,
        claim: &PooledExecutionClaim,
    ) -> Result<(), ControllerError>
    where
        for<'a> &'a mut C: pplx_space_postgres_pool::Executor<'a>,
    {
        let Some(identity) = claim.route_identity.as_ref() else {
            return Ok(());
        };
        let persisted = persist_monotonic_direct_route_identity(tx, identity)
            .await
            .map_err(|error| {
                db_contention_error("failed to persist pooled direct route identity", &error)
            })?;
        if !persisted {
            return Err(ControllerError::internal(format!(
                "refused stale pooled direct route identity for sandbox {}",
                claim.sandbox_id
            )));
        }
        Ok(())
    }

    async fn prepare_pooled_execution(
        &self,
        _metric_identity: pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity,
        _request: &PooledExecutionClaimRequest<'_>,
        claim: &PooledExecutionClaim,
        policy: &AutoLifecyclePolicy,
        wait_until_ready: bool,
        timeout: Duration,
    ) -> Result<Option<AppliedSandboxResources>, ControllerError> {
        let sandbox_id = claim.sandbox_id;
        let (node, _, mut client) = self
            .worker_client_for_sandbox(sandbox_id)
            .await
            .map_err(ControllerError::from)?;
        client.require_activation_policy_support(timeout).await?;
        let generation = claim
            .route_identity
            .as_ref()
            .map(|identity| identity.execution_generation())
            .ok_or_else(|| {
                ControllerError::service_unavailable("pooled resume has no execution generation")
            })?;
        let response = client
            .resume_sandbox(pplx_space_sbx_mgr_client::proto::ResumeRequest {
                activation_auto_lifecycle: Some(policy.into()),
                expected_execution_generation: Some(generation.get()),
                sandbox_id: sandbox_id.to_string(),
                blocking: wait_until_ready,
                ready_timeout_secs: Some(timeout.as_secs() as u32),
            })
            .await
            .map_err(|err| ControllerError::internal(format!("node-api resume error: {err}")))?;
        let response = response.into_inner();
        let effective_shape = AppliedSandboxResources::from_proto(response.effective_shape);
        self.persist_route_identity_receipt(
            sandbox_id,
            node.id,
            &sandbox_id.to_string(),
            response.route_identity,
            DirectRouteIdentityOperation::Resume,
            // The adoption's `insert_pooled` recorded the claiming client.
            ReceiptRecord::Unchanged,
        )
        .await
        .map_err(ControllerError::from)?;
        Ok(effective_shape)
    }

    /// Direct adopts node-side and has no pod to label.
    async fn label_adopted_execution(
        &self,
        _claim: &PooledExecutionClaim,
        _client_id: Option<&pplx_space_accounts::ClientId>,
        _on_transient: pplx_space_substrate::AdoptionLabelTransient,
    ) -> Result<pplx_space_substrate::AdoptionLabelOutcome, ControllerError> {
        Ok(pplx_space_substrate::AdoptionLabelOutcome::Labeled)
    }

    async fn rollback_pooled_execution_claim(
        &self,
        claim: &PooledExecutionClaim,
    ) -> Result<(), ControllerError> {
        let Some(node_id) = claim.active_node_id else {
            return Ok(());
        };
        let node = match self.direct_node_by_id(node_id).await {
            Ok(node) => node,
            Err(SubstrateError::Unavailable { message }) => {
                tracing::warn!(
                    node_id = %node_id,
                    sandbox_id = %claim.sandbox_id,
                    %message,
                    "direct pool rollback could not resolve adopted worker; treating as best-effort no-op"
                );
                return Ok(());
            }
            Err(error) => return Err(ControllerError::from(error)),
        };
        let (_, mut client) = self
            .worker_client_for_node(&node)
            .await
            .map_err(ControllerError::from)?;
        if let Err(err) = client
            .delete_sandbox(pplx_space_sbx_mgr_client::proto::DeleteRequest {
                sandbox_id: claim.sandbox_id.to_string(),
                template_filter: None,
                blocking: false,
                discard_retained_filesystem_reason: None,
            })
            .await
            && !is_idempotent_pool_rollback_delete(&err)
        {
            return Err(ControllerError::internal(format!(
                "pool claim leaked on node {node_id}: node-api delete adopted pool sandbox failed: {err}"
            )));
        }
        self.clear_direct_route_identity(claim.sandbox_id)
            .await
            .map_err(ControllerError::from)?;
        Ok(())
    }

    async fn create_execution<'a>(
        &'a self,
        request: CreateExecutionRequest<'a>,
    ) -> Result<CreateExecutionOutcome, SubstrateError> {
        if let Some(node_pool) = request.node_pool {
            refuse_node_pool_placement(node_pool)?;
        }
        if request
            .gpu
            .is_some_and(pplx_space_substrate::GpuExecutionSpec::is_enabled)
        {
            return Err(SubstrateError::Unsupported {
                message: "GPU execution requires the Kubernetes substrate".to_string(),
            });
        }
        ensure_direct_create_supported(request.restore_from.is_some())?;
        let one_shot_create = use_one_shot_create(
            request.wait_until_ready,
            request.template_ref.boot_mode,
            request.resources,
        );
        let sandbox_id = request.sandbox_id;
        if one_shot_create {
            route_provenance::initialize(&self.pool, sandbox_id)
                .await
                .map_err(direct_route_generation_reservation_error)?;
        }
        let cached_candidates = self
            .create_candidates_from_cache(
                request.template_ref.template.as_str(),
                request.template_ref.content_hash,
                request.template_ref.runtime,
                request.template_ref.boot_mode,
            )
            .await?;
        let mut failures = Vec::new();
        let mut selected = self
            .try_create_on_worker_candidates(
                &request,
                one_shot_create,
                cached_candidates,
                WorkerCandidateSource::CachedTemplate,
                &mut failures,
            )
            .await?;

        if selected.is_none()
            && pull_on_create_allowed(
                request.template_ref.content_hash,
                request.template_ref.boot_mode,
            )
        {
            tracing::info!(
                sandbox_id = %sandbox_id,
                template = %request.template_ref.template,
                content_hash = ?request.template_ref.content_hash,
                "no cached direct worker accepted create; trying pull-on-create candidates"
            );
            let pull_candidates = self
                .pull_on_create_worker_candidates(
                    request.template_ref.template.as_str(),
                    request.template_ref.content_hash,
                    request.template_ref.runtime,
                )
                .await?;
            selected = self
                .try_create_on_worker_candidates(
                    &request,
                    one_shot_create,
                    pull_candidates,
                    WorkerCandidateSource::PullOnCreate,
                    &mut failures,
                )
                .await?;
        }

        let Some((node, endpoint, mut client, create_response)) = selected else {
            let failure_summary = if failures.is_empty() {
                "no eligible candidates".to_string()
            } else {
                failures.join("; ")
            };
            return Err(SubstrateError::Unavailable {
                message: format!(
                    "no direct worker node-api nodes accepted create for template {}{}: {}",
                    request.template_ref.template,
                    request
                        .template_ref
                        .content_hash
                        .map(|hash| format!("@{hash}"))
                        .unwrap_or_default(),
                    failure_summary
                ),
            });
        };

        let boot_mode_used =
            BootMode::try_from(create_response.boot_mode_used).unwrap_or(BootMode::Unspecified);

        if one_shot_create {
            let route_identity = self
                .persist_created_route_identity_or_cleanup(
                    &mut client,
                    sandbox_id,
                    node.id,
                    &create_response.sandbox_id,
                    create_response.route_identity.clone(),
                    DirectRouteIdentityOperation::Create,
                )
                .await?;
            let execution_generation = receipt_execution_generation(route_identity.as_ref());
            return Ok(CreateExecutionOutcome {
                lease_completion: direct_lease_completion(route_identity.as_ref(), None),
                rollback_attempt: None,
                sandbox_id,
                binding: Some(ExecutionBinding {
                    execution_object_id: sandbox_id.to_string(),
                    runtime_endpoint: endpoint,
                    execution_generation,
                }),
                initial_lifecycle: "started",
                initial_placement: "on_node",
                active_node_id: Some(node.id),
                effective_shape: pplx_space_substrate::AppliedSandboxResources::from_proto(
                    create_response.effective_shape,
                ),
                command_ready: true,
            });
        }

        if boot_mode_used == BootMode::Pool {
            if let Err(error) = route_provenance::initialize(&self.pool, sandbox_id)
                .await
                .map_err(direct_route_generation_reservation_error)
            {
                let delete_outcome = client
                    .delete_sandbox(pplx_space_sbx_mgr_client::proto::DeleteRequest {
                        sandbox_id: sandbox_id.to_string(),
                        template_filter: None,
                        blocking: false,
                        discard_retained_filesystem_reason: None,
                    })
                    .await;
                if let Err(delete_err) = delete_outcome
                    && !is_idempotent_pool_rollback_delete(&delete_err)
                {
                    let _ =
                        pplx_space_sandbox_store::create::record_created_placement_if_unplaced_creating(
                            &self.pool, sandbox_id, node.id,
                        )
                        .await;
                    return Err(error.demoted_after_side_effect());
                }
                return Err(error);
            }
            let resume_result = client
                .resume_sandbox(pplx_space_sbx_mgr_client::proto::ResumeRequest {
                    activation_auto_lifecycle: None,
                    expected_execution_generation: None,
                    sandbox_id: sandbox_id.to_string(),
                    blocking: request.wait_until_ready,
                    ready_timeout_secs: None,
                })
                .await;
            let resume_response = match resume_result {
                Ok(response) => response.into_inner(),
                Err(err) => {
                    if let Err(delete_err) = client
                        .delete_sandbox(pplx_space_sbx_mgr_client::proto::DeleteRequest {
                            sandbox_id: sandbox_id.to_string(),
                            template_filter: None,
                            blocking: false,
                            discard_retained_filesystem_reason: None,
                        })
                        .await
                    {
                        tracing::warn!(
                            sandbox_id = %sandbox_id,
                            error = %delete_err,
                            "best-effort sandbox delete RPC failed after pooled resume failure"
                        );
                    }
                    return Err(SubstrateError::Failed {
                        message: format!("node-api resume error: {err}"),
                    });
                }
            };
            let route_identity = self
                .persist_created_route_identity_or_cleanup(
                    &mut client,
                    sandbox_id,
                    node.id,
                    &sandbox_id.to_string(),
                    resume_response.route_identity,
                    DirectRouteIdentityOperation::Resume,
                )
                .await?;
            let execution_generation = receipt_execution_generation(route_identity.as_ref());

            return Ok(CreateExecutionOutcome {
                lease_completion: direct_lease_completion(route_identity.as_ref(), None),
                rollback_attempt: None,
                sandbox_id,
                binding: Some(ExecutionBinding {
                    execution_object_id: sandbox_id.to_string(),
                    runtime_endpoint: endpoint,
                    execution_generation,
                }),
                initial_lifecycle: "started",
                initial_placement: "on_node",
                active_node_id: Some(node.id),
                effective_shape: pplx_space_substrate::AppliedSandboxResources::from_proto(
                    resume_response.effective_shape,
                ),
                command_ready: true,
            });
        }

        let from_warm = boot_mode_used == BootMode::BaseSnapshot;
        let node_id = node.id;
        let start_route_identity_result = if create_response.route_identity.is_some() {
            self.persist_created_route_identity_or_cleanup(
                &mut client,
                sandbox_id,
                node_id,
                &create_response.sandbox_id,
                create_response.route_identity,
                DirectRouteIdentityOperation::Create,
            )
            .await?;
            self.reserve_direct_activation_route_identity(sandbox_id, node_id)
                .await
        } else {
            self.initialize_direct_activation_route_identity(sandbox_id, node_id)
                .await
        };
        let start_route_identity = match start_route_identity_result {
            Ok(identity) => identity,
            Err(error) => {
                let removal_confirmed = match client
                    .delete_sandbox(pplx_space_sbx_mgr_client::proto::DeleteRequest {
                        sandbox_id: sandbox_id.to_string(),
                        template_filter: None,
                        blocking: false,
                        discard_retained_filesystem_reason: None,
                    })
                    .await
                {
                    Ok(_) => true,
                    // Already gone, or already being deleted — nothing is left
                    // for a retry to duplicate.
                    Err(delete_error) if is_idempotent_pool_rollback_delete(&delete_error) => true,
                    Err(delete_error) => {
                        tracing::warn!(
                            sandbox_id = %sandbox_id,
                            %error,
                            %delete_error,
                            "best-effort sandbox delete RPC failed after route identity preparation failure"
                        );
                        false
                    }
                };
                // Route-identity preparation reads and writes this service's
                // database (`recover_direct_route_provenance` classifies
                // contention), so `error` can be a retryable 503. The node has
                // already created the sandbox by this point, so when the
                // compensating delete did not confirm removal the caller must
                // not be told to retry: `create` mints a fresh `SandboxId`, so
                // the retry leaves this one live under an id it never learns.
                if removal_confirmed {
                    return Err(error);
                }
                return Err(error.demoted_after_side_effect());
            }
        };
        let start_result = client
            .start_sandbox(pplx_space_sbx_mgr_client::proto::StartRequest {
                activation_auto_lifecycle: None,
                operation_activation_attempt_id: None,
                restore_artifact_as_new: None,
                expected_local_artifact_id: None,
                cold_boot_target_environment: None,
                sandbox_id: sandbox_id.to_string(),
                vcpu: request.resources.vcpu,
                memory_mib: request.resources.memory_mib,
                checkpoint: None,
                from_warm,
                blocking: request.wait_until_ready,
                netns_path: None,
                ready_timeout_secs: None,
                target_state: 0,
                suspend_restore_storage_uri: None,
                suspend_restore_source_node: None,
                route_identity: Some(start_route_identity.clone()),
                memory_declared: false,
            })
            .await;
        let start_response = match start_result {
            Ok(response) => response.into_inner(),
            Err(err) => {
                if let Err(delete_err) = client
                    .delete_sandbox(pplx_space_sbx_mgr_client::proto::DeleteRequest {
                        sandbox_id: sandbox_id.to_string(),
                        template_filter: None,
                        blocking: false,
                        discard_retained_filesystem_reason: None,
                    })
                    .await
                {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        error = %delete_err,
                        "best-effort sandbox delete RPC failed after start failure"
                    );
                }
                return Err(direct_create_start_status_error(err));
            }
        };
        let route_identity = self
            .persist_created_route_identity_or_cleanup(
                &mut client,
                sandbox_id,
                node_id,
                &start_response.sandbox_id,
                start_response.route_identity,
                DirectRouteIdentityOperation::Start,
            )
            .await?;
        let execution_generation = receipt_execution_generation(route_identity.as_ref());

        Ok(CreateExecutionOutcome {
            lease_completion: direct_lease_completion(
                route_identity.as_ref(),
                Some(&start_route_identity),
            ),
            rollback_attempt: None,
            sandbox_id,
            binding: Some(ExecutionBinding {
                execution_object_id: sandbox_id.to_string(),
                runtime_endpoint: endpoint,
                execution_generation,
            }),
            initial_lifecycle: "started",
            initial_placement: "on_node",
            active_node_id: Some(node.id),
            effective_shape: pplx_space_substrate::AppliedSandboxResources::from_proto(
                start_response.effective_shape,
            ),
            command_ready: true,
        })
    }

    async fn delete_execution(&self, sandbox_id: SandboxId) -> Result<(), SubstrateError> {
        let node = self.sandbox_local_state_node(sandbox_id).await?;
        self.delete_execution_on_node(sandbox_id, &node, None, None)
            .await
            .map(|_| ())
    }

    /// The direct substrate has no pod object, so a
    /// [`PodIdentityFence`](pplx_space_substrate::PodIdentityFence) has nothing to fence:
    /// this path addresses the node's sbx-mgr directly and never deletes a
    /// Kubernetes pod, which is the destructive step the fence exists to
    /// withhold. A fenced request is therefore accepted and retired, not
    /// rejected — a substrate-agnostic caller (the transient-lifecycle
    /// sweeper) must not have to know which substrate it is talking to. The
    /// argument is destructured to `_fence` deliberately: it is ignored
    /// because it cannot apply here, not because it was overlooked.
    async fn retire_execution(
        &self,
        request: RetireExecutionRequest,
    ) -> Result<RetireExecutionOutcome, SubstrateError> {
        // The stop below already goes to the node's node-api, so both stop
        // routes are this one.
        let RetireExecutionRequest {
            sandbox_id,
            fence: _fence,
            stop_route: _,
        } = request;
        let (_, _, mut client) = self.worker_client_for_sandbox(sandbox_id).await?;

        // Unlike `delete_execution`, the stop is the whole operation here, so
        // its outcome must propagate to the caller. Nothing retries a failed
        // Direct retire: the failed-cleanup pass skips every substrate but Kubernetes.
        // No stopped-disk backup follows the stop, unlike the Kubernetes
        // teardown, whose enqueue failure relies on that retry.
        client
            .stop_sandbox(pplx_space_sbx_mgr_client::proto::StopRequest {
                sandbox_id: sandbox_id.to_string(),
                template_filter: None,
                blocking: true,
                immediate_kill: false,
            })
            .await
            .map_err(|err| SubstrateError::Failed {
                message: format!("node-api stop error: {err}"),
            })?;
        self.clear_direct_route_identity(sandbox_id).await?;

        Ok(RetireExecutionOutcome::Retired)
    }

    async fn upgrade_stopped_runtime(
        &self,
        _sandbox_id: SandboxId,
        _timeout: std::time::Duration,
    ) -> Result<pplx_space_substrate::runtime_upgrade::StoppedRuntimeUpgrade, SubstrateError> {
        Err(SubstrateError::Unsupported {
            message: "upgrading a stopped sandbox's runtime without starting it isn't supported \
                      on the Direct substrate"
                .to_string(),
        })
    }

    async fn start_execution(
        &self,
        _metric_identity: pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        options: ActivationOptions,
        charge: pplx_space_substrate::RecoveryCharge,
    ) -> Result<ExecutionActivation, SubstrateError> {
        // This resident start path does not claim the portable-restore lease,
        // so its deferred restore charge is spent at entry.
        charge.charge_restore_claim().await?;
        let (node, endpoint, mut client) = self.worker_client_for_sandbox(sandbox_id).await?;
        let route_identity = self
            .reserve_direct_activation_route_identity(sandbox_id, node.id)
            .await?;
        client
            .require_activation_policy_support(options.ready_timeout)
            .await
            .map_err(|error| SubstrateError::Unavailable {
                message: error.to_string(),
            })?;
        let activation_auto_lifecycle = Some(
            pplx_space_substrate::activation_policy(&self.pool, sandbox_id, &client, None)
                .await?
                .into(),
        );
        let vcpu = self.activation_vcpu(sandbox_id).await?;
        let response = client
            .start_sandbox(pplx_space_sbx_mgr_client::proto::StartRequest {
                activation_auto_lifecycle,
                operation_activation_attempt_id: None,
                restore_artifact_as_new: None,
                expected_local_artifact_id: None,
                cold_boot_target_environment: None,
                sandbox_id: sandbox_id.to_string(),
                vcpu,
                memory_mib: None,
                checkpoint: None,
                from_warm: false,
                blocking: options.blocking,
                netns_path: None,
                ready_timeout_secs: Some(options.ready_timeout.as_secs() as u32),
                target_state: 0,
                suspend_restore_storage_uri: None,
                suspend_restore_source_node: None,
                route_identity: Some(route_identity),
                memory_declared: false,
            })
            .await
            .map_err(|err| SubstrateError::Failed {
                message: format!("node-api start error: {err}"),
            })?;
        let route_identity = self
            .persist_start_route_identity(
                sandbox_id,
                node.id,
                response.get_ref(),
                ReceiptRecord::for_start(&charge),
            )
            .await?;
        let execution_generation = receipt_execution_generation(route_identity.as_ref());

        Ok(ExecutionActivation::owned(ExecutionBinding {
            execution_object_id: sandbox_id.to_string(),
            runtime_endpoint: endpoint,
            execution_generation,
        })
        .with_effective_shape(pplx_space_substrate::AppliedSandboxResources::from_proto(
            response.get_ref().effective_shape,
        )))
    }

    async fn restore_execution(
        &self,
        _metric_identity: pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        options: ActivationOptions,
        charge: pplx_space_substrate::RecoveryCharge,
    ) -> Result<pplx_space_substrate::RestoreExecutionOutcome, SubstrateError> {
        // Admission is charged once the restore lease is claimed.
        let restored = self
            .restore_execution_with_candidates(sandbox_id, options, &charge)
            .await?;
        Ok(pplx_space_substrate::RestoreExecutionOutcome::owned(
            restored.effective_shape,
        ))
    }
    async fn suspend_execution(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<pplx_space_substrate::PublishedLocalArtifact>, SubstrateError> {
        let (_, _, mut client) = self.worker_client_for_sandbox(sandbox_id).await?;
        let response = client
            .suspend_sandbox(SuspendRequest {
                sandbox_id: sandbox_id.to_string(),
                blocking: true,
                // Unspecified → Full at the handler. The substrate
                // never opts into btrfs-send; per-request codec choice
                // is exposed only via the on-node sbx-mgr CLI today.
                format: 0,
            })
            .await
            .map_err(pplx_space_substrate::suspend_rpc_error)?
            .into_inner();
        self.clear_direct_route_identity(sandbox_id).await?;
        let published_artifact =
            pplx_space_substrate::PublishedLocalArtifact::from_committed_suspend_response(
                response, sandbox_id, "direct",
            );
        pplx_space_substrate::persist_optional_current_local_artifact(
            &self.pool,
            sandbox_id,
            published_artifact,
            ArtifactOrigin::Suspend,
        )
        .await?;
        Ok(published_artifact)
    }

    async fn wake_execution(
        &self,
        _metric_identity: pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity,
        sandbox: &Sandbox,
        timeout: Duration,
        wake_activity: Option<ExecutionActivityKind>,
        mut charge: pplx_space_substrate::RecoveryCharge,
    ) -> Result<ExecutionActivation, SubstrateError> {
        let sandbox_id = sandbox.id;
        // A node's idle suspend leaves no active node to answer Wake, only
        // `target_node_id` on the node holding the artifact. The record that
        // node reports decides the path: a live one is adopted and woken
        // there; otherwise the wake restores as an explicit restore does,
        // and the candidates try that node first.
        let (node, timeout) = match self.active_sandbox_node(sandbox_id).await? {
            Some(node) => (node, timeout),
            None => {
                let lifecycle = match sandbox.lifecycle.parse::<SandboxLifecycle>() {
                    Ok(lifecycle @ (SandboxLifecycle::Suspended | SandboxLifecycle::Restoring)) => {
                        lifecycle
                    }
                    _ => return Err(unassigned_worker_error(sandbox_id)),
                };
                let mut deadline = tokio::time::Instant::now() + timeout;
                let adopted = match self
                    .unplaced_source_record(
                        sandbox_id,
                        timeout.min(DIRECT_SOURCE_RECORD_READ_TIMEOUT),
                    )
                    .await?
                {
                    Some((node, record)) => {
                        if let Some(activity) = wake_activity {
                            refuse_wake_denied_by_local_override(
                                sandbox_id, node.id, &record, activity,
                            )?;
                        }
                        // A record the wake adopts is woken on its node
                        // without a restore claim, so the wake pays before
                        // it places the row there: a wake admission refuses
                        // leaves the row unplaced. Any other record is
                        // restored, and that restore pays at its claim.
                        // Admission time doesn't come out of the wake's
                        // readiness budget: the deadline moves by it.
                        if adoptable_execution_generation(&record).is_some() {
                            let admission_started = tokio::time::Instant::now();
                            charge.charge_restore_claim().await?;
                            charge = charge.after_charge();
                            deadline += admission_started.elapsed();
                        }
                        let budget =
                            deadline.saturating_duration_since(tokio::time::Instant::now());
                        match self
                            .catch_up_route_identity(
                                sandbox,
                                lifecycle,
                                &node,
                                &record,
                                budget,
                                wake_activity,
                            )
                            .await?
                        {
                            RouteCatchUp::NotNeeded => {
                                self.adopt_live_source_record(sandbox_id, lifecycle, &node, &record)
                                    .await?
                            }
                            RouteCatchUp::CaughtUp {
                                execution_generation,
                            } => {
                                self.adopt_live_execution(
                                    sandbox_id,
                                    lifecycle,
                                    &node,
                                    execution_generation,
                                    true,
                                )
                                .await?
                            }
                            RouteCatchUp::NotRunning => None,
                        }
                    }
                    None => None,
                };
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                match adopted {
                    Some(node) => (node, remaining),
                    // The restore charges once it has claimed its lease.
                    None => return self.restore_for_wake(sandbox, remaining, &charge).await,
                }
            }
        };
        // A wake on the node the sandbox is on claims no restore lease, so
        // its admission is spent here, before the node is asked to wake it,
        // unless it was spent before the row was placed on that node.
        charge.charge_restore_claim().await?;
        let charge = charge.after_charge();
        let endpoint = Self::endpoint(&node.node_api_endpoint)?;
        let mut observer = connect_worker(endpoint.clone()).await.map_err(|error| {
            SubstrateError::Unavailable {
                message: format!(
                    "worker node {} API is unavailable at {endpoint:?}: {error}",
                    node.id
                ),
            }
        })?;
        observer
            .require_activation_policy_support(timeout)
            .await
            .map_err(|error| SubstrateError::Unavailable {
                message: error.to_string(),
            })?;
        let mut client = observer.internal_client();
        // Missing published identity does not prove the resident is absent.
        // Keep the generation through transitional states: a Pausing or
        // Checkpointing resident may settle to Paused before Wake admits it.
        // This fences only resident resume.
        let resident = pplx_space_substrate::activation_resident(sandbox_id, &observer).await?;
        // Only a required projection makes a missing row ineligible for Wake.
        // Otherwise let the worker hydrate local state before trying restore.
        if resident.is_none()
            && wake_lifecycle_allows_restore_fallback(&sandbox.lifecycle)
            && pplx_space_substrate::activation_snapshot(&self.pool, sandbox_id)
                .await?
                .1
                .is_some()
        {
            return self.restore_for_wake(sandbox, timeout, &charge).await;
        }
        let expected_execution_generation =
            resident.as_ref().and_then(|row| row.execution_generation);
        let observed_policy = resident.as_ref().map(|row| row.network_policy_generation);
        // A dormant resident wakes by restore or start, which needs a reserved
        // identity, so reserve it before the first attempt rather than after a
        // refusal. The answers below still cover a resident that changed state
        // in between.
        let initial_identity = if resident.as_ref().is_some_and(resident_is_dormant) {
            Some(
                self.reserve_direct_activation_route_identity(sandbox_id, node.id)
                    .await?,
            )
        } else {
            None
        };
        let initial_wake = client
            .wake_sandbox(
                self.wake_request_with_policy(
                    sandbox,
                    &observer,
                    observed_policy,
                    initial_identity,
                    expected_execution_generation,
                    wake_activity,
                )
                .await?,
            )
            .await;
        // Set when the first answer started or restored the VM without a
        // receipt, so the hydrating retry's receipt writes the record even
        // when that answer is `Noop`.
        let mut activated_earlier = false;
        let wake = match initial_wake {
            Err(status)
                if pplx_space_sbx_mgr_client::is_authoritative_route_identity_required(&status) =>
            {
                let route_identity = self
                    .reserve_direct_activation_route_identity(sandbox_id, node.id)
                    .await?;
                client
                    .wake_sandbox(
                        self.wake_request_with_policy(
                            sandbox,
                            &observer,
                            observed_policy,
                            Some(route_identity),
                            expected_execution_generation,
                            wake_activity,
                        )
                        .await?,
                    )
                    .await
            }
            Ok(response) if wake_response_requires_activation_identity(response.get_ref()) => {
                // Compatibility mode can allow an identity-free activation. Hydrate
                // that now-active execution with the control-plane identity before
                // returning it to callers or persisting its receipt.
                activated_earlier = true;
                let route_identity = self
                    .reserve_direct_activation_route_identity(sandbox_id, node.id)
                    .await?;
                client
                    .wake_sandbox(
                        self.wake_request_with_policy(
                            sandbox,
                            &observer,
                            observed_policy,
                            Some(route_identity),
                            expected_execution_generation,
                            wake_activity,
                        )
                        .await?,
                    )
                    .await
            }
            result => result,
        };
        let response = match wake {
            Ok(response) => response,
            Err(status)
                if wake_requires_restore(&status)
                    && wake_lifecycle_allows_restore_fallback(&sandbox.lifecycle) =>
            {
                return self.restore_for_wake(sandbox, timeout, &charge).await;
            }
            Err(status) => return Err(wake_rpc_error(&status, wake_activity)),
        };
        let response = response.into_inner();
        let route_identity = self
            .persist_wake_route_identity(
                sandbox_id,
                node.id,
                &response,
                ReceiptRecord::for_runtime(&charge),
                activated_earlier,
            )
            .await?;
        let execution_generation = receipt_execution_generation(route_identity.as_ref());

        Ok(ExecutionActivation::owned(ExecutionBinding {
            execution_object_id: sandbox.id.to_string(),
            runtime_endpoint: endpoint,
            execution_generation,
        })
        .with_effective_shape(pplx_space_substrate::AppliedSandboxResources::from_proto(
            response.effective_shape,
        )))
    }

    async fn runtime_client(
        &self,
        sandbox_id: SandboxId,
        // Direct mode does not recreate Kubernetes pods, so there is no
        // recovery-path activation to charge here.
        _charge: pplx_space_substrate::RecoveryCharge,
    ) -> Result<RuntimeClient, ControllerError> {
        self.node_client(sandbox_id).await
    }

    async fn reachable_runtime_client(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<RuntimeClient>, ControllerError> {
        self.node_client(sandbox_id).await.map(Some)
    }

    async fn probe_runtime_client(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<RuntimeClient>, ControllerError> {
        self.node_client(sandbox_id).await.map(Some)
    }

    async fn access_runtime_client(
        &self,
        metric_identity: pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity,
        sandbox: &Sandbox,
        activity: ExecutionActivityKind,
        timeout: Duration,
        charge: pplx_space_substrate::RecoveryCharge,
    ) -> Result<RuntimeClient, ControllerError> {
        if let Ok(lifecycle @ (SandboxLifecycle::Suspended | SandboxLifecycle::Restoring)) =
            sandbox.lifecycle.parse::<SandboxLifecycle>()
        {
            if !activity.allows_implicit_wake(&sandbox.auto_lifecycle) {
                return Err(ControllerError::sandbox_not_running(
                    pplx_space_substrate::controller_error::SandboxNotRunning {
                        sandbox_id: sandbox.id,
                        lifecycle,
                    },
                    "automatic access wake is disabled",
                ));
            }
            // The access entrypoint already charged admission. Every
            // suspended or restoring row wakes through `wake_execution`, which
            // applies the worker's effective policy, including a local
            // override. A placed row's worker enforces it under the wake lock.
            // For an unplaced row it reads the record on the node holding its
            // local state (`target_node_id`, with or without a route receipt)
            // before the restore. A row with no such node has no worker to
            // consult and restores on the cluster policy alone.
            self.wake_execution(
                metric_identity,
                sandbox,
                timeout,
                Some(activity),
                charge.after_charge(),
            )
            .await
            .map_err(ControllerError::from)?;
        }
        self.node_client(sandbox.id).await
    }

    async fn builder_client(&self) -> Result<BuilderClient, ControllerError> {
        self.builder_node_client().await
    }

    async fn builder_client_for_node(
        &self,
        node_id: NodeId,
    ) -> Result<BuilderClient, ControllerError> {
        let node = direct_endpoints::live_builder(&self.pool, node_id, SubstrateKind::Space)
            .await
            .map_err(|error| {
                db_contention_error(&format!("failed to load builder node {node_id}"), &error)
            })?
            .ok_or_else(|| {
                ControllerError::service_unavailable(format!(
                    "builder node {node_id} is not registered"
                ))
            })?;
        let endpoint = Self::endpoint(&node.node_api_endpoint).map_err(ControllerError::from)?;
        connect_builder(endpoint, self.builder_connect_retry_policy)
            .await
            .map_err(|error| {
                ControllerError::service_unavailable(format!(
                    "builder node {node_id} is not reachable: {error}"
                ))
            })
    }

    async fn resolve_node_api_endpoint(
        &self,
        target: &NodeApiTarget<'_>,
    ) -> Result<String, SubstrateError> {
        target
            .direct_endpoint
            .map(str::to_string)
            .ok_or_else(|| SubstrateError::NotFound {
                message: "direct node has no node_api_endpoint".to_string(),
            })
    }

    async fn select_ready_worker_node_api_target(
        &self,
    ) -> Result<OwnedNodeApiTarget, SubstrateError> {
        let node = self
            .random_ready_nodes(SpaceNodeRole::Worker)
            .await?
            .into_iter()
            .next()
            .expect("random_ready_nodes rejects an empty result");
        Ok(OwnedNodeApiTarget {
            managed_by: NodeManagedBy::Space,
            role: SpaceNodeRole::Worker,
            direct_endpoint: Some(node.node_api_endpoint),
            substrate_node_id: None,
        })
    }

    async fn list_inventory_nodes(
        &self,
        _role_filter: Option<&str>,
    ) -> Result<Option<Vec<NodeInventoryEntry>>, SubstrateError> {
        // Direct mode persists every node row in `nodes` + `node_direct`; the
        // database is the source of truth, so the route should fall back to
        // its SQL query.
        Ok(None)
    }

    async fn observe_or_fence_runtime_upgrade(
        &self,
        _req: pplx_space_substrate::ObserveRuntimeUpgradeRequest,
    ) -> Result<pplx_space_substrate::WorkerRuntimeUpgradeObservation, SubstrateError> {
        let msg = "runtime-upgrade worker observation/fencing unsupported on direct substrate";
        Err(SubstrateError::Unsupported {
            message: msg.into(),
        })
    }
}

/// Direct's answer to any node-pool pin; see the module doc's gap table.
fn refuse_node_pool_placement(node_pool: &NodePoolName) -> Result<(), SubstrateError> {
    Err(SubstrateError::Unsupported {
        message: format!("node-pool placement {node_pool} requires the Kubernetes substrate"),
    })
}

/// Direct's answer to `PUT /runtime-environments/{environment_ref}/memory`
/// (`action: "retire"`); see the module doc's gap table.
fn refuse_environment_memory_retirement() -> Result<(), SubstrateError> {
    Err(SubstrateError::Unsupported {
        message:
            "runtime-environment memory retirement is only available on the Kubernetes substrate"
                .to_string(),
    })
}

fn ensure_direct_create_supported(fork_disk_restore: bool) -> Result<(), SubstrateError> {
    if fork_disk_restore {
        return Err(SubstrateError::Unsupported {
            message: "restoring a durable fork disk as a new sandbox is unsupported on the direct substrate"
                .to_string(),
        });
    }
    Ok(())
}

mod undispatched_restore_lease;

use undispatched_restore_lease::UndispatchedRestoreLease;

#[cfg(test)]
mod tests;
