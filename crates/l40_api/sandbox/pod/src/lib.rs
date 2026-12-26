//! The Kubernetes sandbox pod: [`build_sandbox_pod`] and its node-group
//! [`placement`], plus the node and pod label, annotation and resource
//! vocabulary that the api, the cluster controller and node-ctl share.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::str::FromStr;

use k8s_openapi::api::core::v1::{
    Affinity, Container, EmptyDirVolumeSource, EnvVar, NodeAffinity, NodeSelector,
    NodeSelectorRequirement, NodeSelectorTerm, Pod, PodSpec, PreferredSchedulingTerm,
    ResourceRequirements, Toleration, Volume, VolumeMount,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use pplx_space_accounts::{ROOT_SANDBOX_OWNER, SandboxOwner};
use pplx_space_byte_size::MemorySize;
use pplx_space_execution_spec::{RuntimeKind, VcpuCount};
use pplx_space_node_model::NodePoolName;
use pplx_space_policy_authority::PolicyAuthority;
use pplx_space_template_model::TemplateReference;

pub mod placement;
pub use placement::{
    DEDICATED_NODE_GROUP_PREFERENCE_WEIGHT, DEDICATED_NODE_TAINT_KEY,
    DEFAULT_SANDBOX_NODE_GROUP_PLACEMENT, NodeGroupPlacement, NodeGroupPlacementError,
    SANDBOX_NODE_GROUP_LABEL, SANDBOX_NODE_GROUP_PLACEMENT_ENV, node_group_label,
};

pub mod node_selector;
pub use node_selector::SandboxNodeSelector;

mod runtime_upgrade;
pub use runtime_upgrade::*;

pub mod environment_labels;
pub use environment_labels::{
    ENVIRONMENT_LABEL_KEY_PREFIX, ENVIRONMENT_REQUIRED_ANNOTATION_VALUE,
    ENVIRONMENT_USABLE_LABEL_VALUE, PodEnvironment, SANDBOX_ENVIRONMENT_ANNOTATION,
    SANDBOX_ENVIRONMENT_REQUIRED_ANNOTATION, environment_label_key, is_environment_label_key,
    node_publishes_any_environment, node_publishes_environment,
};

/// The name of a sandbox pod's own container, the one whose create the shim
/// serves.
pub const SANDBOX_CONTAINER_NAME: &str = "sandbox";

pub const TEMPLATE_LABEL_DOMAIN: &str = "space.pplx.net";
pub const TEMPLATE_PRESENT_LABEL_VALUE: &str = "true";
pub const SANDBOX_MANAGED_BY_LABEL: &str = "space.pplx.net/managed-by";
/// Cold-create env forwarded by CRI to the infra OCI spec before manager Create.
/// Standard base64 of sorted UTF-8 `KEY=value\0` entries: EnvMap forbids NUL,
/// and this avoids JSON's sixfold expansion of allowed control characters.
/// A present empty value is authoritative; absence retains legacy shim behavior.
pub const SANDBOX_PROCESS_ENV_ANNOTATION: &str = "space.pplx.net/process-env-v1";

pub const SANDBOX_ID_ANNOTATION: &str = "space.pplx.net/sandbox-id";
pub const SANDBOX_EXECUTION_GENERATION_ANNOTATION: &str = "space.pplx.net/execution-generation";
pub const SANDBOX_ACTIVATION_ATTEMPT_ID_ANNOTATION: &str = "space.pplx.net/activation-attempt-id";
pub const SANDBOX_ROUTE_GENERATION_ANNOTATION: &str = "space.pplx.net/route-generation";
pub const SANDBOX_TEMPLATE_ANNOTATION: &str = "space.pplx.net/template";
pub const SANDBOX_CONTENT_HASH_ANNOTATION: &str = "space.pplx.net/content-hash";
pub const SANDBOX_CHECKPOINT_ANNOTATION: &str = "space.pplx.net/checkpoint";
pub const SANDBOX_VCPU_ANNOTATION: &str = "space.pplx.net/vcpu";
pub const SANDBOX_MEMORY_MIB_ANNOTATION: &str = "space.pplx.net/memory-mib";
/// `"true"` when [`SANDBOX_MEMORY_MIB_ANNOTATION`] is the caller's own request
/// rather than a template, pool or default shape. Absent means not declared.
pub const SANDBOX_MEMORY_DECLARED_ANNOTATION: &str = "space.pplx.net/memory-declared";
pub const SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION: &str =
    "space.pplx.net/suspend-restore-storage-uri";
pub const SANDBOX_SUSPEND_RESTORE_SOURCE_NODE_ANNOTATION: &str =
    "space.pplx.net/suspend-restore-source-node";
pub const SANDBOX_FORK_DISK_RESTORE_ANNOTATION: &str = "space.pplx.net/fork-disk-restore";
/// The local artifact id a stopped re-placement pod's shim asks
/// sandbox-manager to materialize; see [`STOPPED_MATERIALIZATION_CHECKPOINT`].
pub const SANDBOX_STOPPED_MATERIALIZATION_ARTIFACT_ID_ANNOTATION: &str =
    "space.pplx.net/stopped-materialization-artifact-id";
/// The [`SANDBOX_CHECKPOINT_ANNOTATION`] value of a pod that re-places an
/// evacuated `stopped` sandbox. Its shim stages the disk artifact named by
/// [`SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION`] and
/// [`SANDBOX_STOPPED_MATERIALIZATION_ARTIFACT_ID_ANNOTATION`] with a
/// `WAKE_TARGET_STATE_STOPPED` `Start`, and launches no microVM.
///
/// A distinct value rather than `stopped` so a shim that predates it fails
/// closed: it forwards the value to sandbox-manager as the `Start` checkpoint,
/// which neither restores from nor boots on a checkpoint it doesn't know. A
/// `stopped` pod would instead have that shim cold-start whatever stopped row
/// the node holds for the sandbox.
pub const STOPPED_MATERIALIZATION_CHECKPOINT: &str = "stopped-materialization";
/// The [`SANDBOX_CHECKPOINT_ANNOTATION`] value of an ordinary suspended restore
/// that cold-boots the checkpoint's disk under
/// [`SANDBOX_RESTORE_TARGET_ENVIRONMENT_ANNOTATION`] without restoring VM
/// memory. A distinct checkpoint value guarantees an older shim or
/// sandbox-manager fails closed instead of silently resuming memory under the
/// checkpoint's original environment.
pub const SUSPEND_COLD_BOOT_CHECKPOINT: &str = "suspend-cold-boot";
/// Target execution environment reference (`sha256:...`) for a
/// [`SUSPEND_COLD_BOOT_CHECKPOINT`] pod.
pub const SANDBOX_RESTORE_TARGET_ENVIRONMENT_ANNOTATION: &str =
    "space.pplx.net/restore-target-environment";
pub const SANDBOX_DISK_MIB_ANNOTATION: &str = "space.pplx.net/disk-mib";
pub const SANDBOX_DISK_IO_MAX_OPERATIONS_PER_SEC_ANNOTATION: &str =
    "space.pplx.net/disk-io-max-operations-per-sec";
pub const SANDBOX_DISK_IO_MAX_BANDWIDTH_MIB_PER_SEC_ANNOTATION: &str =
    "space.pplx.net/disk-io-max-bandwidth-mib-per-sec";
pub const SANDBOX_AUTO_LIFECYCLE_ANNOTATION: &str = "space.pplx.net/auto-lifecycle";
pub const SANDBOX_AUTO_LIFECYCLE_AUTHORITY_ANNOTATION: &str =
    "space.pplx.net/auto-lifecycle-authority";
pub const SANDBOX_NETWORK_POLICY_ANNOTATION: &str = "space.pplx.net/network-policy";
pub const SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION: &str =
    "space.pplx.net/network-policy-generation";
pub const SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION: &str =
    "space.pplx.net/network-policy-authority";
pub const SANDBOX_TRACEPARENT_ANNOTATION: &str = "space.pplx.net/traceparent";
pub const SANDBOX_OWNER_ANNOTATION: &str = "space.pplx.net/sandbox-owner";
pub const SANDBOX_USER_ANNOTATION: &str = "space.pplx.net/sandbox-user";
/// BYOK: the sandbox's immutable encrypted-volumes flag. Rendered only when
/// `true` ("true"); absent means plaintext, so pooled pods and every pod
/// created before this annotation existed read as plaintext. The shim
/// forwards it into `CreateRequest.volume_encryption`, and it must always be
/// rendered from the control-plane row (its SSOT) — a restore/recreate pod
/// that dropped it would trip the node's immutable-identity check on the
/// existing sandbox row.
pub const SANDBOX_VOLUME_ENCRYPTION_ANNOTATION: &str = "space.pplx.net/volume-encryption";
/// Set on a pod whose teardown should suspend its VM and register the capture
/// instead of releasing the VM. The shim reads it when it creates the task, and
/// tears a pod above generation 1 down that way with or without it.
pub const SANDBOX_TEARDOWN_PROTOCOL_ANNOTATION: &str = "space.pplx.net/teardown-protocol";
pub const SANDBOX_OWNER_ID_LABEL: &str = "space.pplx.net/user-id";
pub const SANDBOX_ORG_ID_LABEL: &str = "space.pplx.net/org-id";
/// The [`ClientId`](pplx_space_accounts::ClientId) whose activation created the pod. Set when
/// the pod is created and never changed, except that a warm-pool pod, built
/// before it has an adopter, is labeled when it's adopted. An activation
/// with no client id to attribute (one inheriting an empty record) leaves the
/// pod unlabeled.
pub const SANDBOX_CLIENT_ID_LABEL: &str = "space.pplx.net/client-id";
pub const SANDBOX_POOL_SLOT_ID_KEY: &str = "space.pplx.net/pool-slot-id";
pub const SANDBOX_POOL_CONFIG_ID_KEY: &str = "space.pplx.net/pool-config-id";
pub const SANDBOX_POOL_ROLE_KEY: &str = "space.pplx.net/pool-role";
pub const SANDBOX_POOL_ROLE_WARM: &str = "warm";
/// Label and taint key identifying an isolation node pool a create request can
/// pin a sandbox to. The pool's nodes carry a `NoSchedule` taint on this key
/// and a label mapping it to the pool name; a placed pod gets a matching
/// `nodeSelector` entry plus a toleration. The value `space.pplx.net/smoke-pool`
/// is the discriminator the experiment ("smoke") pools already carry, so it is
/// kept verbatim; only the Rust name is a neutral placement term.
pub const SANDBOX_PLACEMENT_POOL_LABEL_KEY: &str = "space.pplx.net/smoke-pool";
pub const MAX_SANDBOX_NETWORK_POLICY_ANNOTATION_BYTES: usize = 128 * 1024;

/// Extended resource advertised on a worker Node's `status.capacity` and
/// requested by every sandbox pod. The node-local controller sources the
/// capacity from node-manager's `network_pool_max_slots`, so the scheduler
/// will not place more sandbox pods on a node than that node has network
/// slots. One sandbox pod consumes exactly one real node-manager slot, so the
/// request and limit are both `1` and the resource is never overcommitted.
pub const SANDBOX_NETWORK_SLOTS_RESOURCE: &str = "space.pplx.net/network-slots";

/// Default `spec.runtimeClassName` for sandbox pods executing under
/// [`RuntimeKind::Gvisor`].
pub const DEFAULT_GVISOR_SANDBOX_RUNTIME_CLASS: &str = "gvisor";

/// Volume name for the shared `emptyDir` carrying `spaced-svc` from the
/// bootstrap initContainer into the gVisor sandbox container.
pub const GVISOR_SPACED_BIN_VOLUME_NAME: &str = "space-bin";

/// Mount path for [`GVISOR_SPACED_BIN_VOLUME_NAME`] inside gVisor pods.
pub const GVISOR_SPACED_BIN_MOUNT_PATH: &str = "/opt/space/bin";

/// Init container name copying `spaced-svc` into [`GVISOR_SPACED_BIN_MOUNT_PATH`].
pub const GVISOR_SPACED_INIT_CONTAINER_NAME: &str = "install-spaced";

/// Extended resource name for NVIDIA GPUs requested/limited on GPU sandbox pods.
pub const NVIDIA_GPU_RESOURCE: &str = "nvidia.com/gpu";

/// Node selector key requiring a gVisor-ready worker node for
/// [`RuntimeKind::Gvisor`] pods.
pub const GVISOR_READY_NODE_SELECTOR_KEY: &str = "space.pplx.net/gvisor-ready";

/// Node selector value paired with [`GVISOR_READY_NODE_SELECTOR_KEY`].
pub const GVISOR_READY_NODE_SELECTOR_VALUE: &str = "true";

/// Kueue local queue pod label (`kueue.x-k8s.io/queue-name`).
pub const KUEUE_QUEUE_NAME_LABEL: &str = "kueue.x-k8s.io/queue-name";

/// Kueue workload priority class pod label (`kueue.x-k8s.io/priority-class`).
pub const KUEUE_PRIORITY_CLASS_LABEL: &str = "kueue.x-k8s.io/priority-class";

/// Extended resource for the configured vCPUs of a node's sandboxes. With
/// [`SANDBOX_POD_RESOURCE_REQUESTS_ENV`] on, a sandbox pod requests its vCPUs
/// of it; with `SPACE_NODECTL_ADVERTISE_SANDBOX_RESOURCE_CAPACITY` on, the
/// node-local controller advertises the node's total, vCPU admission's bound.
pub const SANDBOX_VCPU_RESOURCE: &str = "space.pplx.net/sandbox-vcpu";

/// Extended resource for the cgroup memory of a node's sandboxes, in MiB:
/// guest RAM plus the per-VM headroom (see
/// [`pplx_space_sandbox_model::sandbox_cgroup_memory_mib_for_guest`]), the unit
/// node-manager reserves and memory admission's bound counts. Requested and
/// advertised under the same switches as [`SANDBOX_VCPU_RESOURCE`].
pub const SANDBOX_MEMORY_MIB_RESOURCE: &str = "space.pplx.net/sandbox-memory-mib";

/// Node label carrying the node's [`HostCpu`](pplx_space_execution_spec::HostCpu) identity,
/// published by the node-local controller from `/proc/cpuinfo`.
///
/// A suspend snapshot records the same identity at capture, and a restore pod
/// for it pairs each required term into `HOST_CPU_LABEL In allowed_host_cpus`
/// OR `HOST_CPU_LABEL DoesNotExist`, admitting compatible and unlabeled nodes
/// while rejecting incompatible CPUs (including newly joining unseen models).
/// The API only renders the constraint while
/// [`SANDBOX_RESTORE_HOST_CPU_PLACEMENT_ENABLED_ENV`] is on, and once some node
/// the pod could land on publishes a CPU that can load the snapshot. A node
/// whose CPU can't be identified carries no label.
pub const HOST_CPU_LABEL: &str = "space.pplx.net/host-cpu";

/// Node label carrying the bucketed SSD-headroom signal for sandbox placement.
///
/// Coarse `/space/cache` headroom tier `0..=3`, keyed off disk *usage* (see
/// [`SsdHeadroomTier`]). The sandbox pod builder turns the tiers into weighted
/// preferred node-affinity terms so kube-scheduler avoids near-full nodes while
/// treating the whole low-utilization fleet as interchangeable. Nodes without
/// the label simply score 0 — a missing or stale tier degrades to unbiased
/// placement, never to unschedulable.
pub const SSD_HEADROOM_TIER_LABEL: &str = "space.pplx.net/ssd-headroom-tier";

/// Node label carrying the hard placement-block signal for sandbox scheduling.
///
/// Orthogonal to the soft [`SSD_HEADROOM_TIER_LABEL`] bias: `"true"` blocks new
/// sandbox placement on this node, `"false"` leaves it schedulable. The sandbox
/// pod builder turns it into a **required** node anti-affinity (`NotIn` the
/// blocked value). `NotIn` is satisfied by nodes that lack the label, so
/// unlabeled / older-node-ctl workers stay schedulable across a rollout.
pub const SSD_PLACEMENT_BLOCKED_LABEL: &str = "space.pplx.net/ssd-placement-blocked";

/// Value of [`SSD_PLACEMENT_BLOCKED_LABEL`] on a node that must receive no new
/// sandbox placements. Any other value (including `"false"` or the label's
/// absence) leaves the node schedulable.
pub const SSD_PLACEMENT_BLOCKED_VALUE: &str = "true";

/// Node label carrying whether the node-local SPACE service pods (node-ctl,
/// volume-manager, …) are currently `Ready` on this node.
///
/// A sandbox pod that lands on a node whose node-local daemons are mid-restart
/// does not fail — it *waits* for them, which is how a worker DaemonSet rolling
/// update (`maxUnavailable: 10%`) turns into a multi-second create-latency
/// spike across the fleet. The node cannot advertise this itself: node-ctl is
/// one of the daemons that goes away, so the writer is a cluster-singleton that
/// watches the DaemonSet pods and publishes the per-node verdict here.
///
/// The sandbox pod builder turns it into a **soft** weighted preferred
/// node-affinity term (`NotIn` the not-ready value), so new sandboxes drain off
/// a rolling node while it is being serviced but still land there when nothing
/// else has capacity — the current "slow but successful" worst case is
/// preserved. `NotIn` is satisfied by nodes that lack the label, so an
/// unlabeled node (writer disabled, node just joined, or a cluster that never
/// runs the writer) keeps the full weight and placement is unchanged.
pub const NODE_SERVICES_READY_LABEL: &str = "space.pplx.net/node-services-ready";

/// Value of [`NODE_SERVICES_READY_LABEL`] on a node whose node-local service
/// pods are all `Ready`.
pub const NODE_SERVICES_READY_VALUE: &str = "true";

/// Value of [`NODE_SERVICES_READY_LABEL`] on a node with at least one
/// not-`Ready` (or missing, or terminating) node-local service pod. Any other
/// value — including the label's absence — reads as ready, matching the
/// `NotIn` affinity term.
pub const NODE_SERVICES_NOT_READY_VALUE: &str = "false";

const TEMPLATE_BUILD_LABEL_NAME_PREFIX: &str = "template-build";
const TEMPLATE_BUILD_LABEL_KEY_PREFIX: &str = "space.pplx.net/template-build-";
pub const TEMPLATE_WRITE_ANNOTATION_KEY: &str = "space.pplx.net/template-write";
/// Node annotation key prefix requesting one exact template build in one
/// environment's cache partition; see [`TemplateEnvironmentWrite`]. Outside the
/// `template-write-*` prefix on purpose: a node-ctl that predates it ignores
/// it rather than report every such request as a malformed template write.
pub const TEMPLATE_ENVIRONMENT_WRITE_ANNOTATION_KEY: &str =
    "space.pplx.net/template-environment-write";

/// Environment variable used by Kubernetes DaemonSets to expose the node name
/// via `spec.nodeName`.
pub const SPACE_K8S_NODE_NAME_ENV: &str = "SPACE_K8S_NODE_NAME";

pub const SANDBOX_POD_IMAGE_ENV: &str = "SPACE_SANDBOX_POD_IMAGE";
pub const SANDBOX_NODE_SELECTOR_KEY_ENV: &str = "SPACE_SANDBOX_NODE_SELECTOR_KEY";
pub const SANDBOX_NODE_SELECTOR_VALUE_ENV: &str = "SPACE_SANDBOX_NODE_SELECTOR_VALUE";
/// Additional required `nodeSelector` labels beyond the base
/// `SANDBOX_NODE_SELECTOR_KEY`/`VALUE` pair, as a comma-separated list of
/// `key=value` pairs. These tighten sandbox-pod placement to nodes where the
/// whole SPACE worker stack is operational: the worker DaemonSets select on
/// all four worker labels, so a pod that requires only the base `node-pool`
/// label can land on a partially-labeled node where sandbox-manager isn't
/// running and fail with `sandbox-manager.sock: connect: no such file or
/// directory`. Empty/unset leaves the base single-label selector unchanged.
pub const SANDBOX_NODE_SELECTOR_LABELS_ENV: &str = "SPACE_SANDBOX_NODE_SELECTOR_LABELS";
pub const SANDBOX_INTERNAL_SECRET_NAME_ENV: &str = "SPACE_INTERNAL_SECRET_NAME";

pub const DEFAULT_SANDBOX_POD_IMAGE: &str = "registry.k8s.io/pause:3.10";
pub const DEFAULT_SANDBOX_RUNTIME_CLASS: &str = "space";
pub const DEFAULT_SANDBOX_NODE_SELECTOR_KEY: &str = "node.kubernetes.io/space-enabled";
pub const DEFAULT_SANDBOX_NODE_SELECTOR_VALUE: &str = "true";
pub const DEFAULT_SANDBOX_PROXY_PORT: u16 = 9800;
pub const DEFAULT_SANDBOX_INTERNAL_SECRET_NAME: &str = "space-internal";
pub const DEFAULT_SANDBOX_INTERNAL_TOKEN_KEY: &str = "SPACE_INTERNAL_TOKEN";
pub const DEFAULT_SANDBOX_INTERNAL_CONTROL_TOKEN_KEY: &str = "SPACE_INTERNAL_CONTROL_TOKEN";
/// SSD-headroom placement bias: sandbox pods carry the
/// [`SSD_HEADROOM_TIER_LABEL`] preferred-affinity terms.
pub const DEFAULT_SANDBOX_SSD_HEADROOM_TIER_AFFINITY: bool = true;
/// Source-aware restore placement: when enabled, a portable (S3-backed)
/// restore that knows its source node renders a **required**
/// `nodeAffinity.matchFields: metadata.name` shortlist. Off by default;
/// `SPACE_SANDBOX_RESTORE_SOURCE_NODE_HARD_PIN` enables it.
pub const SANDBOX_RESTORE_SOURCE_NODE_HARD_PIN_ENV: &str =
    "SPACE_SANDBOX_RESTORE_SOURCE_NODE_HARD_PIN";
pub const SANDBOX_NODE_SERVICES_READY_AFFINITY_ENV: &str =
    "SPACE_SANDBOX_NODE_SERVICES_READY_AFFINITY";
pub const DEFAULT_SANDBOX_RESTORE_SOURCE_NODE_HARD_PIN: bool = false;
/// Host-CPU-aware restore placement: when enabled, a restore from a remote
/// full snapshot whose capture CPU is known pairs each required term into
/// [`HOST_CPU_LABEL`] `In allowed_host_cpus` OR `DoesNotExist`, and the
/// source-aware shortlist drops incompatible labeled fallbacks (capping at 31
/// fallbacks so rendered terms stay within 64); local-only restores are
/// unchanged. Off by default, which places restores exactly as before the label
/// existed; `SPACE_SANDBOX_RESTORE_HOST_CPU_PLACEMENT_ENABLED` enables it.
pub const SANDBOX_RESTORE_HOST_CPU_PLACEMENT_ENABLED_ENV: &str =
    "SPACE_SANDBOX_RESTORE_HOST_CPU_PLACEMENT_ENABLED";
pub const DEFAULT_SANDBOX_RESTORE_HOST_CPU_PLACEMENT_ENABLED: bool = false;
/// One-way compatibilities between unequal host CPU identities that restore
/// placement may use, as comma-separated `capture=>loader` pairs; see
/// [`HostCpuCompatibility`](pplx_space_host_cpu::HostCpuCompatibility). Empty by
/// default: when the CPU term is rendered, only hosts of the capture CPU
/// itself, and unlabeled ones, take a snapshot's restore.
pub const SANDBOX_RESTORE_HOST_CPU_COMPATIBILITY_ENV: &str =
    "SPACE_SANDBOX_RESTORE_HOST_CPU_COMPATIBILITY";
/// Node-local-service readiness placement bias (a weighted preferred
/// node-affinity term for nodes not labelled [`NODE_SERVICES_NOT_READY_VALUE`]).
/// Off by default; `SPACE_SANDBOX_NODE_SERVICES_READY_AFFINITY` enables it.
pub const DEFAULT_SANDBOX_NODE_SERVICES_READY_AFFINITY: bool = false;
/// Sandbox pods request (and limit) their vCPUs and memory as
/// [`SANDBOX_VCPU_RESOURCE`] and [`SANDBOX_MEMORY_MIB_RESOURCE`]. Off by
/// default; turn it on only once every worker Node advertises both, since
/// kube-scheduler can't place a pod requesting a resource no Node offers.
pub const SANDBOX_POD_RESOURCE_REQUESTS_ENV: &str = "SPACE_SANDBOX_POD_RESOURCE_REQUESTS";
pub const DEFAULT_SANDBOX_POD_RESOURCE_REQUESTS: bool = false;
/// The shape requested for a sandbox that names none, node-manager's own
/// launch default (`DEFAULT_VCPU_COUNT` and the default guest memory). The
/// pod requests this guest memory's cgroup memory.
pub const DEFAULT_SANDBOX_POD_REQUEST_VCPU: u32 = 2;
pub const DEFAULT_SANDBOX_POD_REQUEST_MEMORY_MIB: u32 = 8 * 1024;
/// Headroom scaling the pod's memory request assumes: one more MiB of
/// headroom per this many MiB of guest RAM. Set it to the worker nodes'
/// `SPACE_NODEMGR_SANDBOX_CGROUP_MEMORY_HEADROOM_GUEST_MIB_PER_MIB`, so a pod
/// requests the cgroup memory its node reserves; unset requests the fixed
/// headroom only.
pub const SANDBOX_POD_MEMORY_HEADROOM_GUEST_MIB_PER_MIB_ENV: &str =
    "SPACE_SANDBOX_POD_MEMORY_HEADROOM_GUEST_MIB_PER_MIB";

/// Coarse SSD-headroom tier advertised on worker nodes via
/// [`SSD_HEADROOM_TIER_LABEL`], keyed off disk **usage**:
///
/// | tier | disk usage | meaning |
/// |------|-----------|---------|
/// | [`MAX`](Self::MAX) (`3`) | `< 80%` | healthy — place freely |
/// | `2` | `80–90%` | filling — start avoiding |
/// | `1` | `90–95%` | nearly full — strongly avoid |
/// | [`ZERO`](Self::ZERO) (`0`) | `>= 95%` | near the disk gate — avoid |
///
/// The healthy band is deliberately one wide bucket (`< 80%` used). Ranking
/// nodes finely by free space makes every nearly-empty node outrank the working
/// bulk, so on a disk-busy cluster all new sandboxes funnel onto the one or two
/// emptiest nodes; collapsing the whole low-utilization range into a single
/// tie-ing tier spreads them across the healthy fleet instead. Resolution is
/// spent only in the high-usage danger zone, where the disk-gated reclaim loops
/// (`crates/l40_api/sbx/mgr/server/src/disk_usage.rs`: snapshot reaper engages at
/// `0.50` usage, cold-sandbox eviction at `0.55`) are already firing and the
/// difference between a 90%- and a 96%-full node actually matters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SsdHeadroomTier(u8);

impl SsdHeadroomTier {
    /// No advertised headroom — the conservative tier for near-full (`>= 95%`
    /// used), degenerate, or unmeasurable filesystems.
    pub const ZERO: SsdHeadroomTier = SsdHeadroomTier(0);
    /// Healthy: less than 80% of the cache filesystem is used.
    pub const MAX: SsdHeadroomTier = SsdHeadroomTier(3);

    /// Bucket a free fraction in `[0.0, 1.0]` into a headroom tier by the disk
    /// **usage** (`1 - free`) thresholds documented on [`Self`]. Out-of-range
    /// and non-finite inputs clamp to the conservative end ([`Self::ZERO`]),
    /// so a nonsense measurement never advertises headroom.
    pub fn from_free_fraction(free_fraction: f64) -> Self {
        if !free_fraction.is_finite() {
            return Self::ZERO;
        }
        // Boundaries in free-fraction terms (free = 1 - usage):
        //   free  > 0.20  <=>  usage  < 80%   -> healthy
        //   free in (0.10, 0.20]  <=>  usage in [80%, 90%)
        //   free in (0.05, 0.10]  <=>  usage in [90%, 95%)
        //   free <= 0.05  <=>  usage >= 95%   -> near full
        let free = free_fraction.clamp(0.0, 1.0);
        if free > 0.20 {
            Self::MAX
        } else if free > 0.10 {
            Self(2)
        } else if free > 0.05 {
            Self(1)
        } else {
            Self::ZERO
        }
    }

    pub fn as_u8(self) -> u8 {
        self.0
    }
}

impl std::fmt::Display for SsdHeadroomTier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

pub struct SandboxPodConfig<'a> {
    pub namespace: &'a str,
    pub sandbox_image: &'a str,
    pub runtime_class_name: &'a str,
    pub sandbox_node_selector_key: &'a str,
    pub sandbox_node_selector_value: &'a str,
    pub extra_node_selector_labels: &'a BTreeMap<String, String>,
    pub internal_secret_name: &'a str,
    pub internal_token_key: &'a str,
    pub internal_control_token_key: &'a str,
    pub ssd_headroom_tier_affinity: bool,
    /// When true, a portable restore that knows its source node renders a
    /// required `nodeAffinity.matchFields: metadata.name` pin instead of the
    /// legacy weight-100 preferred term. See
    /// [`DEFAULT_SANDBOX_RESTORE_SOURCE_NODE_HARD_PIN`].
    pub restore_source_node_hard_pin: bool,
    /// When true, on-demand and restore pods carry the weighted preferred
    /// node-affinity term that biases placement away from nodes whose
    /// node-local service pods aren't `Ready`, and warm-pool slot pods require
    /// `space.pplx.net/node-services-ready NotIn ["false"]` so pre-warmed
    /// capacity never schedules onto a worker with broken node daemons. See
    /// [`DEFAULT_SANDBOX_NODE_SERVICES_READY_AFFINITY`].
    pub node_services_ready_affinity: bool,
    /// See [`SANDBOX_POD_RESOURCE_REQUESTS_ENV`].
    pub sandbox_resource_requests: bool,
    /// See [`SANDBOX_POD_MEMORY_HEADROOM_GUEST_MIB_PER_MIB_ENV`].
    pub sandbox_memory_headroom_guest_mib_per_mib: Option<std::num::NonZeroU64>,
}

#[derive(Debug, Clone)]
pub struct SandboxPodConfigValues {
    /// Gate on resolving a node-group candidate set at all — the fourth of this
    /// bundle's default-off placement switches. Unlike the other three it does
    /// not reach [`SandboxPodConfig`], because it gates the *resolution* (a
    /// database read, performed before the build) rather than the rendering:
    /// the builder's input is the resolved
    /// [`NodeGroupPlacement`], and `None` there is what "gate off" renders as.
    /// See [`SANDBOX_NODE_GROUP_PLACEMENT_ENV`].
    pub node_group_placement: bool,
    pub sandbox_image: String,
    pub runtime_class_name: String,
    pub sandbox_node_selector_key: String,
    pub sandbox_node_selector_value: String,
    pub extra_node_selector_labels: BTreeMap<String, String>,
    pub internal_secret_name: String,
    pub internal_token_key: String,
    pub internal_control_token_key: String,
    pub ssd_headroom_tier_affinity: bool,
    pub restore_source_node_hard_pin: bool,
    pub node_services_ready_affinity: bool,
    pub sandbox_resource_requests: bool,
    pub sandbox_memory_headroom_guest_mib_per_mib: Option<std::num::NonZeroU64>,
    /// Gate on host-CPU-aware restore placement. Like `node_group_placement`
    /// it doesn't reach [`SandboxPodConfig`]: it gates the API's resolution of
    /// `allowed_host_cpus`, and an empty list is what "gate off" renders as.
    /// See [`SANDBOX_RESTORE_HOST_CPU_PLACEMENT_ENABLED_ENV`].
    pub restore_host_cpu_placement_enabled: bool,
    /// Which unequal host CPUs can load each other's snapshots; consulted
    /// before rendering, like `node_group_placement`. See
    /// [`SANDBOX_RESTORE_HOST_CPU_COMPATIBILITY_ENV`].
    pub host_cpu_compatibility: pplx_space_host_cpu::HostCpuCompatibility,
}

/// Failure loading [`SandboxPodConfigValues`] from the environment.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum SandboxPodConfigError {
    #[error(transparent)]
    NodeSelectorLabels(#[from] NodeSelectorLabelsParseError),
    #[error("{SANDBOX_RESTORE_HOST_CPU_COMPATIBILITY_ENV}: {0}")]
    HostCpuCompatibility(#[from] pplx_space_host_cpu::HostCpuCompatibilityParseError),
}

/// Failure parsing [`SANDBOX_NODE_SELECTOR_LABELS_ENV`] into a label map, or
/// another sandbox pod setting from the environment.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum NodeSelectorLabelsParseError {
    #[error("node selector label entry {entry:?} must be in key=value form")]
    MissingEquals { entry: String },
    #[error("node selector label entry {entry:?} has an empty key")]
    EmptyKey { entry: String },
    #[error("{name} must be a positive integer, got {value:?}")]
    InvalidPositiveInteger { name: &'static str, value: String },
}

/// Parses an optional positive integer setting; unset or empty is `None`.
fn parse_optional_positive_u64(
    name: &'static str,
    raw: Option<&str>,
) -> Result<Option<std::num::NonZeroU64>, NodeSelectorLabelsParseError> {
    let Some(raw) = raw.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(None);
    };
    raw.parse::<std::num::NonZeroU64>().map(Some).map_err(|_| {
        NodeSelectorLabelsParseError::InvalidPositiveInteger {
            name,
            value: raw.to_string(),
        }
    })
}

/// Parse a comma-separated list of `key=value` node-selector labels.
///
/// Whitespace around entries, keys, and values is trimmed; empty entries
/// (e.g. a trailing comma) are skipped. Fails closed on a malformed entry
/// rather than dropping it silently — a missing required worker label is the
/// exact placement bug this guard exists to prevent.
pub fn parse_node_selector_labels(
    raw: &str,
) -> Result<BTreeMap<String, String>, NodeSelectorLabelsParseError> {
    let mut labels = BTreeMap::new();
    for entry in raw.split(',') {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let (key, value) =
            entry
                .split_once('=')
                .ok_or_else(|| NodeSelectorLabelsParseError::MissingEquals {
                    entry: entry.to_string(),
                })?;
        let key = key.trim();
        if key.is_empty() {
            return Err(NodeSelectorLabelsParseError::EmptyKey {
                entry: entry.to_string(),
            });
        }
        labels.insert(key.to_string(), value.trim().to_string());
    }
    Ok(labels)
}

fn parse_host_cpu_compatibility_for_gate(
    enabled: bool,
    raw: &str,
) -> Result<pplx_space_host_cpu::HostCpuCompatibility, SandboxPodConfigError> {
    if enabled {
        Ok(pplx_space_host_cpu::HostCpuCompatibility::parse(raw)?)
    } else {
        Ok(pplx_space_host_cpu::HostCpuCompatibility::default())
    }
}

impl SandboxPodConfigValues {
    pub fn from_env() -> Result<Self, SandboxPodConfigError> {
        let restore_host_cpu_placement_enabled = pplx_space_env_vars::env_flag_var(
            SANDBOX_RESTORE_HOST_CPU_PLACEMENT_ENABLED_ENV,
            DEFAULT_SANDBOX_RESTORE_HOST_CPU_PLACEMENT_ENABLED,
        );
        let host_cpu_compatibility = parse_host_cpu_compatibility_for_gate(
            restore_host_cpu_placement_enabled,
            &env_or(SANDBOX_RESTORE_HOST_CPU_COMPATIBILITY_ENV, ""),
        )?;
        Ok(Self {
            node_group_placement: pplx_space_env_vars::env_flag_var(
                SANDBOX_NODE_GROUP_PLACEMENT_ENV,
                DEFAULT_SANDBOX_NODE_GROUP_PLACEMENT,
            ),
            sandbox_image: env_or(SANDBOX_POD_IMAGE_ENV, DEFAULT_SANDBOX_POD_IMAGE),
            runtime_class_name: DEFAULT_SANDBOX_RUNTIME_CLASS.to_string(),
            sandbox_node_selector_key: env_or(
                SANDBOX_NODE_SELECTOR_KEY_ENV,
                DEFAULT_SANDBOX_NODE_SELECTOR_KEY,
            ),
            sandbox_node_selector_value: env_or(
                SANDBOX_NODE_SELECTOR_VALUE_ENV,
                DEFAULT_SANDBOX_NODE_SELECTOR_VALUE,
            ),
            extra_node_selector_labels: parse_node_selector_labels(&env_or(
                SANDBOX_NODE_SELECTOR_LABELS_ENV,
                "",
            ))?,
            internal_secret_name: env_or(
                SANDBOX_INTERNAL_SECRET_NAME_ENV,
                DEFAULT_SANDBOX_INTERNAL_SECRET_NAME,
            ),
            internal_token_key: DEFAULT_SANDBOX_INTERNAL_TOKEN_KEY.to_string(),
            internal_control_token_key: DEFAULT_SANDBOX_INTERNAL_CONTROL_TOKEN_KEY.to_string(),
            ssd_headroom_tier_affinity: DEFAULT_SANDBOX_SSD_HEADROOM_TIER_AFFINITY,
            restore_source_node_hard_pin: pplx_space_env_vars::env_flag_var(
                SANDBOX_RESTORE_SOURCE_NODE_HARD_PIN_ENV,
                DEFAULT_SANDBOX_RESTORE_SOURCE_NODE_HARD_PIN,
            ),
            node_services_ready_affinity: pplx_space_env_vars::env_flag_var(
                SANDBOX_NODE_SERVICES_READY_AFFINITY_ENV,
                DEFAULT_SANDBOX_NODE_SERVICES_READY_AFFINITY,
            ),
            sandbox_resource_requests: pplx_space_env_vars::env_flag_var(
                SANDBOX_POD_RESOURCE_REQUESTS_ENV,
                DEFAULT_SANDBOX_POD_RESOURCE_REQUESTS,
            ),
            sandbox_memory_headroom_guest_mib_per_mib: parse_optional_positive_u64(
                SANDBOX_POD_MEMORY_HEADROOM_GUEST_MIB_PER_MIB_ENV,
                std::env::var(SANDBOX_POD_MEMORY_HEADROOM_GUEST_MIB_PER_MIB_ENV)
                    .ok()
                    .as_deref(),
            )?,
            restore_host_cpu_placement_enabled,
            host_cpu_compatibility,
        })
    }

    pub fn for_namespace<'a>(&'a self, namespace: &'a str) -> SandboxPodConfig<'a> {
        SandboxPodConfig {
            namespace,
            sandbox_image: &self.sandbox_image,
            runtime_class_name: &self.runtime_class_name,
            sandbox_node_selector_key: &self.sandbox_node_selector_key,
            sandbox_node_selector_value: &self.sandbox_node_selector_value,
            extra_node_selector_labels: &self.extra_node_selector_labels,
            internal_secret_name: &self.internal_secret_name,
            internal_token_key: &self.internal_token_key,
            internal_control_token_key: &self.internal_control_token_key,
            ssd_headroom_tier_affinity: self.ssd_headroom_tier_affinity,
            restore_source_node_hard_pin: self.restore_source_node_hard_pin,
            node_services_ready_affinity: self.node_services_ready_affinity,
            sandbox_resource_requests: self.sandbox_resource_requests,
            sandbox_memory_headroom_guest_mib_per_mib: self
                .sandbox_memory_headroom_guest_mib_per_mib,
        }
    }
}

impl Default for SandboxPodConfigValues {
    fn default() -> Self {
        Self {
            node_group_placement: DEFAULT_SANDBOX_NODE_GROUP_PLACEMENT,
            sandbox_image: DEFAULT_SANDBOX_POD_IMAGE.to_string(),
            runtime_class_name: DEFAULT_SANDBOX_RUNTIME_CLASS.to_string(),
            sandbox_node_selector_key: DEFAULT_SANDBOX_NODE_SELECTOR_KEY.to_string(),
            sandbox_node_selector_value: DEFAULT_SANDBOX_NODE_SELECTOR_VALUE.to_string(),
            extra_node_selector_labels: BTreeMap::new(),
            internal_secret_name: DEFAULT_SANDBOX_INTERNAL_SECRET_NAME.to_string(),
            internal_token_key: DEFAULT_SANDBOX_INTERNAL_TOKEN_KEY.to_string(),
            internal_control_token_key: DEFAULT_SANDBOX_INTERNAL_CONTROL_TOKEN_KEY.to_string(),
            ssd_headroom_tier_affinity: DEFAULT_SANDBOX_SSD_HEADROOM_TIER_AFFINITY,
            restore_source_node_hard_pin: DEFAULT_SANDBOX_RESTORE_SOURCE_NODE_HARD_PIN,
            node_services_ready_affinity: DEFAULT_SANDBOX_NODE_SERVICES_READY_AFFINITY,
            sandbox_resource_requests: DEFAULT_SANDBOX_POD_RESOURCE_REQUESTS,
            sandbox_memory_headroom_guest_mib_per_mib: None,
            restore_host_cpu_placement_enabled: DEFAULT_SANDBOX_RESTORE_HOST_CPU_PLACEMENT_ENABLED,
            host_cpu_compatibility: pplx_space_host_cpu::HostCpuCompatibility::default(),
        }
    }
}

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

#[derive(Debug, Clone, Copy)]
pub struct SandboxPoolPodMetadata {
    pub slot_id: Uuid,
    pub config_id: Uuid,
    pub vcpu: VcpuCount,
    pub memory: MemorySize,
    pub disk_mib: Option<u32>,
    pub disk_io_limits: pplx_space_execution_spec::DiskIoLimits,
}

pub struct SandboxPodCommon<'a> {
    pub pod_name: &'a str,
    pub sandbox_id: pplx_space_sandbox_model::SandboxId,
    pub execution_generation: i64,
    pub activation_attempt_id: Option<pplx_space_sandbox_model::SandboxActivationAttemptId>,
    pub template: &'a str,
    pub content_hash: Option<&'a str>,
    pub env: &'a BTreeMap<String, String>,
    pub traceparent: Option<String>,
    /// The environment the pod's work is bound to, while the environment
    /// placement gate evaluates; see [`PodEnvironment`]. `None` for unbound
    /// work and while the gate is off.
    pub environment: Option<PodEnvironment>,
}

/// Bootstrap settings for injecting `spaced-svc` into a [`RuntimeKind::Gvisor`]
/// pod without requiring template images to bundle the SPACE daemon.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxGvisorBootstrapConfig {
    /// OCI image containing `/usr/local/bin/spaced-svc` to copy into the
    /// shared `emptyDir` volume during pod initialization.
    pub spaced_init_image: String,
}

impl SandboxGvisorBootstrapConfig {
    pub fn new(spaced_init_image: impl Into<String>) -> Self {
        Self {
            spaced_init_image: spaced_init_image.into(),
        }
    }
}

/// Kubernetes placement and `RuntimeClass` overrides for sandbox pods executing
/// under [`RuntimeKind::Gvisor`].
///
/// Used only when [`SandboxRuntimePodMetadata::runtime_kind`] is
/// `Some(RuntimeKind::Gvisor)`; ignored for microVM runtimes
/// ([`RuntimeKind::Firecracker`], [`RuntimeKind::CloudHypervisor`]) and when
/// `runtime_kind` is `None`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SandboxGvisorPodConfig {
    /// `spec.runtimeClassName` override for gVisor pods. When `None` or empty,
    /// defaults to [`DEFAULT_GVISOR_SANDBOX_RUNTIME_CLASS`] (`"gvisor"`).
    pub runtime_class_name: Option<String>,
    /// Node selector key requiring a gVisor-ready worker node. When `None` or
    /// empty, defaults to [`GVISOR_READY_NODE_SELECTOR_KEY`]
    /// (`"space.pplx.net/gvisor-ready"`).
    ///
    /// Additive only: [`build_sandbox_pod`] preserves any existing key in the
    /// deployment's base `node_selector` (the configured worker discriminator
    /// or `extra_node_selector_labels`) rather than overwriting it.
    pub ready_node_selector_key: Option<String>,
    /// Node selector value paired with `ready_node_selector_key`. When `None`
    /// or empty, defaults to [`GVISOR_READY_NODE_SELECTOR_VALUE`] (`"true"`).
    pub ready_node_selector_value: Option<String>,
    /// Optional `spaced-svc` initContainer + `emptyDir` bootstrap configuration
    /// for gVisor pods that bypass the microVM containerd shim.
    pub bootstrap: Option<SandboxGvisorBootstrapConfig>,
}

impl SandboxGvisorPodConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn effective_runtime_class_name(&self) -> &str {
        self.runtime_class_name
            .as_deref()
            .filter(|name| !name.is_empty())
            .unwrap_or(DEFAULT_GVISOR_SANDBOX_RUNTIME_CLASS)
    }

    pub fn effective_ready_node_selector(&self) -> (&str, &str) {
        let key = self
            .ready_node_selector_key
            .as_deref()
            .filter(|key| !key.is_empty())
            .unwrap_or(GVISOR_READY_NODE_SELECTOR_KEY);
        let value = self
            .ready_node_selector_value
            .as_deref()
            .filter(|value| !value.is_empty())
            .unwrap_or(GVISOR_READY_NODE_SELECTOR_VALUE);
        (key, value)
    }

    pub fn with_runtime_class_name(mut self, runtime_class_name: impl Into<String>) -> Self {
        self.runtime_class_name = Some(runtime_class_name.into());
        self
    }

    pub fn with_ready_node_selector(
        mut self,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        self.ready_node_selector_key = Some(key.into());
        self.ready_node_selector_value = Some(value.into());
        self
    }

    pub fn with_bootstrap(mut self, bootstrap: SandboxGvisorBootstrapConfig) -> Self {
        self.bootstrap = Some(bootstrap);
        self
    }
}

/// Runtime-agnostic GPU and Kueue scheduling settings for a sandbox pod.
///
/// Independent of [`SandboxRuntimePodMetadata::runtime_kind`]: whether a pod
/// runs under [`RuntimeKind::Gvisor`] or a microVM runtime such as
/// [`RuntimeKind::CloudHypervisor`], enabling this spec (`gpu_count > 0`) adds
/// equal `nvidia.com/gpu` requests/limits, optional Kueue admission labels, and
/// optional `spec.activeDeadlineSeconds`.
///
/// When `gpu_count == 0` (or when `gpu` is `None` on
/// [`SandboxRuntimePodMetadata`]), [`build_sandbox_pod`] leaves GPU resources,
/// Kueue labels, and `activeDeadlineSeconds` unset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxGpuPodSpec {
    /// Requested NVIDIA GPU count (`nvidia.com/gpu` requests and limits).
    /// Zero disables GPU pod rendering.
    pub gpu_count: u32,
    /// Optional Kueue local queue label (`kueue.x-k8s.io/queue-name`).
    pub kueue_queue_name: Option<String>,
    /// Optional Kueue workload priority class label
    /// (`kueue.x-k8s.io/priority-class`).
    pub kueue_priority_class: Option<String>,
    /// Optional `spec.activeDeadlineSeconds` bounding GPU pod lifetime.
    /// Non-positive values are ignored.
    pub active_deadline_seconds: Option<i64>,
}

impl SandboxGpuPodSpec {
    pub fn new(gpu_count: u32) -> Self {
        Self {
            gpu_count,
            kueue_queue_name: None,
            kueue_priority_class: None,
            active_deadline_seconds: None,
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.gpu_count > 0
    }

    pub fn with_kueue_queue_name(mut self, queue_name: impl Into<String>) -> Self {
        self.kueue_queue_name = Some(queue_name.into());
        self
    }

    pub fn with_kueue_priority_class(mut self, priority_class: impl Into<String>) -> Self {
        self.kueue_priority_class = Some(priority_class.into());
        self
    }

    pub fn with_active_deadline_seconds(mut self, seconds: i64) -> Self {
        self.active_deadline_seconds = Some(seconds);
        self
    }
}

#[derive(Debug, Clone, Copy)]
pub struct SandboxRuntimePodMetadata<'a> {
    pub sandbox_owner: &'a SandboxOwner,
    pub user_id: pplx_space_accounts::UserId,
    pub org_id: pplx_space_accounts::OrgId,
    /// Rendered as [`SANDBOX_CLIENT_ID_LABEL`] when `Some`.
    pub client_id: Option<&'a pplx_space_accounts::ClientId>,
    pub auto_lifecycle_json: &'a str,
    pub auto_lifecycle_authority: PolicyAuthority,
    pub network_policy_json: &'a str,
    pub network_policy_generation: u64,
    pub network_policy_authority: PolicyAuthority,
    pub vcpu: Option<u32>,
    pub memory_mib: Option<u32>,
    /// Renders [`SANDBOX_MEMORY_DECLARED_ANNOTATION`] alongside `memory_mib`.
    pub memory_declared: bool,
    pub disk_mib: Option<u32>,
    pub disk_io_limits: pplx_space_execution_spec::DiskIoLimits,
    /// BYOK: render the [`SANDBOX_VOLUME_ENCRYPTION_ANNOTATION`] so the shim
    /// creates the node sandbox with its immutable encrypted-volumes flag.
    pub volume_encryption: bool,
    /// Runtime technology executing this sandbox pod. `None`,
    /// `Some(RuntimeKind::Firecracker)`, and
    /// `Some(RuntimeKind::CloudHypervisor)` render SPACE's default microVM
    /// shim pod (`config.runtime_class_name`). `Some(RuntimeKind::Gvisor)`
    /// renders a Kubernetes gVisor pod (`RuntimeClass: gvisor` and additive
    /// `space.pplx.net/gvisor-ready=true` node selector), independent of
    /// whether GPUs are requested.
    pub runtime_kind: Option<RuntimeKind>,
    /// Optional overrides for `RuntimeKind::Gvisor` pod rendering. Ignored
    /// unless `runtime_kind == Some(RuntimeKind::Gvisor)`.
    pub gvisor: Option<&'a SandboxGvisorPodConfig>,
    /// Optional runtime-agnostic GPU + Kueue pod spec settings. `None` (or
    /// `gpu_count == 0`) leaves GPU resources, Kueue labels, and
    /// `activeDeadlineSeconds` unset.
    pub gpu: Option<&'a SandboxGpuPodSpec>,
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ForkDiskRestorePodContext<'a> {
    pub source_sandbox_id: &'a str,
    pub artifact_snapshot_id: &'a str,
    pub target_owner: &'a str,
}

pub enum SandboxPodRequest<'a> {
    OnDemand {
        common: SandboxPodCommon<'a>,
        runtime: SandboxRuntimePodMetadata<'a>,
        /// Create-time isolation node pool pin. When `Some`, the rendered pod
        /// gains a `nodeSelector` entry on [`SANDBOX_PLACEMENT_POOL_LABEL_KEY`]
        /// and a matching toleration, so it lands only on the pool's tainted
        /// nodes. This is a PodSpec-only pin applied at create; it is not
        /// persisted and does not survive to later reconcile/restore builds.
        node_pool: Option<&'a NodePoolName>,
        /// Compatible node-group set (plus dedicated-group targeting) for
        /// this sandbox. `None` renders no node-group scheduling constraints
        /// — required while worker nodes do not yet carry the boundary
        /// label; a required term over an absent label would make every
        /// sandbox unschedulable.
        node_group_placement: Option<&'a NodeGroupPlacement>,
    },
    Restore {
        /// Disk restarts use retained rootfs; full restores resume VM memory.
        /// The shim translates the disk marker into a cold Start or a retry
        /// attachment after observing the local sandbox state.
        artifact_kind: pplx_space_snapshot_model::ArtifactKind,
        common: SandboxPodCommon<'a>,
        runtime: SandboxRuntimePodMetadata<'a>,
        /// Node-group placement recomputed from the *current* template
        /// visibility and org at each pod build, never a snapshot persisted on
        /// the sandbox — so a scheduler-placed restore lands inside whatever
        /// the set is now. Note it does not *relocate* a pre-bound restore: for
        /// the local-only shape that sets `direct_node_name`, a boundary the
        /// bound node fails means kubelet rejects the pod and the restore fails
        /// (see the rendering site — there is no cross-node re-drive for a
        /// pre-bound pod). Template visibility is fixed at create in v1, so
        /// that case needs a deliberate migration, not a rebuild.
        ///
        /// Passing this together with `direct_node_name` obliges the caller to
        /// have checked the source node's live node-group label against the
        /// candidate set. `nodeName` bypasses kube-scheduler, so the only thing
        /// still evaluating the rendered boundary is kubelet admission — and a
        /// rejection there is terminal for the restore, not a cross-node
        /// re-drive. The caller's check is what keeps a legal restore working;
        /// the boundary is the backstop for when that check is wrong.
        node_group_placement: Option<&'a NodeGroupPlacement>,
        /// Exact S3 fallback selected by the API for a portable restore.
        suspend_restore_storage_uri: Option<&'a str>,
        /// Node holding the trusted local suspend bytes.
        suspend_restore_source_node: Option<&'a str>,
        fork_disk_restore: Option<Box<ForkDiskRestorePodContext<'a>>>,
        /// Set only on the drain's re-placement of an evacuated `stopped`
        /// sandbox; see [`StoppedMaterialization`].
        stopped_materialization: Option<Box<StoppedMaterialization<'a>>>,
        /// Set only on a pod that boots the sandbox under another execution
        /// environment; see [`PodRuntimeUpgrade`]. It excludes
        /// `stopped_materialization`, `fork_disk_restore`, and
        /// `cold_boot_target_environment`, which name other intents for the
        /// same checkpoint annotation.
        runtime_upgrade: Option<Box<PodRuntimeUpgrade<'a>>>,
        /// Set only on an ordinary suspended restore that cold-boots the
        /// checkpoint's disk under an explicit target execution environment
        /// without restoring VM memory; renders [`SUSPEND_COLD_BOOT_CHECKPOINT`]
        /// and [`SANDBOX_RESTORE_TARGET_ENVIRONMENT_ANNOTATION`].
        cold_boot_target_environment: Option<Box<pplx_space_execution_spec::EnvironmentReference>>,
        /// Direct source-node assignment while no portable fallback exists.
        direct_node_name: Option<&'a str>,
        /// Source-node affinity preference once S3 fallback is available.
        preferred_node_name: Option<&'a str>,
        /// Source-aware restore shortlist (source first, then fallback
        /// candidates), rendered under `restore_source_node_hard_pin` as ORed
        /// required `matchFields: metadata.name` terms — one per node (or two
        /// when `allowed_host_cpus` is non-empty), each carrying the shared
        /// hard exclusions. Bounding the candidate set to
        /// well under kube-scheduler's 100-node prefilter floor guarantees
        /// every listed node is *scored*, so the weight-100 preferred source
        /// term wins whenever the source is feasible and a busy source lands
        /// the pod on a fallback in the same scheduling pass instead of going
        /// `Unschedulable`. Empty (or single-entry) degrades to the bare
        /// source pin.
        restore_node_shortlist: Vec<String>,
        /// Extra `spec.tolerations` appended to the rendered pod. User-API
        /// restore passes `&[]`; the cluster-controller evacuation path
        /// passes operator-configured cohort tolerations so evacuated pods
        /// can land on tainted blue/green capacity.
        extra_tolerations: &'a [PodToleration],
        /// Optional additional **required** nodeAffinity term, expressed as
        /// a single `(label_key, label_value)` pair. When `Some`, an `In`
        /// match-expression on `label_key`/`label_value` is appended to
        /// `nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution`,
        /// pinning the pod to nodes carrying that label.
        ///
        /// User-API restore passes `None`; the cluster-controller
        /// evacuation path passes `Some` with the active target cohort's
        /// key+value so evacuated sandboxes land only on the target MNG.
        extra_required_affinity: Option<(&'a str, &'a str)>,
        /// CPU identities that can load the restored VM state's capture CPU.
        /// When non-empty, each required node-selector term is paired into
        /// `HOST_CPU_LABEL In allowed_host_cpus` OR `HOST_CPU_LABEL DoesNotExist`,
        /// so kube-scheduler admits only nodes publishing a compatible CPU or
        /// unlabeled nodes, excluding both already-published incompatible CPUs
        /// and any newly joining node with an unseen incompatible CPU label. The
        /// API passes it empty while
        /// [`SANDBOX_RESTORE_HOST_CPU_PLACEMENT_ENABLED_ENV`] is off, for a
        /// disk-only restore or a fork's disk restore (no vCPU state), for a
        /// local-only restore (no remote snapshot to read the capture CPU from),
        /// when the capture CPU is unknown, and whenever no node the pod could
        /// land on publishes a CPU that can load it; see [`HOST_CPU_LABEL`].
        allowed_host_cpus: &'a [pplx_space_host_cpu::HostCpu],
    },
    Pooled {
        common: SandboxPodCommon<'a>,
        pool: SandboxPoolPodMetadata,
        /// Node-group placement for the warm pod. Warm pools are
        /// generic-only (pooled pods carry no org identity), so this only
        /// ever names generic groups and never a dedicated target.
        node_group_placement: Option<&'a NodeGroupPlacement>,
    },
}

/// SPACE-internal representation of a Kubernetes pod toleration.
///
/// Field names match the upstream Kubernetes `Toleration` wire format
/// (camelCase JSON keys) so a toleration block from a Kubernetes manifest
/// can be dropped straight into Helm values or a JSON-encoded env var
/// without translation.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PodToleration {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effect: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub toleration_seconds: Option<i64>,
}

impl PodToleration {
    /// `Equal`-operator `NoSchedule` toleration for a `key=value` node taint —
    /// the shape shared by the rollout-cohort and dedicated-node-group taints.
    pub fn equal_no_schedule(key: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            key: Some(key.into()),
            operator: Some("Equal".to_string()),
            value: Some(value.into()),
            effect: Some("NoSchedule".to_string()),
            toleration_seconds: None,
        }
    }

    pub fn to_k8s_toleration(&self) -> Toleration {
        Toleration {
            effect: self.effect.clone(),
            key: self.key.clone(),
            operator: self.operator.clone(),
            toleration_seconds: self.toleration_seconds,
            value: self.value.clone(),
        }
    }
}

/// Placement override applied to cluster-controller-built evacuation pods so
/// that, during a two-MNG blue/green node rollout, they land *only* on the
/// active target cohort.
///
/// The single `(cohort_key, cohort_value)` pair drives two pieces of the
/// rendered pod spec, derived together via [`Self::to_toleration`] and
/// [`Self::to_required_affinity`]:
///
/// * a `spec.toleration` with `operator = Equal`, `effect = NoSchedule`, so
///   the pod tolerates the rollout MNG's cohort taint, and
/// * a required `spec.affinity.nodeAffinity` term matching nodes that carry
///   the same key+value as a Kubernetes label.
///
/// The `rollout-mng` Terraform module sets both the taint and the matching
/// label on the target MNG. Empty (default) means no rollout in flight —
/// evacuation pods carry no cohort placement and behave like pre-rollout
/// restores.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EvacuationPlacement {
    pub cohort_key: String,
    pub cohort_value: String,
}

impl EvacuationPlacement {
    /// Build a placement from raw strings sourced from env / Helm. Returns
    /// `None` when either field is empty after trimming — that's the
    /// "no rollout in flight" signal.
    pub fn from_parts(
        cohort_key: impl Into<String>,
        cohort_value: impl Into<String>,
    ) -> Option<Self> {
        let cohort_key = cohort_key.into().trim().to_string();
        let cohort_value = cohort_value.into().trim().to_string();
        if cohort_key.is_empty() || cohort_value.is_empty() {
            return None;
        }
        Some(Self {
            cohort_key,
            cohort_value,
        })
    }

    /// `spec.toleration` entry that lets an evacuation pod schedule onto a
    /// node carrying the matching cohort taint.
    pub fn to_toleration(&self) -> PodToleration {
        PodToleration::equal_no_schedule(self.cohort_key.clone(), self.cohort_value.clone())
    }

    /// `(label_key, label_value)` pair plumbed through to the pod builder as
    /// an extra required nodeAffinity term, so kube-scheduler pins the
    /// evacuation pod to nodes carrying the matching cohort label.
    pub fn to_required_affinity(&self) -> (&str, &str) {
        (&self.cohort_key, &self.cohort_value)
    }
}

pub fn sandbox_pod_name(
    sandbox_id: pplx_space_sandbox_model::SandboxId,
    execution_generation: i64,
) -> String {
    format!(
        "space-sbx-{}-g{execution_generation}",
        sandbox_id.as_uuid().simple()
    )
}

/// The drain's re-placement of an evacuated `stopped` sandbox, as its pod
/// renders it.
#[derive(Debug, Clone, Copy)]
pub struct StoppedMaterialization<'a> {
    /// The pinned disk artifact the restore's storage URI holds. Renders
    /// [`STOPPED_MATERIALIZATION_CHECKPOINT`] in place of the checkpoint the
    /// artifact kind would select, and names the artifact in
    /// [`SANDBOX_STOPPED_MATERIALIZATION_ARTIFACT_ID_ANNOTATION`].
    pub artifact_id: pplx_space_snapshot_model::LocalArtifactId,
    /// Workers the pod must not be placed on, rendered as one required
    /// `matchFields: metadata.name NotIn` per node: the nodes the sandbox's
    /// retired executions record. A local `stopped` row for the sandbox can
    /// only be on a node one of its pods ran on, and sandbox-manager refuses to
    /// materialize over one pinned to another artifact rather than discard
    /// its bytes, so landing there never converges. With every worker
    /// excluded the pod is `Unschedulable`, which a new node resolves.
    pub excluded_node_names: &'a [String],
}

pub fn build_sandbox_pod(config: &SandboxPodConfig<'_>, request: SandboxPodRequest<'_>) -> Pod {
    let cold_create = matches!(&request, SandboxPodRequest::OnDemand { .. });
    let is_pooled = matches!(&request, SandboxPodRequest::Pooled { .. });
    let (runtime_upgrade, cold_boot_target_environment) = match &request {
        SandboxPodRequest::Restore {
            runtime_upgrade,
            cold_boot_target_environment,
            ..
        } => (
            runtime_upgrade.as_deref().copied(),
            cold_boot_target_environment.as_deref().copied(),
        ),
        SandboxPodRequest::OnDemand { .. } | SandboxPodRequest::Pooled { .. } => (None, None),
    };
    let empty_tolerations: &[PodToleration] = &[];
    let (
        common,
        runtime,
        checkpoint,
        suspend_restore_storage_uri,
        suspend_restore_source_node,
        fork_disk_restore,
        direct_node_name,
        preferred_node_name,
        restore_node_shortlist,
        extra_tolerations,
        extra_required_affinity,
        allowed_host_cpus,
        pool,
        node_pool,
        prefer_template_cache,
        template_cache_preference_weight,
        node_group_placement,
        stopped_materialization,
    ) = match request {
        SandboxPodRequest::OnDemand {
            common,
            runtime,
            node_pool,
            node_group_placement,
        } => (
            common,
            Some(runtime),
            None,
            None,
            None,
            None,
            None,
            None,
            Vec::new(),
            empty_tolerations,
            None,
            &[][..],
            None,
            node_pool,
            true,
            DEFAULT_TEMPLATE_CACHE_PREFERENCE_WEIGHT,
            node_group_placement,
            None,
        ),
        SandboxPodRequest::Restore {
            artifact_kind,
            common,
            runtime,
            node_group_placement,
            suspend_restore_storage_uri,
            suspend_restore_source_node,
            fork_disk_restore,
            stopped_materialization,
            runtime_upgrade,
            cold_boot_target_environment,
            direct_node_name,
            preferred_node_name,
            restore_node_shortlist,
            extra_tolerations,
            extra_required_affinity,
            allowed_host_cpus,
        } => {
            debug_assert!(
                runtime_upgrade.is_none()
                    || (stopped_materialization.is_none()
                        && fork_disk_restore.is_none()
                        && cold_boot_target_environment.is_none()),
                "a runtime upgrade pod names no other restore intent"
            );
            debug_assert!(
                cold_boot_target_environment.is_none()
                    || (stopped_materialization.is_none()
                        && fork_disk_restore.is_none()
                        && artifact_kind == pplx_space_snapshot_model::ArtifactKind::Full),
                "cold-boot restore applies only to full suspend checkpoints"
            );
            let checkpoint = if runtime_upgrade.is_some() {
                Some(RUNTIME_UPGRADE_CHECKPOINT)
            } else if cold_boot_target_environment.is_some() {
                Some(SUSPEND_COLD_BOOT_CHECKPOINT)
            } else {
                fork_disk_restore
                    .is_none()
                    .then_some(if stopped_materialization.is_some() {
                        STOPPED_MATERIALIZATION_CHECKPOINT
                    } else {
                        match artifact_kind {
                            pplx_space_snapshot_model::ArtifactKind::Full => "suspend",
                            pplx_space_snapshot_model::ArtifactKind::Disk => "stopped",
                        }
                    })
            };
            (
                common,
                Some(runtime),
                checkpoint,
                suspend_restore_storage_uri,
                suspend_restore_source_node,
                fork_disk_restore,
                direct_node_name,
                preferred_node_name,
                restore_node_shortlist,
                extra_tolerations,
                extra_required_affinity,
                allowed_host_cpus,
                None,
                None,
                true,
                RESTORE_TEMPLATE_CACHE_PREFERENCE_WEIGHT,
                node_group_placement,
                stopped_materialization.as_deref().copied(),
            )
        }
        SandboxPodRequest::Pooled {
            common,
            pool,
            node_group_placement,
        } => (
            common,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Vec::new(),
            empty_tolerations,
            None,
            &[][..],
            Some(pool),
            None,
            true,
            DEFAULT_TEMPLATE_CACHE_PREFERENCE_WEIGHT,
            node_group_placement,
            None,
        ),
    };
    let SandboxPodCommon {
        pod_name,
        sandbox_id,
        execution_generation,
        activation_attempt_id,
        template,
        content_hash,
        env,
        traceparent,
        environment,
    } = common;

    let mut labels = BTreeMap::new();
    labels.insert(
        "app.kubernetes.io/name".to_string(),
        "space-sandbox".to_string(),
    );
    labels.insert(
        SANDBOX_MANAGED_BY_LABEL.to_string(),
        "space-api".to_string(),
    );
    labels.insert(SANDBOX_ID_ANNOTATION.to_string(), sandbox_id.to_string());
    labels.insert(
        SANDBOX_EXECUTION_GENERATION_ANNOTATION.to_string(),
        execution_generation.to_string(),
    );
    labels.insert(
        SANDBOX_ROUTE_GENERATION_ANNOTATION.to_string(),
        execution_generation.to_string(),
    );
    if let Some(runtime) = runtime {
        labels.insert(
            SANDBOX_OWNER_ID_LABEL.to_string(),
            runtime.user_id.to_string(),
        );
        labels.insert(SANDBOX_ORG_ID_LABEL.to_string(), runtime.org_id.to_string());
        if let Some(client_id) = runtime.client_id {
            labels.insert(
                SANDBOX_CLIENT_ID_LABEL.to_string(),
                client_id.as_str().to_string(),
            );
        }
    }
    if let Some(pool) = pool {
        labels.insert(
            SANDBOX_POOL_CONFIG_ID_KEY.to_string(),
            pool.config_id.to_string(),
        );
        labels.insert(
            SANDBOX_POOL_ROLE_KEY.to_string(),
            SANDBOX_POOL_ROLE_WARM.to_string(),
        );
    }

    let is_gvisor = matches!(
        runtime.and_then(|r| r.runtime_kind),
        Some(RuntimeKind::Gvisor)
    );
    let gvisor_config = if is_gvisor {
        runtime.and_then(|r| r.gvisor)
    } else {
        None
    };
    let active_gpu = runtime.and_then(|r| r.gpu).filter(|gpu| gpu.is_enabled());

    if let Some(gpu) = active_gpu {
        if let Some(queue_name) = gpu
            .kueue_queue_name
            .as_deref()
            .filter(|name| !name.is_empty())
        {
            labels.insert(KUEUE_QUEUE_NAME_LABEL.to_string(), queue_name.to_string());
        }
        if let Some(priority_class) = gpu
            .kueue_priority_class
            .as_deref()
            .filter(|name| !name.is_empty())
        {
            labels.insert(
                KUEUE_PRIORITY_CLASS_LABEL.to_string(),
                priority_class.to_string(),
            );
        }
    }

    let mut node_selector = config.base_node_selector().into_labels();
    if is_gvisor {
        let (key, value) = gvisor_config
            .map(SandboxGvisorPodConfig::effective_ready_node_selector)
            .unwrap_or((
                GVISOR_READY_NODE_SELECTOR_KEY,
                GVISOR_READY_NODE_SELECTOR_VALUE,
            ));
        node_selector
            .entry(key.to_string())
            .or_insert_with(|| value.to_string());
    }
    // Create-time isolation pool pin (OnDemand only): a plain nodeSelector entry
    // on the pool discriminator label. The matching toleration is added below.
    if let Some(node_pool) = node_pool {
        node_selector.insert(
            SANDBOX_PLACEMENT_POOL_LABEL_KEY.to_string(),
            node_pool.as_str().to_string(),
        );
    }

    let mut annotations = BTreeMap::new();
    annotations.insert(SANDBOX_ID_ANNOTATION.to_string(), sandbox_id.to_string());
    annotations.insert(
        SANDBOX_EXECUTION_GENERATION_ANNOTATION.to_string(),
        execution_generation.to_string(),
    );
    if let Some(activation_attempt_id) = activation_attempt_id {
        annotations.insert(
            SANDBOX_ACTIVATION_ATTEMPT_ID_ANNOTATION.to_string(),
            activation_attempt_id.to_string(),
        );
    }
    annotations.insert(
        SANDBOX_ROUTE_GENERATION_ANNOTATION.to_string(),
        execution_generation.to_string(),
    );
    annotations.insert(
        SANDBOX_TEMPLATE_ANNOTATION.to_string(),
        template.to_string(),
    );
    if let Some(checkpoint) = checkpoint {
        annotations.insert(
            SANDBOX_CHECKPOINT_ANNOTATION.to_string(),
            checkpoint.to_string(),
        );
    }
    if let Some(storage_uri) = suspend_restore_storage_uri {
        annotations.insert(
            SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION.to_string(),
            storage_uri.to_string(),
        );
    }
    if let Some(source_node) = suspend_restore_source_node {
        annotations.insert(
            SANDBOX_SUSPEND_RESTORE_SOURCE_NODE_ANNOTATION.to_string(),
            source_node.to_string(),
        );
    }
    if let Some(materialization) = stopped_materialization {
        annotations.insert(
            SANDBOX_STOPPED_MATERIALIZATION_ARTIFACT_ID_ANNOTATION.to_string(),
            materialization.artifact_id.to_string(),
        );
    }
    if let Some(target_env) = cold_boot_target_environment {
        annotations.insert(
            SANDBOX_RESTORE_TARGET_ENVIRONMENT_ANNOTATION.to_string(),
            target_env.to_string(),
        );
    }
    if let Some(upgrade) = runtime_upgrade {
        for (key, value) in [
            (
                SANDBOX_RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION,
                upgrade.operation_id.to_string(),
            ),
            (
                SANDBOX_RUNTIME_UPGRADE_TARGET_ENVIRONMENT_ANNOTATION,
                upgrade.target_environment.to_string(),
            ),
            (
                SANDBOX_RUNTIME_UPGRADE_AUTHORIZATION_ID_ANNOTATION,
                upgrade.authorization_id.to_string(),
            ),
            (
                SANDBOX_RUNTIME_UPGRADE_AUTHORIZATION_REASON_ANNOTATION,
                upgrade.authorization_reason.to_string(),
            ),
            (
                SANDBOX_RUNTIME_UPGRADE_MEMORY_LOSS_ANNOTATION,
                upgrade.memory_loss.to_string(),
            ),
            (
                SANDBOX_RUNTIME_UPGRADE_TARGET_STATE_ANNOTATION,
                upgrade.target_state.to_string(),
            ),
        ] {
            annotations.insert(key.to_string(), value);
        }
        if let Some(artifact_id) = upgrade.checkpoint_local_artifact_id {
            annotations.insert(
                SANDBOX_RUNTIME_UPGRADE_CHECKPOINT_LOCAL_ARTIFACT_ID_ANNOTATION.to_string(),
                artifact_id.to_string(),
            );
        }
    }
    if let Some(fork_disk_restore) = fork_disk_restore {
        annotations.insert(
            SANDBOX_FORK_DISK_RESTORE_ANNOTATION.to_string(),
            serde_json::to_string(&fork_disk_restore)
                .expect("fork disk restore pod context serializes"),
        );
    }
    if let Some(runtime) = runtime {
        annotations.insert(
            SANDBOX_AUTO_LIFECYCLE_ANNOTATION.to_string(),
            runtime.auto_lifecycle_json.to_string(),
        );
        annotations.insert(
            SANDBOX_AUTO_LIFECYCLE_AUTHORITY_ANNOTATION.to_string(),
            runtime.auto_lifecycle_authority.to_string(),
        );
        annotations.insert(
            SANDBOX_NETWORK_POLICY_ANNOTATION.to_string(),
            runtime.network_policy_json.to_string(),
        );
        annotations.insert(
            SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION.to_string(),
            runtime.network_policy_generation.to_string(),
        );
        annotations.insert(
            SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION.to_string(),
            runtime.network_policy_authority.to_string(),
        );
        let sandbox_owner = runtime.sandbox_owner.as_str().to_string();
        annotations.insert(SANDBOX_OWNER_ANNOTATION.to_string(), sandbox_owner.clone());
        annotations.insert(SANDBOX_USER_ANNOTATION.to_string(), sandbox_owner);
        if let Some(vcpu) = runtime.vcpu {
            annotations.insert(SANDBOX_VCPU_ANNOTATION.to_string(), vcpu.to_string());
        }
        if let Some(memory_mib) = runtime.memory_mib {
            annotations.insert(
                SANDBOX_MEMORY_MIB_ANNOTATION.to_string(),
                memory_mib.to_string(),
            );
            if runtime.memory_declared {
                annotations.insert(
                    SANDBOX_MEMORY_DECLARED_ANNOTATION.to_string(),
                    "true".to_string(),
                );
            }
        }
        if let Some(disk_mib) = runtime.disk_mib {
            annotations.insert(
                SANDBOX_DISK_MIB_ANNOTATION.to_string(),
                disk_mib.to_string(),
            );
        }
        annotations.insert(
            SANDBOX_DISK_IO_MAX_OPERATIONS_PER_SEC_ANNOTATION.to_string(),
            runtime.disk_io_limits.max_operations_per_sec().to_string(),
        );
        annotations.insert(
            SANDBOX_DISK_IO_MAX_BANDWIDTH_MIB_PER_SEC_ANNOTATION.to_string(),
            runtime
                .disk_io_limits
                .max_bandwidth_mib_per_sec()
                .to_string(),
        );
        if runtime.volume_encryption {
            annotations.insert(
                SANDBOX_VOLUME_ENCRYPTION_ANNOTATION.to_string(),
                "true".to_string(),
            );
        }
    }
    if let Some(content_hash) = content_hash {
        annotations.insert(
            SANDBOX_CONTENT_HASH_ANNOTATION.to_string(),
            content_hash.to_string(),
        );
    }
    if let Some(traceparent) = traceparent {
        annotations.insert(SANDBOX_TRACEPARENT_ANNOTATION.to_string(), traceparent);
    }
    if let Some(environment) = environment {
        annotations.insert(
            SANDBOX_ENVIRONMENT_ANNOTATION.to_string(),
            environment.reference.to_string(),
        );
        if environment.required {
            annotations.insert(
                SANDBOX_ENVIRONMENT_REQUIRED_ANNOTATION.to_string(),
                ENVIRONMENT_REQUIRED_ANNOTATION_VALUE.to_string(),
            );
        }
    }
    if let Some(pool) = pool {
        let sandbox_owner = ROOT_SANDBOX_OWNER.as_str().to_string();
        annotations.insert(SANDBOX_OWNER_ANNOTATION.to_string(), sandbox_owner.clone());
        annotations.insert(SANDBOX_USER_ANNOTATION.to_string(), sandbox_owner);
        annotations.insert(
            SANDBOX_AUTO_LIFECYCLE_ANNOTATION.to_string(),
            "{}".to_string(),
        );
        annotations.insert(
            SANDBOX_AUTO_LIFECYCLE_AUTHORITY_ANNOTATION.to_string(),
            PolicyAuthority::Cluster.to_string(),
        );
        annotations.insert(
            SANDBOX_POOL_SLOT_ID_KEY.to_string(),
            pool.slot_id.to_string(),
        );
        annotations.insert(
            SANDBOX_POOL_CONFIG_ID_KEY.to_string(),
            pool.config_id.to_string(),
        );
        annotations.insert(
            SANDBOX_VCPU_ANNOTATION.to_string(),
            pool.vcpu.get().get().to_string(),
        );
        annotations.insert(
            SANDBOX_MEMORY_MIB_ANNOTATION.to_string(),
            pool.memory.as_mib_floor().to_string(),
        );
        if let Some(disk_mib) = pool.disk_mib {
            annotations.insert(
                SANDBOX_DISK_MIB_ANNOTATION.to_string(),
                disk_mib.to_string(),
            );
        }
        annotations.insert(
            SANDBOX_DISK_IO_MAX_OPERATIONS_PER_SEC_ANNOTATION.to_string(),
            pool.disk_io_limits.max_operations_per_sec().to_string(),
        );
        annotations.insert(
            SANDBOX_DISK_IO_MAX_BANDWIDTH_MIB_PER_SEC_ANNOTATION.to_string(),
            pool.disk_io_limits.max_bandwidth_mib_per_sec().to_string(),
        );
    }

    // SPACE_INTERNAL_TOKEN / SPACE_INTERNAL_CONTROL_TOKEN are deliberately
    // NOT injected into the sandbox pod env. The container declared here is
    // `pause:3.10` (or a default), but `runtimeClassName: space` causes
    // containerd-shim-space-v2 to replace it with a Firecracker microVM whose
    // kernel + userspace do not inherit the K8s container env. No consumer of
    // these bearers runs inside the sandbox pod — verified empirically and via
    // grep across `crates/` and `shim/`. Filtering user-supplied env vars by
    // these names is kept as defense-in-depth so a workload cannot accidentally
    // (or intentionally) shadow them in the pod-spec metadata.
    let env_vars: Vec<EnvVar> = env
        .iter()
        .filter_map(|(name, value)| {
            if name == DEFAULT_SANDBOX_INTERNAL_TOKEN_KEY
                || name == DEFAULT_SANDBOX_INTERNAL_CONTROL_TOKEN_KEY
            {
                return None;
            }
            Some(EnvVar {
                name: name.clone(),
                value: Some(value.clone()),
                ..Default::default()
            })
        })
        .collect();

    if cold_create {
        use base64::Engine as _;
        // Reuse exactly the filtered plaintext env already destined for this pod.
        // Encrypted fields remain on their existing credential-manager path.
        let mut wire = Vec::new();
        for entry in &env_vars {
            wire.extend_from_slice(entry.name.as_bytes());
            wire.push(b'=');
            wire.extend_from_slice(entry.value.as_deref().expect("literal pod env").as_bytes());
            wire.push(0);
        }
        annotations.insert(
            SANDBOX_PROCESS_ENV_ANNOTATION.to_string(),
            base64::engine::general_purpose::STANDARD.encode(wire),
        );
    }

    // A placement belongs to exactly one org, and this pod has exactly one
    // trusted org identity (`runtime.org_id`, from the sandbox row). If they
    // disagree — or the pod has no org at all, which is every pooled pod — the
    // candidate set was computed for someone else and none of it can be trusted
    // for this pod: not the dedicated groups, and not the shared ones either,
    // since "shared" is only shared among orgs a caller was allowed to include.
    // So the check is on the placement's org rather than on whether it happens
    // to carry dedicated capacity: an all-shared candidate set derived for the
    // wrong org would otherwise render a perfectly satisfiable boundary and
    // schedule the sandbox onto a pool it was never cleared for.
    //
    // One arm is deliberately narrower than that: an *org-less* pod — every
    // pooled pod — carrying a set resolved for some org is judged on whether
    // that set targets dedicated capacity, because shared capacity is where a
    // warm pod belongs and it has no org of its own to disagree. See the arms
    // below, which spell out all four combinations; a placement may now carry
    // no org at all, which is the pooled shape resolved for the pooled subject.
    //
    // On a mismatch the rendered boundary becomes `In (C)` AND `NotIn (C)` (at
    // the rendering site below) — two conjuncts in one term, satisfiable by no
    // node — so no node admits the pod. Which way it fails depends on how it
    // was placed: a scheduler-placed pod stays Unschedulable, while a pod
    // pre-bound via `spec.nodeName` is rejected by kubelet at admission with
    // `reason: NodeAffinity`. Either way it never runs on capacity it was not
    // cleared for, which is the property being bought. Withholding the dedicated toleration alone would not be
    // fail-closed: the group label and the dedicated taint are two independent
    // control-plane writes, so a node whose label landed while its taint write
    // is still retrying would admit the pod, collapsing the
    // taint-excludes/affinity-attracts pair to a single control in exactly the
    // case we would be calling safe.
    let pod_org = runtime.map(|runtime| runtime.org_id);
    let placement_org = node_group_placement.map(NodeGroupPlacement::caller_org);
    // The candidate set is derived from an (org, template) pair, so both halves
    // must match the pod being rendered. Checking only the org would leave a pod
    // built with a *different* template than the placement was resolved for — a
    // generic template's set, which legally includes shared groups, reused for
    // an org-specific one — and the boundary would then admit shared capacity
    // for a rootfs that must never touch it.
    let template_mismatch =
        node_group_placement.is_some_and(|placement| placement.template().as_str() != template);
    // Both sides are now `Option<OrgId>` — the pod's org is absent for exactly
    // the pods a placement's is: pooled ones. So the common case is one
    // comparison, and only the org-less-pod-with-an-org-placement case needs a
    // rule of its own.
    let org_mismatch = template_mismatch
        || match (placement_org, pod_org) {
            // No placement at all: nothing to disagree with.
            (None, _) => false,
            // An org-less placement on an org-less pod agrees; on an
            // org-owned pod it does not — a set resolved without an org
            // identity was not resolved for that sandbox, even though (being
            // generic-only) it is narrower than what that org would have got.
            (Some(None), pod_org) => pod_org.is_some(),
            // A pod with no org of its own — every pooled pod — carrying a set
            // resolved *for* an org. Shared capacity is still fine for it (there
            // is no org to disagree with, and a warm pod belongs on the shared
            // pool), so the boundary applies as written. What it must never take
            // is *dedicated* capacity: a generic warm pod parked on reserved
            // hardware could later be claimed by an unrelated org.
            (Some(Some(_)), None) => {
                node_group_placement.is_some_and(NodeGroupPlacement::targets_dedicated_capacity)
            }
            (Some(Some(placement_org)), Some(pod_org)) => placement_org != pod_org,
        };
    if org_mismatch {
        tracing::error!(
            sandbox_id = %sandbox_id,
            ?placement_org,
            ?pod_org,
            placement_template = ?node_group_placement.map(NodeGroupPlacement::template),
            pod_template = template,
            template_mismatch,
            "node-group placement does not match the pod it is rendering; rendering an \
             unsatisfiable node-group boundary so no node admits the pod (Unschedulable if \
             scheduler-placed, rejected by kubelet with reason NodeAffinity if pre-bound) \
             rather than letting it onto capacity it was not cleared for"
        );
    }
    let dedicated_allowed = !org_mismatch
        && node_group_placement.is_some_and(NodeGroupPlacement::targets_dedicated_capacity);
    let mut toleration_list: Vec<Toleration> = extra_tolerations
        .iter()
        .map(PodToleration::to_k8s_toleration)
        .collect();
    // The pool taint toleration pairs with the nodeSelector entry above so a
    // placed pod can schedule onto the pool's `NoSchedule`-tainted nodes.
    // Operator `Exists` tolerates the taint regardless of its value.
    if node_pool.is_some() {
        toleration_list.push(Toleration {
            key: Some(SANDBOX_PLACEMENT_POOL_LABEL_KEY.to_string()),
            operator: Some("Exists".to_string()),
            effect: Some("NoSchedule".to_string()),
            ..Default::default()
        });
    }
    // Dedicated node-group taint toleration: emitted only when the placement
    // targets the caller's own dedicated groups AND that org matches the pod's
    // trusted runtime identity. Withholding it keeps a sandbox without a
    // dedicated target off reserved hardware only where the scheduler is doing
    // the placing — `NoSchedule` is scheduler-evaluated, so a pre-bound pod
    // ignores the taint entirely and the required boundary is its only fence.
    if dedicated_allowed
        && let Some(toleration) =
            node_group_placement.and_then(NodeGroupPlacement::dedicated_toleration)
    {
        toleration_list.push(toleration.to_k8s_toleration());
    }
    let tolerations: Option<Vec<Toleration>> =
        (!toleration_list.is_empty()).then_some(toleration_list);
    // A restore that knows its source node renders the source pin one of
    // three ways. Legacy (flag off): a weight-100 preferred affinity term
    // only. Source-aware with a shortlist: required ORed `matchFields:
    // metadata.name` terms for source + fallbacks, PLUS the weight-100
    // preferred source term — the scheduler filters within the shortlist and
    // the preference lands the pod on the source whenever it is feasible,
    // falling to a fallback in the same pass otherwise. Source-aware without
    // a shortlist (cold node cache): a bare required source pin, no
    // preference — the in-request watch handles the Unschedulable case.
    // `preferred_node_name` is not filtered for emptiness here, deliberately:
    // the match below reads it to decide whether to emit the required shortlist
    // at all, so dropping an empty value would widen a required constraint to
    // the whole fleet. Emptiness is instead checked where it matters, on the
    // dedicated-preference gate further down.
    let (required_source_node_names, preferred_source_node_name): (Vec<String>, Option<&str>) =
        if config.restore_source_node_hard_pin {
            match preferred_node_name {
                Some(source) if restore_node_shortlist.len() > 1 => {
                    (restore_node_shortlist, Some(source))
                }
                Some(source) => (vec![source.to_string()], None),
                None => (Vec::new(), None),
            }
        } else {
            (Vec::new(), preferred_node_name)
        };
    // Scoring terms are suppressed for every pinned shape. For `spec.nodeName`
    // (direct) and a bare required pin they are dead weight (one candidate).
    // For a shortlist they would *compete with the source preference inside
    // the NodeAffinity score*: preferred weights are capped at 100 by
    // Kubernetes validation, so a fallback matching template-cache (50) +
    // best ssd tier (50) would tie the source's weight-100 term and let the
    // resource-scoring plugins pick a fallback over a feasible source — the
    // exact off-source placement this feature removes. With them suppressed
    // the source is the only NodeAffinity preference (fallbacks score 0
    // there) and fallback choice falls to the scheduler's resource plugins;
    // the hard ssd-placement-block still excludes unsafe nodes.
    // A direct `spec.nodeName` assignment is preserved even when a node-group
    // placement is present. `nodeName` bypasses kube-scheduler, so the required
    // affinity below is evaluated only by kubelet admission (terminally — see
    // the rendering site) and the `NoSchedule` taint not at all. The caller is
    // therefore the enforcement point that keeps a legal restore working, not
    // this renderer. Callers that pass both a `direct_node_name` and a placement
    // MUST first resolve the source node's live
    // `node-restriction.kubernetes.io/space-node-group` label (the Node object,
    // not the mirrored `nodes.node_group_id` column, which lags a reassignment)
    // set. What to do then depends on the restore: with a portable snapshot,
    // pass `direct_node_name: None` and let kube-scheduler place the pod inside
    // the set. **Without one — the local-only case that sets this field in the
    // first place — dropping the pin is not enough**: the pod would schedule
    // onto a legal node that has neither the local suspend bytes nor a storage
    // URI, so the restore breaks after consuming a network slot. Suspend to S3
    // first, then restore under the boundary.
    //
    // Converting the pin here instead was tried and reverted: a local-only
    // restore has no portable snapshot, so unconditional scheduler filtering
    // subjects the resume to cordons and unrelated taints and strands a sandbox
    // with nowhere else to go — while buying no isolation, since the memory and
    // disk are already on that node. A source that has left the org's legal set
    // is a migration problem (evict with a portable snapshot, then re-place),
    // and this renderer has no cluster reads with which to tell the two cases
    // apart.
    let single_target_node = direct_node_name.is_some() || !required_source_node_names.is_empty();
    // A pod that requires its environment prefers a node holding the build
    // in that environment's partition: a release's twin shares its digest, so
    // the partition-less label would also match a node holding only the
    // original. Other pods take any partition's build, as before twins; a
    // shadowed pod records its environment but places exactly as off.
    let preferred_template_label = if prefer_template_cache && !single_target_node {
        content_hash.map(|content_hash| {
            template_presence_label_key_for(
                template,
                content_hash,
                environment
                    .filter(|environment| environment.required)
                    .map(|environment| environment.reference),
            )
        })
    } else {
        None
    };

    let runtime_class_name = if is_gvisor {
        gvisor_config
            .map(SandboxGvisorPodConfig::effective_runtime_class_name)
            .unwrap_or(DEFAULT_GVISOR_SANDBOX_RUNTIME_CLASS)
    } else {
        config.runtime_class_name
    };
    let active_deadline_seconds = active_gpu
        .and_then(|gpu| gpu.active_deadline_seconds)
        .filter(|&secs| secs > 0);

    let gvisor_bootstrap = gvisor_config
        .and_then(|cfg| cfg.bootstrap.as_ref())
        .filter(|bootstrap| !bootstrap.spaced_init_image.is_empty());

    let (init_containers, volumes, main_command, main_volume_mounts) = if let Some(bootstrap) =
        gvisor_bootstrap
    {
        let init_container = Container {
            name: GVISOR_SPACED_INIT_CONTAINER_NAME.to_string(),
            image: Some(bootstrap.spaced_init_image.clone()),
            image_pull_policy: Some("IfNotPresent".to_string()),
            command: Some(vec![
                "sh".to_string(),
                "-c".to_string(),
                format!(
                    "cp /usr/local/bin/spaced-svc {GVISOR_SPACED_BIN_MOUNT_PATH}/spaced-svc && chmod 0755 {GVISOR_SPACED_BIN_MOUNT_PATH}/spaced-svc"
                ),
            ]),
            volume_mounts: Some(vec![VolumeMount {
                name: GVISOR_SPACED_BIN_VOLUME_NAME.to_string(),
                mount_path: GVISOR_SPACED_BIN_MOUNT_PATH.to_string(),
                ..Default::default()
            }]),
            ..Default::default()
        };
        let volume = Volume {
            name: GVISOR_SPACED_BIN_VOLUME_NAME.to_string(),
            empty_dir: Some(EmptyDirVolumeSource::default()),
            ..Default::default()
        };
        (
            Some(vec![init_container]),
            Some(vec![volume]),
            Some(vec![format!("{GVISOR_SPACED_BIN_MOUNT_PATH}/spaced-svc")]),
            Some(vec![VolumeMount {
                name: GVISOR_SPACED_BIN_VOLUME_NAME.to_string(),
                mount_path: GVISOR_SPACED_BIN_MOUNT_PATH.to_string(),
                read_only: Some(true),
                ..Default::default()
            }]),
        )
    } else {
        (None, None, None, None)
    };

    Pod {
        metadata: ObjectMeta {
            name: Some(pod_name.to_string()),
            namespace: Some(config.namespace.to_string()),
            labels: Some(labels),
            annotations: Some(annotations),
            ..Default::default()
        },
        spec: Some(PodSpec {
            active_deadline_seconds,
            automount_service_account_token: Some(false),
            runtime_class_name: Some(runtime_class_name.to_string()),
            restart_policy: Some("Never".to_string()),
            termination_grace_period_seconds: Some(10),
            node_selector: Some(node_selector),
            node_name: direct_node_name.map(str::to_string),
            affinity: sandbox_node_affinity(SandboxNodeAffinityInput {
                required_source_node_names: &required_source_node_names,
                excluded_node_names: stopped_materialization.map_or(&[][..], |materialization| {
                    materialization.excluded_node_names
                }),
                preferred_source_node_name,
                preferred_template_label: preferred_template_label.as_deref(),
                preferred_template_weight: template_cache_preference_weight,
                extra_required_label: extra_required_affinity,
                allowed_host_cpus,
                // Rendered unconditionally, including for a pre-bound
                // (`spec.nodeName`) pod. kube-scheduler is skipped there, but
                // kubelet's own admission re-evaluates `spec.nodeSelector` and
                // `requiredDuringSchedulingIgnoredDuringExecution` against the
                // node it is bound to and rejects the pod (`reason:
                // NodeAffinity`) on a mismatch — the same path this pod's
                // worker `nodeSelector` already depends on. So the boundary is a
                // real backstop exactly where the scheduler cannot help. Note
                // the asymmetry with the dedicated toleration above:
                // `NoSchedule` is scheduler-only, so *that* is the conjunct a
                // pre-bound pod renders inertly.
                //
                // A kubelet rejection here is **terminal, not a re-drive**: the
                // restore path's cross-node recovery keys off
                // `SchedulingOutcome::Unschedulable`, and `scheduling_outcome_of`
                // short-circuits to `Scheduled` for any pod with `spec.nodeName`
                // populated, so the rejected pod fails instead of being replaced
                // cross-node. That is the intended trade for a local-only
                // restore, which has no portable snapshot to re-place from: a
                // sandbox whose source node left the legal set needs migration
                // (suspend to S3, then restore under the boundary), and failing
                // is correct where the alternative is running an org's rootfs on
                // hardware the boundary excludes. Note what the caller must
                // *not* do about it: dropping `direct_node_name` to let the
                // scheduler pick within the set is unavailable, because that
                // field is populated only when there is no storage URI, so any
                // other node has neither the local bytes nor a snapshot to
                // restore from. The caller pre-checks the source node's live
                // label and surfaces a migration-required error before any pod
                // exists, which keeps this backstop the last line rather than
                // the plan.
                required_node_group_expressions: node_group_placement
                    .map(|placement| {
                        let expression = placement.required_match_expression();
                        if org_mismatch {
                            // `In (C)` AND `NotIn (C)` on the same key: two
                            // conjuncts in one term, so no node can satisfy
                            // both, with no invented sentinel value.
                            // Unschedulable when the scheduler places the pod;
                            // a kubelet admission rejection when it is
                            // pre-bound.
                            let mut contradiction = expression.clone();
                            contradiction.operator = "NotIn".to_string();
                            vec![expression, contradiction]
                        } else {
                            vec![expression]
                        }
                    })
                    .unwrap_or_default(),
                required_environment: environment.filter(|environment| environment.required).map(
                    |PodEnvironment { reference, .. }| {
                        environment_labels::environment_requirement(&reference)
                    },
                ),
                // Scoring term, suppressed whenever the pod already has a
                // source-node preference of its own — a hard pin, a shortlist,
                // *or* the legacy soft preference, which is the default
                // (`DEFAULT_SANDBOX_RESTORE_SOURCE_NODE_HARD_PIN` is false).
                // Both cap at the Kubernetes maximum weight of 100, so an
                // unconditional dedicated term ties the source preference and
                // hands the choice to the resource plugins — an off-source
                // restore that pulls the snapshot from S3 for nothing. The
                // toleration above is unaffected: a dedicated source must still
                // be tolerable.
                preferred_dedicated_term: node_group_placement
                    .filter(|_| {
                        dedicated_allowed
                            && !single_target_node
                            // Emptiness is checked here, not upstream on
                            // `preferred_node_name`: filtering it before the
                            // hard-pin match below would drop the entire
                            // required shortlist along with it.
                            && !preferred_source_node_name
                                .is_some_and(|name| !name.is_empty())
                    })
                    .and_then(NodeGroupPlacement::preferred_dedicated_term),
                // Hard disk-safety exclusion. A required source pin still goes
                // through the scheduler, so the pin AND this NotIn term are ANDed:
                // if the source is placement-blocked the pod stays Unschedulable
                // and the create path re-drives it cross-node — dropping the term
                // would instead schedule the restore onto a disk-pressured source.
                // A direct `spec.nodeName` bypasses the scheduler, so this term
                // is skipped there. Note the divergence from the node-group
                // boundary above, which is *not* skipped: kubelet admission
                // evaluates required nodeAffinity, so this exclusion would in
                // fact still bind on a pre-bound pod. Leaving the existing
                // suppression alone is deliberate — flipping it would start
                // failing local-only restores whose source node is
                // disk-pressured, a live behavior change beyond this change's
                // scope. Worth revisiting with the disk-pressure owners.
                ssd_placement_block: config.ssd_headroom_tier_affinity
                    && direct_node_name.is_none(),
                // Warm-pool slots are background pre-warming with no waiting
                // caller: placing one on a node whose local daemons are down
                // burns warming capacity and wedges or breaks adoption. Require
                // `NotIn ["false"]` on pooled pods (unlabeled nodes still pass)
                // while keeping interactive on-demand/restore pods on the soft
                // preference below.
                node_services_ready_block: config.node_services_ready_affinity && is_pooled,
                // Soft headroom scoring. Dead weight when a single node is already
                // the only candidate (direct nodeName or a required source pin).
                ssd_headroom_tier_bias: config.ssd_headroom_tier_affinity && !single_target_node,
                // Soft node-local-service readiness bias, suppressed when the
                // requirement is already enforced as a hard exclusion on pooled
                // pods or when the candidate set is pinned to one node (or to a
                // required shortlist whose scoring must stay owned by the
                // source preference). The API drops not-ready nodes from the
                // restore shortlist instead, so the signal still applies there
                // — as a candidate filter rather than a score.
                node_services_ready_bias: config.node_services_ready_affinity
                    && !is_pooled
                    && !single_target_node,
            }),
            tolerations,
            init_containers,
            containers: vec![Container {
                name: SANDBOX_CONTAINER_NAME.to_string(),
                image: Some(config.sandbox_image.to_string()),
                image_pull_policy: Some("IfNotPresent".to_string()),
                command: main_command,
                env: (!env_vars.is_empty()).then_some(env_vars),
                resources: Some(sandbox_container_resources(
                    active_gpu,
                    config.sandbox_resource_requests.then(|| {
                        requested_sandbox_shape(
                            runtime.as_ref(),
                            pool.as_ref(),
                            config.sandbox_memory_headroom_guest_mib_per_mib,
                        )
                    }),
                )),
                volume_mounts: main_volume_mounts,
                ..Default::default()
            }],
            volumes,
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Resource requirements pinning every sandbox pod to exactly one node-manager
/// network slot, plus equal `nvidia.com/gpu` requests and limits when a GPU
/// sandbox pod spec is enabled and, given a `shape`, its vCPUs and memory.
/// Request and limit are equal (extended resources must be integers and cannot
/// be overcommitted), so kube-scheduler will only place a sandbox pod on a node
/// whose advertised capacity, less the requests of the pods already bound
/// there, still holds it.
fn sandbox_container_resources(
    gpu: Option<&SandboxGpuPodSpec>,
    shape: Option<(u32, u64)>,
) -> ResourceRequirements {
    let mut resources = BTreeMap::from([(
        SANDBOX_NETWORK_SLOTS_RESOURCE.to_string(),
        Quantity("1".to_string()),
    )]);
    if let Some(gpu) = gpu.filter(|gpu| gpu.is_enabled()) {
        resources.insert(
            NVIDIA_GPU_RESOURCE.to_string(),
            Quantity(gpu.gpu_count.to_string()),
        );
    }
    if let Some((vcpu, memory_mib)) = shape {
        resources.insert(
            SANDBOX_VCPU_RESOURCE.to_string(),
            Quantity(vcpu.to_string()),
        );
        resources.insert(
            SANDBOX_MEMORY_MIB_RESOURCE.to_string(),
            Quantity(memory_mib.to_string()),
        );
    }
    ResourceRequirements {
        requests: Some(resources.clone()),
        limits: Some(resources),
        ..Default::default()
    }
}

/// The vCPUs the pod's sandbox runs with and the cgroup memory MiB its guest
/// memory needs: the runtime shape, else the warm-pool slot's, with
/// node-manager's launch default for whatever neither names. Memory is
/// requested in cgroup MiB because that is what node-manager reserves and what
/// the node advertises, so a node never takes pods its bound then refuses.
///
/// The runtime shape is the sandbox row's. A restore or fork of a sandbox
/// whose row has no shape (a fork copies an absent source shape, a
/// desired-state Clear stores none) runs the snapshot's captured shape, which
/// lives in the snapshot's execution metadata rather than the row, so such a
/// pod requests the default and can be over- or under-reserved; node-manager
/// admission still bounds what the node runs.
fn requested_sandbox_shape(
    runtime: Option<&SandboxRuntimePodMetadata<'_>>,
    pool: Option<&SandboxPoolPodMetadata>,
    memory_headroom_guest_mib_per_mib: Option<std::num::NonZeroU64>,
) -> (u32, u64) {
    let vcpu = runtime
        .and_then(|runtime| runtime.vcpu)
        .or_else(|| pool.map(|pool| pool.vcpu.get().get()))
        .unwrap_or(DEFAULT_SANDBOX_POD_REQUEST_VCPU);
    let guest_memory_mib = runtime
        .and_then(|runtime| runtime.memory_mib.map(u64::from))
        .or_else(|| pool.map(|pool| pool.memory.as_mib_floor()))
        .unwrap_or(u64::from(DEFAULT_SANDBOX_POD_REQUEST_MEMORY_MIB));
    let memory_mib = pplx_space_sandbox_model::sandbox_cgroup_memory_mib_for_guest(
        guest_memory_mib,
        memory_headroom_guest_mib_per_mib,
    );
    (vcpu, memory_mib)
}

/// Kubernetes `NodeSelectorTerm.matchFields` key naming the node's own name.
/// A required `metadata.name In [<node>]` term hits kube-scheduler's
/// NodeAffinity PreFilter NodeNames shortcut: exactly that node is evaluated
/// instead of the adaptive `percentageOfNodesToScore` sample.
pub const NODE_NAME_MATCH_FIELD: &str = "metadata.name";

/// `matchFields` requirement pinning a term to a single node by name.
fn node_name_in(node_name: &str) -> NodeSelectorRequirement {
    NodeSelectorRequirement {
        key: NODE_NAME_MATCH_FIELD.to_string(),
        operator: "In".to_string(),
        values: Some(vec![node_name.to_string()]),
    }
}

/// `matchFields` requirement keeping a term off a single node by name.
/// Kubernetes validation allows one value per `metadata.name` requirement, so
/// excluding several nodes takes one of these each, ANDed within the term.
fn node_name_not_in(node_name: &str) -> NodeSelectorRequirement {
    NodeSelectorRequirement {
        key: NODE_NAME_MATCH_FIELD.to_string(),
        operator: "NotIn".to_string(),
        values: Some(vec![node_name.to_string()]),
    }
}

/// Every input to a sandbox pod's `spec.affinity.nodeAffinity`. Grouped into a
/// struct so each of the required/preferred terms is named at the call site
/// rather than being one of a run of positional booleans.
struct SandboxNodeAffinityInput<'a> {
    required_source_node_names: &'a [String],
    /// Nodes every required term excludes by name; see
    /// [`StoppedMaterialization::excluded_node_names`].
    excluded_node_names: &'a [String],
    preferred_source_node_name: Option<&'a str>,
    preferred_template_label: Option<&'a str>,
    preferred_template_weight: i32,
    extra_required_label: Option<(&'a str, &'a str)>,
    allowed_host_cpus: &'a [pplx_space_host_cpu::HostCpu],
    required_node_group_expressions: Vec<NodeSelectorRequirement>,
    /// The bound environment's node label, required in every term.
    required_environment: Option<NodeSelectorRequirement>,
    preferred_dedicated_term: Option<PreferredSchedulingTerm>,
    ssd_placement_block: bool,
    node_services_ready_block: bool,
    ssd_headroom_tier_bias: bool,
    node_services_ready_bias: bool,
}

fn sandbox_node_affinity(input: SandboxNodeAffinityInput<'_>) -> Option<Affinity> {
    let SandboxNodeAffinityInput {
        required_source_node_names,
        excluded_node_names,
        preferred_source_node_name,
        preferred_template_label,
        preferred_template_weight,
        extra_required_label,
        allowed_host_cpus,
        required_node_group_expressions,
        required_environment,
        preferred_dedicated_term,
        ssd_placement_block,
        node_services_ready_block,
        ssd_headroom_tier_bias,
        node_services_ready_bias,
    } = input;
    let required_source_node_names: Vec<&String> = required_source_node_names
        .iter()
        .filter(|value| !value.is_empty())
        .collect();
    let excluded_node_fields: Vec<NodeSelectorRequirement> = excluded_node_names
        .iter()
        .filter(|value| !value.is_empty())
        .map(|node_name| node_name_not_in(node_name))
        .collect();
    let preferred_source_node_name = preferred_source_node_name.filter(|value| !value.is_empty());
    let preferred_template_label = preferred_template_label.filter(|value| !value.is_empty());
    let extra_required_label =
        extra_required_label.filter(|(key, value)| !key.is_empty() && !value.is_empty());
    if required_source_node_names.is_empty()
        && excluded_node_fields.is_empty()
        && preferred_source_node_name.is_none()
        && preferred_template_label.is_none()
        && extra_required_label.is_none()
        && allowed_host_cpus.is_empty()
        && required_node_group_expressions.is_empty()
        && required_environment.is_none()
        && preferred_dedicated_term.is_none()
        && !ssd_placement_block
        && !node_services_ready_block
        && !ssd_headroom_tier_bias
        && !node_services_ready_bias
    {
        return None;
    }

    // Required node selectors are ANDed within a single term and ORed across
    // terms. The hard placement-block exclusion, the node-group boundary, the
    // restore's capture host CPU, and any caller-supplied required label sit
    // together so a pod must satisfy
    // all of them; every ORed shortlist term repeats the shared expressions,
    // so a drain-cohort pin or a source pin can never let a pod escape the
    // node-group boundary (or vice versa). `NotIn` is also satisfied by nodes
    // that lack the block label, so unlabeled / older-node-ctl workers stay
    // eligible. The hard exclusion is independent of the soft tier bias: a
    // source-pinned pod suppresses the scoring terms but must keep the
    // exclusion so a placement-blocked source leaves it Unschedulable for the
    // create-path re-drive instead of overloading that node.
    let mut match_expressions: Vec<NodeSelectorRequirement> = Vec::new();
    if let Some((label_key, label_value)) = extra_required_label {
        match_expressions.push(NodeSelectorRequirement {
            key: label_key.to_string(),
            operator: "In".to_string(),
            values: Some(vec![label_value.to_string()]),
        });
    }
    match_expressions.extend(required_node_group_expressions);
    match_expressions.extend(required_environment);
    if ssd_placement_block {
        match_expressions.push(NodeSelectorRequirement {
            key: SSD_PLACEMENT_BLOCKED_LABEL.to_string(),
            operator: "NotIn".to_string(),
            values: Some(vec![SSD_PLACEMENT_BLOCKED_VALUE.to_string()]),
        });
    }
    if node_services_ready_block {
        match_expressions.push(node_services_ready_requirement());
    }
    // Pair each term into `HOST_CPU_LABEL In allowed` OR `DoesNotExist` so
    // unlabeled nodes stay eligible while incompatible CPUs — including newly
    // joining unseen CPUs while a pod waits — are rejected.
    let expression_variants = if allowed_host_cpus.is_empty() {
        vec![match_expressions]
    } else {
        let mut compatible = match_expressions.clone();
        compatible.push(NodeSelectorRequirement {
            key: HOST_CPU_LABEL.to_string(),
            operator: "In".to_string(),
            values: Some(
                allowed_host_cpus
                    .iter()
                    .map(|cpu| cpu.as_str().to_string())
                    .collect(),
            ),
        });
        let mut unlabeled = match_expressions;
        unlabeled.push(NodeSelectorRequirement {
            key: HOST_CPU_LABEL.to_string(),
            operator: "DoesNotExist".to_string(),
            values: None,
        });
        vec![compatible, unlabeled]
    };
    // Required source-node pin / shortlist. Kubernetes validation restricts a
    // `matchFields: metadata.name` requirement to a single value, so a
    // multi-node shortlist renders as one ORed term per node (two when
    // `allowed_host_cpus` is non-empty) — each repeating the shared hard
    // exclusions (terms OR, their contents AND).
    // kube-scheduler's NodeAffinity PreFilter unions the names across terms,
    // so only the listed nodes are evaluated regardless of the adaptive
    // `percentageOfNodesToScore` sample. A node that is full/blocked/gone
    // simply fails filtering; if every listed node fails, the pod is left
    // `Unschedulable`, which the API restore path observes and re-drives
    // cross-node in the same request.
    // Excluded nodes repeat in every term for the same reason the shared
    // expressions do: terms OR, so an exclusion missing from one term would
    // let the pod land on the node through it.
    let node_selector_terms: Vec<NodeSelectorTerm> = if required_source_node_names.is_empty() {
        expression_variants
            .into_iter()
            .map(|expressions| NodeSelectorTerm {
                match_expressions: (!expressions.is_empty()).then_some(expressions),
                match_fields: (!excluded_node_fields.is_empty())
                    .then(|| excluded_node_fields.clone()),
            })
            .collect()
    } else {
        required_source_node_names
            .iter()
            .flat_map(|node_name| {
                let match_fields = Some(
                    std::iter::once(node_name_in(node_name))
                        .chain(excluded_node_fields.iter().cloned())
                        .collect(),
                );
                expression_variants
                    .iter()
                    .map(move |expressions| NodeSelectorTerm {
                        match_expressions: (!expressions.is_empty()).then(|| expressions.clone()),
                        match_fields: match_fields.clone(),
                    })
            })
            .collect()
    };
    let required_during_scheduling_ignored_during_execution = node_selector_terms
        .iter()
        .any(|term| term.match_expressions.is_some() || term.match_fields.is_some())
        .then_some(NodeSelector {
            node_selector_terms,
        });

    let preferred_during_scheduling_ignored_during_execution = {
        let mut preferred = Vec::new();
        if let Some(node_name) = preferred_source_node_name {
            preferred.push(PreferredSchedulingTerm {
                weight: RESTORE_SOURCE_NODE_PREFERENCE_WEIGHT,
                preference: NodeSelectorTerm {
                    match_fields: Some(vec![node_name_in(node_name)]),
                    ..Default::default()
                },
            });
        }
        if let Some(label) = preferred_template_label {
            // The template-cache preference is conditioned on service readiness
            // when that bias is on (requirements within one term are ANDed), so
            // a cached-but-rolling node scores nothing here. Both weights cap at
            // the Kubernetes maximum of 100, so leaving them independent would
            // let cache-on-a-rolling-node *tie* readiness-on-an-uncached-node
            // and hand the choice to the remaining scoring plugins — the exact
            // daemon wait this bias exists to avoid. Gating instead of
            // re-weighting keeps readiness strictly dominant: the weakest
            // serviced node still scores the readiness term (100) while the
            // strongest rolling node can only reach the disk-tier weight (50).
            // The cost is narrow and intentional: while a node is rolling its
            // cache locality is ignored — and node-ctl, which drives template
            // pulls, is down there anyway.
            let mut match_expressions = vec![NodeSelectorRequirement {
                key: label.to_string(),
                operator: "In".to_string(),
                values: Some(vec![TEMPLATE_PRESENT_LABEL_VALUE.to_string()]),
            }];
            if node_services_ready_bias {
                match_expressions.push(node_services_ready_requirement());
            }
            preferred.push(PreferredSchedulingTerm {
                weight: preferred_template_weight,
                preference: NodeSelectorTerm {
                    match_expressions: Some(match_expressions),
                    ..Default::default()
                },
            });
        }
        if node_services_ready_bias {
            preferred.push(PreferredSchedulingTerm {
                weight: NODE_SERVICES_READY_PREFERENCE_WEIGHT,
                preference: NodeSelectorTerm {
                    match_expressions: Some(vec![node_services_ready_requirement()]),
                    ..Default::default()
                },
            });
        }
        if let Some(mut term) = preferred_dedicated_term {
            // Gate the dedicated preference on service readiness for exactly
            // the reason the template-cache preference above is gated: both cap
            // at the Kubernetes maximum weight of 100, so an ungated dedicated
            // term lets a *rolling* dedicated node tie a ready one and hand the
            // choice to the remaining scoring plugins — the daemon wait the
            // readiness bias exists to avoid. ANDing the requirement into the
            // term (requirements within one term are ANDed) makes a rolling
            // dedicated node score nothing here instead.
            if node_services_ready_bias {
                term.preference
                    .match_expressions
                    .get_or_insert_with(Vec::new)
                    .push(node_services_ready_requirement());
            }
            preferred.push(term);
        }
        if ssd_headroom_tier_bias {
            preferred.extend(ssd_headroom_tier_preferred_terms());
        }
        (!preferred.is_empty()).then_some(preferred)
    };

    Some(Affinity {
        node_affinity: Some(NodeAffinity {
            required_during_scheduling_ignored_during_execution,
            preferred_during_scheduling_ignored_during_execution,
        }),
        ..Default::default()
    })
}

/// "This node's node-local services are not known to be down" — satisfied by a
/// node labelled ready *and* by an unlabeled one. Shared by the standalone
/// readiness preference and the readiness-gated template-cache preference so
/// the two can never drift apart.
fn node_services_ready_requirement() -> NodeSelectorRequirement {
    NodeSelectorRequirement {
        key: NODE_SERVICES_READY_LABEL.to_string(),
        operator: "NotIn".to_string(),
        values: Some(vec![NODE_SERVICES_NOT_READY_VALUE.to_string()]),
    }
}

const RESTORE_SOURCE_NODE_PREFERENCE_WEIGHT: i32 = 100;
const DEFAULT_TEMPLATE_CACHE_PREFERENCE_WEIGHT: i32 = 100;
const RESTORE_TEMPLATE_CACHE_PREFERENCE_WEIGHT: i32 = 50;

/// Preferred-affinity weight of a node whose node-local service pods are
/// `Ready` ([`NODE_SERVICES_READY_LABEL`]).
///
/// The Kubernetes maximum, matching the strongest existing preference
/// (template-cache locality). A node mid-DaemonSet-restart costs a create the
/// full daemon-restart wait — seconds, versus the fraction of a second a
/// template-cache miss costs on a node that is otherwise healthy — and the
/// cache is not even usable while node-ctl (which drives template pulls) is
/// down. Weighting it below the cache term would let a cached-but-rolling node
/// keep winning, which is the placement this bias exists to stop.
const NODE_SERVICES_READY_PREFERENCE_WEIGHT: i32 = 100;

/// Preferred-affinity weight of a healthy node ([`SsdHeadroomTier::MAX`]).
/// Capped below the weight-100 source-node and default template-cache
/// preferences so disk headroom cannot outrank those strong locality signals.
/// Restore template-cache affinity intentionally shares this weight because it
/// is only a secondary hint below source-node locality.
const SSD_HEADROOM_HEALTHY_WEIGHT: i32 = 50;

/// Top of the `0..=10` headroom scale some workers carry during a mixed-version
/// rollout, when sandbox pod specs are rendered before every node-ctl DaemonSet
/// has caught up: an older node-ctl encodes headroom on a finer free-space
/// scale (`⌊free × 10⌋`) instead of the `0..=3` usage tiers. The healthy term
/// keeps matching those workers' healthy values (`MAX..=LEGACY_DECILE_MAX`) so a
/// near-empty node carrying an old `4`–`10` label keeps the healthy weight
/// instead of matching no term, dropping to zero, and inverting the bias toward
/// fuller nodes.
///
/// The range starts at `MAX` (`3`), not at every value that is healthy on the
/// finer scale, because `"2"` collides: on the finer scale `"2"` is
/// `free ∈ [0.20, 0.30)` (usage 70–80%, healthy), but the `0..=3` scale writes
/// `"2"` for a *filling* 80–90%-full node. A label value alone can't say which
/// scale produced it, so matching `"2"` in the healthy term would *permanently*
/// over-weight genuinely-filling nodes — worse than the alternative, where a
/// not-yet-relabeled `"2"` worker is transiently under-weighted (it scores the
/// tier-2 weight, still above every fuller node) for the one reconcile tick
/// until node-ctl relabels it to `"3"`. `"3"` is healthy on both scales, so it
/// is the safe lower bound.
///
/// Inert once every node carries the `0..=3` usage label; remove once no worker
/// can still be on the older node-ctl.
const SSD_HEADROOM_LEGACY_DECILE_MAX: u8 = 10;

/// Preferred-affinity weight for a node at the given headroom tier.
///
/// A convex ramp `healthy × (tier / max)²`: the single healthy tier scores the
/// full [`SSD_HEADROOM_HEALTHY_WEIGHT`], and the weight falls away steeply as a
/// node fills toward the disk gate, so among sub-healthy nodes the scheduler
/// still prefers the least-full one and the near-full tier (`0`) scores nothing
/// at all. "Flat across healthy, steep near the gate."
fn ssd_headroom_tier_weight(tier: u8) -> i32 {
    let max = i32::from(SsdHeadroomTier::MAX.as_u8());
    let tier = i32::from(tier);
    (SSD_HEADROOM_HEALTHY_WEIGHT * tier * tier) / (max * max)
}

/// One preferred scheduling term per headroom tier that carries a non-zero
/// weight (`1..=MAX`), each matching nodes whose [`SSD_HEADROOM_TIER_LABEL`]
/// equals that tier. A node matches exactly one term (its current tier); the
/// near-full tier `0` and unlabeled nodes match none and score 0. Because the
/// whole healthy range collapses into the single top tier, every healthy node
/// ties on the placement score and kube-scheduler spreads new sandboxes across
/// them via its own tie-break/topology rather than piling onto the emptiest.
///
/// The healthy term additionally matches the legacy decile values
/// `MAX..=`[`SSD_HEADROOM_LEGACY_DECILE_MAX`] for rollout safety — see that
/// constant for why the range starts at `MAX` (the `"2"` value collides between
/// schemes) and why the danger terms need no such compatibility.
fn ssd_headroom_tier_preferred_terms() -> impl Iterator<Item = PreferredSchedulingTerm> {
    (1..=SsdHeadroomTier::MAX.as_u8()).filter_map(|tier| {
        let weight = ssd_headroom_tier_weight(tier);
        if weight == 0 {
            return None;
        }
        let values: Vec<String> = if tier == SsdHeadroomTier::MAX.as_u8() {
            (tier..=SSD_HEADROOM_LEGACY_DECILE_MAX)
                .map(|value| value.to_string())
                .collect()
        } else {
            vec![tier.to_string()]
        };
        Some(PreferredSchedulingTerm {
            weight,
            preference: NodeSelectorTerm {
                match_expressions: Some(vec![NodeSelectorRequirement {
                    key: SSD_HEADROOM_TIER_LABEL.to_string(),
                    operator: "In".to_string(),
                    values: Some(values),
                }]),
                ..Default::default()
            },
        })
    })
}

fn digest_prefix(value: &str) -> String {
    let digest = Sha256::digest(value.as_bytes());
    let mut out = String::with_capacity(24);
    for byte in digest.iter().take(12) {
        write!(&mut out, "{byte:02x}").expect("writing to String cannot fail");
    }
    out
}

fn slug(value: &str, max_len: usize) -> String {
    let mut out = String::new();
    let mut last_dash = false;
    for ch in value.chars() {
        let next = if ch.is_ascii_alphanumeric() {
            ch.to_ascii_lowercase()
        } else {
            '-'
        };
        if next == '-' {
            if out.is_empty() || last_dash {
                continue;
            }
            last_dash = true;
        } else {
            last_dash = false;
        }
        out.push(next);
        if out.len() >= max_len {
            break;
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    if out.is_empty() { "x".to_string() } else { out }
}

/// Node label key indicating one exact ready local template build exists.
pub fn template_build_presence_label_key(template: &str, content_hash: &str) -> String {
    presence_label_key(template, &format!("{template}\0{content_hash}"))
}

/// A presence label key: the shared prefix, the template's slug and a digest
/// of `identity`. Every presence key has this shape, which
/// [`is_template_presence_metadata_key`] relies on.
fn presence_label_key(template: &str, identity: &str) -> String {
    format!(
        "{TEMPLATE_LABEL_DOMAIN}/{TEMPLATE_BUILD_LABEL_NAME_PREFIX}-{}-{}",
        slug(template, 18),
        digest_prefix(identity)
    )
}

/// Node label key indicating one exact ready local template build exists in
/// one node cache `partition`. It's written next to
/// [`template_build_presence_label_key`], which doesn't tell a release from
/// its twins: a twin has the same template and content hash and is cached in
/// the partition of its own environment. It has the same shape and prefix as
/// that key, so [`is_template_presence_metadata_key`] covers it and a
/// publisher that doesn't write it removes it as stale. The digest input adds
/// the partition's key, so it never equals the partition-less key, the
/// legacy partition included.
pub fn template_partition_presence_label_key(
    template: &str,
    content_hash: &str,
    partition: pplx_space_template_model::TemplateCachePartition,
) -> String {
    presence_label_key(
        template,
        &format!("{template}\0{content_hash}\0{}", partition.key()),
    )
}

/// The presence label saying a node holds the build a pod boots: with
/// `required_environment`, the one bound to that environment, in its cache
/// partition ([`template_partition_presence_label_key`]); otherwise the
/// digest in any partition ([`template_build_presence_label_key`]). Pods
/// prefer it, and the warm pool asks nodes lacking it to write that build.
pub fn template_presence_label_key_for(
    template: &str,
    content_hash: &str,
    required_environment: Option<pplx_space_execution_spec::EnvironmentReference>,
) -> String {
    match required_environment {
        Some(environment) => template_partition_presence_label_key(
            template,
            content_hash,
            pplx_space_execution_catalog::catalog::template_cache_partition(Some(environment)),
        ),
        None => template_build_presence_label_key(template, content_hash),
    }
}

pub fn is_template_presence_metadata_key(key: &str) -> bool {
    key.starts_with(TEMPLATE_BUILD_LABEL_KEY_PREFIX)
}

pub fn is_template_presence_label_key(key: &str) -> bool {
    is_template_presence_metadata_key(key)
}

/// Node annotation key requesting that one template reference be materialized
/// on this node.
///
/// The annotation value is a full [`TemplateReference`], for example
/// `seed:latest`, `code-runtime:release-2026-05-03`, or `seed@sha256:...`.
pub fn template_write_annotation_key() -> &'static str {
    TEMPLATE_WRITE_ANNOTATION_KEY
}

pub fn template_write_annotation_key_for(reference: &TemplateReference) -> String {
    format!(
        "{TEMPLATE_WRITE_ANNOTATION_KEY}-{}",
        digest_prefix(&reference.to_string())
    )
}

pub fn is_template_write_annotation_key(key: &str) -> bool {
    // The `template-write-*` prefix is reserved for per-reference pull
    // requests. Do not add unrelated annotation keys under it: node-local
    // controllers will parse every matching annotation as a template write.
    key == TEMPLATE_WRITE_ANNOTATION_KEY || has_keyed_suffix(key, TEMPLATE_WRITE_ANNOTATION_KEY)
}

/// A request that a node hold one exact template build bound to one
/// environment, in that environment's cache partition: a twin of a release, or
/// the release itself when it's bound there. Its annotation value is
/// `<environment> <template>@<digest>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TemplateEnvironmentWrite {
    pub reference: TemplateReference,
    pub environment: pplx_space_execution_spec::EnvironmentReference,
}

impl TemplateEnvironmentWrite {
    /// `None` unless `reference` names an exact digest: the node asks
    /// template-manager for that environment's build of the digest.
    pub fn new(
        reference: TemplateReference,
        environment: pplx_space_execution_spec::EnvironmentReference,
    ) -> Option<Self> {
        reference.artifact_digest().is_some().then_some(Self {
            reference,
            environment,
        })
    }

    pub fn annotation_key(&self) -> String {
        format!(
            "{TEMPLATE_ENVIRONMENT_WRITE_ANNOTATION_KEY}-{}",
            digest_prefix(&self.annotation_value())
        )
    }

    pub fn annotation_value(&self) -> String {
        format!("{} {}", self.environment, self.reference)
    }
}

pub fn is_template_environment_write_annotation_key(key: &str) -> bool {
    has_keyed_suffix(key, TEMPLATE_ENVIRONMENT_WRITE_ANNOTATION_KEY)
}

/// Whether `key` is `<prefix>-<something>`.
fn has_keyed_suffix(key: &str, prefix: &str) -> bool {
    key.strip_prefix(prefix)
        .is_some_and(|suffix| suffix.starts_with('-') && suffix.len() > 1)
}

pub fn parse_template_environment_write_annotation(
    key: &str,
    value: &str,
) -> Option<TemplateEnvironmentWrite> {
    is_template_environment_write_annotation_key(key).then_some(())?;
    let (environment, reference) = value.trim().split_once(' ')?;
    TemplateEnvironmentWrite::new(
        TemplateReference::from_str(reference.trim()).ok()?,
        environment.parse().ok()?,
    )
}

pub fn parse_template_write_annotation(key: &str, value: &str) -> Option<TemplateReference> {
    is_template_write_annotation_key(key).then_some(())?;
    let value = value.trim();
    (value.contains(':') || value.contains('@')).then_some(())?;
    TemplateReference::from_str(value).ok()
}

#[cfg(test)]
mod tests;
