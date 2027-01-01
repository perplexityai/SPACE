//! Slim, typed view of a sandbox pod: the only shape the sandbox-pod reflector
//! caches and the only shape the uncached sandbox-pod reads return.
//!
//! Every process that runs the Kubernetes substrate holds one cached entry per
//! sandbox pod, so the cache's memory floor grows with cluster size, not
//! request load. A full `Pod` carries `managedFields`, the user's process env
//! (twice: container env plus the process-env annotation), probes, volumes,
//! tolerations and dozens of annotations nothing here reads. The view keeps
//! only what a consumer reads, and the compiler enforces that read set: a new
//! consumer that needs another field has to add it here, where the conversion
//! keeps it. Facts derived from the spec or conditions (the slot request, the
//! source pin, readiness, the scheduler's verdict) are computed once at
//! conversion rather than kept as raw lists.
//!
//! Annotations and labels are retained by [`SandboxPodKey`], a closed set. A
//! lookup takes a key, so reading a key outside the set doesn't compile, and
//! every key in the set is kept by construction.

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, PoisonError, RwLock},
    time::Duration,
};

use super::{client_live_pods::ClientLivePods, unscheduled_pods::UnscheduledPods};
use k8s_openapi::api::core::v1::{Container, ContainerStatus, NodeSelectorTerm, Pod, PodCondition};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use kube::runtime::{reflector, watcher};
use pplx_space_sandbox_pod::{
    EGRESS_FORWARD_RULES_NODE_LABEL, NODE_NAME_MATCH_FIELD, NODE_SERVICES_NOT_READY_VALUE,
    NODE_SERVICES_READY_LABEL, NVIDIA_GPU_RESOURCE, SANDBOX_CHECKPOINT_ANNOTATION,
    SANDBOX_CLIENT_ID_LABEL, SANDBOX_ENVIRONMENT_ANNOTATION,
    SANDBOX_ENVIRONMENT_REQUIRED_ANNOTATION, SANDBOX_EXECUTION_GENERATION_ANNOTATION,
    SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION, SANDBOX_ID_ANNOTATION,
    SANDBOX_MANAGED_BY_LABEL, SANDBOX_NETWORK_POLICY_ANNOTATION,
    SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION, SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION,
    SANDBOX_NETWORK_SLOTS_RESOURCE, SANDBOX_POOL_CONFIG_ID_KEY, SANDBOX_POOL_ROLE_KEY,
    SANDBOX_POOL_SLOT_ID_KEY, SANDBOX_RUNTIME_UPGRADE_AUTHORIZATION_ID_ANNOTATION,
    SANDBOX_RUNTIME_UPGRADE_AUTHORIZATION_REASON_ANNOTATION,
    SANDBOX_RUNTIME_UPGRADE_CHECKPOINT_LOCAL_ARTIFACT_ID_ANNOTATION,
    SANDBOX_RUNTIME_UPGRADE_MEMORY_LOSS_ANNOTATION,
    SANDBOX_RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION,
    SANDBOX_RUNTIME_UPGRADE_TARGET_ENVIRONMENT_ANNOTATION,
    SANDBOX_RUNTIME_UPGRADE_TARGET_STATE_ANNOTATION,
    SANDBOX_SUSPEND_RESTORE_SOURCE_NODE_ANNOTATION, SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION,
    SANDBOX_TEARDOWN_PROTOCOL_ANNOTATION, SANDBOX_TEMPLATE_NETWORK_POLICY_ANNOTATION,
    SANDBOX_TRACEPARENT_ANNOTATION, is_environment_label_key,
};

/// Declares [`SandboxPodKey`] from one list, so a variant can't exist without
/// its wire key and its place in [`SandboxPodKey::ALL`]: the conversion keeps
/// exactly the keys in `ALL`, so a variant missing from it would silently read
/// as absent.
macro_rules! sandbox_pod_keys {
    ($($variant:ident => $key:expr,)+) => {
        /// The annotation and label keys the view retains. Some keys are
        /// stamped as both an annotation and a same-keyed label, so one
        /// vocabulary covers both; [`SandboxPodView::annotation`] and
        /// [`SandboxPodView::label`] read the two sets separately.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum SandboxPodKey {
            $($variant,)+
        }

        impl SandboxPodKey {
            /// Every key, in declaration order.
            pub const ALL: &[Self] = &[$(Self::$variant,)+];

            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $key,)+
                }
            }
        }
    };
}

sandbox_pod_keys! {
    SandboxId => SANDBOX_ID_ANNOTATION,
    ExecutionGeneration => SANDBOX_EXECUTION_GENERATION_ANNOTATION,
    SuspendRestoreStorageUri => SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION,
    SuspendRestoreSourceNode => SANDBOX_SUSPEND_RESTORE_SOURCE_NODE_ANNOTATION,
    Checkpoint => SANDBOX_CHECKPOINT_ANNOTATION,
    RuntimeUpgradeOperationId => SANDBOX_RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION,
    RuntimeUpgradeTargetState => SANDBOX_RUNTIME_UPGRADE_TARGET_STATE_ANNOTATION,
    RuntimeUpgradeTargetEnvironment => SANDBOX_RUNTIME_UPGRADE_TARGET_ENVIRONMENT_ANNOTATION,
    RuntimeUpgradeAuthorizationId => SANDBOX_RUNTIME_UPGRADE_AUTHORIZATION_ID_ANNOTATION,
    RuntimeUpgradeAuthorizationReason => SANDBOX_RUNTIME_UPGRADE_AUTHORIZATION_REASON_ANNOTATION,
    RuntimeUpgradeMemoryLoss => SANDBOX_RUNTIME_UPGRADE_MEMORY_LOSS_ANNOTATION,
    RuntimeUpgradeCheckpointLocalArtifactId =>
        SANDBOX_RUNTIME_UPGRADE_CHECKPOINT_LOCAL_ARTIFACT_ID_ANNOTATION,
    Traceparent => SANDBOX_TRACEPARENT_ANNOTATION,
    ManagedBy => SANDBOX_MANAGED_BY_LABEL,
    TeardownProtocol => SANDBOX_TEARDOWN_PROTOCOL_ANNOTATION,
    PoolRole => SANDBOX_POOL_ROLE_KEY,
    PoolConfigId => SANDBOX_POOL_CONFIG_ID_KEY,
    PoolSlotId => SANDBOX_POOL_SLOT_ID_KEY,
    Environment => SANDBOX_ENVIRONMENT_ANNOTATION,
    EnvironmentRequired => SANDBOX_ENVIRONMENT_REQUIRED_ANNOTATION,
    ClientId => SANDBOX_CLIENT_ID_LABEL,
}

impl SandboxPodKey {
    /// Restore-only annotations: `build_sandbox_pod` stamps them on restore
    /// pods and never on a fresh create. A remote restore carries the storage
    /// URI; a node-local restore carries the source node and/or checkpoint.
    /// They persist after the restore completes, so a running restored pod
    /// still carries them.
    pub const RESTORE_ANNOTATIONS: [Self; 3] = [
        Self::Checkpoint,
        Self::SuspendRestoreStorageUri,
        Self::SuspendRestoreSourceNode,
    ];

    fn parse(key: &str) -> Option<Self> {
        Self::ALL
            .iter()
            .copied()
            .find(|candidate| candidate.as_str() == key)
    }
}

/// The parts of one container's `state` the consumers read. Kubernetes sets at
/// most one of waiting/running/terminated; the three are kept independently so
/// the view never invents a precedence the source object didn't have.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SandboxContainerState {
    /// The container's `name`.
    pub name: Box<str>,
    /// `state.waiting` is set; carries `state.waiting.reason`.
    pub waiting: Option<SandboxContainerWaiting>,
    /// `state.running` is set.
    pub running: bool,
    /// `state.terminated` is set.
    pub terminated: Option<SandboxContainerTerminated>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxContainerWaiting {
    pub reason: Option<Box<str>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxContainerTerminated {
    pub finished_at: Option<jiff::Timestamp>,
}

/// The container-status lists from `status`. A missing list and an empty list
/// both read as empty.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SandboxContainerStatuses {
    pub containers: Box<[SandboxContainerState]>,
    pub init_containers: Box<[SandboxContainerState]>,
    pub ephemeral_containers: Box<[SandboxContainerState]>,
}

impl SandboxContainerStatuses {
    /// App and init container states, the set kubelet reports as the pod's
    /// own progress.
    pub fn app_and_init(&self) -> impl Iterator<Item = &SandboxContainerState> {
        self.containers.iter().chain(&self.init_containers)
    }

    /// Every container state across app, init and ephemeral containers.
    pub fn all(&self) -> impl Iterator<Item = &SandboxContainerState> {
        self.app_and_init().chain(&self.ephemeral_containers)
    }
}

/// Retained annotations or labels: a handful of entries at most, so a boxed
/// slice searched linearly is far smaller than a map.
type RetainedKeys = Box<[(SandboxPodKey, Box<str>)]>;

const KUEUE_SCHEDULING_GATE_PREFIX: &str = "kueue.x-k8s.io/";

/// The fields of a sandbox `Pod` that SPACE reads. See the module docs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxPodView {
    name: Box<str>,
    namespace: Option<Box<str>>,
    uid: Option<Box<str>>,
    resource_version: Option<Box<str>>,
    creation_timestamp: Option<jiff::Timestamp>,
    deleting: bool,
    has_network_policy_annotations: bool,
    annotations: RetainedKeys,
    labels: RetainedKeys,
    node_name: Option<Box<str>>,
    has_scheduling_gates: bool,
    has_kueue_scheduling_gate: bool,
    requests_gpu: bool,
    required_source_pin: bool,
    required_node_names: Option<Box<[Box<str>]>>,
    requires_environment_label: bool,
    requires_egress_forward_rules_label: bool,
    requires_node_services_ready: bool,
    network_slot_request: u64,
    phase: Option<Box<str>>,
    pod_ip: Option<Box<str>>,
    ready: bool,
    unschedulable_message: Option<Box<str>>,
    preemption_reason: Option<Box<str>>,
    container_statuses: SandboxContainerStatuses,
}

impl SandboxPodView {
    /// `metadata.name`. Every pod the apiserver returns has one; a nameless
    /// object (only possible from a hand-built fixture) reads as `""`.
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn namespace(&self) -> Option<&str> {
        self.namespace.as_deref()
    }

    pub fn uid(&self) -> Option<&str> {
        self.uid.as_deref()
    }

    /// [`Self::uid`] as a [`PodUid`]; `None` without one, or with one that
    /// isn't a valid UID.
    pub fn pod_uid(&self) -> Option<pplx_space_k8s_ids::PodUid> {
        self.uid()
            .and_then(|uid| pplx_space_k8s_ids::PodUid::parse(uid).ok())
    }

    /// Whether the pod renders the runtime upgrade `operation_id`: its
    /// operation annotation names it.
    pub fn carries_runtime_upgrade(&self, operation_id: uuid::Uuid) -> bool {
        self.annotation(SandboxPodKey::RuntimeUpgradeOperationId)
            == Some(operation_id.to_string().as_str())
    }

    pub fn resource_version(&self) -> Option<&str> {
        self.resource_version.as_deref()
    }

    pub fn creation_timestamp(&self) -> Option<jiff::Timestamp> {
        self.creation_timestamp
    }

    /// `metadata.deletionTimestamp` is set: the pod is terminating.
    pub fn is_deleting(&self) -> bool {
        self.deleting
    }

    pub fn annotation(&self, key: SandboxPodKey) -> Option<&str> {
        find_key(&self.annotations, key)
    }

    pub fn has_annotation(&self, key: SandboxPodKey) -> bool {
        self.annotation(key).is_some()
    }

    pub fn has_network_policy_annotations(&self) -> bool {
        self.has_network_policy_annotations
    }

    pub fn label(&self, key: SandboxPodKey) -> Option<&str> {
        find_key(&self.labels, key)
    }

    /// The client id whose activation created this pod, from its
    /// `space.pplx.net/client-id` label; `None` for an unlabeled pod.
    pub fn client_id(&self) -> Option<pplx_space_accounts::ClientId> {
        self.label(SandboxPodKey::ClientId)
            .and_then(|value| pplx_space_accounts::ClientId::parse(value).ok())
    }

    /// The annotation, falling back to the same-keyed label. The shared pod
    /// builder stamps identity keys into both.
    pub fn annotation_or_label(&self, key: SandboxPodKey) -> Option<&str> {
        self.annotation(key).or_else(|| self.label(key))
    }

    /// Whether any restore-only annotation is present. See
    /// [`SandboxPodKey::RESTORE_ANNOTATIONS`].
    pub fn has_restore_annotation(&self) -> bool {
        SandboxPodKey::RESTORE_ANNOTATIONS
            .into_iter()
            .any(|key| self.has_annotation(key))
    }

    /// `spec.nodeName` as written, including an empty string.
    pub fn node_name(&self) -> Option<&str> {
        self.node_name.as_deref()
    }

    /// Whether `spec.schedulingGates` is non-empty: Kubernetes holds the pod in
    /// `SchedulingGated` outside `kube-scheduler`'s active queue until every
    /// gate is cleared.
    pub fn has_scheduling_gates(&self) -> bool {
        self.has_scheduling_gates
    }

    /// Whether `spec.schedulingGates` includes a Kueue-managed gate
    /// (`kueue.x-k8s.io/*`, such as `kueue.x-k8s.io/admission` or
    /// `kueue.x-k8s.io/topology`).
    pub fn has_kueue_scheduling_gate(&self) -> bool {
        self.has_kueue_scheduling_gate
    }

    /// Whether any container or init container specifies a positive
    /// `nvidia.com/gpu` request or limit.
    pub fn requests_gpu(&self) -> bool {
        self.requests_gpu
    }

    /// Whether `spec.affinity` carries a **required** `matchFields:
    /// metadata.name In` node-selector term: the source-aware hard pin. Read
    /// from the live pod so a retry can tell a still-pinned restore pod (must
    /// re-drive) from one already re-driven cross-node (pin dropped). A
    /// `metadata.name NotIn` term keeps a pod off a node rather than pinning it
    /// to one (a stopped re-placement's prior-host exclusions), so it doesn't
    /// count.
    pub fn has_required_source_pin(&self) -> bool {
        self.required_source_pin
    }

    /// Allowed Kubernetes node names when every required node-affinity term
    /// constrains `metadata.name` via `matchFields` (`In`). `None` when there
    /// are no required terms or at least one term has no `metadata.name` `In`
    /// constraint.
    pub fn required_node_names(&self) -> Option<&[Box<str>]> {
        self.required_node_names.as_deref()
    }

    /// Whether a required node-affinity term asks for an environment label
    /// (`is_environment_label_key`): the pod was built with the environment
    /// placement gate on, so a node without its environment's label can't
    /// take it.
    pub fn requires_environment_label(&self) -> bool {
        self.requires_environment_label
    }

    /// Whether a required node-affinity term asks for
    /// [`EGRESS_FORWARD_RULES_NODE_LABEL`]: the pod's policy has egress
    /// forward rules, so a node without the label can't take it.
    pub fn requires_egress_forward_rules_label(&self) -> bool {
        self.requires_egress_forward_rules_label
    }

    /// Whether every required node-affinity term excludes nodes labelled
    /// `space.pplx.net/node-services-ready=false` (`NotIn ["false"]` or a
    /// non-empty `In` list excluding `"false"`): the pod was rendered with
    /// hard node-services readiness affinity and cannot schedule onto
    /// not-ready workers even if fail-open later engages.
    pub fn requires_node_services_ready(&self) -> bool {
        self.requires_node_services_ready
    }

    /// Sum of the containers' `space.pplx.net/network-slots` requests,
    /// regardless of phase or deletion.
    pub fn network_slot_request(&self) -> u64 {
        self.network_slot_request
    }

    pub fn phase(&self) -> Option<&str> {
        self.phase.as_deref()
    }

    /// Phase `Succeeded` or `Failed`.
    pub fn is_terminal(&self) -> bool {
        matches!(self.phase(), Some("Succeeded" | "Failed"))
    }

    pub fn pod_ip(&self) -> Option<&str> {
        self.pod_ip.as_deref()
    }

    /// A `Ready=True` condition is present.
    pub fn is_ready(&self) -> bool {
        self.ready
    }

    /// The scheduler marked the pod `PodScheduled=False, reason=Unschedulable`:
    /// the condition's message, or its reason when the message is absent.
    pub fn unschedulable_message(&self) -> Option<&str> {
        self.unschedulable_message.as_deref()
    }

    /// Preemption or eviction reason from `DisruptionTarget=True`
    /// (`TerminationByKueue`, `PreemptionByScheduler`, `EvictionByEvictionAPI`)
    /// or `status.phase == "Failed"` with `status.reason` in
    /// `["Preempted", "Evicted"]`.
    pub fn preemption_reason(&self) -> Option<&str> {
        self.preemption_reason.as_deref()
    }

    /// Whether Kubernetes or Kueue marked the pod as preempted or evicted.
    pub fn is_preempted(&self) -> bool {
        self.preemption_reason.is_some()
    }

    pub fn container_statuses(&self) -> &SandboxContainerStatuses {
        &self.container_statuses
    }
}

fn find_key(retained: &[(SandboxPodKey, Box<str>)], key: SandboxPodKey) -> Option<&str> {
    retained
        .iter()
        .find(|(candidate, _)| *candidate == key)
        .map(|(_, value)| &**value)
}

/// Parse a Kubernetes [`Quantity`] into an exact nonnegative whole-number `u64`
/// (plain integers, decimal/binary SI suffixes, and scientific notation),
/// rejecting negative, fractional (`"500m"`), malformed, or overflowing values.
pub fn quantity_as_u64(quantity: &Quantity) -> Option<u64> {
    let raw = quantity.0.as_str();
    if !raw.is_empty()
        && !raw.starts_with('+')
        && let Ok(val) = raw.parse::<u64>()
    {
        return Some(val);
    }
    let (neg, rest) = raw.strip_prefix('-').map_or_else(
        || (false, raw.strip_prefix('+').unwrap_or(raw)),
        |r| (true, r),
    );
    let (int_part, after_int) = rest.split_at(rest.bytes().take_while(u8::is_ascii_digit).count());
    let (frac_part, suffix) = match after_int.strip_prefix('.') {
        Some(s) => s.split_at(s.bytes().take_while(u8::is_ascii_digit).count()),
        None => ("", after_int),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return None;
    }
    let bin_exp = ["Ki", "Mi", "Gi", "Ti", "Pi", "Ei"]
        .iter()
        .position(|s| *s == suffix)
        .map(|i| u32::try_from((i + 1) * 10).expect("<= 60"));
    let dec_exp = match suffix {
        _ if bin_exp.is_some() => None,
        "" => Some(0_i64),
        "n" => Some(-9),
        "u" => Some(-6),
        "m" => Some(-3),
        "k" => Some(3),
        "M" => Some(6),
        "G" => Some(9),
        "T" => Some(12),
        "P" => Some(15),
        "E" => Some(18),
        s => Some(s.strip_prefix(['e', 'E'])?.parse::<i64>().ok()?),
    };
    let (int_t, frac_t) = (
        int_part.trim_start_matches('0'),
        frac_part.trim_end_matches('0'),
    );
    if int_t.is_empty() && frac_t.is_empty() {
        return Some(0);
    }
    if neg {
        return None;
    }
    let parse_digits = |a: &str, b: &str| {
        a.bytes().chain(b.bytes()).try_fold(0_u128, |acc, d| {
            acc.checked_mul(10)?.checked_add(u128::from(d - b'0'))
        })
    };
    if let Some(exp) = dec_exp {
        let (a, b, eff) = if frac_t.is_empty() {
            let core = int_t.trim_end_matches('0');
            (
                core,
                "",
                exp.checked_add(i64::try_from(int_t.len() - core.len()).ok()?)?,
            )
        } else {
            (
                int_t,
                frac_t,
                exp.checked_sub(i64::try_from(frac_t.len()).ok()?)?,
            )
        };
        let m = u64::try_from(parse_digits(a, b)?).ok()?;
        return m.checked_mul(10_u64.checked_pow(u32::try_from(eff).ok()?)?);
    }
    let (bin, fd) = (bin_exp?, u32::try_from(frac_t.len()).ok()?);
    let mut m = (fd <= bin).then(|| parse_digits(int_t, frac_t))??;
    for _ in 0..fd {
        (m % 5 == 0).then(|| m /= 5)?;
    }
    u64::try_from(m.checked_mul(1_u128.checked_shl(bin - fd)?)?).ok()
}

impl From<Pod> for SandboxPodView {
    fn from(pod: Pod) -> Self {
        let Pod {
            metadata,
            spec,
            status,
        } = pod;
        let spec = spec.unwrap_or_default();
        let required_terms = spec
            .affinity
            .as_ref()
            .and_then(|affinity| affinity.node_affinity.as_ref())
            .and_then(|node_affinity| {
                node_affinity
                    .required_during_scheduling_ignored_during_execution
                    .as_ref()
            })
            .map(|selector| selector.node_selector_terms.as_slice())
            .unwrap_or_default();
        let required_source_pin = required_terms.iter().any(|term| {
            term.match_fields.as_ref().is_some_and(|fields| {
                fields
                    .iter()
                    .any(|field| field.key == NODE_NAME_MATCH_FIELD && field.operator == "In")
            })
        });
        let required_node_names = extract_required_node_names(required_terms);
        let requires_environment_label = required_terms.iter().any(|term| {
            term.match_expressions.as_ref().is_some_and(|expressions| {
                expressions
                    .iter()
                    .any(|expression| is_environment_label_key(&expression.key))
            })
        });
        let requires_egress_forward_rules_label = required_terms.iter().any(|term| {
            term.match_expressions.as_ref().is_some_and(|expressions| {
                expressions
                    .iter()
                    .any(|expression| expression.key == EGRESS_FORWARD_RULES_NODE_LABEL)
            })
        });
        let requires_node_services_ready = !required_terms.is_empty()
            && required_terms.iter().all(|term| {
                term.match_expressions.as_ref().is_some_and(|expressions| {
                    expressions.iter().any(|expression| {
                        expression.key == NODE_SERVICES_READY_LABEL
                            && ((expression.operator == "NotIn"
                                && expression.values.as_ref().is_some_and(|values| {
                                    values
                                        .iter()
                                        .any(|value| value == NODE_SERVICES_NOT_READY_VALUE)
                                }))
                                || (expression.operator == "In"
                                    && expression.values.as_ref().is_some_and(|values| {
                                        !values.is_empty()
                                            && values
                                                .iter()
                                                .all(|value| value != NODE_SERVICES_NOT_READY_VALUE)
                                    })))
                    })
                })
            });
        let network_slot_request = spec
            .containers
            .iter()
            .filter_map(|container| {
                container
                    .resources
                    .as_ref()?
                    .requests
                    .as_ref()?
                    .get(SANDBOX_NETWORK_SLOTS_RESOURCE)
                    .and_then(quantity_as_u64)
            })
            // Saturate: this runs in the reflector task, so a nonsensical
            // request must not panic it or wrap into a small total.
            .fold(0, u64::saturating_add);
        let status = status.unwrap_or_default();
        let conditions = status.conditions.unwrap_or_default();
        let preemption_reason = preemption_reason_from_status(
            status.phase.as_deref(),
            status.reason.as_deref(),
            &conditions,
        )
        .map(Into::into);
        let scheduling_gates = spec.scheduling_gates.as_deref().unwrap_or_default();
        let has_scheduling_gates = !scheduling_gates.is_empty();
        let has_kueue_scheduling_gate = scheduling_gates
            .iter()
            .any(|gate| gate.name.starts_with(KUEUE_SCHEDULING_GATE_PREFIX));
        let requests_gpu = spec.containers.iter().any(container_requests_gpu)
            || spec
                .init_containers
                .as_deref()
                .unwrap_or_default()
                .iter()
                .any(container_requests_gpu);
        let has_network_policy_annotations = metadata.annotations.as_ref().is_some_and(|map| {
            map.contains_key(SANDBOX_NETWORK_POLICY_ANNOTATION)
                || map.contains_key(SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION)
                || map.contains_key(SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION)
                || map.contains_key(SANDBOX_TEMPLATE_NETWORK_POLICY_ANNOTATION)
                || map.contains_key(SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION)
        });
        Self {
            name: metadata.name.unwrap_or_default().into(),
            namespace: metadata.namespace.map(Into::into),
            uid: metadata.uid.map(Into::into),
            resource_version: metadata.resource_version.map(Into::into),
            creation_timestamp: metadata.creation_timestamp.map(|time| time.0),
            deleting: metadata.deletion_timestamp.is_some(),
            has_network_policy_annotations,
            annotations: retain_keys(metadata.annotations),
            labels: retain_keys(metadata.labels),
            node_name: spec.node_name.map(Into::into),
            has_scheduling_gates,
            has_kueue_scheduling_gate,
            requests_gpu,
            required_source_pin,
            required_node_names,
            requires_environment_label,
            requires_egress_forward_rules_label,
            requires_node_services_ready,
            network_slot_request,
            phase: status.phase.map(Into::into),
            pod_ip: status.pod_ip.map(Into::into),
            ready: conditions
                .iter()
                .any(|condition| condition.type_ == "Ready" && condition.status == "True"),
            unschedulable_message: conditions
                .into_iter()
                .find(is_unschedulable)
                .and_then(|condition| condition.message.or(condition.reason))
                .map(Into::into),
            preemption_reason,
            container_statuses: SandboxContainerStatuses {
                containers: slim_container_states(status.container_statuses),
                init_containers: slim_container_states(status.init_container_statuses),
                ephemeral_containers: slim_container_states(status.ephemeral_container_statuses),
            },
        }
    }
}

fn extract_required_node_names(required_terms: &[NodeSelectorTerm]) -> Option<Box<[Box<str>]>> {
    if required_terms.is_empty() {
        return None;
    }
    let mut allowed = BTreeSet::new();
    let mut saw_non_empty_term = false;
    for term in required_terms {
        let has_expressions = term
            .match_expressions
            .as_deref()
            .is_some_and(|exprs| !exprs.is_empty());
        let has_fields = term
            .match_fields
            .as_deref()
            .is_some_and(|fields| !fields.is_empty());
        if !has_expressions && !has_fields {
            continue;
        }
        saw_non_empty_term = true;
        let mut term_allowed: Option<BTreeSet<&str>> = None;
        for field in term
            .match_fields
            .iter()
            .flatten()
            .filter(|field| field.key == NODE_NAME_MATCH_FIELD && field.operator == "In")
        {
            let values: BTreeSet<&str> = field
                .values
                .iter()
                .flatten()
                .map(String::as_str)
                .filter(|value| !value.is_empty())
                .collect();
            term_allowed = Some(match term_allowed {
                None => values,
                Some(existing) => existing.intersection(&values).copied().collect(),
            });
        }
        let term_allowed = term_allowed?;
        allowed.extend(term_allowed.into_iter().map(Box::<str>::from));
    }
    saw_non_empty_term.then(|| allowed.into_iter().collect())
}

fn container_requests_gpu(container: &Container) -> bool {
    let positive_gpu = |map: Option<&BTreeMap<String, Quantity>>| {
        map.and_then(|resources| resources.get(NVIDIA_GPU_RESOURCE))
            .and_then(quantity_as_u64)
            .is_some_and(|count| count > 0)
    };
    container.resources.as_ref().is_some_and(|resources| {
        positive_gpu(resources.requests.as_ref()) || positive_gpu(resources.limits.as_ref())
    })
}

fn is_unschedulable(condition: &PodCondition) -> bool {
    condition.type_ == "PodScheduled"
        && condition.status == "False"
        && condition.reason.as_deref() == Some("Unschedulable")
}

fn preemption_reason_from_status<'a>(
    phase: Option<&str>,
    status_reason: Option<&'a str>,
    conditions: &'a [PodCondition],
) -> Option<&'a str> {
    if let Some(reason) = conditions.iter().find_map(|condition| {
        (condition.type_ == "DisruptionTarget" && condition.status == "True")
            .then_some(condition.reason.as_deref())
            .flatten()
            .filter(|reason| {
                matches!(
                    *reason,
                    "TerminationByKueue" | "PreemptionByScheduler" | "EvictionByEvictionAPI"
                )
            })
    }) {
        return Some(reason);
    }
    if phase == Some("Failed")
        && let Some(reason) =
            status_reason.filter(|reason| matches!(*reason, "Preempted" | "Evicted"))
    {
        return Some(reason);
    }
    None
}

fn retain_keys(map: Option<BTreeMap<String, String>>) -> RetainedKeys {
    map.into_iter()
        .flatten()
        .filter_map(|(key, value)| SandboxPodKey::parse(&key).map(|key| (key, value.into())))
        .collect()
}

fn slim_container_states(statuses: Option<Vec<ContainerStatus>>) -> Box<[SandboxContainerState]> {
    statuses
        .into_iter()
        .flatten()
        .map(|status| {
            let name: Box<str> = status.name.into();
            let Some(state) = status.state else {
                return SandboxContainerState {
                    name,
                    ..SandboxContainerState::default()
                };
            };
            SandboxContainerState {
                name,
                waiting: state.waiting.map(|waiting| SandboxContainerWaiting {
                    reason: waiting.reason.map(Into::into),
                }),
                running: state.running.is_some(),
                terminated: state
                    .terminated
                    .map(|terminated| SandboxContainerTerminated {
                        finished_at: terminated.finished_at.map(|time| time.0),
                    }),
            }
        })
        .collect()
}

/// Lets `kube_runtime::reflector::Store` key the view like the `Pod` it came
/// from. The view deliberately isn't a `kube::Resource`: that would require
/// carrying a full `ObjectMeta`.
impl reflector::Lookup for SandboxPodView {
    type DynamicType = ();

    fn kind(_: &()) -> Cow<'_, str> {
        Cow::Borrowed("Pod")
    }

    fn group(_: &()) -> Cow<'_, str> {
        Cow::Borrowed("")
    }

    fn version(_: &()) -> Cow<'_, str> {
        Cow::Borrowed("v1")
    }

    fn plural(_: &()) -> Cow<'_, str> {
        Cow::Borrowed("pods")
    }

    fn name(&self) -> Option<Cow<'_, str>> {
        Some(Cow::Borrowed(&self.name))
    }

    fn namespace(&self) -> Option<Cow<'_, str>> {
        self.namespace().map(Cow::Borrowed)
    }

    fn resource_version(&self) -> Option<Cow<'_, str>> {
        self.resource_version().map(Cow::Borrowed)
    }

    fn uid(&self) -> Option<Cow<'_, str>> {
        self.uid().map(Cow::Borrowed)
    }
}

/// Convert a raw watcher event into the view the store holds. Runs before the
/// store sees the object, so the full `Pod` is dropped as soon as it's read.
pub(super) fn sandbox_pod_view_event(event: watcher::Event<Pod>) -> watcher::Event<SandboxPodView> {
    match event {
        watcher::Event::Apply(pod) => watcher::Event::Apply(pod.into()),
        watcher::Event::Delete(pod) => watcher::Event::Delete(pod.into()),
        watcher::Event::Init => watcher::Event::Init,
        watcher::Event::InitApply(pod) => watcher::Event::InitApply(pod.into()),
        watcher::Event::InitDone => watcher::Event::InitDone,
    }
}

/// Per-node totals of the network slots held by bound sandbox pods, maintained
/// from the same watcher events as the sandbox-pod store. Lets the create-path
/// capacity preflight and the started-recovery source-node check read a node's
/// requested slots in O(1) instead of copying the whole store and scanning
/// every pod for every node. A pod holds no slots once it's deleting or
/// terminal.
///
/// Mirrors the store's re-list semantics: `Init` starts a private buffer,
/// `InitApply` fills it, and `InitDone` swaps it in whole, so a re-list never
/// exposes a partially rebuilt index.
#[derive(Clone, Default)]
pub(super) struct NodeNetworkSlots {
    inner: Arc<RwLock<NodeNetworkSlotsState>>,
}

#[derive(Default)]
struct NodeNetworkSlotsState {
    live: NodeNetworkSlotIndex,
    rebuilding: Option<NodeNetworkSlotIndex>,
}

#[derive(Default)]
struct NodeNetworkSlotIndex {
    /// Pod name -> (node name, active slots). Holds only pods that are bound
    /// to a node and hold a nonzero request. Keyed by name alone because the
    /// sandbox-pod watch is scoped to one namespace.
    by_pod: HashMap<Box<str>, (Box<str>, u64)>,
    /// Exact per-node sums. Wider than a request so adds and removes stay
    /// symmetric even when requests near `u64::MAX`; reads saturate.
    by_node: HashMap<Box<str>, u128>,
}

impl NodeNetworkSlotIndex {
    fn upsert(&mut self, pod: &SandboxPodView) {
        let held = pod
            .node_name()
            .filter(|name| !name.is_empty())
            .filter(|_| !pod.is_deleting() && !pod.is_terminal())
            .map(|node_name| (node_name, pod.network_slot_request()))
            .filter(|(_, slots)| *slots > 0);
        let current = self
            .by_pod
            .get(pod.name())
            .map(|(node_name, slots)| (&**node_name, *slots));
        // Most applies are status updates that leave the node and request
        // alone; skip the remove/re-insert churn under the write lock.
        if current == held {
            return;
        }
        self.remove(pod.name());
        let Some((node_name, slots)) = held else {
            return;
        };
        match self.by_node.get_mut(node_name) {
            Some(total) => *total += u128::from(slots),
            None => {
                self.by_node.insert(node_name.into(), u128::from(slots));
            }
        }
        self.by_pod
            .insert(pod.name().into(), (node_name.into(), slots));
    }

    fn remove(&mut self, pod_name: &str) {
        let Some((node_name, slots)) = self.by_pod.remove(pod_name) else {
            return;
        };
        if let Some(total) = self.by_node.get_mut(&node_name) {
            *total = total.saturating_sub(u128::from(slots));
            if *total == 0 {
                self.by_node.remove(&node_name);
            }
        }
    }
}

impl NodeNetworkSlots {
    /// Active network slots requested by sandbox pods bound to `node_name`.
    pub(super) fn requested_on(&self, node_name: &str) -> u64 {
        self.inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .live
            .by_node
            .get(node_name)
            .map_or(0, |&total| u64::try_from(total).unwrap_or(u64::MAX))
    }

    fn apply(&self, event: &watcher::Event<SandboxPodView>) {
        let mut state = self.inner.write().unwrap_or_else(PoisonError::into_inner);
        match event {
            watcher::Event::Apply(pod) => state.live.upsert(pod),
            watcher::Event::Delete(pod) => state.live.remove(pod.name()),
            watcher::Event::Init => state.rebuilding = Some(NodeNetworkSlotIndex::default()),
            watcher::Event::InitApply(pod) => {
                state.rebuilding.get_or_insert_default().upsert(pod);
            }
            watcher::Event::InitDone => {
                state.live = state.rebuilding.take().unwrap_or_default();
            }
        }
    }
}

/// Writes one watcher event to both the sandbox-pod store and the per-node
/// slot index. The reflector task is the only production writer; tests use it
/// to seed caches with the same semantics.
pub(super) struct SandboxPodWriter {
    store: reflector::store::Writer<SandboxPodView>,
    network_slots: NodeNetworkSlots,
    client_pods: ClientLivePods,
    unscheduled_pods: UnscheduledPods,
}

impl SandboxPodWriter {
    pub(super) fn apply_watcher_event(&mut self, event: &watcher::Event<SandboxPodView>) {
        // Update `network_slots`, `unscheduled_pods`, and `store` before
        // `client_pods`: at `InitDone` (and on the first live event after a
        // watch fault), `client_pods` publishes the new healthy
        // `watch_generation`, and `reflect_sandbox_pods` flips `ReflectorReady`
        // only after this method returns, so a reader observing the new
        // generation always sees the swapped `pod_store` and updated indexes.
        self.network_slots.apply(event);
        self.unscheduled_pods.apply(event);
        self.store.apply_watcher_event(event);
        self.client_pods.apply(event);
    }

    pub(super) fn store_len(&self) -> usize {
        self.store.as_reader().len()
    }

    /// The watch returned an error; see [`ClientLivePods::mark_watch_error`]
    /// and [`UnscheduledPods::mark_watch_error`].
    pub(super) fn mark_watch_error(&self) {
        self.client_pods.mark_watch_error();
        self.unscheduled_pods.mark_watch_error();
    }

    pub(super) fn unscheduled_reconfirm_deadline(
        &self,
        interval: Duration,
    ) -> Option<tokio::time::Instant> {
        self.unscheduled_pods.reconfirm_deadline(interval)
    }

    pub(super) async fn unscheduled_reconfirm_notified(&self) {
        self.unscheduled_pods.reconfirm_notified().await;
    }

    pub(super) fn reconfirm_unscheduled_pods(
        &self,
        list_resource_version: Option<&str>,
        pods: impl IntoIterator<Item = SandboxPodView>,
        events_during_list: &[watcher::Event<SandboxPodView>],
        list_started_at: tokio::time::Instant,
    ) -> bool {
        self.unscheduled_pods.reconfirm(
            list_resource_version,
            pods,
            events_during_list,
            list_started_at,
        )
    }

    pub(super) fn mark_unscheduled_reconfirm_failed(
        &self,
        list_started_at: tokio::time::Instant,
    ) -> bool {
        self.unscheduled_pods.mark_reconfirm_failed(list_started_at)
    }
}

/// The indexes kept beside the sandbox-pod store, written by the same writer.
#[derive(Clone, Default)]
pub(super) struct SandboxPodIndexes {
    pub(super) network_slots: NodeNetworkSlots,
    pub(super) client_pods: ClientLivePods,
    pub(super) unscheduled_pods: UnscheduledPods,
}

/// Create an empty sandbox-pod store, its indexes, and their shared writer.
pub(super) fn sandbox_pod_cache() -> (
    reflector::Store<SandboxPodView>,
    SandboxPodIndexes,
    SandboxPodWriter,
) {
    let (store, writer) = reflector::store::<SandboxPodView>();
    let indexes = SandboxPodIndexes::default();
    let writer = SandboxPodWriter {
        store: writer,
        network_slots: indexes.network_slots.clone(),
        client_pods: indexes.client_pods.clone(),
        unscheduled_pods: indexes.unscheduled_pods.clone(),
    };
    (store, indexes, writer)
}

/// A sandbox-pod store and slot index seeded with `pods` through one complete
/// initial list (`Init`, `InitApply` per pod, `InitDone`), so the store reads
/// as ready. The writer stays usable for later events.
#[cfg(any(test, feature = "test-support"))]
pub(super) fn seeded_sandbox_pod_cache(
    pods: impl IntoIterator<Item = Pod>,
) -> (
    reflector::Store<SandboxPodView>,
    SandboxPodIndexes,
    SandboxPodWriter,
) {
    let (store, indexes, mut writer) = sandbox_pod_cache();
    writer.apply_watcher_event(&watcher::Event::Init);
    for pod in pods {
        writer.apply_watcher_event(&watcher::Event::InitApply(pod.into()));
    }
    writer.apply_watcher_event(&watcher::Event::InitDone);
    (store, indexes, writer)
}

#[cfg(test)]
mod tests;
