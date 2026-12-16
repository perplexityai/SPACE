//! [`DrainV2Sink`] for the production sink, [`V2Sink`]: the v2 loop's
//! statements over `nodes`, its evacuation record, and its Kubernetes and
//! node-api calls.

use std::str::FromStr;

use k8s_openapi::api::core::v1::{Node, Pod};
use kube::api::{Patch, PatchParams};

use pplx_space_node_api_client::connected::{connect_worker_internal, node_api_endpoint};
use pplx_space_node_registration_store::drain_v2::{self, DisposedTarget};
use pplx_space_postgres_pool::TxSettings as _;
use pplx_space_sandbox_store::drain_terminate::evacuation_verdict::ReportedEvacuation;
use pplx_space_sandbox_store::drain_terminate::pin_repair::{
    MAX_REPAIR_BATCH, active_only_candidates, pin_repair_candidates, repair_pins,
};
use pplx_space_sbx_mgr_client::proto::drain_node_response::{Result as Reply, RetiredPod};
use pplx_space_sbx_mgr_client::proto::{DrainEvacuated, DrainNodeRequest, DrainNodeResponse};
use uuid::Uuid;

use pplx_space_node_registration_store::drain_v2::{
    LockedV2Node, StoredV2Report, advance_v2_drained, evacuated_still_suspended, finish_v2_cancel,
    let_go_v2_node, list_v2_node_rows, read_locked_v2_node, record_terminate_held,
    record_v2_dispatched, record_v2_report, record_v2_terminated_observed, return_v2_drained,
    v2_node_as_listed, write_fence, write_v2_status,
};

use super::*;
use crate::node_drain::guarded_delete::{self, GuardedDelete, NodeIdentity};
use crate::node_drain::v2::{
    CordonFailure, DrainCallError, DrainV2Sink, EvacuationRecord, Fence, NodeMachine, PinRepair,
    RepairBatch, RepairWork, TerminatedDelete, V2Node,
};

/// How long one `DrainNode` call may take; the node answers without waiting.
const DRAIN_NODE_TIMEOUT: Duration = Duration::from_secs(60);

/// How long the direct Kubernetes Node GET may take, and each cordon or
/// lift's patch.
const NODE_LOOKUP_TIMEOUT: Duration = Duration::from_secs(30);

/// A server-authenticated call is not an incarnation: a ready endpoint,
/// a Node name and even a boot ID can each be shared or reused.
#[derive(Debug, PartialEq, Eq)]
struct CallIdentity {
    worker: NodeId,
    generation: u64,
    attempt: i64,
    name: String,
    uid: String,
    instance: String,
    boot: Uuid,
    endpoint: String,
    api_uid: String,
}

impl CallIdentity {
    fn matches(&self, node: &V2Node) -> bool {
        self.worker == node.id
            && node.phase.as_deref() == Some("terminating")
            && node.evacuate
            && node.fence.is_none()
            && Some(self.generation) == node.generation
            && self.attempt > 0
            && Some(self.attempt) == node.terminate_attempt
            && node.terminate_requested_at.is_some()
            && node.k8s_node_name.as_ref() == Some(&self.name)
            && node.k8s_node_uid.as_ref() == Some(&self.uid)
            && node.instance_id.as_ref() == Some(&self.instance)
    }

    fn bind(node: &V2Node, live: &Node, endpoint: String, api_uid: String) -> Option<Self> {
        let spec = live.spec.as_ref()?;
        let boot: Uuid = live
            .status
            .as_ref()?
            .node_info
            .as_ref()?
            .boot_id
            .parse()
            .ok()?;
        let bound = Self {
            worker: node.id,
            generation: node.generation?,
            attempt: node.terminate_attempt?,
            name: live.metadata.name.clone()?,
            uid: live.metadata.uid.clone()?,
            instance: pplx_space_k8s_node_id::Ec2InstanceId::from_provider_id(
                spec.provider_id.as_deref()?,
            )?
            .as_str()
            .to_owned(),
            boot,
            endpoint,
            api_uid,
        };
        (bound.matches(node)
            && !bound.uid.trim().is_empty()
            && !bound.api_uid.trim().is_empty()
            && !boot.is_nil()
            && spec.unschedulable == Some(true)
            && live.metadata.deletion_timestamp.is_none())
        .then_some(bound)
    }

    fn completed(self, reply: &DrainNodeResponse) -> Option<Box<SealedPass>> {
        let Reply::Drain(report) = reply.result.as_ref()? else {
            return None;
        };
        let empty = reply.sealed_empty.as_ref()?;
        if reply.generation != self.generation
            || empty.worker_id != self.worker.to_string()
            || empty.boot_id != self.boot.to_string()
            || !report.pending.is_empty()
            || !report.blocked.is_empty()
            || !report.evacuated.is_empty()
            || empty.completed_disposals.is_empty()
        {
            return None;
        }
        let mut completed = HashMap::new();
        for receipt in &empty.completed_disposals {
            let id = receipt.sandbox_id.parse().ok()?;
            ExecutionGeneration::new(receipt.execution_generation).ok()?;
            pplx_space_k8s_ids::PodUid::parse(&receipt.pod_uid).ok()?;
            let route = receipt.route_activation_id.parse::<Uuid>().ok()?;
            if route.is_nil() || completed.insert(id, receipt.clone()).is_some() {
                return None;
            }
        }
        Some(Box::new(SealedPass {
            identity: self,
            completed,
        }))
    }
}

/// Lives only between the terminating RPC and its final transaction. A
/// repair pause, cancellation or retry drops it along with the tick.
#[derive(Debug)]
pub struct SealedPass {
    identity: CallIdentity,
    completed: HashMap<SandboxId, RetiredPod>,
}

struct CheckedDisposals {
    identity: CallIdentity,
    targets: Vec<DisposedTarget>,
}

/// The v2 loop's production sink ([`DrainV2Sink`]): its statements over
/// `nodes` on `pool`, and its Kubernetes and node-api calls through
/// `substrate`. It carries none of v1's drain configuration.
pub struct V2Sink {
    pool: PgPool,
    substrate: Arc<KubernetesSubstrate>,
    pod_deletes: std::sync::Mutex<tokio::task::JoinSet<()>>,
}

impl V2Sink {
    /// Verify the actual dial address, not just the role's current name.
    /// Require a live GET of the same ready API pod the resolver selected.
    /// Any uncertainty only disables the extra proof, never the old checks.
    async fn call_identity(&self, node: &V2Node, endpoint: &str) -> Option<CallIdentity> {
        let name = node.k8s_node_name.as_deref()?;
        let target = node_api_row(&self.pool, node.id).await.ok()??;
        if target.role != pplx_space_node_model::NodeRole::Worker
            || target.managed_by != pplx_space_node_model::NodeManagedBy::Kubernetes
            || target.substrate_node_id.as_deref() != Some(name)
            || self
                .substrate
                .try_resolve_node_api_endpoint(&target.as_target())
                .ok()?
                != endpoint
        {
            return None;
        }
        let k8s = &self.substrate.k8s;
        let cached = k8s
            .caches
            .ready_node_api_pod_on(name, target.role.as_str())?;
        let pods =
            kube::Api::<Pod>::namespaced(k8s.client.clone(), cached.metadata.namespace.as_deref()?);
        let nodes = self.nodes();
        let (live, api) =
            tokio::try_join!(nodes.get(name), pods.get(cached.metadata.name.as_deref()?)).ok()?;
        let socket: std::net::SocketAddr = endpoint.parse().ok()?;
        if api.metadata.deletion_timestamp.is_some()
            || api.metadata.uid != cached.metadata.uid
            || api.metadata.resource_version.as_ref()?
                != cached.metadata.resource_version.as_ref()?
            || api.spec.as_ref()?.node_name.as_deref() != Some(name)
            || api
                .status
                .as_ref()?
                .pod_ip
                .as_deref()?
                .parse::<std::net::IpAddr>()
                .ok()?
                != socket.ip()
            || !still_listed(&self.pool, node).await.ok()?
        {
            return None;
        }
        CallIdentity::bind(node, &live, endpoint.to_owned(), api.metadata.uid?)
    }

    /// Only ask about references remaining after the normal repair pass.
    /// The final locked write proves coverage again without a sample limit.
    async fn disposed_targets(&self, node: &V2Node, pass: SealedPass) -> Option<CheckedDisposals> {
        use futures_util::{StreamExt, stream};
        let refs = sandbox_store::drain_terminate::node_references(
            &self.pool,
            node.id,
            node.k8s_node_name.as_deref(),
            MAX_REPAIR_BATCH + 1,
        )
        .await
        .ok()?;
        if refs.target.is_empty()
            || !refs.active.is_empty()
            || !refs.executions.is_empty()
            || refs.target.len() > MAX_REPAIR_BATCH as usize
        {
            return None;
        }
        let targets: Option<Vec<_>> = stream::iter(refs.target)
            .map(|id| self.disposed_target(node.id, id, pass.completed.get(&id)))
            .buffered(8)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect();
        let targets = targets?;
        let current = self.call_identity(node, &pass.identity.endpoint).await?;
        (current == pass.identity).then_some(CheckedDisposals {
            identity: current,
            targets,
        })
    }

    async fn disposed_target(
        &self,
        worker: NodeId,
        id: SandboxId,
        receipt: Option<&RetiredPod>,
    ) -> Option<DisposedTarget> {
        use pplx_space_k8s_ids::PodUid;
        let receipt = receipt?;
        let generation = ExecutionGeneration::new(receipt.execution_generation).ok()?;
        let uid = PodUid::parse(&receipt.pod_uid).ok()?;
        let route: SandboxActivationAttemptId = receipt.route_activation_id.parse().ok()?;
        let namespace = &self.substrate.k8s.sandbox_namespace;
        let pod = sandbox_store::k8s_executions::retired_copy_pod(
            &self.pool, id, generation, worker, &uid, route, namespace,
        )
        .await
        .ok()??;
        let pods = kube::Api::<Pod>::namespaced(self.substrate.k8s.client.clone(), namespace);
        // A deletion request, terminating pod or same-name replacement
        // proves nothing. The execution must still be retired under lock.
        if pods.get_opt(&pod).await.ok()?.is_some() {
            return None;
        }
        Some(DisposedTarget {
            sandbox: id.as_uuid(),
            generation: generation.get(),
            route: route.as_uuid(),
            uid: uid.as_str().to_owned(),
            pod,
            namespace: namespace.clone(),
        })
    }

    pub fn new(pool: PgPool, substrate: Arc<KubernetesSubstrate>) -> Self {
        Self {
            pool,
            substrate,
            pod_deletes: Default::default(),
        }
    }

    /// A worker reply names only accepted cleanup jobs. Redrive on the
    /// terminal report and on cancel, even if that cleanup is still running.
    /// Don't delay a tick, let alone make pod absence a termination gate.
    fn release_retired_pods(&self, node: NodeId, reply: &mut DrainNodeResponse) {
        use futures_util::{StreamExt, stream};
        use pplx_space_sbx_mgr_client::proto::drain_node_response::Result;
        let mut tasks = self
            .pod_deletes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while let Some(result) = tasks.try_join_next() {
            if let Err(error) = result {
                tracing::warn!(%error, "retired pod cleanup task failed");
            }
        }
        if reply.retired_pods.is_empty()
            || !match &reply.result {
                Some(Result::Drain(report)) => {
                    report.pending.is_empty() && report.blocked.is_empty()
                }
                Some(Result::Cancel(_)) => true,
                None => false,
            }
        {
            return;
        }
        let pool = self.pool.clone();
        let substrate = self.substrate.clone();
        let pods = std::mem::take(&mut reply.retired_pods);
        tasks.spawn(async move {
            stream::iter(pods)
                .for_each_concurrent(8, |pod| release_retired_pod(&pool, &substrate, node, pod))
                .await;
        });
    }

    /// Whether `node`'s row still reads as the tick listed it: its v2 drain
    /// in the listed phase, under the listed generation, on the listed
    /// Kubernetes UID and recorded instance ([`v2_node_as_listed`]). The
    /// loop reads it just before each effect on the node.
    async fn still_listed(&self, node: &V2Node) -> Result<bool, String> {
        still_listed(&self.pool, node).await
    }

    fn nodes(&self) -> kube::Api<Node> {
        kube::Api::all(self.substrate.k8s.client.clone())
    }
}

async fn release_retired_pod(
    pool: &PgPool,
    substrate: &KubernetesSubstrate,
    node: NodeId,
    pod: pplx_space_sbx_mgr_client::proto::drain_node_response::RetiredPod,
) {
    use pplx_space_api::controllers::substrate::kubernetes::K8sBlockingDeleteOutcome as Outcome;
    use pplx_space_k8s_ids::PodUid;
    let (Ok(sandbox), Ok(generation), Ok(uid), Ok(route)) = (
        pod.sandbox_id.parse(),
        ExecutionGeneration::new(pod.execution_generation),
        PodUid::parse(&pod.pod_uid),
        pod.route_activation_id.parse(),
    ) else {
        tracing::warn!(%node, "ignored malformed retired pod identity");
        return;
    };
    for delay in [0, 1, 4] {
        if delay != 0 {
            tokio::time::sleep(Duration::from_secs(delay)).await;
        }
        let name = match pplx_space_sandbox_store::k8s_executions::retired_copy_pod(
            pool,
            sandbox,
            generation,
            node,
            &uid,
            route,
            &substrate.k8s.sandbox_namespace,
        )
        .await
        {
            Ok(Some(name)) => name,
            Ok(None) => return,
            Err(error) => {
                tracing::warn!(%node, %sandbox, %error, "retired pod lookup failed");
                continue;
            }
        };
        match substrate
            .delete_sandbox_pod_for_projection_cleanup_if_uid(&name, &uid)
            .await
        {
            Ok(Outcome::Deleted | Outcome::NotFound | Outcome::PreconditionFailed) => return,
            result => {
                tracing::warn!(%node, %sandbox, %uid, ?result, "pod retirement not confirmed")
            }
        }
    }
}

/// [`V2Sink::still_listed`] on `pool`. A node listed without a generation
/// is no drain the loop acts on.
async fn still_listed(pool: &PgPool, node: &V2Node) -> Result<bool, String> {
    let Some(generation) = node.generation else {
        return Ok(false);
    };
    v2_node_as_listed(
        pool,
        node.id,
        node.phase.as_deref(),
        generation_i64(generation)?,
        node.k8s_node_uid.as_deref(),
        node.instance_id.as_deref(),
        node.terminate_attempt,
    )
    .await
    .map_err(|error| format!("re-reading the node's row failed: {error}"))
}

/// What a cordon or its lift does, given what a GET of the Node under the
/// drain's node name answered.
#[derive(Clone, Debug, PartialEq)]
enum NodePatch {
    /// The Node is gone: there is no cordon to set or lift.
    Gone,
    /// The Node under the name is another one than the drain's: its UID
    /// isn't the listed one.
    AnotherNode,
    /// This merge patch, which names the Node's UID, so the API server
    /// refuses it once the Node under the name is another one.
    Patch(serde_json::Value),
}

/// The patch that makes the Node `node` (the GET's answer, `None` for a
/// 404) `unschedulable` or schedulable, when its UID is `listed_uid`, the
/// one the tick listed. A listing without a UID compares nothing; the patch
/// then names the UID the GET read.
fn node_patch(listed_uid: Option<&str>, node: Option<&Node>, unschedulable: bool) -> NodePatch {
    let Some(node) = node else {
        return NodePatch::Gone;
    };
    let current = node.metadata.uid.as_deref();
    if let (Some(listed), Some(current)) = (listed_uid, current)
        && listed != current
    {
        return NodePatch::AnotherNode;
    }
    NodePatch::Patch(match current.or(listed_uid) {
        Some(uid) => serde_json::json!({
            "metadata": {"uid": uid},
            "spec": {"unschedulable": unschedulable},
        }),
        None => serde_json::json!({"spec": {"unschedulable": unschedulable}}),
    })
}

/// Whether the API server refused a patch because the UID it names isn't
/// the UID of the Node under the name. It answers such a merge patch as an
/// invalid change of the immutable `metadata.uid`: a 422 `Invalid` with a
/// cause on that field. Any other refusal, a conflict included, is not
/// another Node: the caller reads a 404 as the Node gone, and anything else
/// as an ordinary failure, reported and retried next tick, whose GET and
/// UID compare then find a replaced Node.
fn refused_for_another_uid(error: &kube::Error) -> bool {
    let kube::Error::Api(status) = error else {
        return false;
    };
    status.is_invalid()
        && status.details.as_ref().is_some_and(|details| {
            details
                .causes
                .iter()
                .any(|cause| cause.field == "metadata.uid")
        })
}

/// Why a cordon or its lift didn't converge.
#[derive(Debug)]
enum PatchFailure {
    /// The Node under the name is another one than the drain's.
    AnotherNode(String),
    Other(String),
}

/// Make the Kubernetes Node `node_name` `unschedulable` or schedulable,
/// once its UID is `listed_uid`, the one the tick listed: a GET, the UID
/// compare, then a merge patch that names the UID, each bounded by
/// [`NODE_LOOKUP_TIMEOUT`]. A Node that is gone, at the GET or at the
/// patch, is left as it is.
async fn set_v2_node_schedulability(
    nodes: &kube::Api<Node>,
    node_name: &str,
    listed_uid: Option<&str>,
    unschedulable: bool,
) -> Result<(), PatchFailure> {
    let another = || {
        PatchFailure::AnotherNode(format!(
            "the Kubernetes Node {node_name} is another one than the drained node registered"
        ))
    };
    let node = match tokio::time::timeout(NODE_LOOKUP_TIMEOUT, nodes.get_opt(node_name)).await {
        Ok(Ok(node)) => node,
        Ok(Err(error)) => return Err(PatchFailure::Other(error.to_string())),
        Err(_) => return Err(PatchFailure::Other("the Node lookup timed out".to_owned())),
    };
    let patch = match node_patch(listed_uid, node.as_ref(), unschedulable) {
        NodePatch::Gone => return Ok(()),
        NodePatch::AnotherNode => return Err(another()),
        NodePatch::Patch(patch) => patch,
    };
    match tokio::time::timeout(
        NODE_LOOKUP_TIMEOUT,
        nodes.patch(node_name, &PatchParams::default(), &Patch::Merge(&patch)),
    )
    .await
    {
        Ok(Ok(_)) => Ok(()),
        // Deleted between the GET and the PATCH: gone, as a GET finds it.
        Ok(Err(kube::Error::Api(status))) if status.is_not_found() => Ok(()),
        Ok(Err(error)) if refused_for_another_uid(&error) => Err(another()),
        Ok(Err(error)) => Err(PatchFailure::Other(error.to_string())),
        Err(_) => Err(PatchFailure::Other("the Node patch timed out".to_owned())),
    }
}

/// How long an active execution owns a restore, which the pin repair reads
/// as a restore in flight.
fn execution_ownership_ttl_secs() -> i64 {
    i64::try_from(
        pplx_space_rpc_contracts::restore_ownership::RESTORE_EXECUTION_OWNERSHIP_TTL.as_secs(),
    )
    .unwrap_or(i64::MAX)
}

pub(crate) async fn list_v2_nodes(pool: &PgPool) -> Result<Vec<V2Node>, sqlx::Error> {
    let rows = list_v2_node_rows(pool).await?;
    Ok(rows
        .into_iter()
        .map(|row| V2Node {
            id: row.id,
            report: row.report(),
            phase: row.drain_phase,
            generation: row
                .generation
                .and_then(|generation| u64::try_from(generation).ok()),
            deadline_at: row.deadline_at,
            evacuate: row.evacuate,
            k8s_node_name: row.k8s_node_name,
            k8s_node_uid: row.k8s_node_uid,
            instance_id: row.instance_id,
            heartbeat_fresh: row.heartbeat_fresh,
            terminate_requested_at: row.terminate_requested_at,
            terminate_attempt: row.terminate_attempt,
            fence: row.fence,
            dispatched_at: row.dispatched_at,
            terminated_observed_at: row.terminated_observed_at,
            terminated_observed_instance: row.terminated_observed_instance,
            decrement_capacity: row.decrement_capacity,
            last_error: row.last_error,
            db_now: row.db_now,
        })
        .collect())
}

/// Lock `node_id`'s row `FOR UPDATE` and read its v2 state; `None` when the
/// row is gone.
async fn lock_v2_node(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    node_id: NodeId,
) -> Result<Option<LockedV2Node>, sqlx::Error> {
    if !guarded_delete::lock_node(&mut **tx, node_id).await? {
        return Ok(None);
    }
    read_locked_v2_node(&mut **tx, node_id)
        .await
        .map_err(sqlx::Error::from)
}

/// How long one pin repair batch waits for a lock, the node's row's or a
/// candidate's, before it gives up and leaves the rest to the next tick.
const REPAIR_LOCK_TIMEOUT: Duration = Duration::from_secs(2);

/// Whether `locked`, the row a v2 transaction locked, is still the unfenced
/// drain `node` was listed as, in `phase` under `generation`, holding the
/// clean report the tick stored at `reported_at`: the evidence the pin
/// repair and the fence act on. The row must carry the Kubernetes UID the
/// tick listed, and the instance it listed when it listed one; an instance
/// recorded since a listing that had none, under the same UID, is the same
/// Kubernetes Node's.
fn locked_as_listed(
    locked: &LockedV2Node,
    node: &V2Node,
    phase: &str,
    generation: i64,
    reported_at: i64,
) -> bool {
    locked.is_v2(phase, generation)
        && locked.fence.is_none()
        && locked.k8s_node_uid.as_deref() == node.k8s_node_uid.as_deref()
        && node
            .instance_id
            .as_deref()
            .is_none_or(|listed| locked.instance_id.as_deref() == Some(listed))
        && locked.report_finished
        && locked.report_reported_at == Some(reported_at)
        // Readmission can retain a clean report, and a new one can share
        // its timestamp. Only a legacy request can match three absent numbers.
        && locked.terminate_attempt == node.terminate_attempt
        && locked.report_terminate_attempt == node.terminate_attempt
}

/// One batch of the pin repair of `node`, listed `terminating` under
/// `generation`, in a short transaction of its own whose lock waits
/// [`REPAIR_LOCK_TIMEOUT`] bounds: take `work`'s rows, up to
/// [`MAX_REPAIR_BATCH`] after its cursor (the active-only ones read first,
/// before any lock, so a slow read never holds the node's lock; the target
/// keyset's under it), lock the node's row, re-check under it that the row
/// is still that generation's `terminating` node, unfenced, as the tick
/// listed it, holding the clean report it stored at `reported_at`
/// ([`locked_as_listed`]), and only then
/// lock the rows and release the proven ones
/// ([`pplx_space_sandbox_store::drain_terminate::pin_repair::repair_pins`]),
/// retiring their executions on the node's name. `listed` maps the rows the
/// report lists evacuated to the full capture listed. The commit releases
/// every lock; a lock wait cut off is [`PinRepair::Contended`], and nothing
/// changed. A node listed in any other phase, or whose row under the lock is
/// no longer `terminating` (a `draining` or `drained` one among them, or one
/// undrained since), is [`PinRepair::Moved`], and nothing changed: a drain
/// alone releases no pin. No drain accounting is written: a pin it clears is
/// not an evacuation.
pub(crate) async fn repair_v2_pins(
    pool: &PgPool,
    node: &V2Node,
    generation: i64,
    reported_at: i64,
    listed: &HashMap<SandboxId, Uuid>,
    work: RepairWork,
) -> Result<PinRepair, sqlx::Error> {
    match repair_v2_pins_once(pool, node, generation, reported_at, listed, work).await {
        Err(error) if pplx_space_postgres_pool::contention::is_lock_contention(&error) => {
            Ok(PinRepair::Contended)
        }
        result => result,
    }
}

async fn repair_v2_pins_once(
    pool: &PgPool,
    node: &V2Node,
    generation: i64,
    reported_at: i64,
    listed: &HashMap<SandboxId, Uuid>,
    work: RepairWork,
) -> Result<PinRepair, sqlx::Error> {
    if node.phase.as_deref() != Some("terminating") {
        return Ok(PinRepair::Moved);
    }
    let mut tx = pool.begin().await?;
    tx.set_local_lock_timeout(REPAIR_LOCK_TIMEOUT).await?;
    // The active-only read runs before the node's lock, so a slow read never
    // holds it; it authorizes nothing, since each row is locked and proved
    // again under the lock.
    let active = match work {
        RepairWork::Active { after } => {
            active_only_candidates(&mut *tx, node.id, after, MAX_REPAIR_BATCH).await?
        }
        RepairWork::Target { .. } => Vec::new(),
    };
    let Some(locked) = lock_v2_node(&mut tx, node.id).await? else {
        return Ok(PinRepair::Moved);
    };
    if !locked_as_listed(&locked, node, "terminating", generation, reported_at) {
        return Ok(PinRepair::Moved);
    }
    let candidates = match work {
        RepairWork::Active { .. } => active,
        RepairWork::Target { after } => {
            pin_repair_candidates(&mut *tx, node.id, after, MAX_REPAIR_BATCH).await?
        }
    };
    let batch = repair_pins(
        &mut *tx,
        node.id,
        locked.k8s_node_name.as_deref(),
        &candidates,
        listed,
        execution_ownership_ttl_secs(),
    )
    .await?;
    tx.commit().await?;
    Ok(PinRepair::Batch(RepairBatch {
        released: batch.released,
        held: batch.held,
        last: candidates.last().copied(),
        end: candidates.len() < MAX_REPAIR_BATCH as usize,
    }))
}

/// How many of the rows the pin repair held a refused fence names.
const HELD_SAMPLE: usize = 3;

/// The terminate transaction of the v2 node under `generation`, under its
/// row lock, once the terminating tick's fresh check found nothing pending
/// or blocked and its pin repair pass reached the last row: the row must
/// still be that generation's `terminating` node, unfenced, holding the
/// clean report the tick stored at `reported_at`, on the machine it listed
/// ([`locked_as_listed`]). Then nothing may name the node except the
/// exact Created targets covered by [`drain_v2::fence_disposed_targets`],
/// and `drain_status.terminate_instance` records `node_k8s.instance_id`,
/// the instance to terminate. It writes no sandbox row: the pin repair,
/// which ran before it, is the drain's only release. A refusal of the
/// predicate records what holds the node in `drain_last_error`: up to
/// [`HELD_SAMPLE`] of `held`, the rows the repair held, each with why it
/// can't release it, then the references that hold the node
/// (`terminate held: <sandbox>: <reason>; ...; references: <references>`), or
/// the references alone when the repair held none. A v2 drain
/// never moves a stopped sandbox: the node reports one pending, so the
/// fresh check never lets this run while the node holds one, and a stopped
/// row that still names the node holds it like any other reference.
///
/// The fence binds the fresh answer to the machine it came from: a
/// registration that moved the Kubernetes UID or the recorded instance since
/// the listing is another machine, or may be, and the fence is refused as
/// moved; the next listing decides. An instance recorded since a listing
/// that had none, under the same UID, is the same Kubernetes Node's, and is
/// the instance fenced.
async fn fence_with_disposals(
    pool: &PgPool,
    node: &V2Node,
    generation: i64,
    reported_at: i64,
    held: &[(SandboxId, String)],
    checked: Option<&CheckedDisposals>,
) -> Result<Fence, sqlx::Error> {
    let mut tx = pool.begin().await?;
    drain_v2::set_cleanup_isolation(&mut *tx).await?;
    if checked.is_some() {
        tx.set_local_lock_timeout(REPAIR_LOCK_TIMEOUT).await?;
    }
    let Some(locked) = lock_v2_node(&mut tx, node.id).await? else {
        return Ok(Fence::Moved);
    };
    if !locked_as_listed(&locked, node, "terminating", generation, reported_at) {
        return Ok(Fence::Moved);
    }
    let Some(instance_id) = locked.instance_id else {
        return Ok(Fence::NoInstance);
    };
    let references = pplx_space_sandbox_store::drain_terminate::node_references(
        &mut *tx,
        node.id,
        locked.k8s_node_name.as_deref(),
        guarded_delete::REFERENCE_SAMPLE,
    )
    .await?;
    if !references.is_empty() {
        if let Some(CheckedDisposals { identity, targets }) = checked
            && identity.matches(node)
            && i64::try_from(identity.generation) == Ok(generation)
            && held.is_empty()
            && references.active.is_empty()
            && references.executions.is_empty()
            && locked.k8s_node_name.as_ref() == Some(&identity.name)
            && locks::share_lock_k8s_registration_with_uid(&mut *tx, node.id, Some(&identity.uid))
                .await?
        {
            // Serialize with ordinary execution changes and enqueue, then
            // take a new statement snapshot. No network call under locks.
            let owners = drain_v2::lock_disposed_targets(&mut *tx, targets).await?;
            if owners.len() == targets.len() {
                for (id, org) in owners {
                    pplx_space_public_operation_engine::public_operations::lock_sandbox_queue(
                        &mut *tx,
                        org,
                        &format!("sbx_{id}"),
                    )
                    .await?;
                }
                if drain_v2::fence_disposed_targets(
                    &mut *tx,
                    node.id,
                    &identity.name,
                    &instance_id,
                    targets,
                )
                .await?
                {
                    tx.commit().await?;
                    return Ok(Fence::Fenced(instance_id));
                }
            }
        }
        let held_text = if held.is_empty() {
            format!("terminate held: {references}")
        } else {
            let reasons = held
                .iter()
                .take(HELD_SAMPLE)
                .map(|(sandbox_id, why)| format!("{sandbox_id}: {why}"))
                .collect::<Vec<_>>()
                .join("; ");
            format!("terminate held: {reasons}; references: {references}")
        };
        record_terminate_held(&mut *tx, node.id, &held_text).await?;
        tx.commit().await?;
        return Ok(Fence::Held(held_text));
    }
    write_fence(&mut *tx, node.id, &instance_id).await?;
    tx.commit().await?;
    Ok(Fence::Fenced(instance_id))
}

/// Let go of the v2 node under `generation`, in the phase and with the
/// fence the tick read, under its row lock.
pub(crate) async fn let_go_v2(
    pool: &PgPool,
    node_id: NodeId,
    generation: i64,
    phase: Option<&str>,
    fence: Option<&str>,
    trace: &str,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    if !guarded_delete::lock_node(&mut *tx, node_id).await? {
        return Ok(false);
    }
    let cleared = let_go_v2_node(&mut *tx, node_id, generation, phase, fence, trace).await?;
    tx.commit().await?;
    Ok(cleared)
}

/// Delete the `terminating` v2 node's row once its Kubernetes Node is gone.
/// The caller treats a `terminated` observation under `generation` naming
/// `fence` as final despite later EC2 answers. It accepts an unnamed legacy
/// timestamp only on `NotListed`. Under the row lock, the same generation
/// must still carry that fence, a dispatch and the termination record. The
/// guarded delete ([`guarded_delete::delete_locked_node`]) checks the
/// registered instance, the UID the tick read, a stale heartbeat and that
/// nothing names the node. A row or execution guard that refuses lets the
/// node go in the same transaction instead.
pub(crate) async fn delete_v2_terminated(
    pool: &PgPool,
    node: &V2Node,
    generation: i64,
    fence: &str,
) -> Result<TerminatedDelete, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let Some(locked) = lock_v2_node(&mut tx, node.id).await? else {
        return Ok(TerminatedDelete::Wait("the row is gone".to_owned()));
    };
    if locked.fence.as_deref() != Some(fence) {
        return Ok(if locked.fence.is_none() {
            TerminatedDelete::Unfenced
        } else {
            TerminatedDelete::Wait("the row carries another fence".to_owned())
        });
    }
    if !locked.is_v2("terminating", generation) || !locked.dispatched {
        return Ok(TerminatedDelete::Wait(
            "the row is no longer the generation's dispatched terminating node".to_owned(),
        ));
    }
    if !locked.terminated_observed {
        return Ok(TerminatedDelete::Wait(
            "the row does not record that EC2 listed the fenced instance terminated".to_owned(),
        ));
    }
    let deleted = guarded_delete::delete_locked_node(
        &mut *tx,
        &NodeIdentity {
            node_id: node.id,
            managed_by: SubstrateKind::Kubernetes,
            k8s_node_name: locked.k8s_node_name.as_deref(),
            k8s_node_uid: node.k8s_node_uid.as_deref(),
            instance_id: Some(fence),
        },
    )
    .await?;
    match deleted {
        GuardedDelete::Deleted => {
            tx.commit().await?;
            Ok(TerminatedDelete::Deleted)
        }
        GuardedDelete::Referenced(references) => {
            let trace = format!("v2 drain let go after terminating {fence}: {references}");
            let_go_v2_node(
                &mut *tx,
                node.id,
                generation,
                Some("terminating"),
                Some(fence),
                &trace,
            )
            .await?;
            tx.commit().await?;
            Ok(TerminatedDelete::LetGo(trace))
        }
        GuardedDelete::HeartbeatFresh => Ok(TerminatedDelete::Wait(
            "the node's heartbeat is fresh".to_owned(),
        )),
        GuardedDelete::IdentityMoved => Ok(TerminatedDelete::Wait(
            "the node's Kubernetes uid or recorded instance moved".to_owned(),
        )),
    }
}

/// Finish the cancel of the undrained v2 drain of `node` under the
/// generation the tick listed, once the node answered the cancel: while the
/// row still reads as the tick listed it, lift the node's cordon with
/// `uncordon` (passed the Node's name and the UID the tick listed), then
/// clear the v2 columns with the cancel's guarded statement, which matches
/// only while the row is still that generation's cancel (a v2 engine with
/// no phase) and registration still records the listed UID, the one whose
/// cordon was lifted. A registration that recorded another UID meanwhile
/// leaves the cancel pending, and the next tick lists the new UID. The
/// clear runs in a short transaction of its own, after the node's row lock:
/// registration takes that lock before it writes the UID, so the clear's
/// compare reads after any registration that held the lock has committed,
/// rather than the UID from before it (an `UPDATE` that waits for a row
/// lock reads other tables, here `node_k8s`, from its first snapshot). No
/// row lock spans the lift. While one controller runs ticks, the API
/// refuses a `:drain` until the clear lands, so no drain of the node starts
/// and cordons in between; a lift from an outgoing controller's last tick
/// can still land after a new drain's cordon, which that drain's next tick
/// restores.
/// Returns whether the columns were cleared; a lift that fails clears
/// nothing, since no tick lists the row once its engine is cleared.
pub(crate) async fn finish_v2_cancel_after_lift<F, Fut>(
    pool: &PgPool,
    node: &V2Node,
    uncordon: F,
) -> Result<bool, String>
where
    F: FnOnce(String, Option<String>) -> Fut,
    Fut: std::future::Future<Output = Result<(), String>>,
{
    // A listing with a phase isn't a cancel, and the generation the
    // re-read compares only changes with a new drain's start.
    let Some(generation) = node.generation else {
        return Ok(false);
    };
    if node.phase.is_some() || !still_listed(pool, node).await? {
        return Ok(false);
    }
    let generation = generation_i64(generation)?;
    let Some(node_name) = node.k8s_node_name.clone() else {
        return Err("the node has no Kubernetes name whose cordon to lift".to_owned());
    };
    uncordon(node_name, node.k8s_node_uid.clone()).await?;
    let sql_error = |error: sqlx::Error| error.to_string();
    let mut tx = pool.begin().await.map_err(sql_error)?;
    if !guarded_delete::lock_node(&mut *tx, node.id)
        .await
        .map_err(|error| sql_error(error.into()))?
    {
        return Ok(false);
    }
    let cleared = finish_v2_cancel(&mut *tx, node.id, generation, node.k8s_node_uid.as_deref())
        .await
        .map_err(|error| sql_error(error.into()))?;
    tx.commit().await.map_err(sql_error)?;
    Ok(cleared)
}

/// Why a stopped sandbox's disk reported evacuated isn't recorded.
pub(crate) const DISK_NOT_RECORDED: &str =
    "a stopped sandbox's disk: drain v2 doesn't move stopped sandboxes";

/// The full artifact one entry of a `DrainNode` answer names, or why the
/// entry isn't recorded. A v2 drain doesn't move a stopped sandbox, so a
/// stopped sandbox's disk is never recorded ([`DISK_NOT_RECORDED`]): it
/// stays unrecorded, and the drain isn't finished. No current node build
/// reports one, so it is logged as an unexpected entry, on each tick that
/// reads it.
fn reported_full_artifact(
    evacuated: &DrainEvacuated,
) -> Result<ReportedEvacuation, EvacuationRecord> {
    use pplx_space_sbx_mgr_client::proto::ArtifactKind;
    let not_yet = |reason: String| EvacuationRecord::NotYet(reason);
    let sandbox_id = SandboxId::from_str(&evacuated.sandbox_id).map_err(|error| {
        not_yet(format!(
            "invalid sandbox id {}: {error}",
            evacuated.sandbox_id
        ))
    })?;
    match ArtifactKind::try_from(evacuated.artifact_kind) {
        Ok(ArtifactKind::Full) => {}
        Ok(ArtifactKind::Disk) => {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                artifact_id = evacuated.artifact_id,
                "node_drain v2: unexpected evacuated entry: the node reported a stopped \
                 sandbox's disk, which a v2 drain doesn't move; not recording it"
            );
            return Err(not_yet(DISK_NOT_RECORDED.to_owned()));
        }
        Ok(ArtifactKind::Unspecified) | Err(_) => {
            return Err(not_yet(format!(
                "unknown artifact kind {} of reported artifact {}",
                evacuated.artifact_kind, evacuated.artifact_id
            )));
        }
    }
    let artifact_id = Uuid::from_str(&evacuated.artifact_id).map_err(|error| {
        not_yet(format!(
            "invalid artifact id {}: {error}",
            evacuated.artifact_id
        ))
    })?;
    Ok(ReportedEvacuation {
        sandbox_id,
        artifact_id,
    })
}

/// Why no entry of a sandbox the report lists with more than one full
/// artifact is recorded.
pub(crate) const CONFLICTING_REPORTED_ARTIFACTS: &str = "conflicting reported artifacts";

/// Record `evacuated`, the sandboxes one sealed `node_id`'s `DrainNode`
/// answer lists finished, by the sandbox store's one default-deny answer for
/// the whole report
/// ([`pplx_space_sandbox_store::drain_terminate::evacuation_verdict::evacuation_verdicts`]):
/// a suspended sandbox is recorded only once a user wake would restore
/// exactly the reported artifact from the catalog, or another full capture
/// with the reported one durable too while the row lives on a concrete other
/// node with nothing active, and any other only once it is gone or terminal
/// or runs on a named other node. One read driven by
/// the reported ids; it writes nothing. An entry that doesn't parse is
/// never recorded, and says why, and neither is any entry of a sandbox the
/// report lists with more than one full artifact
/// ([`CONFLICTING_REPORTED_ARTIFACTS`]).
/// One answer per entry, in order.
pub(crate) async fn record_v2_evacuations(
    pool: &PgPool,
    node_id: NodeId,
    evacuated: &[DrainEvacuated],
) -> Result<Vec<EvacuationRecord>, String> {
    use pplx_space_sandbox_store::drain_terminate::evacuation_verdict::{
        EvacuationVerdict, evacuation_verdicts,
    };
    let mut parsed: Vec<Result<ReportedEvacuation, EvacuationRecord>> =
        evacuated.iter().map(reported_full_artifact).collect();
    // A sandbox listed with more than one full artifact: the report
    // contradicts itself about what the node made durable, so none of its
    // entries counts.
    let mut first = HashMap::<SandboxId, Uuid>::new();
    let mut conflicting = std::collections::HashSet::<SandboxId>::new();
    for reported in parsed.iter().flatten() {
        if *first
            .entry(reported.sandbox_id)
            .or_insert(reported.artifact_id)
            != reported.artifact_id
        {
            conflicting.insert(reported.sandbox_id);
        }
    }
    for entry in &mut parsed {
        if let Ok(reported) = entry
            && conflicting.contains(&reported.sandbox_id)
        {
            *entry = Err(EvacuationRecord::NotYet(
                CONFLICTING_REPORTED_ARTIFACTS.to_owned(),
            ));
        }
    }
    let full: Vec<ReportedEvacuation> = parsed
        .iter()
        .filter_map(|entry| entry.as_ref().ok().copied())
        .collect();
    let mut verdicts = evacuation_verdicts(pool, node_id, &full)
        .await
        .map_err(|error| sqlx::Error::from(error).to_string())?
        .into_iter();
    Ok(parsed
        .into_iter()
        .map(|entry| match entry {
            Ok(_) => match verdicts.next() {
                Some(EvacuationVerdict::Released(_)) => EvacuationRecord::Recorded,
                Some(EvacuationVerdict::Holds(reason)) => EvacuationRecord::NotYet(reason),
                None => EvacuationRecord::NotYet("no verdict for it".to_owned()),
            },
            Err(record) => record,
        })
        .collect())
}

fn generation_i64(generation: u64) -> Result<i64, String> {
    i64::try_from(generation).map_err(|_| format!("generation {generation} is above i64::MAX"))
}

impl DrainV2Sink for V2Sink {
    type Sealed = Box<SealedPass>;

    async fn list_v2_nodes(&self) -> Result<Vec<V2Node>, String> {
        list_v2_nodes(&self.pool)
            .await
            .map_err(|error| error.to_string())
    }

    async fn ensure_cordon(&self, node: &V2Node) -> Result<(), CordonFailure> {
        if !self
            .still_listed(node)
            .await
            .map_err(CordonFailure::Other)?
        {
            return Err(CordonFailure::Moved);
        }
        let Some(node_name) = node.k8s_node_name.as_deref() else {
            return Err(CordonFailure::Other(format!(
                "node {} has no Kubernetes name to cordon",
                node.id
            )));
        };
        set_v2_node_schedulability(&self.nodes(), node_name, node.k8s_node_uid.as_deref(), true)
            .await
            .map_err(|failure| match failure {
                PatchFailure::AnotherNode(error) => CordonFailure::UidMismatch(error),
                PatchFailure::Other(error) => CordonFailure::Other(error),
            })
    }

    async fn drain_node(
        &self,
        node: &V2Node,
        mut request: DrainNodeRequest,
    ) -> Result<(DrainNodeResponse, Option<Self::Sealed>), DrainCallError> {
        if !self
            .still_listed(node)
            .await
            .map_err(DrainCallError::other)?
        {
            return Err(DrainCallError::moved());
        }
        let node_id = node.id;
        let target = node_api_row(&self.pool, node_id)
            .await
            .map_err(|error| {
                DrainCallError::other(format!("node endpoint lookup failed: {error}"))
            })?
            .ok_or_else(|| DrainCallError::other(format!("node {node_id} not found")))?;
        let address = self
            .substrate
            .resolve_node_api_endpoint(&target.as_target())
            .await
            .map_err(|error| DrainCallError::other(error.to_string()))?;
        let endpoint = node_api_endpoint(&address, Duration::from_secs(3), DRAIN_NODE_TIMEOUT)
            .map_err(|error| DrainCallError::other(error.to_string()))?;
        let authenticated = endpoint.uri().scheme_str() == Some("https");
        // The accepted drain, not the switch for starting new drains,
        // owns this worker until cancellation.
        let mut binding = None;
        if let Some(pplx_space_sbx_mgr_client::proto::drain_node_request::Op::Drain(drain)) =
            &mut request.op
        {
            drain.worker_id = drain.evacuate.then(|| node.id.to_string());
            if authenticated
                && drain.evacuate
                && node.phase.as_deref() == Some("terminating")
                && node.generation == Some(request.generation)
                && node.terminate_attempt.is_some()
            {
                binding =
                    tokio::time::timeout(NODE_LOOKUP_TIMEOUT, self.call_identity(node, &address))
                        .await
                        .ok()
                        .flatten();
            }
        }
        let mut client = connect_worker_internal(endpoint)
            .await
            .map_err(|error| DrainCallError::other(error.to_string()))?;
        // An undrain, a retry or registration can land while resolving,
        // connecting or checking the endpoint.
        if !self
            .still_listed(node)
            .await
            .map_err(DrainCallError::other)?
        {
            return Err(DrainCallError::moved());
        }
        let generation = request.generation;
        let mut reply = client
            .drain_node(request)
            .await
            .map(tonic::Response::into_inner)
            .map_err(|status| DrainCallError::status(&status))?;
        if reply.generation == generation {
            self.release_retired_pods(node_id, &mut reply);
        }
        let sealed = binding.and_then(|identity| identity.completed(&reply));
        Ok((reply, sealed))
    }

    async fn record_evacuations(
        &self,
        node_id: NodeId,
        evacuated: &[DrainEvacuated],
    ) -> Result<Vec<EvacuationRecord>, String> {
        record_v2_evacuations(&self.pool, node_id, evacuated).await
    }

    async fn record_report(
        &self,
        node_id: NodeId,
        generation: u64,
        report: StoredV2Report,
        running: Vec<String>,
        evacuated: Vec<String>,
    ) -> Result<bool, String> {
        // Only a sandbox id the count can look up joins the observed set.
        let running: Vec<String> = running
            .into_iter()
            .filter(|sandbox_id| SandboxId::from_str(sandbox_id).is_ok())
            .collect();
        record_v2_report(
            &self.pool,
            node_id,
            generation_i64(generation)?,
            &report,
            &running,
            &evacuated,
        )
        .await
        .map_err(|error| error.to_string())
    }

    async fn advance_drained(&self, node_id: NodeId, generation: u64) -> Result<bool, String> {
        advance_v2_drained(&self.pool, node_id, generation_i64(generation)?)
            .await
            .map_err(|error| error.to_string())
    }

    async fn return_drained(
        &self,
        node: &V2Node,
        generation: u64,
        refused: &str,
    ) -> Result<bool, String> {
        return_v2_drained(
            &self.pool,
            node.id,
            generation_i64(generation)?,
            node.terminate_attempt,
            refused,
        )
        .await
        .map_err(|error| error.to_string())
    }

    async fn finish_cancel(&self, node: &V2Node) -> Result<bool, String> {
        let nodes = self.nodes();
        finish_v2_cancel_after_lift(&self.pool, node, |node_name, uid| async move {
            set_v2_node_schedulability(&nodes, &node_name, uid.as_deref(), false)
                .await
                .map_err(|failure| match failure {
                    PatchFailure::AnotherNode(error) => {
                        format!("{error}; not lifting its cordon")
                    }
                    PatchFailure::Other(error) => error,
                })
        })
        .await
    }

    async fn evacuated_still_suspended(
        &self,
        after: Duration,
    ) -> Result<HashMap<NodeId, u64>, String> {
        Ok(evacuated_still_suspended(&self.pool, after.as_secs_f64())
            .await
            .map_err(|error| error.to_string())?
            .into_iter()
            .map(|(node_id, count)| (node_id, u64::try_from(count).unwrap_or(0)))
            .collect())
    }

    async fn write_status(
        &self,
        node_id: NodeId,
        generation: u64,
        status: Option<&str>,
    ) -> Result<bool, String> {
        write_v2_status(&self.pool, node_id, generation_i64(generation)?, status)
            .await
            .map_err(|error| error.to_string())
    }

    async fn repair_pins(
        &self,
        node: &V2Node,
        generation: u64,
        reported_at: i64,
        listed: &HashMap<SandboxId, Uuid>,
        work: RepairWork,
    ) -> Result<PinRepair, String> {
        repair_v2_pins(
            &self.pool,
            node,
            generation_i64(generation)?,
            reported_at,
            listed,
            work,
        )
        .await
        .map_err(|error| error.to_string())
    }

    async fn fence(
        &self,
        node: &V2Node,
        generation: u64,
        reported_at: i64,
        held: &[(SandboxId, String)],
        sealed: Option<Self::Sealed>,
    ) -> Result<Fence, String> {
        let targets = match sealed {
            Some(pass) => {
                tokio::time::timeout(NODE_LOOKUP_TIMEOUT, self.disposed_targets(node, *pass))
                    .await
                    .ok()
                    .flatten()
            }
            None => None,
        };
        fence_with_disposals(
            &self.pool,
            node,
            generation_i64(generation)?,
            reported_at,
            held,
            targets.as_ref(),
        )
        .await
        .map_err(|error| error.to_string())
    }

    async fn record_dispatched(
        &self,
        node_id: NodeId,
        generation: u64,
        instance_id: &str,
    ) -> Result<bool, String> {
        record_v2_dispatched(
            &self.pool,
            node_id,
            generation_i64(generation)?,
            instance_id,
        )
        .await
        .map_err(|error| error.to_string())
    }

    async fn record_terminated_observed(
        &self,
        node_id: NodeId,
        generation: u64,
        instance_id: &str,
    ) -> Result<bool, String> {
        record_v2_terminated_observed(
            &self.pool,
            node_id,
            generation_i64(generation)?,
            instance_id,
        )
        .await
        .map_err(|error| error.to_string())
    }

    async fn node_exists(&self, k8s_node_name: &str) -> Result<bool, String> {
        let nodes = self.nodes();
        match tokio::time::timeout(NODE_LOOKUP_TIMEOUT, nodes.get_opt(k8s_node_name)).await {
            Ok(Ok(node)) => Ok(node.is_some()),
            Ok(Err(error)) => Err(error.to_string()),
            Err(_) => Err("the Node lookup timed out".to_owned()),
        }
    }

    async fn node_machine(&self, k8s_node_name: &str) -> Result<NodeMachine, String> {
        let nodes = self.nodes();
        match tokio::time::timeout(NODE_LOOKUP_TIMEOUT, nodes.get_opt(k8s_node_name)).await {
            Ok(Ok(None)) => Ok(NodeMachine::Gone),
            Ok(Ok(Some(node))) => Ok(NodeMachine::Live(
                node.spec
                    .as_ref()
                    .and_then(|spec| spec.provider_id.as_deref())
                    .and_then(pplx_space_k8s_node_id::Ec2InstanceId::from_provider_id)
                    .map(|instance| instance.as_str().to_owned()),
            )),
            Ok(Err(error)) => Err(error.to_string()),
            Err(_) => Err("the Node lookup timed out".to_owned()),
        }
    }

    async fn delete_terminated(
        &self,
        node: &V2Node,
        generation: u64,
        fence: &str,
    ) -> Result<TerminatedDelete, String> {
        delete_v2_terminated(&self.pool, node, generation_i64(generation)?, fence)
            .await
            .map_err(|error| error.to_string())
    }

    async fn let_go(&self, node: &V2Node, generation: u64, trace: &str) -> Result<bool, String> {
        let fence = node
            .fence
            .as_deref()
            .filter(|_| node.phase.as_deref() == Some("terminating"));
        let_go_v2(
            &self.pool,
            node.id,
            generation_i64(generation)?,
            node.phase.as_deref(),
            fence,
            trace,
        )
        .await
        .map_err(|error| error.to_string())
    }
}

#[cfg(test)]
mod tests;
