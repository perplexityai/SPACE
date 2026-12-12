//! Coalesced cold-cache Kubernetes `Node` lookup and fenced node placement
//! persistence for resolved sandbox pods.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use pplx_space_work_coalescer::{JoinError, Role, WorkCoalescer, WorkOutcome};

use super::*;

#[derive(Debug, Clone)]
enum NodeGetFailure {
    NotFound,
    Timeout,
    Kube(SubstrateError),
}

/// Shared confirmation state attached to one primary cold-cache node GET.
///
/// Carrying `result` on the primary outcome guarantees that even if an early
/// joiner completes the confirmation GET before another joiner of the same
/// primary flight is polled again, late-waking joiners reuse that confirmation
/// result instead of issuing another apiserver GET.
struct ConfirmSlot {
    seq: u64,
    result: OnceLock<Result<Arc<Node>, NodeGetFailure>>,
}

type PrimaryNodeOk = (Arc<ConfirmSlot>, Arc<Node>);
type PrimaryNodeErr = (Arc<ConfirmSlot>, NodeGetFailure);

/// Per-process coalescer for cold-cache `GET /api/v1/nodes/{name}` lookups
/// during pod placement.
///
/// `primary` deduplicates concurrent misses for the same node name into one
/// bounded apiserver GET. When a primary flight returns an incomplete result
/// (`404` or missing `metadata.uid` / `InternalIP`), joiners that arrived
/// after the flight started re-verify through `confirm` keyed by
/// `(node_name, flight_seq)` and retain the outcome on that flight's
/// `ConfirmSlot` so all followers share one confirmation GET instead of
/// fanning out.
pub(crate) struct NodeLookupCoalescer {
    next_flight_seq: AtomicU64,
    primary: WorkCoalescer<String, PrimaryNodeOk, PrimaryNodeErr>,
    confirm: WorkCoalescer<(String, u64), Arc<Node>, NodeGetFailure>,
}

impl NodeLookupCoalescer {
    /// Read-only cold-cache node GETs own their own `TaskTracker` rather than
    /// sharing `KubernetesSubstrate::task_tracker`, so a timed-out caller's
    /// detached GET does not register as background cleanup work or stall
    /// shutdown drains.
    pub(crate) fn new() -> Self {
        Self {
            next_flight_seq: AtomicU64::new(1),
            primary: WorkCoalescer::new(),
            confirm: WorkCoalescer::new(),
        }
    }

    fn next_flight_seq(&self) -> u64 {
        self.next_flight_seq.fetch_add(1, Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn live_primary_runs(&self) -> usize {
        self.primary.live_runs()
    }

    #[cfg(test)]
    pub(super) fn live_confirm_runs(&self) -> usize {
        self.confirm.live_runs()
    }
}

#[derive(Debug)]
struct ResolvedNodeDetails<'a>(&'a str, String, NodeId, String, Option<Ec2InstanceId>);

impl<'a> ResolvedNodeDetails<'a> {
    fn to_pod_placement(&'a self, sandbox_id: SandboxId) -> PodNodePlacement<'a> {
        PodNodePlacement {
            sandbox_id,
            node_name: self.0,
            node_uid: &self.1,
            node_id: self.2,
            role: SpaceNodeRole::Worker,
            address: Some(&self.3),
            instance_id: self.4.as_ref(),
        }
    }
}

fn node_has_placement_fields(node: &Node) -> bool {
    node.metadata.uid.as_deref().is_some() && k8s_node_internal_ip(node).is_some()
}

fn node_get_failure_to_substrate(node_name: &str, err: NodeGetFailure) -> SubstrateError {
    match err {
        NodeGetFailure::NotFound => SubstrateError::Unavailable {
            message: format!(
                "Kubernetes node {node_name} no longer exists; cannot preserve node-local sandbox placement"
            ),
        },
        NodeGetFailure::Timeout => SubstrateError::Timeout {
            message: "timed out querying Kubernetes sandbox pod node".into(),
            phase: None,
        },
        NodeGetFailure::Kube(err) => err,
    }
}

async fn fetch_node_for_placement(
    client: kube::Client,
    node_name: &str,
    get_timeout: Duration,
) -> Result<Node, NodeGetFailure> {
    let nodes: Api<Node> = Api::all(client);
    let raw_fetched = tokio::time::timeout(get_timeout, nodes.get(node_name))
        .await
        .map_err(|_| {
            tracing::warn!(
                node_name = %node_name,
                timeout_ms = get_timeout.as_millis(),
                "bounded Kubernetes node GET timed out; failing fast"
            );
            NodeGetFailure::Timeout
        })?;
    raw_fetched.map_err(|err| match err {
        kube::Error::Api(resp) if resp.code == 404 => NodeGetFailure::NotFound,
        other => NodeGetFailure::Kube(super::super::kube_error_for_substrate(
            &format!("failed to query Kubernetes node {node_name}"),
            other,
        )),
    })
}

impl KubernetesSubstrate {
    async fn coalesced_cold_node_get(
        &self,
        node_name: &str,
        caller_deadline: Instant,
        get_timeout: Duration,
    ) -> Result<Arc<Node>, NodeGetFailure> {
        for attempt in 0..2 {
            if Instant::now() >= caller_deadline {
                tracing::warn!(
                    node_name,
                    timeout_ms = get_timeout.as_millis(),
                    "bounded Kubernetes node GET timed out; failing fast"
                );
                return Err(NodeGetFailure::Timeout);
            }
            let client = self.k8s.client.clone();
            let owned_node_name = node_name.to_owned();
            let coalescer = Arc::clone(&self.node_get_coalescer);
            let outcome = self
                .node_get_coalescer
                .primary
                .join_or_start(
                    owned_node_name.clone(),
                    caller_deadline,
                    move || async move {
                        let slot = Arc::new(ConfirmSlot {
                            seq: coalescer.next_flight_seq(),
                            result: OnceLock::new(),
                        });
                        match fetch_node_for_placement(client, &owned_node_name, get_timeout).await
                        {
                            Ok(fetched) => Ok((slot, Arc::new(fetched))),
                            Err(err) => Err((slot, err)),
                        }
                    },
                )
                .await;
            match outcome {
                Ok(WorkOutcome::Owned((_, node))) => return Ok(node),
                Ok(WorkOutcome::Joined((_, node))) if node_has_placement_fields(&node) => {
                    return Ok(node);
                }
                Ok(WorkOutcome::Joined((slot, _))) => {
                    return self
                        .confirm_joined_cold_node_lookup(
                            node_name,
                            &slot,
                            caller_deadline,
                            get_timeout,
                        )
                        .await;
                }
                Ok(WorkOutcome::Failed {
                    role: Role::Joiner,
                    ref error,
                }) if matches!(error.1, NodeGetFailure::NotFound) => {
                    return self
                        .confirm_joined_cold_node_lookup(
                            node_name,
                            &error.0,
                            caller_deadline,
                            get_timeout,
                        )
                        .await;
                }
                Ok(WorkOutcome::Failed {
                    role: Role::Joiner,
                    ref error,
                }) if matches!(error.1, NodeGetFailure::Timeout)
                    && attempt == 0
                    && Instant::now() < caller_deadline => {}
                Ok(WorkOutcome::Failed { error, .. }) => return Err(error.1.clone()),
                Err(JoinError::DeadlineElapsed) => {
                    tracing::warn!(
                        node_name,
                        timeout_ms = get_timeout.as_millis(),
                        "bounded Kubernetes node GET timed out; failing fast"
                    );
                    return Err(NodeGetFailure::Timeout);
                }
                Err(JoinError::RunAbandoned)
                    if attempt == 0 && Instant::now() < caller_deadline => {}
                Err(JoinError::RunAbandoned) => {
                    tracing::warn!(
                        node_name,
                        timeout_ms = get_timeout.as_millis(),
                        "bounded Kubernetes node GET abandoned; failing fast"
                    );
                    return Err(NodeGetFailure::Timeout);
                }
            }
        }
        Err(NodeGetFailure::Timeout)
    }

    async fn confirm_joined_cold_node_lookup(
        &self,
        node_name: &str,
        slot: &Arc<ConfirmSlot>,
        caller_deadline: Instant,
        get_timeout: Duration,
    ) -> Result<Arc<Node>, NodeGetFailure> {
        for attempt in 0..2 {
            if let Some(cached) = slot.result.get() {
                return cached.clone();
            }
            if Instant::now() >= caller_deadline {
                tracing::warn!(
                    node_name,
                    timeout_ms = get_timeout.as_millis(),
                    "bounded Kubernetes node confirmation GET timed out; failing fast"
                );
                return Err(NodeGetFailure::Timeout);
            }
            let client = self.k8s.client.clone();
            let owned_node_name = node_name.to_owned();
            let slot_for_run = Arc::clone(slot);
            let outcome = self
                .node_get_coalescer
                .confirm
                .join_or_start(
                    (owned_node_name.clone(), slot.seq),
                    caller_deadline,
                    move || async move {
                        if let Some(cached) = slot_for_run.result.get() {
                            return cached.clone();
                        }
                        let res = fetch_node_for_placement(client, &owned_node_name, get_timeout)
                            .await
                            .map(Arc::new);
                        let _ = slot_for_run.result.set(res.clone());
                        res
                    },
                )
                .await;
            match outcome {
                Ok(WorkOutcome::Owned(node) | WorkOutcome::Joined(node)) => return Ok(node),
                Ok(WorkOutcome::Failed { error, .. }) => return Err((*error).clone()),
                Err(JoinError::DeadlineElapsed) => {
                    tracing::warn!(
                        node_name,
                        timeout_ms = get_timeout.as_millis(),
                        "bounded Kubernetes node confirmation GET timed out; failing fast"
                    );
                    return Err(NodeGetFailure::Timeout);
                }
                Err(JoinError::RunAbandoned)
                    if attempt == 0 && Instant::now() < caller_deadline => {}
                Err(JoinError::RunAbandoned) => {
                    tracing::warn!(
                        node_name,
                        timeout_ms = get_timeout.as_millis(),
                        "bounded Kubernetes node confirmation GET abandoned; failing fast"
                    );
                    return Err(NodeGetFailure::Timeout);
                }
            }
        }
        Err(NodeGetFailure::Timeout)
    }

    async fn resolve_pod_node_details<'a>(
        &self,
        pod: &'a SandboxPodView,
        enabled: bool,
    ) -> Result<Option<ResolvedNodeDetails<'a>>, SubstrateError> {
        let Some(node_name) = enabled.then(|| assigned_pod_node_name(pod)).flatten() else {
            return Ok(None);
        };
        // Watcher-backed cache is the warm path when its Node snapshot already
        // carries `metadata.uid` and `InternalIP`. Fall back to a bounded,
        // coalesced `GET /api/v1/nodes/{name}` when the reflector hasn't
        // populated this Node yet or still holds an incomplete snapshot.
        let cached_usable_node = self
            .k8s
            .caches
            .node_by_name(node_name)
            .filter(|node| node_has_placement_fields(node));
        let node = match cached_usable_node {
            Some(node) => node,
            None => {
                let get_timeout = self.budgets.readiness_pod_get;
                let caller_deadline = Instant::now() + get_timeout;
                self.coalesced_cold_node_get(node_name, caller_deadline, get_timeout)
                    .await
                    .map_err(|err| node_get_failure_to_substrate(node_name, err))?
            }
        };
        let node_uid = node
            .metadata
            .uid
            .as_deref()
            .ok_or_else(|| SubstrateError::Failed {
                message: format!("Kubernetes node {node_name} has no metadata.uid"),
            })?
            .to_owned();
        let role = SpaceNodeRole::Worker;
        let node_id = space_k8s_node_id(node_name, role.as_str());
        let instance_id = k8s_node_instance_id(&node);
        let address = k8s_node_internal_ip(&node).ok_or_else(|| SubstrateError::Unavailable {
            message: format!(
                "Kubernetes node {node_name} has no InternalIP; cannot authenticate node-local reconciliation"
            ),
        })?;
        Ok(Some(ResolvedNodeDetails(
            node_name,
            node_uid,
            node_id,
            address,
            instance_id,
        )))
    }

    /// `retry` states what the calling operation's retry would do; see
    /// [`PlacementRetryDisposition`]. It is a parameter because this helper
    /// serves both `create` (whose retry mints a new sandbox) and
    /// `start`/`wake`/`access` (whose retry converges).
    async fn resolve_pod_node_bounded<'a>(
        &self,
        pod: &'a SandboxPodView,
        (enabled, retry): (bool, PlacementRetryDisposition),
    ) -> Result<Option<ResolvedNodeDetails<'a>>, SubstrateError> {
        self.resolve_pod_node_details(pod, enabled)
            .await
            .map_err(|err| match retry {
                PlacementRetryDisposition::RetryConverges => err,
                PlacementRetryDisposition::RetryDuplicatesExecution => SubstrateError::Failed {
                    message: err.to_string(),
                },
            })
    }

    pub(crate) async fn remember_pod_node_placement(
        &self,
        sandbox_id: SandboxId,
        pod: &SandboxPodView,
        retry: PlacementRetryDisposition,
    ) -> Result<Option<NodeId>, SubstrateError> {
        self.remember_fenced_pod_node_placement(sandbox_id, pod, None, retry)
            .await
    }

    pub(crate) async fn remember_fenced_pod_node_placement(
        &self,
        sandbox_id: SandboxId,
        pod: &SandboxPodView,
        expected: Option<ExpectedExecutionPod<'_>>,
        retry: PlacementRetryDisposition,
    ) -> Result<Option<NodeId>, SubstrateError> {
        let Some(d) = self.resolve_pod_node_bounded(pod, (true, retry)).await? else {
            return Ok(None);
        };
        let (node_id, c) = (d.2, pod.client_id());
        let p = d.to_pod_placement(sandbox_id);
        let placed = self
            .store
            .persist_fenced_pod_node_placement(p, expected, c.as_ref(), retry)
            .await?;
        Ok((placed || expected.is_none()).then_some(node_id))
    }

    pub(crate) async fn remember_fenced_pod_metadata(
        &self,
        sandbox_id: SandboxId,
        (generation, fence): (i64, ExpectedPodFence<'_>),
        (pod, pod_ip): (&SandboxPodView, Option<&str>),
        (place_worker, retry): (bool, PlacementRetryDisposition),
    ) -> Result<(FencedPodMetadataOutcome, bool), SubstrateError> {
        let d = self
            .resolve_pod_node_bounded(pod, (place_worker, retry))
            .await?;
        let attempted_placement = d.is_some();
        let (placement, c) = (
            d.as_ref().map(|x| x.to_pod_placement(sandbox_id)),
            pod.client_id(),
        );
        let nn = place_worker.then(|| assigned_pod_node_name(pod)).flatten();
        let meta = (pod.uid(), pod_ip, nn, c.as_ref());
        match self
            .store
            .persist_fenced_pod_metadata(sandbox_id, (generation, fence), meta, (placement, retry))
            .await
        {
            Err(SubstrateError::NodeTombstoned { ref message })
                if retry == PlacementRetryDisposition::RetryConverges
                    && message.contains("deferring its registration") =>
            {
                let m = (pod.uid(), pod_ip, None, c.as_ref());
                let out = self
                    .store
                    .persist_fenced_pod_metadata(sandbox_id, (generation, fence), m, (None, retry))
                    .await?;
                Ok((out, false))
            }
            other => {
                let out = other?;
                let rejected = matches!(&out, Some((_, None))) && attempted_placement;
                Ok((out, rejected))
            }
        }
    }
}

#[cfg(test)]
mod tests;
