//! Shared types and gRPC helper for execution-less sandboxes still reported by
//! a node in `sandbox_observed_states`.

use std::future::Future;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_k8s_ids::PodUid;
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle};
use pplx_space_snapshot_model::ArtifactKind;

use super::{
    NodeApiTarget, PublishedLocalArtifact, SubstrateAdapter, SubstrateError,
    connect_node_api_client_for_target,
};

pub const SUSPEND_TRIGGER_METADATA: &str = "x-space-suspend-trigger";
const MAX_TEARDOWN_SUSPEND_REASON_BYTES: usize = 512;

/// Active Kubernetes execution metadata carried by a
/// [`NodeHeldExecutionlessSandbox`] so database guards and authoritative
/// pod-absence checks bind the exact execution observed during listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeHeldK8sExecution {
    pub pod_name: String,
    pub pod_namespace: String,
    pub pod_uid: Option<PodUid>,
    pub state: Option<String>,
    pub updated_at_micros: Option<i64>,
}

/// Terminal Kubernetes pod identity observed during authoritative absence
/// verification, carried into post-settlement cleanup so deletion fences on the
/// inspected UID rather than deleting a same-name successor pod.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminatedNodeHeldPod {
    pub name: String,
    pub uid: Option<PodUid>,
}

/// Direct route identity generations observed during listing, carried into
/// post-settlement cleanup so it deletes only that receipt and never a newer
/// one a wake or adoption wrote after listing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeHeldDirectRoute {
    pub route_generation: i64,
    pub execution_generation: i64,
}

/// Non-terminal sandbox row that expects a live execution, currently lacks one
/// in the substrate, and is still reported by `holding_node_id` in
/// `sandbox_observed_states`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeHeldExecutionlessSandbox {
    pub sandbox_id: SandboxId,
    pub lifecycle: SandboxLifecycle,
    /// Database-clock age (`NOW() - lifecycle_changed_at`) in `lifecycle`.
    pub lifecycle_age: Duration,
    pub holding_node_id: NodeId,
    /// Observed `sandboxes.active_node_id` (`None` when unplaced).
    pub active_node_id: Option<NodeId>,
    pub execution_generation: Option<ExecutionGeneration>,
    pub active_k8s_execution: Option<NodeHeldK8sExecution>,
    /// Direct route identity observed during listing (`None` for Kubernetes
    /// or when the Direct row had no route identity).
    pub direct_route: Option<NodeHeldDirectRoute>,
}

/// Authoritative re-check of whether a [`NodeHeldExecutionlessSandbox`] still
/// lacks a live substrate execution when its hold expires.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeHeldAbsenceVerdict {
    /// Still execution-less; `terminated_pod_to_clean` names a terminal
    /// Kubernetes pod object to delete after settlement commits.
    Absent {
        terminated_pod_to_clean: Option<TerminatedNodeHeldPod>,
    },
    /// A live or starting execution exists (or Direct adopted a live worker
    /// record back onto `active_node_id`); do not settle as an orphan.
    Present,
}

/// Result of one non-blocking `PrepareTeardownSuspend(BeginOrJoin)` probe
/// against the node holding a [`NodeHeldExecutionlessSandbox`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeHeldTeardownSuspend {
    /// The node captured and uploaded a durable suspend snapshot for the
    /// generation.
    Durable(PublishedLocalArtifact),
    /// The node started or is actively driving the teardown-suspend upload;
    /// poll again within the settle window before quarantining.
    InProgress,
    /// The probe couldn't connect to the holding node's `node-api`, so this
    /// request never reached it. Settles to `quarantined` only when no earlier
    /// probe answered `InProgress` or `Unconfirmed`; after either, the earlier
    /// request may still be driving a suspend, so it defers within
    /// `node_hold_teardown_settle`.
    WorkerUnreachable(String),
    /// The node may have admitted the request or may still run the execution:
    /// the request was sent but failed in transport, timed out, or failed
    /// inside the node (`Unavailable`, `DeadlineExceeded`, `Cancelled`,
    /// `Internal`, which sbx-mgr returns for a failed database read while a
    /// driver may be running), or the node answered
    /// `Pending` with a reason (the requested generation doesn't own its
    /// local runtime, or its record is absent or deleting). Defers within
    /// `node_hold_teardown_settle` like `InProgress`, and settles to
    /// `quarantined` only once that window passes.
    Unconfirmed(String),
    /// The node answered that the generation's local copy is deleted, which
    /// proves its work for the generation is over. Settles to `quarantined`
    /// even after an earlier `InProgress` or `Unconfirmed`.
    Terminated(String),
    /// The node answered that a newer local execution, a fenced stop, or an
    /// activation rollback superseded the generation. That ends the requested
    /// generation's work, but a newer execution may be live: a Direct restore
    /// whose lease expired mid-attempt can start one after verification. It
    /// never settles on its own; a caller settles only after a fresh
    /// `verify_node_held_execution_absent` answers `Absent` under a fence that
    /// stops such a restore from starting a successor.
    Superseded(String),
    /// This probe can't yield a durable suspend artifact for this row, but
    /// doesn't prove the node's work is over: the row has no execution
    /// generation, the holding node has no `node_k8s` row or active
    /// `node_direct` endpoint, or the reply is unusable (an unspecified
    /// outcome, a non-transient error status, or `Durable` without a valid
    /// artifact). After an earlier `InProgress` or `Unconfirmed`, it defers
    /// within `node_hold_teardown_settle` like `WorkerUnreachable`.
    Unrecoverable(String),
}

pub fn published_generation_suspend_artifact(
    response: pplx_space_sbx_mgr_client::proto::PrepareTeardownSuspendResponse,
    endpoint_addr: &str,
) -> Result<PublishedLocalArtifact, SubstrateError> {
    let artifact = response
        .published_artifact
        .ok_or_else(|| SubstrateError::Failed {
            message: format!(
                "node-api at {endpoint_addr} reported durable generation suspend without an artifact"
            ),
        })?;
    let origin = pplx_space_sbx_mgr_client::proto::ArtifactOrigin::try_from(artifact.origin)
        .unwrap_or(pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Unspecified);
    if origin != pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend {
        return Err(SubstrateError::Failed {
            message: format!(
                "node-api at {endpoint_addr} reported durable generation suspend with {origin:?} artifact origin"
            ),
        });
    }
    PublishedLocalArtifact::from_published(
        Some(artifact),
        "generation-bound suspend",
        ArtifactKind::Full,
    )
}

pub(crate) fn classify_teardown_suspend_response(
    response: pplx_space_sbx_mgr_client::proto::PrepareTeardownSuspendResponse,
    endpoint_addr: &str,
) -> NodeHeldTeardownSuspend {
    use pplx_space_sbx_mgr_client::proto::TeardownSuspendOutcome;

    let outcome = TeardownSuspendOutcome::try_from(response.outcome)
        .unwrap_or(TeardownSuspendOutcome::Unspecified);
    match outcome {
        TeardownSuspendOutcome::Durable => {
            match published_generation_suspend_artifact(response, endpoint_addr) {
                Ok(artifact) => NodeHeldTeardownSuspend::Durable(artifact),
                Err(error) => NodeHeldTeardownSuspend::Unrecoverable(error.to_string()),
            }
        }
        TeardownSuspendOutcome::Pending => match response.reason {
            None => NodeHeldTeardownSuspend::InProgress,
            Some(reason) => {
                let bounded = pplx_space_grpc_server::truncate_utf8_for_log(
                    &reason,
                    MAX_TEARDOWN_SUSPEND_REASON_BYTES,
                )
                .value;
                NodeHeldTeardownSuspend::Unconfirmed(format!(
                    "node-api pending without a teardown driver: {bounded}"
                ))
            }
        },
        TeardownSuspendOutcome::Superseded => {
            let detail = truncate_optional_reason(response.reason.as_deref())
                .unwrap_or_else(|| "superseded".to_string());
            NodeHeldTeardownSuspend::Superseded(format!(
                "node-api reported generation superseded: {detail}"
            ))
        }
        TeardownSuspendOutcome::Deleted => {
            let detail = truncate_optional_reason(response.reason.as_deref())
                .unwrap_or_else(|| "deleted".to_string());
            NodeHeldTeardownSuspend::Terminated(format!(
                "node-api reported local copy deleted: {detail}"
            ))
        }
        TeardownSuspendOutcome::Unspecified => NodeHeldTeardownSuspend::Unrecoverable(format!(
            "node-api at {endpoint_addr} returned an invalid teardown suspend outcome"
        )),
    }
}

fn truncate_optional_reason(reason: Option<&str>) -> Option<String> {
    reason.map(|value| {
        pplx_space_grpc_server::truncate_utf8_for_log(value, MAX_TEARDOWN_SUSPEND_REASON_BYTES)
            .value
    })
}

pub(crate) fn classify_teardown_suspend_status(
    status: &tonic::Status,
    endpoint_addr: &str,
) -> NodeHeldTeardownSuspend {
    let message = pplx_space_grpc_server::truncate_utf8_for_log(
        status.message(),
        MAX_TEARDOWN_SUSPEND_REASON_BYTES,
    )
    .value;
    let detail = format!(
        "node-api teardown suspend at {endpoint_addr} failed ({}): {message}",
        status.code()
    );
    // Tonic turns channel request timeouts (`TimeoutExpired`) into
    // `Code::Cancelled`. The request was already sent, so `Cancelled`,
    // `Unavailable` and `DeadlineExceeded` leave its admission unknown, and
    // sbx-mgr's `Internal` (a failed database read) doesn't stop a driver an
    // earlier probe started.
    if matches!(
        status.code(),
        tonic::Code::Unavailable
            | tonic::Code::DeadlineExceeded
            | tonic::Code::Cancelled
            | tonic::Code::Internal
    ) {
        NodeHeldTeardownSuspend::Unconfirmed(detail)
    } else {
        NodeHeldTeardownSuspend::Unrecoverable(detail)
    }
}

/// Run a node-held probe's holding-node `lookup` and its `probe` under one
/// `rpc_timeout` budget, so a slow lookup can't push the RPC past the caller's
/// deadline. `lookup` yields the probe target, or an outcome that ends the
/// probe early. Nothing is dispatched before `probe` starts, so a lookup that
/// exhausts the budget is an inconclusive `Unavailable` error, and `probe`
/// gets only the budget the lookup left.
pub async fn run_node_held_probe_within<T, L, P, PF>(
    rpc_timeout: Duration,
    lookup: L,
    probe: P,
) -> Result<NodeHeldTeardownSuspend, SubstrateError>
where
    L: Future<Output = Result<Result<T, NodeHeldTeardownSuspend>, SubstrateError>>,
    P: FnOnce(T, Duration) -> PF,
    PF: Future<Output = NodeHeldTeardownSuspend>,
{
    let deadline = tokio::time::Instant::now() + rpc_timeout;
    let exhausted = || SubstrateError::Unavailable {
        message: format!(
            "holding-node lookup used the whole {rpc_timeout:?} teardown suspend budget"
        ),
    };
    let target = match tokio::time::timeout_at(deadline, lookup).await {
        Ok(found) => match found? {
            Ok(target) => target,
            Err(outcome) => return Ok(outcome),
        },
        Err(_) => return Err(exhausted()),
    };
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    if remaining.is_zero() {
        return Err(exhausted());
    }
    Ok(probe(target, remaining).await)
}

/// Issue one bounded `PrepareTeardownSuspend(BeginOrJoin)` RPC with
/// `x-space-suspend-trigger: system` against `target`.
pub async fn prepare_teardown_suspend_once<A>(
    substrate: &A,
    target: &NodeApiTarget<'_>,
    sandbox_id: SandboxId,
    execution_generation: Option<ExecutionGeneration>,
    rpc_timeout: Duration,
) -> NodeHeldTeardownSuspend
where
    A: SubstrateAdapter + ?Sized,
{
    let Some(execution_generation) = execution_generation else {
        return NodeHeldTeardownSuspend::Unrecoverable(
            "missing execution generation for teardown suspend".to_string(),
        );
    };
    let dispatched = std::sync::atomic::AtomicBool::new(false);
    let probe = async {
        let (endpoint_addr, mut client) =
            match connect_node_api_client_for_target(substrate, target, rpc_timeout).await {
                Ok(connected) => connected,
                Err(error) => {
                    return NodeHeldTeardownSuspend::WorkerUnreachable(format!(
                        "holding node-api unreachable: {error}"
                    ));
                }
            };

        let mut request = tonic::Request::new(
            pplx_space_sbx_mgr_client::proto::PrepareTeardownSuspendRequest {
                sandbox_id: sandbox_id.to_string(),
                execution_generation: execution_generation.get(),
                action: pplx_space_sbx_mgr_client::proto::TeardownSuspendAction::BeginOrJoin as i32,
            },
        );
        request.metadata_mut().insert(
            SUSPEND_TRIGGER_METADATA,
            tonic::metadata::MetadataValue::from_static("system"),
        );

        dispatched.store(true, std::sync::atomic::Ordering::Relaxed);
        match client
            .prepare_teardown_suspend(request)
            .await
            .map(tonic::Response::into_inner)
        {
            Ok(response) => classify_teardown_suspend_response(response, &endpoint_addr),
            Err(status) => classify_teardown_suspend_status(&status, &endpoint_addr),
        }
    };

    match tokio::time::timeout(rpc_timeout, probe).await {
        Ok(outcome) => outcome,
        Err(_) if dispatched.load(std::sync::atomic::Ordering::Relaxed) => {
            NodeHeldTeardownSuspend::Unconfirmed(format!(
                "node-api teardown suspend timed out after {rpc_timeout:?}"
            ))
        }
        Err(_) => NodeHeldTeardownSuspend::WorkerUnreachable(format!(
            "node-api connect timed out after {rpc_timeout:?}"
        )),
    }
}

#[cfg(test)]
mod tests;
