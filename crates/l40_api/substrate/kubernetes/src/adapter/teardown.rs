//! Delete flow: pod identity fences, fenced reads, and execution teardown,
//! including retirement when no active execution remains.

use super::*;
use pplx_space_accounts::NodeId;

mod unfenced;

/// The address a fenced teardown may send its in-VM stop to, derived from the
/// execution row and the pod the fence check already verified.
///
/// This exists because `resolve_pod_ip` is not read-only: on an absent or
/// terminal pod it deletes the object and releases generation tracking, and on
/// a metadata drift it persists replacement identity. Calling it from a fenced
/// teardown lets those mutations run against whatever is current *before* the
/// fence's own preconditioned delete gets a say — the exact ordering the fence
/// exists to prevent. It also asks the database and the apiserver for a row
/// and a pod the fence check just read.
///
/// So the fenced path derives the address itself, from values already in hand,
/// applying the same filters `resolve_pod_ip` applies and none of its writes.
/// Every filter resolves to "no runtime to stop", which is always safe: the
/// teardown proceeds to the pod delete instead of talking to a VM.
///
/// The address is the pod's published IP, or the one the row records for the
/// same pod UID before kubelet publishes it (see [`current_pod_ip_with_source`]).
fn fenced_runtime_pod_ip(
    active: &ActiveExecutionStatusRow,
    live_pod: Option<&SandboxPodView>,
) -> Option<(PodIp, PodIpSource)> {
    if is_suspended_lifecycle(&active.lifecycle) || execution_pod_lookup_in_flight(active.state) {
        return None;
    }
    let live_pod = live_pod?;
    if live_pod.is_deleting()
        || terminal_pod_phase(live_pod).is_some()
        || live_pod.unschedulable_message().is_some()
    {
        return None;
    }
    current_pod_ip_with_source(live_pod, active.pod_uid.as_ref(), active.pod_ip.as_deref())
        .ok()
        .flatten()
}

/// Whether the node reports an ambiguously acknowledged delete as admitted:
/// the requested row is in `deleting`, which sbx-mgr enters
/// only after the delete's refusals pass. A missing row is not proof of
/// admission: node-local files can outlive it. Anything else,
/// including a probe that fails or does not answer in time, means the refusals
/// may not have run.
async fn node_delete_admitted(client: &mut RuntimeClient, sandbox_id: SandboxId) -> bool {
    use pplx_space_sbx_mgr_client::proto::{SandboxLifecycleState, StateRequest};
    let probe = client.sandbox_state(StateRequest {
        sandbox_ids: vec![sandbox_id.to_string()],
    });
    let Ok(Ok(response)) = tokio::time::timeout(TEARDOWN_NODE_DELETE_ADMISSION_PROBE, probe).await
    else {
        return false;
    };
    response.into_inner().sandboxes.iter().any(|sandbox| {
        sandbox.sandbox_id == sandbox_id.to_string()
            && sandbox.lifecycle() == SandboxLifecycleState::Deleting
    })
}

/// What a delete reports when it could not resolve or confirm the runtime it
/// is deleting. Nothing has been torn down at that point: the in-VM delete was
/// not sent, and the pod delete comes after it.
///
/// The cluster delete keeps the sandbox's rows and retries only on the errors
/// that say node-local teardown has not run (`NodeDeleteNotAdmitted` and the
/// two refusals); on any other error it removes the rows anyway. A delete that
/// stopped here with a plain `Failed` therefore left its pod running with no
/// row, which nothing collects. A node-reported address the node could not
/// confirm stopped it this way, and so did a failed pod read. Either way the
/// node never saw the delete, which is what `NodeDeleteNotAdmitted` says, so a
/// delete reports it as that, as it already does when the worker it found is
/// unreachable. An error that already defers keeps its meaning. A retire's
/// errors are unchanged.
fn runtime_unconfirmed(mode: ExecutionTeardown, err: SubstrateError) -> SubstrateError {
    if !mode.sends_sandbox_delete() {
        return err;
    }
    match err {
        SubstrateError::SuspendInFlight { .. }
        | SubstrateError::RetainedFilesystemOnlyCopy { .. }
        | SubstrateError::NodeDeleteNotAdmitted { .. } => err,
        err => SubstrateError::NodeDeleteNotAdmitted {
            message: format!("{err}; node-local delete not sent"),
        },
    }
}

/// Project the world as it is now into the same shape the fence carries, so
/// the two can be compared as whole values rather than field by field. One
/// constructor, so the comparison and every database guard read the same
/// fields.
fn current_execution_identity(
    active: &ActiveExecutionStatusRow,
    live_pod: Option<&SandboxPodView>,
) -> ExecutionIdentity {
    ExecutionIdentity {
        pod_name: PodName::parse(&active.pod_name)
            // The column is written by `sandbox_pod_name`, so this cannot
            // normally fail; a value the newtype rejects is schema drift, and
            // an unparseable name matches no fence, which fails closed.
            .unwrap_or_else(|_| PodName::parse("space-sbx-unparseable").expect("static pod name")),
        generation: Some(active.generation),
        activation_attempt_id: active.activation_attempt_id,
        recorded: RecordedExecution::Read {
            pod_uid: active.pod_uid.clone(),
            route_activation_id: active.route_activation_id,
        },
        pod: match live_pod {
            None => ObservedPod::Absent,
            Some(pod) => match pod.pod_uid() {
                Some(pod_uid) => ObservedPod::Seen {
                    pod_uid,
                    resource_version: pod
                        .resource_version()
                        .and_then(|version| PodResourceVersion::parse(version).ok()),
                    terminal: terminal_pod_phase(pod).is_some(),
                },
                // A live object we cannot identify is not something any fence
                // can be proven against.
                None => ObservedPod::Unobserved,
            },
        },
    }
}

/// What a passing pod-identity fence check proved, carried forward so the
/// teardown's destructive steps are pinned to the execution the caller
/// observed instead of re-asking what is active by the time each one runs.
/// How current the pod read behind a fence check has to be.
///
/// The teardown path may trust the reflector for a pod it will not stop,
/// because its own delete carries the identity as a precondition and so
/// discovers a stale read before mutating anything. A caller-side probe has no
/// such backstop: its answer authorizes a state transition that commits
/// *before* any delete runs, so a cached pod that the apiserver has already
/// replaced would approve a fence the transition then cannot be followed
/// through on. These probes are rare — only revert and reap candidates reach
/// one — so the extra read is bounded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FenceReadFreshness {
    CacheIsEnough,
    MustBeAuthoritative,
}

#[derive(Debug)]
pub(super) struct FencedTeardown {
    /// The identity the fence matched, as the *row* holds it. Carried whole so
    /// both database guards bind the same predicate, and so the UID they bind
    /// is the row's — not the live pod's, which is absent precisely when the
    /// cleanup is most needed.
    identity: ExecutionIdentity,
    /// The address the in-VM stop may use, derived from the pod the fence
    /// verified rather than from whatever is active at stop time, with where it
    /// comes from. A node-reported one is confirmed through the teardown's
    /// worker before use (see [`KubernetesSubstrate::confirmed_fenced_runtime`]).
    /// `None` means there is no runtime to stop and the teardown goes straight
    /// to the pod delete.
    runtime_address: Option<(PodIp, PodIpSource)>,
    /// The pod name, UID and generation of the execution the fence matched,
    /// which a node-reported address is confirmed against.
    pod_name: String,
    pod_uid: Option<PodUid>,
    generation: i64,
    /// The node the execution row places it on, which
    /// [`RetireStopRoute::Node`] stops through.
    node_name: Option<String>,
    observed_updated_at: time::OffsetDateTime,
    /// The pod the check *proved* is there, if any — which is what the delete
    /// carries as its precondition.
    ///
    /// Read from the object the comparison just accepted rather than from the
    /// caller's fence, because those differ exactly where it matters: the
    /// filtered reflector drops terminal pods, so a terminal pod always
    /// arrives behind a name-only fence, and taking the precondition from the
    /// fence would leave it undeletable forever. Deriving it here also keeps
    /// "do we have an identity to delete under" from being a second, separate
    /// judgement that can disagree with the fence check.
    verified_pod_uid: Option<PodUid>,
}

pub(super) enum PodFenceCheck {
    /// Boxed: this variant is much larger than the other two, and the enum is
    /// returned by value from every fence check.
    Holds(Box<FencedTeardown>),
    /// No active execution at all. The retire's goal is already met — another
    /// teardown or a suspend finalizer got there first — so this is success,
    /// not supersession. Calling it a mismatch would make a compensating
    /// caller undo a transition that was correct, which is the opposite of
    /// what the fence is for. Same reading as
    /// [`Self::classify_lost_tracking_release`]'s `None` arm.
    AlreadyRetired,
    Mismatch(PodFenceMismatch),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReleasedAttemptProof {
    Unconfirmed,
    PriorClaim,
    WorkerReceiptAt(time::OffsetDateTime),
}

#[derive(Debug)]
pub struct ReleasedAttemptProbe {
    active: ActiveExecutionStatusRow,
    pod_name: PodName,
    expected_attempt: pplx_space_sandbox_model::SandboxActivationAttemptId,
    observed_updated_at: time::OffsetDateTime,
}

impl ReleasedAttemptProbe {
    pub(crate) fn new(
        active: ActiveExecutionStatusRow,
        pod_name: PodName,
        expected_attempt: pplx_space_sandbox_model::SandboxActivationAttemptId,
        observed_updated_at: time::OffsetDateTime,
    ) -> Self {
        Self {
            active,
            pod_name,
            expected_attempt,
            observed_updated_at,
        }
    }

    pub fn observed_updated_at(&self) -> time::OffsetDateTime {
        self.observed_updated_at
    }
}

#[derive(Debug)]
pub enum CreateRollbackTeardownLock {
    Owned(RetireFence),
    ConfirmReleasedAttempt(Box<ReleasedAttemptProbe>),
    Disowned,
}

impl KubernetesSubstrate {
    /// Verify and lock the active Kubernetes execution inside `tx`.
    pub async fn lock_owned_create_rollback_teardown_in(
        &self,
        tx: &mut pplx_space_postgres_pool::Tx<'_>,
        sandbox_id: SandboxId,
        fence: pplx_space_sandbox_store::create::CreateRollbackFence,
        proof: ReleasedAttemptProof,
    ) -> Result<CreateRollbackTeardownLock, SubstrateError> {
        self.store
            .lock_owned_create_rollback_execution_in(tx, sandbox_id, fence, proof)
            .await
    }

    async fn teardown_worker_with_node_fallback(
        &self,
        pod_ip: PodIp,
        node_name: Option<&str>,
    ) -> Result<(String, RuntimeClient), String> {
        let mut worker = self
            .teardown_worker(pod_ip, RetireStopRoute::Execution, node_name)
            .await;
        if let (Err(err), Some(node)) = (&worker, node_name) {
            let unreachable = err.clone();
            worker = self
                .teardown_worker(pod_ip, RetireStopRoute::Node, Some(node))
                .await
                .map_err(|nc| format!("{unreachable}; {nc}"));
        }
        worker
    }

    /// Ask the worker whether `p` is still the latest completed activation on this pod.
    pub async fn confirm_released_create_attempt_unreplaced(
        &self,
        sandbox_id: SandboxId,
        p: &ReleasedAttemptProbe,
    ) -> Result<bool, SubstrateError> {
        use pplx_space_sandbox_model::SandboxTransitionReceiptKind as Kind;
        use pplx_space_sbx_mgr_client::proto::StateRequest;
        let pod = self
            .read_fenced_pod(
                &p.active,
                &p.pod_name,
                FenceReadFreshness::MustBeAuthoritative,
            )
            .await?;
        if let Some(u) = p.active.pod_uid.as_ref()
            && pod
                .as_deref()
                .and_then(SandboxPodView::uid)
                .is_some_and(|lu| lu != u.as_str())
        {
            return Ok(false);
        }
        let node = p.active.k8s_node_name.as_deref();
        let not_admitted = |message| SubstrateError::NodeDeleteNotAdmitted { message };
        let mut client = if let Some((ip, _)) = fenced_runtime_pod_ip(&p.active, pod.as_deref()) {
            self.teardown_worker_with_node_fallback(ip, node)
                .await
                .map(|(_, c)| c)
                .map_err(not_admitted)?
        } else {
            let Some(n) = node else { return Ok(false) };
            let target = NodeApiTarget {
                managed_by: SpaceNodeManagedBy::Kubernetes,
                role: SpaceNodeRole::Worker,
                direct_endpoint: None,
                substrate_node_id: Some(n),
            };
            let Ok(addr) = self.try_resolve_node_api_endpoint(&target) else {
                return Ok(false);
            };
            Self::worker_client_at(&addr, self.budgets.teardown_worker_connect)
                .await
                .ok_or_else(|| not_admitted(format!("node-api at {addr} unreachable")))?
        };
        let req = StateRequest {
            sandbox_ids: vec![sandbox_id.to_string()],
        };
        let fut = client.sandbox_state(req);
        let resp = match tokio::time::timeout(self.budgets.teardown_node_delete_wait, fut).await {
            Ok(Ok(r)) => r.into_inner(),
            Ok(Err(s)) if s.code() == tonic::Code::NotFound => return Ok(false),
            Ok(Err(s)) => return Err(not_admitted(format!("sandbox {sandbox_id} probe: {s}"))),
            Err(_) => {
                return Err(not_admitted(format!(
                    "sandbox {sandbox_id} probe timed out"
                )));
            }
        };
        let id_str = sandbox_id.to_string();
        let Some(info) = resp.sandboxes.into_iter().find(|s| s.sandbox_id == id_str) else {
            return Ok(false);
        };
        let exp = p.expected_attempt.to_string();
        let uid_ok = p
            .active
            .pod_uid
            .as_ref()
            .is_none_or(|u| info.pod_uid.as_deref().is_none_or(|iu| iu == u.as_str()));
        let gen_ok = info
            .execution_generation
            .is_none_or(|g| g == p.active.generation);
        let route_ok = info
            .activation_attempt_id
            .as_deref()
            .is_none_or(|a| a == exp);
        let receipt_ok = info.transition_receipt.as_ref().is_some_and(|r| {
            r.kind == Kind::ActivationCompleted.as_str()
                && r.execution_generation == p.active.generation
                && r.activation_attempt_id.as_deref() == Some(exp.as_str())
        });
        Ok(uid_ok && gen_ok && route_ok && receipt_ok)
    }

    /// Execute one delete-mode teardown pass against `retire_fence`.
    pub async fn teardown_create_rollback_execution(
        &self,
        sandbox_id: SandboxId,
        retire_fence: &RetireFence,
        claim_slot: Option<&pplx_space_sandbox_store::create::CreateRollbackClaimSlot>,
    ) -> Result<RetireExecutionOutcome, SubstrateError> {
        self.teardown_execution_via_with_claim(
            sandbox_id,
            ExecutionTeardown::Delete,
            retire_fence,
            RetireStopRoute::Execution,
            claim_slot,
        )
        .await
    }
    /// Delete-mode teardown for a sandbox the caller observed with no active
    /// execution, refusing if one exists by the time it runs.
    ///
    /// [`SubstrateAdapter::delete_execution`] is unfenced: it resolves whatever
    /// pod currently backs the sandbox, sends the in-VM delete to it and sweeps
    /// every tracked pod name. That is right for a caller asking for the
    /// sandbox to be gone, and wrong for one tearing down a `stopped` sandbox
    /// on the strength of an earlier read — if a `start` creates an execution
    /// in between, the unfenced path deletes the new pod and erases the rootfs
    /// along with every write since the start.
    ///
    /// This takes the [`RetireFence::NoExecution`] path in delete mode: only
    /// inactive executions' pods are deleted, no in-VM request is sent, and the
    /// tracking clear re-proves the absence inside the lock execution creation
    /// also takes. That clear leaves a `stopped` row placed, as every pod
    /// teardown does, so the node is then released on its own, by
    /// [`K8sStore::release_stopped_evacuation_placement`]: only for a row
    /// still `stopped` with the drain's evacuation marker, a durable pinned
    /// disk artifact and no active execution, still placed on
    /// `source_node_id`, the node the caller confirmed holds the artifact's
    /// rootfs. The first release bumps the placement clock, as
    /// `delete_execution` does; a retry that finds the row already released
    /// leaves it.
    ///
    /// `Ok(true)` when the sandbox was torn down and its node released, or a
    /// retry found both already done. `Ok(false)` leaves the row on its node,
    /// in two cases:
    ///
    /// * An active execution appeared before the teardown, which then deleted
    ///   nothing.
    /// * The release refused after the teardown deleted the inactive
    ///   executions' pods and cleared the tracking: the row no longer
    ///   qualifies (its marker or its durable disk artifact is gone, an
    ///   execution appeared, it moved to another node, or it was deleted).
    ///   The node keeps the rootfs, so nothing is lost.
    ///
    /// Reached through [`Self::delete_execution_retired_by_current_stop`],
    /// `Ok(false)` can also follow that wrapper's committed retirement of the
    /// pre-stop execution.
    pub async fn delete_execution_with_no_active_execution(
        &self,
        sandbox_id: SandboxId,
        source_node_id: NodeId,
    ) -> Result<bool, SubstrateError> {
        let outcome = self
            .teardown_execution(
                sandbox_id,
                ExecutionTeardown::Delete,
                &RetireFence::NoExecution,
            )
            .await?;
        if !matches!(outcome, RetireExecutionOutcome::Retired) {
            return Ok(false);
        }
        self.store
            .release_stopped_evacuation_placement(sandbox_id, source_node_id)
            .await
    }

    /// [`Self::delete_execution_with_no_active_execution`] for a `stopped`
    /// sandbox whose stop left its execution active, which on Kubernetes is
    /// every ordinarily stopped sandbox.
    ///
    /// That execution is retired first, under the same lock execution creation
    /// takes, and only if no active execution postdates the stop and no `start`
    /// holds a live activation attempt on it
    /// ([`K8sStore::retire_executions_predating_current_stop`]). The no-execution
    /// teardown then runs as before: the now-inactive pods are deleted, no
    /// in-VM request is sent, and both the tracking clear and the node release
    /// re-prove the absence. So a `start` that lands at any point still keeps
    /// its pod, its rootfs and its placement; the most it can lose is the
    /// pre-stop execution it would have replaced anyway.
    pub async fn delete_execution_retired_by_current_stop(
        &self,
        sandbox_id: SandboxId,
        source_node_id: NodeId,
    ) -> Result<bool, SubstrateError> {
        if !self
            .store
            .retire_executions_predating_current_stop(sandbox_id)
            .await?
        {
            return Ok(false);
        }
        self.delete_execution_with_no_active_execution(sandbox_id, source_node_id)
            .await
    }

    /// Delete the pod a stopped re-placement left running, once the drain has
    /// settled the row `stopped`.
    ///
    /// That pod runs no VM: its shim materialized the disk and stood a
    /// placeholder task in for the runtime so the stopped wake could confirm
    /// the result through it. Left running, it holds a network slot on the
    /// destination until the next `start`. An ordinarily stopped sandbox's pod
    /// stops running with its VM (the shim ends the task when the VM process
    /// exits), while its execution row stays active until that `start`.
    /// Deleting the pod gives the re-placed sandbox that shape. The shim's
    /// task is detached, so the delete never reaches the sandbox-manager row
    /// the `start` boots from.
    ///
    /// Only the execution the current stop predates is touched
    /// (`execution_predates_current_stop`): a `start` that has already
    /// replaced it owns a newer generation and keeps its pod. A `start` can
    /// also keep the generation: one that finds no pod under the execution's
    /// name creates a new pod under that same name. So the delete is
    /// preconditioned on the UID the execution row recorded, and the apiserver
    /// refuses it for any other pod. Such a `start` records its own pod's UID
    /// while it's still in flight, so an execution carrying an activation
    /// attempt is skipped as well: the materialization's own attempt is
    /// released before the finalize, and any other is a `start` this must not
    /// interrupt. A leftover attempt costs the pod's slot until the next
    /// `start`, and refuses that `start` until the attempt's lease expires,
    /// but never deletes a start's pod. `Ok(false)` when there was nothing
    /// to release: no active execution, one the stop doesn't predate, one
    /// carrying an activation attempt, no recorded UID, no pod under that
    /// name, or one that isn't the recorded pod.
    pub async fn release_stopped_materialization_pod(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<bool, SubstrateError> {
        let Some(execution) = self.store.active_execution_status(sandbox_id).await? else {
            return Ok(false);
        };
        if !self
            .store
            .execution_predates_current_stop(sandbox_id, execution.generation)
            .await?
        {
            return Ok(false);
        }
        if execution.activation_attempt_id.is_some() {
            return Ok(false);
        }
        let Some(pod_uid) = execution.pod_uid else {
            return Ok(false);
        };
        match delete_sandbox_pod_if_uid(&self.k8s, &execution.pod_name, &pod_uid).await {
            Ok(()) => Ok(true),
            Err(err) => match classify_fenced_pod_delete_error(&err) {
                Some(_) => Ok(false),
                None => Err(SubstrateError::Failed {
                    message: format!(
                        "failed to delete stopped materialization pod {}: {err}",
                        execution.pod_name
                    ),
                }),
            },
        }
    }

    /// Check a caller's pod-identity fence before anything destructive runs.
    ///
    /// Two questions, two authorities. The control plane answers "is the
    /// fenced pod still the active execution?" — a successor generation lives
    /// under a different pod name, so no precondition attached to the observed
    /// pod would ever see it. The apiserver answers "is the object at that
    /// name still the one the caller saw?" via UID and, when supplied,
    /// resourceVersion.
    ///
    /// Running this before the in-VM stop is the point: the fence exists to
    /// keep a retire off a sandbox that recovered, and by the time the pod
    /// delete carries its precondition the VM has already been stopped and its
    /// disk backed up. The delete's precondition still matters — it closes the
    /// gap between this check and the delete — but it cannot be the only gate.
    ///
    /// A passing check hands back the facts every later step is pinned to, so
    /// none of them has to re-ask "what is active now?" and get the successor
    /// as an answer.
    pub(super) async fn check_pod_fence(
        &self,
        sandbox_id: SandboxId,
        fence: &PodIdentityFence,
        freshness: FenceReadFreshness,
    ) -> Result<PodFenceCheck, SubstrateError> {
        // One read answers "is the fenced pod still the active execution?" and
        // supplies the generation and runtime the rest of the teardown needs.
        let Some(active) = self.store.active_execution_status(sandbox_id).await? else {
            return Ok(PodFenceCheck::AlreadyRetired);
        };
        let live_pod = self
            .read_fenced_pod(&active, &fence.pod_name, freshness)
            .await?;
        // One comparison, over the whole identity. Every earlier bug on this
        // path was a site that compared a different subset of these fields, or
        // read one of them being absent as "no expectation here".
        let current = current_execution_identity(&active, live_pod.as_deref());
        if let Err(mismatch) = fence.observed().reconcile(&current) {
            if mismatch == PodFenceMismatch::PodIdentityUnverified
                && let Some(observed_uid) = live_pod.as_deref().and_then(SandboxPodView::uid)
            {
                self.hydrate_materialized_pod_uid(
                    sandbox_id,
                    &current_execution_identity(&active, live_pod.as_deref()),
                    observed_uid,
                    live_pod
                        .as_deref()
                        .and_then(SandboxPodView::client_id)
                        .as_ref(),
                    Some(active.updated_at),
                )
                .await;
            }
            return Ok(PodFenceCheck::Mismatch(mismatch));
        }
        Ok(PodFenceCheck::Holds(Box::new(FencedTeardown {
            verified_pod_uid: match &current.pod {
                ObservedPod::Seen { pod_uid, .. } => Some(pod_uid.clone()),
                ObservedPod::Absent | ObservedPod::Unobserved => None,
            },
            identity: current_execution_identity(&active, live_pod.as_deref()),
            runtime_address: fenced_runtime_pod_ip(&active, live_pod.as_deref()),
            pod_name: active.pod_name.as_str().to_owned(),
            pod_uid: active.pod_uid.clone(),
            generation: active.generation,
            node_name: active.k8s_node_name,
            observed_updated_at: active.updated_at,
        })))
    }

    /// The address the fenced teardown stops and deletes the runtime at (see
    /// [`Self::confirmed_runtime`]).
    async fn confirmed_fenced_runtime(
        &self,
        sandbox_id: SandboxId,
        fenced: &FencedTeardown,
        mode: ExecutionTeardown,
        stop_route: RetireStopRoute,
    ) -> Result<Option<PodIp>, SubstrateError> {
        let Some(address) = fenced.runtime_address else {
            return Ok(None);
        };
        let target = PodProxyWaitTarget {
            pod_name: &fenced.pod_name,
            pod_uid: fenced.pod_uid.as_ref().map(PodUid::as_str),
            generation: fenced.generation,
        };
        self.confirmed_runtime(
            sandbox_id,
            address,
            &target,
            fenced.node_name.as_deref(),
            mode,
            stop_route,
        )
        .await
    }

    /// `pod_ip` when the teardown may stop and delete `target`'s runtime
    /// there: a published address as it is, a node-reported one only once the
    /// worker the teardown will use confirms the execution (see
    /// [`Self::runtime_at`]). That is `node_name`'s node-api on the node
    /// route, and on the execution route the address itself, or the node's
    /// node-api when a delete cannot reach it.
    async fn confirmed_runtime(
        &self,
        sandbox_id: SandboxId,
        (pod_ip, source): (PodIp, PodIpSource),
        target: &PodProxyWaitTarget<'_>,
        node_name: Option<&str>,
        mode: ExecutionTeardown,
        stop_route: RetireStopRoute,
    ) -> Result<Option<PodIp>, SubstrateError> {
        if source == PodIpSource::Published {
            return Ok(Some(pod_ip));
        }
        let mut worker = self.teardown_worker(pod_ip, stop_route, node_name).await;
        if worker.is_err()
            && mode.sends_sandbox_delete()
            && stop_route == RetireStopRoute::Execution
        {
            worker = self
                .teardown_worker(pod_ip, RetireStopRoute::Node, node_name)
                .await;
        }
        let (_, mut client) = worker.map_err(|cause| SubstrateError::Failed {
            message: format!(
                "{cause} confirming the node-reported address {pod_ip} of sandbox {sandbox_id}; \
                 keeping execution tracked for retry"
            ),
        })?;
        Self::runtime_at(&mut client, sandbox_id, pod_ip, target).await
    }

    /// The pod object the fence decision is made against.
    ///
    /// The reflector is the cheap read every hot path uses, and a fence check
    /// runs over a candidate set large enough that adding an apiserver GET per
    /// candidate is its own outage risk. For a decision that concludes "no
    /// runtime to stop" the cache is good enough: the only destructive step
    /// left is the delete, and the apiserver evaluates that precondition
    /// itself.
    ///
    /// It is not good enough when the decision is about to authorize a
    /// blocking in-VM stop. A lagging cache can still match a fence the
    /// apiserver would reject — a same-name replacement, or the same pod
    /// having moved on — and by the time the delete says so the VM is already
    /// stopped. So a cached object that *would* authorize a stop is re-read
    /// authoritatively, which bounds the extra GET to candidates that actually
    /// have a live runtime. A cache miss is re-read for the same reason it
    /// always was: treating "not cached" as "no pod" would silently pass the
    /// fence.
    async fn read_fenced_pod(
        &self,
        active: &ActiveExecutionStatusRow,
        pod_name: &PodName,
        freshness: FenceReadFreshness,
    ) -> Result<Option<Arc<SandboxPodView>>, SubstrateError> {
        let cached = self.lookup_sandbox_pod(pod_name.as_str());
        let authorizes_stop = cached
            .as_deref()
            .is_some_and(|pod| fenced_runtime_pod_ip(active, Some(pod)).is_some());
        if cached.is_some() && !authorizes_stop && freshness == FenceReadFreshness::CacheIsEnough {
            return Ok(cached);
        }
        fetch_sandbox_pod_uncached(&self.k8s, pod_name.as_str())
            .await
            .map_err(|err| SubstrateError::Failed {
                message: format!("failed to read fenced sandbox pod: {err}"),
            })
    }

    /// Record the UID of a live pod that no fence can describe.
    ///
    /// A name-only fence refuses a live pod, which is correct but not by
    /// itself convergent: if pod creation succeeded and the process died
    /// before persisting the pod's metadata, nothing else ever writes that
    /// UID, so every later candidate carries the same unusable fence and the
    /// execution is never cleaned up — worse than the unfenced retire this
    /// replaced, which at least made progress.
    ///
    /// Writing the UID here is the create path's missed write, made
    /// generation-scoped so it cannot land on a successor. It authorizes
    /// nothing on its own: this call is refusing the teardown, and the *next*
    /// candidate select carries the UID into a fence that can be enforced.
    async fn hydrate_materialized_pod_uid(
        &self,
        sandbox_id: SandboxId,
        identity: &ExecutionIdentity,
        observed_uid: &str,
        observed_client: Option<&pplx_space_accounts::ClientId>,
        expected_updated_at: Option<time::OffsetDateTime>,
    ) {
        match self
            .store
            .backfill_missing_pod_uid_at(
                sandbox_id,
                identity,
                observed_uid,
                observed_client,
                expected_updated_at,
            )
            .await
        {
            Ok(_) => tracing::info!(
                sandbox_id = %sandbox_id,
                generation = ?identity.generation,
                "recorded the pod uid a name-only fence could not verify; the next sweep \
                 can fence on it"
            ),
            Err(error) => tracing::warn!(
                sandbox_id = %sandbox_id,
                generation = ?identity.generation,
                %error,
                "failed to record the pod uid a name-only fence could not verify; cleanup \
                 will keep deferring until it lands"
            ),
        }
    }

    /// [`Self::teardown_execution_via`] on [`RetireStopRoute::Execution`]: the
    /// in-VM requests go to the pod's own IP.
    pub(super) fn teardown_execution<'a>(
        &'a self,
        sandbox_id: SandboxId,
        mode: ExecutionTeardown,
        fence: &'a RetireFence,
    ) -> impl Future<Output = Result<RetireExecutionOutcome, SubstrateError>> + 'a {
        self.teardown_execution_via(sandbox_id, mode, fence, RetireStopRoute::Execution)
    }

    /// Shared body of [`SubstrateAdapter::delete_execution`] and
    /// [`SubstrateAdapter::retire_execution`]; `mode` decides whether the
    /// in-VM cleanup also destroys node-local sandbox state, `fence` pins
    /// the whole teardown to one observed pod identity (see
    /// [`Self::check_pod_fence`]), and `stop_route` picks the worker the
    /// in-VM requests go to.
    pub(super) async fn teardown_execution_via(
        &self,
        sandbox_id: SandboxId,
        mode: ExecutionTeardown,
        fence: &RetireFence,
        stop_route: RetireStopRoute,
    ) -> Result<RetireExecutionOutcome, SubstrateError> {
        self.teardown_execution_via_with_claim(sandbox_id, mode, fence, stop_route, None)
            .await
    }

    async fn teardown_execution_via_with_claim(
        &self,
        sandbox_id: SandboxId,
        mode: ExecutionTeardown,
        fence: &RetireFence,
        stop_route: RetireStopRoute,
        claim_slot: Option<&pplx_space_sandbox_store::create::CreateRollbackClaimSlot>,
    ) -> Result<RetireExecutionOutcome, SubstrateError> {
        let sandbox_uuid = sandbox_id;
        let pod_fence = match fence {
            RetireFence::Unobserved => None,
            RetireFence::NoExecution => {
                // Having observed no execution authorizes exactly one thing:
                // clearing the placement state such a sandbox is left holding.
                // Not the in-VM stop, and not the tracked-pod sweep — both act
                // on objects this caller never saw, and the pod list would
                // include a successor's.
                return self
                    .retire_with_no_active_execution(sandbox_id, mode, claim_slot)
                    .await;
            }
            RetireFence::Pod(pod_fence) => Some(pod_fence),
        };
        let fenced = match pod_fence {
            Some(pod_fence) => match self
                .check_pod_fence(sandbox_id, pod_fence, FenceReadFreshness::CacheIsEnough)
                .await?
            {
                PodFenceCheck::AlreadyRetired => {
                    return self
                        .retire_with_no_active_execution(sandbox_id, mode, claim_slot)
                        .await;
                }
                PodFenceCheck::Mismatch(mismatch) => {
                    return Ok(self.refuse_fenced_teardown(
                        sandbox_id,
                        pod_fence,
                        mismatch,
                        TeardownProgress::NothingMutated,
                    ));
                }
                PodFenceCheck::Holds(fenced) => Some(fenced),
            },
            None => None,
        };
        // A fenced teardown already has its address, derived from the pod the
        // fence verified. The unfenced path resolves one now: best-effort, and
        // never letting a missing runtime block the teardown. When the tracked
        // pod has nothing to talk to — no IP yet, or `Pending+Unschedulable` —
        // `confirmed_unfenced_runtime` returns `Unavailable`; treat that as "no live
        // runtime" and fall through to the pod-delete loop instead of
        // short-circuiting. Genuine infra faults still propagate, and a delete
        // reports them as not admitted (see `runtime_unconfirmed`).
        let pods_deleted = claim_slot.is_some_and(|s| s.are_pods_deleted());
        let already_admitted = pod_fence.is_some()
            && mode == ExecutionTeardown::Delete
            && claim_slot.is_some_and(|s| s.is_worker_delete_admitted());
        let mut unfenced_resolved = None;
        let pod_ip = match &fenced {
            Some(_) if pods_deleted || already_admitted => None,
            Some(fenced) => self
                .confirmed_fenced_runtime(sandbox_id, fenced, mode, stop_route)
                .await
                .map_err(|err| runtime_unconfirmed(mode, err))?,
            None => match self
                .confirmed_unfenced_runtime(sandbox_uuid, mode, stop_route, &mut unfenced_resolved)
                .await
            {
                Ok(pod_ip) => pod_ip,
                Err(err) if delete_can_skip_runtime_cleanup(&err) => {
                    tracing::info!(
                        sandbox_id = %sandbox_id,
                        reason = %err,
                        "tracked sandbox pod has no reachable runtime; skipping in-VM cleanup and deleting pod object"
                    );
                    None
                }
                Err(err) => return Err(runtime_unconfirmed(mode, err)),
            },
        };
        // Tracks whether anything has actually been done yet, so a refusal
        // arriving later can tell a compensating caller whether undoing its
        // own transition is still honest.
        let mut progress = TeardownProgress::NothingMutated;
        if already_admitted {
            progress = TeardownProgress::RuntimeStopped;
        } else if let Some(pod_ip) = pod_ip {
            // Retire preserves the stopped local disk by stopping the runtime
            // and enqueueing an explicit current-instance backup before pod
            // tracking is forgotten. Once tracking is inactive, the
            // failed-cleanup retry scan no longer has a source execution to
            // address; abort on stop/backup failure so the retry loop keeps the
            // pod and execution row visible. Delete goes straight to sbx-mgr's
            // guarded delete: a pre-delete Stop would turn an in-flight
            // `Suspending` row into `Stopping` and erase the publication fence.
            let node_name = fenced
                .as_ref()
                .and_then(|fenced| fenced.node_name.as_deref());
            let mut worker = self.teardown_worker(pod_ip, stop_route, node_name).await;
            // A delete must reach sbx-mgr to be admitted. The pod's IP reaches
            // it only through the pod's own network namespace, which a dead VM
            // can take with it while the node itself answers (a runtime crash,
            // or a quarantined sandbox an operator then discarded). The node's
            // node-api, found by the execution's node name, still reaches the
            // same sbx-mgr, which admits the delete or refuses it as before.
            if worker.is_err()
                && mode.sends_sandbox_delete()
                && stop_route == RetireStopRoute::Execution
            {
                // A fenced teardown stays pinned to the node its fence read:
                // asking what is active now could name a successor. Only an
                // unfenced delete, which targets whatever execution backs the
                // sandbox, reads the execution's node here.
                let execution_node = match (&fenced, node_name) {
                    (Some(_), node) => node.map(str::to_owned),
                    (None, _) => {
                        let active = self.store.active_execution_status(sandbox_id).await?;
                        match (active, unfenced_resolved) {
                            (Some(active), Some((g, r_uid, r_node)))
                                if active.generation == g
                                    && !crate::is_suspended_lifecycle(&active.lifecycle)
                                    && !active.records_stopped_runtime_upgrade
                                    && (active.pod_uid.is_none() || active.pod_uid == r_uid)
                                    && (active.k8s_node_name.is_none()
                                        || r_node.is_none()
                                        || active.k8s_node_name == r_node) =>
                            {
                                active.k8s_node_name.or(r_node)
                            }
                            _ => None,
                        }
                    }
                };
                if let Some(node) = execution_node.as_deref() {
                    let unreachable = worker.as_ref().err().cloned().unwrap_or_default();
                    worker = self
                        .teardown_worker(pod_ip, RetireStopRoute::Node, Some(node))
                        .await
                        .map_err(|node_cause| format!("{unreachable}; {node_cause}"));
                }
            }
            if let Ok((endpoint_addr, mut client)) = worker {
                if mode.sends_sandbox_stop() {
                    let stop_result = client
                        .stop_sandbox(pplx_space_sbx_mgr_client::proto::StopRequest {
                            sandbox_id: sandbox_id.to_string(),
                            template_filter: None,
                            blocking: true,
                            immediate_kill: false,
                        })
                        .await;
                    if let Err(err) = stop_result {
                        return Err(SubstrateError::Failed {
                            message: format!(
                                "in-VM stop failed during execution retire; keeping execution tracked for retry: {err}"
                            ),
                        });
                    }
                    // Past this point the sandbox is stopped whatever any
                    // later fence check says, so a refusal from here on must
                    // not read as "nothing happened".
                    progress = TeardownProgress::RuntimeStopped;
                    match enqueue_artifact_backup_with_client(
                        &mut client,
                        &endpoint_addr,
                        sandbox_id,
                        ArtifactKind::Disk,
                        BackupSource::CurrentInstance,
                    )
                    .await
                    {
                        Ok(_) => {}
                        Err(err) if retire_can_skip_backup_enqueue_error(&err) => {
                            tracing::info!(
                                sandbox_id = %sandbox_id,
                                error = %err,
                                "stopped-disk backup skipped during execution retire because \
                                 sbx-mgr has no sandbox row or terminally refused the backup"
                            );
                        }
                        Err(err) => {
                            return Err(SubstrateError::Failed {
                                message: format!(
                                    "stopped-disk backup enqueue failed during execution retire; keeping execution tracked for retry: {err}"
                                ),
                            });
                        }
                    }
                }
                if mode.sends_sandbox_delete() {
                    Self::admit_rollback_dispatch(claim_slot)?;
                    let node_delete_wait = self.budgets.teardown_node_delete_wait;
                    let node_delete = tokio::time::timeout(
                        node_delete_wait,
                        client.delete_sandbox(pplx_space_sbx_mgr_client::proto::DeleteRequest {
                            sandbox_id: sandbox_id.to_string(),
                            template_filter: None,
                            blocking: false,
                            discard_retained_filesystem_reason: None,
                        }),
                    )
                    .await;
                    let error = match node_delete {
                        Ok(Ok(_)) => None,
                        Ok(Err(error)) => Some(error),
                        Err(_elapsed) => Some(tonic::Status::deadline_exceeded(
                            "node-local delete admission did not answer within its wait budget",
                        )),
                    };
                    if let Some(error) = error {
                        match classify_sandbox_delete_rpc_error(&error) {
                            SandboxDeleteRpcErrorDisposition::DeferTeardown => {
                                Self::clear_rollback_dispatch(claim_slot);
                                return Err(SubstrateError::SuspendInFlight {
                                    message: format!(
                                        "sandbox {sandbox_id} node-local delete deferred while suspend publication is pending: {error}"
                                    ),
                                });
                            }
                            SandboxDeleteRpcErrorDisposition::RetainedFilesystemOnlyCopy => {
                                Self::clear_rollback_dispatch(claim_slot);
                                return Err(SubstrateError::RetainedFilesystemOnlyCopy {
                                    message: format!(
                                        "sandbox {sandbox_id} node-local delete refused because the retained filesystem may be the only copy: {error}"
                                    ),
                                });
                            }
                            SandboxDeleteRpcErrorDisposition::ProbeAdmission => {
                                // A lost reply does not cancel durable cleanup.
                                // Conversely, a transport or storage error is
                                // not evidence that admission ever happened.
                                if !node_delete_admitted(&mut client, sandbox_id).await {
                                    Self::clear_rollback_dispatch(claim_slot);
                                    return Err(SubstrateError::NodeDeleteNotAdmitted {
                                        message: format!(
                                            "sandbox {sandbox_id} node-local delete admission is unconfirmed; keeping execution tracked for retry: {error}"
                                        ),
                                    });
                                }
                                tracing::debug!(
                                    sandbox_id = %sandbox_id,
                                    error = %error,
                                    "confirmed node-local delete admission after an ambiguous reply"
                                );
                            }
                        }
                    }
                    progress = TeardownProgress::RuntimeStopped;
                    if let Some(slot) = claim_slot {
                        slot.mark_worker_delete_admitted();
                    }
                }
            } else if let Err(cause) = worker {
                if mode.sends_sandbox_delete() {
                    return Err(SubstrateError::NodeDeleteNotAdmitted {
                        message: format!(
                            "{cause} for node-local delete admission; keeping execution tracked for retry"
                        ),
                    });
                }
                if mode.requires_stop_success() {
                    return Err(SubstrateError::Failed {
                        message: format!(
                            "{cause} for in-VM stop during execution retire; \
                             keeping execution tracked for retry"
                        ),
                    });
                }
            }
        }

        let placement_clock = if mode.preserves_placement_freshness() {
            PlacementClock::Preserve
        } else {
            PlacementClock::Bump
        };

        // A fenced teardown deletes exactly the pod the caller observed, under
        // its precondition, and nothing else. The unfenced loop below sweeps
        // every *tracked* name, which on a race includes a successor
        // generation's pod — a name the caller never saw and no precondition
        // attached to the observed pod could protect.
        if let Some((fence, fenced)) = pod_fence.zip(fenced.as_ref()) {
            // The check proved no pod, which means it held because the pod was
            // *absent* — and between that check and here it can materialize.
            // There is nothing to precondition on, so there is nothing safe to
            // delete: an unconditional delete would remove a live pod nobody
            // identified. Releasing tracking would be no
            // better — a materialized pod with no active execution row is an
            // orphan the failed-cleanup pass can no longer collect — so absence
            // is re-proven authoritatively first, as late as possible.
            if fenced.verified_pod_uid.is_none()
                && let Some(materialized) =
                    fetch_sandbox_pod_uncached(&self.k8s, fence.pod_name.as_str())
                        .await
                        .map_err(|err| SubstrateError::Failed {
                            message: format!("failed to re-read an unfenceable sandbox pod: {err}"),
                        })?
            {
                if let Some(observed_uid) = materialized.uid() {
                    self.hydrate_materialized_pod_uid(
                        sandbox_id,
                        &fenced.identity,
                        observed_uid,
                        materialized.client_id().as_ref(),
                        Some(fenced.observed_updated_at),
                    )
                    .await;
                }
                return Ok(self.refuse_fenced_teardown(
                    sandbox_id,
                    fence,
                    PodFenceMismatch::PodIdentityUnverified,
                    progress,
                ));
            }
            if let Some(pod_uid) = fenced.verified_pod_uid.as_ref().filter(|_| !pods_deleted) {
                Self::admit_rollback_dispatch(claim_slot)?;
                match delete_sandbox_pod_fenced(
                    &self.k8s,
                    &fence.pod_name,
                    pod_uid,
                    fence.resource_version.as_ref(),
                )
                .await
                .map_err(|err| SubstrateError::Failed {
                    message: format!("failed to delete fenced sandbox pod: {err}"),
                })? {
                    // A delete that removed the object is destructive too, so
                    // a refusal from here on must not report otherwise. Never
                    // downgrades a stop that already ran.
                    FencedPodDeleteOutcome::Deleted => {
                        if mode.sends_sandbox_delete()
                            || progress == TeardownProgress::NothingMutated
                        {
                            progress = TeardownProgress::PodDeleted;
                        }
                        if let Some(slot) = claim_slot {
                            slot.mark_pod_deleted();
                        }
                    }
                    FencedPodDeleteOutcome::NotFound => Self::clear_rollback_dispatch(claim_slot),
                    FencedPodDeleteOutcome::PreconditionFailed => {
                        Self::clear_rollback_dispatch(claim_slot);
                        return Ok(self.refuse_fenced_teardown(
                            sandbox_id,
                            fence,
                            self.classify_delete_precondition_rejection(pod_uid, &fence.pod_name)
                                .await,
                            progress,
                        ));
                    }
                }
            }
            // Strictly-older generations are provably not the successor, and
            // nothing else reliably collects them once this sandbox leaves the
            // failed-cleanup scan. The successor's own generation is excluded
            // by the bound, not by a name comparison.
            let older_pods = self
                .store
                .tracked_execution_pod_names_before_generation(
                    sandbox_id,
                    fenced.identity.generation.unwrap_or(i64::MIN),
                )
                .await?;
            if !pods_deleted && !older_pods.is_empty() {
                Self::admit_rollback_dispatch(claim_slot)?;
                self.sweep_tracked_pods(older_pods, claim_slot).await?;
            }
            if let Some(slot) = claim_slot {
                slot.mark_pods_deleted();
            }

            // Generation-guarded, so a successor installed while this teardown
            // ran keeps its execution row instead of being retired out from
            // under itself. The guard is a CAS, which makes this the one step
            // that closes its own window rather than narrowing it.
            if !self
                .store
                .forget_fenced_pod_tracking(sandbox_uuid, &fenced.identity, placement_clock)
                .await?
            {
                let out = self
                    .classify_lost_tracking_release(sandbox_id, fence, progress)
                    .await?;
                if out == RetireExecutionOutcome::Retired
                    && let Some(slot) = claim_slot
                {
                    slot.mark_teardown_confirmed();
                }
                return Ok(out);
            }
            if let Some(slot) = claim_slot {
                slot.mark_teardown_confirmed();
            }
            return Ok(RetireExecutionOutcome::Retired);
        }

        self.finish_unfenced_teardown(sandbox_uuid, placement_clock)
            .await
    }

    /// The worker a teardown sends its in-VM requests to, with the address it
    /// dialed, or why there is none to reach.
    ///
    /// The node route resolves the node's node-api from the reflector only:
    /// it is taken right after that node answered a probe, so a node-api
    /// that is not ready now fails this attempt rather than holding the
    /// caller's tick, and the caller retries. It needs the node a pod fence
    /// verified: an unfenced teardown has none, so it fails as for an
    /// execution that names no node.
    async fn teardown_worker(
        &self,
        pod_ip: PodIp,
        stop_route: RetireStopRoute,
        node_name: Option<&str>,
    ) -> Result<(String, RuntimeClient), String> {
        let connect_timeout = self.budgets.teardown_worker_connect;
        match stop_route {
            RetireStopRoute::Execution => {
                let port = self.k8s.sandbox_proxy_port;
                let client = Self::pod_worker_client(pod_ip, port, connect_timeout)
                    .await
                    .ok_or_else(|| "pod worker unreachable".to_string())?;
                Ok((format!("{pod_ip}:{port}"), client))
            }
            RetireStopRoute::Node => {
                let node_name =
                    node_name.ok_or_else(|| "the execution names no node".to_string())?;
                self.node_worker_client(node_name).await
            }
        }
    }

    /// Idempotent best-effort delete of each tracked pod name. An already-gone
    /// pod is the expected case, not a failure.
    pub(crate) async fn delete_tracked_pods(
        &self,
        pod_names: Vec<String>,
    ) -> Result<(), SubstrateError> {
        for pod_name in pod_names {
            if let Err(err) = delete_sandbox_pod(&self.k8s, &pod_name).await
                && !is_not_found_error(&err)
            {
                return Err(SubstrateError::Failed {
                    message: format!("failed to delete sandbox pod {pod_name}: {err}"),
                });
            }
        }
        Ok(())
    }

    async fn sweep_tracked_pods(
        &self,
        pod_names: Vec<String>,
        claim_slot: Option<&pplx_space_sandbox_store::create::CreateRollbackClaimSlot>,
    ) -> Result<(), SubstrateError> {
        for pod_name in pod_names {
            match delete_sandbox_pod(&self.k8s, &pod_name).await {
                Ok(()) => {
                    if let Some(s) = claim_slot {
                        s.mark_pod_deleted();
                    }
                }
                Err(err) if is_not_found_error(&err) => {}
                Err(err) => {
                    let message = format!("failed to delete sandbox pod {pod_name}: {err}");
                    return Err(SubstrateError::Failed { message });
                }
            }
        }
        Ok(())
    }

    /// Decide what a lost tracking-release CAS means.
    ///
    /// Losing it is not automatically a supersession. The teardown's own
    /// `resolve_pod_ip` releases tracking when it finds the pod
    /// authoritatively absent, so an ordinary already-gone pod reaches the CAS
    /// with nothing left to claim. Reporting that as a defer would tell the
    /// sweeper nothing was torn down while the execution had in fact just been
    /// retired, and meter a pod-identity race that never happened. Only an
    /// execution that is *active under another generation* is a supersession.
    async fn classify_lost_tracking_release(
        &self,
        sandbox_id: SandboxId,
        fence: &PodIdentityFence,
        progress: TeardownProgress,
    ) -> Result<RetireExecutionOutcome, SubstrateError> {
        match self.store.active_execution_status(sandbox_id).await? {
            None => Ok(RetireExecutionOutcome::Retired),
            Some(active) => {
                let attempt_cleared = active.pod_name == fence.pod_name.as_str()
                    && fence.generation.is_none_or(|g| g == active.generation)
                    && fence.recorded.pod_uid() == active.pod_uid.as_ref()
                    && fence.recorded.route_activation_id() == active.route_activation_id
                    && fence.activation_attempt_id != active.activation_attempt_id;
                let mismatch = if attempt_cleared {
                    PodFenceMismatch::ActivationAttemptChanged
                } else {
                    PodFenceMismatch::ExecutionSuperseded
                };
                Ok(self.refuse_fenced_teardown(sandbox_id, fence, mismatch, progress))
            }
        }
    }

    fn clear_rollback_dispatch(
        claim_slot: Option<&pplx_space_sandbox_store::create::CreateRollbackClaimSlot>,
    ) {
        if let Some(slot) = claim_slot {
            slot.clear_unconfirmed_dispatch();
        }
    }

    fn admit_rollback_dispatch(
        claim_slot: Option<&pplx_space_sandbox_store::create::CreateRollbackClaimSlot>,
    ) -> Result<(), SubstrateError> {
        if claim_slot.is_some_and(|slot| !slot.try_mark_destructive_dispatched()) {
            return Err(SubstrateError::Failed {
                message: "create rollback cancelled".to_string(),
            });
        }
        Ok(())
    }

    /// Finish a teardown that found no active execution.
    ///
    /// Both ways of arriving here — a caller that observed no execution, and a
    /// fence whose row went inactive since — leave the same two jobs, and must
    /// do both. Pods recorded on *inactive* rows, then the placement state the
    /// sandbox is left holding; without the second a revert can leave a
    /// dormant `suspended` row still marked as placed, holding a pool slot. No successor can own one, because a
    /// successor's pod is on the active row, and nothing else retries them:
    /// the failed-cleanup pass selects active rows only. That is where a
    /// create cleanup leaves an orphan when it marks its row inactive and then
    /// fails its best-effort delete, and an orphan pod holds a VM and node
    /// capacity until the node is recycled.
    ///
    /// One function so the two paths cannot answer this differently.
    async fn retire_with_no_active_execution(
        &self,
        sandbox_id: SandboxId,
        mode: ExecutionTeardown,
        claim_slot: Option<&pplx_space_sandbox_store::create::CreateRollbackClaimSlot>,
    ) -> Result<RetireExecutionOutcome, SubstrateError> {
        // Pods first, tracking second. The rows naming these pods are what a
        // later attempt would read to find them again, so clearing tracking
        // ahead of a delete that then fails strands the pod with nothing left
        // pointing at it — the failed-cleanup pass selects active rows only.
        // Deleting first is safe in the other direction: a successor's pod is
        // recorded on the *active* row, so nothing here can be one, even if an
        // execution appears while this runs.
        let inactive = self.store.inactive_execution_pod_names(sandbox_id).await?;
        if !claim_slot.is_some_and(|s| s.are_pods_deleted()) && !inactive.is_empty() {
            Self::admit_rollback_dispatch(claim_slot)?;
            self.sweep_tracked_pods(inactive, claim_slot).await?;
            if let Some(slot) = claim_slot {
                slot.mark_pods_deleted();
            }
        }
        // Then the placement state the sandbox is left holding. The clear
        // re-proves the absence inside its own lock, so an execution created
        // since claims nothing — and its refusal is the one way this path
        // still reports a mismatch.
        let placement_clock = if mode.preserves_placement_freshness() {
            PlacementClock::Preserve
        } else {
            PlacementClock::Bump
        };
        if !self
            .store
            .forget_pod_tracking_if_no_active_execution(sandbox_id, placement_clock)
            .await?
        {
            tracing::info!(
                sandbox_id = %sandbox_id,
                "an execution appeared while retiring a sandbox that had none; \
                 refusing the teardown"
            );
            return Ok(RetireExecutionOutcome::PodIdentityChanged {
                mismatch: PodFenceMismatch::ExecutionMissing,
                progress: TeardownProgress::NothingMutated,
            });
        }
        if let Some(slot) = claim_slot {
            slot.mark_teardown_confirmed();
        }
        Ok(RetireExecutionOutcome::Retired)
    }

    /// Turn the apiserver's one 409 into the two things it can actually mean.
    ///
    /// A preconditioned delete is rejected both when the pod the caller
    /// observed simply moved — a Pending pod coming up changes its
    /// resourceVersion — and when a different pod now holds that name. Those
    /// call for opposite decisions from a caller that has already stopped a
    /// runtime and is deciding whether to undo its own state transition: the
    /// first says the sandbox it stopped is the live one, the second says it
    /// stopped a predecessor. Picking either as the default is wrong half the
    /// time, so read the object and answer with the unambiguous mismatch. The
    /// read is authoritative and only happens on a 409, which is rare.
    async fn classify_delete_precondition_rejection(
        &self,
        fenced_uid: &PodUid,
        pod_name: &PodName,
    ) -> PodFenceMismatch {
        match fetch_sandbox_pod_uncached(&self.k8s, pod_name.as_str()).await {
            // Gone between the rejection and this read: whatever the 409 was
            // about, the object the caller wanted removed is not there. Report
            // it as the pod having changed, which is the conservative half.
            Ok(None) => PodFenceMismatch::PodUidChanged,
            Ok(Some(pod)) => match pod.uid() {
                Some(uid) if uid == fenced_uid.as_str() => {
                    PodFenceMismatch::PodResourceVersionChanged
                }
                Some(_) => PodFenceMismatch::PodUidChanged,
                // An object with no UID is not something to reason about.
                None => PodFenceMismatch::PodIdentityUnverified,
            },
            Err(err) => {
                tracing::info!(
                    pod_name = %pod_name,
                    error = %err,
                    "could not read the pod behind a rejected delete precondition; \
                     treating it as replaced, which is the half that defers"
                );
                PodFenceMismatch::DeletePreconditionRejected
            }
        }
    }

    /// Log and report a teardown the fence refused. Every refusal path funnels
    /// through here so they all leave the same trace and none can drift into
    /// reporting a teardown that did not happen.
    fn refuse_fenced_teardown(
        &self,
        sandbox_id: SandboxId,
        fence: &PodIdentityFence,
        mismatch: PodFenceMismatch,
        progress: TeardownProgress,
    ) -> RetireExecutionOutcome {
        tracing::info!(
            sandbox_id = %sandbox_id,
            pod_name = %fence.pod_name,
            mismatch = %mismatch,
            progress = ?progress,
            "pod-identity fence rejected an execution teardown; the sandbox changed \
             since the caller observed it, so nothing further was torn down"
        );
        RetireExecutionOutcome::PodIdentityChanged { mismatch, progress }
    }
}
