//! The `UpgradeRuntime` and `GetRuntimeUpgrade` RPCs.
//!
//! On Kubernetes a sandbox's microVM launches in its pod's shim at container
//! create, so a runtime upgrade runs there too: the pod's `runtime-upgrade`
//! checkpoint makes the shim call `UpgradeRuntime` with the cold start it
//! would otherwise send as a `Start`, carrying the pod's network namespace
//! and route identity. That caller can't do anything else afterwards, so the
//! RPC does the whole of what the pod needs under one upgrade lock: stage a
//! suspended sandbox placed away from its checkpoint, upgrade, and for a
//! started target hand back the running execution, activating a sandbox that
//! was already on the target. The control plane can't see the response, so it
//! reads the outcome from `GetRuntimeUpgrade`, which names the attempt each
//! outcome was recorded for. With attempt finality on, a rollback or final
//! refusal is final for that attempt: a failed create leaves the pod pending,
//! and kubelet's retries of it run as the same attempt, so they get the
//! recorded failure back (see the parent module). So is a started target's
//! activation refused with a [`Refusal::Final`] once the operation reached
//! its target: the node records the refusal for that attempt and reports it.
//!
//! Which refusal is final is decided once, where it's produced, as a
//! [`Refusal`]; only a final one ([`Refusal::Final`], or [`Refusal::FinalOn`]
//! when it was decided from the sandbox's row) is ever recorded. Staging
//! belongs to the restore path, whose refusals depend on copies and transfers
//! the upgrade doesn't own, so none is final. What the store checks when it
//! writes a record (the sandbox is still the row a [`Refusal::FinalOn`] was
//! decided from, the operation's final outcomes asked for the same request,
//! and the operation still holds no outcome the record would contradict)
//! isn't a second policy: a record it declines leaves the refusal the answer,
//! and a retry decides it again.

use tonic::metadata::MetadataMap;
use tonic::{Extensions, Request, Response, Status};

use super::{
    Refusal, RuntimeUpgradeOutcome, RuntimeUpgradeRequest, parse_operation_id, parse_request,
    parse_sandbox_id,
};
use crate::db::{
    RuntimeUpgradeActivationClaim, RuntimeUpgradePhase, RuntimeUpgradeStatus,
    RuntimeUpgradeTargetState, SandboxRow,
};
use crate::proto::{
    AbandonRuntimeUpgradeRequest, AbandonRuntimeUpgradeResponse, GetRuntimeUpgradeRequest,
    GetRuntimeUpgradeResponse, RuntimeUpgradeStageFrom, StartRequest, StartResponse,
    UpgradeRuntimeRequest, UpgradeRuntimeResponse,
};
use crate::state::SandboxState;
use pplx_space_node_model::NodeManagedBy;
use pplx_space_sandbox_model::SpaceApiRouteIdentity;

#[cfg(test)]
pub(in crate::service::runtime_upgrade) mod tests;

/// The staging `Start` for a suspended sandbox absent from the node: the
/// upgrade's own start, as a restore from `stage_from`'s checkpoint. A blank
/// storage URI is refused by the staging `Start`'s own parsing.
fn staging_start(start: &StartRequest, stage_from: &RuntimeUpgradeStageFrom) -> StartRequest {
    StartRequest {
        sandbox_id: start.sandbox_id.clone(),
        vcpu: start.vcpu,
        memory_mib: start.memory_mib,
        checkpoint: Some(crate::service::create_support::SUSPEND_CHECKPOINT.to_string()),
        blocking: false,
        netns_path: start.netns_path.clone(),
        suspend_restore_storage_uri: Some(stage_from.suspend_restore_storage_uri.clone()),
        suspend_restore_source_node: stage_from.suspend_restore_source_node.clone(),
        route_identity: start.route_identity.clone(),
        activation_auto_lifecycle: start.activation_auto_lifecycle.clone(),
        operation_activation_attempt_id: start.operation_activation_attempt_id.clone(),
        ..Default::default()
    }
}

/// Which pod's execution `sandbox` runs, as far as the caller is concerned.
/// Only [`PodOwnership::Caller`] is handed the execution, and only
/// [`PodOwnership::Another`] is a fact a final refusal may rest on: the
/// caller would release its pod on one, so a row that leaves the owner in
/// doubt is [`PodOwnership::Unknown`], which a retry decides again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PodOwnership {
    /// The caller's pod and execution generation, or a caller that isn't a
    /// pod ([`is_pod_caller`]; an operator upgrading a Direct sandbox, whose
    /// route identity is Direct or absent and has no pod UID field), which is
    /// answered with whatever execution runs.
    Caller,
    /// A pod other than the one the caller names.
    Another,
    /// Neither proven: a pod's caller ([`is_pod_caller`]) that names no pod
    /// UID, a row that names none for a caller that does, generations that
    /// differ, or a caller's identity that doesn't parse.
    Unknown,
}

/// The caller's route identity, read as `Start` reads it: a blank or padded
/// pod UID is none or the trimmed one. `None` when it doesn't parse.
fn requested_identity(start: &StartRequest) -> Option<SpaceApiRouteIdentity> {
    crate::service::activation_support::space_api_route_identity_from_start_request(start).ok()
}

/// Whether the caller is a pod's shim: its route identity is Kubernetes', or
/// has a pod UID field, whatever [`requested_identity`] reads from it. Only a
/// caller with neither is an operator.
fn is_pod_caller(requested: &SpaceApiRouteIdentity, start: &StartRequest) -> bool {
    requested.effective_substrate_kind() == Some(NodeManagedBy::Kubernetes)
        || start
            .route_identity
            .as_ref()
            .is_some_and(|route| route.pod_uid.is_some())
}

/// Whose execution `sandbox` runs, judged from the caller's route identity
/// ([`requested_identity`]) against the identity on the sandbox's row.
fn pod_ownership(sandbox: &SandboxRow, start: &StartRequest) -> PodOwnership {
    let Some(requested) = requested_identity(start) else {
        return PodOwnership::Unknown;
    };
    let running = &sandbox.space_api_route_identity;
    match (&requested.pod_uid, &running.pod_uid) {
        // A pod's shim that names no pod UID can't be told from another pod.
        (None, _) if is_pod_caller(&requested, start) => PodOwnership::Unknown,
        (None, _) => PodOwnership::Caller,
        (Some(requested_pod), Some(running_pod)) if requested_pod != running_pod => {
            PodOwnership::Another
        }
        (Some(_), Some(_))
            if requested.execution_generation.is_some()
                && requested.execution_generation == running.execution_generation =>
        {
            PodOwnership::Caller
        }
        _ => PodOwnership::Unknown,
    }
}

/// Whether `sandbox` may run a VM in the pod `start` names, at any execution
/// generation: what decides whether the pod may still hold that VM, which a
/// control plane that deleted the pod would take with it. Only a sandbox
/// proven to run for another pod, or a caller that isn't a pod, can't.
fn may_run_in_the_pod(sandbox: &SandboxRow, start: &StartRequest) -> bool {
    let Some(requested) = requested_identity(start) else {
        return true;
    };
    match (
        &requested.pod_uid,
        &sandbox.space_api_route_identity.pod_uid,
    ) {
        (None, _) => is_pod_caller(&requested, start),
        (Some(requested_pod), Some(running_pod)) => requested_pod == running_pod,
        (Some(_), None) => true,
    }
}

impl crate::service::SandboxManagerService {
    pub(in crate::service) async fn upgrade_runtime(
        &self,
        request: Request<UpgradeRuntimeRequest>,
    ) -> Result<Response<UpgradeRuntimeResponse>, Status> {
        self.authorize_peer(
            &request,
            "UpgradeRuntime",
            crate::service::ALLOW_SANDBOX_RUNTIME_UPGRADE,
        )?;
        // Staging runs a restore `Start` would run, with the start's
        // namespace and identity, so it takes the authority such a `Start`
        // takes.
        if request.get_ref().stage_from.is_some() {
            self.authorize_peer(
                &request,
                "UpgradeRuntime.stage_from",
                crate::service::ALLOW_SANDBOX_START_CONTEXT,
            )?;
        }
        let (metadata, extensions, mut message) = request.into_parts();
        let stage_from = message.stage_from.take();
        // Only a suspended sandbox is staged, and its upgrade names the
        // checkpoint it was decided from; refuse here rather than after a
        // transfer.
        if stage_from.is_some() && message.checkpoint_local_artifact_id.is_none() {
            return Err(Status::invalid_argument(
                "stage_from requires checkpoint_local_artifact_id",
            ));
        }
        let upgrade = parse_request(message)?;
        let sandbox_id = upgrade.sandbox_id.clone();
        let operation_id = upgrade.operation_id;
        // The attempt this call runs as, which a successful response names,
        // and, for a started target, the start whose activation this call's
        // error refuses.
        let attempt_id = upgrade.attempt_id.clone();
        let started = (upgrade.target_state == RuntimeUpgradeTargetState::Started)
            .then(|| upgrade.start.clone());
        let _guard = self.runtime_upgrade_guard(&sandbox_id).await?;
        // Declared after the lock, so it's dropped first and the publication
        // is queued while the lock is still held, as it was before.
        let _publish = PublishOnDrop {
            db: &self.db,
            sandbox_id: &sandbox_id,
        };
        let upgrader = self.caller_upgrader(metadata.clone(), extensions.clone());
        // A request that names another sandbox, target or authorization than
        // the operation's isn't one of its attempts, so its refusal is never
        // recorded as the operation's refused activation.
        upgrader.refuse_another_request(&upgrade)?;
        // Before staging, settling or an in-place start: an abandoned
        // operation does nothing more on this node.
        self.refuse_abandoned_runtime_upgrade(operation_id, &sandbox_id)?;
        // An attempt that already has a final outcome (its rollback, its
        // refusal before the fence, or its activation refused after the
        // operation reached its target) gets it back before anything records,
        // evicts, stages or fences: its caller may already have settled on it
        // and given it up, and a record made for it here would replace the
        // latest refused attempt a caller waits on. Only a new attempt tries
        // again. `RuntimeUpgrader::upgrade` checks again after it settles an
        // interrupted boot, which can make one.
        upgrader.refuse_settled_for_attempt(&upgrade)?;
        // Boxed: staging, the upgrade and an activation together are a large
        // future, which would otherwise sit on the stack of an unoptimized
        // build's RPC task.
        let response = Box::pin(self.upgrade_runtime_locked(
            metadata,
            extensions,
            upgrade,
            stage_from.as_ref(),
        ))
        .await;
        if let (Err(refusal), Some(start)) = (&response, &started) {
            self.record_refused_attempt(operation_id, &attempt_id, start, refusal);
        }
        response
            .map(|mut response| {
                // With finality off the response names no attempt, as a node
                // that predates attempt ids answers, so a caller never takes
                // this node's outcomes as final for one.
                response.attempt_id = self.runtime_upgrade_attempt_finality.then_some(attempt_id);
                Response::new(response)
            })
            .map_err(Refusal::into_status)
    }

    /// Record that this call's `refusal`, a [`Refusal::Final`], refused the
    /// activation of the attempt `attempt_id`, whose `start` asked for a
    /// started target, if the operation reached its target: the node upgraded
    /// the sandbox, or found it there, and the attempt doesn't run it.
    /// Otherwise the operation's rollback or refusal is the attempt's report,
    /// or the node is still working on it. A [`Refusal::Retry`] is never
    /// recorded, and nothing is with attempt finality off. The store writes
    /// the record only while the sandbox's row is still the one read here, in
    /// one transaction, so an ordinary start, stop or suspend that moved it
    /// since (none takes the upgrade lock) leaves it unrecorded, for a retry
    /// to decide again. A sandbox that may hold the VM of the pod `start` names,
    /// anything but stopped or suspended while it runs in that pod (a start
    /// that failed after its guest was ready, say, or a boot paused or being
    /// suspended since), records nothing: a control plane that settled on the
    /// refusal would delete the pod, and the VM with it. That's a substrate
    /// fact, read from the start's route identity, not from the attempt id. A
    /// sandbox another activation or stop is moving records nothing either,
    /// whichever pod it runs for: it comes to rest on its own, and the
    /// attempt's retry is answered afresh then, as the retryable refusal says.
    /// The attempt's retry is answered with a started sandbox's execution; a
    /// paused one's is refused again, so that attempt waits out its caller's
    /// deadline while the VM and its memory stay as they are. Best effort: an
    /// unrecorded refusal leaves the caller waiting on the attempt.
    fn record_refused_attempt(
        &self,
        operation_id: crate::db::RuntimeUpgradeOperationId,
        attempt_id: &str,
        start: &StartRequest,
        refusal: &Refusal,
    ) {
        let Some((refusal, decided_from)) = refusal.as_final() else {
            return;
        };
        if !self.runtime_upgrade_attempt_finality {
            return;
        }
        let sandbox_id = start.sandbox_id.as_str();
        // Anything but a sandbox at rest may still hold the pod's VM, in a
        // lifecycle step (pausing, suspending, a checkpoint) or a cleanup as
        // much as started or paused. A sandbox that can't be read may too,
        // so it records nothing; only one the node no longer holds, or holds
        // at rest, or settled for another pod, records the refusal.
        // A refusal decided from a read of the sandbox (another pod's VM
        // runs it, it's on another checkpoint or isn't stopped) is judged,
        // and recorded only while the row still is, as that read saw it: one
        // read after another stop or start moved it would judge the refusal
        // on a sandbox it wasn't decided from.
        let sandbox = match decided_from {
            Some(decided) => Ok(Some(decided.clone())),
            None => self.db_conn().and_then(|db| {
                crate::db::read::sandbox(&db, sandbox_id)
                    .map_err(|error| Status::internal(format!("read sandbox: {error}")))
            }),
        };
        let leave_unrecorded = match &sandbox {
            Ok(Some(sandbox)) => {
                // A sandbox `refuse_moving` refuses (a cleanup owns it, or
                // another activation, stop or lifecycle step is moving it)
                // comes to rest on its own, so a refusal of it is one the
                // attempt's retry may not get: stopping or suspending for an
                // earlier pod's deletion, say. And an activation writes its
                // route identity only once it runs, so a row an activation is
                // creating, starting or restoring, or a cleanup still owns or
                // has quarantined or failed after it, may name an earlier pod
                // while it holds this one's VM.
                let in_flight = refuse_moving(sandbox).is_err()
                    || matches!(
                        sandbox.state.unowned(),
                        Some(SandboxState::Quarantined | SandboxState::Failed)
                    );
                let at_rest = matches!(
                    sandbox.state.unowned(),
                    Some(SandboxState::Stopped | SandboxState::Suspended)
                );
                // At rest on the execution the operation's claimed start
                // found, the start never began (admission or staging refused
                // it first), and `activate_once` runs it again for a retry:
                // the refusal is the retry's to answer, not final.
                (!at_rest && (in_flight || may_run_in_the_pod(sandbox, start)))
                    || (at_rest && self.claimed_start_never_began(operation_id, sandbox))
            }
            Ok(None) => false,
            Err(error) => {
                tracing::warn!(
                    sandbox_id,
                    %operation_id,
                    attempt_id,
                    %error,
                    "runtime upgrade refusal of the attempt's activation not recorded: the sandbox can't be read"
                );
                true
            }
        };
        if leave_unrecorded {
            return;
        }
        let Ok(decided_on) = sandbox else {
            return;
        };
        let recorded = self.db_conn().and_then(|db| {
            crate::db::record_runtime_upgrade_refused_attempt(
                &db,
                operation_id,
                sandbox_id,
                attempt_id,
                refusal.message(),
                decided_on.as_ref(),
            )
            .map_err(|error| Status::internal(error.to_string()))
        });
        match recorded {
            Ok(true) => tracing::info!(
                sandbox_id,
                %operation_id,
                attempt_id,
                refusal = refusal.message(),
                "runtime upgrade reached its target but refused the attempt's activation; final for the attempt"
            ),
            // The operation hasn't reached its target for the sandbox, the
            // attempt already has its final outcome, or the sandbox moved
            // since it was read.
            Ok(false) => tracing::info!(
                sandbox_id,
                %operation_id,
                attempt_id,
                refusal = refusal.message(),
                "runtime upgrade refusal of the attempt's activation not recorded"
            ),
            Err(error) => tracing::warn!(
                sandbox_id,
                %operation_id,
                attempt_id,
                %error,
                "could not record the runtime upgrade's refusal of the attempt's activation"
            ),
        }
    }

    /// The RPC's work under the sandbox's upgrade lock. Its refusal says
    /// whether it's final for the attempt; an unclassified error is a
    /// [`Refusal::Retry`].
    async fn upgrade_runtime_locked(
        &self,
        metadata: MetadataMap,
        extensions: Extensions,
        upgrade: RuntimeUpgradeRequest,
        stage_from: Option<&RuntimeUpgradeStageFrom>,
    ) -> Result<UpgradeRuntimeResponse, Refusal> {
        let upgrader = self.caller_upgrader(metadata.clone(), extensions.clone());
        // An operation that's done with the sandbox stages nothing: a retry of
        // one that upgraded it, or found it on the target and activated it,
        // arriving after the node evicted the sandbox's row, would otherwise
        // stage a second copy for an operation that never moves it again. The
        // upgrade below answers it from the outcome. A match is a sighting,
        // with `stage_from` or without, so retries that keep arriving keep the
        // outcome from aging out.
        let settled =
            self.runtime_upgrade_settled_for(upgrade.operation_id, &upgrade.sandbox_id)?;
        if let Some(stage_from) = stage_from {
            // An operation id names one upgrade of one sandbox. A request that
            // reuses one another sandbox's upgrade recorded stages nothing.
            upgrader.refuse_another_request(&upgrade)?;
            if !settled {
                // A backed-up suspended copy of another checkpoint makes way for
                // the decided one; an unproven one stays, and the upgrade's
                // checkpoint check refuses it.
                // Its refusal isn't recorded for the attempt: some are transient (a
                // copy whose backup isn't ready yet).
                let staging = staging_start(&upgrade.start, stage_from);
                self.evict_stale_checkpoint_copy(
                    &upgrade.sandbox_id,
                    upgrade.operation_id,
                    upgrade.checkpoint_local_artifact_id,
                    upgrade.authorization.memory_loss,
                    &staging,
                )
                .await?;
                // Leaves a present sandbox alone, in any state; the upgrade's
                // checkpoint check decides whether its copy may be upgraded.
                // Its refusal isn't final either: the restore path decides it
                // from copies and transfers the upgrade doesn't own, some of
                // which clear on their own (a canonical root another stage
                // still publishes, say).
                self.stage_missing_checkpoint(staging).await?;
            }
        }
        // An operation done with the sandbox stages nothing, so once the node
        // no longer holds the sandbox it won't come back for this attempt: the
        // absence is final for it, and a caller waiting on it settles.
        if settled {
            self.finished_upgrade_sandbox(&upgrade.sandbox_id)?;
        }
        let target_state = upgrade.target_state;
        let target = upgrade.target;
        let operation_id = upgrade.operation_id;
        let decided_checkpoint = upgrade.checkpoint_local_artifact_id;
        let start = upgrade.start.clone();
        let outcome = upgrader.upgrade_classified(upgrade).await?;
        // A replay reports the sandbox upgraded; once the upgrade outlived
        // the sandbox's row, a copy staged since from before it isn't. The
        // refusal is final for the attempt, decided from the copy it read, as
        // a started target's refusal of a sandbox it doesn't run is.
        if matches!(outcome, RuntimeUpgradeOutcome::Replayed)
            && let Ok(sandbox) = self.lookup_sandbox(&start.sandbox_id)
            && let Some(refused) =
                self.restaged_runtime_upgrade_replay_refusal(operation_id, target, &sandbox)?
        {
            return Err(Refusal::final_on(&sandbox, refused));
        }
        let wire_outcome = match outcome {
            RuntimeUpgradeOutcome::Upgraded | RuntimeUpgradeOutcome::Replayed => {
                crate::proto::RuntimeUpgradeOutcome::Upgraded
            }
            RuntimeUpgradeOutcome::AlreadyOnTarget => {
                crate::proto::RuntimeUpgradeOutcome::AlreadyOnTarget
            }
        };
        // The pod's answer always comes from the sandbox as it is now, never
        // from the boot alone: retirement awaits after the boot, and the
        // sandbox may have stopped or started another execution meanwhile.
        let start = match (outcome, target_state) {
            // Asked to end stopped: only a sandbox at rest is. One that runs is
            // refused rather than reported as stopped, since the pod would
            // then stand in for a stopped sandbox while a microVM runs.
            (_, RuntimeUpgradeTargetState::Stopped) => {
                let sandbox = self.finished_upgrade_sandbox(&start.sandbox_id)?;
                refuse_moving(&sandbox).map_err(Refusal::Retry)?;
                if !matches!(
                    sandbox.state.unowned(),
                    Some(SandboxState::Stopped | SandboxState::Suspended)
                ) {
                    // Retryable: a stopped target records no refusal after
                    // its upgrade, and a sandbox that runs may stop again.
                    return Err(Refusal::Retry(Status::failed_precondition(format!(
                        "sandbox {} is on the runtime upgrade's target but is {}, not stopped",
                        sandbox.id, sandbox.state
                    ))));
                }
                None
            }
            // The upgrade's boot, or a replay of one that already finished
            // (which never moves the sandbox again): the execution running
            // now, and only to the pod that runs it.
            (
                RuntimeUpgradeOutcome::Upgraded | RuntimeUpgradeOutcome::Replayed,
                RuntimeUpgradeTargetState::Started,
            ) => {
                let sandbox = self.finished_upgrade_sandbox(&start.sandbox_id)?;
                Some(self.running_execution_for(&sandbox, &start, || {
                    format!(
                        "runtime upgrade {operation_id} finished and sandbox {} is {}, not \
                             running this pod's execution",
                        sandbox.id, sandbox.state
                    )
                })?)
            }
            (RuntimeUpgradeOutcome::AlreadyOnTarget, RuntimeUpgradeTargetState::Started) => Some(
                Box::pin(self.activate_once(
                    metadata,
                    extensions,
                    operation_id,
                    start,
                    target,
                    decided_checkpoint,
                ))
                .await?,
            ),
        };
        Ok(UpgradeRuntimeResponse {
            outcome: wire_outcome as i32,
            start,
            attempt_id: None,
        })
    }

    /// Activate a sandbox the upgrade found already on its target, starting
    /// it at most once per operation: the start of a stopped or suspended
    /// sandbox is claimed durably before it runs, with the node execution it
    /// has then. Once anything has started the sandbox since (it holds
    /// another execution, or isn't at rest), a retry, even one after a crash
    /// mid-start, is answered as a replay is, with the live execution of the
    /// same pod or a refusal. A sandbox already running this pod's execution
    /// is answered with it, and that answer is recorded too, so no retry of
    /// the operation starts the sandbox after a later stop. A sandbox that's
    /// moving, a claim another call won, or a started sandbox whose runtime
    /// isn't found live is a [`Refusal::Retry`]; a
    /// sandbox on another checkpoint, one that runs for another pod, and a
    /// start that failed are [`Refusal::Final`]. A failed start that never
    /// began leaves the sandbox at rest on the claim's execution, which
    /// `activate_once` starts again for a retry, so its caller leaves that one
    /// unrecorded too (see [`Self::claimed_start_never_began`]).
    async fn activate_once(
        &self,
        metadata: MetadataMap,
        extensions: Extensions,
        operation_id: crate::db::RuntimeUpgradeOperationId,
        start: StartRequest,
        target: pplx_space_execution_spec::EnvironmentReference,
        decided_checkpoint: Option<pplx_space_snapshot_model::LocalArtifactId>,
    ) -> Result<StartResponse, Refusal> {
        let claim = match crate::db::read::runtime_upgrade_report(&*self.db_conn()?, operation_id)
            .map_err(|error| {
            Status::internal(format!("read runtime upgrade: {error}"))
        })? {
            Some(report) if report.sandbox_id != start.sandbox_id => {
                return Err(Refusal::Final(Status::invalid_argument(format!(
                    "runtime upgrade {operation_id} names another sandbox"
                ))));
            }
            Some(crate::db::RuntimeUpgradeReport {
                status: RuntimeUpgradeStatus::AlreadyOnTarget { activation },
                ..
            }) => activation,
            _ => None,
        };
        let sandbox = self.lookup_sandbox(&start.sandbox_id)?;
        refuse_moving(&sandbox).map_err(Refusal::Retry)?;
        // The upgrade checked the checkpoint against the row it read; the
        // sandbox may have suspended since, to one the upgrade didn't decide.
        super::require_decided_checkpoint(&sandbox, decided_checkpoint)
            .map_err(|status| Refusal::final_on(&sandbox, status))?;
        let at_rest = matches!(
            sandbox.state.unowned(),
            Some(SandboxState::Stopped | SandboxState::Suspended)
        );
        // A claimed start that never began leaves the sandbox at rest on the
        // execution it had when claimed, as a start refused before its
        // activation (staging busy, admission) does: that one may run again.
        // An operation that answered with a running execution never starts.
        let from_execution = match claim {
            None => Some(sandbox.node_execution_id),
            Some(RuntimeUpgradeActivationClaim::Start { from_execution })
                if from_execution == sandbox.node_execution_id =>
            {
                Some(from_execution)
            }
            Some(_) => None,
        };
        let Some(from_execution) = from_execution.filter(|_| at_rest) else {
            let running = self.running_execution_for(&sandbox, &start, || {
                if claim.is_some() {
                    format!(
                        "runtime upgrade {operation_id} already activated sandbox {}, which is \
                         {} and not running this pod's execution",
                        sandbox.id, sandbox.state
                    )
                } else {
                    format!(
                        "sandbox {} is already on the runtime upgrade's target and is {}, \
                         not running this pod's execution",
                        sandbox.id, sandbox.state
                    )
                }
            })?;
            if claim.is_none() {
                self.claim_activation(
                    operation_id,
                    &start.sandbox_id,
                    RuntimeUpgradeActivationClaim::Attach,
                )?;
            }
            return Ok(running);
        };
        let verified_target_checkpoint = if sandbox.state.is_unowned(SandboxState::Suspended) {
            let snap_dir =
                crate::service::suspend_snapshot_publication::canonical_suspend_snapshot_dir(
                    &self.cache_root().join(&sandbox.id),
                );
            let pinned =
                super::staged_disk::require_pinned_checkpoint_identity(&sandbox, &snap_dir)
                    .map_err(|status| Refusal::final_on(&sandbox, status))?;
            Some((target, pinned.local_artifact_id))
        } else {
            None
        };
        if claim.is_none()
            && !self.claim_activation(
                operation_id,
                &start.sandbox_id,
                RuntimeUpgradeActivationClaim::Start { from_execution },
            )?
        {
            return Err(Refusal::Retry(Status::aborted(format!(
                "runtime upgrade {operation_id} could not claim the start of sandbox {}; retry",
                sandbox.id
            ))));
        }
        self.activate_on_target(
            metadata,
            extensions,
            start.clone(),
            sandbox.state.lifecycle(),
            from_execution,
            verified_target_checkpoint,
        )
        .await
        .map_err(Refusal::Final)?;
        // The claimed start ran: no retry starts the sandbox again, even once a
        // later stop or a staged copy brings back the execution it recorded.
        // Best effort: a claim left `start` no longer matches the execution
        // the start replaced, and the sandbox row's deletion flips it too.
        if let Err(error) = self.db_conn().and_then(|db| {
            crate::db::commit_runtime_upgrade_activation(&db, operation_id, &start.sandbox_id)
                .map_err(|error| Status::internal(error.to_string()))
        }) {
            tracing::warn!(
                sandbox_id = %start.sandbox_id,
                %operation_id,
                %error,
                "could not record the runtime upgrade's claimed start as run"
            );
        }
        self.answer_after_activation(operation_id, &start)
    }

    /// Whether the operation claimed the start of `sandbox`, at rest, and
    /// nothing has started it since: it still has the execution the claim
    /// recorded, so the claimed start never began, and `activate_once` runs
    /// it again. A report that can't be read answers yes, so a refusal that
    /// may be retryable isn't recorded as final.
    fn claimed_start_never_began(
        &self,
        operation_id: crate::db::RuntimeUpgradeOperationId,
        sandbox: &SandboxRow,
    ) -> bool {
        let report = self.db_conn().and_then(|db| {
            crate::db::read::runtime_upgrade_report(&db, operation_id)
                .map_err(|error| Status::internal(format!("read runtime upgrade: {error}")))
        });
        match report {
            Ok(Some(report)) => matches!(
                report.status,
                RuntimeUpgradeStatus::AlreadyOnTarget {
                    activation: Some(RuntimeUpgradeActivationClaim::Start { from_execution }),
                } if from_execution == sandbox.node_execution_id
            ),
            Ok(None) => false,
            Err(_) => true,
        }
    }

    /// Record how the operation claims its already-on-target activation;
    /// false when its activation is already claimed or no already-on-target
    /// outcome is recorded for the sandbox.
    fn claim_activation(
        &self,
        operation_id: crate::db::RuntimeUpgradeOperationId,
        sandbox_id: &str,
        claim: RuntimeUpgradeActivationClaim,
    ) -> Result<bool, Status> {
        crate::db::claim_runtime_upgrade_activation(
            &*self.db_conn()?,
            operation_id,
            sandbox_id,
            claim,
        )
        .map_err(|error| Status::internal(format!("claim runtime upgrade activation: {error}")))
    }

    /// The sandbox an upgrade that reached its target answers from. One the
    /// node no longer has won't come back for this attempt: the operation
    /// stages nothing more once it's done with the sandbox, so its absence is
    /// final for the attempt, and a caller waiting on it settles. A read that
    /// failed may succeed on a retry.
    fn finished_upgrade_sandbox(&self, sandbox_id: &str) -> Result<SandboxRow, Refusal> {
        self.lookup_sandbox(sandbox_id)
            .map_err(|status| match status.code() {
                tonic::Code::NotFound => Refusal::Final(status),
                _ => Refusal::Retry(status),
            })
    }

    /// The pod's answer once its activation returned, read from the sandbox
    /// as it is now rather than from the start's own response: a restore
    /// that finds the sandbox already started reattaches to another
    /// activation's execution, and a stop or suspend that finished since
    /// keeps the pod's identity on the row while the runtime is gone, so the
    /// start's pid would be stale.
    fn answer_after_activation(
        &self,
        operation_id: crate::db::RuntimeUpgradeOperationId,
        start: &StartRequest,
    ) -> Result<StartResponse, Refusal> {
        // A sandbox the node no longer has won't come back for this attempt;
        // a read that failed may succeed on a retry.
        let sandbox =
            self.lookup_sandbox(&start.sandbox_id)
                .map_err(|status| match status.code() {
                    tonic::Code::NotFound => Refusal::Final(status),
                    _ => Refusal::Retry(status),
                })?;
        self.running_execution_for(&sandbox, start, || {
            format!(
                "runtime upgrade {operation_id} activated sandbox {}, which is {} and not \
                 running this pod's execution",
                sandbox.id, sandbox.state
            )
        })
    }

    /// Start a stopped sandbox already on the upgrade's target, or restore a
    /// suspended one from its checkpoint (the target's), with the upgrade's
    /// start, so the pod that asked runs it.
    async fn activate_on_target(
        &self,
        metadata: MetadataMap,
        extensions: Extensions,
        mut start: StartRequest,
        state: SandboxState,
        from_execution: Option<pplx_space_sandbox_model::SandboxActivationAttemptId>,
        verified_target_checkpoint: Option<(
            pplx_space_execution_spec::EnvironmentReference,
            pplx_space_snapshot_model::LocalArtifactId,
        )>,
    ) -> Result<StartResponse, Status> {
        if state == SandboxState::Suspended {
            start.checkpoint = Some(crate::service::create_support::SUSPEND_CHECKPOINT.to_string());
        }
        // The upgrade's caller holds Start's authority: the upgrade's
        // principals are a subset of Start's.
        self.start_with_runtime_upgrade(
            Request::from_parts(metadata, extensions, start),
            crate::service::start::StartAdmission {
                runtime_upgrade: None,
                // The claim's execution: another activation since moved the
                // sandbox off it, and this start was decided without it.
                expected_node_execution: Some(from_execution),
                verified_target_checkpoint,
            },
        )
        .await
        .map(Response::into_inner)
    }

    /// The live execution of `sandbox` when it's started and runs for the
    /// caller (see [`pod_ownership`]). Anything else is refused with
    /// `refusal`, rather than moved: finally, decided on `sandbox`, when the
    /// row says it isn't started or runs for another pod, and as a
    /// [`Refusal::Retry`] when the row leaves the owner in doubt. A started row for
    /// the caller whose runtime the probe doesn't find live, or that lacks
    /// what a start's answer needs, is a [`Refusal::Retry`]: the probe can't
    /// tell a runtime that died from one it couldn't read, and either way the
    /// row is about to move (recovery stops a dead one), so a retry decides
    /// it again from the row it moves to.
    fn running_execution_for(
        &self,
        sandbox: &SandboxRow,
        start: &StartRequest,
        refusal: impl FnOnce() -> String,
    ) -> Result<StartResponse, Refusal> {
        if !sandbox.state.is_unowned(SandboxState::Started) {
            return Err(Refusal::final_on(
                sandbox,
                Status::failed_precondition(refusal()),
            ));
        }
        match pod_ownership(sandbox, start) {
            PodOwnership::Caller => {}
            PodOwnership::Another => {
                return Err(Refusal::final_on(
                    sandbox,
                    Status::failed_precondition(refusal()),
                ));
            }
            PodOwnership::Unknown => {
                return Err(Refusal::Retry(Status::failed_precondition(refusal())));
            }
        }
        crate::service::create_support::checkpoint_start_response_for_live_runtime(
            sandbox,
            (self.sandbox_runtime_live)(&sandbox.id),
        )
        .ok_or_else(|| Refusal::Retry(Status::failed_precondition(refusal())))
    }

    /// Give up `operation_id` on this node so no later call for it fences or
    /// boots, from any pod. Under the sandbox's upgrade lock, which an
    /// `UpgradeRuntime` holds for its whole call: an upgrade running now
    /// finishes first, or the abandon answers UNAVAILABLE once the lock wait
    /// runs out, and a call arriving later finds the operation abandoned. A
    /// stay-stopped operation that hasn't settled is settled first, and a
    /// settling that fails answers its own error and records nothing; a
    /// started one that hasn't settled answers ABORTED.
    pub(in crate::service) async fn abandon_runtime_upgrade(
        &self,
        request: Request<AbandonRuntimeUpgradeRequest>,
    ) -> Result<AbandonRuntimeUpgradeResponse, Status> {
        use crate::db::AbandonRuntimeUpgrade;
        self.authorize_peer(
            &request,
            "AbandonRuntimeUpgrade",
            crate::service::ALLOW_SANDBOX_RUNTIME_UPGRADE,
        )?;
        let (metadata, extensions, message) = request.into_parts();
        let sandbox_id = parse_sandbox_id(&message.sandbox_id)?;
        let operation_id = parse_operation_id(&message.operation_id)?;
        let _guard = self.runtime_upgrade_guard(&sandbox_id).await?;
        // A stay-stopped operation that hasn't settled is settled here first,
        // as a retry of it would: an interrupted one rolls back, and a
        // verified boot retires what it superseded and stops the sandbox.
        // Its pod, whose kubelet retries would otherwise do that, may already
        // be gone, and recovery doesn't stop a verified boot. A started
        // target isn't settled here: it answers ABORTED below and is left to
        // its own retry or to recovery. Whether it has settled is
        // `RuntimeUpgradePhase::is_done_with_the_sandbox`, the store's test
        // too, so a rolled-back row, which owes only its preserved copy's
        // deletion, is abandoned as it stands for either target.
        let upgrader = self.caller_upgrader(metadata, extensions);
        if let Some(record) = upgrader.record(operation_id)?
            && record.sandbox_id == sandbox_id
            && record.target_state == RuntimeUpgradeTargetState::Stopped
            && !record.phase.is_done_with_the_sandbox()
        {
            // Settling releases the fence the published state reports, so the
            // sandbox is published again, even if the settling failed partway
            // or the call was dropped partway, its client gone, and released
            // it before then. A retry wouldn't publish it: it finds the row
            // rolled back, which counts as settled.
            let publish = PublishOnDrop {
                db: &self.db,
                sandbox_id: &sandbox_id,
            };
            let settled = upgrader.settle(&record, true).await;
            drop(publish);
            settled?;
        }
        match crate::db::abandon_runtime_upgrade(&*self.db_conn()?, &sandbox_id, operation_id)
            .map_err(|error| Status::internal(format!("abandon runtime upgrade: {error}")))?
        {
            AbandonRuntimeUpgrade::Abandoned => Ok(AbandonRuntimeUpgradeResponse {}),
            AbandonRuntimeUpgrade::Unsettled => Err(Status::aborted(format!(
                "runtime upgrade {operation_id} of sandbox {sandbox_id} hasn't settled; retry \
                 once it has"
            ))),
            AbandonRuntimeUpgrade::OperationNamesAnother => Err(Status::invalid_argument(format!(
                "runtime upgrade {operation_id} names another sandbox"
            ))),
        }
    }

    /// The node's report of the operation. It names an attempt only for an
    /// outcome that's final for that attempt, and only an attempt that ran
    /// with attempt finality on has one: with the switch off, a rollback
    /// records none and the report names no attempt for it, as a node that
    /// predates attempt ids doesn't. An outcome made final while the switch
    /// was on is still answered after it's turned off, since that attempt's
    /// retries are still refused from it and a caller waiting on the attempt
    /// has to be able to settle on it. An upgraded, already-on-target or
    /// in-progress report is final for no attempt, so with the switch off it
    /// names none, and an upgrade begun with the switch off names none after
    /// it's turned on, since its live row records no attempt.
    pub(in crate::service) fn get_runtime_upgrade(
        &self,
        request: &Request<GetRuntimeUpgradeRequest>,
    ) -> Result<GetRuntimeUpgradeResponse, Status> {
        use crate::proto::RuntimeUpgradeStatus as Wire;
        let mut response = self.runtime_upgrade_report(request)?;
        let names_a_final_outcome = [Wire::RolledBack, Wire::Refused]
            .map(|status| status as i32)
            .contains(&response.status);
        if !self.runtime_upgrade_attempt_finality && !names_a_final_outcome {
            response.attempt_id = None;
        }
        Ok(response)
    }

    fn runtime_upgrade_report(
        &self,
        request: &Request<GetRuntimeUpgradeRequest>,
    ) -> Result<GetRuntimeUpgradeResponse, Status> {
        use crate::proto::RuntimeUpgradePhase as WirePhase;
        use crate::proto::RuntimeUpgradeStatus as Wire;
        self.authorize_peer(
            request,
            "GetRuntimeUpgrade",
            crate::service::ALLOW_SANDBOX_RUNTIME_UPGRADE,
        )?;
        let sandbox_id = parse_sandbox_id(&request.get_ref().sandbox_id)?;
        let operation_id = parse_operation_id(&request.get_ref().operation_id)?;
        // A set attempt id is held to `UpgradeRuntime`'s rule: an empty,
        // whitespace-only or oversized one is refused, not read as unset.
        let attempt = request
            .get_ref()
            .attempt_id
            .clone()
            .map(|attempt_id| super::parse_attempt_id(Some(attempt_id)))
            .transpose()?;
        let attempt = attempt.as_deref();
        let db = self.db_conn()?;
        let report = crate::db::read::runtime_upgrade_report(&db, operation_id)
            .map_err(|error| Status::internal(format!("read runtime upgrade: {error}")))?;
        // The abandonment names its sandbox as the report does, and outlives
        // the report when the sandbox's row goes.
        let abandoned = match crate::db::read::runtime_upgrade_abandoned_sandbox(&db, operation_id)
            .map_err(|error| Status::internal(format!("read runtime upgrade: {error}")))?
        {
            Some(abandoned_for) if abandoned_for != sandbox_id => {
                return Err(Status::invalid_argument(format!(
                    "runtime upgrade {operation_id} names another sandbox"
                )));
            }
            abandoned_for => abandoned_for.is_some(),
        };
        // The operation's final attempt outcomes name its sandbox, and
        // outlive the sandbox's row and the operation's report with it, as
        // when another attempt's upgrade evicted a stale copy and staged the
        // sandbox again. The named attempt's retries are still refused from
        // its own, so a caller waiting on that attempt gets it too, and one
        // naming another sandbox is refused, as `UpgradeRuntime` refuses it.
        let settled = match attempt {
            None => None,
            Some(attempt) => {
                let read = |error| Status::internal(format!("read runtime upgrade: {error}"));
                if crate::db::read::retained_runtime_upgrade_requests(&db, operation_id)
                    .map_err(read)?
                    .iter()
                    .any(|retained| retained.sandbox_id != sandbox_id)
                {
                    return Err(Status::invalid_argument(format!(
                        "runtime upgrade {operation_id} names another sandbox"
                    )));
                }
                crate::db::read::runtime_upgrade_attempt_outcome(&db, operation_id, attempt)
                    .map_err(read)?
            }
        };
        if let Some(report) = &report
            && report.sandbox_id != sandbox_id
        {
            return Err(Status::invalid_argument(format!(
                "runtime upgrade {operation_id} names another sandbox"
            )));
        }
        // A caller waiting on an attempt gets that attempt's own answer, from
        // its own row, so a later attempt never changes it: its rollback or
        // refusal first, whatever report stands since.
        let mut own_refused_activation = None;
        if let (Some(attempt), Some(settled)) = (attempt, settled) {
            let status = match settled.outcome {
                crate::db::RecordedAttemptOutcome::RolledBack => Some(Wire::RolledBack),
                crate::db::RecordedAttemptOutcome::Refused => Some(Wire::Refused),
                // Reported with the operation's outcome, below.
                crate::db::RecordedAttemptOutcome::ActivationRefused => None,
            };
            match status {
                Some(status) => {
                    return Ok(GetRuntimeUpgradeResponse {
                        status: status as i32,
                        failure: settled.failure,
                        attempt_id: Some(attempt.to_owned()),
                        abandoned,
                        ..Default::default()
                    });
                }
                None => own_refused_activation = Some(settled.failure),
            }
        }
        // ABSENT, with the named attempt's refused activation when it has
        // one: no report of the operation speaks for that attempt, but its
        // refusal stays final for it.
        let absent = |own_refused_activation: Option<Option<String>>| {
            let (refused_attempt_id, refused_attempt_failure) = own_refused_activation
                .map(|failure| (attempt.map(str::to_owned), failure))
                .unwrap_or_default();
            GetRuntimeUpgradeResponse {
                status: Wire::Absent as i32,
                refused_attempt_id,
                refused_attempt_failure,
                abandoned,
                ..Default::default()
            }
        };
        let Some(report) = report else {
            return Ok(absent(own_refused_activation));
        };
        // Only a report that reached the target carries a refused activation.
        // One recorded beside a report that hasn't was kept from before the
        // sandbox's row was deleted, since an activation is refused only once
        // the operation reached its target: it still speaks for its attempt,
        // and the report, a later attempt's, doesn't.
        let reached = matches!(
            report.status,
            RuntimeUpgradeStatus::Upgraded | RuntimeUpgradeStatus::AlreadyOnTarget { .. }
        );
        if let Some(attempt) = attempt {
            // Another attempt's rollback or refusal says nothing about this
            // one, and neither does a rollback that recorded no final outcome
            // (one with finality off, or an earlier release's), which names
            // no attempt. This attempt's own is reported below while it's
            // still on the live row: a rollback whose disk discard failed
            // stays there until a retry or recovery finishes it, and wrote
            // the attempt's final outcome when it rolled back.
            let others = matches!(
                report.status,
                RuntimeUpgradeStatus::RolledBack { .. } | RuntimeUpgradeStatus::Refused { .. }
            ) && report.attempt_id.as_deref() != Some(attempt);
            if others || (own_refused_activation.is_some() && !reached) {
                return Ok(absent(own_refused_activation));
            }
        }
        drop(db);
        // The named attempt's own refused activation, never another attempt's;
        // unfiltered, the latest one, and only beside a report that reached
        // the target.
        let (refused_attempt_id, refused_attempt_failure) = match attempt {
            Some(attempt) => own_refused_activation
                .map(|failure| (Some(attempt.to_owned()), failure))
                .unwrap_or_default(),
            None => report
                .refused_attempt
                .filter(|_| reached)
                .map(|refused| (Some(refused.attempt_id), refused.failure))
                .unwrap_or_default(),
        };
        let mut response = GetRuntimeUpgradeResponse {
            abandoned,
            attempt_id: report.attempt_id,
            refused_attempt_id,
            refused_attempt_failure,
            ..Default::default()
        };
        response.status = match report.status {
            RuntimeUpgradeStatus::InProgress(phase) => {
                response.phase = match phase {
                    RuntimeUpgradePhase::Fenced => WirePhase::Fenced,
                    RuntimeUpgradePhase::Preserved => WirePhase::Preserved,
                    RuntimeUpgradePhase::Booting => WirePhase::Booting,
                    RuntimeUpgradePhase::Verified => WirePhase::Verified,
                    // The report names these Upgraded and RolledBack.
                    RuntimeUpgradePhase::RolledBack | RuntimeUpgradePhase::Retired => {
                        WirePhase::Unspecified
                    }
                } as i32;
                Wire::InProgress
            }
            RuntimeUpgradeStatus::Upgraded => Wire::Upgraded,
            RuntimeUpgradeStatus::RolledBack { failure } => {
                response.failure = failure;
                Wire::RolledBack
            }
            RuntimeUpgradeStatus::Refused { failure } => {
                response.failure = failure;
                Wire::Refused
            }
            RuntimeUpgradeStatus::AlreadyOnTarget { activation } => {
                response.activation_claimed = activation.is_some();
                Wire::AlreadyOnTarget
            }
        } as i32;
        Ok(response)
    }
}

/// Refuse, as retryable, a sandbox another activation or stop is moving, or
/// one whose pending cleanup recovery is still driving back to rest: a retry
/// finds where it lands.
fn refuse_moving(sandbox: &SandboxRow) -> Result<(), Status> {
    if sandbox.state.is_cleanup_owned()
        || matches!(
            sandbox.state.lifecycle(),
            SandboxState::Creating
                | SandboxState::Starting
                | SandboxState::Pausing
                | SandboxState::Resuming
                | SandboxState::Checkpointing
                | SandboxState::Suspending
                | SandboxState::Restoring
                | SandboxState::Stopping
        )
    {
        return Err(Status::unavailable(format!(
            "sandbox {} is {}; retry",
            sandbox.id, sandbox.state
        )));
    }
    Ok(())
}

/// Queues the sandbox's published state for an update when dropped. A gRPC
/// handler's future is dropped at whichever await it's suspended on when its
/// client goes away, so code after that await never runs; a drop does. A
/// handler that may have changed what the published state reports (its
/// fence, its phase) holds one, so a call cancelled after a commit still
/// publishes it.
struct PublishOnDrop<'a> {
    db: &'a crate::db::SharedConnection,
    sandbox_id: &'a str,
}

impl Drop for PublishOnDrop<'_> {
    fn drop(&mut self) {
        crate::node_state_sync::mark_sandbox_dirty(self.db, self.sandbox_id);
    }
}
