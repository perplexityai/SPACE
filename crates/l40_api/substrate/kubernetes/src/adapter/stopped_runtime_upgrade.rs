//! Upgrading a stopped sandbox's runtime without starting it
//! ([`SubstrateAdapter::upgrade_stopped_runtime`]).
//!
//! 1. **Precheck**: require a `stopped`, unencrypted sandbox whose disk is
//!    pinned (`active_node_id`, no `target_node_id`) to a registered Kubernetes
//!    node able to take work ([`KubernetesSubstrate::local_source_node_refusal`],
//!    discounting the slot held by a reusable upgrade pod on retry).
//! 2. **Claim & record**: claim an activation attempt targeting `stopped` and
//!    record the upgrade operation/target/authorization in the same transaction
//!    before creating any pod, re-checking the disk pin and evacuation marker
//!    under the sandbox row lock.
//! 3. **Place & wait**: create or reuse the runtime-upgrade pod pinned to the
//!    disk node (`target_state = stopped`), wait for `GetRuntimeUpgrade` to
//!    settle, and for target outcomes wait for the node's stopped publication.
//! 4. **Back up & retire**: enqueue the current-instance disk backup on the
//!    disk node under the phase deadline, re-check execution ownership, delete
//!    the pod by UID, and retire the execution while preserving placement.
//!    Rollbacks and pre-start refusals retire without a backup; unsettled
//!    outcomes keep the claim lease, pod, and record for retry.
//! 5. **Owed backup**: any other activation taking over an expired upgrade
//!    claim first deletes the upgrade pod, abandons the operation on the disk
//!    node, and enqueues the owed disk backup
//!    ([`KubernetesSubstrate::enqueue_backup_owed_by_stopped_upgrade`]).

use super::super::pod_ops::{LocalSourceNodeRefusal, MaterializeError, UpgradePod};
use super::super::pod_runtime_upgrade::{
    MissingPod, NODE_READ_FLOOR, NotStartedPod, PodUpgrade, PodUpgradeFailure, PodUpgradeWait,
};
use super::super::store::{RecordedRuntimeUpgrade, StoppedRuntimeUpgradeClaim};
use super::*;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_sandbox_model::SandboxActivationAttemptId;
use pplx_space_sandbox_pod::PodRuntimeUpgradeTargetState;
use pplx_space_substrate::runtime_upgrade::{StoppedRuntimeUpgrade, UpgradeActivation};
use pplx_space_substrate::{
    EnqueueArtifactBackupFailure, enqueue_artifact_backup_status_with_client,
};
use pplx_space_substrate::{ExecutionIdentity, ObservedPod, RecordedExecution};

/// The upgrade an earlier attempt recorded, placed again. Sandbox-manager
/// compares the target, the target state and the authorization's id; a
/// stopped sandbox's upgrade never accepts memory loss and names no
/// checkpoint.
fn upgrade_again(recorded: RecordedRuntimeUpgrade) -> PodUpgrade {
    PodUpgrade {
        authorization_reason: format!(
            "finish runtime upgrade {} of a stopped sandbox to {}",
            recorded.operation_id, recorded.target
        ),
        operation_id: recorded.operation_id,
        target: recorded.target,
        authorization_id: recorded.authorization_id,
        memory_loss: false,
        target_state: PodRuntimeUpgradeTargetState::Stopped,
        checkpoint_id: None,
        checkpoint_local_artifact_id: None,
        fence_epoch: 0,
        pinned_worker_node_name: None,
    }
}

/// The retryable refusal for a stopped sandbox whose execution another
/// activation owns: a user start, or this upgrade on another replica.
fn activation_in_flight(sandbox_id: SandboxId) -> SubstrateError {
    SubstrateError::Unavailable {
        message: format!(
            "another activation owns stopped sandbox {sandbox_id}; retry its runtime upgrade"
        ),
    }
}

/// How often the operation rereads the node's publication once the upgrade
/// settled.
const PUBLICATION_POLL: Duration = Duration::from_millis(200);

/// How long the disk backup's enqueue waits before it asks a node that
/// refused it as unavailable again, the cadence the generation-bound
/// suspend's observation retries at (`adapter/suspend.rs`).
const BACKUP_ENQUEUE_RETRY: Duration = Duration::from_millis(250);

/// How long an activation keeps asking for the backup a stopped upgrade left
/// owed while the node refuses it as unavailable. It has no phase deadline of
/// its own to spend; this covers a host mutation such as a network-slot
/// reset.
const OWED_BACKUP_ENQUEUE_WINDOW: Duration = Duration::from_secs(2);

/// The pod a boot placed, as its execution named it, and the operation it
/// carries.
pub(crate) struct BootedPod {
    pub(crate) name: String,
    pub(crate) uid: Option<PodUid>,
    pub(crate) operation_id: uuid::Uuid,
}

impl KubernetesSubstrate {
    pub(super) async fn upgrade_stopped_runtime_on_kubernetes(
        &self,
        sandbox_id: SandboxId,
        timeout: Duration,
    ) -> Result<StoppedRuntimeUpgrade, SubstrateError> {
        let sandbox = self.store.require_sandbox(sandbox_id).await?;
        let lifecycle = normalize_lifecycle(&sandbox.lifecycle);
        if lifecycle != "stopped" {
            // A drain's re-placement holds a stopped sandbox `restoring`
            // while it moves the disk, and leaves it `stopped` again: as for
            // a disk still moving off a draining node, a retry may succeed.
            if lifecycle == "restoring" {
                let (_, marker, _) = self
                    .store
                    .fetch_restore_ownership_snapshot(sandbox_id)
                    .await?;
                if marker.as_deref() == Some(SandboxLifecycle::Stopped.as_str()) {
                    return Err(SubstrateError::Unavailable {
                        message: format!(
                            "a drain is re-placing stopped sandbox {sandbox_id}; retry its \
                             runtime upgrade once it's placed"
                        ),
                    });
                }
            }
            return Err(SubstrateError::Conflict {
                message: format!(
                    "a runtime upgrade without a start needs a stopped sandbox, not {}",
                    sandbox.lifecycle
                ),
            });
        }
        // Encrypted stopped disks cannot be backed up via plaintext capture.
        if sandbox.volume_encryption {
            return Err(SubstrateError::FailedPrecondition {
                message: format!(
                    "stopped sandbox {sandbox_id} runs on encrypted volumes, whose stopped disk \
                     can't be backed up, so its runtime can't be upgraded until it is started"
                ),
            });
        }
        let left = self.store.stopped_runtime_upgrade_claim(sandbox_id).await?;
        if left.as_ref().is_some_and(|claim| claim.live) {
            return Err(SubstrateError::Unavailable {
                message: format!(
                    "another runtime upgrade of stopped sandbox {sandbox_id}, or a drain's \
                     re-placement, is in flight; retry"
                ),
            });
        }
        // The pod an earlier attempt left at its execution, which a retry
        // reuses when it carries the recorded operation.
        let mut retained_pod_name = None;
        let mut retrying_generation = None;
        let upgrade = match left {
            // Take over the expired upgrade claim first so nothing races the read.
            Some(StoppedRuntimeUpgradeClaim {
                generation,
                activation_attempt_id,
                pod_name,
                upgrade: Some(_),
                ..
            }) => {
                retained_pod_name = Some(pod_name);
                retrying_generation = Some(generation);
                let takeover = self
                    .store
                    .take_over_stopped_runtime_upgrade(
                        sandbox_id,
                        generation,
                        activation_attempt_id,
                        SandboxActivationAttemptId::new(),
                    )
                    .await
                    .map_err(|error| match error {
                        SubstrateError::ActivationInFlight { .. } => {
                            activation_in_flight(sandbox_id)
                        }
                        error => error,
                    })?;
                let recorded = self
                    .upgrade_recorded_under(sandbox_id, generation, takeover)
                    .await;
                // End the takeover lease on every outcome so it never blocks starts/retries.
                self.store
                    .expire_activation_attempt_best_effort(sandbox_id, generation, takeover)
                    .await;
                Some(upgrade_again(recorded?))
            }
            // An expired unrecorded `stopped` claim belongs to a drain re-placement.
            Some(_) | None => self.plan_upgrade(sandbox_id).await?,
        };
        let Some(upgrade) = upgrade else {
            return Ok(StoppedRuntimeUpgrade::AsRecorded);
        };
        // A stopped sandbox whose disk is only in object storage has no node
        // to boot it on; the upgrade doesn't stage one.
        let source = self.store.restore_source_plan(sandbox_id).await?;
        if source.stopped_evacuation_unplaced {
            return Err(SubstrateError::Unavailable {
                message: format!(
                    "stopped sandbox {sandbox_id} is moving off a draining node; retry its runtime \
                     upgrade once it's placed"
                ),
            });
        }
        let Some(source_node) = source.node_name else {
            return Err(SubstrateError::FailedPrecondition {
                message: format!(
                    "stopped sandbox {sandbox_id}'s disk isn't on a node, so its runtime can't be \
                     upgraded until it is started"
                ),
            });
        };
        // Only boot where placement pins the disk to a registered node.
        if self.store.disk_pin_node_name(sandbox_id).await?.as_deref() != Some(source_node.as_str())
        {
            return Err(SubstrateError::FailedPrecondition {
                message: format!(
                    "stopped sandbox {sandbox_id}'s disk node {source_node} isn't the registered \
                     node its placement pins the disk to, so its runtime can't be upgraded until \
                     it is started"
                ),
            });
        }
        // Discount the network slot held by a reusable upgrade pod on retry.
        let held = retained_pod_name
            .as_deref()
            .and_then(|name| self.lookup_sandbox_pod(name))
            .filter(|pod| {
                pod.carries_runtime_upgrade(upgrade.operation_id)
                    && pod.node_name() == Some(source_node.as_str())
                    && !pod.is_deleting()
                    && !pod.is_terminal()
            })
            .map_or(0, |pod| pod.network_slot_request());
        if let Some(refusal) = self.local_source_node_refusal(&source_node, held) {
            let message = format!(
                "stopped sandbox {sandbox_id}'s disk is on node {source_node}, which {}, so its \
                 runtime can't be upgraded there",
                refusal.describe()
            );
            return Err(if refusal.is_lasting() {
                SubstrateError::FailedPrecondition { message }
            } else {
                SubstrateError::Unavailable {
                    message: format!("{message}; retry"),
                }
            });
        }

        let (wait_budget, phase_deadline) = self.budgets.ready_wait_bounds(timeout);
        // No client entry loaded the sandbox: the upgrade's pod is labeled
        // from the sandbox's own record, as a reconciler's rebuild is.
        let assignment = ActivationAttemptAssignment::new(
            SandboxActivationAttemptId::new(),
            SandboxTransitionTargetState::Stopped,
            pplx_space_substrate::KeyResolution::Unresolved,
        )
        .retrying_generation(retrying_generation);
        let mut booted_pod = None;
        let booted = match tokio::time::timeout(
            wait_budget,
            Box::pin(self.boot_for_upgrade(
                &sandbox,
                &source_node,
                &upgrade,
                &assignment,
                phase_deadline,
                &mut booted_pod,
            )),
        )
        .await
        {
            Ok(booted) => booted,
            Err(_elapsed) => Err(PodUpgradeFailure::MayStillRun(SubstrateError::Timeout {
                message: format!(
                    "the runtime upgrade of stopped sandbox {sandbox_id} didn't finish within \
                     {}s; retry to converge",
                    wait_budget.as_secs()
                ),
                phase: None,
            })),
        };
        let Some((attempt_id, generation)) = assignment.assigned() else {
            // Nothing was claimed, so nothing was placed.
            return Err(match booted {
                Ok(()) => SubstrateError::Failed {
                    message: "the runtime upgrade booted without an activation attempt".to_string(),
                },
                Err(failure) => failure.into_error(),
            });
        };
        // The node may still be working on it: the claim keeps its lease, so
        // nothing takes the execution mid-upgrade, and a retry once the lease
        // ends re-drives it.
        let settled = match booted {
            Err(
                PodUpgradeFailure::MayStillRun(error)
                | PodUpgradeFailure::LedgerSettlementFailed(error),
            ) => return Err(error),
            Err(PodUpgradeFailure::Settled(failure) | PodUpgradeFailure::LeftOnTarget(failure)) => {
                Err(failure)
            }
            Ok(()) => Ok(()),
        };
        // Only an upgraded disk needs the backup: a rollback put back the disk
        // the sandbox stopped with.
        let retired = self
            .retire_upgrade_boot(
                sandbox_id,
                generation,
                attempt_id,
                booted_pod,
                settled.is_ok().then_some(phase_deadline),
            )
            .await;
        let error = match (settled, retired) {
            (Ok(()), Ok(())) => {
                tracing::info!(
                    sandbox_id = %sandbox_id,
                    operation_id = %upgrade.operation_id,
                    to = %upgrade.target,
                    "upgraded the stopped sandbox's runtime without starting it"
                );
                return Ok(StoppedRuntimeUpgrade::Upgraded {
                    target: upgrade.target,
                    operation_id: upgrade.operation_id,
                });
            }
            (Ok(()), Err(error)) => error,
            (Err(failure), Ok(())) => failure,
            (Err(failure), Err(retire_error)) => unretired_settled_failure(failure, retire_error),
        };
        self.store
            .expire_activation_attempt_best_effort(sandbox_id, generation, attempt_id)
            .await;
        Err(error)
    }

    /// Enqueue the disk backup a stopped sandbox's expired runtime upgrade may
    /// still owe before another activation claims the execution and clears its
    /// record. Reserves the expired claim, deletes any leftover upgrade pod,
    /// abandons the operation on the disk node, enqueues the current-instance
    /// disk backup, and retires the execution while keeping placement. Returns
    /// the paid operation ID; lasting refusals (missing/gone node, `NotFound`,
    /// `FailedPrecondition`, `InvalidArgument`) answer 412, others stay 503.
    pub(crate) async fn enqueue_backup_owed_by_stopped_upgrade(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<uuid::Uuid>, SubstrateError> {
        let Some(StoppedRuntimeUpgradeClaim {
            generation,
            activation_attempt_id,
            node_name,
            live: false,
            upgrade: Some(recorded),
            ..
        }) = self.store.stopped_runtime_upgrade_claim(sandbox_id).await?
        else {
            return Ok(None);
        };
        let reason = |what: &str| owed_backup_reason(sandbox_id, &recorded, what);
        let unreachable = |cause: &str| owed_backup_unreachable(sandbox_id, &recorded, cause);
        // An attempt that ended between creating its pod and persisting it
        // leaves no node on the execution. The backup then goes only where
        // the placement pins the disk (`restore_source::disk_pin_node_name`):
        // backing up a node without the upgraded disk would clear the record
        // while the durable copy is still the pre-upgrade disk.
        let node_name = match node_name {
            Some(node_name) => node_name,
            None => self
                .store
                .disk_pin_node_name(sandbox_id)
                .await?
                .ok_or_else(|| {
                    unreachable(
                        "its execution names no node, and the sandbox's placement names no \
                     registered node holding its disk",
                    )
                })?,
        };
        if self.local_source_node_refusal(&node_name, 0)
            == Some(LocalSourceNodeRefusal::Unregistered)
        {
            return Err(unreachable(&format!(
                "its disk was on node {node_name}, which is gone"
            )));
        }
        // Nothing here may touch the upgrade's pod or operation while a retry
        // of it could own them, and the operation id is the retry's too, so
        // the expired claim is taken over first, in one fenced update: a
        // retry, a drain or another activation that comes later sees a live
        // claim and refuses. Every early answer below ends that claim's lease
        // again, so the next attempt retries at once.
        let reserved = SandboxActivationAttemptId::new();
        if !self
            .store
            .reserve_expired_stopped_upgrade(
                sandbox_id,
                generation,
                activation_attempt_id,
                reserved,
            )
            .await?
        {
            return Err(SubstrateError::Unavailable {
                message: reason(
                    "waits: the upgrade's execution changed hands since it was read; retry",
                ),
            });
        }
        let owed = self
            .finish_reserved_owed_backup(sandbox_id, generation, reserved, &recorded, &node_name)
            .await;
        if owed.is_err() {
            self.store
                .expire_activation_attempt_best_effort(sandbox_id, generation, reserved)
                .await;
        }
        owed
    }

    /// The rest of [`Self::enqueue_backup_owed_by_stopped_upgrade`], under
    /// the claim `reserved` holds on the upgrade's execution of `generation`.
    async fn finish_reserved_owed_backup(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        reserved: SandboxActivationAttemptId,
        recorded: &RecordedRuntimeUpgrade,
        node_name: &str,
    ) -> Result<Option<uuid::Uuid>, SubstrateError> {
        let reason = |what: &str| owed_backup_reason(sandbox_id, recorded, what);
        let unreachable = |cause: &str| owed_backup_unreachable(sandbox_id, recorded, cause);
        // Delete the leftover upgrade pod by UID and confirm it is gone before
        // capturing, so a kubelet retry cannot boot after the disk snapshot.
        let leftover = self
            .store
            .leftover_stopped_upgrade(sandbox_id)
            .await?
            .filter(|leftover| {
                leftover.operation_id == recorded.operation_id
                    && leftover.generation == generation
                    && leftover.activation_attempt_id == reserved
                    && leftover.lease_live
            })
            .ok_or_else(|| SubstrateError::Unavailable {
                message: reason(
                    "waits: the upgrade's execution changed hands since it was read; retry",
                ),
            })?;
        if !self
            .remove_leftover_upgrade_pod(sandbox_id, &leftover)
            .await?
        {
            return Err(SubstrateError::Unavailable {
                message: reason(
                    "waits until the upgrade's pod, whose create kubelet may still retry, is \
                     gone; retry",
                ),
            });
        }
        self.enqueue_disk_backup_on_node(
            sandbox_id,
            node_name,
            Instant::now() + OWED_BACKUP_ENQUEUE_WINDOW,
        )
        .await
        .map_err(|failure| match failure {
            BackupEnqueueFailure::Unknown(cause) => {
                unreachable(&format!("node {node_name} holds no such sandbox ({cause})"))
            }
            BackupEnqueueFailure::Lasting(cause) => SubstrateError::FailedPrecondition {
                message: reason(&format!(
                    "was refused by node {node_name} ({cause}); it stays refused until an \
                     operator repairs the sandbox's state or the node, or deletes the sandbox"
                )),
            },
            BackupEnqueueFailure::Transient(cause) => SubstrateError::Unavailable {
                message: reason(&format!("couldn't be enqueued: {cause}; retry")),
            },
        })?;
        tracing::info!(
            sandbox_id = %sandbox_id,
            operation_id = %recorded.operation_id,
            node_name,
            "enqueued the disk backup a stopped sandbox's runtime upgrade left owed"
        );
        // Retire the execution fenced on generation + reserved attempt while
        // keeping placement, so the activation mints its own execution.
        let Some(execution) = self
            .store
            .active_execution_status(sandbox_id)
            .await?
            .filter(|execution| {
                execution.generation == generation
                    && execution.activation_attempt_id == Some(reserved)
            })
        else {
            return Err(SubstrateError::Unavailable {
                message: reason(
                    "is enqueued, but the upgrade's execution changed hands before it was \
                     retired; retry",
                ),
            });
        };
        let identity = ExecutionIdentity {
            pod_name: parse_pod_name(&execution.pod_name)?,
            generation: Some(execution.generation),
            activation_attempt_id: execution.activation_attempt_id,
            recorded: RecordedExecution::Read {
                pod_uid: execution.pod_uid.clone(),
                route_activation_id: execution.route_activation_id,
            },
            pod: ObservedPod::Absent,
        };
        if !self
            .store
            .retire_stopped_upgrade_execution(sandbox_id, &identity)
            .await?
        {
            return Err(SubstrateError::Unavailable {
                message: reason(
                    "is enqueued, but the upgrade's execution changed before it was retired; \
                     retry",
                ),
            });
        }
        Ok(Some(recorded.operation_id))
    }

    /// The upgrade the execution of `generation` records while `takeover`
    /// holds its claim. Anything else is an error: the execution changed
    /// hands, or recorded no upgrade.
    async fn upgrade_recorded_under(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        takeover: SandboxActivationAttemptId,
    ) -> Result<RecordedRuntimeUpgrade, SubstrateError> {
        self.store
            .stopped_runtime_upgrade_claim(sandbox_id)
            .await?
            .filter(|current| {
                current.generation == generation && current.activation_attempt_id == takeover
            })
            .and_then(|current| current.upgrade)
            .ok_or_else(|| SubstrateError::Unavailable {
                message: format!(
                    "stopped sandbox {sandbox_id}'s execution changed hands during its runtime \
                     upgrade's takeover; retry"
                ),
            })
    }

    /// The upgrade the start-time decision chooses, or `None` to stay on the
    /// recorded environment.
    async fn plan_upgrade(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<PodUpgrade>, SubstrateError> {
        Ok(self
            .decide_runtime_upgrade(sandbox_id, UpgradeActivation::Start, None)
            .await?
            .map(|decided| {
                decided.pod_upgrade(sandbox_id, PodRuntimeUpgradeTargetState::Stopped, 0)
            }))
    }

    /// Claim the sandbox's execution under `assignment`, record `upgrade` on
    /// it, place its pod in the runtime-upgrade mode on `source_node`, the
    /// node holding its disk, and wait for the node to
    /// settle it and publish the result. Records the pod's name and UID in
    /// `pod` once this call owns the execution.
    async fn boot_for_upgrade(
        &self,
        sandbox: &Sandbox,
        source_node: &str,
        upgrade: &PodUpgrade,
        assignment: &ActivationAttemptAssignment,
        phase_deadline: Instant,
        pod: &mut Option<BootedPod>,
    ) -> Result<(), PodUpgradeFailure> {
        let sandbox_id = sandbox.id;
        let changed_hands = || SubstrateError::Unavailable {
            message: format!(
                "stopped sandbox {sandbox_id}'s execution changed hands before its runtime \
                 upgrade; retry"
            ),
        };
        // Pin to the prechecked disk node so a retry never boots elsewhere.
        match self
            .ensure_pod_exists(
                sandbox,
                None,
                Some(source_node),
                None,
                PodMaterializationOwnership::new(None, None, Some(assignment.clone()))
                    .upgrading_runtime(Some(upgrade.clone())),
            )
            .await
        {
            Ok(()) => {}
            Err(MaterializeError {
                error: SubstrateError::ActivationInFlight { .. },
                ..
            }) => {
                return Err(PodUpgradeFailure::MayStillRun(activation_in_flight(
                    sandbox_id,
                )));
            }
            // When the first attempt is proven not to have created an upgrade
            // pod (e.g. Kubernetes rejected the POST and a follow-up GET
            // confirmed absence), retire the fenced record so it doesn't leave
            // an unpayable backup obligation. Retries keep the inherited debt.
            Err(MaterializeError {
                error,
                upgrade_pod: UpgradePod::Absent,
            }) if assignment.expected_generation().is_none() => {
                return Err(PodUpgradeFailure::Settled(error));
            }
            Err(MaterializeError { error, .. }) => {
                return Err(PodUpgradeFailure::MayStillRun(error));
            }
        }
        let attempt_id = assignment.assigned_or_requested();
        let fence = self
            .store
            .reconcile_activation_fence(
                sandbox_id,
                attempt_id,
                None,
                SandboxTransitionTargetState::Stopped,
            )
            .await
            .map_err(PodUpgradeFailure::MayStillRun)?;
        // Only an attempt this call owns may read the pod as the upgrade's.
        if fence.owned_attempt_id() != Some(attempt_id) {
            return Err(PodUpgradeFailure::MayStillRun(changed_hands()));
        }
        *pod = Some(BootedPod {
            name: fence.execution.pod_name.clone(),
            uid: fence.execution.pod_uid.clone(),
            operation_id: upgrade.operation_id,
        });
        // This call owns the attempt, so it created the pod or found it.
        // The settled pod's UID matters to a start, whose Wake must reach
        // the pod the outcome was read from; nothing here wakes a pod. What
        // ends this upgrade is the node's publication below, which says the
        // sandbox is at rest under the target, and a pod booting the same
        // operation after that is answered without booting.
        let _settled_pod_uid = self
            .settle_pod_runtime_upgrade(
                sandbox_id,
                &fence.execution.pod_name,
                PodUpgradeWait {
                    missing: MissingPod::Gone,
                    not_started: NotStartedPod::Keep,
                    carrier: None,
                },
                upgrade,
                phase_deadline,
            )
            .await?;
        // The pod stays until the node has published the upgrade's result,
        // which is what says the sandbox ended at rest under the target.
        self.await_stopped_publication(sandbox_id, upgrade.target, phase_deadline)
            .await
    }

    /// Wait until the node has published `sandbox_id` stopped under
    /// `target`, or until `deadline`. Each read gets the time left to the
    /// deadline, at least the floor an observation of the upgrade gets, so a
    /// database that never answers holds the wait at most that past it.
    pub(crate) async fn await_stopped_publication(
        &self,
        sandbox_id: SandboxId,
        target: EnvironmentReference,
        deadline: Instant,
    ) -> Result<(), PodUpgradeFailure> {
        let unpublished = || {
            PodUpgradeFailure::MayStillRun(SubstrateError::Timeout {
                message: format!(
                    "stopped sandbox {sandbox_id} is upgraded, but its node hasn't published it \
                     stopped under {target} yet; retry to converge"
                ),
                phase: None,
            })
        };
        loop {
            let read_deadline = deadline.max(Instant::now() + NODE_READ_FLOOR);
            let published = tokio::time::timeout_at(
                read_deadline,
                self.store.published_stopped_under(sandbox_id, target),
            )
            .await
            .map_err(|_elapsed| unpublished())?
            .map_err(PodUpgradeFailure::MayStillRun)?;
            if published {
                return Ok(());
            }
            if Instant::now() + PUBLICATION_POLL >= deadline {
                return Err(unpublished());
            }
            tokio::time::sleep(PUBLICATION_POLL).await;
        }
    }

    /// Delete the execution's pod and finish the execution. With `backup`,
    /// the upgraded disk's current-instance backup is enqueued first, so the
    /// backup that replaces the durable copy is of the environment the node
    /// published; a node that refuses it as unavailable is asked again until
    /// `backup`'s deadline, and a failed enqueue keeps the execution for a
    /// retry. `booted`
    /// is the pod as the boot saw it, for when the execution is no longer
    /// active and no other attempt adopted it (a rollback's receipt retired
    /// it, say): the pod at its name is still deleted, under the UID the boot
    /// saw or, when the execution hadn't recorded one, the UID of the pod
    /// there that carries the boot's operation.
    pub(crate) async fn retire_upgrade_boot(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        attempt_id: SandboxActivationAttemptId,
        booted: Option<BootedPod>,
        backup: Option<Instant>,
    ) -> Result<(), SubstrateError> {
        let execution = match self
            .store
            .active_execution_status(sandbox_id)
            .await?
            .filter(|execution| execution.generation == generation)
        {
            Some(execution) if execution.activation_attempt_id == Some(attempt_id) => execution,
            // Another attempt adopted the execution, and its pod with it.
            // Otherwise it never materialized or something else finished it,
            // but not necessarily its pod. A pod at that name with another
            // UID isn't this boot's.
            adopted => {
                if adopted.is_none()
                    && let Some(BootedPod {
                        name,
                        uid,
                        operation_id,
                    }) = booted
                {
                    let name = parse_pod_name(&name)?;
                    let uid = match uid {
                        Some(uid) => Some(uid),
                        None => self.upgrade_pod_uid(&name, operation_id).await?,
                    };
                    // A pod there with another UID isn't this boot's, and
                    // no execution tracks it for this retire to forget.
                    if let Some(uid) = uid {
                        self.delete_upgrade_pod(&name, &uid).await?;
                    }
                }
                // The upgrade isn't done while its backup is unconfirmed.
                if backup.is_some() {
                    return Err(SubstrateError::Unavailable {
                        message: format!(
                            "stopped sandbox {sandbox_id}'s upgraded execution left this attempt \
                             before its disk backup was enqueued; retry"
                        ),
                    });
                }
                return Ok(());
            }
        };
        let pod_name = parse_pod_name(&execution.pod_name)?;
        // An attempt can end between creating the pod and recording its UID.
        // The pod's name is this generation's, so the live pod identifies it.
        let pod_uid = match execution.pod_uid.clone() {
            Some(uid) => Some(uid),
            None => self
                .lookup_or_fetch_sandbox_pod(pod_name.as_str())
                .await
                .map_err(|error| {
                    crate::pod_ops::kube_error_for_substrate(
                        "failed to read the upgrade's pod",
                        error,
                    )
                })?
                .and_then(|pod| pod.pod_uid()),
        };
        if let Some(deadline) = backup {
            self.enqueue_upgraded_disk_backup(
                sandbox_id,
                execution.k8s_node_name.as_deref(),
                deadline,
            )
            .await?;
        }
        // Re-check execution ownership before deleting so a stale retire never
        // deletes a retry's reused pod; a UID mismatch keeps the execution for retry.
        if let Some(pod_uid) = &pod_uid {
            let still_owned = self
                .store
                .active_execution_status(sandbox_id)
                .await?
                .is_some_and(|current| {
                    current.generation == generation
                        && current.activation_attempt_id == Some(attempt_id)
                });
            if !still_owned {
                return Err(SubstrateError::Unavailable {
                    message: format!(
                        "stopped sandbox {sandbox_id}'s runtime upgrade execution changed before \
                         its pod was deleted; retry"
                    ),
                });
            }
            if !self.delete_upgrade_pod(&pod_name, pod_uid).await? {
                return Err(SubstrateError::Unavailable {
                    message: format!(
                        "stopped sandbox {sandbox_id}'s runtime upgrade pod {pod_name} is no \
                         longer the one with UID {pod_uid}, so its execution isn't retired; retry"
                    ),
                });
            }
        }
        let identity = ExecutionIdentity {
            pod_name,
            generation: Some(execution.generation),
            activation_attempt_id: execution.activation_attempt_id,
            recorded: RecordedExecution::Read {
                pod_uid: execution.pod_uid.clone(),
                route_activation_id: execution.route_activation_id,
            },
            pod: ObservedPod::Absent,
        };
        // Generation- and attempt-guarded: a successor keeps its execution.
        // An execution that changed since it was read stays active, with what
        // it recorded, so this retire isn't done. The sandbox stays placed on
        // the node holding its disk, so a drain still evacuates it.
        if !self
            .store
            .retire_stopped_upgrade_execution(sandbox_id, &identity)
            .await?
        {
            return Err(SubstrateError::Unavailable {
                message: format!(
                    "stopped sandbox {sandbox_id}'s runtime upgrade execution changed before it \
                     was retired; retry"
                ),
            });
        }
        Ok(())
    }

    /// Enqueue the upgraded disk backup on `node_name` by node name (the pod
    /// may have no IP yet), mapping lasting refusals to 412 and transient to 503.
    async fn enqueue_upgraded_disk_backup(
        &self,
        sandbox_id: SandboxId,
        node_name: Option<&str>,
        deadline: Instant,
    ) -> Result<(), SubstrateError> {
        let unavailable = |reason: String| SubstrateError::Unavailable {
            message: format!(
                "stopped sandbox {sandbox_id} is upgraded, but its disk backup isn't enqueued: \
                 {reason}; retry"
            ),
        };
        let pinned_node;
        let node_name = match node_name {
            Some(node_name) => node_name,
            None => {
                pinned_node = self.store.disk_pin_node_name(sandbox_id).await?;
                pinned_node.as_deref().ok_or_else(|| {
                    unavailable(
                        "its execution names no node, and its placement pins no registered node"
                            .to_string(),
                    )
                })?
            }
        };
        self.enqueue_disk_backup_on_node(sandbox_id, node_name, deadline)
            .await
            .map_err(|failure| match failure {
                BackupEnqueueFailure::Transient(cause) => unavailable(cause),
                BackupEnqueueFailure::Unknown(cause) => SubstrateError::FailedPrecondition {
                    message: format!(
                        "stopped sandbox {sandbox_id} is upgraded, but node {node_name} holds no \
                         such sandbox ({cause}), so its upgraded disk can't be backed up"
                    ),
                },
                BackupEnqueueFailure::Lasting(cause) => SubstrateError::FailedPrecondition {
                    message: format!(
                        "stopped sandbox {sandbox_id} is upgraded, and its disk backup was \
                         refused on node {node_name} ({cause}); it stays refused until an \
                         operator repairs the sandbox's state or the node, or deletes the sandbox"
                    ),
                },
            })
    }

    /// Enqueue the current-instance disk backup on `node_name` under `deadline`,
    /// retrying `Unavailable` every [`BACKUP_ENQUEUE_RETRY`] while host cleanup clears.
    async fn enqueue_disk_backup_on_node(
        &self,
        sandbox_id: SandboxId,
        node_name: &str,
        deadline: Instant,
    ) -> Result<(), BackupEnqueueFailure> {
        let timed_out = || {
            BackupEnqueueFailure::Transient(format!(
                "timed out enqueuing stopped sandbox {sandbox_id}'s disk backup on node {node_name}"
            ))
        };
        let (_addr, mut client) =
            tokio::time::timeout_at(deadline, self.node_worker_client(node_name))
                .await
                .map_err(|_elapsed| timed_out())?
                .map_err(BackupEnqueueFailure::Transient)?;
        loop {
            match tokio::time::timeout_at(
                deadline,
                enqueue_artifact_backup_status_with_client(
                    &mut client,
                    sandbox_id,
                    ArtifactKind::Disk,
                    BackupSource::CurrentInstance,
                ),
            )
            .await
            .map_err(|_elapsed| timed_out())?
            {
                Ok(_) => return Ok(()),
                Err(EnqueueArtifactBackupFailure::Refused(status))
                    if status.code() == tonic::Code::Unavailable
                        && Instant::now() + BACKUP_ENQUEUE_RETRY < deadline =>
                {
                    tracing::debug!(
                        sandbox_id = %sandbox_id,
                        node_name,
                        %status,
                        "retrying a stopped sandbox's disk backup enqueue the node refused as \
                         unavailable"
                    );
                    tokio::time::sleep(BACKUP_ENQUEUE_RETRY).await;
                }
                Err(failure) => return Err(BackupEnqueueFailure::of(failure)),
            }
        }
    }

    async fn lookup_or_fetch_sandbox_pod(
        &self,
        pod_name: &str,
    ) -> Result<Option<std::sync::Arc<crate::SandboxPodView>>, kube::Error> {
        if let Some(pod) = self.lookup_sandbox_pod(pod_name) {
            return Ok(Some(pod));
        }
        self.read_sandbox_pod_uncached_bounded(pod_name).await
    }

    /// The UID of the pod at `pod_name` when it carries `operation_id`, from
    /// the reflector or, when the cache misses or holds a stale pod without
    /// `operation_id`, an uncached read. A pod there without the operation
    /// isn't the boot's.
    async fn upgrade_pod_uid(
        &self,
        pod_name: &PodName,
        operation_id: uuid::Uuid,
    ) -> Result<Option<PodUid>, SubstrateError> {
        if let Some(pod) = self
            .lookup_sandbox_pod(pod_name.as_str())
            .filter(|pod| pod.carries_runtime_upgrade(operation_id))
        {
            return Ok(pod.pod_uid());
        }
        let pod = self
            .read_sandbox_pod_uncached_bounded(pod_name.as_str())
            .await
            .map_err(|error| SubstrateError::Unavailable {
                message: format!(
                    "failed to read the runtime upgrade's pod {pod_name}: {error}; retry"
                ),
            })?;
        Ok(pod
            .filter(|pod| pod.carries_runtime_upgrade(operation_id))
            .and_then(|pod| pod.pod_uid()))
    }

    /// Delete the pod at `pod_name`, but only while it's the one with `uid`.
    /// Answers `false` when a pod with another UID holds the name, which the
    /// delete leaves alone, and `true` once no pod with `uid` is there. A failed
    /// delete is retryable: the execution is kept, and a retry takes it over
    /// and retires it again.
    pub(crate) async fn delete_upgrade_pod(
        &self,
        pod_name: &PodName,
        uid: &PodUid,
    ) -> Result<bool, SubstrateError> {
        match delete_sandbox_pod_fenced(&self.k8s, pod_name, uid, None).await {
            Ok(FencedPodDeleteOutcome::Deleted | FencedPodDeleteOutcome::NotFound) => Ok(true),
            Ok(FencedPodDeleteOutcome::PreconditionFailed) => Ok(false),
            Err(error) => Err(SubstrateError::Unavailable {
                message: format!(
                    "failed to delete the runtime upgrade's pod {pod_name}: {error}; retry"
                ),
            }),
        }
    }
}

/// Why a stopped sandbox's disk backup wasn't enqueued, split by whether a
/// retry can change it.
enum BackupEnqueueFailure {
    /// Sandbox-manager holds no such sandbox (`NotFound`).
    Unknown(String),
    /// Sandbox-manager refused it for a reason no retry changes
    /// (`FailedPrecondition`, `InvalidArgument`): its sandbox is failed,
    /// quarantined or being deleted, its local files are missing, or the
    /// node isn't configured for backups.
    Lasting(String),
    /// The node, or the way to it, failed or was busy, or the sandbox isn't
    /// stopped yet (`Aborted`): it may still get there, as when kubelet
    /// retried the upgrade pod's boot after the node settled the upgrade.
    Transient(String),
}

impl BackupEnqueueFailure {
    fn of(failure: EnqueueArtifactBackupFailure) -> Self {
        match failure {
            EnqueueArtifactBackupFailure::Refused(status) => {
                let cause = || format!("{:?}: {}", status.code(), status.message());
                match status.code() {
                    tonic::Code::NotFound => Self::Unknown(cause()),
                    tonic::Code::FailedPrecondition | tonic::Code::InvalidArgument => {
                        Self::Lasting(cause())
                    }
                    _ => Self::Transient(status.to_string()),
                }
            }
            EnqueueArtifactBackupFailure::Response(error) => Self::Transient(error.to_string()),
        }
    }
}

/// Map a settled non-target failure whose retire also failed: retryable (503)
/// unless the retire itself is permanently unretirable (`Failed`).
pub(crate) fn unretired_settled_failure(
    failure: SubstrateError,
    retire_error: SubstrateError,
) -> SubstrateError {
    match retire_error {
        SubstrateError::Failed { message } => SubstrateError::Failed {
            message: format!("{failure}; {message}"),
        },
        retire_error => SubstrateError::Unavailable {
            message: format!("{failure}; its execution isn't retired yet ({retire_error}); retry"),
        },
    }
}

/// The execution's pod name as a [`PodName`]. One that doesn't parse can't
/// name a pod to delete, so no retry retires the execution; the retire
/// refuses before it changes anything, and the execution stays for an
/// operator.
fn parse_pod_name(name: &str) -> Result<PodName, SubstrateError> {
    PodName::parse(name).map_err(|error| SubstrateError::Failed {
        message: format!(
            "the runtime upgrade's execution names an invalid pod {name:?} ({error}); it's kept \
             unretired"
        ),
    })
}

/// Why the disk backup a stopped sandbox's runtime upgrade owes `what`.
fn owed_backup_reason(
    sandbox_id: SandboxId,
    recorded: &RecordedRuntimeUpgrade,
    what: &str,
) -> String {
    format!(
        "stopped sandbox {sandbox_id}'s runtime upgrade {} to {} may have changed its disk, and \
         the disk backup it owes {what}",
        recorded.operation_id, recorded.target
    )
}

/// The lasting refusal of an owed backup that `cause` keeps from ever being
/// enqueued.
fn owed_backup_unreachable(
    sandbox_id: SandboxId,
    recorded: &RecordedRuntimeUpgrade,
    cause: &str,
) -> SubstrateError {
    SubstrateError::FailedPrecondition {
        message: owed_backup_reason(
            sandbox_id,
            recorded,
            &format!("can never be enqueued: {cause}; the sandbox can only be deleted"),
        ),
    }
}
