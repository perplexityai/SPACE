//! The upgrade's phases against the real store and scripted node work. The
//! fake keeps a model of the instance disk, its preserved copy and the
//! checkpoint, so each test can check what a failure leaves behind.

use super::*;
use crate::db::fixture::insert_test_sandbox;
use crate::db::{ActivationKind, ActivationRouteAdmission};
use pplx_space_sandbox_model::{SandboxCleanupEpisodeId, SandboxId};
use pplx_space_snapshot_model::LocalArtifactId;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

struct Environments {
    source: ExecutionMetadata,
    target: ExecutionMetadata,
    /// Another kernel: a cold start can't boot the source disk under it.
    incompatible: ExecutionMetadata,
}

fn environments() -> Environments {
    let compiled = pplx_space_node_runtime_core::catalog::CompiledEnvironment::for_architecture(
        pplx_space_cpu_arch::Arch::X86_64,
    )
    .unwrap();
    let executions: Vec<_> = compiled
        .iter()
        .map(|environment| environment.definition().execution_requirements().unwrap())
        .collect();
    let source = executions[0].clone();
    let boots_source = |candidate: &ExecutionMetadata| {
        crate::service::create_support::bind_disk_execution(Some(candidate), source.clone()).is_ok()
    };
    let target = executions[1..]
        .iter()
        .find(|candidate| boots_source(candidate))
        .unwrap()
        .clone();
    let incompatible = executions[1..]
        .iter()
        .find(|candidate| !boots_source(candidate))
        .unwrap()
        .clone();
    // The target keeps the kernel but not the snapshot format: the cold
    // start must honor a consumer whose format differs from the producer's.
    assert_ne!(target.state_format(), source.state_format());
    Environments {
        source,
        target,
        incompatible,
    }
}

fn reference(execution: &ExecutionMetadata) -> EnvironmentReference {
    execution.environment().unwrap()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Boot {
    /// Claim the sandbox, write the disk and become started.
    Succeed,
    /// Claim the sandbox, write the disk, then fail; the activation's cleanup
    /// returns the sandbox to its old state after `cleanup_after`.
    FailAfterWriting,
    /// Fail before claiming anything.
    FailBeforeClaim,
    /// Claim the sandbox, then fail as it is deleted.
    FailAsDeleted,
    /// Fail like `FailAfterWriting`; auto-lifecycle then stops the sandbox
    /// the cleanup returned to suspended.
    FailAfterAutoStop,
    /// Become started, then report an error anyway.
    SucceedThenFail,
    /// Claim the sandbox and write the disk, then never answer, as a crashed
    /// process would; the row stays starting.
    Hang,
}

struct Fake {
    db: crate::db::SharedConnection,
    resolved: Mutex<ExecutionMetadata>,
    disk: Mutex<LocalDisk>,
    instance: Mutex<String>,
    preserved: Mutex<Option<String>>,
    checkpoint_present: AtomicBool,
    boot: Mutex<Boot>,
    cleanup_after: Mutex<Duration>,
    fail_preserve: AtomicBool,
    fail_restore: AtomicBool,
    fail_retire: AtomicBool,
    /// Refuse as an unsettled restore upgrade attempt disk would.
    unsettled_attempt: AtomicBool,
    /// Refuse a new upgrade's fence the same way.
    unsettled_at_fence: AtomicBool,
    /// Stop the suspended sandbox behind the upgrade's back while it inspects
    /// the disk, as auto-lifecycle's idle Stop may.
    stop_during_inspect: AtomicBool,
    /// The checkpoint here names an artifact other than the row's pin.
    unpinned_checkpoint: AtomicBool,
    /// What finishing the disk leaves as the checkpoint's producer, which the
    /// inspection after it reads.
    finished_checkpoint: Mutex<Option<ExecutionMetadata>>,
    /// Fail the disk inspection as an unreachable node-manager would.
    fail_inspect: AtomicBool,
    /// Find no rootfs, as an activation that hasn't written it yet leaves.
    missing_rootfs: AtomicBool,
    unreadable_disk: AtomicBool,
    /// Admit a cleanup that deletes the row while the disk is inspected.
    cleanup_during_inspect: AtomicBool,
    /// Rebind the sandbox's execution behind the upgrade's back while it
    /// inspects the disk, as a `Start`, which takes no upgrade lock, may.
    rebind_during_inspect: Mutex<Option<ExecutionMetadata>>,
    /// Finalize the admitted cleanup and stage the sandbox again with this
    /// execution as soon as the disk-mutation exclusion is released, as a
    /// cleanup waiting on the artifact lock may.
    restage_on_release: Mutex<Option<ExecutionMetadata>>,
    /// While the preserved copy is discarded, delete the sandbox and begin
    /// the same operation id for this other one, as an operation id reused
    /// after the row was deleted leaves it: the row is then the other
    /// sandbox's.
    move_row_during_discard: Mutex<Option<(RuntimeUpgradeOperationId, String)>>,
    calls: Mutex<Vec<&'static str>>,
    /// How often the upgrade asked to finish a staged disk, kept apart from
    /// `calls` because it's a no-op for every disk this fake stands for.
    completed: std::sync::atomic::AtomicUsize,
}

impl Fake {
    fn new(db: crate::db::SharedConnection, envs: &Environments, disk: LocalDisk) -> Self {
        Self {
            db,
            resolved: Mutex::new(envs.target.clone()),
            disk: Mutex::new(disk),
            instance: Mutex::new("old disk".into()),
            preserved: Mutex::new(None),
            checkpoint_present: AtomicBool::new(true),
            boot: Mutex::new(Boot::Succeed),
            cleanup_after: Mutex::new(Duration::from_millis(30)),
            fail_preserve: AtomicBool::new(false),
            fail_restore: AtomicBool::new(false),
            fail_retire: AtomicBool::new(false),
            unsettled_attempt: AtomicBool::new(false),
            unsettled_at_fence: AtomicBool::new(false),
            stop_during_inspect: AtomicBool::new(false),
            unpinned_checkpoint: AtomicBool::new(false),
            finished_checkpoint: Mutex::new(None),
            fail_inspect: AtomicBool::new(false),
            missing_rootfs: AtomicBool::new(false),
            unreadable_disk: AtomicBool::new(false),
            cleanup_during_inspect: AtomicBool::new(false),
            rebind_during_inspect: Mutex::new(None),
            restage_on_release: Mutex::new(None),
            move_row_during_discard: Mutex::new(None),
            calls: Mutex::new(Vec::new()),
            completed: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn called(&self, call: &'static str) {
        self.calls.lock().unwrap().push(call);
    }

    fn calls(&self) -> Vec<&'static str> {
        self.calls.lock().unwrap().clone()
    }

    fn phase(&self, operation_id: RuntimeUpgradeOperationId) -> Option<RuntimeUpgradePhase> {
        crate::db::read::runtime_upgrade(&self.db.lock().unwrap(), operation_id)
            .unwrap()
            .map(|record| record.phase)
    }

    fn instance(&self) -> String {
        self.instance.lock().unwrap().clone()
    }
}

#[tonic::async_trait]
impl RuntimeUpgradeEffects for Arc<Fake> {
    async fn complete_staged_disk(&self, _: &SandboxRow) -> Result<(), Refusal> {
        self.completed.fetch_add(1, Ordering::SeqCst);
        if let Some(finished) = self.finished_checkpoint.lock().unwrap().clone() {
            self.disk.lock().unwrap().checkpoint_execution = Some(finished);
        }
        Ok(())
    }

    async fn require_pinned_checkpoint(&self, _: &SandboxRow) -> Result<(), Status> {
        if self.unpinned_checkpoint.load(Ordering::SeqCst) {
            return Err(Status::failed_precondition(
                "the checkpoint isn't the suspend checkpoint it pins",
            ));
        }
        Ok(())
    }

    async fn checkpoint_execution(
        &self,
        sandbox: &SandboxRow,
    ) -> Result<ExecutionMetadata, Refusal> {
        // A suspended sandbox's checkpoint is read before its disk is
        // inspected, so a cleanup scripted for the inspection is admitted
        // here, at the first node read, and not again.
        if self.cleanup_during_inspect.swap(false, Ordering::SeqCst) {
            assert!(
                crate::db::set_cleanup_intent(
                    &self.db.lock().unwrap(),
                    &sandbox.id,
                    false,
                    crate::db::CleanupCompletion::DeleteRow,
                )
                .unwrap()
            );
        }
        self.disk
            .lock()
            .unwrap()
            .checkpoint_execution
            .clone()
            .ok_or_else(|| Refusal::Retry(Status::failed_precondition("no checkpoint")))
    }

    async fn inspect_local_disk(&self, sandbox: &SandboxRow) -> Result<LocalDisk, Refusal> {
        self.called("inspect");
        if let Some(execution) = self.rebind_during_inspect.lock().unwrap().take() {
            crate::db::upsert_sandbox_execution_metadata(
                &self.db.lock().unwrap(),
                &sandbox.id,
                &execution,
            )
            .unwrap();
        }
        if self.cleanup_during_inspect.load(Ordering::SeqCst) {
            assert!(
                crate::db::set_cleanup_intent(
                    &self.db.lock().unwrap(),
                    &sandbox.id,
                    false,
                    crate::db::CleanupCompletion::DeleteRow,
                )
                .unwrap()
            );
        }
        if self.fail_inspect.load(Ordering::SeqCst) {
            return Err(Refusal::Retry(Status::unavailable(
                "scripted node-manager outage",
            )));
        }
        if self.missing_rootfs.load(Ordering::SeqCst) {
            return Err(Refusal::Final(Status::failed_precondition(
                "rootfs is missing",
            )));
        }
        if self.unreadable_disk.load(Ordering::SeqCst) {
            return Err(Refusal::Retry(Status::failed_precondition(
                "inspect rootfs.ext4: Input/output error (os error 5)",
            )));
        }
        if self.stop_during_inspect.load(Ordering::SeqCst) {
            auto_lifecycle_stop(&self.db.lock().unwrap(), &sandbox.id);
        }
        Ok(self.disk.lock().unwrap().clone())
    }

    async fn preserve_disk(&self, _sandbox_id: &str, name: &str) -> Result<(), Status> {
        self.called("preserve");
        assert!(name.starts_with("d-operation-runtime-upgrade-"));
        if self.fail_preserve.load(Ordering::SeqCst) {
            return Err(Status::internal("scripted snapshot failure"));
        }
        *self.preserved.lock().unwrap() = Some(self.instance());
        Ok(())
    }

    async fn restore_disk(&self, sandbox_id: &str, _name: &str) -> Result<(), Status> {
        self.called("restore");
        // Nothing may replace the disk under a runtime that could still use it.
        let row = crate::db::read::sandbox(&self.db.lock().unwrap(), sandbox_id)
            .unwrap()
            .unwrap();
        assert!(
            matches!(
                row.state.unowned(),
                Some(SandboxState::Stopped | SandboxState::Suspended)
            ) && row.cleanup_completion.is_none(),
            "restore ran while the sandbox was {}",
            row.state
        );
        if self.fail_restore.load(Ordering::SeqCst) {
            return Err(Status::unavailable("scripted restore failure"));
        }
        let preserved = self
            .preserved
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| Status::not_found("no preserved copy"))?;
        *self.instance.lock().unwrap() = preserved;
        Ok(())
    }

    async fn refuse_unsettled_restore_upgrade_excluded(
        &self,
        _sandbox_id: &str,
        exclusion: &(dyn std::any::Any + Send + Sync),
    ) -> Result<(), Status> {
        assert!(exclusion.downcast_ref::<Exclusion>().is_some());
        if self.unsettled_at_fence.load(Ordering::SeqCst) {
            return Err(Status::failed_precondition(
                "scripted unsettled attempt disk",
            ));
        }
        Ok(())
    }

    async fn refuse_unsettled_restore_upgrade(&self, _sandbox_id: &str) -> Result<(), Status> {
        if self.unsettled_attempt.load(Ordering::SeqCst) {
            return Err(Status::failed_precondition(
                "scripted unsettled attempt disk",
            ));
        }
        Ok(())
    }

    async fn discard_disk(&self, sandbox_id: &str, _name: &str) -> Result<(), Status> {
        self.called("discard");
        *self.preserved.lock().unwrap() = None;
        if let Some((operation_id, other)) = self.move_row_during_discard.lock().unwrap().take() {
            let db = self.db.lock().unwrap();
            crate::db::delete_sandbox(&db, sandbox_id).unwrap();
            let other_row = crate::db::read::sandbox(&db, &other).unwrap().unwrap();
            let execution = other_row.execution_metadata.clone().unwrap();
            let BeginRuntimeUpgrade::Fenced(_) = crate::db::begin_runtime_upgrade(
                &db,
                crate::db::NewRuntimeUpgrade {
                    operation_id,
                    sandbox_id: &other,
                    observed: crate::db::ObservedSandbox::of(&other_row),
                    target_environment: self.resolved.lock().unwrap().environment().unwrap(),
                    target_state: crate::db::RuntimeUpgradeTargetState::Started,
                    authorization: &RuntimeUpgradeAuthorization {
                        id: "block-e0".into(),
                        reason: "runtime advisory".into(),
                        memory_loss: true,
                    },
                    checkpoint_dir_identity: None,
                    previous_execution: &execution,
                    attempt_id: None,
                },
            )
            .unwrap() else {
                panic!("the other sandbox begins the reused operation id");
            };
            // Its upgrade rolls back too, so the row is `rolled_back` like the
            // one this rollback recorded: only the row's sandbox can keep the
            // completion from finishing it.
            assert!(
                crate::db::roll_back_runtime_upgrade_for_sandbox(
                    &db,
                    operation_id,
                    &other,
                    "the other sandbox's upgrade failed",
                    false,
                )
                .unwrap(),
                "the other sandbox's upgrade rolls back"
            );
        }
        Ok(())
    }

    async fn resolve_target(
        &self,
        target: EnvironmentReference,
        _source: &ExecutionMetadata,
    ) -> Result<ExecutionMetadata, Status> {
        self.called("resolve");
        let resolved = self.resolved.lock().unwrap().clone();
        assert_eq!(Some(target), resolved.environment());
        Ok(resolved)
    }

    async fn cold_boot(
        &self,
        operation_id: RuntimeUpgradeOperationId,
        start: StartRequest,
    ) -> Result<StartResponse, Status> {
        self.called("boot");
        assert!(start.blocking);
        let sandbox_id = start.sandbox_id.clone();
        let boot = *self.boot.lock().unwrap();
        if boot == Boot::FailBeforeClaim {
            return Err(Status::unavailable("scripted node-manager outage"));
        }
        let (state, cleanup_id) = {
            let db = self.db.lock().unwrap();
            let row = crate::db::read::sandbox(&db, &sandbox_id).unwrap().unwrap();
            // The boot runs on the consumer the upgrade saved.
            assert_eq!(
                row.execution_metadata.as_ref(),
                Some(&*self.resolved.lock().unwrap())
            );
            // A concurrent resume can't claim the sandbox mid-move.
            let kinds: &[ActivationKind] = if row.state.is_unowned(SandboxState::Suspended) {
                &[ActivationKind::Restore, ActivationKind::ColdStart]
            } else {
                &[ActivationKind::ColdStart]
            };
            for &kind in kinds {
                assert!(
                    matches!(
                        crate::db::test_fixtures::begin_activation(
                            &db,
                            &sandbox_id,
                            row.state.lifecycle(),
                            kind,
                            None,
                            None,
                        ),
                        Err(BeginActivationError::RuntimeUpgrade(
                            crate::db::RuntimeUpgradeFenceError::Fenced { .. }
                        ))
                    ),
                    "{kind:?} passed the upgrade's fence"
                );
            }
            let episode = crate::db::begin_activation_with_route_evidence(
                &db,
                &sandbox_id,
                row.state.lifecycle(),
                ActivationKind::ColdStart,
                None,
                None,
                ActivationRouteAdmission {
                    runtime_upgrade: Some(operation_id),
                    ..ActivationRouteAdmission::default()
                },
            )
            .map_err(|error| begin_activation_status(error, "claim"))?
            .expect("the upgrade's own boot claims the sandbox");
            (row.state.lifecycle(), episode.id)
        };
        *self.instance.lock().unwrap() = "disk written by the new boot".into();
        match boot {
            Boot::Succeed | Boot::SucceedThenFail => {
                let db = self.db.lock().unwrap();
                assert!(
                    crate::db::mark_start_succeeded(&db, &sandbox_id, Some(cleanup_id)).unwrap()
                );
                if boot == Boot::SucceedThenFail {
                    return Err(Status::internal("the gateway push failed after readiness"));
                }
                Ok(StartResponse {
                    sandbox_id,
                    pid: 42,
                    ..Default::default()
                })
            }
            Boot::FailAfterWriting | Boot::FailAfterAutoStop => {
                let db = self.db.clone();
                let delay = *self.cleanup_after.lock().unwrap();
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    roll_back_activation(&db, &sandbox_id, state, cleanup_id);
                    if boot == Boot::FailAfterAutoStop {
                        auto_lifecycle_stop(&db.lock().unwrap(), &sandbox_id);
                    }
                });
                Err(Status::deadline_exceeded("guest never became ready"))
            }
            Boot::Hang => Err(Status::cancelled("the process died mid-boot")),
            Boot::FailAsDeleted => {
                crate::db::delete_sandbox(&self.db.lock().unwrap(), &sandbox_id).unwrap();
                Err(Status::aborted("the sandbox was deleted"))
            }
            Boot::FailBeforeClaim => unreachable!(),
        }
    }

    async fn stop(
        &self,
        sandbox_id: &str,
        execution: pplx_space_sandbox_model::SandboxActivationAttemptId,
    ) -> Result<(), Status> {
        self.called("stop");
        // Only ever the verified boot's own execution.
        assert_eq!(
            crate::db::read::sandbox(&self.db.lock().unwrap(), sandbox_id)
                .unwrap()
                .unwrap()
                .node_execution_id,
            Some(execution)
        );
        user_stop(&self.db.lock().unwrap(), sandbox_id);
        Ok(())
    }

    async fn exclude_disk_mutations(
        &self,
        sandbox_id: &str,
    ) -> Result<Box<dyn std::any::Any + Send + Sync>, Status> {
        self.called("exclude");
        Ok(Box::new(Exclusion {
            fake: Arc::clone(self),
            sandbox_id: sandbox_id.to_string(),
        }))
    }

    async fn exclude_disk_mutations_to_restore(
        &self,
        _sandbox_id: &str,
    ) -> Result<Box<dyn Send>, Status> {
        self.called("exclude restore");
        Ok(Box::new(()))
    }

    async fn retire_checkpoint(&self, record: &RuntimeUpgradeRecord) -> Result<(), Status> {
        self.called("retire");
        if self.fail_retire.load(Ordering::SeqCst) {
            return Err(Status::unavailable("scripted retirement failure"));
        }
        // Retirement only ever follows a verified boot.
        assert_eq!(
            self.phase(record.operation_id),
            Some(RuntimeUpgradePhase::Verified)
        );
        self.checkpoint_present.store(false, Ordering::SeqCst);
        Ok(())
    }
}

/// Records, when released, whether the fence was in place by then: the fence
/// must be inserted while other disk writers are held off.
struct Exclusion {
    fake: Arc<Fake>,
    sandbox_id: String,
}

impl Drop for Exclusion {
    fn drop(&mut self) {
        let fenced =
            crate::db::read::runtime_upgrade_fence(&self.fake.db.lock().unwrap(), &self.sandbox_id)
                .unwrap()
                .is_some();
        self.fake.called(if fenced {
            "release fenced"
        } else {
            "release unfenced"
        });
        if let Some(execution) = self.fake.restage_on_release.lock().unwrap().take() {
            let conn = self.fake.db.lock().unwrap();
            crate::db::delete_sandbox(&conn, &self.sandbox_id).unwrap();
            insert_test_sandbox(&conn, &self.sandbox_id, SandboxState::Stopped);
            crate::db::upsert_sandbox_execution_metadata(&conn, &self.sandbox_id, &execution)
                .unwrap();
        }
    }
}

fn roll_back_activation(
    db: &crate::db::SharedConnection,
    sandbox_id: &str,
    state: SandboxState,
    cleanup_id: SandboxCleanupEpisodeId,
) {
    let db = db.lock().unwrap();
    assert!(crate::db::rollback_starting_episode(&db, sandbox_id, state, cleanup_id).unwrap());
}

/// Fail the seed unless its write `applied`: a seeding verb that matched no
/// row would leave the test running on a state it never reached.
pub(super) fn seeded(applied: bool, write: &str) {
    assert!(applied, "{write} matched no row");
}

fn seeded_edge(conn: &crate::db::Connection, sandbox_id: &str, edge: &'static crate::db::Edge) {
    let outcome = crate::db::update_state_from(conn, sandbox_id, edge).unwrap();
    assert!(
        matches!(outcome, crate::db::StateWriteOutcome::Applied { .. }),
        "{edge:?}: {outcome:?}"
    );
}

/// Auto-lifecycle's idle Stop of a suspended sandbox.
fn auto_lifecycle_stop(conn: &crate::db::Connection, sandbox_id: &str) {
    seeded(
        matches!(
            crate::db::stop_suspended_for_auto_lifecycle(conn, sandbox_id).unwrap(),
            crate::db::StateWriteOutcome::Applied { .. }
        ),
        "stop_suspended_for_auto_lifecycle",
    );
}

/// A Stop of a running or paused sandbox: its admission, then its completion.
fn user_stop(conn: &crate::db::Connection, sandbox_id: &str) {
    crate::db::test_fixtures::state_write_fixtures::stop(conn, sandbox_id);
    let row = crate::db::read::sandbox(conn, sandbox_id).unwrap().unwrap();
    seeded(row.state.is_unowned(SandboxState::Stopped), "the stop");
}

/// A cold start of a stopped sandbox: a new execution, started.
fn user_start(conn: &crate::db::Connection, sandbox_id: &str) {
    let episode = crate::db::test_fixtures::begin_activation(
        conn,
        sandbox_id,
        SandboxState::Stopped,
        ActivationKind::ColdStart,
        None,
        None,
    )
    .unwrap()
    .expect("the stopped sandbox's cold start claims it");
    seeded(
        crate::db::mark_start_succeeded(conn, sandbox_id, Some(episode.id)).unwrap(),
        "mark_start_succeeded",
    );
}

/// A Suspend of a running sandbox, as the suspend path writes it: pause, begin
/// the suspend, pin its capture for the cleanup that finishes it, and complete
/// it. Returns the capture the sandbox then pins.
pub(super) fn user_suspend(conn: &crate::db::Connection, sandbox_id: &str) -> LocalArtifactId {
    seeded_edge(conn, sandbox_id, &crate::db::edges::PAUSE_BEGIN);
    seeded_edge(conn, sandbox_id, &crate::db::edges::PAUSE_COMPLETE);
    let artifact = LocalArtifactId::new();
    let path = format!("/space/cache/{sandbox_id}/snapshot");
    seeded(
        crate::db::begin_suspend(conn, sandbox_id, artifact).unwrap(),
        "begin_suspend",
    );
    crate::db::pin_suspended_artifact_for_cleanup(conn, sandbox_id, artifact, &path).unwrap();
    crate::db::complete_row_intent_cleanup_for_job(
        conn,
        sandbox_id,
        crate::db::CleanupCompletion::MarkSuspended,
        Some((artifact, &path)),
        None,
        None,
    )
    .unwrap();
    let row = crate::db::read::sandbox(conn, sandbox_id).unwrap().unwrap();
    seeded(
        row.state.is_unowned(SandboxState::Suspended)
            && row.current_local_artifact_id == Some(artifact),
        "the suspend",
    );
    artifact
}

/// Record `operation_id`'s writes up to a verified boot, as the upgrade makes
/// them: preserve the disk, save `consumer` as the sandbox's execution, claim
/// the cold boot past the fence, and mark it started, which verifies the
/// upgrade in the same transaction. The sandbox is then started.
pub(super) fn verify_boot(
    conn: &crate::db::Connection,
    operation_id: RuntimeUpgradeOperationId,
    sandbox_id: &str,
    consumer: &ExecutionMetadata,
) {
    seeded(
        crate::db::advance_runtime_upgrade_for_sandbox(
            conn,
            operation_id,
            sandbox_id,
            RuntimeUpgradePhase::Fenced,
            RuntimeUpgradePhase::Preserved,
        )
        .unwrap(),
        "advance_runtime_upgrade_for_sandbox",
    );
    seeded(
        crate::db::bind_runtime_upgrade_consumer(conn, operation_id, sandbox_id, consumer).unwrap(),
        "bind_runtime_upgrade_consumer",
    );
    let state = crate::db::read::sandbox(conn, sandbox_id)
        .unwrap()
        .unwrap()
        .state
        .lifecycle();
    let episode = crate::db::begin_activation_with_route_evidence(
        conn,
        sandbox_id,
        state,
        ActivationKind::ColdStart,
        None,
        None,
        ActivationRouteAdmission {
            runtime_upgrade: Some(operation_id),
            ..ActivationRouteAdmission::default()
        },
    )
    .unwrap()
    .expect("the upgrade's own boot claims the sandbox");
    seeded(
        crate::db::mark_start_succeeded(conn, sandbox_id, Some(episode.id)).unwrap(),
        "mark_start_succeeded",
    );
    seeded(
        crate::db::read::runtime_upgrade(conn, operation_id)
            .unwrap()
            .is_some_and(|record| record.phase == RuntimeUpgradePhase::Verified),
        "the boot's verification",
    );
}

struct Harness {
    db: crate::db::SharedConnection,
    fake: Arc<Fake>,
    upgrader: RuntimeUpgrader<Arc<Fake>>,
    envs: Environments,
    sandbox_id: String,
    checkpoint_artifact: Option<LocalArtifactId>,
}

fn harness(state: SandboxState) -> Harness {
    harness_with(state, true)
}

/// [`harness`] with no execution saved on the row when not `bound`, as the
/// insert leaves it before anything binds one.
fn harness_with(state: SandboxState, bound: bool) -> Harness {
    let envs = environments();
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &sandbox_id, state);
    if bound {
        crate::db::upsert_sandbox_execution_metadata(&conn, &sandbox_id, &envs.source).unwrap();
    }
    let checkpoint_artifact = (state == SandboxState::Suspended).then(|| {
        let artifact = LocalArtifactId::new();
        assert!(
            crate::db::adopt_suspended_local_artifact(
                &conn,
                &sandbox_id,
                artifact,
                "/space/cache/test/snapshot",
            )
            .unwrap()
        );
        artifact
    });
    let db = crate::db::SharedConnection::new(conn);
    let disk = LocalDisk {
        execution: envs.source.clone(),
        checkpoint_execution: (state == SandboxState::Suspended).then(|| envs.source.clone()),
        checkpoint_dir_identity: (state == SandboxState::Suspended).then(|| "1:2".to_string()),
    };
    let fake = Arc::new(Fake::new(db.clone(), &envs, disk));
    let upgrader = RuntimeUpgrader::new(db.clone(), Arc::clone(&fake))
        .with_attempt_finality(true)
        .with_settle_timing(Duration::from_secs(5), Duration::from_millis(5));
    Harness {
        db,
        fake,
        upgrader,
        envs,
        sandbox_id,
        checkpoint_artifact,
    }
}

impl Harness {
    fn request(
        &self,
        operation_id: RuntimeUpgradeOperationId,
        target_state: RuntimeUpgradeTargetState,
    ) -> RuntimeUpgradeRequest {
        RuntimeUpgradeRequest {
            operation_id,
            sandbox_id: self.sandbox_id.clone(),
            target: reference(&self.envs.target),
            target_state,
            authorization: RuntimeUpgradeAuthorization {
                id: "block-e0".into(),
                reason: "runtime advisory".into(),
                memory_loss: true,
            },
            start: StartRequest {
                sandbox_id: self.sandbox_id.clone(),
                blocking: true,
                ..Default::default()
            },
            checkpoint_local_artifact_id: self.checkpoint_artifact,
            attempt_id: crate::db::new_runtime_upgrade_attempt_id(),
        }
    }

    /// [`Self::request`] run as the attempt `attempt_id`, as a pod's shim
    /// sends it with the pod's UID.
    fn request_for_attempt(
        &self,
        operation_id: RuntimeUpgradeOperationId,
        attempt_id: &str,
    ) -> RuntimeUpgradeRequest {
        let mut request = self.request(operation_id, RuntimeUpgradeTargetState::Started);
        request.attempt_id = attempt_id.to_string();
        request
    }

    /// The node's report of `operation_id`: its status. The attempt it names
    /// is read apart ([`Self::report_names_attempt`]), so no assertion message
    /// that formats the status ever carries an attempt id.
    fn report_status(
        &self,
        operation_id: RuntimeUpgradeOperationId,
    ) -> Option<crate::db::RuntimeUpgradeStatus> {
        crate::db::read::runtime_upgrade_report(&self.db.lock().unwrap(), operation_id)
            .unwrap()
            .map(|report| report.status)
    }

    /// Whether the node's report of `operation_id` names the attempt
    /// `attempt_id`, compared here rather than handed back, so the id is never
    /// formatted.
    fn report_names_attempt(
        &self,
        operation_id: RuntimeUpgradeOperationId,
        attempt_id: &str,
    ) -> bool {
        crate::db::read::runtime_upgrade_report(&self.db.lock().unwrap(), operation_id)
            .unwrap()
            .and_then(|report| report.attempt_id)
            .as_deref()
            == Some(attempt_id)
    }

    fn row(&self) -> SandboxRow {
        crate::db::read::sandbox(&self.db.lock().unwrap(), &self.sandbox_id)
            .unwrap()
            .unwrap()
    }

    fn record(&self, operation_id: RuntimeUpgradeOperationId) -> Option<RuntimeUpgradeRecord> {
        crate::db::read::runtime_upgrade(&self.db.lock().unwrap(), operation_id).unwrap()
    }

    fn fence(&self) -> Option<(RuntimeUpgradeOperationId, RuntimeUpgradePhase)> {
        let db = self.db.lock().unwrap();
        crate::db::read::runtime_upgrade_fence(&db, &self.sandbox_id)
            .unwrap()
            .map(|operation_id| {
                let record = crate::db::read::runtime_upgrade(&db, operation_id).unwrap();
                (operation_id, record.unwrap().phase)
            })
    }

    /// The old pair is whole: the old disk, the checkpoint, the old consumer,
    /// and nothing fencing a restore or start onto it.
    fn assert_old_pair_restorable(&self, state: SandboxState) {
        assert_eq!(self.fake.instance(), "old disk");
        assert!(self.fake.checkpoint_present.load(Ordering::SeqCst));
        assert_eq!(*self.fake.preserved.lock().unwrap(), None);
        let row = self.row();
        assert_eq!(row.state, SandboxStatus::from(state));
        assert_eq!(row.execution_metadata, Some(self.envs.source.clone()));
        assert_eq!(row.current_local_artifact_id, self.checkpoint_artifact);
        assert_eq!(self.fence(), None);
        let kind = if state == SandboxState::Suspended {
            ActivationKind::Restore
        } else {
            ActivationKind::ColdStart
        };
        assert!(
            crate::db::test_fixtures::begin_activation(
                &self.db.lock().unwrap(),
                &self.sandbox_id,
                state,
                kind,
                None,
                None
            )
            .unwrap()
            .is_some(),
            "the old pair must be activatable again"
        );
    }
}

fn operation() -> RuntimeUpgradeOperationId {
    RuntimeUpgradeOperationId::from_uuid(uuid::Uuid::now_v7())
}

#[tokio::test]
async fn a_suspended_sandbox_boots_on_the_target_and_retires_its_checkpoint() {
    let h = harness(SandboxState::Suspended);
    let operation_id = operation();

    let outcome = h
        .upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
        .await
        .unwrap();

    assert!(matches!(outcome, RuntimeUpgradeOutcome::Upgraded));
    assert_eq!(
        h.fake.calls(),
        [
            "exclude",
            "inspect",
            "release fenced",
            "preserve",
            "resolve",
            "boot",
            "retire",
            "discard"
        ]
    );
    let row = h.row();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Started));
    assert_eq!(row.execution_metadata, Some(h.envs.target.clone()));
    assert!(!h.fake.checkpoint_present.load(Ordering::SeqCst));
    assert_eq!(*h.fake.preserved.lock().unwrap(), None);
    let record = h.record(operation_id).unwrap();
    assert_eq!(record.phase, RuntimeUpgradePhase::Retired);
    assert_eq!(record.checkpoint_artifact_id, h.checkpoint_artifact);
    assert!(record.authorization.memory_loss);
    assert_eq!(h.fence(), None);
}

#[tokio::test]
async fn a_stopped_sandbox_upgrade_ends_stopped_when_asked() {
    let h = harness(SandboxState::Stopped);
    let operation_id = operation();

    h.upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Stopped))
        .await
        .unwrap();

    assert_eq!(
        h.fake.calls(),
        [
            "exclude",
            "inspect",
            "release fenced",
            "preserve",
            "resolve",
            "boot",
            "retire",
            "discard",
            "stop"
        ]
    );
    assert_eq!(h.row().state, SandboxStatus::from(SandboxState::Stopped));
    assert_eq!(h.row().execution_metadata, Some(h.envs.target.clone()));
}

/// An upgrade records the attempt it ran as, so its report names it.
#[tokio::test]
async fn an_upgrade_records_the_attempt_it_ran_as() {
    let h = harness(SandboxState::Stopped);
    let operation_id = operation();
    let request = h.request(operation_id, RuntimeUpgradeTargetState::Stopped);
    let attempt_id = request.attempt_id.clone();

    h.upgrader.upgrade(request).await.unwrap();

    let report = crate::db::read::runtime_upgrade_report(&h.db.lock().unwrap(), operation_id)
        .unwrap()
        .unwrap();
    assert_eq!(report.attempt_id, Some(attempt_id));
}

#[tokio::test]
async fn a_failed_cold_boot_leaves_the_old_pair_intact_and_restorable() {
    for state in [SandboxState::Suspended, SandboxState::Stopped] {
        let h = harness(state);
        *h.fake.boot.lock().unwrap() = Boot::FailAfterWriting;
        let operation_id = operation();

        let error = h
            .upgrader
            .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
            .await
            .unwrap_err();

        assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error}");
        assert!(error.message().contains("rolled back"), "{error}");
        // A suspended sandbox's disk is restored under its artifact lock, a
        // stopped one's as before.
        let restore: &[&str] = match state {
            SandboxState::Suspended => &["exclude restore", "restore"],
            _ => &["restore"],
        };
        assert_eq!(
            h.fake.calls(),
            [
                &[
                    "exclude",
                    "inspect",
                    "release fenced",
                    "preserve",
                    "resolve",
                    "boot"
                ][..],
                restore,
                &["discard"],
            ]
            .concat(),
            "{state}"
        );
        assert_eq!(h.record(operation_id), None);
        h.assert_old_pair_restorable(state);
    }
}

#[tokio::test]
async fn a_failed_boot_of_an_unbound_sandbox_binds_the_execution_its_disk_recorded() {
    let h = harness_with(SandboxState::Stopped, false);
    *h.fake.boot.lock().unwrap() = Boot::FailAfterWriting;

    let error = h
        .upgrader
        .upgrade(h.request(operation(), RuntimeUpgradeTargetState::Started))
        .await
        .unwrap_err();

    assert!(error.message().contains("rolled back"), "{error}");
    // The boot rewrote the disk's record to the target; unbound again, the
    // next cold start would bind that.
    assert_eq!(
        h.row().execution_metadata,
        Some(h.fake.disk.lock().unwrap().execution.clone())
    );
}

#[tokio::test]
async fn a_boot_that_fails_before_claiming_restores_the_untouched_disk() {
    let h = harness(SandboxState::Suspended);
    *h.fake.boot.lock().unwrap() = Boot::FailBeforeClaim;

    let error = h
        .upgrader
        .upgrade(h.request(operation(), RuntimeUpgradeTargetState::Started))
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::Unavailable);
    h.assert_old_pair_restorable(SandboxState::Suspended);
}

#[tokio::test]
async fn a_rollback_waits_for_the_failed_boot_to_settle_and_keeps_the_fence_until_it_does() {
    let h = harness(SandboxState::Suspended);
    *h.fake.cleanup_after.lock().unwrap() = Duration::from_millis(200);
    *h.fake.boot.lock().unwrap() = Boot::FailAfterWriting;
    let short = RuntimeUpgrader::new(h.db.clone(), Arc::clone(&h.fake))
        .with_attempt_finality(true)
        .with_settle_timing(Duration::from_millis(20), Duration::from_millis(5));
    let operation_id = operation();

    let error = short
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
        .await
        .unwrap_err();

    // The cleanup hadn't returned the sandbox yet: nothing was restored, and
    // the fence still refuses every other activation.
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert!(!h.fake.calls().contains(&"restore"));
    assert_eq!(h.fake.instance(), "disk written by the new boot");
    assert_eq!(
        h.fence(),
        Some((operation_id, RuntimeUpgradePhase::Booting))
    );

    // Once it has, a retry of the same operation rolls back and starts over.
    tokio::time::sleep(Duration::from_millis(300)).await;
    *h.fake.boot.lock().unwrap() = Boot::Succeed;
    h.upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
        .await
        .unwrap();
    assert_eq!(
        h.fake.calls(),
        [
            "exclude",
            "inspect",
            "release fenced",
            "preserve",
            "resolve",
            "boot", // first attempt
            "exclude restore",
            "restore",
            "discard", // rollback on retry
            "exclude",
            "inspect",
            "release fenced",
            "preserve",
            "resolve",
            "boot",
            "retire",
            "discard"
        ]
    );
    assert_eq!(
        h.record(operation_id).unwrap().phase,
        RuntimeUpgradePhase::Retired
    );
}

/// A fresh upgrade over an unsettled restore upgrade attempt disk is refused
/// under its disk exclusion, before it records an outcome, fences the row
/// or preserves a disk.
#[tokio::test]
async fn an_unsettled_restore_upgrade_refuses_a_new_upgrade_before_its_fence() {
    let h = harness(SandboxState::Suspended);
    h.fake.unsettled_at_fence.store(true, Ordering::SeqCst);
    let operation_id = operation();

    let error = h
        .upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(error.message().contains("scripted unsettled attempt disk"));
    assert_eq!(h.fake.calls(), ["exclude", "release unfenced"]);
    assert_eq!(h.fence(), None);
    assert!(h.record(operation_id).is_none());
    assert!(h.fake.preserved.lock().unwrap().is_none());
}

/// A restore upgrade's unsettled attempt disk refuses the rollback before
/// anything is restored over it, and the fence holds until it's settled.
#[tokio::test]
async fn an_unsettled_restore_upgrade_refuses_the_rollback_before_restoring() {
    let h = harness(SandboxState::Suspended);
    *h.fake.boot.lock().unwrap() = Boot::FailAfterWriting;
    h.fake.unsettled_attempt.store(true, Ordering::SeqCst);
    let operation_id = operation();

    let error = h
        .upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert!(!h.fake.calls().contains(&"restore"));
    assert_eq!(
        h.fence(),
        Some((operation_id, RuntimeUpgradePhase::Booting))
    );
    // A later settle is refused the same way, leaving the fence row as is.
    let record = h.record(operation_id).unwrap();
    h.upgrader.settle(&record, false).await.unwrap_err();
    assert_eq!(h.record(operation_id).unwrap(), record);
    assert!(!h.fake.calls().contains(&"restore"));
    h.fake.unsettled_attempt.store(false, Ordering::SeqCst);
    assert_eq!(
        h.upgrader.settle(&record, false).await.unwrap(),
        Settled::RolledBack
    );
    h.assert_old_pair_restorable(SandboxState::Suspended);
}

#[tokio::test]
async fn a_failed_restore_keeps_the_fence_for_a_later_rollback() {
    let h = harness(SandboxState::Stopped);
    *h.fake.boot.lock().unwrap() = Boot::FailAfterWriting;
    h.fake.fail_restore.store(true, Ordering::SeqCst);
    let operation_id = operation();

    let error = h
        .upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    // The only rollback disk is never discarded while the fence stands.
    assert_eq!(*h.fake.preserved.lock().unwrap(), Some("old disk".into()));
    assert_eq!(
        h.fence(),
        Some((operation_id, RuntimeUpgradePhase::Booting))
    );
    assert_eq!(h.row().execution_metadata, Some(h.envs.target.clone()));

    h.fake.fail_restore.store(false, Ordering::SeqCst);
    let record = h.record(operation_id).unwrap();
    assert_eq!(
        h.upgrader.settle(&record, false).await.unwrap(),
        Settled::RolledBack
    );
    h.assert_old_pair_restorable(SandboxState::Stopped);
}

impl Harness {
    /// The execution the node publishes for the sandbox: the one the State
    /// RPC reads.
    fn published_execution(&self) -> Option<ExecutionMetadata> {
        use pplx_space_rpc_contracts::inventory::{InventoryBudget, MAX_ITEMS, MAX_RAW_BYTES};
        let mut budgets = crate::db::read::StateBudgets {
            raw: InventoryBudget::new(MAX_ITEMS, MAX_RAW_BYTES),
            metadata: InventoryBudget::new(MAX_ITEMS, MAX_RAW_BYTES),
        };
        let page = crate::db::read::state_page(
            &self.db.lock().unwrap(),
            std::slice::from_ref(&self.sandbox_id),
            &mut budgets,
        )
        .unwrap();
        match page.into_iter().next() {
            Some(crate::db::read::StatePageRow::Decoded(decoded)) => decoded.published_execution,
            _ => panic!("the sandbox's row didn't decode"),
        }
    }
}

/// A failed boot's cleanup stops the sandbox with the target still saved as
/// its consumer, and the rollback restores the old one only once its disk is
/// back. The node never publishes the sandbox under the target meanwhile,
/// nor after the rollback: the control plane reads a stopped publication
/// under the target as an upgrade that reached it.
#[tokio::test]
async fn a_rolled_back_upgrade_is_never_published_under_its_target() {
    let h = harness(SandboxState::Stopped);
    *h.fake.boot.lock().unwrap() = Boot::FailAfterWriting;
    h.fake.fail_restore.store(true, Ordering::SeqCst);
    let operation_id = operation();

    h.upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Stopped))
        .await
        .unwrap_err();

    let row = h.row();
    assert_eq!(
        row.state,
        crate::state::SandboxStatus::from(SandboxState::Stopped)
    );
    assert_eq!(row.execution_metadata, Some(h.envs.target.clone()));
    assert_eq!(h.published_execution(), Some(h.envs.source.clone()));

    h.fake.fail_restore.store(false, Ordering::SeqCst);
    let record = h.record(operation_id).unwrap();
    assert_eq!(
        h.upgrader.settle(&record, false).await.unwrap(),
        Settled::RolledBack
    );
    assert_eq!(h.published_execution(), Some(h.envs.source.clone()));
}

/// Once the boot is verified the sandbox runs under the target, and that's
/// what the node publishes: while the upgrade waits in `verified` for its
/// retirement, and after it retires.
#[tokio::test]
async fn a_verified_upgrade_is_published_under_its_target() {
    let h = harness(SandboxState::Stopped);
    h.fake.fail_retire.store(true, Ordering::SeqCst);
    let operation_id = operation();

    h.upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Stopped))
        .await
        .unwrap_err();

    let record = h.record(operation_id).unwrap();
    assert_eq!(record.phase, RuntimeUpgradePhase::Verified);
    assert_eq!(h.published_execution(), Some(h.envs.target.clone()));

    h.fake.fail_retire.store(false, Ordering::SeqCst);
    assert_eq!(
        h.upgrader.settle(&record, true).await.unwrap(),
        Settled::Retired
    );
    assert_eq!(
        h.row().state,
        crate::state::SandboxStatus::from(SandboxState::Stopped)
    );
    assert_eq!(h.published_execution(), Some(h.envs.target.clone()));
}

#[tokio::test]
async fn retirement_waits_for_verification_across_a_crash() {
    // Crashed mid-boot: the sandbox came back to its old state, so the
    // upgrade rolls back and never retires the checkpoint.
    let h = harness(SandboxState::Suspended);
    *h.fake.boot.lock().unwrap() = Boot::Hang;
    let operation_id = operation();
    let short = RuntimeUpgrader::new(h.db.clone(), Arc::clone(&h.fake))
        .with_attempt_finality(true)
        .with_settle_timing(Duration::from_millis(20), Duration::from_millis(5));
    let error = short
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
        .await
        .unwrap_err();
    // The row is still starting, so nothing is restored and the fence holds.
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert!(!h.fake.calls().contains(&"restore"));
    // The interrupted boot's activation is still open; finish it as startup
    // recovery would.
    let episode = crate::db::cleanup_episode(&h.db.lock().unwrap(), &h.sandbox_id)
        .unwrap()
        .unwrap();
    roll_back_activation(&h.db, &h.sandbox_id, SandboxState::Suspended, episode.id);
    let record = h.record(operation_id).unwrap();
    assert_eq!(record.phase, RuntimeUpgradePhase::Booting);
    assert_eq!(
        h.upgrader.settle(&record, false).await.unwrap(),
        Settled::RolledBack
    );
    assert!(!h.fake.calls().contains(&"retire"));
    h.assert_old_pair_restorable(SandboxState::Suspended);
}

#[tokio::test]
async fn a_verified_upgrade_whose_retirement_failed_finishes_on_settle() {
    let h = harness(SandboxState::Suspended);
    let operation_id = operation();
    h.fake.fail_retire.store(true, Ordering::SeqCst);
    h.upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
        .await
        .unwrap_err();
    h.fake.fail_retire.store(false, Ordering::SeqCst);
    // A verified upgrade no longer fences the sandbox.
    assert_eq!(h.fence(), None);

    // A retry with the same operation settles it without booting again.
    let before = h.fake.calls().len();
    let outcome = h
        .upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
        .await
        .unwrap();

    assert!(matches!(outcome, RuntimeUpgradeOutcome::Replayed));
    assert_eq!(h.fake.calls()[before..], ["retire", "discard"]);
    assert_eq!(
        h.record(operation_id).unwrap().phase,
        RuntimeUpgradePhase::Retired
    );
}

#[tokio::test]
async fn an_upgrade_interrupted_before_its_boot_rolls_back_on_settle() {
    for phase in [RuntimeUpgradePhase::Fenced, RuntimeUpgradePhase::Preserved] {
        let h = harness(SandboxState::Suspended);
        let operation_id = crate::db::test_fixtures::fence_runtime_upgrade(
            &h.db.lock().unwrap(),
            &h.sandbox_id,
            reference(&h.envs.target),
            crate::db::RuntimeUpgradeTargetState::Started,
            None,
        )
        .operation_id;
        if phase == RuntimeUpgradePhase::Preserved {
            *h.fake.preserved.lock().unwrap() = Some("old disk".into());
            assert!(
                crate::db::advance_runtime_upgrade(
                    &h.db.lock().unwrap(),
                    operation_id,
                    RuntimeUpgradePhase::Fenced,
                    phase
                )
                .unwrap()
            );
        }
        let record = h.record(operation_id).unwrap();

        assert_eq!(
            h.upgrader.settle(&record, false).await.unwrap(),
            Settled::RolledBack
        );

        // No boot ran, so nothing is restored over the untouched disk.
        assert_eq!(h.fake.calls(), ["discard"], "{phase}");
        assert_eq!(h.record(operation_id), None);
        h.assert_old_pair_restorable(SandboxState::Suspended);
    }
}

/// A rollback whose row became another sandbox's before it finished leaves
/// that row to its own driver and doesn't answer that it rolled back. With
/// attempt finality on, the rollback's recorded outcome names the first
/// sandbox and no other sandbox can begin the operation id again, so this
/// runs with it off.
#[tokio::test]
async fn a_rollback_doesnt_finish_another_sandboxs_row() {
    let h = harness(SandboxState::Suspended);
    let operation_id = crate::db::test_fixtures::fence_runtime_upgrade(
        &h.db.lock().unwrap(),
        &h.sandbox_id,
        reference(&h.envs.target),
        crate::db::RuntimeUpgradeTargetState::Started,
        None,
    )
    .operation_id;
    let record = h.record(operation_id).unwrap();
    let other = SandboxId::new().to_string();
    {
        let db = h.db.lock().unwrap();
        insert_test_sandbox(&db, &other, SandboxState::Stopped);
        crate::db::upsert_sandbox_execution_metadata(&db, &other, &h.envs.source).unwrap();
    }
    *h.fake.move_row_during_discard.lock().unwrap() = Some((operation_id, other.clone()));
    let upgrader = RuntimeUpgrader::new(h.db.clone(), Arc::clone(&h.fake))
        .with_settle_timing(Duration::from_secs(5), Duration::from_millis(5));

    let error = upgrader.settle(&record, false).await.unwrap_err();

    assert_eq!(error.code(), tonic::Code::Aborted, "{error}");
    assert_eq!(h.record(operation_id).unwrap().sandbox_id, other);
}

#[tokio::test]
async fn failures_before_the_boot_roll_back_without_booting() {
    // The preserved copy can't be made.
    let h = harness(SandboxState::Suspended);
    h.fake.fail_preserve.store(true, Ordering::SeqCst);
    let error = h
        .upgrader
        .upgrade(h.request(operation(), RuntimeUpgradeTargetState::Started))
        .await
        .unwrap_err();
    assert!(error.message().contains("preserve the disk"), "{error}");
    assert_eq!(
        h.fake.calls(),
        [
            "exclude",
            "inspect",
            "release fenced",
            "preserve",
            "discard"
        ]
    );
    h.assert_old_pair_restorable(SandboxState::Suspended);

    // The edge is certified, but the disk was written for another kernel
    // than the target boots.
    let h = harness(SandboxState::Suspended);
    h.fake.disk.lock().unwrap().execution = h.envs.incompatible.clone();
    let error = h
        .upgrader
        .upgrade(h.request(operation(), RuntimeUpgradeTargetState::Started))
        .await
        .unwrap_err();
    assert!(error.message().contains("disk boot inputs"), "{error}");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert_eq!(
        h.fake.calls(),
        [
            "exclude",
            "inspect",
            "release fenced",
            "preserve",
            "resolve",
            "discard"
        ]
    );
    h.assert_old_pair_restorable(SandboxState::Suspended);
}

#[tokio::test]
async fn only_a_certified_upgrade_edge_is_followed() {
    // No certified edge leads from the source to a target with another kernel.
    for state in [SandboxState::Suspended, SandboxState::Stopped] {
        let h = harness(state);
        let operation_id = operation();
        let mut request = h.request(operation_id, RuntimeUpgradeTargetState::Started);
        request.target = reference(&h.envs.incompatible);

        let error = h.upgrader.upgrade(request).await.unwrap_err();

        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
        assert!(
            error.message().contains("not a certified upgrade edge"),
            "{error}"
        );
        // A suspended sandbox's source is its checkpoint's producer, read
        // before its staged disk is finished, so nothing on the node changes.
        let expected: &[&str] = if state == SandboxState::Suspended {
            &["exclude", "release unfenced"]
        } else {
            &["exclude", "inspect", "release unfenced"]
        };
        assert_eq!(h.fake.calls(), expected, "{state}");
        assert_eq!(
            h.fake.completed.load(Ordering::SeqCst),
            usize::from(state != SandboxState::Suspended),
            "{state}"
        );
        assert_eq!(h.record(operation_id), None);
        h.assert_old_pair_restorable(state);
    }

    // A historical contract no compiled environment describes has no edges.
    let h = harness_with(SandboxState::Stopped, false);
    let custom = ExecutionMetadata::new(
        pplx_space_execution_spec::RuntimeIdentity {
            kind: pplx_space_execution_spec::RuntimeKind::Firecracker,
            version: "1.14.0".parse().unwrap(),
        },
        h.envs.source.guest(),
        h.envs.source.state_format().cloned(),
        vec![],
    )
    .unwrap();
    h.fake.disk.lock().unwrap().execution = custom;
    let error = h
        .upgrader
        .upgrade(h.request(operation(), RuntimeUpgradeTargetState::Started))
        .await
        .unwrap_err();
    assert!(
        error.message().contains("no compiled environment"),
        "{error}"
    );
    assert!(!h.fake.calls().contains(&"preserve"));

    let h = harness(SandboxState::Suspended);
    let mut wire = pplx_space_execution_common::proto::ExecutionMetadata::from(&h.envs.target);
    wire.components[0].digest = Some(format!("sha256:{}", "5a".repeat(32)));
    let custom_e1 = ExecutionMetadata::try_from(&wire).unwrap();
    h.fake.disk.lock().unwrap().checkpoint_execution = Some(custom_e1);
    let mut req = h.request(operation(), RuntimeUpgradeTargetState::Started);
    req.target = reference(&h.envs.source);
    let err = h.upgrader.upgrade(req).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err}");
    assert_eq!(h.fake.completed.load(Ordering::SeqCst), 0);
    assert!(!h.fake.calls().contains(&"preserve"));
}

#[tokio::test]
async fn a_verified_boot_is_never_rolled_back_whatever_the_sandbox_does_next() {
    // The boot is verified, then retirement fails and the caller goes away.
    // Before anything retries, the user stops or suspends the new execution.
    for (source, after) in [
        (SandboxState::Stopped, SandboxState::Stopped),
        (SandboxState::Suspended, SandboxState::Stopped),
        (SandboxState::Suspended, SandboxState::Suspended),
    ] {
        let h = harness(source);
        h.fake.fail_retire.store(true, Ordering::SeqCst);
        let operation_id = operation();
        let error = h
            .upgrader
            .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
            .await
            .unwrap_err();
        assert!(
            error.message().contains("scripted retirement failure"),
            "{error}"
        );
        assert_eq!(
            h.record(operation_id).unwrap().phase,
            RuntimeUpgradePhase::Verified
        );
        {
            let db = h.db.lock().unwrap();
            if after == SandboxState::Suspended {
                user_suspend(&db, &h.sandbox_id);
            } else {
                user_stop(&db, &h.sandbox_id);
            }
        }
        h.fake.fail_retire.store(false, Ordering::SeqCst);
        let record = h.record(operation_id).unwrap();

        assert_eq!(
            h.upgrader.settle(&record, false).await.unwrap(),
            Settled::Retired,
            "{source} -> {after}"
        );

        assert!(!h.fake.calls().contains(&"restore"), "{source} -> {after}");
        assert_eq!(h.fake.instance(), "disk written by the new boot");
        assert_eq!(h.row().execution_metadata, Some(h.envs.target.clone()));
        assert_eq!(h.fence(), None);
    }
}

#[tokio::test]
async fn an_upgrade_never_stops_an_execution_it_did_not_boot() {
    for reach_target in [true, false] {
        // The boot is verified, retirement fails, and before any retry the
        // user stops the sandbox and starts it again: a new execution.
        let h = harness(SandboxState::Stopped);
        h.fake.fail_retire.store(true, Ordering::SeqCst);
        let operation_id = operation();
        h.upgrader
            .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Stopped))
            .await
            .unwrap_err();
        let record = h.record(operation_id).unwrap();
        assert_eq!(record.phase, RuntimeUpgradePhase::Verified);
        assert_eq!(record.boot_execution_id, h.row().node_execution_id);
        assert!(record.boot_execution_id.is_some());
        {
            let db = h.db.lock().unwrap();
            user_stop(&db, &h.sandbox_id);
            user_start(&db, &h.sandbox_id);
        }
        h.fake.fail_retire.store(false, Ordering::SeqCst);
        let before = h.fake.calls().len();

        assert_eq!(
            h.upgrader.settle(&record, reach_target).await.unwrap(),
            Settled::Retired,
            "{reach_target}"
        );

        assert_eq!(
            h.fake.calls()[before..],
            ["retire", "discard"],
            "{reach_target}"
        );
        assert_eq!(h.row().state, SandboxStatus::from(SandboxState::Started));
    }
}

#[tokio::test]
async fn a_paused_boot_still_gets_the_stop_it_was_asked_for() {
    for reach_target in [true, false] {
        let h = harness(SandboxState::Stopped);
        h.fake.fail_retire.store(true, Ordering::SeqCst);
        let operation_id = operation();
        // The verified boot's own execution, paused before its stop.
        *h.fake.boot.lock().unwrap() = Boot::Succeed;
        h.upgrader
            .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Stopped))
            .await
            .unwrap_err();
        {
            let db = h.db.lock().unwrap();
            seeded_edge(&db, &h.sandbox_id, &crate::db::edges::PAUSE_BEGIN);
            seeded_edge(&db, &h.sandbox_id, &crate::db::edges::PAUSE_COMPLETE);
        }
        h.fake.fail_retire.store(false, Ordering::SeqCst);
        let record = h.record(operation_id).unwrap();
        let before = h.fake.calls().len();

        let settled = h.upgrader.settle(&record, reach_target).await;

        if reach_target {
            assert_eq!(settled.unwrap(), Settled::Retired);
            assert_eq!(h.fake.calls()[before..], ["retire", "discard", "stop"]);
        } else {
            assert_eq!(settled.unwrap_err().code(), tonic::Code::Unavailable);
            assert_eq!(
                h.record(operation_id).unwrap().phase,
                RuntimeUpgradePhase::Verified
            );
        }
    }
}

#[tokio::test]
async fn a_start_that_fails_after_its_guest_is_ready_completes_the_upgrade() {
    let h = harness(SandboxState::Suspended);
    *h.fake.boot.lock().unwrap() = Boot::SucceedThenFail;
    let operation_id = operation();

    let error = h
        .upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
        .await
        .unwrap_err();

    assert!(
        error.message().contains("runtime upgrade completed"),
        "{error}"
    );
    assert!(!h.fake.calls().contains(&"restore"));
    assert_eq!(
        h.record(operation_id).unwrap().phase,
        RuntimeUpgradePhase::Retired
    );
    // A retry confirms it without booting again.
    let before = h.fake.calls().len();
    assert!(matches!(
        h.upgrader
            .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
            .await
            .unwrap(),
        RuntimeUpgradeOutcome::Replayed
    ));
    assert_eq!(h.fake.calls().len(), before);
}

#[tokio::test]
async fn a_sandbox_that_changes_while_it_is_inspected_is_not_fenced() {
    let h = harness(SandboxState::Suspended);
    h.fake.stop_during_inspect.store(true, Ordering::SeqCst);
    let operation_id = operation();

    let error = h
        .upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::Aborted, "{error}");
    assert_eq!(h.record(operation_id), None);
    assert_eq!(h.fake.calls(), ["exclude", "inspect", "release unfenced"]);
}

#[tokio::test]
async fn a_sandbox_deleted_during_its_boot_is_reported_as_deleted() {
    let h = harness(SandboxState::Stopped);
    *h.fake.boot.lock().unwrap() = Boot::FailAsDeleted;
    let operation_id = operation();

    let error = h
        .upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
        .await
        .unwrap_err();

    assert!(
        error.message().contains("deleted during the upgrade"),
        "{error}"
    );
    assert_eq!(h.record(operation_id), None);
}

#[tokio::test]
async fn a_failed_boot_auto_lifecycle_then_stops_still_rolls_back() {
    let h = harness(SandboxState::Suspended);
    *h.fake.boot.lock().unwrap() = Boot::FailAfterAutoStop;

    let error = h
        .upgrader
        .upgrade(h.request(operation(), RuntimeUpgradeTargetState::Started))
        .await
        .unwrap_err();

    assert!(error.message().contains("rolled back"), "{error}");
    assert_eq!(h.fake.instance(), "old disk");
    assert_eq!(h.fence(), None);
    let row = h.row();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Stopped));
    assert_eq!(row.execution_metadata, Some(h.envs.source.clone()));
}

#[test]
fn a_refused_stop_is_a_no_op_only_once_the_boot_is_at_rest_or_replaced() {
    use pplx_space_sandbox_model::SandboxActivationAttemptId;
    let boot = SandboxActivationAttemptId::new();
    let refusal = Status::aborted("cleanup lifecycle changed from started to pausing");
    let other = Some(SandboxActivationAttemptId::new());
    assert!(!moved_on_or_retry(SandboxState::Started, other, boot, &refusal).unwrap());
    assert!(!moved_on_or_retry(SandboxState::Started, None, boot, &refusal).unwrap());
    // A user stop that won the race leaves nothing to stop, though stopping
    // doesn't clear the execution.
    assert!(!moved_on_or_retry(SandboxState::Stopped, Some(boot), boot, &refusal).unwrap());
    for state in [
        SandboxState::Started,
        SandboxState::Pausing,
        SandboxState::Quarantined,
    ] {
        assert_eq!(
            moved_on_or_retry(state, Some(boot), boot, &refusal)
                .unwrap_err()
                .code(),
            tonic::Code::Unavailable,
            "{state}"
        );
    }
}

#[tokio::test]
async fn a_must_end_stopped_upgrade_waits_out_a_checkpoint_of_its_boot() {
    let h = harness(SandboxState::Stopped);
    let operation_id = operation();
    h.fake.fail_retire.store(true, Ordering::SeqCst);
    h.upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Stopped))
        .await
        .unwrap_err();
    h.fake.fail_retire.store(false, Ordering::SeqCst);
    // A scheduled checkpoint of the boot's execution is in flight; it will
    // return the sandbox to started.
    seeded_edge(
        &h.db.lock().unwrap(),
        &h.sandbox_id,
        &crate::db::edges::CHECKPOINT_BEGIN,
    );

    let error = h
        .upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Stopped))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert_eq!(
        h.fake.phase(operation_id),
        Some(RuntimeUpgradePhase::Verified)
    );
    assert!(!h.fake.calls().contains(&"stop"));

    seeded(
        crate::db::restore_checkpoint_state(
            &h.db.lock().unwrap(),
            &h.sandbox_id,
            SandboxState::Started,
        )
        .unwrap(),
        "restore_checkpoint_state",
    );
    h.upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Stopped))
        .await
        .unwrap();
    assert_eq!(h.row().state, SandboxStatus::from(SandboxState::Stopped));
    assert!(h.fake.calls().contains(&"stop"));
}

#[tokio::test]
async fn a_suspended_sandbox_needs_memory_loss_consent() {
    let h = harness(SandboxState::Suspended);
    let operation_id = operation();
    let mut request = h.request(operation_id, RuntimeUpgradeTargetState::Started);
    request.authorization.memory_loss = false;

    let error = h.upgrader.upgrade(request).await.unwrap_err();

    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("memory loss"), "{error}");
    // Refused before its staged disk is finished or read.
    assert_eq!(h.fake.calls(), ["exclude", "release unfenced"]);
    assert_eq!(h.fake.completed.load(Ordering::SeqCst), 0);
    assert_eq!(h.record(operation_id), None);
    h.assert_old_pair_restorable(SandboxState::Suspended);
}

/// A cleanup the fence refuses is refused before the staged disk is
/// finished, whether the row records its completion while it is still
/// suspended, as a durable cleanup's persisted intent leaves it, or only an
/// outstanding cleanup episode owns the row: a pool clone whose disposal was
/// quarantined keeps its `delete_pool_clone` episode with no row intent.
#[tokio::test]
async fn a_cleanup_is_refused_before_the_staged_disk_is_finished() {
    for seed in ["row intent", "episode only"] {
        let h = harness(SandboxState::Suspended);
        if seed == "row intent" {
            seeded(
                crate::db::set_cleanup_intent(
                    &h.db.lock().unwrap(),
                    &h.sandbox_id,
                    true,
                    crate::db::CleanupCompletion::MarkSuspended,
                )
                .unwrap(),
                "set_cleanup_intent",
            );
            assert!(h.row().state.is_unowned(SandboxState::Suspended));
        } else {
            quarantine_pool_clone_disposal(&h.db.lock().unwrap(), &h.sandbox_id);
            let row = h.row();
            assert!(
                row.state.is_unowned(SandboxState::Quarantined) && row.cleanup_completion.is_none(),
                "only the episode owns the row: {}",
                row.state
            );
        }
        let operation_id = operation();

        let error = h
            .upgrader
            .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
            .await
            .unwrap_err();

        assert_eq!(error.code(), tonic::Code::Unavailable, "{seed}: {error}");
        assert!(error.message().contains("cleanup owns"), "{seed}: {error}");
        assert_eq!(h.fake.calls(), ["exclude", "release unfenced"], "{seed}");
        assert_eq!(h.fake.completed.load(Ordering::SeqCst), 0, "{seed}");
        assert_eq!(h.record(operation_id), None, "{seed}");
    }
}

/// Replace `sandbox_id`'s row with a pool clone whose create was interrupted
/// and whose disposal cleanup was quarantined, through the writers that leave
/// it: the clone's insert with its `delete_pool_clone` episode, the episode's
/// cleanup request, and the quarantine that clears the row's intent but keeps
/// a pool clone's disposal episode.
fn quarantine_pool_clone_disposal(db: &crate::db::Connection, sandbox_id: &str) {
    crate::db::delete_sandbox(db, sandbox_id).unwrap();
    let parsed: SandboxId = sandbox_id.parse().unwrap();
    let episode_id = SandboxCleanupEpisodeId::new();
    crate::db::insert_sandbox_with_cleanup_episode_and_route_evidence(
        db,
        crate::db::InsertSandboxParams {
            guest_image: Default::default(),
            id: sandbox_id,
            uuid8: &pplx_space_sandbox_model::SandboxRuntimeLabel::from_sandbox_id(parsed),
            state: SandboxState::Creating.into(),
            template: "seed",
            template_hash: Some("hash"),
            user: &pplx_space_accounts::SandboxOwner::parse("user").unwrap(),
            runtime: "fc",
            snapshots_enabled: false,
            rootfs_size_mb: None,
            disk_io_limits: Default::default(),
            pool_template: Some("seed"),
            volume_encryption: false,
            process_env: &std::collections::BTreeMap::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: crate::db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
        crate::db::CleanupEpisodeSpec {
            id: episode_id,
            completion: crate::db::CleanupCompletion::DeletePoolClone,
            keep_filesystem: false,
            entered_from_state: None,
            activation_state: SandboxState::Creating,
            execution_generation: None,
            activation_attempt_id: None,
        },
        None,
        None,
        None,
    )
    .unwrap();
    crate::db::request_cleanup_episode(
        db,
        sandbox_id,
        episode_id,
        pplx_space_sandbox_model::SandboxQuarantineReasonCode::CreateInterrupted,
        "pool clone create interrupted",
    )
    .unwrap();
    assert!(
        crate::db::quarantine_cleanup_episode_for_job(
            db,
            sandbox_id,
            episode_id,
            "disposal evidence unsafe",
            None,
        )
        .unwrap(),
        "the disposal cleanup is quarantined"
    );
    assert!(
        crate::db::cleanup_episode(db, sandbox_id)
            .unwrap()
            .is_some(),
        "the pool clone keeps its disposal episode"
    );
}

#[tokio::test]
async fn work_already_on_the_target_is_left_alone() {
    let h = harness(SandboxState::Stopped);
    crate::db::upsert_sandbox_execution_metadata(
        &h.db.lock().unwrap(),
        &h.sandbox_id,
        &h.envs.target,
    )
    .unwrap();
    let outcome = h
        .upgrader
        .upgrade(h.request(operation(), RuntimeUpgradeTargetState::Started))
        .await
        .unwrap();
    assert!(matches!(outcome, RuntimeUpgradeOutcome::AlreadyOnTarget));
    assert_eq!(h.fake.calls(), ["exclude", "release unfenced"]);

    let h = harness(SandboxState::Suspended);
    h.fake.disk.lock().unwrap().checkpoint_execution = Some(h.envs.target.clone());
    let outcome = h
        .upgrader
        .upgrade(h.request(operation(), RuntimeUpgradeTargetState::Started))
        .await
        .unwrap();
    assert!(matches!(outcome, RuntimeUpgradeOutcome::AlreadyOnTarget));
    assert_eq!(h.fake.calls(), ["exclude", "release unfenced"]);
    assert_eq!(h.fake.completed.load(Ordering::SeqCst), 0);
}

/// A suspended sandbox found on its target is recorded as such only from the
/// checkpoint its row pins, whether the producer is read before the disk is
/// finished or after. A refusal records nothing, so a retry after the
/// checkpoint is repaired still answers.
#[tokio::test]
async fn a_suspended_sandbox_is_on_its_target_only_by_the_checkpoint_it_pins() {
    for after_finishing in [false, true] {
        let h = harness(SandboxState::Suspended);
        if after_finishing {
            *h.fake.finished_checkpoint.lock().unwrap() = Some(h.envs.target.clone());
        } else {
            h.fake.disk.lock().unwrap().checkpoint_execution = Some(h.envs.target.clone());
        }
        h.fake.unpinned_checkpoint.store(true, Ordering::SeqCst);
        let operation_id = operation();

        let error = h
            .upgrader
            .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
            .await
            .unwrap_err();

        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
        assert!(error.message().contains("checkpoint it pins"), "{error}");
        assert_eq!(
            h.record(operation_id),
            None,
            "after finishing: {after_finishing}"
        );
        assert_eq!(
            h.fake.completed.load(Ordering::SeqCst),
            usize::from(after_finishing)
        );

        h.fake.unpinned_checkpoint.store(false, Ordering::SeqCst);
        let outcome = h
            .upgrader
            .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
            .await
            .unwrap();
        assert!(
            matches!(outcome, RuntimeUpgradeOutcome::AlreadyOnTarget),
            "after finishing: {after_finishing}"
        );
    }
}

#[tokio::test]
async fn a_retry_must_name_the_same_upgrade() {
    let h = harness(SandboxState::Stopped);
    let operation_id = operation();
    h.upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
        .await
        .unwrap();

    let mut request = h.request(operation_id, RuntimeUpgradeTargetState::Started);
    request.target = reference(&h.envs.incompatible);
    assert_eq!(
        h.upgrader.upgrade(request).await.unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    let mut request = h.request(operation_id, RuntimeUpgradeTargetState::Started);
    request.authorization.id = "another-campaign".into();
    assert_eq!(
        h.upgrader.upgrade(request).await.unwrap_err().code(),
        tonic::Code::InvalidArgument
    );

    // The same request is answered from the record, without a second boot.
    let before = h.fake.calls().len();
    let outcome = h
        .upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
        .await
        .unwrap();
    assert!(matches!(outcome, RuntimeUpgradeOutcome::Replayed));
    assert_eq!(h.fake.calls().len(), before);
}

#[tokio::test]
async fn a_second_upgrade_of_a_fenced_sandbox_is_refused() {
    let h = harness(SandboxState::Stopped);
    let first = crate::db::test_fixtures::fence_runtime_upgrade(
        &h.db.lock().unwrap(),
        &h.sandbox_id,
        reference(&h.envs.target),
        crate::db::RuntimeUpgradeTargetState::Started,
        None,
    )
    .operation_id;

    let error = h
        .upgrader
        .upgrade(h.request(operation(), RuntimeUpgradeTargetState::Started))
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::Aborted);
    assert!(error.message().contains(&first.to_string()), "{error}");
    assert!(!h.fake.calls().contains(&"preserve"));

    // Nor is it already on the target once the first has saved its consumer:
    // that upgrade may still roll back.
    crate::db::upsert_sandbox_execution_metadata(
        &h.db.lock().unwrap(),
        &h.sandbox_id,
        &h.envs.target,
    )
    .unwrap();
    let error = h
        .upgrader
        .upgrade(h.request(operation(), RuntimeUpgradeTargetState::Started))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Aborted);
    assert!(error.message().contains(&first.to_string()), "{error}");
}

#[test]
fn the_fence_refusal_is_a_retryable_unavailable() {
    let operation_id = operation();
    let status = begin_activation_status(
        BeginActivationError::RuntimeUpgrade(crate::db::RuntimeUpgradeFenceError::Fenced {
            operation_id,
        }),
        "claim",
    );
    assert_eq!(status.code(), tonic::Code::Unavailable);
    assert!(status.message().contains(&operation_id.to_string()));
    assert_eq!(
        begin_activation_status(
            BeginActivationError::RuntimeUpgrade(crate::db::RuntimeUpgradeFenceError::NotFencing {
                operation_id
            }),
            "claim"
        )
        .code(),
        tonic::Code::Aborted
    );
}

/// An error nothing classified converts to a retry, so `?` never makes a
/// refusal final for its attempt.
#[test]
fn an_unclassified_error_is_a_retry() {
    for code in [
        tonic::Code::FailedPrecondition,
        tonic::Code::InvalidArgument,
        tonic::Code::Internal,
        tonic::Code::Unavailable,
    ] {
        let refusal = Refusal::from(Status::new(code, "refused"));
        assert!(matches!(refusal, Refusal::Retry(_)), "{code:?}");
        let status = refusal.into_status();
        assert_eq!(
            (status.code(), status.message()),
            (code, "refused"),
            "{code:?}"
        );
    }
}

#[test]
fn requests_are_parsed_strictly() {
    use crate::proto::{
        RuntimeUpgradeAuthorization as Authorization, UpgradeRuntimeRequest, WakeTargetState,
    };
    let envs = environments();
    let sandbox_id = SandboxId::new().to_string();
    let valid = || UpgradeRuntimeRequest {
        sandbox_id: sandbox_id.clone(),
        operation_id: uuid::Uuid::now_v7().to_string(),
        target_environment: reference(&envs.target).to_string(),
        authorization: Some(Authorization {
            authorization_id: "block-e0".into(),
            reason: "runtime advisory".into(),
            memory_loss: true,
        }),
        start: Some(StartRequest {
            sandbox_id: sandbox_id.clone(),
            blocking: true,
            ..Default::default()
        }),
        target_state: WakeTargetState::Stopped as i32,
        stage_from: None,
        checkpoint_local_artifact_id: None,
        attempt_id: None,
    };
    let parsed = parse_request(valid()).unwrap();
    assert_eq!(parsed.target_state, RuntimeUpgradeTargetState::Stopped);
    assert_eq!(parsed.target, reference(&envs.target));
    assert!(parsed.authorization.memory_loss);
    // A request that names no attempt is a fresh one, under an id the node
    // generates; one that names an attempt runs as it.
    assert!(!parsed.attempt_id.is_empty());
    assert_ne!(
        parse_request(valid()).unwrap().attempt_id,
        parsed.attempt_id,
        "each request that names no attempt gets its own"
    );
    let named = parse_request(UpgradeRuntimeRequest {
        attempt_id: Some("attempt-a".into()),
        ..valid()
    })
    .unwrap();
    assert_eq!(named.attempt_id, "attempt-a");
    let longest = "a".repeat(MAX_ATTEMPT_ID_BYTES);
    let at_bound = parse_request(UpgradeRuntimeRequest {
        attempt_id: Some(longest.clone()),
        ..valid()
    })
    .unwrap();
    assert_eq!(at_bound.attempt_id, longest, "an id at the bound is kept");

    type Mutation = Box<dyn Fn(&mut UpgradeRuntimeRequest)>;
    let refusals: Vec<(&str, Mutation)> = vec![
        (
            "sandbox id",
            Box::new(|r| r.sandbox_id = "not-a-uuid".into()),
        ),
        ("operation id", Box::new(|r| r.operation_id = "op".into())),
        ("target", Box::new(|r| r.target_environment = "e0".into())),
        ("no authorization", Box::new(|r| r.authorization = None)),
        (
            "empty authorization id",
            Box::new(|r| r.authorization.as_mut().unwrap().authorization_id = " ".into()),
        ),
        (
            "empty reason",
            Box::new(|r| r.authorization.as_mut().unwrap().reason = String::new()),
        ),
        (
            "oversized reason",
            Box::new(|r| r.authorization.as_mut().unwrap().reason = "x".repeat(1025)),
        ),
        (
            "paused target",
            Box::new(|r| r.target_state = WakeTargetState::Paused as i32),
        ),
        ("unknown target", Box::new(|r| r.target_state = 99)),
        ("no start", Box::new(|r| r.start = None)),
        (
            "another sandbox",
            Box::new(|r| r.start.as_mut().unwrap().sandbox_id = SandboxId::new().to_string()),
        ),
        (
            "non-blocking",
            Box::new(|r| r.start.as_mut().unwrap().blocking = false),
        ),
        (
            "checkpoint",
            Box::new(|r| r.start.as_mut().unwrap().checkpoint = Some("suspend".into())),
        ),
        (
            "warm",
            Box::new(|r| r.start.as_mut().unwrap().from_warm = true),
        ),
        (
            "restore as new",
            Box::new(|r| {
                r.start.as_mut().unwrap().restore_artifact_as_new = Some(Default::default())
            }),
        ),
        (
            "storage uri",
            Box::new(|r| {
                r.start.as_mut().unwrap().suspend_restore_storage_uri = Some("s3://b/k".into())
            }),
        ),
        (
            "source node",
            Box::new(|r| {
                r.start.as_mut().unwrap().suspend_restore_source_node = Some("node".into())
            }),
        ),
        (
            "expected artifact",
            Box::new(|r| {
                r.start.as_mut().unwrap().expected_local_artifact_id =
                    Some(LocalArtifactId::new().to_string())
            }),
        ),
        (
            "stopped start",
            Box::new(|r| r.start.as_mut().unwrap().target_state = WakeTargetState::Stopped as i32),
        ),
        (
            "empty attempt id",
            Box::new(|r| r.attempt_id = Some(String::new())),
        ),
        (
            "blank attempt id",
            Box::new(|r| r.attempt_id = Some(" ".into())),
        ),
        (
            "oversized attempt id",
            Box::new(|r| r.attempt_id = Some("a".repeat(MAX_ATTEMPT_ID_BYTES + 1))),
        ),
    ];
    for (case, mutate) in refusals {
        let mut request = valid();
        mutate(&mut request);
        let error = parse_request(request).map(drop).unwrap_err();
        assert_eq!(
            error.code(),
            tonic::Code::InvalidArgument,
            "{case}: {error}"
        );
    }
}

#[tokio::test]
async fn a_replay_of_a_retired_upgrade_leaves_a_later_execution_alone() {
    let h = harness(SandboxState::Stopped);
    let operation_id = operation();
    h.upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Stopped))
        .await
        .unwrap();
    assert_eq!(h.row().state, SandboxStatus::from(SandboxState::Stopped));
    // The user starts the upgraded sandbox; then the caller replays.
    user_start(&h.db.lock().unwrap(), &h.sandbox_id);
    let before = h.fake.calls().len();

    let outcome = h
        .upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Stopped))
        .await
        .unwrap();

    assert!(matches!(outcome, RuntimeUpgradeOutcome::Replayed));
    assert!(h.fake.calls()[before..].is_empty());
    assert_eq!(h.row().state, SandboxStatus::from(SandboxState::Started));
}

#[tokio::test]
async fn a_verified_upgrade_that_must_end_stopped_retires_only_once_stopped() {
    let h = harness(SandboxState::Stopped);
    let operation_id = operation();
    // Retirement fails after the verified boot, before its stop: the row is
    // verified and the sandbox started.
    h.fake.fail_retire.store(true, Ordering::SeqCst);
    h.upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Stopped))
        .await
        .unwrap_err();
    h.fake.fail_retire.store(false, Ordering::SeqCst);
    let record = h.record(operation_id).unwrap();
    let before = h.fake.calls().len();

    // Recovery can't stop the sandbox: it retires the old checkpoint, then
    // leaves the upgrade verified for the stop.
    let error = h.upgrader.settle(&record, false).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert_eq!(h.fake.calls()[before..], ["retire", "discard"]);
    assert_eq!(
        h.record(operation_id).unwrap().phase,
        RuntimeUpgradePhase::Verified
    );
    assert_eq!(
        h.fence(),
        None,
        "a verified upgrade no longer fences the sandbox"
    );

    // The caller's retry stops it, then retires.
    assert_eq!(
        h.upgrader.settle(&record, true).await.unwrap(),
        Settled::Retired
    );
    assert_eq!(
        h.fake.calls()[before..],
        ["retire", "discard", "retire", "discard", "stop"]
    );
    assert_eq!(h.row().state, SandboxStatus::from(SandboxState::Stopped));

    // Once stopped by anyone, recovery retires it.
    let h = harness(SandboxState::Stopped);
    let operation_id = operation();
    h.fake.fail_retire.store(true, Ordering::SeqCst);
    h.upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Stopped))
        .await
        .unwrap_err();
    h.fake.fail_retire.store(false, Ordering::SeqCst);
    user_stop(&h.db.lock().unwrap(), &h.sandbox_id);
    let record = h.record(operation_id).unwrap();
    assert_eq!(
        h.upgrader.settle(&record, false).await.unwrap(),
        Settled::Retired
    );
    assert_eq!(h.row().state, SandboxStatus::from(SandboxState::Stopped));
}

mod service {
    use super::*;
    use crate::service::{SandboxManagerService, SandboxManagerServiceOptions};
    use pplx_space_host_layout::identities::users;
    use pplx_space_uds_peer_auth::PeerIdentity;

    fn root<T>(message: T) -> tonic::Request<T> {
        let mut request = tonic::Request::new(message);
        request
            .extensions_mut()
            .insert(PeerIdentity::new(0, 0, None));
        request
    }

    /// A service whose only sandbox is fenced by a runtime upgrade.
    fn fenced(state: SandboxState) -> (SandboxManagerService, String, RuntimeUpgradeOperationId) {
        let envs = environments();
        let conn = crate::db::test_conn();
        let sandbox_id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &sandbox_id, state);
        crate::db::upsert_sandbox_execution_metadata(&conn, &sandbox_id, &envs.source).unwrap();
        let operation_id = crate::db::test_fixtures::fence_runtime_upgrade(
            &conn,
            &sandbox_id,
            reference(&envs.target),
            crate::db::RuntimeUpgradeTargetState::Started,
            None,
        )
        .operation_id;
        let service =
            SandboxManagerService::new_with_options(conn, SandboxManagerServiceOptions::for_test());
        (service, sandbox_id, operation_id)
    }

    fn assert_fenced(result: Result<(), Status>, operation_id: RuntimeUpgradeOperationId) {
        let error = result.unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
        assert!(
            error.message().contains(&operation_id.to_string()),
            "{error}"
        );
    }

    /// The State RPC publishes the execution a rollback restores while an
    /// upgrade fences the sandbox, though the row has the target saved.
    #[tokio::test]
    async fn the_state_rpc_publishes_the_retained_execution_while_fenced() {
        let envs = environments();
        let conn = crate::db::test_conn();
        let sandbox_id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &sandbox_id, SandboxState::Stopped);
        crate::db::upsert_sandbox_execution_metadata(&conn, &sandbox_id, &envs.source).unwrap();
        crate::db::test_fixtures::fence_runtime_upgrade(
            &conn,
            &sandbox_id,
            reference(&envs.target),
            crate::db::RuntimeUpgradeTargetState::Stopped,
            None,
        );
        crate::db::upsert_sandbox_execution_metadata(&conn, &sandbox_id, &envs.target).unwrap();
        let service =
            SandboxManagerService::new_with_options(conn, SandboxManagerServiceOptions::for_test());

        let response = service
            .state(root(crate::proto::StateRequest {
                sandbox_ids: vec![sandbox_id.clone()],
            }))
            .await
            .unwrap()
            .into_inner();

        let [info] = response.sandboxes.as_slice() else {
            panic!("one sandbox: {response:?}");
        };
        assert_eq!(info.sandbox_id, sandbox_id);
        assert_eq!(info.execution, Some((&envs.source).into()));
    }

    #[tokio::test]
    async fn the_fence_refuses_disk_mutations() {
        let (service, sandbox_id, operation_id) = fenced(SandboxState::Stopped);
        assert_fenced(
            service
                .rollback(root(crate::proto::RollbackRequest {
                    sandbox_id: sandbox_id.clone(),
                    snapshot_name: "d-1m-20260922T120000Z".into(),
                    ..Default::default()
                }))
                .await
                .map(drop),
            operation_id,
        );
        assert_fenced(
            service
                .delete_snapshots(root(crate::proto::DeleteSnapshotsRequest {
                    sandbox_id: sandbox_id.clone(),
                    snapshot_name: None,
                    all: true,
                }))
                .await
                .map(drop),
            operation_id,
        );
    }

    /// Warm start and checkpoint restore write the checkpoint directory and
    /// the row before their activation claim; the fence refuses them first.
    #[tokio::test]
    async fn the_fence_refuses_restores_that_stage_before_their_claim() {
        for (state, start) in [
            (
                SandboxState::Stopped,
                StartRequest {
                    from_warm: true,
                    ..Default::default()
                },
            ),
            (
                SandboxState::Suspended,
                StartRequest {
                    checkpoint: Some("suspend".into()),
                    ..Default::default()
                },
            ),
        ] {
            let (service, sandbox_id, operation_id) = fenced(state);
            let start = StartRequest {
                sandbox_id: sandbox_id.clone(),
                ..start
            };
            let error = service
                .start_sandbox_with_upgrade_authority(
                    start,
                    false,
                    crate::service::activation_support::IdentityFreeDirectActivationAuthority::LocalProducer,
                    crate::service::start::StartAdmission::default(),
                )
                .await
                .unwrap_err();
            assert_eq!(error.code(), tonic::Code::Unavailable, "{state}: {error}");
            assert!(
                error.message().contains(&operation_id.to_string()),
                "{error}"
            );
            let row = service.lookup_sandbox(&sandbox_id).unwrap();
            assert_eq!(
                row.state,
                SandboxStatus::from(state),
                "the row must not move"
            );
            assert_eq!(row.current_local_artifact_id, None);
        }
    }

    /// Until a verified upgrade retires the old checkpoint, the canonical
    /// checkpoint may be the old runtime's, over a disk the boot wrote.
    #[tokio::test]
    async fn a_verified_upgrade_refuses_restores_until_it_retires() {
        for (state, start) in [
            (
                SandboxState::Stopped,
                StartRequest {
                    from_warm: true,
                    ..Default::default()
                },
            ),
            (
                SandboxState::Suspended,
                StartRequest {
                    checkpoint: Some("suspend".into()),
                    ..Default::default()
                },
            ),
        ] {
            let (service, sandbox_id, operation_id) = fenced(state);
            {
                // The boot is verified, retirement is still owed, and the
                // sandbox has since been stopped or suspended again.
                let db = service.db_conn().unwrap();
                verify_boot(&db, operation_id, &sandbox_id, &environments().target);
                if state == SandboxState::Suspended {
                    user_suspend(&db, &sandbox_id);
                } else {
                    user_stop(&db, &sandbox_id);
                }
            }
            let error = service
                .start_sandbox_with_upgrade_authority(
                    StartRequest {
                        sandbox_id: sandbox_id.clone(),
                        ..start
                    },
                    false,
                    crate::service::activation_support::IdentityFreeDirectActivationAuthority::LocalProducer,
                    crate::service::start::StartAdmission::default(),
                )
                .await
                .unwrap_err();
            assert_eq!(error.code(), tonic::Code::Unavailable, "{state}: {error}");
            assert!(error.message().contains("retiring"), "{error}");
            // A full rollback would restage the checkpoint retirement owes.
            let error = service
                .rollback(root(crate::proto::RollbackRequest {
                    sandbox_id: sandbox_id.clone(),
                    snapshot_name: "f-1m-20260922T120000Z".into(),
                    ..Default::default()
                }))
                .await
                .unwrap_err();
            assert_eq!(error.code(), tonic::Code::Unavailable, "{state}: {error}");
            assert!(error.message().contains("retiring"), "{error}");
        }
    }

    #[test]
    fn users_can_never_reach_the_preserved_copy() {
        assert!(
            crate::service::grpc_spaced_process_snapshots::is_internal_snapshot_name(
                &preserved_disk_name(operation())
            )
        );
    }

    #[tokio::test]
    async fn only_the_upgrade_itself_may_mark_a_start_and_only_a_cold_one() {
        let (service, sandbox_id, operation_id) = fenced(SandboxState::Suspended);
        for start in [
            StartRequest {
                sandbox_id: sandbox_id.clone(),
                checkpoint: Some("suspend".into()),
                ..Default::default()
            },
            StartRequest {
                sandbox_id: sandbox_id.clone(),
                from_warm: true,
                ..Default::default()
            },
        ] {
            let error = service
                .start_sandbox_with_upgrade_authority(
                    start,
                    false,
                    crate::service::activation_support::IdentityFreeDirectActivationAuthority::LocalProducer,
                    crate::service::start::StartAdmission {
                        runtime_upgrade: Some(operation_id),
                        ..Default::default()
                    },
                )
                .await
                .unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error}");
        }
    }

    #[test]
    fn the_upgrade_callers_may_also_start_and_stop() {
        let authorizer = crate::service::activation_support::sandbox_peer_authorizer();
        let identity = |user: pplx_space_host_layout::identities::LinuxUser| {
            PeerIdentity::new(user.uid, user.primary_group.gid, None)
        };
        let allowed = [
            PeerIdentity::new(0, 0, None),
            identity(users::SPACE_NODEAPI),
        ];
        for peer in allowed {
            for (operation, principals) in [
                (
                    "UpgradeRuntime",
                    crate::service::ALLOW_SANDBOX_RUNTIME_UPGRADE,
                ),
                ("Start", crate::service::ALLOW_SANDBOX_OPERATOR_OR_TMPLMGR),
                ("Stop", crate::service::ALLOW_SANDBOX_OPERATOR_OR_TMPLMGR),
            ] {
                authorizer
                    .authorize_identity(peer.clone(), operation, principals)
                    .unwrap_or_else(|error| panic!("{operation}: {error}"));
            }
        }
        for user in [
            users::SPACE_NODECTL,
            users::SPACE_TMPLMGR,
            users::SPACE_SBXMGR,
        ] {
            let error = authorizer
                .authorize_identity(
                    identity(user),
                    "UpgradeRuntime",
                    crate::service::ALLOW_SANDBOX_RUNTIME_UPGRADE,
                )
                .unwrap_err();
            assert_eq!(error.code(), tonic::Code::PermissionDenied);
        }
    }
}

/// A pod's attempt interrupted mid-boot is rolled back by the settle its own
/// retry runs, and that rollback is final for the pod at once: the retry gets
/// it back rather than fencing and booting again.
#[tokio::test]
async fn an_attempts_retry_that_settles_its_own_boot_gets_the_rollback() {
    let h = harness(SandboxState::Suspended);
    *h.fake.boot.lock().unwrap() = Boot::Hang;
    let operation_id = operation();
    let short = RuntimeUpgrader::new(h.db.clone(), Arc::clone(&h.fake))
        .with_attempt_finality(true)
        .with_settle_timing(Duration::from_millis(20), Duration::from_millis(5));
    let interrupted = short
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();
    assert_eq!(
        interrupted.code(),
        tonic::Code::Unavailable,
        "{interrupted}"
    );
    let episode = crate::db::cleanup_episode(&h.db.lock().unwrap(), &h.sandbox_id)
        .unwrap()
        .unwrap();
    roll_back_activation(&h.db, &h.sandbox_id, SandboxState::Suspended, episode.id);
    assert_eq!(
        h.record(operation_id).unwrap().phase,
        RuntimeUpgradePhase::Booting
    );
    *h.fake.boot.lock().unwrap() = Boot::Succeed;
    let boots = h.boots();

    let retry = h
        .upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();

    assert_eq!(retry.code(), tonic::Code::FailedPrecondition, "{retry}");
    assert!(
        retry
            .message()
            .contains("rolled back for attempt attempt-a"),
        "{retry}"
    );
    assert_eq!(h.boots(), boots, "the retry booted again");
    assert_eq!(h.fence(), None);
}

/// Mixed versions: an upgrade an older sandbox-manager began and left
/// interrupted mid-boot carries no attempt id on its live row, as one this
/// release begins with attempt finality off does. This release's retry with
/// it on settles it, rolling it back, but the rollback names no attempt, so
/// it's final for none: the retry, under any attempt id, starts over and
/// boots, rather than being refused on the strength of a row that proves
/// nothing about it.
#[tokio::test]
async fn an_interrupted_upgrade_from_before_attempt_ids_is_final_for_no_attempt() {
    let h = harness(SandboxState::Suspended);
    *h.fake.boot.lock().unwrap() = Boot::Hang;
    let operation_id = operation();
    let short = RuntimeUpgrader::new(h.db.clone(), Arc::clone(&h.fake))
        .with_settle_timing(Duration::from_millis(20), Duration::from_millis(5));
    short
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();
    let episode = crate::db::cleanup_episode(&h.db.lock().unwrap(), &h.sandbox_id)
        .unwrap()
        .unwrap();
    roll_back_activation(&h.db, &h.sandbox_id, SandboxState::Suspended, episode.id);
    *h.fake.boot.lock().unwrap() = Boot::Succeed;
    let boots = h.boots();

    let outcome = h
        .upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap();

    assert!(
        matches!(outcome, RuntimeUpgradeOutcome::Upgraded),
        "{outcome:?}"
    );
    assert!(h.boots() > boots, "the retry started over and booted");
    assert!(
        crate::db::read::runtime_upgrade_attempt_outcome(
            &h.db.lock().unwrap(),
            operation_id,
            "attempt-a"
        )
        .unwrap()
        .is_none(),
        "a rollback that names no attempt is final for none"
    );
    assert!(h.report_names_attempt(operation_id, "attempt-a"));
}

/// An already-on-target outcome names the attempt that found it.
#[tokio::test]
async fn an_already_on_target_outcome_names_its_attempt() {
    let h = harness(SandboxState::Stopped);
    crate::db::upsert_sandbox_execution_metadata(
        &h.db.lock().unwrap(),
        &h.sandbox_id,
        &h.envs.target,
    )
    .unwrap();

    let named = operation();
    let outcome = h
        .upgrader
        .upgrade(h.request_for_attempt(named, "attempt-a"))
        .await
        .unwrap();
    assert!(matches!(outcome, RuntimeUpgradeOutcome::AlreadyOnTarget));
    assert!(h.report_names_attempt(named, "attempt-a"));
}

/// Kubelet retries a pod's failed create under the same pod UID, so a
/// rollback is final for the pod that ran it: its retry gets the recorded
/// rollback back without fencing or booting again. A retry from a new pod, or
/// from a caller that names none, starts over.
#[tokio::test]
async fn a_rollback_is_final_for_the_attempt_that_ran_it() {
    let h = harness(SandboxState::Stopped);
    *h.fake.boot.lock().unwrap() = Boot::FailAfterWriting;
    let operation_id = operation();
    let first = h
        .upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();
    assert!(first.message().contains("rolled back"), "{first}");
    let attempt = h.fake.calls();
    assert_eq!(
        h.report_status(operation_id),
        Some(crate::db::RuntimeUpgradeStatus::RolledBack {
            failure: Some("cold boot failed: guest never became ready".to_string())
        })
    );
    assert!(
        h.report_names_attempt(operation_id, "attempt-a"),
        "the report names another attempt"
    );

    // Kubelet's retry of the same pod, even once the boot would succeed.
    *h.fake.boot.lock().unwrap() = Boot::Succeed;
    for _ in 0..2 {
        let retry = h
            .upgrader
            .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
            .await
            .unwrap_err();
        assert_eq!(retry.code(), tonic::Code::FailedPrecondition, "{retry}");
        assert!(
            retry
                .message()
                .contains("rolled back for attempt attempt-a"),
            "{retry}"
        );
        assert!(
            retry.message().contains("guest never became ready"),
            "{retry}"
        );
    }
    assert_eq!(h.fake.calls(), attempt, "the retry fenced or booted again");
    assert_eq!(h.fence(), None);
    assert_eq!(h.fake.instance(), "old disk");
    assert_eq!(h.row().execution_metadata, Some(h.envs.source.clone()));

    // A new pod starts over, and boots.
    h.upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-b"))
        .await
        .unwrap();
    assert_eq!(h.boots(), 2);
    assert_eq!(
        h.record(operation_id).unwrap().phase,
        RuntimeUpgradePhase::Retired
    );

    // A delayed retry from the first pod, after the new pod's attempt
    // retired, still gets its own rollback back rather than the replay.
    let late = h
        .upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();
    assert_eq!(late.code(), tonic::Code::FailedPrecondition, "{late}");
    assert!(
        late.message().contains("rolled back for attempt attempt-a"),
        "{late}"
    );
    assert_eq!(h.boots(), 2);
}

/// A rollback is final only for the attempt it ran for: a fresh attempt
/// starts over after it.
#[tokio::test]
async fn a_rollback_proves_nothing_to_a_fresh_attempt() {
    let h = harness(SandboxState::Stopped);
    *h.fake.boot.lock().unwrap() = Boot::FailAfterWriting;
    let operation_id = operation();
    h.upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();
    *h.fake.boot.lock().unwrap() = Boot::Succeed;

    h.upgrader
        .upgrade(h.request(operation_id, RuntimeUpgradeTargetState::Started))
        .await
        .unwrap();

    assert_eq!(h.boots(), 2);
}

/// A refusal before anything was fenced is recorded for the pod it refused,
/// replacing an earlier pod's rollback, so the report never gives a newer
/// pod's refusal an older attempt's reason. It's final for that pod as a
/// rollback is; a new pod starts over.
#[tokio::test]
async fn a_refusal_before_the_fence_is_recorded_and_final_for_its_attempt() {
    let h = harness(SandboxState::Suspended);
    let operation_id = operation();
    *h.fake.boot.lock().unwrap() = Boot::FailAfterWriting;
    h.upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();
    *h.fake.boot.lock().unwrap() = Boot::Succeed;

    let mut refused = h.request_for_attempt(operation_id, "attempt-b");
    refused.authorization.memory_loss = false;
    let error = h.upgrader.upgrade(refused).await.unwrap_err();
    assert!(error.message().contains("memory loss"), "{error}");
    let status = h.report_status(operation_id).unwrap();
    let crate::db::RuntimeUpgradeStatus::Refused { failure } = status else {
        panic!("{status:?}");
    };
    assert!(failure.unwrap().contains("memory loss"));
    assert!(
        h.report_names_attempt(operation_id, "attempt-b"),
        "the report names another attempt"
    );

    let calls = h.fake.calls();
    let retry = h
        .upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-b"))
        .await
        .unwrap_err();
    assert_eq!(retry.code(), tonic::Code::FailedPrecondition, "{retry}");
    assert!(
        retry
            .message()
            .contains("was refused for attempt attempt-b"),
        "{retry}"
    );
    assert_eq!(h.fake.calls(), calls, "the retry inspected or fenced again");

    h.upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-c"))
        .await
        .unwrap();
    assert_eq!(
        h.record(operation_id).unwrap().phase,
        RuntimeUpgradePhase::Retired
    );
}

/// With attempt finality off (the default), no attempt is final: a retry of
/// a rolled-back attempt runs again rather than getting the rollback back,
/// and a refusal before the fence is neither recorded nor replayed.
#[tokio::test]
async fn with_attempt_finality_off_an_attempts_retry_is_decided_again() {
    let h = harness(SandboxState::Suspended);
    let off = RuntimeUpgrader::new(h.db.clone(), Arc::clone(&h.fake))
        .with_settle_timing(Duration::from_secs(5), Duration::from_millis(5));
    let operation_id = operation();
    *h.fake.boot.lock().unwrap() = Boot::FailAfterWriting;
    off.upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();
    *h.fake.boot.lock().unwrap() = Boot::Succeed;

    // A refusal before the fence isn't recorded: the report is still the
    // rollback, and the retry is refused afresh, inspecting again.
    let error = off
        .upgrade(h.refused_request_for_attempt(operation_id, "attempt-b"))
        .await
        .unwrap_err();
    assert!(error.message().contains("memory loss"), "{error}");
    assert!(
        matches!(
            h.report_status(operation_id),
            Some(crate::db::RuntimeUpgradeStatus::RolledBack { .. })
        ),
        "{:?}",
        h.report_status(operation_id)
    );
    let calls = h.fake.calls().len();
    let again = off
        .upgrade(h.refused_request_for_attempt(operation_id, "attempt-b"))
        .await
        .unwrap_err();
    assert!(again.message().contains("memory loss"), "{again}");
    assert!(
        h.fake.calls().len() > calls,
        "the retry wasn't decided again"
    );

    // The rolled-back attempt's retry fences and boots again, and upgrades.
    off.upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap();
    assert_eq!(h.boots(), 2);
    assert_eq!(
        h.record(operation_id).unwrap().phase,
        RuntimeUpgradePhase::Retired
    );
    // Nothing left final for A: no recorded outcome, and the report is the
    // upgrade rather than A's earlier rollback.
    assert_eq!(
        crate::db::read::runtime_upgrade_attempt_outcome(
            &h.db.lock().unwrap(),
            operation_id,
            "attempt-a"
        )
        .unwrap(),
        None
    );
    assert!(
        !matches!(
            h.report_status(operation_id),
            Some(crate::db::RuntimeUpgradeStatus::RolledBack { .. })
        ),
        "{:?}",
        h.report_status(operation_id)
    );
}

impl Harness {
    fn boots(&self) -> usize {
        self.fake
            .calls()
            .iter()
            .filter(|call| **call == "boot")
            .count()
    }

    /// The pod's request, refused for good before the fence: a suspended
    /// sandbox's upgrade without consent to lose its memory.
    fn refused_request_for_attempt(
        &self,
        operation_id: RuntimeUpgradeOperationId,
        attempt_id: &str,
    ) -> RuntimeUpgradeRequest {
        let mut request = self.request_for_attempt(operation_id, attempt_id);
        request.authorization.memory_loss = false;
        request
    }
}

/// A rollback is final for its attempt even after a later attempt's rollback
/// replaces it as the operation's outcome: a delayed kubelet retry of the
/// first attempt gets its own rollback back and fences nothing, while the
/// report still names the latest attempt.
#[tokio::test]
async fn a_rollback_stays_final_for_its_attempt_after_a_later_attempts_rollback() {
    let h = harness(SandboxState::Stopped);
    *h.fake.boot.lock().unwrap() = Boot::FailAfterWriting;
    let operation_id = operation();
    for pod in ["attempt-a", "attempt-b"] {
        h.upgrader
            .upgrade(h.request_for_attempt(operation_id, pod))
            .await
            .unwrap_err();
    }
    assert_eq!(h.boots(), 2);
    *h.fake.boot.lock().unwrap() = Boot::Succeed;
    let calls = h.fake.calls();

    let retry = h
        .upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();

    assert_eq!(retry.code(), tonic::Code::FailedPrecondition, "{retry}");
    assert!(
        retry
            .message()
            .contains("rolled back for attempt attempt-a"),
        "{retry}"
    );
    assert_eq!(h.fake.calls(), calls, "the retry fenced or booted again");
    assert_eq!(h.fence(), None);
    assert_eq!(h.row().execution_metadata, Some(h.envs.source.clone()));
    let status = h.report_status(operation_id).unwrap();
    assert!(
        matches!(status, crate::db::RuntimeUpgradeStatus::RolledBack { .. }),
        "{status:?}"
    );
    assert!(
        h.report_names_attempt(operation_id, "attempt-b"),
        "the report names another attempt"
    );
}

/// The same for refusals: a later attempt's refusal replaces the first
/// attempt's as the operation's outcome, and the first attempt's retry, which
/// would now pass, still gets its own refusal back without inspecting or
/// fencing.
#[tokio::test]
async fn a_refusal_stays_final_for_its_attempt_after_a_later_attempts_refusal() {
    let h = harness(SandboxState::Suspended);
    let operation_id = operation();
    for pod in ["attempt-a", "attempt-b"] {
        let refusal = h
            .upgrader
            .upgrade(h.refused_request_for_attempt(operation_id, pod))
            .await
            .unwrap_err();
        assert_eq!(refusal.code(), tonic::Code::FailedPrecondition, "{refusal}");
    }
    let calls = h.fake.calls();

    let retry = h
        .upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();

    assert_eq!(retry.code(), tonic::Code::FailedPrecondition, "{retry}");
    assert!(
        retry
            .message()
            .contains("was refused for attempt attempt-a"),
        "{retry}"
    );
    assert!(retry.message().contains("memory loss"), "{retry}");
    assert_eq!(h.fake.calls(), calls, "the retry inspected or fenced again");
    assert_eq!(h.record(operation_id), None);
    let status = h.report_status(operation_id).unwrap();
    assert!(
        matches!(status, crate::db::RuntimeUpgradeStatus::Refused { .. }),
        "{status:?}"
    );
    assert!(
        h.report_names_attempt(operation_id, "attempt-b"),
        "the report names another attempt"
    );
}

/// A refusal a retry may not repeat (here the node-manager is unreachable
/// while the disk is inspected) isn't recorded: the operation's report keeps
/// an earlier pod's outcome, which the control plane doesn't settle the new
/// pod on, and kubelet's retry from the same pod goes ahead and upgrades.
#[tokio::test]
async fn a_transient_refusal_is_not_final_for_its_attempt() {
    let h = harness(SandboxState::Stopped);
    *h.fake.boot.lock().unwrap() = Boot::FailAfterWriting;
    let operation_id = operation();
    h.upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();
    *h.fake.boot.lock().unwrap() = Boot::Succeed;
    h.fake.fail_inspect.store(true, Ordering::SeqCst);

    let refusal = h
        .upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-b"))
        .await
        .unwrap_err();

    assert_eq!(refusal.code(), tonic::Code::Unavailable, "{refusal}");
    let status = h.report_status(operation_id).unwrap();
    assert!(
        matches!(status, crate::db::RuntimeUpgradeStatus::RolledBack { .. }),
        "{status:?}"
    );
    assert!(
        h.report_names_attempt(operation_id, "attempt-a"),
        "the report names another attempt"
    );

    h.fake.fail_inspect.store(false, Ordering::SeqCst);
    h.upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-b"))
        .await
        .unwrap();
    assert_eq!(h.boots(), 2);
    assert_eq!(
        h.record(operation_id).unwrap().phase,
        RuntimeUpgradePhase::Retired
    );
}

/// A pod's upgrade can reach a sandbox another activation is still
/// creating, before its rootfs is written. The disk inspection's refusal is
/// then transient: it answers as it always did and records nothing, so a
/// retry from the same pod inspects the disk again. The same refusal of a
/// stopped sandbox, whose disk nothing is about to write, stays final for
/// the pod.
#[tokio::test]
async fn a_disk_refusal_while_the_sandbox_is_mid_create_is_not_final_for_its_attempt() {
    let h = harness(SandboxState::Creating);
    h.fake.missing_rootfs.store(true, Ordering::SeqCst);
    let operation_id = operation();

    let refusal = h
        .upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();

    assert_eq!(refusal.code(), tonic::Code::FailedPrecondition, "{refusal}");
    assert!(refusal.message().contains("rootfs is missing"), "{refusal}");
    assert!(h.report_status(operation_id).is_none(), "nothing recorded");

    let stopped = harness(SandboxState::Stopped);
    stopped.fake.missing_rootfs.store(true, Ordering::SeqCst);
    let operation_id = operation();
    let refusal = stopped
        .upgrader
        .upgrade(stopped.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::FailedPrecondition, "{refusal}");
    assert!(
        matches!(
            stopped.report_status(operation_id),
            Some(crate::db::RuntimeUpgradeStatus::Refused { .. })
        ),
        "a stopped sandbox's refusal is final"
    );
}

/// While a cleanup owns a stopped sandbox, what its disk shows may be the
/// copy the cleanup is removing, so the upgrade answers `UNAVAILABLE` before
/// it inspects the disk and records nothing for the attempt; once the row is
/// re-created and the disk is back, the same attempt inspects the new copy
/// and upgrades it. A cleanup admitted while the disk is inspected wins too:
/// the store checks again where it records the refusal. A sandbox already on
/// the target isn't answered `ALREADY_ON_TARGET` while a cleanup owns it.
#[tokio::test]
async fn a_disk_refusal_while_a_cleanup_owns_the_sandbox_is_not_final_for_its_attempt() {
    let h = harness(SandboxState::Stopped);
    h.fake.missing_rootfs.store(true, Ordering::SeqCst);
    assert!(
        crate::db::set_cleanup_intent(
            &h.db.lock().unwrap(),
            &h.sandbox_id,
            false,
            crate::db::CleanupCompletion::DeleteRow,
        )
        .unwrap()
    );
    let operation_id = operation();
    let attempt_outcome = |h: &Harness| {
        crate::db::read::runtime_upgrade_attempt_outcome(
            &h.db.lock().unwrap(),
            operation_id,
            "attempt-a",
        )
        .unwrap()
    };

    let refusal = h
        .upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();

    assert_eq!(refusal.code(), tonic::Code::Unavailable, "{refusal}");
    assert!(h.report_status(operation_id).is_none(), "nothing recorded");
    assert!(
        attempt_outcome(&h).is_none(),
        "nothing final for the attempt"
    );

    // The cleanup deletes the row; the sandbox is staged again with its disk.
    {
        let conn = h.db.lock().unwrap();
        crate::db::delete_sandbox(&conn, &h.sandbox_id).unwrap();
        insert_test_sandbox(&conn, &h.sandbox_id, SandboxState::Stopped);
        crate::db::upsert_sandbox_execution_metadata(&conn, &h.sandbox_id, &h.envs.source).unwrap();
    }
    h.fake.missing_rootfs.store(false, Ordering::SeqCst);
    let inspected = h
        .fake
        .calls()
        .iter()
        .filter(|call| **call == "inspect")
        .count();

    h.upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap();

    assert!(
        h.fake
            .calls()
            .iter()
            .filter(|call| **call == "inspect")
            .count()
            > inspected,
        "the retry didn't inspect the new copy"
    );
    assert!(attempt_outcome(&h).is_none(), "{:?}", attempt_outcome(&h));

    // Admitted while the disk is inspected: the refusal comes back, but the
    // store records nothing for the attempt.
    let h = harness(SandboxState::Stopped);
    h.fake.missing_rootfs.store(true, Ordering::SeqCst);
    h.fake.cleanup_during_inspect.store(true, Ordering::SeqCst);
    let refusal = h
        .upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();
    assert!(refusal.message().contains("rootfs is missing"), "{refusal}");
    assert!(h.report_status(operation_id).is_none(), "nothing recorded");
    assert!(
        attempt_outcome(&h).is_none(),
        "nothing final for the attempt"
    );

    // Already on the target, with a cleanup that owns it: retry, no outcome.
    let h = harness(SandboxState::Stopped);
    {
        let conn = h.db.lock().unwrap();
        crate::db::upsert_sandbox_execution_metadata(&conn, &h.sandbox_id, &h.envs.target).unwrap();
        assert!(
            crate::db::set_cleanup_intent(
                &conn,
                &h.sandbox_id,
                false,
                crate::db::CleanupCompletion::MarkStopped,
            )
            .unwrap()
        );
    }
    let refusal = h
        .upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::Unavailable, "{refusal}");
    assert!(h.report_status(operation_id).is_none(), "nothing recorded");
    assert!(
        attempt_outcome(&h).is_none(),
        "nothing final for the attempt"
    );

    // Admitted while the disk is inspected and finalized the moment the
    // exclusion is released, with the sandbox staged again under identical
    // columns: the refusal is recorded, or not, while the exclusion is held,
    // so the replacement copy can't pass as the one the refusal saw.
    let h = harness(SandboxState::Stopped);
    h.fake.missing_rootfs.store(true, Ordering::SeqCst);
    h.fake.cleanup_during_inspect.store(true, Ordering::SeqCst);
    *h.fake.restage_on_release.lock().unwrap() = Some(h.envs.source.clone());
    h.upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();
    assert!(
        h.fake.restage_on_release.lock().unwrap().is_none(),
        "never restaged"
    );
    assert!(h.report_status(operation_id).is_none(), "nothing recorded");
    assert!(
        attempt_outcome(&h).is_none(),
        "nothing final for the attempt"
    );

    // A suspended sandbox whose checkpoint is already on the target, with a
    // cleanup admitted while its checkpoint is read: retry, no outcome.
    let h = harness(SandboxState::Suspended);
    h.fake.disk.lock().unwrap().checkpoint_execution = Some(h.envs.target.clone());
    h.fake.cleanup_during_inspect.store(true, Ordering::SeqCst);
    let refusal = h
        .upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::Unavailable, "{refusal}");
    assert!(h.report_status(operation_id).is_none(), "nothing recorded");
    assert!(
        attempt_outcome(&h).is_none(),
        "nothing final for the attempt"
    );
}

/// A sandbox that isn't stopped or suspended may still settle under another
/// execution, so an edge refusal for it isn't final for the pod; the same
/// refusal of a stopped sandbox is.
#[tokio::test]
async fn an_edge_refusal_is_final_only_for_a_sandbox_at_rest() {
    for (state, recorded) in [
        (SandboxState::Started, false),
        (SandboxState::Stopped, true),
    ] {
        let h = harness(state);
        let operation_id = operation();
        let mut request = h.request_for_attempt(operation_id, "attempt-a");
        request.target = reference(&h.envs.incompatible);

        let refusal = h.upgrader.upgrade(request).await.unwrap_err();

        assert_eq!(refusal.code(), tonic::Code::FailedPrecondition, "{refusal}");
        assert!(
            refusal.message().contains("not a certified upgrade edge"),
            "{state}: {refusal}"
        );
        assert_eq!(h.report_status(operation_id).is_some(), recorded, "{state}");
    }
}

/// A disk or edge refusal decided on a stopped sandbox that changed while its
/// disk was inspected isn't final for the attempt: a `Start` takes no upgrade
/// lock, so the sandbox may have rebound its execution meanwhile, and a retry
/// decides again on the sandbox as it is then.
#[tokio::test]
async fn a_refusal_decided_on_a_sandbox_that_changed_meanwhile_is_not_final() {
    for (case, missing_rootfs, uncertified_edge) in [("disk", true, false), ("edge", false, true)] {
        let h = harness(SandboxState::Stopped);
        h.fake
            .missing_rootfs
            .store(missing_rootfs, Ordering::SeqCst);
        *h.fake.rebind_during_inspect.lock().unwrap() = Some(h.envs.incompatible.clone());
        let operation_id = operation();
        let request = || {
            let mut request = h.request_for_attempt(operation_id, "attempt-a");
            if uncertified_edge {
                request.target = reference(&h.envs.incompatible);
            }
            request
        };

        let refusal = h.upgrader.upgrade(request()).await.unwrap_err();

        assert_eq!(
            refusal.code(),
            tonic::Code::FailedPrecondition,
            "{case}: {refusal}"
        );
        assert!(
            h.report_status(operation_id).is_none(),
            "{case}: nothing recorded"
        );
        let retry = h.upgrader.upgrade(request()).await.err();
        assert!(
            !retry
                .as_ref()
                .is_some_and(|error| error.message().contains("only a new attempt retries it")),
            "{case}: the retry decides again: {retry:?}"
        );
    }
}

/// A suspended sandbox whose checkpoint on this node isn't the one the
/// upgrade was decided from refuses every retry of the same request the same
/// way, so the refusal is final for its attempt.
#[tokio::test]
async fn a_checkpoint_refusal_is_final_for_its_attempt() {
    let h = harness(SandboxState::Suspended);
    let operation_id = operation();
    let mut request = h.request_for_attempt(operation_id, "attempt-a");
    request.checkpoint_local_artifact_id = Some(LocalArtifactId::new());

    let refusal = h.upgrader.upgrade(request).await.unwrap_err();

    assert_eq!(refusal.code(), tonic::Code::FailedPrecondition, "{refusal}");
    assert!(refusal.message().contains("decided"), "{refusal}");
    assert!(
        matches!(
            h.report_status(operation_id),
            Some(crate::db::RuntimeUpgradeStatus::Refused { .. })
        ),
        "the checkpoint refusal is final"
    );
    assert!(h.report_names_attempt(operation_id, "attempt-a"));
}

/// A stopped sandbox's disk that can't be read, an I/O error rather than a
/// missing file, may be readable on a retry: the refusal answers
/// `FAILED_PRECONDITION` but isn't recorded for the attempt, so its
/// retry inspects the disk again and upgrades.
#[tokio::test]
async fn an_unreadable_disk_is_not_final_for_its_attempt() {
    let h = harness(SandboxState::Stopped);
    h.fake.unreadable_disk.store(true, Ordering::SeqCst);
    let operation_id = operation();

    let refusal = h
        .upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();

    assert_eq!(refusal.code(), tonic::Code::FailedPrecondition, "{refusal}");
    assert!(h.report_status(operation_id).is_none(), "nothing recorded");
    h.fake.unreadable_disk.store(false, Ordering::SeqCst);
    h.upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap();
    assert_eq!(h.boots(), 1);
}

/// A sandbox in a state an upgrade can't start from, here one still running,
/// may yet settle into one it can: the refusal isn't recorded for the pod, so
/// kubelet's retry from the same pod upgrades once the sandbox has stopped.
#[tokio::test]
async fn a_refusal_of_the_sandboxs_state_is_not_final_for_its_attempt() {
    let h = harness(SandboxState::Started);
    let operation_id = operation();

    let refusal = h
        .upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();

    assert_eq!(refusal.code(), tonic::Code::FailedPrecondition, "{refusal}");
    assert!(
        refusal
            .message()
            .contains("needs a stopped or suspended sandbox"),
        "{refusal}"
    );
    assert!(h.report_status(operation_id).is_none(), "nothing recorded");
    user_stop(&h.db.lock().unwrap(), &h.sandbox_id);
    h.upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap();
    assert_eq!(h.boots(), 1);
}

/// An upgrade begun with attempt finality off records no attempt on its live
/// row or in its report. With the switch on, the same upgrade names the
/// attempt it ran as.
#[tokio::test]
async fn an_upgrade_begun_with_finality_off_names_no_attempt() {
    for (finality, expected) in [(false, None), (true, Some("attempt-a"))] {
        let h = harness(SandboxState::Suspended);
        let upgrader = RuntimeUpgrader::new(h.db.clone(), Arc::clone(&h.fake))
            .with_attempt_finality(finality)
            .with_settle_timing(Duration::from_secs(5), Duration::from_millis(5));
        let operation_id = operation();

        let outcome = upgrader
            .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
            .await
            .unwrap();

        assert!(matches!(outcome, RuntimeUpgradeOutcome::Upgraded));
        let record = h.record(operation_id).unwrap();
        assert_eq!(record.phase, RuntimeUpgradePhase::Retired);
        assert_eq!(record.attempt_id.as_deref(), expected, "{finality}");
        let report = crate::db::read::runtime_upgrade_report(&h.db.lock().unwrap(), operation_id)
            .unwrap()
            .unwrap();
        assert_eq!(report.attempt_id.as_deref(), expected, "{finality}");
    }
}

/// A call that reaches the fence for an abandoned operation, as one does when
/// an abandon naming another sandbox, under that sandbox's lock, lands after
/// the call's own check, is refused there and records nothing: the operation
/// reports its abandonment, not a refused create. It's `FAILED_PRECONDITION`
/// for the abandonment's sandbox and `INVALID_ARGUMENT` for another.
#[tokio::test]
async fn an_abandoned_operation_refused_at_the_fence_records_nothing() {
    for (for_this_sandbox, code) in [
        (true, tonic::Code::FailedPrecondition),
        (false, tonic::Code::InvalidArgument),
    ] {
        let h = harness(SandboxState::Stopped);
        let operation_id = operation();
        let abandoned_for = if for_this_sandbox {
            h.sandbox_id.clone()
        } else {
            SandboxId::new().to_string()
        };
        assert_eq!(
            crate::db::abandon_runtime_upgrade(&h.db.lock().unwrap(), &abandoned_for, operation_id)
                .unwrap(),
            crate::db::AbandonRuntimeUpgrade::Abandoned
        );

        let refusal = h
            .upgrader
            .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
            .await
            .unwrap_err();

        assert_eq!(refusal.code(), code, "{refusal}");
        assert!(refusal.message().contains("abandoned"), "{refusal}");
        assert!(h.report_status(operation_id).is_none(), "nothing recorded");
        assert_eq!(h.boots(), 0);
    }
}

/// The same race on a sandbox already on its target: the abandon naming
/// another sandbox lands after the call's check, and the call's
/// already-on-target outcome is refused in the same write. The call is
/// answered as one naming another sandbox than the abandonment's, and nothing
/// is recorded or started.
#[tokio::test]
async fn an_abandoned_operation_already_on_its_target_records_nothing() {
    let h = harness(SandboxState::Stopped);
    crate::db::upsert_sandbox_execution_metadata(
        &h.db.lock().unwrap(),
        &h.sandbox_id,
        &h.envs.target,
    )
    .unwrap();
    let operation_id = operation();
    assert_eq!(
        crate::db::abandon_runtime_upgrade(
            &h.db.lock().unwrap(),
            &SandboxId::new().to_string(),
            operation_id
        )
        .unwrap(),
        crate::db::AbandonRuntimeUpgrade::Abandoned
    );

    let refusal = h
        .upgrader
        .upgrade(h.request_for_attempt(operation_id, "attempt-a"))
        .await
        .unwrap_err();

    assert_eq!(refusal.code(), tonic::Code::InvalidArgument, "{refusal}");
    assert!(refusal.message().contains("abandoned"), "{refusal}");
    assert!(h.report_status(operation_id).is_none(), "nothing recorded");
    assert_eq!(h.boots(), 0);
}
