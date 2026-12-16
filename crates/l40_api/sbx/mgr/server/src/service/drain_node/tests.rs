use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use super::actions::*;
use super::planner::*;
use super::rpc::*;
use crate::activation_seal::ActivationSealStatus;
use crate::proto::drain_node_request::{Cancel, Drain, Op};
use crate::proto::drain_node_response::Result as DrainResult;
use crate::proto::{
    DrainBlocked, DrainEvacuated, DrainNodeRequest, DrainNodeResponse, DrainPending, DrainReport,
    DrainWait as WireWait, PreviewDrainNodeRequest, PreviewDrainNodeResponse,
};
use crate::service::start_support::ActivationAdmissionKind;
use crate::service::*;
use pplx_space_node_mgr_client::proto::ListOrphanCandidatesResponse;
use pplx_space_snapshot_model::ArtifactKind;

mod retry_backoff;

#[tokio::test]
async fn retired_restore_releases_downloads_without_a_remote_source() {
    use pplx_space_sandbox_model::{ExecutionGeneration, SandboxActivationAttemptId};
    use pplx_space_snapshot_model::TransferScopeId;

    let cache = tempfile::tempdir().unwrap();
    let runtime = tempfile::tempdir().unwrap();
    let db_path = runtime.path().join("sandbox.db");
    crate::db::create_test_schema_on_disk(&db_path);
    let conn = crate::db::Connection::open_at(&db_path).unwrap();
    let id = SandboxId::new();
    let key = id.to_string();
    let scope = TransferScopeId::new();
    let generation = ExecutionGeneration::new(7).unwrap();
    let attempt = SandboxActivationAttemptId::new();
    let root = pplx_space_host_layout::paths::sandbox_restore_staging_dir_in(
        cache.path(),
        &key,
        &scope.to_string(),
    );
    let source = "s3://snapshots/unavailable?region=us-east-1";
    assert!(
        crate::db::insert_restore_transfer_scope(
            &conn,
            &key,
            scope,
            Some(generation),
            Some(attempt),
            root.to_str().unwrap(),
        )
        .unwrap()
    );
    crate::snapshot_restore::create_download_root(&root, scope, nix::unistd::getegid()).unwrap();
    let snapshot = root.join("snapshot");
    std::fs::create_dir(&snapshot).unwrap();
    std::fs::create_dir(root.join("snapshots")).unwrap();
    for name in [
        "memory.partial",
        "memory.partial.dl-2-35-0.tmp",
        "vmstate",
        "rootfs.btrfs-send",
        "memory.partial.plaintext.tmp",
        &format!("memory.{}.dec.tmp", uuid::Uuid::now_v7()),
        &format!(".vmstate.volmgr-replica.json.tmp-{}", uuid::Uuid::now_v7()),
    ] {
        std::fs::write(snapshot.join(name), vec![31; 65536]).unwrap();
    }
    crate::service::recovery_cross_node::tests::insert_remote_restoring_row(
        &conn,
        &key,
        &crate::restore_operation::RemoteRestoreOperation::metadata_staging(
            source.parse().unwrap(),
        ),
    );
    assert!(crate::db::record_remote_restore_artifact_staging(&conn, &key).unwrap());
    let live = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let open = |conn| {
        let probe = live.clone();
        SandboxManagerService::new_with_options(
            conn,
            SandboxManagerServiceOptions {
                sandbox_runtime_live: std::sync::Arc::new(move |_| {
                    probe.load(std::sync::atomic::Ordering::Relaxed)
                }),
                create_cache_dir: Some(cache.path().to_owned()),
                ..SandboxManagerServiceOptions::for_test_in(runtime.path())
            },
        )
    };
    let service = open(conn);
    let read = |service: &SandboxManagerService| {
        let db = service.db_conn().unwrap();
        assert!(
            crate::db::scan::rowless_restore_scopes(
                &db,
                crate::db::scan::RowlessRestoreScopes::Cursor(&mut Default::default()),
            )
            .unwrap()
            .is_empty()
        );
        let claim = crate::db::restore_transfer_scope(&db, &key)
            .unwrap()
            .unwrap();
        (crate::db::get_sandbox(&db, &key).unwrap().unwrap(), claim)
    };
    let (row, claim) = read(&service);
    let retired = async |_: &str, _: ExecutionGeneration, _: SandboxActivationAttemptId| Ok(());
    let protected = async |authorized| {
        service
            .retire_restore_download(
                Some(1),
                row.clone(),
                &claim,
                async |_, _, _| authorized,
                async { panic!("protected pull cancelled") },
                async { panic!("protected disk removed") },
            )
            .await
    };
    assert_eq!(
        protected(Ok(())).await.unwrap_err().code(),
        tonic::Code::Aborted
    );
    service.begin_drain(1, true).unwrap();
    service.drain_actions.set_cleanup_generation(Some(1));
    for error in [
        tonic::Status::failed_precondition("still current"),
        tonic::Status::unimplemented("old server"),
    ] {
        let code = error.code();
        assert_eq!(protected(Err(error)).await.unwrap_err().code(), code);
    }
    live.store(true, std::sync::atomic::Ordering::Relaxed);
    let refusal = protected(Ok(())).await.unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::FailedPrecondition);
    assert_eq!(refusal.message(), "restore runtime is live");
    live.store(false, std::sync::atomic::Ordering::Relaxed);
    for evidence in [cache.path().join(&key), runtime.path().join(&key)] {
        std::fs::create_dir(&evidence).unwrap();
        let refusal = protected(Ok(())).await.unwrap_err();
        assert_eq!(refusal.code(), tonic::Code::FailedPrecondition);
        assert_eq!(refusal.message(), "published cache or runtime exists");
        std::fs::remove_dir(evidence).unwrap();
    }
    let staging = service.auto_lifecycle.try_staging_guard(&key).unwrap();
    service
        .retire_restore_download(
            Some(1),
            row.clone(),
            &claim,
            async |_, _, _| panic!("asked to dispose of an active download"),
            async { panic!("cancelled an active download") },
            async { panic!("removed an active download") },
        )
        .await
        .unwrap();
    drop(staging);
    // No producer acknowledgement: losing the waiter must release its
    // locks but retain both the retry record and every byte.
    let (started, pending) = tokio::sync::oneshot::channel();
    {
        let cleanup = service.retire_restore_download(
            Some(1),
            row.clone(),
            &claim,
            retired,
            async {
                started.send(()).unwrap();
                std::future::pending().await
            },
            async { panic!("removed before cancellation joined") },
        );
        tokio::select! {
            _ = pending => {}
            result = cleanup => panic!("unexpected completion: {result:?}"),
        }
    }
    assert!(snapshot.join("memory.partial").exists());
    let next = ExecutionGeneration::new(8).unwrap();
    assert!(
        service
            .retire_restore_download(
                Some(1),
                row,
                &claim,
                async |_, requested, route| {
                    assert_eq!(requested, generation);
                    assert_eq!(Some(route), claim.activation_attempt_id);
                    assert!(
                        crate::db::claim_retryable_restore_transfer_scope_if_current_or_newer(
                            &service.db_conn().unwrap(),
                            &key,
                            scope,
                            next,
                            SandboxActivationAttemptId::new(),
                        )
                        .unwrap()
                    );
                    Ok(())
                },
                async { panic!("cancelled the successor") },
                async { panic!("deleted the successor") },
            )
            .await
            .is_err()
    );
    let (row, claim) = read(&service);
    assert_eq!(claim.execution_generation, Some(next));
    // Cancellation after receive, before the rename to instance.
    let disk = root.join("instance.ro");
    std::fs::create_dir(&disk).unwrap();
    std::fs::write(disk.join("rootfs.ext4"), b"reconstructed").unwrap();
    let unknown = root.join("metadata.json");
    std::fs::write(&unknown, b"runtime").unwrap();
    let refusal = service
        .retire_restore_download(
            Some(1),
            row.clone(),
            &claim,
            retired,
            async { Ok(()) },
            async { panic!("removed a runtime root") },
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        refusal.message(),
        "inspect restore staging: unknown or unattributed restore staging contents"
    );
    std::fs::remove_file(unknown).unwrap();
    assert!(
        service
            .retire_restore_download(Some(1), row, &claim, retired, async { Ok(()) }, async {
                assert!(snapshot.join("vmstate").exists());
                std::fs::remove_file(disk.join("rootfs.ext4")).unwrap();
                std::fs::remove_dir(&disk).unwrap();
                Err(Status::unavailable("lost instance removal reply"))
            },)
            .await
            .is_err()
    );
    service.cancel_drain(1).unwrap();
    drop(service);
    let service = open(crate::db::Connection::open_at(&db_path).unwrap());
    crate::service::recovery_cross_node::tests::retry_with_changed_source(
        &service.db_conn().unwrap(),
        id,
        source,
    );
    let (row, current) = read(&service);
    assert_eq!(
        crate::db::scan::restore_cleanup_obligations(
            &service.db_conn().unwrap(),
            &mut Default::default()
        )
        .unwrap(),
        [(key.clone(), current.clone())]
    );
    assert_eq!(current, claim);
    {
        let db = service.db_conn().unwrap();
        let later = ExecutionGeneration::new(9).unwrap();
        let owner = SandboxActivationAttemptId::new();
        assert!(
            !crate::db::claim_retryable_restore_transfer_scope_if_current_or_newer(
                &db, &key, scope, later, owner,
            )
            .unwrap()
        );
        assert!(
            !crate::db::advance_exchanged_restore_cleanup_owner_if_newer(
                &db, &key, scope, later, owner,
            )
            .unwrap()
        );
        assert!(!crate::db::retire_restore_transfer_scope_if_matches(&db, &key, scope).unwrap());
    }
    assert!(snapshot.join("rootfs.btrfs-send").exists());
    service
        .retire_restore_download(
            None,
            row,
            &current,
            async |_, _, _| panic!("recovery issued a new grant"),
            async { Ok(()) },
            async { Ok(()) },
        )
        .await
        .unwrap();
    assert!(
        !root.exists(),
        "retired download still occupies local cache"
    );
    let db = service.db_conn().unwrap();
    assert!(!crate::db::sandbox_exists(&db, &key).unwrap());
    assert!(
        crate::db::restore_transfer_scope(&db, &key)
            .unwrap()
            .is_none()
    );
    crate::service::recovery_cross_node::tests::insert_remote_restoring_row(
        &db,
        &key,
        &crate::restore_operation::RemoteRestoreOperation::metadata_staging(
            source.parse().unwrap(),
        ),
    );
    assert!(
        crate::db::replace_retryable_remote_restore_source(
            &db,
            &key,
            source,
            "s3://snapshots/other?region=us-east-1",
        )
        .unwrap()
    );
}

impl SandboxManagerService {
    pub(in crate::service) async fn refuse_first_drain_suspend(&self, id: &str) -> Status {
        self.begin_drain(1, EVACUATE).unwrap();
        self.drain_suspend(1, id, SuspendFrom::StartedOrPaused)
            .await
            .unwrap_err()
    }

    pub(in crate::service) async fn run_retained_upload_pass(&self) {
        let reads = self.read_plan_reads().unwrap();
        let mut pass = plan(&reads.rows, &reads.inputs);
        assert!(
            matches!(
                pass.actions.as_slice(),
                [PlannedAction::CheckCapture { .. }]
            ),
            "{pass:?}"
        );
        self.start_actions(1, &mut pass);
        self.drain_actions.wait_idle().await;
    }

    pub(in crate::service) fn assert_drain_would_suspend(&self) {
        let reads = self.read_plan_reads().unwrap();
        let pass = plan(&reads.rows, &reads.inputs);
        assert!(
            matches!(pass.actions.as_slice(), [PlannedAction::Suspend { .. }]),
            "{pass:?}"
        );
        assert!(pass.evacuated.is_empty());
    }

    pub(in crate::service) async fn assert_exact_ready_pin_progresses(&self) {
        self.begin_drain(2, EVACUATE).unwrap();
        let reads = self.read_plan_reads().unwrap();
        let pass = plan(&reads.rows, &reads.inputs);
        let [check @ PlannedAction::CheckCapture { .. }] = pass.actions.as_slice() else {
            panic!("expected only a readiness check, not another upload: {pass:?}");
        };
        self.run_drain_action(2, check.clone()).await.unwrap();
        self.assert_drain_would_suspend();
        self.cancel_drain(2).unwrap();
    }

    pub(in crate::service) async fn assert_drain_retains_capture(
        &self,
        id: &str,
        artifact: pplx_space_snapshot_model::LocalArtifactId,
        generation: u64,
    ) {
        self.begin_drain(generation, EVACUATE).unwrap();
        for _ in 0..2 {
            let reads = self.read_plan_reads().unwrap();
            let pass = plan(&reads.rows, &reads.inputs);
            assert_eq!(waits(&pass), expect(&[(id, "refused")]), "{pass:?}");
            assert!(pass.evacuated.is_empty());
            assert_eq!(
                pass.actions.is_empty(),
                reads.inputs.active_uploads.contains(&artifact.to_string())
            );
            for action in pass.actions {
                assert_eq!(action.artifact(), Some(artifact.to_string().as_str()));
                self.run_drain_action(generation, action).await.unwrap_err();
            }
            let queued = PlannedAction::Upload {
                sandbox_id: id.to_owned(),
                artifact_id: artifact.to_string(),
                kind: ArtifactKind::Full,
            };
            assert_eq!(
                self.run_drain_action(generation, queued)
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::FailedPrecondition
            );
            // A suspend already queued before the publication must recheck too.
            self.drain_suspend(generation, id, SuspendFrom::StartedOrPaused)
                .await
                .unwrap_err();
            let row = self.lookup_sandbox(id).unwrap();
            assert!(row.state.is_unowned(SandboxState::Paused));
            assert_eq!(row.current_local_artifact_id, Some(artifact));
        }
        self.cancel_drain(generation).unwrap();
        self.drain_suspend(generation, id, SuspendFrom::StartedOrPaused)
            .await
            .unwrap();
    }
}

const FULL_ARTIFACT: &str = "01939e3e-9001-7000-8000-000000000001";
const DISK_ARTIFACT: &str = "01939e3e-9002-7000-8000-000000000001";

fn row(id: &str, lifecycle: impl Into<SandboxStatus>) -> DrainRow {
    let lifecycle = lifecycle.into();
    DrainRow {
        sandbox_id: id.to_owned(),
        lifecycle,
        erase_safety: crate::db::sandbox_erase_safety(lifecycle, None, None),
        pool_member: false,
        pin: None,
        suspend_refusal: None,
        capture_hold: None,
        snapshot_bytes: 0,
    }
}

fn pending(id: &str, artifact: &str) -> BTreeMap<String, BTreeSet<String>> {
    BTreeMap::from([(id.to_owned(), BTreeSet::from([artifact.to_owned()]))])
}

/// An artifact no row here pins, which a running upload uploads unless a
/// test names another.
const UNPINNED_ARTIFACT: &str = "01939e3e-9005-7000-8000-000000000001";

/// `kind` as it runs: a suspend reserving nothing, an upload of
/// [`UNPINNED_ARTIFACT`].
fn runs(kind: DrainAction) -> RunningAction {
    match kind {
        DrainAction::Dispose => RunningAction::Dispose,
        DrainAction::Suspend => RunningAction::Suspend { reserved_bytes: 0 },
        DrainAction::PublishSnapshot => RunningAction::PublishSnapshot,
        DrainAction::Upload => RunningAction::Upload {
            artifact_id: UNPINNED_ARTIFACT.to_owned(),
        },
    }
}

/// The drain's work running for each sandbox, as [`runs`] gives it.
fn running(pairs: &[(&str, DrainAction)]) -> BTreeMap<String, RunningAction> {
    pairs
        .iter()
        .map(|(id, action)| ((*id).to_owned(), runs(*action)))
        .collect()
}

/// The kind of each action `service`'s drain has running.
fn running_kinds(service: &SandboxManagerService) -> BTreeMap<String, DrainAction> {
    service
        .drain_actions
        .running()
        .into_iter()
        .map(|(id, action)| (id, action.kind()))
        .collect()
}

/// `service`'s drain work in flight, beside an unmeasured disk.
pub(super) fn work_of(service: &SandboxManagerService) -> DrainWork {
    DrainWork {
        running: service.drain_actions.running(),
        disk_headroom: Ok(None),
    }
}

/// A failure of the drain's work that uploaded no artifact, with `reason`.
fn failed(reason: &str) -> DrainFailure {
    DrainFailure {
        reason: reason.to_owned(),
        artifact: None,
        attempts: 1,
        retry_at: std::time::Instant::now(),
    }
}

fn plan_one(
    row: DrainRow,
    pending_backups: &BTreeMap<String, BTreeSet<String>>,
    running_now: &[(&str, DrainAction)],
) -> DrainPlan {
    plan(
        &[row],
        &PlanInputs {
            pending_backups: pending_backups.clone(),
            running: running(running_now),
            ..PlanInputs::default()
        },
    )
}

/// Each pending row as `(sandbox, action)`.
fn waits(plan: &DrainPlan) -> Vec<(String, String)> {
    plan.pending
        .iter()
        .map(|wait| (wait.sandbox_id.clone(), wait.wait.label()))
        .collect()
}

/// `(sandbox, action)` pairs, for comparing with [`waits`].
fn expect(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(id, action)| ((*id).to_owned(), (*action).to_owned()))
        .collect()
}

/// The reason `id` is pending with `action`.
fn reason_of(plan: &DrainPlan, id: &str, action: &str) -> Option<String> {
    plan.pending
        .iter()
        .find(|wait| wait.sandbox_id == id && wait.wait.label() == action)
        .unwrap_or_else(|| panic!("{id} is not pending {action}: {plan:?}"))
        .reason
        .clone()
}

/// The drain's suspend of `id` while it evacuates.
fn suspend(id: &str) -> PlannedAction {
    PlannedAction::Suspend {
        sandbox_id: id.into(),
        from: SuspendFrom::StartedOrPaused,
        snapshot_bytes: 0,
    }
}

/// The drain's suspend of `id` while it holds, which suspends it only
/// from `paused`.
fn held_suspend(id: &str) -> PlannedAction {
    PlannedAction::Suspend {
        sandbox_id: id.into(),
        from: SuspendFrom::Paused,
        snapshot_bytes: 0,
    }
}

fn holding(inputs: PlanInputs) -> PlanInputs {
    PlanInputs {
        hold_running: true,
        ..inputs
    }
}

/// Every lifecycle, and each cleanup over each teardown, with no pin or work
/// in flight, beside a paused control row, holding and evacuating:
/// what the drain reports for it, the work it starts, and whether it counts
/// as a VM. The two differ only for a started row, which the drain holds
/// while holding, and in the lifecycles a suspend may start from. No
/// row is ever blocked: one the drain can't move is pending, with why.
#[test]
fn every_lifecycle_plans_as_the_drain_table_says() {
    use SandboxState as S;
    use SandboxStatus::{Owned, Unowned};
    for (hold_running, state) in [false, true].into_iter().flat_map(|hold_running| {
        SandboxStatus::all()
            .into_iter()
            .map(move |state| (hold_running, state))
    }) {
        let drain_suspend = |id: &str| {
            if hold_running {
                held_suspend(id)
            } else {
                suspend(id)
            }
        };
        let inputs = PlanInputs {
            hold_running,
            ..PlanInputs::default()
        };
        let rows = [row("control", S::Paused), row("subject", state)];
        let plan = plan(&rows, &inputs);
        let state = format!("hold_running={hold_running} {state}");
        assert!(
            plan.actions.contains(&drain_suspend("control")),
            "{state}: the control is suspended"
        );
        assert!(plan.blocked.is_empty(), "{state}: {plan:?}");
        let subject_pending: Vec<_> = waits(&plan)
            .into_iter()
            .filter(|(id, _)| id == "subject")
            .map(|(_, action)| action)
            .collect();
        let subject_actions: Vec<_> = plan
            .actions
            .iter()
            .filter(|action| action.target().0 == "subject")
            .cloned()
            .collect();
        let status = rows[1].lifecycle;
        let (expect_pending, expect_actions): (Vec<String>, Vec<_>) = match status {
            Unowned(S::Started) if hold_running => (vec!["hold".into()], vec![]),
            Unowned(S::Started | S::Paused) => {
                (vec!["suspend".into()], vec![drain_suspend("subject")])
            }
            // A v2 drain doesn't move a stopped sandbox.
            Unowned(S::Stopped) => (vec!["stopped".into()], vec![]),
            Unowned(S::Quarantined) => (vec!["settle:quarantined".into()], vec![]),
            Owned {
                cleanup: CleanupState::Failed,
                ..
            } => (vec!["settle:cleanup_failed".into()], vec![]),
            // A suspended row that pins no artifact has nothing that proves
            // its snapshot durable: it is published, keeping its lifecycle,
            // and reported until it is.
            Unowned(S::Suspended) => (
                vec!["publish_snapshot".into()],
                vec![PlannedAction::PublishSnapshot {
                    sandbox_id: "subject".into(),
                }],
            ),
            // Nothing on the node to keep.
            Unowned(S::Failed) => (vec![], vec![]),
            other => (vec![format!("settle:{}", other.legacy_label())], vec![]),
        };
        assert_eq!(subject_pending, expect_pending, "{state}: pending");
        assert_eq!(subject_actions, expect_actions, "{state}: actions");

        // A warm-pool member in this status waits for its eviction while it
        // may still hold a VM, except that a failed cleanup or unpublished
        // suspend waits as a resident's does.
        let member = DrainRow {
            pool_member: true,
            ..row("subject", status)
        };
        let member_plan = super::planner::plan(&[member], &inputs);
        let cleanup_failed = matches!(
            status,
            Owned {
                cleanup: CleanupState::Failed,
                ..
            }
        );
        let holds_vm = !matches!(status, Unowned(S::Stopped | S::Suspended | S::Failed));
        assert_eq!(
            waits(&member_plan),
            if cleanup_failed {
                expect(&[("subject", "settle:cleanup_failed")])
            } else if status.is_unowned(S::Suspending) {
                expect(&[("subject", "settle:suspending")])
            } else if holds_vm {
                expect(&[("subject", "warm_pool_eviction")])
            } else {
                vec![]
            },
            "{state}: a warm-pool member's pending"
        );
        assert!(member_plan.blocked.is_empty(), "{state}: {member_plan:?}");
    }
}

/// A row with drain work in flight waits for it rather than starting it
/// again; a VM the node can't make durable is pending with the reason,
/// waiting on what the drain doesn't drive.
#[test]
fn a_vm_waits_for_its_suspend_or_says_why_it_cant() {
    let running = plan_one(
        row("a", SandboxState::Paused),
        &BTreeMap::new(),
        &[("a", DrainAction::Suspend)],
    );
    assert_eq!(waits(&running), expect(&[("a", "suspend")]));
    assert!(running.actions.is_empty());

    let mut refused = row("a", SandboxState::Started);
    refused.suspend_refusal = Some("can't be made durable: no memory snapshots".into());
    let waiting = plan_one(refused, &BTreeMap::new(), &[]);
    assert_eq!(waits(&waiting), expect(&[("a", "refused")]));
    assert_eq!(
        waiting.pending[0].wait.kind(),
        crate::proto::DrainWait::External
    );
    assert_eq!(
        reason_of(&waiting, "a", "refused").as_deref(),
        Some("can't be made durable: no memory snapshots")
    );
    assert!(waiting.actions.is_empty() && waiting.blocked.is_empty());
}

/// A stopped sandbox is one pending entry, `EXTERNAL`, with the stopped
/// reason, whatever it pins or publishes: no pin, a durable stop disk, a
/// stop disk still uploading, an older full snapshot, a named snapshot
/// without a durable copy, or drain work still running for it. Nothing is
/// evacuated or started for it.
#[test]
fn a_stopped_sandbox_is_one_external_entry_whatever_it_pins() {
    let stopped = |pin: Option<(&str, ArtifactKind)>| DrainRow {
        pin: pin.map(|(artifact, kind)| (artifact.to_owned(), kind)),
        ..row("a", SandboxState::Stopped)
    };
    let durable_disk = Some((DISK_ARTIFACT, ArtifactKind::Disk));
    let cases = [
        ("no pin", plan_one(stopped(None), &BTreeMap::new(), &[])),
        (
            "a durable stop disk",
            plan_one(stopped(durable_disk), &BTreeMap::new(), &[]),
        ),
        (
            "a stop disk still uploading",
            plan_one(stopped(durable_disk), &pending("a", DISK_ARTIFACT), &[]),
        ),
        (
            "an older full snapshot",
            plan_one(
                stopped(Some((FULL_ARTIFACT, ArtifactKind::Full))),
                &BTreeMap::new(),
                &[],
            ),
        ),
        (
            "a named snapshot without a durable copy",
            plan(
                &[stopped(None)],
                &PlanInputs {
                    local_only: LocalOnlyArtifacts::from([(
                        "a".to_owned(),
                        vec![(NAMED_ARTIFACT.to_owned(), ArtifactKind::Disk)],
                    )]),
                    ..PlanInputs::default()
                },
            ),
        ),
        (
            "an upload running for it",
            plan_one(
                stopped(None),
                &BTreeMap::new(),
                &[("a", DrainAction::Upload)],
            ),
        ),
    ];
    for (case, plan) in cases {
        assert_eq!(waits(&plan), expect(&[("a", "stopped")]), "{case}");
        assert_eq!(
            plan.pending[0].wait.kind(),
            crate::proto::DrainWait::External,
            "{case}"
        );
        assert_eq!(plan.pending[0].reason(), STOPPED_REASON, "{case}");
        assert!(
            plan.evacuated.is_empty() && plan.actions.is_empty() && plan.blocked.is_empty(),
            "{case}: {plan:?}"
        );
    }
}

/// A suspended sandbox is evacuated with its full snapshot once that is
/// durable, whatever suspended it, while holding too, and waits for
/// its upload until then. One that pins something other than a full
/// snapshot can't be evacuated and says so.
#[test]
fn a_suspended_sandbox_is_evacuated_once_its_snapshot_is_durable() {
    let mut suspended = row("a", SandboxState::Suspended);
    suspended.pin = Some((FULL_ARTIFACT.into(), ArtifactKind::Full));

    for hold_running in [false, true] {
        let durable = plan(
            std::slice::from_ref(&suspended),
            &PlanInputs {
                hold_running,
                ..PlanInputs::default()
            },
        );
        assert_eq!(
            durable.evacuated,
            [("a".into(), ArtifactKind::Full, FULL_ARTIFACT.into())],
            "hold_running={hold_running}"
        );
        assert!(durable.pending.is_empty() && durable.actions.is_empty());
    }

    let disposing = plan(
        std::slice::from_ref(&suspended),
        &PlanInputs {
            dispose_suspended: true,
            ..Default::default()
        },
    );
    assert!(
        matches!(disposing.actions.as_slice(), [PlannedAction::Dispose { artifact_id, .. }] if artifact_id == FULL_ARTIFACT)
    );
    assert!(disposing.evacuated.is_empty() && !disposing.pending.is_empty());
    let declined = plan(
        std::slice::from_ref(&suspended),
        &PlanInputs {
            dispose_suspended: true,
            failures: BTreeMap::from([(
                ("a".into(), DrainAction::Dispose),
                DrainFailure {
                    artifact: Some(FULL_ARTIFACT.into()),
                    ..failed("superseded")
                },
            )]),
            ..Default::default()
        },
    );
    assert_eq!(
        declined.evacuated,
        [("a".into(), ArtifactKind::Full, FULL_ARTIFACT.into())]
    );
    assert!(declined.actions.is_empty() && declined.pending.is_empty());
    for action in [DrainAction::Upload, DrainAction::Dispose] {
        let in_flight = plan(
            std::slice::from_ref(&suspended),
            &PlanInputs {
                dispose_suspended: true,
                running: running(&[("a", action)]),
                ..Default::default()
            },
        );
        assert_eq!(waits(&in_flight), expect(&[("a", action.as_str())]));
        assert!(in_flight.evacuated.is_empty() && in_flight.actions.is_empty());
    }

    let uploading = plan_one(suspended.clone(), &pending("a", FULL_ARTIFACT), &[]);
    assert_eq!(waits(&uploading), expect(&[("a", "upload")]));
    assert_eq!(
        uploading.actions,
        [PlannedAction::Upload {
            sandbox_id: "a".into(),
            artifact_id: FULL_ARTIFACT.into(),
            kind: ArtifactKind::Full,
        }]
    );
    assert!(uploading.evacuated.is_empty());

    let mut disk_pin = suspended;
    disk_pin.pin = Some((DISK_ARTIFACT.into(), ArtifactKind::Disk));
    let not_a_snapshot = plan_one(disk_pin, &BTreeMap::new(), &[]);
    assert_eq!(waits(&not_a_snapshot), expect(&[("a", "settle:suspended")]));
    assert!(not_a_snapshot.evacuated.is_empty() && not_a_snapshot.blocked.is_empty());
}

/// A suspended sandbox whose row pins no artifact is unproven: the drain
/// publishes its snapshot under the window, waits while that runs, finishes
/// its upload once it is pinned, and reports it evacuated once it is
/// durable. A publication that failed is retried, its failure the reason.
#[test]
fn an_unpinned_suspended_sandbox_is_published_before_the_drain_is_done() {
    let unpinned = row("a", SandboxState::Suspended);
    let publish = PlannedAction::PublishSnapshot {
        sandbox_id: "a".into(),
    };

    let first = plan_one(unpinned.clone(), &BTreeMap::new(), &[]);
    assert_eq!(first.actions, std::slice::from_ref(&publish));
    assert_eq!(waits(&first), expect(&[("a", "publish_snapshot")]));
    assert!(first.evacuated.is_empty() && first.blocked.is_empty());

    let publishing = plan_one(
        unpinned.clone(),
        &BTreeMap::new(),
        &[("a", DrainAction::PublishSnapshot)],
    );
    assert!(publishing.actions.is_empty(), "{publishing:?}");
    assert_eq!(waits(&publishing), expect(&[("a", "publish_snapshot")]));
    let rows = [unpinned.clone()];
    // A running publication takes the one slot: a VM waits for it.
    let behind_publication = plan(
        &[row("b", SandboxState::Started), unpinned.clone()],
        &PlanInputs {
            window: 1,
            running: running(&[("a", DrainAction::PublishSnapshot)]),
            ..PlanInputs::default()
        },
    );
    assert!(
        behind_publication.actions.is_empty(),
        "a publication takes a slot: {behind_publication:?}"
    );
    assert!(waits(&behind_publication).contains(&("b".into(), "queued".into())));

    let queued = plan(
        &[row("b", SandboxState::Started), unpinned.clone()],
        &PlanInputs {
            window: 1,
            ..PlanInputs::default()
        },
    );
    assert_eq!(queued.actions, [suspend("b")], "a VM goes first");
    assert!(waits(&queued).contains(&("a".into(), "queued".into())));

    let failed = plan(
        &rows,
        &PlanInputs {
            failures: BTreeMap::from([(
                ("a".to_owned(), DrainAction::PublishSnapshot),
                failed("no snapshot"),
            )]),
            ..PlanInputs::default()
        },
    );
    assert_eq!(failed.actions, [publish], "retried");
    assert_eq!(
        reason_of(&failed, "a", "publish_snapshot").as_deref(),
        Some("the last snapshot publication failed: no snapshot")
    );
    assert!(failed.blocked.is_empty());

    let mut adopted = unpinned;
    adopted.pin = Some((FULL_ARTIFACT.into(), ArtifactKind::Full));
    let uploading = plan_one(adopted.clone(), &pending("a", FULL_ARTIFACT), &[]);
    assert_eq!(waits(&uploading), expect(&[("a", "upload")]));
    assert!(uploading.evacuated.is_empty());
    let durable = plan_one(adopted, &BTreeMap::new(), &[]);
    assert_eq!(
        durable.evacuated,
        [("a".into(), ArtifactKind::Full, FULL_ARTIFACT.into())]
    );
    assert!(durable.pending.is_empty() && durable.actions.is_empty());
}

/// An unclaimed warm-pool member is not a resident: nothing is started for
/// it, but its VM keeps the drain from being done, as a pending eviction
/// however long it waits; one with no VM holds nothing.
#[test]
fn a_pool_member_is_left_to_the_pool_and_says_so() {
    let mut member = row("a", SandboxState::Started);
    member.pool_member = true;
    let waiting = plan(std::slice::from_ref(&member), &PlanInputs::default());
    assert!(waiting.actions.is_empty() && waiting.blocked.is_empty());
    assert_eq!(waits(&waiting), expect(&[("a", "warm_pool_eviction")]));

    member.lifecycle = SandboxState::Stopped.into();
    let idle = plan(&[member], &PlanInputs::default());
    assert!(idle.pending.is_empty() && idle.blocked.is_empty());
}

const NAMED_ARTIFACT: &str = "01939e3e-9003-7000-8000-000000000001";

/// A local-only artifact whose sandbox has no row blocks the node, naming
/// both: nothing can enqueue its upload, and no row can carry it.
#[test]
fn a_local_only_artifact_without_a_row_blocks() {
    let local_only = LocalOnlyArtifacts::from([(
        "gone".to_owned(),
        vec![(NAMED_ARTIFACT.to_owned(), ArtifactKind::Disk)],
    )]);
    let plan = plan(
        &[row("control", SandboxState::Stopped)],
        &PlanInputs {
            local_only,
            ..PlanInputs::default()
        },
    );
    assert_eq!(
        plan.blocked,
        [format!(
            "local-only artifact {NAMED_ARTIFACT} of sandbox gone has no sandbox row"
        )]
    );
}

/// A sandbox whose suspend is running is reported once, though its own arm
/// and each of its two other local-only artifacts wait for that suspend,
/// with the suspend's last failure as the reason; nothing else starts for it
/// while the suspend runs. While holding, a running suspend is planned
/// the same way.
#[test]
fn a_running_action_is_reported_once_per_sandbox() {
    const SUPERSEDED: &str = "01939e3e-9004-7000-8000-000000000001";
    for hold_running in [false, true] {
        for failure in [None, Some("no space")] {
            let plan = plan(
                &[row("a", SandboxState::Started)],
                &PlanInputs {
                    local_only: BTreeMap::from([(
                        "a".to_owned(),
                        vec![
                            (NAMED_ARTIFACT.to_owned(), ArtifactKind::Full),
                            (SUPERSEDED.to_owned(), ArtifactKind::Full),
                        ],
                    )]),
                    running: running(&[("a", DrainAction::Suspend)]),
                    failures: failure
                        .map(|failure| (("a".to_owned(), DrainAction::Suspend), failed(failure)))
                        .into_iter()
                        .collect(),
                    hold_running,
                    ..PlanInputs::default()
                },
            );
            let case = format!("hold_running={hold_running} failure={failure:?}");
            assert_eq!(plan.pending.len(), 1, "{case}: {plan:?}");
            assert_eq!(waits(&plan), expect(&[("a", "suspend")]), "{case}");
            assert_eq!(
                reason_of(&plan, "a", "suspend"),
                failure.map(|failure| format!("the last suspend failed: {failure}")),
                "{case}"
            );
            assert!(plan.actions.is_empty(), "{case}: {:?}", plan.actions);
        }
    }
}

/// Work that failed is retried on every pass and stays pending, with its
/// last failure as the reason, whether it is running or about to start
/// again. A failure is per kind of work: a suspend's failure isn't the
/// reason of the sandbox's upload.
#[test]
fn a_failure_is_the_reason_of_its_work_which_is_retried() {
    let plan_with = |running_now: &[(&str, DrainAction)]| {
        plan(
            &[row("a", SandboxState::Paused)],
            &PlanInputs {
                failures: BTreeMap::from([(
                    ("a".to_owned(), DrainAction::Suspend),
                    failed("no space"),
                )]),
                running: running(running_now),
                ..PlanInputs::default()
            },
        )
    };

    let retried = plan_with(&[]);
    assert_eq!(retried.actions, [suspend("a")], "retried");
    assert_eq!(
        reason_of(&retried, "a", "suspend").as_deref(),
        Some("the last suspend failed: no space")
    );
    assert!(retried.blocked.is_empty());

    let running = plan_with(&[("a", DrainAction::Suspend)]);
    assert!(running.actions.is_empty());
    assert_eq!(
        reason_of(&running, "a", "suspend").as_deref(),
        Some("the last suspend failed: no space")
    );

    let other_kind = plan_with(&[("a", DrainAction::Upload)]);
    assert_eq!(waits(&other_kind), expect(&[("a", "upload")]));
    assert_eq!(reason_of(&other_kind, "a", "upload"), None);
}

/// A split Create/Wake can strand an independently owned initialization
/// on each worker. Consult the owner only on a worker-bound evacuation.
#[tokio::test]
async fn split_creates_request_disposal_on_each_worker_but_never_preempt_a_wake() {
    use crate::auto_lifecycle_delete_receipts::{RouteEvidence, RouteIdentityProvenance};
    use crate::db::{self, route_activation_claims::OpenRouteActivationClaim};
    use pplx_space_sandbox_model::{
        ExecutionGeneration, RouteGeneration, SandboxActivationAttemptId, SpaceApiRouteIdentity,
    };
    let sandbox = SandboxId::new();
    let id = sandbox.to_string();
    for generation in [1, 2] {
        let worker = pplx_space_accounts::NodeId::new();
        let scratch = tempfile::tempdir().unwrap();
        let path = scratch.path().join("manager.db");
        db::create_test_schema_on_disk(&path);
        let open = || db::Connection::open_at(&path).unwrap();
        let conn = open();
        let identity = SpaceApiRouteIdentity {
            sandbox_id: Some(sandbox),
            current_node_id: Some(worker),
            execution_generation: Some(ExecutionGeneration::new(generation).unwrap()),
            route_generation: Some(RouteGeneration::new(generation.unsigned_abs()).unwrap()),
            pod_uid: Some(format!("pod-{generation}").parse().unwrap()),
            activation_attempt_id: Some(SandboxActivationAttemptId::new()),
            substrate_kind: Some(pplx_space_node_model::NodeManagedBy::Kubernetes),
        };
        let provenance = RouteIdentityProvenance::ClusterFenced;
        let owner =
            pplx_space_accounts::SandboxOwner::platform_user(pplx_space_accounts::UserId::new());
        let cleanup_id = SandboxCleanupEpisodeId::new();
        db::test_fixtures::state_write_fixtures::with_sandbox_params(
            &id,
            SandboxState::Creating,
            |_| {},
            |params| {
                db::insert_sandbox_with_cleanup_episode_and_route_evidence(
                    &conn,
                    db::InsertSandboxParams {
                        user: &owner,
                        ..params
                    },
                    db::CleanupEpisodeSpec {
                        id: cleanup_id,
                        completion: db::CleanupCompletion::DeleteRow,
                        keep_filesystem: false,
                        entered_from_state: None,
                        activation_state: SandboxState::Creating,
                        execution_generation: identity.execution_generation,
                        activation_attempt_id: identity.activation_attempt_id,
                    },
                    RouteEvidence::from_identity(&identity, provenance),
                    OpenRouteActivationClaim::for_cluster_fenced_identity(&identity, provenance)
                        .as_ref(),
                    None,
                )
            },
        )
        .unwrap();
        crate::service::create_support::write_create_completed(&conn, &id).unwrap();
        assert!(db::complete_create(&conn, &id, cleanup_id, true).unwrap());
        let (mut service, first) = sealed_service_with(conn, 7);
        service.local_node_id = Some(worker);
        service.node_managed_by = Some(pplx_space_node_model::NodeManagedBy::Kubernetes);
        let run = scratch.path().join("run");
        let cache = scratch.path().join("cache");
        service.cleanup_run_dir = Some(run.clone());
        service.create_cache_dir = Some(cache.clone());
        std::fs::create_dir_all(cache.join(&id)).unwrap();
        service.require_empty_initialization(&id).await.unwrap();
        for retained in [cache.join(&id).join("instance"), run.join(&id)] {
            std::fs::create_dir_all(&retained).unwrap();
            assert_eq!(
                service
                    .require_empty_initialization(&id)
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::FailedPrecondition
            );
            std::fs::remove_dir(retained).unwrap();
        }
        let wake = service.auto_lifecycle.wake_lock(&id).lock_owned().await;
        let held = service
            .finish_drain(7, &first, DrainScans::default(), work_of(&service))
            .await;
        assert_eq!(held.pending[0].wait(), WireWait::External);
        service.drain_actions.set_cleanup_generation(Some(7));
        let report = service
            .finish_drain(7, &first, DrainScans::default(), work_of(&service))
            .await;
        assert!(report.evacuated.is_empty() && report.blocked.is_empty());
        assert_eq!(report.pending.len(), 1);
        assert_eq!(report.pending[0].sandbox_id, id);
        assert_eq!(report.pending[0].wait(), WireWait::Moving);
        service.drain_actions.wait_idle().await;
        drop(wake);
        let row = service.lookup_sandbox(&id).unwrap();
        assert!(row.state.is_unowned(SandboxState::Created));
        assert!(row.current_local_artifact_id.is_none());
        assert!(
            db::route_activation_claims::claim_exists(&service.db_conn().unwrap(), &id).unwrap()
        );
        drop(service);
        let conn = open();
        let proof = db::read::created_initialization(&conn, sandbox, worker, 7)
            .unwrap()
            .unwrap();
        assert_eq!(Some(&proof.pod), identity.pod_uid.as_ref());
        assert!(
            db::read::created_initialization(&conn, sandbox, pplx_space_accounts::NodeId::new(), 7)
                .unwrap()
                .is_none()
        );
        if generation == 1 {
            // A failed cold Start retains its disk and the exact same
            // continuation, but not the split Create's completion.
            let claim =
                OpenRouteActivationClaim::for_cluster_fenced_identity(&identity, provenance)
                    .unwrap();
            let episode = db::begin_activation_with_route_evidence(
                &conn,
                &id,
                SandboxState::Created,
                db::ActivationKind::ColdStart,
                identity.execution_generation,
                identity.activation_attempt_id,
                db::ActivationRouteAdmission {
                    evidence: RouteEvidence::from_identity(&identity, provenance),
                    open_claim: Some(&claim),
                    ..Default::default()
                },
            )
            .unwrap()
            .unwrap();
            assert!(episode.keep_filesystem);
            db::request_cleanup_episode(
                &conn,
                &id,
                episode.id,
                SandboxQuarantineReasonCode::ColdActivationInterrupted,
                "activation failed",
            )
            .unwrap();
            db::complete_cleanup_episode_for_job(&conn, &id, episode.id, None)
                .unwrap()
                .unwrap();
            drop(conn);
            let conn = open();
            assert!(
                db::read::sandbox(&conn, &id)
                    .unwrap()
                    .unwrap()
                    .state
                    .is_unowned(SandboxState::Created)
            );
            assert!(
                db::read::sandbox_view(&conn, &id)
                    .route_claim()
                    .rolled_back(&claim)
                    .unwrap()
            );
            assert!(!db::claim_created_initialization(&conn, &proof).unwrap());
            assert!(db::route_activation_claims::claim_exists(&conn, &id).unwrap());
            continue;
        }
        assert!(db::claim_created_initialization(&conn, &proof).unwrap());
        drop(conn);
        let conn = open();
        assert!(!db::route_activation_claims::claim_exists(&conn, &id).unwrap());
        assert!(!db::claim_created_initialization(&conn, &proof).unwrap());
        let jobs = db::read::retired_drain_pods(&conn, 7).unwrap();
        assert_eq!(jobs.len(), 1);
        let (job, completed) = &jobs[0];
        assert!(!completed && db::cleanup_jobs::current(&conn, job).unwrap());
        assert_eq!(job.execution_generation, identity.execution_generation);
        assert_eq!(job.retired_pod.as_ref().unwrap().route, proof.route);
        assert!(!db::read::sealed_store_empty(&conn, 7).unwrap());
        let [job_id] = db::cleanup_jobs::due_job_ids(&conn, job.priority(), &[], 2)
            .unwrap()
            .try_into()
            .unwrap();
        assert!(db::cleanup_jobs::mark_running(&conn, &job_id).unwrap());
        // A crash after the filesystem effect leaves the ordinary job,
        // not a second claim or an implicit completion.
        std::fs::remove_dir(cache.join(&id)).unwrap();
        drop(conn);
        let conn = open();
        assert_eq!(db::cleanup_jobs::reset_running(&conn).unwrap(), 1);
        assert!(db::cleanup_jobs::current(&conn, job).unwrap());
        assert!(db::cleanup_jobs::mark_running(&conn, &job_id).unwrap());
        db::complete_row_intent_cleanup_for_job(
            &conn,
            &id,
            job.completion,
            None,
            None,
            Some(&job_id),
        )
        .unwrap();
        drop(conn);
        let conn = open();
        assert!(db::read::sandbox(&conn, &id).unwrap().is_none());
        assert!(db::read::sealed_store_empty(&conn, 7).unwrap());
        assert!(db::read::retired_drain_pods(&conn, 7).unwrap()[0].1);
    }
}

const MIB: u64 = 1024 * 1024;

/// The window starts paused VMs, then started ones, while the suspends and
/// publications running and the uploads still active take fewer than its
/// size; the rest are pending `queued`, a row whose work failed with that
/// failure as its reason.
#[test]
fn the_window_starts_paused_then_started_and_queues_the_rest() {
    let mut uploading = row("u", SandboxState::Suspended);
    uploading.pin = Some((FULL_ARTIFACT.into(), ArtifactKind::Full));
    let rows = [
        row("s1", SandboxState::Started),
        row("p2", SandboxState::Paused),
        row("p1", SandboxState::Paused),
        row("s2", SandboxState::Started),
        row("r", SandboxState::Started),
        uploading,
    ];
    let inputs = |window: usize| PlanInputs {
        window,
        pending_backups: pending("u", FULL_ARTIFACT),
        active_uploads: BTreeSet::from([FULL_ARTIFACT.to_owned()]),
        running: running(&[("r", DrainAction::Suspend)]),
        failures: BTreeMap::from([(("s2".to_owned(), DrainAction::Suspend), failed("no space"))]),
        ..PlanInputs::default()
    };
    // The running suspend and the active upload take two of five.
    let plan_five = plan(&rows, &inputs(5));
    assert_eq!(
        plan_five.actions,
        [suspend("p1"), suspend("p2"), suspend("s1")]
    );
    let pending_of = |plan: &DrainPlan, id: &str| -> Vec<String> {
        waits(plan)
            .into_iter()
            .filter(|(sandbox_id, _)| sandbox_id == id)
            .map(|(_, action)| action)
            .collect()
    };
    assert_eq!(pending_of(&plan_five, "s2"), ["queued"]);
    assert_eq!(
        reason_of(&plan_five, "s2", "queued").as_deref(),
        Some("the last suspend failed: no space")
    );
    assert_eq!(pending_of(&plan_five, "r"), ["suspend"]);
    assert_eq!(pending_of(&plan_five, "u"), ["upload"]);
    assert!(plan_five.blocked.is_empty());

    // Room for everything.
    let plan_nine = plan(&rows, &inputs(9));
    assert_eq!(
        plan_nine.actions,
        [suspend("p1"), suspend("p2"), suspend("s1"), suspend("s2")]
    );
    assert!(
        waits(&plan_nine)
            .iter()
            .all(|(_, action)| action != "queued")
    );
}

/// A pinned artifact still without a durable copy holds its sandbox's window
/// slot while its upload job is queued or running, a VM's whose suspend is
/// refused or a suspended snapshot's alike. Once the job has ended, failed or
/// never enqueued, the slot is free, and the drain's retry of that upload
/// needs one like any other windowed work, after the VMs' suspends: a pin
/// whose upload keeps failing never holds a VM back.
#[test]
fn a_pin_holds_a_window_slot_while_its_upload_job_is_active_and_its_retry_needs_one() {
    let pinned: Vec<DrainRow> = (1..=8)
        .map(|n| {
            let mut pinned = if n % 2 == 0 {
                let mut paused = row(&format!("p{n}"), SandboxState::Paused);
                paused.suspend_refusal = Some("can't be made durable".into());
                paused
            } else {
                row(&format!("d{n}"), SandboxState::Suspended)
            };
            pinned.pin = Some((format!("{FULL_ARTIFACT}-{n}"), ArtifactKind::Full));
            pinned
        })
        .collect();
    let rows: Vec<DrainRow> = pinned
        .iter()
        .cloned()
        .chain([row("s", SandboxState::Started)])
        .collect();
    let artifacts: BTreeSet<String> = pinned
        .iter()
        .map(|row| row.pin.clone().unwrap().0)
        .collect();
    let pending_backups = pinned
        .iter()
        .map(|row| {
            let artifact = row.pin.clone().unwrap().0;
            (row.sandbox_id.clone(), BTreeSet::from([artifact]))
        })
        .collect();
    let inputs = |window: usize, active_uploads: BTreeSet<String>| PlanInputs {
        window,
        pending_backups: BTreeMap::clone(&pending_backups),
        active_uploads,
        ..PlanInputs::default()
    };
    let uploads = |plan: &DrainPlan| {
        plan.actions
            .iter()
            .filter(|action| matches!(action, PlannedAction::Upload { .. }))
            .count()
    };

    let uploading = plan(&rows, &inputs(8, artifacts));
    assert!(uploading.actions.is_empty(), "{:?}", uploading.actions);
    assert!(waits(&uploading).contains(&("s".into(), "queued".into())));

    // The started VM first, then the retries the window has room for, in
    // sandbox order; the last waits.
    let ended = plan(&rows, &inputs(8, BTreeSet::new()));
    assert_eq!(ended.actions.first(), Some(&suspend("s")), "{ended:?}");
    assert_eq!(uploads(&ended), 7, "{:?}", ended.actions);
    // `p8`, a refused VM, is reported refused whatever its upload waits for.
    assert!(
        !ended.actions.iter().any(|action| action.target().0 == "p8"),
        "{:?}",
        ended.actions
    );

    let roomier = plan(&rows, &inputs(9, BTreeSet::new()));
    assert_eq!(uploads(&roomier), 8, "{:?}", roomier.actions);
    assert!(
        roomier.actions.contains(&suspend("s")),
        "{:?}",
        roomier.actions
    );
}

/// A VM whose pin is still uploading holds its slot already, and its suspend
/// takes no second one; but it starts only while the window has room, so no
/// more VMs are ever being suspended than the window allows, however many
/// pins were uploading when the drain began.
#[test]
fn a_vm_whose_pin_holds_a_slot_starts_its_suspend_only_with_room() {
    let pinned_paused = |n: usize| DrainRow {
        pin: Some((format!("{FULL_ARTIFACT}-{n}"), ArtifactKind::Full)),
        ..row(&format!("p{n}"), SandboxState::Paused)
    };
    let rows: Vec<DrainRow> = (1..=3).map(pinned_paused).collect();
    let artifacts = rows.iter().map(|row| row.pin.clone().unwrap().0);
    let inputs = |window: usize| PlanInputs {
        window,
        pending_backups: rows
            .iter()
            .map(|row| {
                let artifact = row.pin.clone().unwrap().0;
                (row.sandbox_id.clone(), BTreeSet::from([artifact]))
            })
            .collect(),
        active_uploads: artifacts.clone().collect(),
        ..PlanInputs::default()
    };

    // Three pins hold three slots of a window of two: none starts.
    let full = plan(&rows, &inputs(2));
    assert!(full.actions.is_empty(), "{full:?}");
    assert_eq!(
        waits(&full),
        expect(&[("p1", "queued"), ("p2", "queued"), ("p3", "queued")])
    );

    // With room for one more, every VM whose pin holds a slot starts in it.
    let room = plan(&rows, &inputs(4));
    assert_eq!(room.actions, [suspend("p1"), suspend("p2"), suspend("p3")]);
}

/// The drain's suspend of `id` while it evacuates, sized `mib` MiB.
fn sized_suspend(id: &str, mib: u64) -> PlannedAction {
    PlannedAction::Suspend {
        sandbox_id: id.into(),
        from: SuspendFrom::StartedOrPaused,
        snapshot_bytes: mib * MIB,
    }
}

/// A suspend starts only while the cache disk's headroom covers its snapshot
/// beside what the suspends already running reserve; otherwise it is
/// pending `disk`, with the snapshot's size, however long it waits. A
/// smaller snapshot behind it still starts, and a node that doesn't measure
/// its disk starts every one. A running suspend reserves what the plan sized
/// when it started it, whatever its row reads since: here `suspending`, a
/// row the read no longer sizes.
#[test]
fn a_suspend_waits_for_disk_room_for_its_snapshot() {
    let sized = |id: &str, mib: u64| {
        let mut row = row(id, SandboxState::Started);
        row.snapshot_bytes = mib * MIB;
        row
    };
    let rows = [
        sized("a", 600),
        sized("b", 600),
        sized("c", 100),
        row("r", SandboxState::Suspending),
    ];
    let inputs = |disk_headroom: Option<u64>| PlanInputs {
        disk_headroom,
        running: BTreeMap::from([(
            "r".to_owned(),
            RunningAction::Suspend {
                reserved_bytes: 300 * MIB,
            },
        )]),
        ..PlanInputs::default()
    };

    // 300 reserved and 600 for `a` leave no room for `b`'s 600, but for `c`'s
    // 100.
    let tight = plan(&rows, &inputs(Some(1250 * MIB)));
    assert_eq!(
        tight.actions,
        [sized_suspend("a", 600), sized_suspend("c", 100)]
    );
    assert_eq!(
        reason_of(&tight, "b", "disk").as_deref(),
        Some("the cache disk has no room yet for a 600 MiB snapshot")
    );
    assert_eq!(
        tight
            .pending
            .iter()
            .find(|wait| wait.sandbox_id == "b")
            .unwrap()
            .wait
            .reason_code(),
        crate::proto::DrainPendingReason::DiskSpace,
    );
    assert_eq!(reason_of(&tight, "r", "suspend"), None);
    assert!(tight.blocked.is_empty());

    let unmeasured = plan(&rows, &inputs(None));
    assert_eq!(
        unmeasured.actions,
        [
            sized_suspend("a", 600),
            sized_suspend("b", 600),
            sized_suspend("c", 100)
        ]
    );
    assert!(
        !waits(&unmeasured)
            .iter()
            .any(|(_, action)| action == "disk")
    );
}

/// An upload whose job is still queued or running is pending and not
/// enqueued again; once the job has ended, the drain enqueues it.
#[test]
fn an_upload_with_an_active_job_is_not_enqueued_again() {
    let mut suspended = row("a", SandboxState::Suspended);
    suspended.pin = Some((FULL_ARTIFACT.into(), ArtifactKind::Full));
    let plan_with = |active: bool| {
        plan(
            std::slice::from_ref(&suspended),
            &PlanInputs {
                pending_backups: pending("a", FULL_ARTIFACT),
                active_uploads: active
                    .then(|| FULL_ARTIFACT.to_owned())
                    .into_iter()
                    .collect(),
                ..PlanInputs::default()
            },
        )
    };
    let active = plan_with(true);
    assert_eq!(waits(&active), expect(&[("a", "upload")]));
    assert!(active.actions.is_empty());

    let ended = plan_with(false);
    assert_eq!(waits(&ended), expect(&[("a", "upload")]));
    assert_eq!(
        ended.actions,
        [PlannedAction::Upload {
            sandbox_id: "a".into(),
            artifact_id: FULL_ARTIFACT.into(),
            kind: ArtifactKind::Full,
        }]
    );
}

/// The upload of `id`'s pin, [`FULL_ARTIFACT`].
fn pin_upload(id: &str) -> PlannedAction {
    PlannedAction::Upload {
        sandbox_id: id.into(),
        artifact_id: FULL_ARTIFACT.into(),
        kind: ArtifactKind::Full,
    }
}

/// Every stage a sandbox the drain drives can be in, one row alone in a
/// roomy window: a started, paused, suspended or failed row, whose pin is
/// durable, without a durable copy or absent, with nothing of the drain's
/// running for it or each of its actions (an upload of its pin or of
/// another artifact), its pin's upload job active or not, holding or
/// evacuating, a VM's suspend refused or not, and an earlier upload of the
/// drain's failed or not. Each gets one stage, and from it whether it holds
/// a window slot, the one action the pass starts and the kind of its one
/// entry.
///
/// A running suspend or publication comes first; then a refused suspend,
/// `EXTERNAL`; then the hold, `HOLD`, whose reason names its pin upload's
/// last failure; a held or refused VM still has its pin uploaded. A VM the drain suspends doesn't upload its pin, which the
/// suspend supersedes. A sandbox holds a slot from its suspend or
/// publication's start until its pin's upload ends.
#[test]
fn each_sandbox_has_one_stage_its_slot_action_and_wait_come_from() {
    use crate::proto::DrainWait as Kind;
    use SandboxState as S;
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Pin {
        Durable,
        Pending,
        Unpinned,
    }
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Runs {
        Nothing,
        Suspend,
        Publish,
        PinUpload,
        OtherUpload,
    }
    let step_name = |step: &Step| match step {
        Step::Finished => "finished",
        Step::Evacuated(_) => "evacuated",
        Step::Held => "held",
        Step::Suspend { .. } => "suspend",
        Step::Publish => "publish",
        Step::Suspending => "suspending",
        Step::Publishing => "publishing",
        Step::Uploading => "uploading",
        Step::Refused(_) => "refused",
        Step::External(..) => "external",
    };
    for state in [S::Started, S::Paused, S::Suspended, S::Failed] {
        let vm = matches!(state, S::Started | S::Paused);
        for pin in [Pin::Durable, Pin::Pending, Pin::Unpinned] {
            for runs in [
                Runs::Nothing,
                Runs::Suspend,
                Runs::Publish,
                Runs::PinUpload,
                Runs::OtherUpload,
            ] {
                for job_active in [false, true] {
                    for hold_running in [false, true] {
                        for (refused, upload_failed) in
                            [(false, false), (false, true), (true, false), (true, true)]
                        {
                            if (job_active && pin != Pin::Pending) || (refused && !vm) {
                                continue;
                            }
                            let mut subject = row("a", state);
                            subject.pin = (pin != Pin::Unpinned)
                                .then(|| (FULL_ARTIFACT.to_owned(), ArtifactKind::Full));
                            subject.suspend_refusal =
                                refused.then(|| "can't be made durable".to_owned());
                            subject.snapshot_bytes = if vm { MIB } else { 0 };
                            let running_action = match runs {
                                Runs::Nothing => None,
                                Runs::Suspend => Some(RunningAction::Suspend {
                                    reserved_bytes: MIB,
                                }),
                                Runs::Publish => Some(RunningAction::PublishSnapshot),
                                Runs::PinUpload => Some(RunningAction::Upload {
                                    artifact_id: FULL_ARTIFACT.to_owned(),
                                }),
                                Runs::OtherUpload => Some(runs_upload_of(UNPINNED_ARTIFACT)),
                            };
                            let inputs = PlanInputs {
                                pending_backups: if pin == Pin::Pending {
                                    pending("a", FULL_ARTIFACT)
                                } else {
                                    BTreeMap::new()
                                },
                                active_uploads: job_active
                                    .then(|| FULL_ARTIFACT.to_owned())
                                    .into_iter()
                                    .collect(),
                                running: running_action
                                    .clone()
                                    .map(|action| ("a".to_owned(), action))
                                    .into_iter()
                                    .collect(),
                                // The last upload that failed was the pin's,
                                // or, while another artifact's runs, that
                                // artifact's.
                                failures: upload_failed
                                    .then(|| {
                                        (
                                            ("a".to_owned(), DrainAction::Upload),
                                            DrainFailure {
                                                reason: "connection reset".to_owned(),
                                                artifact: Some(
                                                    if runs == Runs::OtherUpload {
                                                        UNPINNED_ARTIFACT
                                                    } else {
                                                        FULL_ARTIFACT
                                                    }
                                                    .to_owned(),
                                                ),
                                                attempts: 1,
                                                retry_at: std::time::Instant::now(),
                                            },
                                        )
                                    })
                                    .into_iter()
                                    .collect(),
                                hold_running,
                                ..PlanInputs::default()
                            };
                            let stage = inputs.stage(&subject);
                            let planned = plan(std::slice::from_ref(&subject), &inputs);

                            let pin_uploading =
                                pin == Pin::Pending && (job_active || runs == Runs::PinUpload);
                            let retry =
                                (pin == Pin::Pending && !pin_uploading && runs == Runs::Nothing)
                                    .then(|| pin_upload("a"));
                            let held = hold_running && state == S::Started;
                            let (step, action, kind) = match runs {
                                Runs::Suspend => ("suspending", None, Some(Kind::Moving)),
                                Runs::Publish => ("publishing", None, Some(Kind::Moving)),
                                _ if vm && refused => ("refused", retry, Some(Kind::External)),
                                _ if held => ("held", retry, Some(Kind::Hold)),
                                Runs::Nothing if vm => (
                                    "suspend",
                                    Some(PlannedAction::Suspend {
                                        sandbox_id: "a".into(),
                                        from: if hold_running {
                                            SuspendFrom::Paused
                                        } else {
                                            SuspendFrom::StartedOrPaused
                                        },
                                        snapshot_bytes: MIB,
                                    }),
                                    Some(Kind::Moving),
                                ),
                                _ if vm => ("uploading", None, Some(Kind::Moving)),
                                _ if pin == Pin::Pending => {
                                    ("uploading", retry, Some(Kind::Moving))
                                }
                                _ if state == S::Suspended && pin == Pin::Durable => {
                                    ("evacuated", None, None)
                                }
                                Runs::Nothing if state == S::Suspended => (
                                    "publish",
                                    Some(PlannedAction::PublishSnapshot {
                                        sandbox_id: "a".into(),
                                    }),
                                    Some(Kind::Moving),
                                ),
                                _ if state == S::Suspended => {
                                    ("uploading", None, Some(Kind::Moving))
                                }
                                _ => ("finished", None, None),
                            };
                            let case = format!(
                                "{state:?} pin={pin:?} runs={runs:?} job_active={job_active} \
                                 hold_running={hold_running} refused={refused} \
                                 upload_failed={upload_failed}"
                            );
                            assert_eq!(step_name(&stage.step), step, "{case}: {stage:?}");
                            assert_eq!(
                                stage.holds_slot(),
                                matches!(runs, Runs::Suspend | Runs::Publish) || pin_uploading,
                                "{case}: holds a slot"
                            );
                            assert_eq!(
                                stage.reserved_bytes(),
                                if runs == Runs::Suspend { MIB } else { 0 },
                                "{case}: reserved"
                            );
                            assert_eq!(
                                planned.actions,
                                action.into_iter().collect::<Vec<_>>(),
                                "{case}: actions"
                            );
                            assert_eq!(
                                planned
                                    .pending
                                    .iter()
                                    .map(|wait| wait.wait.kind())
                                    .collect::<Vec<_>>(),
                                kind.into_iter().collect::<Vec<_>>(),
                                "{case}: {:?}",
                                planned.pending
                            );
                            assert_eq!(
                                !planned.evacuated.is_empty(),
                                step == "evacuated",
                                "{case}: evacuated"
                            );
                            // A held or refused entry says when its pin's
                            // upload holds a window slot, and a held one how
                            // the pin's last upload failed, never another
                            // artifact's.
                            let slot = pin_uploading.then_some(PIN_SLOT_NOTE);
                            if step == "refused" {
                                assert_eq!(
                                    planned.pending[0].reason,
                                    Some(
                                        ["can't be made durable"]
                                            .into_iter()
                                            .chain(slot)
                                            .collect::<Vec<_>>()
                                            .join("; ")
                                    ),
                                    "{case}: the refusal is the reason"
                                );
                            }
                            if step == "held" {
                                let failure = (pin == Pin::Pending
                                    && upload_failed
                                    && runs != Runs::OtherUpload)
                                    .then_some("the last upload failed: connection reset");
                                let notes: Vec<_> = slot.into_iter().chain(failure).collect();
                                assert_eq!(
                                    planned.pending[0].reason,
                                    (!notes.is_empty()).then(|| notes.join("; ")),
                                    "{case}: a held entry's reason"
                                );
                            }
                        }
                    }
                }
            }
        }
    }
}

/// An upload of `artifact_id` as it runs.
fn runs_upload_of(artifact_id: &str) -> RunningAction {
    RunningAction::Upload {
        artifact_id: artifact_id.to_owned(),
    }
}

/// A suspended row pinning [`FULL_ARTIFACT`].
fn pinned_suspended(id: &str) -> DrainRow {
    DrainRow {
        pin: Some((FULL_ARTIFACT.into(), ArtifactKind::Full)),
        ..row(id, SandboxState::Suspended)
    }
}

/// A sandbox whose pin the drain's own upload action is uploading holds its
/// window slot as one whose upload job is active does: a full window starts
/// no other sandbox's suspend beside it.
#[test]
fn a_running_pin_upload_holds_its_window_slot() {
    let rows = [pinned_suspended("u"), row("s", SandboxState::Started)];
    let planned = plan(
        &rows,
        &PlanInputs {
            window: 1,
            pending_backups: pending("u", FULL_ARTIFACT),
            running: BTreeMap::from([("u".to_owned(), runs_upload_of(FULL_ARTIFACT))]),
            ..PlanInputs::default()
        },
    );
    assert!(planned.actions.is_empty(), "{planned:?}");
    assert_eq!(waits(&planned), expect(&[("u", "upload"), ("s", "queued")]));
}

/// The retry of a pin's upload, once its job has ended, needs a window slot
/// like any other windowed work: it waits, queued, while the window is
/// full, and starts once it has room.
#[test]
fn a_pin_upload_retry_waits_for_a_window_slot() {
    let rows = [pinned_suspended("u"), row("r", SandboxState::Started)];
    let inputs = |window: usize| PlanInputs {
        window,
        pending_backups: pending("u", FULL_ARTIFACT),
        running: running(&[("r", DrainAction::Suspend)]),
        ..PlanInputs::default()
    };
    let full = plan(&rows, &inputs(1));
    assert!(full.actions.is_empty(), "{full:?}");
    assert_eq!(waits(&full), expect(&[("r", "suspend"), ("u", "queued")]));
    assert_eq!(
        full.pending[1].reason(),
        "the drain's upload, waiting for a window slot"
    );

    let roomy = plan(&rows, &inputs(2));
    assert_eq!(roomy.actions, [pin_upload("u")]);
    assert_eq!(waits(&roomy), expect(&[("r", "suspend"), ("u", "upload")]));
}

/// Work whose last attempt failed fast, holding no slot by the next pass,
/// waits, once its retry backoff has passed, behind its tier's work with no
/// failure recorded rather than taking
/// the one free slot again on every pass: a pin's upload whose enqueue fails
/// behind a snapshot's publication, a paused VM whose suspend fails behind
/// another paused VM. Ties among the failed go by sandbox id, and a failed
/// VM still starts before the work that holds no VM.
#[test]
fn work_that_failed_fast_waits_behind_its_tier_for_the_last_slot() {
    let publish = |id: &str| PlannedAction::PublishSnapshot {
        sandbox_id: id.into(),
    };
    let cases = [
        (
            vec![pinned_suspended("a"), row("b", SandboxState::Suspended)],
            pending("a", FULL_ARTIFACT),
            vec![pin_upload("a"), publish("b")],
        ),
        (
            vec![
                row("p1", SandboxState::Paused),
                row("p2", SandboxState::Paused),
                row("c", SandboxState::Suspended),
            ],
            BTreeMap::new(),
            vec![suspend("p1"), suspend("p2"), suspend("p1")],
        ),
    ];
    for (rows, pending_backups, passes) in cases {
        let generation = 7;
        let actions = DrainActions::default();
        for (pass, admitted) in passes.into_iter().enumerate() {
            let planned = plan(
                &rows,
                &PlanInputs {
                    window: 1,
                    pending_backups: pending_backups.clone(),
                    failures: actions.failures(generation),
                    now: actions.now(),
                    ..PlanInputs::default()
                },
            );
            assert_eq!(
                planned.actions,
                std::slice::from_ref(&admitted),
                "pass {pass}"
            );
            // It fails at once, leaving nothing that holds a slot by the
            // next pass.
            let id = admitted.target().0;
            assert!(actions.start(id, admitted.running()));
            actions.finish(generation, id, Some("refused at once".into()));
            actions.advance(super::actions::DRAIN_RETRY_BACKOFF_BASE);
        }
    }
}

/// The pass starts one action per sandbox, its VM's suspend or its
/// snapshot's publication ahead of the upload of another of its artifacts
/// (a named snapshot here), so the suspend the window admits starts and an
/// upload that keeps failing can't hold it back. The other upload is still
/// pending, and starts once nothing ahead of it is admitted: here, behind a
/// window the running suspend fills, which those uploads don't wait for.
#[test]
fn a_sandboxs_admitted_suspend_or_publication_starts_before_its_other_uploads() {
    const NAMED_TOO: &str = "01939e3e-9006-7000-8000-000000000001";
    let rows = [
        row("p", SandboxState::Paused),
        row("d", SandboxState::Suspended),
        row("r", SandboxState::Started),
    ];
    let named = |id: &str, artifact: &str| {
        (
            id.to_owned(),
            vec![(artifact.to_owned(), ArtifactKind::Full)],
        )
    };
    let upload = |id: &str, artifact: &str| PlannedAction::Upload {
        sandbox_id: id.into(),
        artifact_id: artifact.into(),
        kind: ArtifactKind::Full,
    };
    let inputs = |window: usize| PlanInputs {
        window,
        local_only: LocalOnlyArtifacts::from([named("p", NAMED_ARTIFACT), named("d", NAMED_TOO)]),
        failures: BTreeMap::from([(
            ("p".to_owned(), DrainAction::Upload),
            DrainFailure {
                artifact: Some(NAMED_ARTIFACT.to_owned()),
                ..failed("the control plane refused it")
            },
        )]),
        running: running(&[("r", DrainAction::Suspend)]),
        ..PlanInputs::default()
    };

    let roomy = plan(&rows, &inputs(3));
    assert_eq!(
        roomy.actions,
        [
            suspend("p"),
            PlannedAction::PublishSnapshot {
                sandbox_id: "d".into()
            }
        ]
    );
    let mut entries = waits(&roomy);
    entries.sort();
    assert_eq!(
        entries,
        expect(&[
            ("d", "publish_snapshot"),
            ("d", "upload"),
            ("p", "suspend"),
            ("p", "upload"),
            ("r", "suspend"),
        ])
    );
    // The recorded failure is the named upload's own, so its wait names it.
    let named_upload = roomy
        .pending
        .iter()
        .find(|wait| wait.sandbox_id == "p" && wait.wait.label() == "upload")
        .expect("p's named upload waits");
    assert!(
        named_upload
            .reason()
            .ends_with("the last upload failed: the control plane refused it"),
        "{}",
        named_upload.reason()
    );

    let full = plan(&rows, &inputs(1));
    assert_eq!(
        full.actions,
        [upload("p", NAMED_ARTIFACT), upload("d", NAMED_TOO)]
    );
    assert!(waits(&full).contains(&("p".into(), "queued".into())));
    assert!(waits(&full).contains(&("d".into(), "queued".into())));
}

/// A started VM whose suspend the node refuses waits on what the drain
/// doesn't drive, `EXTERNAL` with the refusal as the reason, held or not, and
/// its pin without a durable copy is uploaded meanwhile: no suspend of the
/// drain's will replace it.
#[test]
fn a_refused_vm_is_external_and_still_has_its_pin_uploaded() {
    let mut refused = row("a", SandboxState::Started);
    refused.pin = Some((FULL_ARTIFACT.into(), ArtifactKind::Full));
    refused.suspend_refusal = Some("can't be made durable: no memory snapshots".into());
    for hold_running in [false, true] {
        let planned = plan(
            std::slice::from_ref(&refused),
            &PlanInputs {
                pending_backups: pending("a", FULL_ARTIFACT),
                hold_running,
                ..PlanInputs::default()
            },
        );
        let case = format!("hold_running={hold_running}");
        assert_eq!(planned.actions, [pin_upload("a")], "{case}");
        assert_eq!(waits(&planned), expect(&[("a", "refused")]), "{case}");
        assert_eq!(
            planned.pending[0].wait.kind(),
            crate::proto::DrainWait::External,
            "{case}"
        );
        assert_eq!(
            planned.pending[0].reason(),
            "the node refuses its suspend: can't be made durable: no memory snapshots",
            "{case}"
        );
    }
}

/// While holding, a paused VM whose suspend waits for cache disk room has its
/// pin's upload started meanwhile: the suspend, from `paused` only, may never
/// come. That upload holds no VM, so it waits its turn after every VM's
/// suspend: a smaller paused VM the disk has room for is suspended first,
/// however often the pin's upload has failed, and the upload starts only in
/// a slot left over. Evacuating, the suspend supersedes the pin, and nothing
/// starts for it until the disk has room.
#[test]
fn while_holding_a_suspend_waiting_for_disk_has_its_pin_uploaded_after_the_vms() {
    let mut paused = row("a", SandboxState::Paused);
    paused.pin = Some((FULL_ARTIFACT.into(), ArtifactKind::Full));
    paused.snapshot_bytes = 600 * MIB;
    let inputs = PlanInputs {
        pending_backups: pending("a", FULL_ARTIFACT),
        disk_headroom: Some(100 * MIB),
        ..PlanInputs::default()
    };
    let held = plan(std::slice::from_ref(&paused), &holding(inputs.clone()));
    assert_eq!(held.actions, [pin_upload("a")], "{held:?}");
    assert_eq!(waits(&held), expect(&[("a", "disk")]));

    let mut smaller = row("b", SandboxState::Paused);
    smaller.snapshot_bytes = 100 * MIB;
    let rows = [paused.clone(), smaller];
    let failing = |window: usize| {
        holding(PlanInputs {
            window,
            failures: BTreeMap::from([(
                ("a".to_owned(), DrainAction::Upload),
                DrainFailure {
                    reason: "the control plane refused it".to_owned(),
                    artifact: Some(FULL_ARTIFACT.to_owned()),
                    attempts: 1,
                    // Due: its retry backoff has passed.
                    retry_at: inputs.now,
                },
            )]),
            ..inputs.clone()
        })
    };
    let b_suspend = PlannedAction::Suspend {
        sandbox_id: "b".into(),
        from: SuspendFrom::Paused,
        snapshot_bytes: 100 * MIB,
    };
    let one_slot = plan(&rows, &failing(1));
    assert_eq!(
        one_slot.actions,
        std::slice::from_ref(&b_suspend),
        "{one_slot:?}"
    );
    assert_eq!(waits(&one_slot), expect(&[("a", "disk"), ("b", "suspend")]));
    let two_slots = plan(&rows, &failing(2));
    assert_eq!(
        two_slots.actions,
        [b_suspend, pin_upload("a")],
        "{two_slots:?}"
    );

    let evacuating = plan(&[paused], &inputs);
    assert!(evacuating.actions.is_empty(), "{evacuating:?}");
    assert_eq!(waits(&evacuating), expect(&[("a", "disk")]));
}

/// A sandbox is reported with the same entries on every pass, whether the
/// upload of one of its other artifacts (a named snapshot here) runs or not:
/// a held sandbox `HOLD`, a refused VM `EXTERNAL`, and one in a transition
/// the drain doesn't drive `EXTERNAL`, each beside the artifact's upload,
/// `MOVING`.
#[test]
fn a_sandboxs_entries_dont_change_while_another_artifacts_upload_runs() {
    let mut refused = row("a", SandboxState::Started);
    refused.suspend_refusal = Some("can't be made durable".into());
    for (case, subject, hold_running, own) in [
        ("held", row("a", SandboxState::Started), true, "hold"),
        ("refused", refused, false, "refused"),
        (
            "resuming",
            row("a", SandboxState::Resuming),
            false,
            "settle:resuming",
        ),
    ] {
        let planned = |running_now: BTreeMap<String, RunningAction>| {
            plan(
                std::slice::from_ref(&subject),
                &PlanInputs {
                    local_only: LocalOnlyArtifacts::from([(
                        "a".to_owned(),
                        vec![(NAMED_ARTIFACT.to_owned(), ArtifactKind::Full)],
                    )]),
                    running: running_now,
                    hold_running,
                    ..PlanInputs::default()
                },
            )
        };
        let idle = planned(BTreeMap::new());
        let uploading = planned(BTreeMap::from([(
            "a".to_owned(),
            runs_upload_of(NAMED_ARTIFACT),
        )]));
        assert_eq!(
            waits(&idle),
            expect(&[("a", own), ("a", "upload")]),
            "{case}: {idle:?}"
        );
        assert_eq!(waits(&uploading), waits(&idle), "{case}: {uploading:?}");
        assert!(uploading.actions.is_empty(), "{case}: {uploading:?}");
    }
}

/// The disk's headroom is what is available above the floor disk admission
/// keeps free, and none once admission refuses allocations.
#[test]
fn the_disk_headroom_is_what_lies_above_the_admission_floor() {
    use pplx_space_host_linux::disk::DiskStatus;
    use pplx_space_node_disk_admission::{CacheDiskAdmissionConfig, CacheDiskMeasurement};
    const GIB: u64 = 1024 * MIB;
    let config = CacheDiskAdmissionConfig {
        min_available_bytes: GIB,
        ..CacheDiskAdmissionConfig::default()
    };
    let measured = |available_bytes: u64| CacheDiskMeasurement {
        status: DiskStatus {
            total_bytes: 40 * GIB,
            free_bytes: available_bytes,
            available_bytes,
        },
        btrfs: None,
    };
    // The floor is the larger of 5 % of the disk (2 GiB) and 1 GiB.
    assert_eq!(drain_disk_headroom(config, measured(10 * GIB)), 8 * GIB);
    assert_eq!(drain_disk_headroom(config, measured(GIB)), 0);
}

/// While holding, the drain keeps a started sandbox running, reporting it
/// pending with the action `hold`, and plans every other row as it does
/// while evacuating: the paused VM is suspended, the stopped sandbox left
/// pending, the warm-pool member left to its eviction, the VM it can't
/// make durable pending with why, and the suspend already running waited
/// for. A row in a transition settles into the hold once it is started.
/// Evacuating, the same started sandbox is suspended.
#[test]
fn while_holding_the_drain_keeps_a_started_sandbox_running_and_plans_the_rest() {
    let mut member = row("member", SandboxState::Started);
    member.pool_member = true;
    let mut refused = row("refused", SandboxState::Started);
    refused.suspend_refusal = Some("can't be made durable: no memory snapshots".into());
    let rows = [
        row("held", SandboxState::Started),
        row("paused", SandboxState::Paused),
        row("stopped", SandboxState::Stopped),
        row("resuming", SandboxState::Resuming),
        row("suspending", SandboxState::Started),
        member,
        refused,
    ];
    let inputs = PlanInputs {
        running: running(&[("suspending", DrainAction::Suspend)]),
        ..PlanInputs::default()
    };
    let planned = plan(&rows, &holding(inputs.clone()));
    let pending: BTreeMap<_, _> = waits(&planned).into_iter().collect();
    assert_eq!(
        pending,
        BTreeMap::from([
            ("held".to_owned(), "hold".to_owned()),
            ("paused".to_owned(), "suspend".to_owned()),
            ("stopped".to_owned(), "stopped".to_owned()),
            ("resuming".to_owned(), "settle:resuming".to_owned()),
            ("suspending".to_owned(), "suspend".to_owned()),
            ("member".to_owned(), "warm_pool_eviction".to_owned()),
            ("refused".to_owned(), "refused".to_owned()),
        ]),
        "{planned:?}"
    );
    assert_eq!(reason_of(&planned, "held", "hold"), None);
    assert_eq!(
        planned
            .pending
            .iter()
            .find(|wait| wait.sandbox_id == "held")
            .map(DrainWait::reason)
            .as_deref(),
        Some(HOLD_REASON)
    );
    assert_eq!(
        planned.started,
        BTreeSet::from(["held", "suspending", "member", "refused"].map(str::to_owned)),
        "a started VM at the read is running, a paused one isn't"
    );
    assert_eq!(
        reason_of(&planned, "refused", "refused").as_deref(),
        Some("can't be made durable: no memory snapshots")
    );
    assert_eq!(planned.actions, [held_suspend("paused")]);
    assert!(planned.blocked.is_empty());

    let mut settled = rows.to_vec();
    settled[3].lifecycle = SandboxState::Started.into();
    let planned = plan(&settled, &holding(inputs.clone()));
    assert!(
        waits(&planned).contains(&("resuming".to_owned(), "hold".to_owned())),
        "{planned:?}"
    );
    assert!(!planned.actions.contains(&held_suspend("resuming")));

    let evacuating = plan(&rows, &inputs);
    assert!(
        evacuating.actions.contains(&suspend("held")),
        "{evacuating:?}"
    );
    assert!(
        !waits(&evacuating)
            .iter()
            .any(|(_, action)| action == "hold")
    );
}

/// A report's kind follows the planner's wait: a held sandbox is `HOLD`,
/// the drain's own work and its waits for a window slot or disk room are
/// `MOVING`, and what the drain doesn't drive is `EXTERNAL`. Each reason
/// says what the row waits for, then why when the wait alone doesn't.
#[test]
fn each_wait_reports_its_kind_and_says_what_it_waits_for() {
    use crate::proto::DrainWait as Kind;
    for (wait, kind) in [
        (Wait::Hold, Kind::Hold),
        (Wait::Work(DrainAction::Suspend), Kind::Moving),
        (Wait::Work(DrainAction::PublishSnapshot), Kind::Moving),
        (Wait::Work(DrainAction::Upload), Kind::Moving),
        (Wait::Queued(DrainAction::Suspend), Kind::Moving),
        (Wait::Disk, Kind::Moving),
        (Wait::Refused, Kind::External),
        (Wait::WarmPoolEviction, Kind::External),
        (Wait::Settle(SandboxState::Resuming.into()), Kind::External),
        (Wait::Stopped, Kind::External),
        (Wait::Recheck, Kind::External),
    ] {
        assert_eq!(wait.kind(), kind, "{wait:?}");
        let bare = DrainWait {
            sandbox_id: "a".into(),
            wait,
            reason: None,
        };
        assert!(!bare.reason().is_empty(), "{wait:?}");
        let why = DrainWait {
            reason: Some("why".into()),
            ..bare.clone()
        };
        assert_eq!(why.reason(), format!("{}: why", bare.reason()), "{wait:?}");
    }
}

/// A started sandbox the drain holds still has its pinned artifact's upload
/// finished: a pin without a durable copy is uploaded, and retried after a
/// failed attempt; an upload whose job is still active, or that the drain
/// runs, is left to it. The row is reported held throughout, one `HOLD`
/// entry whatever its upload does. Evacuating, the row is suspended
/// instead.
#[test]
fn a_held_started_sandbox_still_has_its_pending_pin_uploaded() {
    let mut held = row("held", SandboxState::Started);
    held.pin = Some((FULL_ARTIFACT.into(), ArtifactKind::Full));
    let upload = PlannedAction::Upload {
        sandbox_id: "held".into(),
        artifact_id: FULL_ARTIFACT.into(),
        kind: ArtifactKind::Full,
    };
    let inputs = PlanInputs {
        pending_backups: pending("held", FULL_ARTIFACT),
        failures: BTreeMap::from([(
            ("held".to_owned(), DrainAction::Upload),
            DrainFailure {
                reason: "connection reset".to_owned(),
                artifact: Some(FULL_ARTIFACT.to_owned()),
                attempts: 1,
                retry_at: std::time::Instant::now(),
            },
        )]),
        ..PlanInputs::default()
    };
    let planned = plan(std::slice::from_ref(&held), &holding(inputs.clone()));
    assert_eq!(planned.actions, [upload], "{planned:?}");
    assert_eq!(waits(&planned), expect(&[("held", "hold")]));
    assert_eq!(
        planned.pending[0].wait.kind(),
        crate::proto::DrainWait::Hold
    );
    assert_eq!(
        planned.pending[0].reason(),
        format!("{HOLD_REASON}: the last upload failed: connection reset")
    );
    assert!(planned.blocked.is_empty(), "{planned:?}");

    for (case, inputs) in [
        (
            "its job active",
            PlanInputs {
                active_uploads: BTreeSet::from([FULL_ARTIFACT.to_owned()]),
                ..inputs.clone()
            },
        ),
        (
            "the drain's upload of it running",
            PlanInputs {
                running: BTreeMap::from([(
                    "held".to_owned(),
                    RunningAction::Upload {
                        artifact_id: FULL_ARTIFACT.to_owned(),
                    },
                )]),
                ..inputs.clone()
            },
        ),
        ("durable", PlanInputs::default()),
    ] {
        let planned = plan(std::slice::from_ref(&held), &holding(inputs));
        assert!(planned.actions.is_empty(), "{case}: {planned:?}");
        assert_eq!(waits(&planned), expect(&[("held", "hold")]), "{case}");
    }

    // The last upload that failed was a named snapshot's, not the pin's: the
    // held entry doesn't name it.
    let named_failed = plan(
        std::slice::from_ref(&held),
        &holding(PlanInputs {
            failures: BTreeMap::from([(
                ("held".to_owned(), DrainAction::Upload),
                DrainFailure {
                    reason: "connection reset".to_owned(),
                    artifact: Some(NAMED_ARTIFACT.to_owned()),
                    attempts: 1,
                    retry_at: std::time::Instant::now(),
                },
            )]),
            ..inputs.clone()
        }),
    );
    assert_eq!(named_failed.pending[0].reason(), HOLD_REASON);

    let evacuating = plan(&[held], &inputs);
    assert_eq!(evacuating.actions, [suspend("held")], "{evacuating:?}");
}

/// The inventory's process, cache and run directory findings, and those
/// scanners' failures, block, and so does a failure that names no scanner
/// this build knows; the other scanners' findings and failures are ignored.
/// The evidence names a directory's sandbox only when the directory's name
/// is a sandbox id.
#[test]
fn the_orphan_inventory_blocks_only_on_what_can_hold_a_resident() {
    use crate::proto::{DrainFinding, DrainFindingCode as F};
    let gateway_root = "/run/gateway";
    let cached = pplx_space_sandbox_model::SandboxId::new().to_string();
    let running = pplx_space_sandbox_model::SandboxId::new().to_string();
    let page = pplx_space_node_mgr_client::proto::ListOrphanCandidatesResponse {
        orphaned_namespaces: vec!["ns-1".into()],
        orphaned_cgroups: vec!["cg-1".into()],
        orphaned_run_dirs: vec![
            format!("/run/sandboxes/{running}"),
            "/run/sandboxes/not-a-uuid".into(),
            "/run/gateway/y".into(),
        ],
        orphaned_cache_dirs: vec![format!("/cache/{cached}"), "/cache/lost+found".into()],
        orphaned_nft_rules: vec!["sveth-1".into()],
        orphaned_processes: vec!["42:sbx".into()],
        warnings: vec![
            "Nft: chain missing".into(),
            "GatewayRunDirs: No such file or directory".into(),
            "Namespaces: denied".into(),
            "Cgroups: denied".into(),
            "RunDirs: denied".into(),
            "CacheDirs: denied".into(),
            "Processes: denied".into(),
            "Volumes: denied".into(),
            "unnamed failure".into(),
        ],
        ..Default::default()
    };
    let mut findings = OrphanFindings {
        evidence: Some(Vec::new()),
        ..OrphanFindings::default()
    };
    classify_orphan_page(&page, gateway_root, &mut findings);
    let cached_detail = format!("orphan cache directory /cache/{cached}");
    let running_detail = format!("orphan run directory /run/sandboxes/{running}");
    assert_eq!(
        findings.dirs,
        [
            (cached.clone(), cached_detail.clone()),
            (
                "lost+found".to_owned(),
                "orphan cache directory /cache/lost+found".to_owned()
            ),
            (running.clone(), running_detail.clone()),
            (
                "not-a-uuid".to_owned(),
                "orphan run directory /run/sandboxes/not-a-uuid".to_owned()
            ),
        ]
    );
    let finding = |code: F, sandbox_id: Option<&str>, detail: &str| DrainFinding {
        code: code as i32,
        sandbox_id: sandbox_id.map(str::to_owned),
        detail: detail.to_owned(),
    };
    assert_eq!(
        findings.evidence.unwrap(),
        [
            finding(F::OrphanProcess, None, "untracked runtime process 42:sbx"),
            finding(F::OrphanCacheDir, Some(&cached), &cached_detail),
            finding(
                F::OrphanCacheDir,
                None,
                "orphan cache directory /cache/lost+found"
            ),
            finding(F::OrphanRunDir, Some(&running), &running_detail),
            finding(
                F::OrphanRunDir,
                None,
                "orphan run directory /run/sandboxes/not-a-uuid"
            ),
        ]
    );
    assert_eq!(
        findings.blocked,
        [
            "untracked runtime process 42:sbx",
            "orphan inventory scan failed: RunDirs: denied",
            "orphan inventory scan failed: CacheDirs: denied",
            "orphan inventory scan failed: Processes: denied",
            "orphan inventory scan failed: Volumes: denied",
            "orphan inventory scan failed: unnamed failure",
        ]
    );

    let mut clean = OrphanFindings::default();
    classify_orphan_page(&Default::default(), gateway_root, &mut clean);
    assert_eq!(clean, OrphanFindings::default());
}

/// A service on `conn` drained under `generation` by a call that says to
/// evacuate.
fn sealed_service_with(
    conn: crate::db::Connection,
    generation: u64,
) -> (SandboxManagerService, ActivationSealStatus) {
    let service = SandboxManagerService::for_test(conn);
    let first = service.begin_drain(generation, EVACUATE).unwrap();
    (service, first)
}

fn sealed_service(generation: u64) -> (SandboxManagerService, ActivationSealStatus) {
    sealed_service_with(crate::db::test_conn(), generation)
}

fn started_sandbox(conn: &crate::db::Connection) -> String {
    let id = pplx_space_sandbox_model::SandboxId::new().to_string();
    crate::service::tests::service_tests::insert_test_sandbox(conn, &id, SandboxState::Started);
    id
}

/// Whether the drain `report` describes is finished: nothing pending or
/// blocked.
fn finished(report: &DrainReport) -> bool {
    report.pending.is_empty() && report.blocked.is_empty()
}

/// Each pending entry as `(sandbox, kind, running)`, what the tests compare
/// of an entry: its reason is display text.
fn kinds(pending: &[DrainPending]) -> Vec<(String, WireWait, bool)> {
    pending
        .iter()
        .map(|entry| (entry.sandbox_id.clone(), entry.wait(), entry.running))
        .collect()
}

/// An entry as [`kinds`] gives it.
fn kind(sandbox_id: &str, wait: WireWait, running: bool) -> (String, WireWait, bool) {
    (sandbox_id.to_owned(), wait, running)
}

/// Each pending entry says whether its row is a warm-pool member: a started
/// member, left to the pool, is reported running and a pool member, and a
/// user's started sandbox, which the drain holds, running and not one.
#[tokio::test]
async fn a_pending_entry_says_whether_it_is_a_warm_pool_member() {
    let conn = crate::db::test_conn();
    let member = started_sandbox(&conn);
    crate::db::set_pool_template(&conn, &member, Some("seed")).unwrap();
    let user = started_sandbox(&conn);
    let service = SandboxManagerService::for_test(conn);
    let first = service.begin_drain(7, HOLD).unwrap();

    let report = service
        .finish_drain(7, &first, DrainScans::default(), work_of(&service))
        .await;
    let mut entries: Vec<_> = report
        .pending
        .iter()
        .map(|entry| (entry.sandbox_id.clone(), entry.running, entry.pool_member))
        .collect();
    entries.sort();
    let mut expected = vec![(member, true, true), (user, true, false)];
    expected.sort();
    assert_eq!(entries, expected, "{report:?}");
}

/// An empty node sealed under the call's generation is finished; a scan's
/// failure makes it blocked, naming no sandbox, and not finished.
#[tokio::test]
async fn an_empty_sealed_node_is_finished_unless_a_scan_failed() {
    let (service, first) = sealed_service(7);
    let done = service
        .finish_drain(7, &first, DrainScans::default(), work_of(&service))
        .await;
    assert!(finished(&done), "{done:?}");
    assert_eq!(service.activation_seal.status().sealed_generation, Some(7));

    let blocked = service
        .finish_drain(
            7,
            &first,
            DrainScans {
                blocked: vec!["can't scan the cache".into()],
                ..DrainScans::default()
            },
            work_of(&service),
        )
        .await;
    assert!(!finished(&blocked));
    assert_eq!(
        blocked.blocked,
        [DrainBlocked {
            reason: "can't scan the cache".into(),
        }]
    );
}

/// An activation admitted before the seal and still in flight at the walk's
/// first read is pending, waiting on work the drain doesn't drive, and keeps
/// the drain from finishing until it settles.
#[tokio::test]
async fn an_activation_in_flight_before_the_seal_is_pending() {
    let service = SandboxManagerService::for_test(crate::db::test_conn());
    let token = service
        .admit_vm_activation(ActivationAdmissionKind::Restore, "sbx-a")
        .await
        .unwrap();
    service.begin_drain(7, EVACUATE).unwrap();
    let first = service.activation_seal.status();
    let report = service
        .finish_drain(7, &first, DrainScans::default(), work_of(&service))
        .await;
    assert!(!finished(&report));
    assert_eq!(
        kinds(&report.pending),
        [kind("sbx-a", WireWait::External, false)]
    );

    drop(token);
    let first = service.activation_seal.status();
    assert!(finished(
        &service
            .finish_drain(7, &first, DrainScans::default(), work_of(&service))
            .await
    ));
}

/// A seal that didn't hold under the call's generation from the walk's first
/// read to its end proves nothing, and the report says so: it is blocked,
/// naming both reads. One call runs at a time, so only something outside a
/// call, here the seal itself, can unseal the node during one.
#[tokio::test]
async fn a_seal_that_did_not_hold_for_the_whole_call_blocks() {
    let (service, first) = sealed_service(7);
    service.activation_seal.unseal(&service.db, 7).unwrap();
    let report = service
        .finish_drain(7, &first, DrainScans::default(), work_of(&service))
        .await;
    assert!(!finished(&report), "{report:?}");
    assert_eq!(report.blocked.len(), 1, "{report:?}");
    let first = service.activation_seal.status();
    assert!(!finished(
        &service
            .finish_drain(7, &first, DrainScans::default(), work_of(&service))
            .await
    ));
}

/// Every condition under which the node isn't finished is an entry of the
/// report: a seal that didn't hold for the whole call, an activation in
/// flight at the walk's first read, a row that may hold a VM, an artifact
/// without a durable copy, a scan of the rows or one outside them that
/// failed. With none of them, nothing is pending or blocked.
#[tokio::test]
async fn the_report_has_an_entry_for_every_reason_the_node_isnt_finished() {
    let conn = crate::db::test_conn();
    let started = started_sandbox(&conn);
    let (service, sealed) = sealed_service_with(conn, 7);
    let report = async |first: &ActivationSealStatus, scans: DrainScans| {
        service
            .finish_drain(7, first, scans, work_of(&service))
            .await
    };
    // A started VM, held: pending, and running.
    service.drain_actions.stop_evacuating();
    let held = report(&sealed, DrainScans::default()).await;
    assert_eq!(kinds(&held.pending), [kind(&started, WireWait::Hold, true)]);
    assert!(held.blocked.is_empty());
    // The sandbox is deleted: Delete admission, then its completion.
    delete_sandbox(&service.db.lock().unwrap(), &started);
    assert!(finished(&report(&sealed, DrainScans::default()).await));

    // An activation in flight at the first read.
    let refused = service
        .write_gate
        .check_activation(ActivationAdmissionKind::Cold, "sbx-a");
    assert!(refused.is_err(), "a sealed node admits no activation");
    let in_flight = ActivationSealStatus {
        in_flight: vec!["sbx-a".into()],
        ..sealed.clone()
    };
    assert!(
        !report(&in_flight, DrainScans::default())
            .await
            .pending
            .is_empty()
    );

    // A scan outside the rows that failed.
    let scanned = report(
        &sealed,
        DrainScans {
            blocked: vec!["orphan inventory failed".into()],
            ..DrainScans::default()
        },
    )
    .await;
    assert!(!scanned.blocked.is_empty());

    // An artifact without a durable copy.
    insert_named_artifact(
        &service.db.lock().unwrap(),
        "sbx-a",
        NAMED_ARTIFACT,
        "kept",
        "/tmp/a",
        false,
    );
    assert!(
        !report(&sealed, DrainScans::default())
            .await
            .blocked
            .is_empty()
    );
    assert_eq!(
        crate::db::local_artifact_leases::delete_orphan_artifact_row(
            &service.db.lock().unwrap(),
            NAMED_ARTIFACT
        )
        .unwrap(),
        1
    );

    // A scan of the rows that failed.
    service
        .db
        .lock()
        .unwrap()
        .execute_batch("ALTER TABLE sandboxes RENAME TO sandboxes_hidden")
        .unwrap();
    assert!(
        !report(&sealed, DrainScans::default())
            .await
            .blocked
            .is_empty()
    );
    service
        .db
        .lock()
        .unwrap()
        .execute_batch("ALTER TABLE sandboxes_hidden RENAME TO sandboxes")
        .unwrap();

    // A seal that didn't hold for the whole call.
    let unsealed = ActivationSealStatus {
        sealed_generation: None,
        ..sealed.clone()
    };
    assert!(
        !report(&unsealed, DrainScans::default())
            .await
            .blocked
            .is_empty()
    );

    assert!(finished(&report(&sealed, DrainScans::default()).await));
}

/// A suspended sandbox whose pinned snapshot is durable is evacuated with
/// it, read from its row alone, whatever suspended it; the report and the
/// seal survive a restart of the service. A directory node-manager names
/// that no row accounts for blocks the node, naming no sandbox.
#[tokio::test]
async fn a_suspended_sandbox_is_reported_from_its_row_across_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("manager.sqlite");
    crate::db::create_test_schema_on_disk(&path);
    let conn = crate::db::Connection::open_at(&path).unwrap();
    insert_suspended_row(&conn, "sbx-a", FULL_ARTIFACT, true);

    let (service, first) = sealed_service_with(conn, 7);
    let report = service
        .finish_drain(7, &first, DrainScans::default(), work_of(&service))
        .await;
    let expected = [DrainEvacuated {
        sandbox_id: "sbx-a".into(),
        artifact_kind: crate::proto::ArtifactKind::Full as i32,
        artifact_id: FULL_ARTIFACT.into(),
    }];
    assert_eq!(report.evacuated, expected);
    assert!(finished(&report), "{report:?}");

    // node-manager knows only its slots, so it names the suspended row's
    // cache directory a candidate; the row accounts for it. A directory with
    // no row blocks.
    let report = service
        .finish_drain(
            7,
            &first,
            DrainScans {
                orphan_dirs: vec![
                    ("sbx-a".into(), "orphan cache directory /cache/sbx-a".into()),
                    (
                        "sbx-gone".into(),
                        "orphan cache directory /cache/sbx-gone".into(),
                    ),
                ],
                ..DrainScans::default()
            },
            work_of(&service),
        )
        .await;
    assert!(!finished(&report));
    assert_eq!(
        report.blocked,
        [DrainBlocked {
            reason: "orphan cache directory /cache/sbx-gone".into(),
        }]
    );
    drop(service);

    let mut restarted =
        SandboxManagerService::for_test(crate::db::Connection::open_at(&path).unwrap());
    let first = restarted.activation_seal.status();
    assert_eq!(
        first.sealed_generation,
        Some(7),
        "the seal survives the restart"
    );
    let report = restarted
        .finish_drain(7, &first, DrainScans::default(), work_of(&restarted))
        .await;
    assert_eq!(report.evacuated, expected);

    // This durable row has no disposal provenance. Once declined, both
    // the ordinary evacuation and its subsequent confirmation must agree.
    restarted.drain_retain_paused_capture = true;
    restarted.begin_drain(7, true).unwrap();
    restarted.drain_actions.set_cleanup_generation(Some(7));
    let pass = || restarted.finish_drain(7, &first, DrainScans::default(), work_of(&restarted));
    assert!(!finished(&pass().await));
    restarted.drain_actions.wait_idle().await;
    for _ in 0..2 {
        let report = pass().await;
        assert_eq!(report.evacuated, expected, "{report:?}");
        assert!(finished(&report));
        assert!(!crate::db::read::sealed_store_empty(&restarted.db_conn().unwrap(), 7).unwrap());
    }
}

/// A stopped sandbox is one pending entry, `EXTERNAL` and not running, with
/// the stopped reason, read from its row whatever it pins: no pin, a stop
/// disk with a durable copy, one still without, or an encrypted volume. None
/// is evacuated, the node isn't finished, and the call starts nothing.
#[tokio::test]
async fn a_stopped_sandbox_is_pending_from_its_row_whatever_it_pins() {
    const PENDING_DISK: &str = "01939e3e-9004-7000-8000-000000000001";
    let conn = crate::db::test_conn();
    for (id, uuid8, pin, encrypted) in [
        ("sbx-none", "uuid1", None, false),
        ("sbx-durable", "uuid2", Some(DISK_ARTIFACT), false),
        ("sbx-pending", "uuid3", Some(PENDING_DISK), false),
        ("sbx-encrypted", "uuid4", None, true),
    ] {
        insert_row(
            &conn,
            id,
            uuid8,
            "u",
            None,
            SandboxState::Stopped,
            encrypted,
        );
        if let Some(pin) = pin {
            let execution = crate::db::read::sandbox(&conn, id)
                .unwrap()
                .unwrap()
                .node_execution_id;
            crate::db::publish_stopped_artifact(
                &conn,
                id,
                execution,
                pin.parse().unwrap(),
                "/tmp/a",
            )
            .unwrap();
            if pin == DISK_ARTIFACT {
                crate::db::mark_local_artifact_backup_completed(&conn, pin).unwrap();
            }
        }
    }
    let (service, first) = sealed_service_with(conn, 7);
    let report = service
        .finish_drain(7, &first, DrainScans::default(), work_of(&service))
        .await;
    assert!(report.evacuated.is_empty(), "{report:?}");
    assert!(report.blocked.is_empty(), "{report:?}");
    let mut pending: Vec<_> = report
        .pending
        .iter()
        .map(|entry| {
            (
                entry.sandbox_id.as_str(),
                entry.wait(),
                entry.running,
                entry.reason.as_str(),
            )
        })
        .collect();
    pending.sort_unstable();
    let stopped = |id| {
        (
            id,
            WireWait::External,
            false,
            super::planner::STOPPED_REASON,
        )
    };
    assert_eq!(
        pending,
        [
            stopped("sbx-durable"),
            stopped("sbx-encrypted"),
            stopped("sbx-none"),
            stopped("sbx-pending"),
        ]
    );
    assert!(!finished(&report));
    // Nothing was started: no work ran, so none failed in this test
    // service, which can upload nothing.
    service.drain_actions.wait_idle().await;
    assert_eq!(service.drain_actions.failures(7), DrainFailures::new());
}

/// A suspended sandbox whose pinned full snapshot is durable, and a failed
/// one with nothing to keep, on `conn`.
fn insert_finished_rows(conn: &crate::db::Connection) {
    insert_suspended_row(conn, "sbx-a", FULL_ARTIFACT, true);
    insert_row(
        conn,
        "sbx-f",
        "uuid9",
        "u",
        None,
        SandboxState::Failed,
        false,
    );
}

/// Each row the plan finds finished, evacuated or with nothing to keep, is
/// confirmed under its artifact lock: while a writer holds a row's lock the
/// row is pending, waiting on what the drain doesn't drive, and the
/// suspended one isn't reported evacuated; once the writer lets go, both
/// are finished.
#[tokio::test]
async fn a_writer_holding_a_rows_artifact_lock_keeps_the_row_pending() {
    let conn = crate::db::test_conn();
    insert_finished_rows(&conn);
    let (service, first) = sealed_service_with(conn, 7);
    let evacuated = [DrainEvacuated {
        sandbox_id: "sbx-a".into(),
        artifact_kind: crate::proto::ArtifactKind::Full as i32,
        artifact_id: FULL_ARTIFACT.into(),
    }];
    assert_eq!(
        service
            .finish_drain(7, &first, DrainScans::default(), work_of(&service))
            .await
            .evacuated,
        evacuated
    );
    for id in ["sbx-a", "sbx-f"] {
        let writer = service
            .write_gate
            .lock_for_read(id, crate::service::write_gate::Reader::Test)
            .await;
        let report = service
            .finish_drain(7, &first, DrainScans::default(), work_of(&service))
            .await;
        assert_eq!(
            kinds(&report.pending),
            [kind(id, WireWait::External, false)],
            "{id}: {report:?}"
        );
        assert!(
            report.pending[0]
                .reason
                .contains("another writer holds its artifacts"),
            "{report:?}"
        );
        if id == "sbx-a" {
            assert!(report.evacuated.is_empty(), "{report:?}");
        }
        drop(writer);
    }
    let report = service
        .finish_drain(7, &first, DrainScans::default(), work_of(&service))
        .await;
    assert!(finished(&report), "{report:?}");
    assert_eq!(report.evacuated, evacuated);
}

/// A row that changes between the drain's read and its artifact lock is
/// demoted: read again under the lock, a suspended row that took a snapshot
/// whose backup hasn't completed, and a failed row that gained an artifact
/// without one, are pending, not finished. So is a failed row whose only
/// change is that it now needs its filesystem. An unchanged row stays finished.
#[tokio::test]
async fn a_row_changed_between_the_read_and_its_lock_is_demoted() {
    let conn = crate::db::test_conn();
    insert_finished_rows(&conn);
    let retained = insert_in_status(&conn, SandboxState::Failed.into());
    let service = SandboxManagerService::for_test(conn);
    let read = |service: &SandboxManagerService| service.read_plan_reads().unwrap();
    let unchanged = read(&service);
    let mut kept = plan(&unchanged.rows, &unchanged.inputs);
    service
        .confirm_finished_rows(&mut kept, &unchanged.rows, &unchanged.inputs)
        .await;
    assert!(kept.pending.is_empty(), "{kept:?}");
    assert_eq!(kept.evacuated.len(), 1, "{kept:?}");

    let stale = read(&service);
    let mut demoted = plan(&stale.rows, &stale.inputs);
    {
        let db = service.db.lock().unwrap();
        crate::db::test_fixtures::other_release::failed_after_suspend_publication_failure(
            &db, &retained,
        );
        let late = pplx_space_snapshot_model::LocalArtifactId::new().to_string();
        insert_named_artifact(&db, "sbx-a", &late, "late-a", "/tmp/a-late", false);
        insert_named_artifact(&db, "sbx-f", NAMED_ARTIFACT, "late", "/tmp/f", false);
    }
    service
        .confirm_finished_rows(&mut demoted, &stale.rows, &stale.inputs)
        .await;
    let mut pending: Vec<_> = demoted
        .pending
        .iter()
        .map(|wait| (wait.sandbox_id.as_str(), wait.wait.label(), wait.reason()))
        .collect();
    pending.sort();
    let why = "checked again on the next call: its row changed while the drain read it";
    assert_eq!(
        pending,
        [
            (retained.as_str(), "recheck".to_owned(), why.to_owned()),
            ("sbx-a", "recheck".to_owned(), why.to_owned()),
            ("sbx-f", "recheck".to_owned(), why.to_owned()),
        ]
    );
    assert!(demoted.evacuated.is_empty(), "{demoted:?}");
}

/// `artifact`, a full named snapshot of `sandbox_id` at `local_path`, whose
/// backup completed when `backed_up`.
fn insert_named_artifact(
    conn: &crate::db::Connection,
    sandbox_id: &str,
    artifact: &str,
    name: &str,
    local_path: &str,
    backed_up: bool,
) {
    crate::db::publish_named_local_artifact(
        conn,
        sandbox_id,
        artifact.parse().unwrap(),
        pplx_space_snapshot_model::ArtifactKind::Full,
        &name.parse().unwrap(),
        local_path,
    )
    .unwrap();
    if backed_up {
        crate::db::mark_local_artifact_backup_completed(conn, artifact).unwrap();
    }
}

/// A suspended sandbox whose current snapshot is durable still holds the
/// drain open while it keeps a named snapshot without a durable copy: the
/// drain finishes that upload and is finished once it is durable. A named
/// snapshot already durable, or one a delete has reserved, holds nothing.
#[tokio::test]
async fn a_local_only_named_snapshot_is_pending_until_it_is_durable() {
    let conn = crate::db::test_conn();
    insert_suspended_row(&conn, "sbx-a", FULL_ARTIFACT, true);
    insert_named_artifact(&conn, "sbx-a", NAMED_ARTIFACT, "kept", "/tmp/a", false);
    insert_named_artifact(
        &conn,
        "sbx-a",
        "01939e3e-9004-7000-8000-000000000001",
        "durable",
        "/tmp/a",
        true,
    );
    insert_named_artifact(
        &conn,
        "sbx-a",
        "01939e3e-9005-7000-8000-000000000001",
        "going",
        "/tmp/a",
        false,
    );
    assert_eq!(
        crate::db::local_artifact_leases::mark_artifact_deleting(
            &conn,
            "01939e3e-9005-7000-8000-000000000001"
        )
        .unwrap(),
        1
    );
    let (service, first) = sealed_service_with(conn, 7);

    let report = service
        .finish_drain(7, &first, DrainScans::default(), work_of(&service))
        .await;
    assert!(!finished(&report), "{report:?}");
    assert_eq!(
        kinds(&report.pending),
        [kind("sbx-a", WireWait::Moving, false)]
    );
    assert_eq!(report.evacuated.len(), 1, "{report:?}");

    crate::db::mark_local_artifact_backup_completed(&service.db.lock().unwrap(), NAMED_ARTIFACT)
        .unwrap();
    service.drain_actions.wait_idle().await;
    let report = service
        .finish_drain(7, &first, DrainScans::default(), work_of(&service))
        .await;
    assert!(finished(&report), "{report:?}");
}

/// The row accounts for the cache directory, not a snapshot written before
/// its publication failed. A durable pin doesn't cover that snapshot either.
#[rstest::rstest]
#[case::unregistered(SandboxState::Suspended, false)]
#[case::unreadable(SandboxState::Suspended, true)]
#[case::running(SandboxState::Started, false)]
#[tokio::test]
async fn a_tracked_cache_must_account_for_its_snapshots(
    #[case] state: SandboxState,
    #[case] unreadable: bool,
) {
    use crate::proto::DrainPendingReason;
    use pplx_space_node_mgr_client::proto::ListOrphanCandidatesResponse as Page;
    use pplx_space_rpc_contracts::drain_node_signals::*;

    let conn = crate::db::test_conn();
    let id = pplx_space_sandbox_model::SandboxId::new().to_string();
    if state == SandboxState::Started {
        insert_encrypted_sandbox(&conn, &id, state);
    } else {
        insert_suspended_row(&conn, &id, FULL_ARTIFACT, true);
    }
    let dir = tempfile::tempdir().unwrap();
    let inventory = orphan_inventory(Page {
        orphaned_cache_dirs: vec![format!("/cache/{id}")],
        complete: true,
        orphan_inventory_coverage: Some(valid_orphan_coverage()),
        ..Page::default()
    });
    let mut options = SandboxManagerServiceOptions::for_test_in(dir.path());
    options.node_manager = inventory.connector();
    let service = SandboxManagerService::new_with_options(conn, options);
    let snapshots = service.cache_root().join(&id).join("snapshots");
    let name = "f-manual-20260101T000000Z";
    let snapshot = snapshots.join(name);
    if unreadable {
        std::fs::create_dir_all(snapshots.parent().unwrap()).unwrap();
        std::fs::write(&snapshots, b"not a directory").unwrap();
    } else {
        std::fs::create_dir_all(&snapshot).unwrap();
        for file in ["memory", "vmstate"] {
            std::fs::write(snapshot.join(file), b"state").unwrap();
        }
    }

    let preview = service
        .preview_drain_node_with_work(
            full_preview_request(),
            std::future::ready(work_of(&service)),
            std::future::ready(Ok(None)),
        )
        .await;
    if state == SandboxState::Started {
        // Full evidence sees the exception before the suspend. Neither the
        // cheap preview nor the live pass inventories this moving row yet.
        let full = preview.unwrap().into_inner().report.unwrap();
        assert!(
            full.pending.iter().any(|entry| {
                entry.sandbox_id == id && entry.reason_code() == DrainPendingReason::RecheckRequired
            }),
            "{full:?}"
        );
        let live = preview_then_drain(&service, DrainScans::default()).await;
        assert_eq!(kinds(&live.pending), [kind(&id, WireWait::Moving, true)]);
        assert_eq!(live.pending[0].reason_code(), DrainPendingReason::DrainWork);
        return;
    }
    let drain = |generation| service.drain_node(drain_request(generation, EVACUATE));
    let report = drained(drain(7).await.unwrap(), 7);
    assert_eq!(
        kinds(&report.pending),
        [kind(&id, WireWait::External, false)],
        "{report:?}; {preview:?}"
    );
    assert_eq!(
        report.pending[0].reason_code(),
        DrainPendingReason::RecheckRequired
    );
    assert!(report.evacuated.is_empty() && report.blocked.is_empty());
    if unreadable {
        let error = preview.unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert_eq!(
            error
                .metadata()
                .get(PREVIEW_EVIDENCE_ERROR_METADATA)
                .unwrap(),
            PREVIEW_NODE_READ_FAILED
        );
    } else {
        let preview = preview.unwrap().into_inner();
        assert!(preview.full_evidence.unwrap().findings.is_empty());
        assert_eq!(preview.report.unwrap(), report);
        // Adoption by name needs an unsealed node for a row without a VM.
        service.cancel_drain(7).unwrap();
        insert_named_artifact(
            &service.db.lock().unwrap(),
            &id,
            NAMED_ARTIFACT,
            name,
            snapshot.to_str().unwrap(),
            true,
        );
        let confirmed = drained(drain(8).await.unwrap(), 8);
        assert!(
            finished(&confirmed) && confirmed.evacuated.len() == 1,
            "{confirmed:?}"
        );
    }
}

/// Failures are kept under the generation they happened in: a later drain
/// starts from none, and a failure of an action an earlier generation started
/// isn't kept for the new one.
#[test]
fn a_new_generation_forgets_the_old_failures() {
    let actions = DrainActions::default();
    assert!(actions.failures(7).is_empty());
    assert!(actions.start("a", runs(DrainAction::Upload)));
    actions.finish(7, "a", Some("no space".into()));
    let recorded = actions.failures(7);
    assert_eq!(
        recorded,
        BTreeMap::from([(
            ("a".to_owned(), DrainAction::Upload),
            DrainFailure {
                reason: "no space".to_owned(),
                artifact: Some(UNPINNED_ARTIFACT.to_owned()),
                attempts: 1,
                retry_at: recorded[&("a".to_owned(), DrainAction::Upload)].retry_at,
            }
        )])
    );
    assert!(actions.start("a", runs(DrainAction::Upload)));
    assert!(
        actions.failures(8).is_empty(),
        "a new generation forgets the old failures"
    );
    actions.finish(7, "a", Some("late".into()));
    assert!(
        actions.failures(8).is_empty(),
        "the old generation's action isn't kept"
    );
}

fn service_with_node_manager(
    conn: crate::db::Connection,
    node_manager: &crate::node_manager_transport::fake::ServedNodeManager,
) -> SandboxManagerService {
    SandboxManagerService::new_with_options(
        conn,
        crate::service::SandboxManagerServiceOptions {
            node_manager: node_manager.connector(),
            ..crate::service::SandboxManagerServiceOptions::for_test()
        },
    )
}

pub(super) fn complete_inventory_page() -> ListOrphanCandidatesResponse {
    ListOrphanCandidatesResponse {
        complete: true,
        ..Default::default()
    }
}

fn orphan_inventory(
    page: ListOrphanCandidatesResponse,
) -> crate::node_manager_transport::fake::ServedNodeManager {
    crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary(
            "ListOrphanCandidates",
            move |_: pplx_space_node_mgr_client::proto::ListOrphanCandidatesRequest| {
                Ok(page.clone())
            },
        )
        .serve()
}

/// A hold of `seconds`.
/// A drain call that suspends running sandboxes too.
const EVACUATE: bool = true;
/// A drain call that keeps running sandboxes running.
const HOLD: bool = false;

fn drain_request(generation: u64, evacuate: bool) -> Request<DrainNodeRequest> {
    crate::service::activation_support::internal_request(DrainNodeRequest {
        generation,
        op: Some(Op::Drain(Drain {
            evacuate,
            worker_id: None,
        })),
    })
}

fn cancel_request(generation: u64) -> Request<DrainNodeRequest> {
    crate::service::activation_support::internal_request(DrainNodeRequest {
        generation,
        op: Some(Op::Cancel(Cancel {})),
    })
}

/// The report of a drain call's answer, which names its `generation`.
#[track_caller]
fn drained(response: Response<DrainNodeResponse>, generation: u64) -> DrainReport {
    let response = response.into_inner();
    assert_eq!(response.generation, generation, "{response:?}");
    match response.result {
        Some(DrainResult::Drain(report)) => report,
        other => panic!("not a drain's answer: {other:?}"),
    }
}

/// The tombstone a cancel's answer names, which must say it is a cancel's.
#[track_caller]
fn cancelled(response: Response<DrainNodeResponse>) -> u64 {
    let response = response.into_inner();
    assert_eq!(
        response.result,
        Some(DrainResult::Cancel(crate::proto::CancelResult {})),
        "{response:?}"
    );
    response.generation
}

/// The whole call, through node-manager's inventory: an earlier warning can
/// explain an incomplete last page, but neither a required scanner failure
/// nor a late finding can be lost. A cancel unseals the node.
#[tokio::test]
async fn drain_node_seals_reads_the_inventory_and_reports() {
    use pplx_space_node_mgr_client::proto::{
        ListOrphanCandidatesRequest as Q, ListOrphanCandidatesResponse as P,
    };
    for (warning, last, blocker) in [
        ("GatewayRunDirs: denied", P::default(), None),
        (
            "CacheDirs: denied",
            P::default(),
            Some("orphan inventory scan failed: CacheDirs: denied"),
        ),
        (
            "GatewayRunDirs: denied",
            P {
                orphaned_processes: vec!["42:unknown".into()],
                ..P::default()
            },
            Some("untracked runtime process 42:unknown"),
        ),
    ] {
        let inventory = crate::node_manager_transport::fake::FakeNodeManager::default()
            .unary("ListOrphanCandidates", move |q: Q| {
                Ok(match q.page_token.as_str() {
                    "" => P {
                        warnings: vec![warning.into()],
                        next_page_token: "middle".into(),
                        ..P::default()
                    },
                    "middle" => P {
                        next_page_token: "last".into(),
                        ..P::default()
                    },
                    "last" => last.clone(),
                    token => panic!("unexpected token {token}"),
                })
            })
            .serve();
        let service = service_with_node_manager(crate::db::test_conn(), &inventory);
        let report = drained(
            service
                .drain_node(drain_request(7, EVACUATE))
                .await
                .unwrap(),
            7,
        );
        assert_eq!(inventory.calls().len(), 3, "{warning}");
        assert_eq!(finished(&report), blocker.is_none(), "{report:?}");
        assert_eq!(
            report
                .blocked
                .iter()
                .map(|b| b.reason.as_str())
                .collect::<Vec<_>>(),
            blocker.as_slice()
        );
    }

    let leftovers = orphan_inventory(P {
        orphaned_run_dirs: vec!["/run/sandboxes/sbx-gone".into()],
        warnings: vec!["RunDirs: permission denied".into()],
        ..Default::default()
    });
    let service = service_with_node_manager(crate::db::test_conn(), &leftovers);
    let report = drained(
        service
            .drain_node(drain_request(7, EVACUATE))
            .await
            .unwrap(),
        7,
    );
    assert!(!finished(&report));
    assert_eq!(
        report.blocked,
        [
            DrainBlocked {
                reason: "orphan inventory scan failed: RunDirs: permission denied".into(),
            },
            DrainBlocked {
                reason: "orphan run directory /run/sandboxes/sbx-gone".into(),
            },
        ]
    );

    let cancelled = cancelled(service.drain_node(cancel_request(7)).await.unwrap());
    assert_eq!(cancelled, 7, "the cancel answers its tombstone");
    assert_eq!(service.activation_seal.status().sealed_generation, None);
    assert_eq!(
        service
            .drain_node(drain_request(7, EVACUATE))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition,
        "a cancelled generation never seals again"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn sealed_empty_needs_a_bound_worker_and_an_owner_free_walk_on_every_page() {
    use pplx_space_node_mgr_client::proto::{
        ListOrphanCandidatesRequest as Q, ListOrphanCandidatesResponse as P,
    };
    let worker = pplx_space_accounts::NodeId::new();
    for (owners_clear, residue, expected) in [
        (true, false, true),
        (false, false, false),
        (true, true, false),
    ] {
        let inventory = crate::node_manager_transport::fake::FakeNodeManager::default()
            .unary("ListOrphanCandidates", move |q: Q| {
                Ok(if q.page_token.is_empty() {
                    P {
                        next_page_token: "last".into(),
                        no_sandbox_owners: owners_clear,
                        orphaned_cgroups: if residue {
                            vec!["unknown".into()]
                        } else {
                            vec![]
                        },
                        ..P::default()
                    }
                } else {
                    P {
                        complete: true,
                        no_sandbox_owners: true,
                        orphan_inventory_coverage: Some(valid_orphan_coverage()),
                        ..P::default()
                    }
                })
            })
            .serve();
        let mut service = service_with_node_manager(crate::db::test_conn(), &inventory);
        service.local_node_id = Some(worker);
        service.node_managed_by = Some(pplx_space_node_model::NodeManagedBy::Kubernetes);
        let legacy = service
            .drain_node(drain_request(7, EVACUATE))
            .await
            .unwrap()
            .into_inner();
        assert!(legacy.sealed_empty.is_none());
        let mut request = drain_request(7, EVACUATE);
        let Some(Op::Drain(op)) = request.get_mut().op.as_mut() else {
            unreachable!()
        };
        op.worker_id = Some(worker.to_string());
        let response = service.drain_node(request).await.unwrap().into_inner();
        assert_eq!(response.sealed_empty.is_some(), expected);
        if let Some(empty) = response.sealed_empty {
            assert_eq!(empty.worker_id, worker.to_string());
            assert!(!empty.boot_id.parse::<uuid::Uuid>().unwrap().is_nil());
            assert!(empty.completed_disposals.is_empty());
        }
        assert!(
            service
                .drain_node(cancel_request(7))
                .await
                .unwrap()
                .into_inner()
                .sealed_empty
                .is_none()
        );
    }
}

/// A node-manager whose inventory never answers costs the call its deadline,
/// not the control plane's timeout, and blocks the drain.
#[tokio::test(start_paused = true)]
async fn an_inventory_that_never_answers_blocks_within_the_deadline() {
    let stalled = crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary_async(
            "ListOrphanCandidates",
            |_: pplx_space_node_mgr_client::proto::ListOrphanCandidatesRequest| {
                std::future::pending::<
                    Result<pplx_space_node_mgr_client::proto::ListOrphanCandidatesResponse, Status>,
                >()
            },
        )
        .serve();
    let service = service_with_node_manager(crate::db::test_conn(), &stalled);
    let started = tokio::time::Instant::now();
    let report = drained(
        service
            .drain_node(drain_request(7, EVACUATE))
            .await
            .unwrap(),
        7,
    );
    assert!(started.elapsed() < ORPHAN_INVENTORY_DEADLINE + Duration::from_secs(1));
    assert!(!finished(&report));
    assert_eq!(
        report
            .blocked
            .iter()
            .map(|entry| entry.reason.as_str())
            .collect::<Vec<_>>(),
        ["orphan inventory didn't finish within 20s"]
    );
}

/// Only root and node-api, which relays the control plane's drain, may
/// drain the node; node-ctl, which may read sandbox state, may not.
#[tokio::test]
async fn only_root_and_node_api_drain_the_node() {
    let clean = orphan_inventory(complete_inventory_page());
    let service = service_with_node_manager(crate::db::test_conn(), &clean);
    let request = DrainNodeRequest {
        generation: 7,
        op: Some(Op::Drain(Drain {
            evacuate: true,
            worker_id: None,
        })),
    };
    let refused = service
        .drain_node(crate::service::tests::service_tests::node_ctl_request(
            request.clone(),
        ))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::PermissionDenied);
    assert_eq!(
        service.activation_seal.status().sealed_generation,
        None,
        "a refused call seals nothing"
    );
    let relayed = service
        .drain_node(
            crate::service::tests::service_tests::node_api_trusted_lifecycle_request(request),
        )
        .await
        .unwrap();
    drained(relayed, 7);
    drained(
        service
            .drain_node(drain_request(7, EVACUATE))
            .await
            .unwrap(),
        7,
    );
}

/// A node sealed under one drain's generation refuses a call under another,
/// later or earlier, with both generations named, and keeps its seal and
/// that drain's evacuating: no drain takes over another's.
#[tokio::test]
async fn a_drain_call_under_another_generation_is_refused() {
    let clean = orphan_inventory(complete_inventory_page());
    let service = service_with_node_manager(crate::db::test_conn(), &clean);
    drained(
        service
            .drain_node(drain_request(7, EVACUATE))
            .await
            .unwrap(),
        7,
    );
    for other in [6, 8] {
        let refused = service
            .drain_node(drain_request(other, HOLD))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{other}");
        for generation in [7, other] {
            assert!(
                refused
                    .message()
                    .contains(&format!("generation {generation}")),
                "{refused:?}"
            );
        }
        assert_eq!(service.activation_seal.status().sealed_generation, Some(7));
        assert!(service.drain_actions.evacuating(7), "{other}");
    }
}

/// A node-manager whose orphan inventory answers only once `release` is
/// notified, and the number of inventory pages asked so far.
fn gated_inventory() -> (
    crate::node_manager_transport::fake::ServedNodeManager,
    std::sync::Arc<tokio::sync::Semaphore>,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
) {
    let release = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    let asked = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let served = crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary_async("ListOrphanCandidates", {
            let release = std::sync::Arc::clone(&release);
            let asked = std::sync::Arc::clone(&asked);
            move |_: pplx_space_node_mgr_client::proto::ListOrphanCandidatesRequest| {
                let release = std::sync::Arc::clone(&release);
                asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async move {
                    release.acquire().await.unwrap().forget();
                    Ok(complete_inventory_page())
                }
            }
        })
        .serve();
    (served, release, asked)
}

/// Wait until `asked` counts `pages` inventory pages.
async fn until_asked(asked: &std::sync::atomic::AtomicUsize, pages: usize) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while asked.load(std::sync::atomic::Ordering::SeqCst) < pages {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the call reaches node-manager's inventory");
}

#[track_caller]
fn assert_in_progress_refusal(refused: &Status) {
    assert_eq!(refused.code(), tonic::Code::Aborted, "{refused:?}");
    assert!(
        refused.message().contains(DRAIN_CALL_IN_PROGRESS_MARKER),
        "{refused:?}"
    );
}

/// One `DrainNode` call at a time: while a drain call is in progress, scans
/// included, another drain call, under its generation or another, and a
/// cancel each fail at once with `Aborted` and the in-progress marker, and
/// change nothing: the seal, its row, the evacuating and node-manager's
/// inventory stay as the first call left them. Once it answers, the next
/// call runs.
#[tokio::test]
async fn a_call_while_another_is_in_progress_is_aborted() {
    let (inventory, release, asked) = gated_inventory();
    let service = service_with_node_manager(crate::db::test_conn(), &inventory);
    let first = tokio::spawn({
        let service = service.clone();
        async move { service.drain_node(drain_request(7, HOLD)).await }
    });
    until_asked(&asked, 1).await;
    let row = crate::db::read::activation_seal(&service.db.lock().unwrap()).unwrap();
    for request in [
        drain_request(7, EVACUATE),
        drain_request(8, EVACUATE),
        cancel_request(7),
    ] {
        let refused = tokio::time::timeout(Duration::from_secs(2), service.drain_node(request))
            .await
            .expect("a refused call answers at once")
            .unwrap_err();
        assert_in_progress_refusal(&refused);
    }
    assert_eq!(service.activation_seal.status().sealed_generation, Some(7));
    assert!(
        !service.drain_actions.evacuating(7),
        "the refused call changed nothing"
    );
    assert_eq!(
        crate::db::read::activation_seal(&service.db.lock().unwrap()).unwrap(),
        row
    );
    assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 1);

    release.add_permits(1);
    drained(first.await.unwrap().unwrap(), 7);
    release.add_permits(1);
    drained(
        service
            .drain_node(drain_request(7, EVACUATE))
            .await
            .unwrap(),
        7,
    );
    assert!(service.drain_actions.evacuating(7));
    assert_eq!(
        cancelled(service.drain_node(cancel_request(7)).await.unwrap()),
        7
    );
}

/// A call bounded by the drain's call timeout: one whose scans run past it
/// answers `DeadlineExceeded` and frees the node, so the next call runs, and
/// so does one after a caller that went away mid-call.
#[tokio::test(start_paused = true)]
async fn a_call_that_runs_out_its_timeout_frees_the_node() {
    let (inventory, release, asked) = gated_inventory();
    let mut service = service_with_node_manager(crate::db::test_conn(), &inventory);
    let mut actions = DrainActions::default();
    actions.call_timeout = Duration::from_secs(5);
    assert!(actions.call_timeout < ORPHAN_INVENTORY_DEADLINE);
    service.drain_actions = std::sync::Arc::new(actions);

    let started = tokio::time::Instant::now();
    let timed_out = service
        .drain_node(drain_request(7, HOLD))
        .await
        .unwrap_err();
    assert_eq!(
        timed_out.code(),
        tonic::Code::DeadlineExceeded,
        "{timed_out:?}"
    );
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_secs(5) && elapsed < Duration::from_secs(6),
        "{elapsed:?}"
    );
    assert_eq!(
        cancelled(service.drain_node(cancel_request(7)).await.unwrap()),
        7,
        "the timed-out call freed the node"
    );

    let gone = tokio::spawn({
        let service = service.clone();
        async move { service.drain_node(drain_request(8, HOLD)).await }
    });
    until_asked(&asked, 2).await;
    assert_in_progress_refusal(&service.drain_node(cancel_request(8)).await.unwrap_err());
    gone.abort();
    assert!(gone.await.unwrap_err().is_cancelled());
    release.add_permits(1);
    assert_eq!(
        cancelled(service.drain_node(cancel_request(8)).await.unwrap()),
        8,
        "a call its caller dropped freed the node"
    );
}

/// The reason of an upload the backup worker gave up on names it the last
/// upload's failure once: the failure the drain keeps is the worker's error
/// as the upload action answers it, and the report adds the prefix.
#[test]
fn a_failed_upload_is_named_the_last_uploads_failure_once() {
    let actions = DrainActions::default();
    assert!(actions.failures(7).is_empty());
    assert!(actions.start("a", runs_upload_of(FULL_ARTIFACT)));
    let answered = upload_gave_up("the store refused it".to_owned());
    actions.finish(7, "a", Some(answered.message().to_owned()));
    actions.advance(super::actions::DRAIN_RETRY_BACKOFF_BASE);
    let mut suspended = row("a", SandboxState::Suspended);
    suspended.pin = Some((FULL_ARTIFACT.into(), ArtifactKind::Full));
    let planned = plan(
        &[suspended],
        &PlanInputs {
            pending_backups: pending("a", FULL_ARTIFACT),
            failures: actions.failures(7),
            now: actions.now(),
            ..PlanInputs::default()
        },
    );
    let reasons: Vec<String> = planned.pending.iter().map(DrainWait::reason).collect();
    assert_eq!(reasons.len(), 1, "{planned:?}");
    assert_eq!(
        reasons[0].matches("the last upload failed").count(),
        1,
        "{reasons:?}"
    );
    assert!(reasons[0].ends_with("the store refused it"), "{reasons:?}");
}

/// An upload's last failure is the reason only of a wait for the artifact it
/// uploaded. A suspended sandbox's pin upload, queued for the window,
/// admitted or running, names the pin's last upload failure and never
/// another of the sandbox's artifacts', such as a named snapshot's upload
/// that failed while the pin's waited; so does each wait for another
/// artifact's upload, and a running upload's wait on an evacuated sandbox.
#[test]
fn an_upload_failure_is_the_reason_only_of_its_own_artifacts_wait() {
    const SUPERSEDED: &str = "01939e3e-9004-7000-8000-000000000001";
    const REASON: &str = "the last upload failed: connection reset";
    let last_upload_failed = |artifact: &str| {
        BTreeMap::from([(
            ("a".to_owned(), DrainAction::Upload),
            DrainFailure {
                reason: "connection reset".to_owned(),
                artifact: Some(artifact.to_owned()),
                attempts: 1,
                retry_at: std::time::Instant::now(),
            },
        )])
    };
    let waits_of_a = |planned: &DrainPlan| -> Vec<(Wait, Option<String>)> {
        planned
            .pending
            .iter()
            .filter(|wait| wait.sandbox_id == "a")
            .map(|wait| (wait.wait, wait.reason.clone()))
            .collect()
    };

    // The pin's upload: queued behind another sandbox's suspend in a window
    // of one, admitted, or running.
    for (case, window, running_now, wait) in [
        (
            "queued",
            1,
            vec![("b", runs(DrainAction::Suspend))],
            Wait::Queued(DrainAction::Upload),
        ),
        (
            "admitted",
            DEFAULT_DRAIN_NODE_WINDOW,
            vec![],
            Wait::Work(DrainAction::Upload),
        ),
        (
            "running",
            DEFAULT_DRAIN_NODE_WINDOW,
            vec![("a", runs_upload_of(FULL_ARTIFACT))],
            Wait::Work(DrainAction::Upload),
        ),
    ] {
        for (failed, reason) in [(FULL_ARTIFACT, Some(REASON)), (NAMED_ARTIFACT, None)] {
            let planned = plan(
                &[pinned_suspended("a")],
                &PlanInputs {
                    pending_backups: pending("a", FULL_ARTIFACT),
                    running: running_now
                        .iter()
                        .map(|(id, action)| ((*id).to_owned(), action.clone()))
                        .collect(),
                    failures: last_upload_failed(failed),
                    window,
                    ..PlanInputs::default()
                },
            );
            assert_eq!(
                waits_of_a(&planned),
                [(wait, reason.map(str::to_owned))],
                "{case}, the last upload that failed {failed}: {planned:?}"
            );
        }
    }

    // Other artifacts' uploads beside a durable pin: one wait for each,
    // nothing of the drain's running for the sandbox, or one wait for the
    // running upload.
    let others = LocalOnlyArtifacts::from([(
        "a".to_owned(),
        vec![
            (NAMED_ARTIFACT.to_owned(), ArtifactKind::Disk),
            (SUPERSEDED.to_owned(), ArtifactKind::Full),
        ],
    )]);
    for (failed, reasons) in [
        (NAMED_ARTIFACT, [Some(REASON), None]),
        (SUPERSEDED, [None, Some(REASON)]),
    ] {
        let planned = plan(
            &[pinned_suspended("a")],
            &PlanInputs {
                local_only: others.clone(),
                failures: last_upload_failed(failed),
                ..PlanInputs::default()
            },
        );
        assert_eq!(
            waits_of_a(&planned),
            reasons
                .map(|reason| (Wait::Work(DrainAction::Upload), reason.map(str::to_owned)))
                .to_vec(),
            "the last upload that failed {failed}: {planned:?}"
        );
    }
    for (failed, reason) in [(NAMED_ARTIFACT, Some(REASON)), (SUPERSEDED, None)] {
        let planned = plan(
            &[pinned_suspended("a")],
            &PlanInputs {
                local_only: others.clone(),
                running: BTreeMap::from([("a".to_owned(), runs_upload_of(NAMED_ARTIFACT))]),
                failures: last_upload_failed(failed),
                ..PlanInputs::default()
            },
        );
        assert_eq!(
            waits_of_a(&planned),
            [(Wait::Work(DrainAction::Upload), reason.map(str::to_owned))],
            "running {NAMED_ARTIFACT}, the last upload that failed {failed}: {planned:?}"
        );
    }
}

/// A call without an op is refused before it seals anything or asks
/// node-manager anything, and so is one under generation zero.
#[tokio::test]
async fn a_drain_call_needs_an_op_and_a_generation() {
    let clean = orphan_inventory(complete_inventory_page());
    let service = service_with_node_manager(crate::db::test_conn(), &clean);
    let no_op = crate::service::activation_support::internal_request(DrainNodeRequest {
        generation: 7,
        op: None,
    });
    for refused in [
        service.drain_node(no_op).await.unwrap_err(),
        service
            .drain_node(drain_request(0, EVACUATE))
            .await
            .unwrap_err(),
        service.drain_node(cancel_request(0)).await.unwrap_err(),
    ] {
        assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{refused:?}");
        assert_eq!(service.activation_seal.status().sealed_generation, None);
    }
    assert_eq!(clean.calls(), Vec::<String>::new());
    assert_eq!(
        crate::db::read::activation_seal(&service.db.lock().unwrap()).unwrap(),
        None
    );
}

/// The started sandbox and the paused one of a node a holding drain call
/// drains, the paused one's suspend held back at its wake lock.
fn holding_node() -> (SandboxManagerService, String, String) {
    let conn = crate::db::test_conn();
    let started = started_sandbox(&conn);
    let paused = pplx_space_sandbox_model::SandboxId::new().to_string();
    crate::service::tests::service_tests::insert_test_sandbox(&conn, &paused, SandboxState::Paused);
    (SandboxManagerService::for_test(conn), started, paused)
}

/// A holding call keeps a running sandbox running, pending `HOLD` and
/// `running`, and starts nothing for it, while it suspends a paused one,
/// pending `MOVING` and not running. The whole call reports the hold, with
/// when the row entered its state.
#[tokio::test]
async fn a_hold_keeps_a_running_sandbox_running_while_a_paused_one_is_suspended() {
    let (service, started, paused) = holding_node();
    let wake = service.auto_lifecycle.wake_lock(&paused).lock_owned().await;
    let first = service.begin_drain(7, HOLD).unwrap();
    let report = service
        .finish_drain(7, &first, DrainScans::default(), work_of(&service))
        .await;
    assert_eq!(
        running_kinds(&service),
        BTreeMap::from([(paused.clone(), DrainAction::Suspend)]),
        "{report:?}"
    );
    // The started VM is held and running; the paused one is being
    // suspended, and a paused VM isn't running.
    let mut entries = kinds(&report.pending);
    entries.sort();
    let mut expected = vec![
        kind(&started, WireWait::Hold, true),
        kind(&paused, WireWait::Moving, false),
    ];
    expected.sort();
    assert_eq!(entries, expected, "{report:?}");
    let held = report
        .pending
        .iter()
        .find(|entry| entry.sandbox_id == started)
        .expect("the started sandbox is pending");
    let entered = crate::db::scan::status_entered_at(&service.db.lock().unwrap()).unwrap()
        [&started]
        .expect("the fixture stamps its row");
    assert_eq!(
        held.since,
        Some(prost_types::Timestamp {
            seconds: i64::try_from(entered).unwrap(),
            nanos: 0,
        }),
        "since is when the row entered its state"
    );
    release_held_suspend(&service, 7, wake).await;
    assert_eq!(
        service.lookup_sandbox(&started).unwrap().state,
        SandboxStatus::from(SandboxState::Started)
    );

    let node_manager = orphan_inventory(complete_inventory_page());
    let conn = crate::db::test_conn();
    let started = started_sandbox(&conn);
    let service = service_with_node_manager(conn, &node_manager);
    let report = drained(service.drain_node(drain_request(7, HOLD)).await.unwrap(), 7);
    assert_eq!(
        kinds(&report.pending),
        [kind(&started, WireWait::Hold, true)]
    );
    assert!(service.drain_actions.running().is_empty());
}

/// A call that says to evacuate suspends the running sandboxes, starting in
/// that call: the whole call plans the suspend (or a wait for cache disk,
/// which this host's disk decides), never a hold, and the entry stays
/// `running` until the suspend lands.
#[tokio::test]
async fn an_evacuating_call_suspends_running_sandboxes_in_that_call() {
    let (service, started, _) = holding_node();
    let wake = service
        .auto_lifecycle
        .wake_lock(&started)
        .lock_owned()
        .await;
    let first = service.begin_drain(7, EVACUATE).unwrap();
    let report = service
        .finish_drain(7, &first, DrainScans::default(), work_of(&service))
        .await;
    assert_eq!(
        running_kinds(&service).get(&started),
        Some(&DrainAction::Suspend),
        "{report:?}"
    );
    release_held_suspend(&service, 7, wake).await;

    let node_manager = orphan_inventory(complete_inventory_page());
    let conn = crate::db::test_conn();
    let started = started_sandbox(&conn);
    let service = service_with_node_manager(conn, &node_manager);
    let wake = service
        .auto_lifecycle
        .wake_lock(&started)
        .lock_owned()
        .await;
    let report = drained(
        service
            .drain_node(drain_request(7, EVACUATE))
            .await
            .unwrap(),
        7,
    );
    assert!(
        report.pending.len() == 1
            && report.pending[0].wait() == WireWait::Moving
            && report.pending[0].running,
        "{report:?}"
    );
    release_held_suspend(&service, 7, wake).await;
}

/// Once a call under a generation has said to evacuate, the drain evacuates
/// under it: a later holding call under the same generation, a delayed or
/// stale one, doesn't return it to holding.
#[tokio::test]
async fn an_evacuating_drain_stays_evacuating_whatever_a_later_call_under_its_generation_says() {
    let (service, started, _) = holding_node();
    let wake = service
        .auto_lifecycle
        .wake_lock(&started)
        .lock_owned()
        .await;
    service.begin_drain(7, EVACUATE).unwrap();
    let first = service.begin_drain(7, HOLD).unwrap();
    assert!(service.drain_actions.evacuating(7));
    let report = service
        .finish_drain(7, &first, DrainScans::default(), work_of(&service))
        .await;
    assert_eq!(
        running_kinds(&service).get(&started),
        Some(&DrainAction::Suspend),
        "{report:?}"
    );
    assert!(
        !report
            .pending
            .iter()
            .any(|entry| entry.wait() == WireWait::Hold),
        "{report:?}"
    );
    release_held_suspend(&service, 7, wake).await;
}

/// The drain keeps its evacuating in memory only: a process that starts
/// sealed holds the running sandboxes, under the seal it reads back, until a
/// call says to evacuate again.
#[tokio::test]
async fn a_restart_while_evacuating_holds_until_the_next_call() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("manager.sqlite");
    crate::db::create_test_schema_on_disk(&path);
    let conn = crate::db::Connection::open_at(&path).unwrap();
    let started = started_sandbox(&conn);
    let before = SandboxManagerService::for_test(conn);
    before.begin_drain(7, EVACUATE).unwrap();
    assert!(before.drain_actions.evacuating(7));
    drop(before);

    let after = SandboxManagerService::for_test(crate::db::Connection::open_at(&path).unwrap());
    let first = after.activation_seal.status();
    assert_eq!(
        first.sealed_generation,
        Some(7),
        "the seal survives the restart"
    );
    assert!(!after.drain_actions.evacuating(7), "its evacuating doesn't");
    let report = after
        .finish_drain(7, &first, DrainScans::default(), work_of(&after))
        .await;
    assert!(after.drain_actions.running().is_empty(), "{report:?}");
    assert_eq!(
        kinds(&report.pending),
        [kind(&started, WireWait::Hold, true)]
    );

    let wake = after.auto_lifecycle.wake_lock(&started).lock_owned().await;
    let first = after.begin_drain(7, EVACUATE).unwrap();
    after
        .finish_drain(7, &first, DrainScans::default(), work_of(&after))
        .await;
    assert_eq!(
        running_kinds(&after).get(&started),
        Some(&DrainAction::Suspend)
    );
    release_held_suspend(&after, 7, wake).await;
}

/// A cancel ends the evacuating, and a later generation holds until a call
/// under it says to evacuate.
#[tokio::test]
async fn a_cancel_ends_the_evacuating_and_a_later_generation_holds() {
    let (service, started, _) = holding_node();
    service.begin_drain(7, EVACUATE).unwrap();
    service.cancel_drain(7).unwrap();
    assert!(!service.drain_actions.evacuating(7));

    service.begin_drain(8, EVACUATE).unwrap();
    assert!(service.drain_actions.evacuating(8));
    assert_eq!(service.cancel_drain(8).unwrap(), 8);
    let first = service.begin_drain(9, HOLD).unwrap();
    assert!(!service.drain_actions.evacuating(9));
    let wake = service
        .auto_lifecycle
        .wake_lock(&started)
        .lock_owned()
        .await;
    let report = service
        .finish_drain(9, &first, DrainScans::default(), work_of(&service))
        .await;
    assert!(
        !service.drain_actions.running().contains_key(&started),
        "{report:?}"
    );
    assert!(
        report
            .pending
            .iter()
            .any(|entry| entry.sandbox_id == started && entry.wait() == WireWait::Hold),
        "{report:?}"
    );
    release_held_suspend(&service, 9, wake).await;
}

/// A cancel unseals and clears the evacuating, and answers at once: a
/// cancel's result naming its tombstone, and no scan or work started,
/// whatever the node holds. A drain call under the cancelled generation that arrives after the
/// cancel, a delayed retry of the drain's own, seals nothing; a later generation
/// seals.
#[tokio::test]
async fn a_cancel_unseals_and_answers_at_once() {
    let conn = crate::db::test_conn();
    let id = started_sandbox(&conn);
    let node_manager = orphan_inventory(complete_inventory_page());
    let service = service_with_node_manager(conn, &node_manager);
    service.begin_drain(7, EVACUATE).unwrap();
    let cancelled = cancelled(service.drain_node(cancel_request(7)).await.unwrap());
    assert_eq!(cancelled, 7);
    assert!(service.drain_actions.running().is_empty());
    assert!(!service.drain_actions.evacuating(7));
    assert_eq!(node_manager.calls(), Vec::<String>::new());
    assert_eq!(
        crate::db::read::activation_seal(&service.db.lock().unwrap()).unwrap(),
        Some(crate::db::activation_seal::ActivationSealRecord {
            generation: 7,
            sealed: false,
        })
    );

    let delayed = service
        .drain_node(drain_request(7, EVACUATE))
        .await
        .unwrap_err();
    assert_eq!(delayed.code(), tonic::Code::FailedPrecondition);
    assert_eq!(service.activation_seal.status().sealed_generation, None);
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().state,
        SandboxStatus::from(SandboxState::Started)
    );
    drained(service.drain_node(drain_request(8, HOLD)).await.unwrap(), 8);
    assert_eq!(service.activation_seal.status().sealed_generation, Some(8));
}

/// Every drain action holds a state-writer lease while it runs, so a
/// restart handoff waits for it.
#[tokio::test]
async fn a_drain_action_runs_as_a_state_writer() {
    let conn = crate::db::test_conn();
    let id = started_sandbox(&conn);
    let (service, first) = sealed_service_with(conn, 7);
    // The suspend waits on the wake lock this test holds.
    let wake_lock = service.auto_lifecycle.wake_lock(&id);
    let held = wake_lock.lock_owned().await;
    let report = service
        .finish_drain(7, &first, DrainScans::default(), work_of(&service))
        .await;
    assert_eq!(report.pending.len(), 1, "{report:?}");
    assert!(
        service
            .active_state_transition_methods()
            .contains(&("NodeDrain", 1)),
        "{:?}",
        service.active_state_transition_methods()
    );
    // A cancel lands before the suspend gets the lock; it writes nothing.
    service.cancel_drain(7).unwrap();
    drop(held);
    service.drain_actions.wait_idle().await;
    assert!(service.active_state_transition_methods().is_empty());
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().state,
        SandboxStatus::from(SandboxState::Started)
    );
}

/// A drain's suspend of a row still `paused` when it runs suspends it,
/// holding as evacuating: the hold applies to a started row only.
#[tokio::test]
async fn a_suspend_while_holding_still_suspends_a_paused_row() {
    let node_manager = crate::node_manager_transport::fake::FakeNodeManager::default().serve();
    for (evacuate, case) in [(HOLD, "holding"), (EVACUATE, "evacuating")] {
        let conn = crate::db::test_conn();
        let id = pplx_space_sandbox_model::SandboxId::new().to_string();
        crate::service::tests::service_tests::insert_test_sandbox(&conn, &id, SandboxState::Paused);
        let service = service_with_node_manager(conn, &node_manager);
        let first = service.begin_drain(7, evacuate).unwrap();
        let report = service
            .finish_drain(7, &first, DrainScans::default(), work_of(&service))
            .await;
        assert_eq!(
            kinds(&report.pending),
            [kind(&id, WireWait::Moving, false)],
            "{case}"
        );
        service.drain_actions.wait_idle().await;
        // The fake node-manager fails every suspend the drain attempts, so
        // an attempt shows as the suspend's failure.
        assert!(
            service
                .drain_actions
                .failures(7)
                .contains_key(&(id.clone(), DrainAction::Suspend)),
            "{case}: the suspend was attempted"
        );
    }
}

/// A suspend the drain planned for a paused VM waits for the wake lock, as
/// a resume that was already in flight at the seal holds it. When that
/// resume finishes `started` first, a suspend planned while holding leaves
/// the sandbox running, and the next call holds it; one planned while
/// evacuating still suspends it from `started`.
#[tokio::test]
async fn a_queued_suspend_while_holding_leaves_a_sandbox_a_resume_started() {
    let node_manager = crate::node_manager_transport::fake::FakeNodeManager::default().serve();
    for (evacuate, holding) in [(HOLD, true), (EVACUATE, false)] {
        let conn = crate::db::test_conn();
        let id = pplx_space_sandbox_model::SandboxId::new().to_string();
        crate::service::tests::service_tests::insert_test_sandbox(&conn, &id, SandboxState::Paused);
        let service = service_with_node_manager(conn, &node_manager);
        let first = service.begin_drain(7, evacuate).unwrap();
        // The resume in flight holds the wake lock while the drain plans.
        let wake_lock = service.auto_lifecycle.wake_lock(&id);
        let resume = wake_lock.lock_owned().await;
        let report = service
            .finish_drain(7, &first, DrainScans::default(), work_of(&service))
            .await;
        assert_eq!(
            running_kinds(&service).get(&id),
            Some(&DrainAction::Suspend),
            "holding: {holding}: {report:?}"
        );
        let resumed = crate::db::update_state_from_states(
            &service.db.lock().unwrap(),
            &id,
            crate::db::StateSet::of(&[SandboxState::Paused]),
            SandboxState::Started,
        )
        .unwrap();
        assert!(
            matches!(resumed, crate::db::StateWriteOutcome::Applied { .. }),
            "{resumed:?}"
        );
        drop(resume);
        service.drain_actions.wait_idle().await;

        // The fake node-manager fails every suspend the drain attempts, so
        // an attempt shows as the suspend's failure.
        let attempted = service
            .drain_actions
            .failures(7)
            .contains_key(&(id.clone(), DrainAction::Suspend));
        if holding {
            assert!(!attempted, "the suspend left it running");
            assert_eq!(
                service.lookup_sandbox(&id).unwrap().state,
                SandboxStatus::from(SandboxState::Started)
            );
            let next = service
                .finish_drain(7, &first, DrainScans::default(), work_of(&service))
                .await;
            assert_eq!(kinds(&next.pending), [kind(&id, WireWait::Hold, true)]);
            assert!(service.drain_actions.running().is_empty());
        } else {
            assert!(attempted, "evacuating, it suspends it from started");
        }
    }
}

/// A drain suspend acts only on a row still started or paused, and only
/// under its own seal: a row something else suspended first, a node sealed
/// under another generation, or a started row while the drain holds gets no
/// suspend. One that fails leaves the row as it was, and it is planned
/// again.
#[tokio::test]
async fn a_drain_suspend_acts_only_on_its_own_resident_under_its_own_seal() {
    let node_manager = crate::node_manager_transport::fake::FakeNodeManager::default().serve();
    for (state, generation, evacuate) in [
        (SandboxState::Suspended, 7, EVACUATE),
        (SandboxState::Started, 8, EVACUATE),
        (SandboxState::Started, 7, HOLD),
    ] {
        let conn = crate::db::test_conn();
        let id = pplx_space_sandbox_model::SandboxId::new().to_string();
        crate::service::tests::service_tests::insert_test_sandbox(&conn, &id, state);
        let service = service_with_node_manager(conn, &node_manager);
        service.begin_drain(generation, evacuate).unwrap();
        service
            .drain_suspend(7, &id, SuspendFrom::StartedOrPaused)
            .await
            .unwrap();
        assert_eq!(
            service.lookup_sandbox(&id).unwrap().state,
            SandboxStatus::from(state),
            "{state} under {generation}"
        );
    }
    assert_eq!(node_manager.calls(), Vec::<String>::new());

    let conn = crate::db::test_conn();
    let id = started_sandbox(&conn);
    let service = service_with_node_manager(conn, &node_manager);
    service.begin_drain(7, EVACUATE).unwrap();
    service
        .drain_suspend(7, &id, SuspendFrom::StartedOrPaused)
        .await
        .unwrap_err();
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().state,
        SandboxStatus::from(SandboxState::Started)
    );
    let first = service.activation_seal.status();
    let report = service
        .finish_drain(7, &first, DrainScans::default(), work_of(&service))
        .await;
    assert_eq!(kinds(&report.pending), [kind(&id, WireWait::Moving, true)]);
}

/// A suspend planned under one generation that is still waiting for its locks
/// when that generation is cancelled and a later one seals, holding, suspends
/// nothing: it checks the seal once it holds both locks, and answers
/// without trying. The same suspend under its own seal, evacuating, is
/// attempted.
#[tokio::test]
async fn a_suspend_waiting_for_its_locks_suspends_nothing_under_a_later_seal() {
    for cancelled in [true, false] {
        let node_manager = crate::node_manager_transport::fake::FakeNodeManager::default().serve();
        let conn = crate::db::test_conn();
        let id = started_sandbox(&conn);
        let service = service_with_node_manager(conn, &node_manager);
        service.begin_drain(7, EVACUATE).unwrap();
        // A capture elsewhere holds the artifact lock.
        let capture = service
            .write_gate
            .lock_for_capture(&id, crate::service::write_gate::DrainCompatible::Suspend)
            .await;
        let suspend = tokio::spawn({
            let service = service.clone();
            let id = id.clone();
            async move {
                service
                    .drain_suspend(7, &id, SuspendFrom::StartedOrPaused)
                    .await
            }
        });
        // Once the suspend holds the wake lock, it waits for the capture.
        let wake_lock = service.auto_lifecycle.wake_lock(&id);
        tokio::time::timeout(Duration::from_secs(2), async {
            while let Ok(free) = wake_lock.try_lock() {
                drop(free);
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the suspend takes the wake lock");
        if cancelled {
            service.cancel_drain(7).unwrap();
            service.begin_drain(8, HOLD).unwrap();
        }
        drop(capture);
        let suspended = suspend.await.unwrap();
        if cancelled {
            suspended.unwrap();
            assert_eq!(node_manager.calls(), Vec::<String>::new());
            assert_eq!(
                service.lookup_sandbox(&id).unwrap().state,
                SandboxStatus::from(SandboxState::Started)
            );
        } else {
            // The attempt fails in this test service, which can't suspend a
            // VM.
            suspended.unwrap_err();
        }
    }
}

/// A drain action doesn't run once the node is no longer sealed under its
/// generation: an unpinned suspended sandbox's snapshot isn't published for
/// a drain a cancel ended.
#[tokio::test]
async fn a_drain_action_rechecks_its_seal() {
    let node_manager = crate::node_manager_transport::fake::FakeNodeManager::default().serve();
    let conn = crate::db::test_conn();
    let id = pplx_space_sandbox_model::SandboxId::new().to_string();
    crate::service::tests::service_tests::insert_test_sandbox(&conn, &id, SandboxState::Suspended);
    let service = service_with_node_manager(conn, &node_manager);
    service.begin_drain(7, EVACUATE).unwrap();
    service.activation_seal.unseal(&service.db, 7).unwrap();
    service
        .run_drain_action(7, PlannedAction::PublishSnapshot { sandbox_id: id })
        .await
        .unwrap();
    assert_eq!(node_manager.calls(), Vec::<String>::new());
}

/// A suspended sandbox whose snapshot is still uploading is pending; once
/// the upload completes it is evacuated with its snapshot and the node is
/// finished.
#[tokio::test]
async fn a_pending_upload_becomes_an_evacuation() {
    let conn = crate::db::test_conn();
    insert_suspended_row(&conn, "sbx-a", FULL_ARTIFACT, false);
    let (service, first) = sealed_service_with(conn, 7);

    let report = service
        .finish_drain(7, &first, DrainScans::default(), work_of(&service))
        .await;
    assert!(!finished(&report));
    assert!(report.evacuated.is_empty());
    assert_eq!(
        kinds(&report.pending),
        [kind("sbx-a", WireWait::Moving, false)]
    );
    service.drain_actions.wait_idle().await;

    service
        .local_artifacts()
        .mark_backup_completed(FULL_ARTIFACT.parse().unwrap())
        .unwrap();
    let report = service
        .finish_drain(7, &first, DrainScans::default(), work_of(&service))
        .await;
    assert_eq!(
        report.evacuated,
        [DrainEvacuated {
            sandbox_id: "sbx-a".into(),
            artifact_kind: crate::proto::ArtifactKind::Full as i32,
            artifact_id: FULL_ARTIFACT.into(),
        }]
    );
    assert!(finished(&report), "{report:?}");
}

/// On a node with a suspended sandbox whose row pins no artifact, the drain
/// is not done: it publishes the sandbox's current instance as a full
/// artifact, which the backup adopts, and here, with no snapshot on disk,
/// fails past the backup's kind check, at its check of the snapshot's files.
/// The sandbox stays pending, its last failure the reason, and is never
/// reported evacuated or blocked.
#[tokio::test]
async fn an_unpinned_suspended_sandbox_keeps_the_drain_from_done() {
    // A backup needs the cluster-api wiring its upload registers with.
    if !crate::service::tests::enter_route_test_process(&[
        (
            "SPACE_INTERNAL_API_ENDPOINT",
            Some(std::ffi::OsStr::new("http://127.0.0.1:9")),
        ),
        (
            "SPACE_INTERNAL_TOKEN",
            Some(std::ffi::OsStr::new("drain-publish-snapshot-test")),
        ),
    ]) {
        return;
    }
    let conn = crate::db::test_conn();
    let id = pplx_space_sandbox_model::SandboxId::new().to_string();
    crate::service::tests::service_tests::insert_test_sandbox(&conn, &id, SandboxState::Suspended);
    let (service, first) = sealed_service_with(conn, 7);

    let report = service
        .finish_drain(7, &first, DrainScans::default(), work_of(&service))
        .await;
    assert!(!finished(&report), "{report:?}");
    assert_eq!(kinds(&report.pending), [kind(&id, WireWait::Moving, false)]);
    service.drain_actions.wait_idle().await;

    let report = service
        .finish_drain(7, &first, DrainScans::default(), work_of(&service))
        .await;
    assert!(!finished(&report), "{report:?}");
    assert!(report.evacuated.is_empty() && report.blocked.is_empty());
    assert_eq!(report.pending.len(), 1, "{report:?}");
    let failures = service.drain_actions.failures(7);
    let reason = failures
        .get(&(id.clone(), DrainAction::PublishSnapshot))
        .unwrap_or_else(|| panic!("the publication failed: {report:?}"));
    let reason = &reason.reason;
    assert!(
        !reason.contains(
            pplx_space_rpc_contracts::artifact_backup_signals::CURRENT_INSTANCE_BACKUP_PUBLISHES_FULL_MARKER
        ) && !reason.contains("cluster-api wiring"),
        "the publication reaches the suspended instance's files: {reason}"
    );
    service.drain_actions.wait_idle().await;
}

/// A refusal before cursor access can be retried with the same token.
/// Otherwise even an available next reply must not be used.
#[tokio::test(start_paused = true)]
async fn live_inventory_retries_only_pre_cursor_refusals() {
    use pplx_space_node_mgr_client::proto::{
        ListOrphanCandidatesRequest as Q, ListOrphanCandidatesResponse as P,
        NODE_DIAGNOSTIC_CAPACITY_REFUSAL as CAPACITY, ORPHAN_INVENTORY_BUSY_REFUSAL as BUSY,
    };
    for (start, continuation, retry) in [
        (BUSY, Status::resource_exhausted(CAPACITY), true),
        (CAPACITY, Status::resource_exhausted(BUSY), true),
        (
            BUSY,
            Status::resource_exhausted(format!("{BUSY} later")),
            false,
        ),
        (BUSY, Status::aborted("cursor expired"), false),
    ] {
        let tokens = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let inventory = crate::node_manager_transport::fake::FakeNodeManager::default()
            .unary("ListOrphanCandidates", {
                let tokens = std::sync::Arc::clone(&tokens);
                move |q: Q| {
                    let mut tokens = tokens.lock().unwrap();
                    tokens.push(q.page_token);
                    match tokens.len() {
                        1 => Err(Status::resource_exhausted(start)),
                        2 => Ok(P {
                            next_page_token: "next".into(),
                            ..P::default()
                        }),
                        3 => Err(continuation.clone()),
                        _ => Ok(complete_inventory_page()),
                    }
                }
            })
            .serve();
        let service = service_with_node_manager(crate::db::test_conn(), &inventory);
        let report = drained(
            service
                .drain_node(drain_request(7, EVACUATE))
                .await
                .unwrap(),
            7,
        );
        assert_eq!(finished(&report), retry, "{report:?}");
        let expected: &[&str] = if retry {
            &["", "", "next", "next"]
        } else {
            &["", "", "next"]
        };
        assert_eq!(*tokens.lock().unwrap(), expected);
    }
}

/// The window is the positive number its variable sets, at most the
/// ceiling, or the default.
#[test]
fn the_drain_window_reads_a_positive_number_or_the_default() {
    for (raw, window) in [
        (None, DEFAULT_DRAIN_NODE_WINDOW),
        (Some("3"), 3),
        (Some(" 12 "), 12),
        (Some("13"), MAX_DRAIN_NODE_WINDOW),
        (Some("1000"), MAX_DRAIN_NODE_WINDOW),
        (Some("99999999999999999999999"), MAX_DRAIN_NODE_WINDOW),
        (Some("+99999999999999999999999"), MAX_DRAIN_NODE_WINDOW),
        (Some("99999999999999999999999ms"), DEFAULT_DRAIN_NODE_WINDOW),
        (Some("0"), DEFAULT_DRAIN_NODE_WINDOW),
        (Some("-1"), DEFAULT_DRAIN_NODE_WINDOW),
        (Some("eight"), DEFAULT_DRAIN_NODE_WINDOW),
    ] {
        assert_eq!(drain_node_window(raw), window, "{raw:?}");
    }
}

/// How the suspend after a failed drain suspend ends.
#[derive(Clone, Copy, Debug)]
enum LaterSuspend {
    /// Its backup handoff fails too, and it rolls back keeping its own capture.
    Fails,
    Succeeds,
}

/// A failed drain suspend rolls the VM back to `paused`, keeping the capture
/// it published pinned and its upload live, which the drain counts. The next
/// suspend publishes over the sandbox's snapshot directory, retiring that
/// capture, whether it fails the same way, leaving the VM `paused` for the
/// drain to suspend, or succeeds, leaving it `suspended`. From then on the
/// drain plans nothing for the retired capture: it isn't one of the sandbox's
/// artifacts without a durable copy, and its upload, still live, is no upload
/// the drain waits on. A suspended sandbox waits for the newer capture's
/// upload, which the drain doesn't enqueue again.
#[tokio::test]
async fn the_drain_keeps_nothing_of_a_capture_a_later_publication_retired() {
    use pplx_space_snapshot_model::LocalArtifactId;
    for later in [LaterSuspend::Fails, LaterSuspend::Succeeds] {
        let id = pplx_space_sandbox_model::SandboxId::new().to_string();
        let conn = crate::db::test_conn();
        crate::service::tests::service_tests::insert_test_sandbox(&conn, &id, SandboxState::Paused);
        let (service, _) = sealed_service_with(conn, 7);
        let path = format!("/space/cache/{id}/snapshot");
        let (retired, newer) = (LocalArtifactId::new(), LocalArtifactId::new());
        let upload = |artifact: LocalArtifactId| {
            let job_id = pplx_space_accounts::JobId::new();
            let conn = service.db_conn().unwrap();
            pplx_space_common_jobs::db::insert_job(
                conn.raw(),
                pplx_space_common_jobs::db::InsertJob {
                    job_id: &job_id,
                    kind: crate::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND,
                    payload: "{}",
                    subject_id: Some(&id),
                    dedup_key: Some(&crate::snapshot_upload_jobs::artifact_backup_dedup_key(
                        artifact,
                    )),
                    max_attempts: 5,
                    traceparent: None,
                    priority: pplx_space_common_jobs::JobPriority::default(),
                },
            )
            .unwrap();
            job_id
        };
        // As the suspend path does, with the row it read before suspending.
        let suspend_then_roll_back = |artifact: LocalArtifactId| {
            let paused = service.lookup_sandbox(&id).unwrap();
            let conn = service.db_conn().unwrap();
            assert!(crate::db::begin_suspend(&conn, &id, artifact).unwrap());
            assert!(
                crate::db::rollback_published_suspend_to_paused(&conn, &paused, artifact, &path)
                    .unwrap()
            );
        };
        suspend_then_roll_back(retired);
        let retired_upload = upload(retired);
        assert!(
            service
                .read_plan_reads()
                .unwrap()
                .inputs
                .active_uploads
                .contains(&retired.to_string()),
            "{later:?}: the drain counts the pinned capture's upload"
        );
        match later {
            LaterSuspend::Fails => suspend_then_roll_back(newer),
            LaterSuspend::Succeeds => {
                let conn = service.db_conn().unwrap();
                assert!(crate::db::begin_suspend(&conn, &id, newer).unwrap());
                crate::db::pin_suspended_artifact_for_cleanup(&conn, &id, newer, &path).unwrap();
                crate::db::complete_row_intent_cleanup_for_job(
                    &conn,
                    &id,
                    crate::db::CleanupCompletion::MarkSuspended,
                    Some((newer, &path)),
                    None,
                    None,
                )
                .unwrap();
            }
        }
        upload(newer);
        let retired_job = service
            .snapshot_upload_worker
            .get_job(&retired_upload)
            .unwrap()
            .unwrap();
        assert!(!retired_job.is_terminal(), "{later:?}: {retired_job:?}");

        let reads = service.read_plan_reads().unwrap();
        let row = reads.rows.iter().find(|row| row.sandbox_id == id).unwrap();
        assert_eq!(
            row.lifecycle,
            SandboxStatus::Unowned(match later {
                LaterSuspend::Fails => SandboxState::Paused,
                LaterSuspend::Succeeds => SandboxState::Suspended,
            }),
            "{later:?}"
        );
        assert_eq!(
            row.pin,
            Some((newer.to_string(), ArtifactKind::Full)),
            "{later:?}"
        );
        assert_eq!(
            reads.inputs.local_only.get(&id),
            Some(&vec![(newer.to_string(), ArtifactKind::Full)]),
            "{later:?}"
        );
        assert_eq!(
            reads.inputs.active_uploads,
            BTreeSet::from([newer.to_string()]),
            "{later:?}"
        );
        let plan = plan(&reads.rows, &reads.inputs);
        assert!(
            !plan.actions.iter().any(|action| matches!(
                action,
                PlannedAction::Upload { artifact_id, .. } if *artifact_id == retired.to_string()
            )),
            "{later:?}: {plan:?}"
        );
        match later {
            LaterSuspend::Fails => assert_eq!(
                plan.actions,
                [PlannedAction::Suspend {
                    sandbox_id: id.clone(),
                    from: SuspendFrom::StartedOrPaused,
                    snapshot_bytes: row.snapshot_bytes,
                }],
                "{plan:?}"
            ),
            LaterSuspend::Succeeds => {
                assert_eq!(plan.actions, [], "{plan:?}");
                assert!(
                    plan.pending.iter().any(|wait| wait.sandbox_id == id
                        && wait.wait == Wait::Work(DrainAction::Upload)),
                    "{plan:?}"
                );
            }
        }
    }
}

/// End `service`'s drain under `generation` and let a suspend `wake` held back
/// return without suspending.
async fn release_held_suspend(
    service: &SandboxManagerService,
    generation: u64,
    wake: pplx_space_sbx_mgr_store::auto_lifecycle::LifecycleMutexGuard,
) {
    service.cancel_drain(generation).unwrap();
    drop(wake);
    service.drain_actions.wait_idle().await;
}

/// While a restart handoff closes state-writer admission, a call starts no
/// drain action: the suspend it plans never starts, and a call to the next
/// process starts it. The same call on a node not handing off starts it,
/// held here at the sandbox's wake lock.
#[tokio::test]
async fn a_restart_handoff_starts_no_drain_action() {
    for handing_off in [false, true] {
        let conn = crate::db::test_conn();
        let id = started_sandbox(&conn);
        let service = SandboxManagerService::for_test(conn);
        let wake = service.auto_lifecycle.wake_lock(&id).lock_owned().await;
        let first = service.begin_drain(7, EVACUATE).unwrap();
        if handing_off {
            service.begin_draining_for_restart();
        }
        let report = service
            .finish_drain(7, &first, DrainScans::default(), work_of(&service))
            .await;
        assert_eq!(
            running_kinds(&service).get(&id),
            (!handing_off).then_some(&DrainAction::Suspend),
            "handing off: {handing_off}: {report:?}"
        );
        assert_eq!(
            service.active_state_transition_methods(),
            if handing_off {
                vec![]
            } else {
                vec![("NodeDrain", 1)]
            }
        );
        if handing_off {
            // The handoff refuses the cancel too; its successor takes it.
            drop(wake);
            service.drain_actions.wait_idle().await;
        } else {
            release_held_suspend(&service, 7, wake).await;
        }
        assert_eq!(
            service.lookup_sandbox(&id).unwrap().state,
            SandboxStatus::from(SandboxState::Started)
        );
    }
}

/// A drain call's seal and a cancel each write the seal row under a
/// state-writer lease. Once a restart handoff closes state-writer admission,
/// either answers that it be retried on the successor and leaves the seal as
/// it was, in memory and in its row alike: the successor reads that row at
/// startup, so the predecessor can't answer a cancel done that leaves the
/// successor sealed, nor seal behind a successor that read it unsealed. A
/// refused cancel still stops this process evacuating, so the drain's
/// suspend of a started sandbox, queued on its wake lock, leaves it running.
#[tokio::test]
async fn a_restart_handoff_refuses_a_seal_or_cancel_and_changes_nothing() {
    for sealed_before in [false, true] {
        let conn = crate::db::test_conn();
        let id = started_sandbox(&conn);
        let service = SandboxManagerService::for_test(conn);
        let wake = service.auto_lifecycle.wake_lock(&id).lock_owned().await;
        if sealed_before {
            let first = service.begin_drain(7, EVACUATE).unwrap();
            service
                .finish_drain(7, &first, DrainScans::default(), work_of(&service))
                .await;
            assert_eq!(
                running_kinds(&service).get(&id),
                Some(&DrainAction::Suspend)
            );
        }
        let seal = || {
            (
                service.activation_seal.status().sealed_generation,
                crate::db::read::activation_seal(&service.db.lock().unwrap()).unwrap(),
            )
        };
        let before = seal();
        service.begin_draining_for_restart();
        for request in [
            drain_request(7, EVACUATE),
            drain_request(8, HOLD),
            cancel_request(7),
        ] {
            let refused = service.drain_node(request).await.unwrap_err();
            assert!(
                pplx_space_sbx_mgr_client::is_restart_retry_on_successor(&refused),
                "sealed before: {sealed_before}: {refused:?}"
            );
            assert_eq!(seal(), before, "sealed before: {sealed_before}");
        }
        assert!(!service.drain_actions.evacuating(7));
        drop(wake);
        service.drain_actions.wait_idle().await;
        assert_eq!(
            service.lookup_sandbox(&id).unwrap().state,
            SandboxStatus::from(SandboxState::Started),
            "sealed before: {sealed_before}"
        );
        assert_eq!(service.active_state_transition_count(), 0);
    }
}

/// `DrainNode`'s lease is admitted past a full state-writer capacity and a
/// closed dependency drain, which bound and gate every other writer: it
/// covers one write of the seal row in this process's database, one call at
/// a time. It never holds the dependency drain's work gate: a writer admitted
/// while it counts takes the gate as the first writer does, and the gate
/// goes when the last such writer ends, the seal-row write still counting.
/// A restart handoff refuses a new one and waits for one that counts.
#[tokio::test]
async fn drain_node_is_admitted_past_the_writer_cap_and_the_dependency_drain() {
    let locks = tempfile::tempdir().unwrap();
    let [capability, admission, work] =
        ["capability", "admission", "work"].map(|name| locks.path().join(name));
    for path in [&capability, &admission, &work] {
        std::fs::File::create(path).unwrap();
    }
    // A deployment's exclusive hold of a gate, if no writer shares it.
    let exclusive = |path: &std::path::Path| {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive)
            .ok()
            .map(|()| file)
    };
    let service = SandboxManagerService::for_test(crate::db::test_conn());
    service
        .enable_dependency_restart_drain(&capability, &admission, &work)
        .unwrap();

    let seal_write = service.state_writer_lease("DrainNode").unwrap();
    assert!(exclusive(&work).is_some(), "DrainNode holds no work gate");
    let writer = service.state_writer_lease("Test").unwrap();
    assert!(
        exclusive(&work).is_none(),
        "the writer shares the work gate"
    );
    drop((writer, seal_write));
    assert!(exclusive(&work).is_some());

    let writer = service.state_writer_lease("Test").unwrap();
    let seal_write = service.state_writer_lease("DrainNode").unwrap();
    assert!(
        exclusive(&work).is_none(),
        "the writer shares the work gate"
    );
    drop(writer);
    assert!(
        exclusive(&work).is_some(),
        "the work gate goes with the last writer that shares it"
    );
    let writer = service.state_writer_lease("Test").unwrap();
    assert!(
        exclusive(&work).is_none(),
        "a writer admitted beside the seal-row write takes the work gate"
    );
    drop((writer, seal_write));

    let writers: Vec<_> = (0..crate::service::drain::MAX_ACTIVE_STATE_WRITERS)
        .map(|_| service.state_writer_lease("Test").unwrap())
        .collect();
    assert!(matches!(
        service.state_writer_lease("Test"),
        Err(full) if full.code() == tonic::Code::ResourceExhausted
    ));
    let closed = exclusive(&admission).expect("no writer holds the admission gate");
    service.begin_drain(7, HOLD).unwrap();
    assert_eq!(service.activation_seal.status().sealed_generation, Some(7));
    assert_eq!(
        service.active_state_transition_count(),
        crate::service::drain::MAX_ACTIVE_STATE_WRITERS
    );
    drop((writers, closed));

    let seal_write = service.state_writer_lease("DrainNode").unwrap();
    service.begin_draining_for_restart();
    assert!(
        tokio::time::timeout(
            Duration::from_millis(100),
            service.wait_for_state_transitions_drained()
        )
        .await
        .is_err(),
        "a restart handoff waits for the seal-row write"
    );
    drop(seal_write);
    tokio::time::timeout(
        Duration::from_secs(5),
        service.wait_for_state_transitions_drained(),
    )
    .await
    .expect("the handoff drains once the seal-row write ends");
    let refused = service.cancel_drain(7).unwrap_err();
    assert!(
        pplx_space_sbx_mgr_client::is_restart_retry_on_successor(&refused),
        "{refused:?}"
    );
    assert_eq!(service.activation_seal.status().sealed_generation, Some(7));
}

/// A pass plans from the drain's own work as it was read before the rows: a
/// suspend running at that read and over by the time the rows are read
/// still holds its window slot for the pass, though its row, read in a
/// state that holds none on its own, shows no work. The window starts
/// nothing beside it, and nothing new for it.
#[tokio::test]
async fn work_that_ends_between_its_read_and_the_rows_still_holds_its_slot() {
    let conn = crate::db::test_conn();
    let suspending = insert_in_status(&conn, SandboxState::Suspending.into());
    let started = started_sandbox(&conn);
    let mut service = SandboxManagerService::for_test(conn);
    service.drain_actions = std::sync::Arc::new(DrainActions::with_window(1));
    let first = service.begin_drain(7, EVACUATE).unwrap();
    assert!(service.drain_actions.start(
        &suspending,
        RunningAction::Suspend {
            reserved_bytes: MIB
        }
    ));
    let work = work_of(&service);
    service.drain_actions.finish(7, &suspending, None);

    let report = service
        .finish_drain(7, &first, DrainScans::default(), work)
        .await;
    assert!(service.drain_actions.running().is_empty(), "{report:?}");
    let reasons: BTreeMap<_, _> = report
        .pending
        .iter()
        .map(|entry| (entry.sandbox_id.clone(), entry.reason.clone()))
        .collect();
    assert_eq!(
        reasons,
        BTreeMap::from([
            (suspending, "the drain's suspend".to_owned()),
            (
                started,
                "the drain's suspend, waiting for a window slot".to_owned()
            ),
        ]),
        "{report:?}"
    );
}

fn preview_request() -> Request<PreviewDrainNodeRequest> {
    crate::service::activation_support::internal_request(PreviewDrainNodeRequest {
        include_orphan_inventory: false,
    })
}

/// The legacy report of a preview's answer.
#[track_caller]
fn previewed(response: Response<PreviewDrainNodeResponse>) -> DrainReport {
    response
        .into_inner()
        .report
        .expect("a preview answers a report")
}

/// Only root and node-api, which relays the control plane's preview, may
/// preview the node; node-ctl may not.
#[tokio::test]
async fn only_root_and_node_api_preview_the_node() {
    let inventory = orphan_inventory(complete_inventory_page());
    let service = service_with_node_manager(crate::db::test_conn(), &inventory);
    let refused = service
        .preview_drain_node(crate::service::tests::service_tests::node_ctl_request(
            PreviewDrainNodeRequest {
                include_orphan_inventory: false,
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::PermissionDenied);
    assert_eq!(
        inventory.calls(),
        Vec::<String>::new(),
        "a refused call scans nothing"
    );
    let relayed = service
        .preview_drain_node(
            crate::service::tests::service_tests::node_api_trusted_lifecycle_request(
                PreviewDrainNodeRequest {
                    include_orphan_inventory: false,
                },
            ),
        )
        .await
        .unwrap();
    assert!(finished(&previewed(relayed)));
    service.preview_drain_node(preview_request()).await.unwrap();
}

/// A preview can't see a seal it can't read: while the startup read of the
/// row has failed and no drain call has read it since, it answers
/// `Internal`; once a drain call has read it, and the node is unsealed, the
/// preview runs.
#[tokio::test]
async fn a_preview_refuses_while_the_seal_is_unreadable() {
    let conn = crate::db::test_conn();
    conn.execute_batch("ALTER TABLE activation_seal RENAME TO activation_seal_hidden")
        .unwrap();
    let inventory = orphan_inventory(complete_inventory_page());
    let service = service_with_node_manager(conn, &inventory);
    let refused = service
        .preview_drain_node(preview_request())
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Internal, "{refused:?}");
    assert!(
        refused
            .message()
            .starts_with("activation seal unreadable: ")
            && refused.message().contains("activation_seal"),
        "the refusal says why: {refused:?}"
    );

    service
        .db
        .lock()
        .unwrap()
        .execute_batch("ALTER TABLE activation_seal_hidden RENAME TO activation_seal")
        .unwrap();
    assert_eq!(service.cancel_drain(3).unwrap(), 3);
    assert!(finished(&previewed(
        service.preview_drain_node(preview_request()).await.unwrap()
    )));
}

/// A sealed node refuses a preview with `FailedPrecondition`, the sealed
/// marker and the generation it is sealed under, and the refusal changes
/// nothing: the seal, the rows and the drain's work stay as they were, and
/// node-manager is asked nothing. Once the drain is cancelled, the preview
/// runs.
#[tokio::test]
async fn a_preview_on_a_sealed_node_is_refused() {
    let conn = crate::db::test_conn();
    let id = started_sandbox(&conn);
    let inventory = orphan_inventory(complete_inventory_page());
    let service = service_with_node_manager(conn, &inventory);
    service.begin_drain(7, HOLD).unwrap();
    let before = row_witness(&service, &id);
    let row = crate::db::read::activation_seal(&service.db.lock().unwrap()).unwrap();
    for request in [preview_request(), full_preview_request()] {
        let refused = service.preview_drain_node(request).await.unwrap_err();
        assert_eq!(
            refused.code(),
            tonic::Code::FailedPrecondition,
            "{refused:?}"
        );
        assert!(
            refused
                .message()
                .contains(pplx_space_rpc_contracts::wake_signals::ACTIVATIONS_SEALED_MARKER)
                && refused.message().contains("generation 7"),
            "{refused:?}"
        );
        assert!(
            refused
                .metadata()
                .get(pplx_space_rpc_contracts::drain_node_signals::PREVIEW_EVIDENCE_ERROR_METADATA)
                .is_none()
        );
    }
    let refused = service
        .finish_full_preview(
            service.read_plan_reads().unwrap(),
            service.activation_seal.status(),
            OrphanFindings::default(),
            work_of(&service),
            Ok(None),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(
        refused
            .message()
            .contains(pplx_space_rpc_contracts::wake_signals::ACTIVATIONS_SEALED_MARKER)
    );
    assert!(
        refused
            .metadata()
            .get(pplx_space_rpc_contracts::drain_node_signals::PREVIEW_EVIDENCE_ERROR_METADATA)
            .is_none()
    );
    assert_eq!(
        service
            .finish_preview(DrainScans::default(), work_of(&service))
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(service.activation_seal.status().sealed_generation, Some(7));
    assert_eq!(
        crate::db::read::activation_seal(&service.db.lock().unwrap()).unwrap(),
        row
    );
    assert_eq!(row_witness(&service, &id), before);
    assert!(service.drain_actions.running().is_empty());
    assert_eq!(inventory.calls(), Vec::<String>::new());

    service.cancel_drain(7).unwrap();
    let report = previewed(service.preview_drain_node(preview_request()).await.unwrap());
    assert_eq!(report.pending.len(), 1, "{report:?}");
}

/// One cheap preview at a time: a cheap preview that arrives while another
/// is in progress fails at once with `Aborted`, and once it ends, the next
/// one runs. A preview takes no drain call's slot: a drain call meanwhile
/// runs.
#[tokio::test]
async fn a_preview_while_another_is_in_progress_is_aborted() {
    let inventory = orphan_inventory(complete_inventory_page());
    let service = service_with_node_manager(crate::db::test_conn(), &inventory);
    let held = service
        .drain_actions
        .enter_preview()
        .expect("no preview is in progress");
    let refused = tokio::time::timeout(
        Duration::from_secs(2),
        service.preview_drain_node(preview_request()),
    )
    .await
    .expect("a refused preview answers at once")
    .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Aborted, "{refused:?}");
    assert!(
        refused.message().contains(DRAIN_CALL_IN_PROGRESS_MARKER),
        "{refused:?}"
    );
    let call = service.drain_actions.enter_call();
    assert!(call.is_ok(), "a preview holds no drain call's slot");
    drop(call);
    drop(held);
    assert!(finished(&previewed(
        service.preview_drain_node(preview_request()).await.unwrap()
    )));
}

/// A full preview holds its own slot through its orphan walk: a cheap
/// preview meanwhile runs, and a second full preview fails at once with
/// `Aborted`, marked for a recheck, without reaching node-manager.
#[tokio::test]
async fn a_cheap_preview_runs_while_a_full_preview_walks() {
    use pplx_space_node_mgr_client::proto::{
        ListOrphanCandidatesRequest as Q, ListOrphanCandidatesResponse as P,
    };
    let walking = std::sync::Arc::new(tokio::sync::Notify::new());
    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    let inventory = crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary_async("ListOrphanCandidates", {
            let walking = std::sync::Arc::clone(&walking);
            let gate = std::sync::Arc::clone(&gate);
            move |_: Q| {
                let walking = std::sync::Arc::clone(&walking);
                let gate = std::sync::Arc::clone(&gate);
                async move {
                    walking.notify_one();
                    let _open = gate.acquire().await.unwrap();
                    Ok(P {
                        complete: true,
                        orphan_inventory_coverage: Some(valid_orphan_coverage()),
                        ..P::default()
                    })
                }
            }
        })
        .serve();
    let service = service_with_node_manager(crate::db::test_conn(), &inventory);
    let full = service.preview_drain_node_with_work(
        full_preview_request(),
        std::future::ready(work_of(&service)),
        std::future::ready(Ok(None)),
    );
    let during = async {
        walking.notified().await;
        assert!(finished(&previewed(
            service.preview_drain_node(preview_request()).await.unwrap()
        )));
        let refused = service
            .preview_drain_node_with_work(
                full_preview_request(),
                std::future::ready(work_of(&service)),
                std::future::ready(Ok(None)),
            )
            .await
            .unwrap_err();
        assert_eq!(refused.code(), tonic::Code::Aborted, "{refused:?}");
        assert!(
            refused.message().contains(DRAIN_CALL_IN_PROGRESS_MARKER),
            "{refused:?}"
        );
        assert_eq!(
            refused
                .metadata()
                .get(pplx_space_rpc_contracts::drain_node_signals::PREVIEW_EVIDENCE_ERROR_METADATA)
                .unwrap(),
            "recheck_required"
        );
        // The first full preview is still on its first page.
        assert_eq!(inventory.calls().len(), 1);
        gate.add_permits(1);
    };
    let (full, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(full, during)
    })
    .await
    .expect("the gated walk ends once its gate opens");
    assert!(full.unwrap().into_inner().full_evidence.is_some());
    assert_eq!(inventory.calls().len(), 1);
}

/// What a preview must leave as it found it on one row: its lifecycle, when
/// it entered it, and when the row was last written.
fn row_witness(
    service: &SandboxManagerService,
    id: &str,
) -> (SandboxStatus, String, Option<String>) {
    let row = service.lookup_sandbox(id).unwrap();
    let entered =
        crate::db::read::state_changed_at_witness(&service.db.lock().unwrap(), id).unwrap();
    (row.state, row.updated_at, entered)
}

/// A preview of a node with a started VM reports the suspend an evacuating
/// drain would start, `MOVING` and `running`, and seals nothing: the node
/// stays unsealed. It starts no suspend and writes nothing to the row.
/// Node-manager is asked nothing.
#[tokio::test]
async fn a_preview_seals_nothing_starts_nothing_and_writes_nothing() {
    let conn = crate::db::test_conn();
    let id = started_sandbox(&conn);
    let inventory = orphan_inventory(complete_inventory_page());
    let service = service_with_node_manager(conn, &inventory);
    let before = row_witness(&service, &id);
    // Through the call, the host's cache disk decides whether the suspend
    // waits for disk room; either is the drain's own work on the VM.
    let report = previewed(service.preview_drain_node(preview_request()).await.unwrap());
    assert_eq!(kinds(&report.pending), [kind(&id, WireWait::Moving, true)]);
    assert!(report.blocked.is_empty(), "{report:?}");
    assert_eq!(service.activation_seal.status().sealed_generation, None);
    assert_eq!(
        crate::db::read::activation_seal(&service.db.lock().unwrap()).unwrap(),
        None
    );

    // A suspend started now would wait here, in flight, for this lock.
    let wake_lock = service.auto_lifecycle.wake_lock(&id);
    let held = wake_lock.lock_owned().await;
    let report = service
        .finish_preview(DrainScans::default(), work_of(&service))
        .unwrap();
    assert_eq!(kinds(&report.pending), [kind(&id, WireWait::Moving, true)]);
    assert!(service.drain_actions.running().is_empty());
    assert!(
        service.active_state_transition_methods().is_empty(),
        "{:?}",
        service.active_state_transition_methods()
    );
    drop(held);

    assert_eq!(row_witness(&service, &id), before);
    assert_eq!(inventory.calls(), Vec::<String>::new());
}

/// A preview opens no scan of node-manager's orphan inventory, which a drain
/// call shares with every other caller on the node, and says so: a cache
/// directory no row accounts for, which blocks a drain call, doesn't show in
/// a preview. The drain call on the same node still reads it.
#[tokio::test]
async fn a_preview_opens_no_orphan_inventory_scan() {
    let inventory = orphan_inventory(
        pplx_space_node_mgr_client::proto::ListOrphanCandidatesResponse {
            orphaned_cache_dirs: vec!["/space/cache/sandboxes/sbx-orphan".into()],
            ..complete_inventory_page()
        },
    );
    let service = service_with_node_manager(crate::db::test_conn(), &inventory);
    for _ in 0..2 {
        let report = previewed(service.preview_drain_node(preview_request()).await.unwrap());
        assert!(finished(&report), "{report:?}");
        assert_eq!(inventory.calls(), Vec::<String>::new());
    }
    assert_eq!(service.activation_seal.status().sealed_generation, None);

    let report = drained(
        service
            .drain_node(drain_request(7, EVACUATE))
            .await
            .unwrap(),
        7,
    );
    assert_eq!(
        report.blocked,
        [DrainBlocked {
            reason: "orphan cache directory /space/cache/sandboxes/sbx-orphan".into(),
        }]
    );
    assert_eq!(inventory.calls(), ["ListOrphanCandidates"]);
}

/// A preview finds a drain finished only when it found nothing pending and
/// nothing blocked: on an empty node, and not once a scan blocks or a
/// stopped row, which the drain doesn't move, is pending.
#[tokio::test]
async fn a_preview_finds_a_drain_finished_only_with_nothing_pending_or_blocked() {
    let conn = crate::db::test_conn();
    let service = SandboxManagerService::for_test(conn);
    let empty = service
        .finish_preview(DrainScans::default(), work_of(&service))
        .unwrap();
    assert!(finished(&empty), "{empty:?}");
    let scan_failed = service
        .finish_preview(
            DrainScans {
                blocked: vec!["orphan inventory scan failed: CacheDirs: denied".into()],
                ..DrainScans::default()
            },
            work_of(&service),
        )
        .unwrap();
    assert!(
        !finished(&scan_failed) && scan_failed.pending.is_empty(),
        "{scan_failed:?}"
    );
    let stopped = insert_in_status(&service.db.lock().unwrap(), SandboxState::Stopped.into());
    let waiting = service
        .finish_preview(DrainScans::default(), work_of(&service))
        .unwrap();
    assert!(!finished(&waiting));
    assert_eq!(
        (kinds(&waiting.pending), waiting.blocked),
        (vec![kind(&stopped, WireWait::External, false)], Vec::new())
    );
    assert_eq!(waiting.pending[0].reason, super::planner::STOPPED_REASON);
}

/// A sandbox in `state` as `insert_test_sandbox` writes it, on an encrypted
/// volume.
pub(super) fn insert_encrypted_sandbox(
    conn: &crate::db::Connection,
    id: &str,
    state: SandboxState,
) {
    let uuid8 = pplx_space_sandbox_model::SandboxRuntimeLabel::from_sandbox_id(id.parse().unwrap());
    insert_row(conn, id, uuid8.as_str(), "user", Some("hash"), state, true);
}

/// A row named `id` and `uuid8`, owned by `user`, in `state`, as an insert
/// writes it.
fn insert_row(
    conn: &crate::db::Connection,
    id: &str,
    uuid8: &str,
    user: &str,
    template_hash: Option<&str>,
    state: SandboxState,
    volume_encryption: bool,
) {
    let uuid8 = pplx_space_sandbox_model::SandboxRuntimeLabel::parse(uuid8).unwrap();
    let user = pplx_space_accounts::SandboxOwner::parse(user).unwrap();
    crate::db::insert_sandbox(
        conn,
        crate::db::InsertSandboxParams {
            guest_image: Default::default(),
            id,
            uuid8: &uuid8,
            state: state.into(),
            template: "seed",
            template_hash,
            user: &user,
            runtime: "fc",
            snapshots_enabled: false,
            rootfs_size_mb: None,
            disk_io_limits: Default::default(),
            pool_template: None,
            volume_encryption,
            process_env: &BTreeMap::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: crate::db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
    )
    .unwrap();
}

/// Suspended `id` pinning `artifact`, a full suspend checkpoint whose backup
/// completed when `backed_up`.
fn insert_suspended_row(conn: &crate::db::Connection, id: &str, artifact: &str, backed_up: bool) {
    insert_row(conn, id, "uuid8", "u", None, SandboxState::Suspended, false);
    assert!(
        crate::db::adopt_suspended_local_artifact_preserving_updated_at(
            conn,
            id,
            artifact.parse().unwrap(),
            "/tmp/a",
        )
        .unwrap(),
        "suspended {id} must take the pin"
    );
    if backed_up {
        crate::db::mark_local_artifact_backup_completed(conn, artifact).unwrap();
    }
}

/// A row in `status`, as the store would hold it: a cleanup's teardown
/// transition carries the completion that leads to it.
fn insert_in_status(conn: &crate::db::Connection, status: SandboxStatus) -> String {
    use crate::db::CleanupCompletion;
    use crate::state::Teardown;
    let id = pplx_space_sandbox_model::SandboxId::new().to_string();
    let insert = |state: SandboxStatus| {
        crate::service::tests::service_tests::insert_test_sandbox(conn, &id, state);
    };
    match status {
        SandboxStatus::Unowned(lifecycle) => {
            insert(SandboxState::Started.into());
            crate::db::test_fixtures::state_write_fixtures::write_status(conn, &id, lifecycle);
        }
        // An insert stores a cleanup over `stopping`, which carries no intent.
        SandboxStatus::Owned {
            teardown: Teardown::Stopping,
            ..
        } => insert(status),
        // The cleanup writers record the intent that leads to the teardown.
        SandboxStatus::Owned { teardown, cleanup } => {
            let (completion, keep_filesystem) = match teardown {
                Teardown::Deleting => (CleanupCompletion::DeleteRow, false),
                Teardown::Suspending => (CleanupCompletion::MarkSuspended, true),
                Teardown::Stopping => unreachable!("inserted above"),
            };
            insert(teardown.lifecycle().into());
            let reason = "drain preview fixture";
            match cleanup {
                CleanupState::Required => {
                    crate::db::mark_cleanup_required(conn, &id, keep_filesystem, completion, reason)
                        .unwrap()
                }
                CleanupState::Failed => {
                    crate::db::mark_cleanup_failed(conn, &id, keep_filesystem, completion, reason)
                        .unwrap()
                        .then_some(())
                        .expect("the cleanup failure is recorded")
                }
            }
        }
    }
    id
}

/// Delete `sandbox_id` as the Delete RPC does: admission's `deleting` and
/// intent, then the row-intent completion that removes the row.
fn delete_sandbox(conn: &crate::db::Connection, sandbox_id: &str) {
    use crate::db::CleanupCompletion;
    let tx = crate::db::Transaction::immediate(conn).unwrap();
    crate::db::update_state_superseding_activation_in_transaction(
        &tx,
        sandbox_id,
        SandboxState::Deleting,
    )
    .unwrap();
    crate::db::set_cleanup_intent(&tx, sandbox_id, false, CleanupCompletion::DeleteRow)
        .unwrap()
        .then_some(())
        .expect("the Delete persists its intent");
    tx.commit().unwrap();
    let crate::db::CompleteRowIntentCleanupDisposition::Applied =
        crate::db::complete_row_intent_cleanup_for_job(
            conn,
            sandbox_id,
            CleanupCompletion::DeleteRow,
            None,
            None,
            None,
        )
        .unwrap()
    else {
        panic!("the Delete of {sandbox_id} completes");
    };
}

/// One item of a report: a blocked entry's reason, or a pending entry's
/// sandbox, kind and `running`.
type Item = (Option<String>, Option<String>, Option<(WireWait, bool)>);

fn items(report: &DrainReport) -> Vec<Item> {
    let mut items: Vec<_> = report
        .blocked
        .iter()
        .map(|entry| (None, Some(entry.reason.clone()), None))
        .chain(report.pending.iter().map(|entry| {
            (
                Some(entry.sandbox_id.clone()),
                None,
                Some((entry.wait(), entry.running)),
            )
        }))
        .collect();
    items.sort();
    items
}

/// Compare a cheap preview to a live pass over the same rows and scans,
/// cancelling before the work it started runs. Return the live report.
async fn preview_then_drain(service: &SandboxManagerService, scans: DrainScans) -> DrainReport {
    let preview = service
        .finish_preview(scans.clone(), work_of(service))
        .unwrap();
    service.begin_drain(7, EVACUATE).unwrap();
    let first = service.activation_seal.status();
    let drain = service
        .finish_drain(7, &first, scans, work_of(service))
        .await;
    // The work the call started runs only once this test yields, and finds
    // the drain over.
    service.cancel_drain(7).unwrap();
    service.drain_actions.wait_idle().await;
    let by_sandbox = |pending: &[DrainPending]| {
        let mut pending = pending.to_vec();
        pending.sort_by(|left, right| left.sandbox_id.cmp(&right.sandbox_id));
        pending
    };
    assert_eq!(
        by_sandbox(&preview.pending),
        by_sandbox(&drain.pending),
        "a preview reports what the drain call does"
    );
    assert_eq!(items(&preview), items(&drain));
    drain
}

/// Every status a row can be in, a row and a warm-pool member each, and
/// every arm that comes from elsewhere (an encrypted stopped sandbox, a
/// local-only artifact without a row, an orphan directory, a failed scan
/// and a refused suspend): a preview reports each item as a drain call over
/// the same rows and scans does, and as the planner's table says. Only the
/// node-wide items are blocked.
#[tokio::test]
async fn a_preview_reports_every_arm_as_a_drain_call_does() {
    use SandboxState as S;
    use SandboxStatus::{Owned, Unowned};
    let blocked = |reason: &str| -> Item { (None, Some(reason.to_owned()), None) };
    let pending = |id: &str, wait: WireWait, running: bool| -> Item {
        (Some(id.to_owned()), None, Some((wait, running)))
    };
    let conn = crate::db::test_conn();
    let mut expected = Vec::new();
    for status in SandboxStatus::all() {
        let id = insert_in_status(&conn, status);
        let running = status == Unowned(S::Started);
        expected.extend(match status {
            Unowned(S::Started | S::Paused) => Some(pending(&id, WireWait::Moving, running)),
            // A v2 drain doesn't move a stopped sandbox.
            Unowned(S::Stopped) => Some(pending(&id, WireWait::External, false)),
            Owned {
                cleanup: CleanupState::Failed,
                ..
            } => Some(pending(&id, WireWait::External, false)),
            // Its row pins no artifact, so nothing proves it durable.
            Unowned(S::Suspended) => Some(pending(&id, WireWait::Moving, false)),
            Unowned(S::Failed) => None,
            _ => Some(pending(&id, WireWait::External, false)),
        });
        let member = insert_in_status(&conn, status);
        crate::db::set_pool_template(&conn, &member, Some("seed")).unwrap();
        if status.cleanup() == Some(CleanupState::Failed) {
            expected.push(pending(&member, WireWait::External, false));
        } else if may_hold_vm(status) {
            expected.push(pending(&member, WireWait::External, running));
        }
    }
    // Unlike an ordinary failed row, this one retains the only filesystem
    // after a failed suspend, even with no VM or artifact left to upload.
    let retained_ids = [None, Some("seed")].map(|pool| {
        let retained = insert_in_status(&conn, S::Failed.into());
        crate::db::set_pool_template(&conn, &retained, pool).unwrap();
        crate::db::test_fixtures::other_release::failed_after_suspend_publication_failure(
            &conn, &retained,
        );
        expected.push(pending(&retained, WireWait::External, false));
        retained
    });
    let encrypted = pplx_space_sandbox_model::SandboxId::new().to_string();
    insert_encrypted_sandbox(&conn, &encrypted, S::Stopped);
    expected.push(pending(&encrypted, WireWait::External, false));
    let gone = pplx_space_sandbox_model::SandboxId::new().to_string();
    insert_named_artifact(&conn, &gone, NAMED_ARTIFACT, "kept", "/tmp/a", false);
    expected.push(blocked(&format!(
        "local-only artifact {NAMED_ARTIFACT} of sandbox {gone} has no sandbox row"
    )));
    let orphan = pplx_space_sandbox_model::SandboxId::new().to_string();
    let scan_failure = "orphan inventory scan failed: CacheDirs: denied";
    expected.push(blocked(&format!("orphan cache directory {orphan}")));
    expected.push(blocked(scan_failure));
    let scans = DrainScans {
        blocked: vec![scan_failure.into()],
        orphan_dirs: vec![(orphan.clone(), format!("orphan cache directory {orphan}"))],
    };
    expected.sort();
    let service = SandboxManagerService::for_test(conn);
    let report = preview_then_drain(&service, scans).await;
    assert_eq!(items(&report), expected);
    for id in retained_ids {
        let entry = report.pending.iter().find(|p| p.sandbox_id == id).unwrap();
        assert_eq!(
            entry.reason_code(),
            crate::proto::DrainPendingReason::LifecycleSettling
        );
    }

    // A node whose snapshots need file-backed memory refuses every suspend.
    let conn = crate::db::test_conn();
    let refused = insert_in_status(&conn, S::Started.into());
    let service = SandboxManagerService::new_with_config(
        conn,
        crate::service::SandboxManagerServiceOptions::for_test(),
        crate::config::SandboxConfig {
            hugepages: true,
            ..Default::default()
        },
    );
    let report = preview_then_drain(&service, DrainScans::default()).await;
    assert_eq!(
        items(&report),
        [pending(&refused, WireWait::External, true)]
    );
    assert!(
        report.pending[0].reason.ends_with(
            "can't be made durable: snapshot restore requires file-backed memory; set \
             hugepages = false"
        ),
        "the refusal is the reason: {report:?}"
    );
}

/// A preview reads when each row entered its state from the store, as a
/// drain does, and judges nothing by it: a row in a transition the drain
/// doesn't drive, and a warm-pool member, both in their state for a long
/// time, are pending with that stamp, for the control plane to judge.
#[tokio::test]
async fn a_preview_reports_when_each_row_entered_its_state() {
    use pplx_space_sandbox_model::SandboxId;
    let conn = crate::db::test_conn();
    let stuck = SandboxId::new().to_string();
    let pool_member = SandboxId::new().to_string();
    crate::service::tests::service_tests::insert_test_sandbox(
        &conn,
        &stuck,
        SandboxState::Restoring,
    );
    crate::service::tests::service_tests::insert_test_sandbox(
        &conn,
        &pool_member,
        SandboxState::Started,
    );
    let long_ago = crate::db::now_epoch_i64().unwrap() - 3600;
    crate::db::test_fixtures::aged::every_sandbox_state_changed_at(&conn, &long_ago.to_string());
    crate::db::set_pool_template(&conn, &pool_member, Some("seed")).unwrap();
    let service = SandboxManagerService::for_test(conn);
    let since = Some(prost_types::Timestamp {
        seconds: long_ago,
        nanos: 0,
    });
    let mut expected = vec![
        (stuck.clone(), WireWait::External, false, since),
        (pool_member.clone(), WireWait::External, true, since),
    ];
    expected.sort_by(|left, right| left.0.cmp(&right.0));
    let stamped = |pending: Vec<DrainPending>| {
        let mut pending: Vec<_> = pending
            .into_iter()
            .map(|entry| {
                (
                    entry.sandbox_id.clone(),
                    entry.wait(),
                    entry.running,
                    entry.since,
                )
            })
            .collect();
        pending.sort_by(|left, right| left.0.cmp(&right.0));
        pending
    };

    let preview = service
        .finish_preview(DrainScans::default(), work_of(&service))
        .unwrap();
    assert!(preview.blocked.is_empty(), "{preview:?}");
    assert_eq!(stamped(preview.pending), expected);

    service.begin_drain(7, EVACUATE).unwrap();
    let first = service.activation_seal.status();
    let drain = service
        .finish_drain(7, &first, DrainScans::default(), work_of(&service))
        .await;
    assert!(drain.blocked.is_empty(), "{drain:?}");
    assert_eq!(stamped(drain.pending), expected);
}

fn full_preview_request() -> Request<PreviewDrainNodeRequest> {
    crate::service::activation_support::internal_request(PreviewDrainNodeRequest {
        include_orphan_inventory: true,
    })
}

/// Every status a row can carry, as a lone non-pool row with nothing pinned
/// or running: its evidence and what the planner reports it pending for. The
/// expectations match with no wildcard arm, so a new lifecycle, teardown or
/// cleanup doesn't compile until its case is written; the sweep is over
/// `SandboxStatus::all()` and must reach every lifecycle and cleanup on the
/// wire, so a lifecycle missing from that list fails it.
#[test]
fn preview_types_preserve_lifecycle_cleanup_and_planner_reasons() {
    use crate::proto::{
        DrainPendingReason as R, SandboxCleanupState as C, SandboxLifecycleState as L,
    };
    use crate::state::Teardown;
    use SandboxState as S;

    fn expected(status: SandboxStatus) -> (L, C, Option<R>) {
        match status {
            SandboxStatus::Unowned(state) => {
                let (lifecycle, reason) = match state {
                    S::Creating => (L::Creating, Some(R::LifecycleSettling)),
                    S::Created => (L::Created, Some(R::LifecycleSettling)),
                    S::Starting => (L::Starting, Some(R::LifecycleSettling)),
                    S::Started => (L::Started, Some(R::DrainWork)),
                    S::Stopping => (L::Stopping, Some(R::LifecycleSettling)),
                    S::Stopped => (L::Stopped, Some(R::Stopped)),
                    S::Deleting => (L::Deleting, Some(R::LifecycleSettling)),
                    S::Pausing => (L::Pausing, Some(R::LifecycleSettling)),
                    S::Paused => (L::Paused, Some(R::DrainWork)),
                    S::Resuming => (L::Resuming, Some(R::LifecycleSettling)),
                    S::Checkpointing => (L::Checkpointing, Some(R::LifecycleSettling)),
                    S::Suspending => (L::Suspending, Some(R::LifecycleSettling)),
                    // Nothing pinned: the drain publishes its snapshot.
                    S::Suspended => (L::Suspended, Some(R::DrainWork)),
                    S::Restoring => (L::Restoring, Some(R::LifecycleSettling)),
                    S::Quarantined => (L::Quarantined, Some(R::Quarantined)),
                    // Nothing pinned to keep: finished, not pending.
                    S::Failed => (L::Failed, None),
                };
                (lifecycle, C::Unspecified, reason)
            }
            SandboxStatus::Owned { teardown, cleanup } => {
                let lifecycle = match teardown {
                    Teardown::Stopping => L::Stopping,
                    Teardown::Deleting => L::Deleting,
                    Teardown::Suspending => L::Suspending,
                };
                let (cleanup, reason) = match cleanup {
                    CleanupState::Required => (C::Required, R::LifecycleSettling),
                    CleanupState::Failed => (C::Failed, R::CleanupFailed),
                };
                (lifecycle, cleanup, Some(reason))
            }
        }
    }

    let mut lifecycles = BTreeSet::new();
    let mut cleanups = BTreeSet::new();
    for status in SandboxStatus::all() {
        let (lifecycle, cleanup, reason) = expected(status);
        let row = row("sandbox", status);
        let evidence = row.evidence();
        assert_eq!(evidence.lifecycle(), lifecycle, "{status}");
        assert_eq!(evidence.cleanup(), cleanup, "{status}");
        let report = report(
            plan(&[row], &PlanInputs::default()),
            &BTreeMap::new(),
            &BTreeSet::new(),
        );
        let reasons: Vec<_> = report.pending.iter().map(|p| p.reason_code()).collect();
        assert_eq!(reasons, Vec::from_iter(reason), "{status}");
        lifecycles.insert(lifecycle);
        cleanups.insert(cleanup);
    }
    // The wire enums' values are small; scanning past them finds nothing.
    let wire = 0..=i32::from(u8::MAX);
    let wire_lifecycles: BTreeSet<_> = wire
        .clone()
        .filter_map(|value| L::try_from(value).ok())
        .filter(|lifecycle| *lifecycle != L::Unspecified)
        .collect();
    let wire_cleanups: BTreeSet<_> = wire.filter_map(|value| C::try_from(value).ok()).collect();
    assert_eq!(lifecycles, wire_lifecycles);
    assert_eq!(cleanups, wire_cleanups);
}

#[tokio::test]
async fn full_preview_walks_pages_suppresses_owned_dirs_and_changes_nothing() {
    use crate::proto::DrainFindingCode as F;
    use pplx_space_node_mgr_client::proto::{
        DIAGNOSTIC_ORPHAN_START, ListOrphanCandidatesRequest as Q,
        ListOrphanCandidatesResponse as P,
    };
    let conn = crate::db::test_conn();
    let id = started_sandbox(&conn);
    let orphan = pplx_space_sandbox_model::SandboxId::new().to_string();
    let gone = pplx_space_sandbox_model::SandboxId::new().to_string();
    crate::db::test_fixtures::corrupt::artifact_row_without_sandbox(&conn, &gone, NAMED_ARTIFACT);
    let owned = id.clone();
    let orphan_dir = format!("/space/cache/sandboxes/{orphan}");
    // Another spelling of the owned row's id is another directory.
    let respelled_dir = format!("/space/cache/sandboxes/{}", id.to_uppercase());
    let respelled = respelled_dir.clone();
    let asked = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let tokens = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let inventory = crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary("ListOrphanCandidates", {
            let tokens = std::sync::Arc::clone(&tokens);
            move |q: Q| {
                tokens.lock().unwrap().push(q.page_token.clone());
                // The first ask of each page is refused with a retryable
                // text, written as an old node-manager sends it: busy on the
                // start page, capacity on the continuation.
                let refusal = match asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                    0 => Some("orphan inventory is busy; retry"),
                    2 => Some("node diagnostic capacity exhausted; retry"),
                    _ => None,
                };
                if let Some(refusal) = refusal {
                    return Err(Status::resource_exhausted(refusal));
                }
                match q.page_token.as_str() {
                    DIAGNOSTIC_ORPHAN_START => Ok(P {
                        orphaned_cache_dirs: vec![
                            format!("/space/cache/sandboxes/{owned}"),
                            orphan_dir.clone(),
                            respelled.clone(),
                        ],
                        next_page_token: "opaque-next".into(),
                        ..P::default()
                    }),
                    "opaque-next" => Ok(P {
                        complete: true,
                        orphan_inventory_coverage: Some(valid_orphan_coverage()),
                        orphaned_processes: vec!["123:unknown".into(), format!("124:{owned}")],
                        ..P::default()
                    }),
                    _ => panic!("unexpected inventory request"),
                }
            }
        })
        .serve();
    let service = service_with_node_manager(conn, &inventory);
    let before = row_witness(&service, &id);
    let seal = service.activation_seal.status();
    let response = service
        .preview_drain_node_with_work(
            full_preview_request(),
            std::future::ready(work_of(&service)),
            std::future::ready(Ok(None)),
        )
        .await
        .unwrap()
        .into_inner();
    let evidence = response.full_evidence.unwrap();
    let report = response.report.unwrap();
    let rowless = evidence
        .findings
        .iter()
        .find(|f| f.code() == F::RowlessArtifact)
        .unwrap();
    assert_eq!(report.blocked.last().unwrap().reason, rowless.detail);
    // The receipt and the report keep the same findings.
    let respelled_detail = format!("orphan cache directory {respelled_dir}");
    assert!(
        report.blocked.iter().any(|b| b.reason == respelled_detail),
        "{report:?}"
    );
    assert_eq!(report.blocked.len(), evidence.findings.len(), "{report:?}");
    assert_eq!(
        evidence.orphan_inventory_coverage,
        Some(crate::proto::DrainOrphanInventoryCoverage {
            gateway_run_dirs: crate::proto::DrainOrphanResourceState::Enumerated.into(),
            root_forward_chain: crate::proto::DrainOrphanResourceState::Absent.into(),
        })
    );
    assert_eq!(evidence.rows.len(), 1);
    assert_eq!(evidence.rows[0].sandbox_id, id);
    // This generic row has NULL pool_template; only local presence is reported.
    assert!(service.lookup_sandbox(&id).unwrap().pool_template.is_none());
    assert!(!evidence.rows[0].pool_member);
    assert_eq!(
        evidence
            .findings
            .iter()
            .map(|f| f.code())
            .collect::<Vec<_>>(),
        [
            F::OrphanCacheDir,
            F::OrphanCacheDir,
            F::OrphanProcess,
            F::OrphanProcess,
            F::RowlessArtifact
        ]
    );
    assert_eq!(
        evidence.findings[0].sandbox_id.as_deref(),
        Some(orphan.as_str())
    );
    assert_eq!(evidence.findings[1].sandbox_id, None);
    assert_eq!(evidence.findings[1].detail, respelled_detail);
    assert_eq!(evidence.findings[2].sandbox_id, None);
    assert_eq!(
        evidence.findings[3].sandbox_id.as_deref(),
        Some(id.as_str())
    );
    assert_eq!(
        evidence.findings[4].sandbox_id.as_deref(),
        Some(gone.as_str())
    );
    assert_eq!(row_witness(&service, &id), before);
    assert_eq!(service.activation_seal.status(), seal);
    assert!(service.drain_actions.running().is_empty());
    assert!(service.active_state_transition_methods().is_empty());
    // A refused page is asked again with its own token.
    assert_eq!(
        *tokens.lock().unwrap(),
        [DIAGNOSTIC_ORPHAN_START; 2]
            .into_iter()
            .chain(["opaque-next"; 2])
            .collect::<Vec<_>>()
    );
    assert_eq!(inventory.calls().len(), 4);
    assert!(
        service
            .preview_drain_node(preview_request())
            .await
            .unwrap()
            .into_inner()
            .full_evidence
            .is_none()
    );
    assert_eq!(inventory.calls().len(), 4);
}

#[tokio::test]
async fn live_drain_and_full_preview_validate_orphan_inventory_pages() {
    use pplx_space_node_mgr_client::proto::{
        DIAGNOSTIC_ORPHAN_START, ListOrphanCandidatesResponse as P,
    };
    use tonic::Code::{DataLoss, Unavailable};

    // Old node-manager/decoding forwarders strip the additive coverage field.
    use prost::Message;
    #[derive(Clone, PartialEq, Message)]
    struct OldPage {
        #[prost(bool, tag = "8")]
        complete: bool,
    }
    let current = P {
        complete: true,
        orphan_inventory_coverage: Some(valid_orphan_coverage()),
        ..Default::default()
    };
    let stripped = OldPage::decode(current.encode_to_vec().as_slice())
        .unwrap()
        .encode_to_vec();
    let stripped = P::decode(stripped.as_slice()).unwrap();
    // A live drain still accepts this page; a full preview needs the coverage.
    assert!(stripped.complete);
    assert_eq!(stripped.orphan_inventory_coverage, None);

    let warned = |page: P| P {
        warnings: vec!["Nft: unreadable".into()],
        ..page
    };
    let continuation = |token: &str| P {
        next_page_token: token.into(),
        ..P::default()
    };
    let premature_complete = P {
        complete: true,
        ..continuation("next")
    };
    let premature_coverage = P {
        orphan_inventory_coverage: Some(valid_orphan_coverage()),
        ..continuation("next")
    };
    // Page served on every call, live drain finished, preview error, calls per walk.
    let mut cases = vec![
        (P::default(), false, Some(Unavailable), 1),
        (stripped, true, Some(Unavailable), 1),
        (warned(P::default()), true, Some(Unavailable), 1),
        (current.clone(), true, None, 1),
        (warned(current), false, Some(Unavailable), 1),
        (premature_complete, false, Some(DataLoss), 1),
        (premature_coverage, false, Some(DataLoss), 1),
        (
            continuation(DIAGNOSTIC_ORPHAN_START),
            false,
            Some(DataLoss),
            1,
        ),
        (continuation("repeated"), false, Some(DataLoss), 2),
    ];
    for (gateway, chain) in [(0, 1), (1, 0), (99, 1), (1, 99)] {
        cases.push((
            P {
                complete: true,
                orphan_inventory_coverage: Some(
                    pplx_space_node_mgr_client::proto::OrphanInventoryCoverage {
                        gateway_run_dirs: gateway,
                        root_forward_chain: chain,
                    },
                ),
                ..Default::default()
            },
            true,
            Some(Unavailable),
            1,
        ));
    }
    for (page, live_finished, expected, calls) in cases {
        let inventory = orphan_inventory(page.clone());
        let service = service_with_node_manager(crate::db::test_conn(), &inventory);
        let answer = service
            .preview_drain_node_with_work(
                full_preview_request(),
                std::future::ready(work_of(&service)),
                std::future::ready(Ok(None)),
            )
            .await;
        match expected {
            Some(code) => {
                let error = answer.unwrap_err();
                assert_eq!(error.code(), code, "{page:?}");
                assert_eq!(error.metadata().get(pplx_space_rpc_contracts::drain_node_signals::PREVIEW_EVIDENCE_ERROR_METADATA).unwrap(), "orphan_inventory_incomplete");
            }
            None => assert_eq!(
                answer.unwrap().into_inner().full_evidence.unwrap(),
                crate::proto::DrainPreviewEvidence {
                    orphan_inventory_coverage: Some(crate::proto::DrainOrphanInventoryCoverage {
                        gateway_run_dirs: 1,
                        root_forward_chain: 2
                    }),
                    ..Default::default()
                }
            ),
        }
        assert_eq!(inventory.calls().len(), calls, "{page:?}");
        let report = drained(
            service
                .drain_node(drain_request(7, EVACUATE))
                .await
                .unwrap(),
            7,
        );
        assert_eq!(finished(&report), live_finished, "{page:?}: {report:?}");
        assert_eq!(inventory.calls().len(), calls * 2, "{page:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn full_preview_rpc_failure_and_timeout_never_become_empty_receipts() {
    use pplx_space_node_mgr_client::proto::{
        DIAGNOSTIC_ORPHAN_START, ListOrphanCandidatesRequest as Q,
        ListOrphanCandidatesResponse as P, NODE_DIAGNOSTIC_CAPACITY_REFUSAL,
        ORPHAN_INVENTORY_BUSY_REFUSAL,
    };
    use tonic::Code;
    // Old node-managers send these bytes; renaming a constant can't change them.
    assert_eq!(
        NODE_DIAGNOSTIC_CAPACITY_REFUSAL,
        "node diagnostic capacity exhausted; retry"
    );
    assert_eq!(
        ORPHAN_INVENTORY_BUSY_REFUSAL,
        "orphan inventory is busy; retry"
    );
    // What node-manager always answers, and what the preview then answers.
    for (code, message, answered) in [
        (
            Code::ResourceExhausted,
            "inventory refused",
            Code::ResourceExhausted,
        ),
        // A full scan table isn't retryable.
        (
            Code::ResourceExhausted,
            "orphan diagnostic capacity exhausted",
            Code::ResourceExhausted,
        ),
        (
            Code::InvalidArgument,
            "inventory refused",
            Code::InvalidArgument,
        ),
        (Code::Unavailable, "inventory refused", Code::Unavailable),
        (
            Code::DeadlineExceeded,
            "never answers",
            Code::DeadlineExceeded,
        ),
        // Retryable refusals are asked again only until the deadline.
        (
            Code::ResourceExhausted,
            "orphan inventory is busy; retry",
            Code::DeadlineExceeded,
        ),
        (
            Code::ResourceExhausted,
            "node diagnostic capacity exhausted; retry",
            Code::DeadlineExceeded,
        ),
    ] {
        let inventory = crate::node_manager_transport::fake::FakeNodeManager::default()
            .unary_async("ListOrphanCandidates", move |q: Q| async move {
                assert_eq!(q.page_token, DIAGNOSTIC_ORPHAN_START);
                if code == Code::DeadlineExceeded {
                    std::future::pending::<()>().await;
                }
                Err::<P, _>(Status::new(code, message))
            })
            .serve();
        let service = service_with_node_manager(crate::db::test_conn(), &inventory);
        let started = tokio::time::Instant::now();
        let error = service
            .preview_drain_node_with_work(
                full_preview_request(),
                std::future::ready(work_of(&service)),
                std::future::ready(Ok(None)),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code(), answered, "{message}");
        assert_eq!(
            error
                .metadata()
                .get(pplx_space_rpc_contracts::drain_node_signals::PREVIEW_EVIDENCE_ERROR_METADATA)
                .unwrap(),
            "orphan_inventory_incomplete"
        );
        if answered == Code::DeadlineExceeded {
            // A refusal that lasts until the deadline is named, not a hang.
            let expected = if code == Code::DeadlineExceeded {
                "orphan inventory deadline exceeded".to_owned()
            } else {
                format!("orphan inventory deadline exceeded; node-manager last answered: {message}")
            };
            assert_eq!(error.message(), expected);
            assert!(started.elapsed() >= ORPHAN_INVENTORY_DEADLINE);
            assert!(started.elapsed() < ORPHAN_INVENTORY_DEADLINE + Duration::from_secs(1));
        } else {
            assert_eq!(error.message(), message);
        }
        let retried = code != answered;
        assert_eq!(inventory.calls().len() > 1, retried, "{message}");
    }
}

#[tokio::test]
async fn full_preview_rejects_failed_final_pages_and_unstable_or_unreadable_rows() {
    use pplx_space_node_mgr_client::proto::{
        DIAGNOSTIC_ORPHAN_START, ListOrphanCandidatesRequest as Q,
        ListOrphanCandidatesResponse as P,
    };
    let inventory = crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary("ListOrphanCandidates", |q: Q| {
            Ok(if q.page_token == DIAGNOSTIC_ORPHAN_START {
                P {
                    next_page_token: "final".into(),
                    ..P::default()
                }
            } else {
                assert_eq!(q.page_token, "final");
                P::default()
            })
        })
        .serve();
    let conn = crate::db::test_conn();
    let id = started_sandbox(&conn);
    let service = service_with_node_manager(conn, &inventory);
    assert_eq!(
        service
            .preview_drain_node_with_work(
                full_preview_request(),
                std::future::ready(work_of(&service)),
                std::future::ready(Ok(None)),
            )
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unavailable
    );
    assert_eq!(inventory.calls().len(), 2);
    let first = service.read_plan_reads().unwrap();
    crate::db::test_fixtures::crashed::lifecycle_moved_under_caller(
        &service.db.lock().unwrap(),
        &id,
        crate::state::SandboxState::Paused,
    );
    assert_eq!(
        service
            .finish_full_preview(
                first,
                service.activation_seal.status(),
                OrphanFindings::default(),
                work_of(&service),
                Ok(None),
            )
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Aborted
    );
    service
        .db
        .lock()
        .unwrap()
        .execute_batch("ALTER TABLE sandboxes RENAME TO hidden_sandboxes")
        .unwrap();
    let error = service
        .preview_drain_node_with_work(
            full_preview_request(),
            std::future::ready(work_of(&service)),
            std::future::ready(Ok(None)),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal);
    assert_eq!(
        error
            .metadata()
            .get(pplx_space_rpc_contracts::drain_node_signals::PREVIEW_EVIDENCE_ERROR_METADATA)
            .unwrap(),
        "node_read_failed"
    );
    let _busy = service.drain_actions.enter_full_preview().unwrap();
    let error = service
        .preview_drain_node_with_work(
            full_preview_request(),
            std::future::ready(work_of(&service)),
            std::future::ready(Ok(None)),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Aborted);
    assert_eq!(
        error
            .metadata()
            .get(pplx_space_rpc_contracts::drain_node_signals::PREVIEW_EVIDENCE_ERROR_METADATA)
            .unwrap(),
        "recheck_required"
    );
    assert_eq!(
        inventory.calls().len(),
        2,
        "strict planner read fails before opening a scan"
    );
}

/// A runtime for a test service's background loops, shut down without
/// waiting for them: a loop that waits for a held database, as the
/// watchdog's sweep does, never stops the test's own runtime, which runs the
/// call, its deadline and the node-manager.
struct BackgroundRuntime(Option<tokio::runtime::Runtime>);

impl BackgroundRuntime {
    /// One worker, its threads named `name`.
    fn named(name: &str) -> Self {
        Self(Some(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_name(name)
                .enable_all()
                .build()
                .unwrap(),
        ))
    }

    /// What `build` builds, its background loops spawned here.
    fn build<T>(&self, build: impl FnOnce() -> T) -> T {
        let _entered = self.0.as_ref().unwrap().enter();
        build()
    }
}

impl Drop for BackgroundRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

/// A confirm whose read under the artifact locks stalls, here inside the
/// database, doesn't hold the call past its timeout: the preview answers
/// `DeadlineExceeded` while the stalled confirm holds the row's lock, and
/// once the stall ends the read, given up, stops before its next step and
/// drops the lock.
///
/// The stall is the first statement run on a thread other than the call's
/// and the background loops': the confirm's blocking thread, whose first
/// statement is its read, after it has taken the lock. The test waits for it
/// as an event, after the answer, within a bound.
#[tokio::test]
async fn a_stalled_full_preview_confirm_answers_by_its_deadline_and_frees_the_locks() {
    use crate::db::fixture::{TraceEvent, TraceEventCodes};
    use pplx_space_node_mgr_client::proto::ListOrphanCandidatesResponse as P;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Mutex, OnceLock, mpsc};
    const BACKGROUND: &str = "full-preview-stall-test-background";
    struct Stall {
        stalled: tokio::sync::oneshot::Sender<()>,
        released: mpsc::Receiver<()>,
    }
    static STALL: Mutex<Option<Stall>> = Mutex::new(None);
    static CALL_THREAD: OnceLock<std::thread::ThreadId> = OnceLock::new();
    static COUNTING: AtomicBool = AtomicBool::new(false);
    static JOB_LOOKUPS: AtomicUsize = AtomicUsize::new(0);
    // The confirm's first statement waits there, holding the database, until
    // the test releases it: its read under the lock can't go on. While
    // counting, its upload-job lookups are counted.
    fn stall_the_confirm(event: TraceEvent<'_>) {
        let thread = std::thread::current();
        if thread.name() == Some(BACKGROUND) || CALL_THREAD.get() == Some(&thread.id()) {
            return;
        }
        if let TraceEvent::Stmt(_, sql) = event
            && COUNTING.load(Ordering::SeqCst)
            && sql.contains("FROM jobs")
        {
            JOB_LOOKUPS.fetch_add(1, Ordering::SeqCst);
        }
        let stall = STALL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(Stall { stalled, released }) = stall {
            let _ = stalled.send(());
            // Bounded, so a confirm that blocks the call fails rather than hangs.
            let _ = released.recv_timeout(Duration::from_secs(3));
        }
    }
    CALL_THREAD.set(std::thread::current().id()).unwrap();
    let inventory = orphan_inventory(P {
        complete: true,
        orphan_inventory_coverage: Some(valid_orphan_coverage()),
        ..P::default()
    });
    let mut conn = crate::db::test_conn();
    let id = started_sandbox(&conn);
    // A pinned snapshot without a durable copy: a read that goes on past its
    // scans looks up its upload job.
    insert_suspended_row(&conn, "sbx-a", FULL_ARTIFACT, false);
    conn.trace_v2(TraceEventCodes::SQLITE_TRACE_STMT, Some(stall_the_confirm))
        .unwrap();
    let background = BackgroundRuntime::named(BACKGROUND);
    let mut service = background.build(|| service_with_node_manager(conn, &inventory));
    let mut actions = DrainActions::default();
    actions.call_timeout = Duration::from_secs(1);
    service.drain_actions = std::sync::Arc::new(actions);
    let (stalled, stall_seen) = tokio::sync::oneshot::channel();
    let (release, released) = mpsc::channel();
    *STALL.lock().unwrap() = Some(Stall { stalled, released });
    let read_lock = || {
        service
            .write_gate
            .try_lock_for_read(&id, crate::service::write_gate::Reader::Test)
    };
    assert!(
        read_lock().is_some(),
        "the row's lock is free before the call"
    );

    let started = std::time::Instant::now();
    let error = service
        .preview_drain_node_with_work(
            full_preview_request(),
            std::future::ready(work_of(&service)),
            std::future::ready(Ok(None)),
        )
        .await
        .expect_err("the stalled preview answered");
    let elapsed = started.elapsed();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error:?}");
    assert!(elapsed < Duration::from_secs(2), "{elapsed:?}");
    assert_eq!(
        error
            .metadata()
            .get(pplx_space_rpc_contracts::drain_node_signals::PREVIEW_EVIDENCE_ERROR_METADATA)
            .unwrap(),
        "orphan_inventory_incomplete"
    );
    tokio::time::timeout(Duration::from_secs(2), stall_seen)
        .await
        .expect("the confirm stalled in its read under the lock within 2 s")
        .unwrap();
    assert!(read_lock().is_none(), "the stalled confirm holds its lock");

    // Given up when the call ended, the read finishes its scans and stops
    // before it looks up `sbx-a`'s upload job.
    COUNTING.store(true, Ordering::SeqCst);
    release.send(()).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while read_lock().is_none() {
        assert!(std::time::Instant::now() < deadline, "the lock stayed held");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    COUNTING.store(false, Ordering::SeqCst);
    assert_eq!(
        JOB_LOOKUPS.load(Ordering::SeqCst),
        0,
        "the stalled confirm's read, given up, looked up no upload job"
    );
    assert!(service.read_plan_reads_while(|| false).is_err());
}

/// A full preview whose database is held from its orphan walk onward still
/// answers `DeadlineExceeded` by its deadline: nothing on the call's own
/// path waits for the database between the walk and the confirm, whose read
/// waits on its blocking thread, holding the row's lock. Once the hold ends,
/// the lock is free.
#[tokio::test]
async fn a_full_preview_whose_database_is_held_after_its_walk_answers_by_its_deadline() {
    use pplx_space_node_mgr_client::proto::{
        ListOrphanCandidatesRequest as Q, ListOrphanCandidatesResponse as P,
    };
    use std::sync::{Arc, Mutex, mpsc};
    let (walked, walk_seen) = mpsc::channel::<()>();
    let (held, hold_seen) = tokio::sync::oneshot::channel::<()>();
    let hold_seen = Arc::new(Mutex::new(Some(hold_seen)));
    // The walk answers only once the database is held.
    let inventory = crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary_async("ListOrphanCandidates", move |_: Q| {
            let walked = walked.clone();
            let hold_seen = hold_seen.lock().unwrap().take();
            async move {
                let _ = walked.send(());
                if let Some(hold_seen) = hold_seen {
                    let _ = hold_seen.await;
                }
                Ok(P {
                    complete: true,
                    orphan_inventory_coverage: Some(valid_orphan_coverage()),
                    ..P::default()
                })
            }
        })
        .serve();
    let conn = crate::db::test_conn();
    let id = started_sandbox(&conn);
    let background = BackgroundRuntime::named("full-preview-hold-test-background");
    let mut service = background.build(|| service_with_node_manager(conn, &inventory));
    let mut actions = DrainActions::default();
    actions.call_timeout = Duration::from_secs(1);
    service.drain_actions = std::sync::Arc::new(actions);
    let (release, released) = mpsc::channel::<()>();
    let holder = std::thread::spawn({
        let db = service.db.clone();
        move || {
            walk_seen
                .recv_timeout(Duration::from_secs(2))
                .expect("the preview started its orphan walk within 2 s");
            let _held = db.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let _ = held.send(());
            // Bounded, so a call that waits for the database answers late
            // rather than hangs.
            let _ = released.recv_timeout(Duration::from_secs(3));
        }
    });
    let read_lock = || {
        service
            .write_gate
            .try_lock_for_read(&id, crate::service::write_gate::Reader::Test)
    };
    assert!(
        read_lock().is_some(),
        "the row's lock is free before the call"
    );

    let started = std::time::Instant::now();
    let error = service
        .preview_drain_node_with_work(
            full_preview_request(),
            std::future::ready(work_of(&service)),
            std::future::ready(Ok(None)),
        )
        .await
        .expect_err("the preview answered with its database held");
    let elapsed = started.elapsed();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error:?}");
    assert!(elapsed < Duration::from_secs(2), "{elapsed:?}");
    assert_eq!(
        error
            .metadata()
            .get(pplx_space_rpc_contracts::drain_node_signals::PREVIEW_EVIDENCE_ERROR_METADATA)
            .unwrap(),
        "orphan_inventory_incomplete"
    );
    assert!(
        read_lock().is_none(),
        "the confirm holds the row's lock while it waits for the held database"
    );

    let _ = release.send(());
    holder.join().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while read_lock().is_none() {
        assert!(std::time::Instant::now() < deadline, "the lock stayed held");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert!(service.read_plan_reads().is_ok(), "the database is free");
}

/// A read given up ([`SandboxManagerService::read_plan_reads_while`]) asks
/// before it waits for the database, before each upload job's lookup and
/// each row's reads, and at the end. A false at any check fails the read and
/// stops it there: every later check answers false, though the predicate
/// answers true again, so the next upload or row loop asks once and reads
/// nothing.
#[tokio::test]
async fn a_read_plan_reads_given_up_stops_at_its_check() {
    use std::cell::Cell;
    const ROWS: usize = 3;
    const UPLOADS: usize = 2;
    let conn = crate::db::test_conn();
    let ids: Vec<String> = (0..ROWS).map(|_| started_sandbox(&conn)).collect();
    for n in 0..UPLOADS {
        let artifact = pplx_space_snapshot_model::LocalArtifactId::new().to_string();
        insert_named_artifact(
            &conn,
            &ids[0],
            &artifact,
            &format!("local-{n}"),
            "/tmp/a",
            false,
        );
    }
    let service = SandboxManagerService::new_with_options(
        conn,
        crate::service::SandboxManagerServiceOptions::for_test(),
    );
    let checks = 1 + UPLOADS + ROWS + 1;
    let asked = Cell::new(0);
    let reads = service
        .read_plan_reads_while(|| {
            asked.set(asked.get() + 1);
            true
        })
        .unwrap();
    assert_eq!(reads.rows.len(), ROWS);
    assert_eq!(asked.get(), checks);
    for k in 1..=checks {
        let asked = Cell::new(0);
        let read = service.read_plan_reads_while(|| {
            asked.set(asked.get() + 1);
            asked.get() != k
        });
        assert!(read.is_err(), "false at check {k}");
        // Past check `k`: nothing before the database; the rows' first check
        // and the end after an upload's; the end after a row's.
        let after = match k {
            1 => 0,
            k if k <= 1 + UPLOADS => 2,
            k if k <= 1 + UPLOADS + ROWS => 1,
            _ => 0,
        };
        assert_eq!(asked.get(), k + after, "false at check {k}");
    }
}

/// A drain call whose confirm stalls on its read under the artifact locks,
/// here inside the database's scans, answers `DeadlineExceeded` by its
/// timeout while the confirm still holds a finished row's lock, and starts
/// nothing: the upload its plan asks for never runs, nor is it queued. Once
/// the stall ends the read, given up, drops the lock, and the next call
/// confirms the finished row and starts the upload.
///
/// The service's background loops run on a runtime of their own, so one
/// that waits for the stalled database, as the watchdog's sweep does, never
/// stops the runtime that runs the call and its deadline. The stall is the
/// first statement run on a thread other than the call's and the background
/// loops': the confirm's blocking thread, whose first statement is its read,
/// after it has taken the lock; the lookups counted are that thread's too.
#[tokio::test]
async fn a_stalled_drain_confirm_answers_by_its_deadline_and_starts_nothing() {
    use crate::db::fixture::{TraceEvent, TraceEventCodes};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Mutex, OnceLock, mpsc};
    struct Stall {
        stalled: mpsc::Sender<()>,
        released: mpsc::Receiver<()>,
    }
    static STALL: Mutex<Option<Stall>> = Mutex::new(None);
    static COUNTING: AtomicBool = AtomicBool::new(false);
    static JOB_LOOKUPS: AtomicUsize = AtomicUsize::new(0);
    static CALL_THREAD: OnceLock<std::thread::ThreadId> = OnceLock::new();
    const BACKGROUND: &str = "drain-stall-test-background";
    // The confirm's first statement waits there, holding the database, until
    // the test releases it. While counting, its upload-job lookups are
    // counted.
    fn stall_the_confirm(event: TraceEvent<'_>) {
        let thread = std::thread::current();
        if thread.name() == Some(BACKGROUND) || CALL_THREAD.get() == Some(&thread.id()) {
            return;
        }
        if let TraceEvent::Stmt(_, sql) = event
            && COUNTING.load(Ordering::SeqCst)
            && sql.contains("FROM jobs")
        {
            JOB_LOOKUPS.fetch_add(1, Ordering::SeqCst);
        }
        let stall = STALL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(Stall { stalled, released }) = stall {
            let _ = stalled.send(());
            // Bounded, so a confirm that blocks the call fails rather than hangs.
            let _ = released.recv_timeout(Duration::from_secs(3));
        }
    }
    CALL_THREAD.set(std::thread::current().id()).unwrap();
    let node_manager = orphan_inventory(complete_inventory_page());
    let mut conn = crate::db::test_conn();
    // A failed row, finished, and a suspended one whose pinned snapshot has
    // no durable copy, which the drain uploads.
    insert_row(
        &conn,
        "sbx-f",
        "uuid9",
        "u",
        None,
        SandboxState::Failed,
        false,
    );
    insert_suspended_row(&conn, "sbx-a", FULL_ARTIFACT, false);
    conn.trace_v2(TraceEventCodes::SQLITE_TRACE_STMT, Some(stall_the_confirm))
        .unwrap();
    let background = BackgroundRuntime::named(BACKGROUND);
    let mut service = background.build(|| service_with_node_manager(conn, &node_manager));
    let mut actions = DrainActions::default();
    actions.call_timeout = Duration::from_secs(1);
    service.drain_actions = std::sync::Arc::new(actions);
    let (stalled, stall_seen) = mpsc::channel();
    let (release, released) = mpsc::channel();
    *STALL.lock().unwrap() = Some(Stall { stalled, released });
    let read_lock = || {
        service
            .write_gate
            .try_lock_for_read("sbx-f", crate::service::write_gate::Reader::Test)
    };
    assert!(
        read_lock().is_some(),
        "the row's lock is free before the call"
    );

    let begun = std::time::Instant::now();
    let error = service
        .drain_node(drain_request(7, EVACUATE))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error:?}");
    assert!(
        begun.elapsed() < Duration::from_millis(2500),
        "{:?}",
        begun.elapsed()
    );
    // The answer may come just before the stall, once the confirm's read has
    // passed its last check before the database.
    stall_seen
        .recv_timeout(Duration::from_secs(2))
        .expect("the confirm stalled in its read under the lock within 2 s");
    assert!(read_lock().is_none(), "the stalled confirm holds its lock");
    assert!(service.drain_actions.running().is_empty());

    // Given up, the read finishes its scans and stops before it looks up
    // `sbx-a`'s upload job, which its pinned artifact without a durable copy
    // would otherwise have it do.
    COUNTING.store(true, Ordering::SeqCst);
    release.send(()).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while read_lock().is_none() {
        assert!(std::time::Instant::now() < deadline, "the lock stayed held");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    COUNTING.store(false, Ordering::SeqCst);
    assert_eq!(
        JOB_LOOKUPS.load(Ordering::SeqCst),
        0,
        "the read given up looked up no upload job"
    );
    assert!(service.drain_actions.running().is_empty());
    assert!(service.drain_actions.failures(7).is_empty());
    assert!(
        !service.upload_job_active(FULL_ARTIFACT),
        "no upload is queued"
    );

    let report = drained(
        service
            .drain_node(drain_request(7, EVACUATE))
            .await
            .unwrap(),
        7,
    );
    assert_eq!(
        kinds(&report.pending),
        [kind("sbx-a", WireWait::Moving, false)]
    );
    assert_eq!(
        running_kinds(&service).get("sbx-a"),
        Some(&DrainAction::Upload)
    );
    service.drain_actions.wait_idle().await;
}

/// A drain confirm given up ([`SandboxManagerService::confirm_rows_while`])
/// asks before each row's lock, inside its read and before each row's
/// comparison. A false at any check stops it there, confirming nothing, and
/// drops every lock it took; every later check answers false, though the
/// predicate answers true again.
#[tokio::test]
async fn a_drain_confirm_given_up_stops_at_its_check_and_drops_its_locks() {
    use std::cell::Cell;
    const ROWS: usize = 2;
    let conn = crate::db::test_conn();
    insert_row(
        &conn,
        "sbx-f",
        "uuid9",
        "u",
        None,
        SandboxState::Failed,
        false,
    );
    insert_row(
        &conn,
        "sbx-g",
        "uuid7",
        "u",
        None,
        SandboxState::Failed,
        false,
    );
    let service = SandboxManagerService::for_test(conn);
    let reads = service.read_plan_reads().unwrap();
    let confirm = |wanted: &dyn Fn() -> bool| {
        service.confirm_rows_while(
            &reads.rows,
            &reads.inputs.local_only,
            &reads.inputs.pending_backups,
            wanted,
        )
    };
    // The locks, the read's (before the database, each row's reads, the
    // end), then the comparisons.
    let checks = ROWS + (1 + ROWS + 1) + ROWS;
    let asked = Cell::new(0);
    let confirmed = confirm(&|| {
        asked.set(asked.get() + 1);
        true
    });
    assert_eq!(confirmed, Some(Vec::new()));
    assert_eq!(asked.get(), checks);
    for k in 1..=checks {
        let asked = Cell::new(0);
        let given_up = confirm(&|| {
            asked.set(asked.get() + 1);
            asked.get() != k
        });
        assert_eq!(given_up, None, "false at check {k}");
        assert_eq!(asked.get(), k, "false at check {k}");
        for id in ["sbx-f", "sbx-g"] {
            assert!(
                service
                    .write_gate
                    .try_lock_for_read(id, crate::service::write_gate::Reader::Test)
                    .is_some(),
                "false at check {k}: {id}'s lock is free"
            );
        }
    }
}

#[tokio::test]
async fn full_preview_refuses_failed_enabled_disk_reads() {
    use super::rpc::read_disk_headroom;
    use pplx_space_node_disk_admission::{CacheDiskAdmissionConfig, CacheDiskProbeError};
    for worker_failure in [false, true] {
        let disk = read_disk_headroom(CacheDiskAdmissionConfig::default(), move || {
            assert!(!worker_failure, "synthetic disk worker failure");
            Err(CacheDiskProbeError::Statvfs)
        })
        .await;
        assert!(disk.is_err());
        let service = SandboxManagerService::for_test(crate::db::test_conn());
        let disk = disk.map_err(Arc::new);
        let mut work = work_of(&service);
        work.disk_headroom = disk.clone();
        let cheap = service
            .finish_preview(DrainScans::default(), work.clone())
            .unwrap();
        assert!(cheap.pending.is_empty() && cheap.blocked.is_empty());
        assert_eq!(
            service
                .read_plan_reads()
                .unwrap()
                .with_work(work)
                .inputs
                .disk_headroom,
            Some(0)
        );
        // The confirm's own reading failed, whatever the first one read.
        let error = service
            .finish_full_preview(
                service.read_plan_reads().unwrap(),
                service.activation_seal.status(),
                OrphanFindings::default(),
                work_of(&service),
                disk,
            )
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::Internal);
        assert_eq!(
            error
                .metadata()
                .get(pplx_space_rpc_contracts::drain_node_signals::PREVIEW_EVIDENCE_ERROR_METADATA)
                .unwrap(),
            "node_read_failed"
        );
        assert!(std::error::Error::source(&error).is_some());
    }
    let disabled = CacheDiskAdmissionConfig {
        enabled: false,
        ..CacheDiskAdmissionConfig::default()
    };
    assert_eq!(
        read_disk_headroom(disabled, || panic!("disabled probe must not run"))
            .await
            .unwrap(),
        None
    );
}

/// A full preview plans its receipt with the cache disk as read after the
/// orphan inventory walk, not as read before it: a started sandbox is
/// reported waiting for its suspend when the second reading has room for
/// its snapshot, and for disk room when only the first one had.
#[tokio::test]
async fn full_preview_plans_with_the_disk_read_after_the_orphan_walk() {
    use crate::proto::DrainPendingReason as R;
    let conn = crate::db::test_conn();
    let id = started_sandbox(&conn);
    let inventory = orphan_inventory(
        pplx_space_node_mgr_client::proto::ListOrphanCandidatesResponse {
            complete: true,
            orphan_inventory_coverage: Some(valid_orphan_coverage()),
            ..Default::default()
        },
    );
    let service = service_with_node_manager(conn, &inventory);
    let snapshot = service.read_plan_reads().unwrap().rows[0].snapshot_bytes;
    assert!(snapshot > 0);
    for (first, fresh, reason) in [
        (snapshot, snapshot, R::DrainWork),
        (snapshot, snapshot - 1, R::DiskSpace),
        (snapshot - 1, snapshot, R::DrainWork),
    ] {
        let mut work = work_of(&service);
        work.disk_headroom = Ok(Some(first));
        let response = service
            .preview_drain_node_with_work(
                full_preview_request(),
                std::future::ready(work),
                std::future::ready(Ok(Some(fresh))),
            )
            .await
            .unwrap()
            .into_inner();
        assert!(response.full_evidence.is_some());
        let report = response.report.unwrap();
        assert!(report.blocked.is_empty(), "{report:?}");
        assert_eq!(
            report
                .pending
                .iter()
                .map(|entry| (entry.sandbox_id.as_str(), entry.reason_code()))
                .collect::<Vec<_>>(),
            [(id.as_str(), reason)],
            "first {first}, fresh {fresh}: {report:?}"
        );
    }
}

/// With disk admission enabled, a full preview whose cache disk read after
/// the orphan walk fails is refused as one whose first read failed: with
/// `Internal`, the failure as its source and the node-read evidence mark.
/// The first failure refuses it before the walk.
#[tokio::test]
async fn full_preview_refuses_a_failed_disk_read_after_the_orphan_walk() {
    use super::rpc::read_disk_headroom;
    use pplx_space_node_disk_admission::{CacheDiskAdmissionConfig, CacheDiskProbeError};
    let failed = || async {
        read_disk_headroom(CacheDiskAdmissionConfig::default(), || {
            Err(CacheDiskProbeError::Statvfs)
        })
        .await
        .map_err(Arc::new)
    };
    for (first_fails, walks) in [(false, 1), (true, 0)] {
        let inventory = orphan_inventory(
            pplx_space_node_mgr_client::proto::ListOrphanCandidatesResponse {
                complete: true,
                orphan_inventory_coverage: Some(valid_orphan_coverage()),
                ..Default::default()
            },
        );
        let conn = crate::db::test_conn();
        started_sandbox(&conn);
        let service = service_with_node_manager(conn, &inventory);
        let mut work = work_of(&service);
        work.disk_headroom = if first_fails {
            failed().await
        } else {
            Ok(Some(u64::MAX))
        };
        let error = service
            .preview_drain_node_with_work(
                full_preview_request(),
                std::future::ready(work),
                failed(),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::Internal, "{error:?}");
        assert_eq!(
            error
                .metadata()
                .get(pplx_space_rpc_contracts::drain_node_signals::PREVIEW_EVIDENCE_ERROR_METADATA)
                .unwrap(),
            "node_read_failed"
        );
        assert!(std::error::Error::source(&error).is_some());
        assert_eq!(inventory.calls().len(), walks);
    }
}

fn valid_orphan_coverage() -> pplx_space_node_mgr_client::proto::OrphanInventoryCoverage {
    use pplx_space_node_mgr_client::proto::{OrphanInventoryCoverage, OrphanResourceState as S};
    OrphanInventoryCoverage {
        gateway_run_dirs: S::Enumerated.into(),
        root_forward_chain: S::Absent.into(),
    }
}
