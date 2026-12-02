//! Work of the drain's that keeps failing is started again on a bounded
//! backoff: eligible again at once after a single failure, so the next call
//! retries it, then five seconds from the end of the second failure in a row
//! under the generation, doubling with each further one, up to five minutes.

use std::sync::{Arc, OnceLock};

use tonic::Status;

use super::*;
use crate::proto::DrainPendingReason;
use crate::service::tests::service_tests::insert_test_sandbox;

/// The drain calls' cadence, as the control plane drives them.
const CALL_EVERY: Duration = Duration::from_secs(5);

/// The calls over two minutes of drain, one every [`CALL_EVERY`].
const CALLS: u64 = 24;

/// How long each drain suspend takes on the drain's clock: node-manager
/// moves the clock on this much before it refuses the suspend's `SyncGuest`.
const SUSPEND_TAKES: Duration = Duration::from_secs(1);

/// The rule the schedules below follow: after the first failure work is
/// eligible at once, and after the n-th failure in a row (n >= 2) it is
/// eligible 5 s × 2^(n−2) from that failure's end. The calls come on a fixed
/// tick, call k at 5k s on the drain's clock ([`CALL_EVERY`]) unless a test
/// says otherwise, however long the work took.
///
/// The calls, by index, that start work which fails every time and takes
/// some time under one tick, as every attempt does; for a suspend taking
/// [`SUSPEND_TAKES`]:
/// - call 0 (0 s) fails at 1 s, eligible at once;
/// - call 1 (5 s) fails at 6 s, eligible at 11 s;
/// - call 3 (15 s) fails at 16 s, eligible at 26 s;
/// - call 6 (30 s) fails at 31 s, eligible at 51 s;
/// - call 11 (55 s) fails at 56 s, eligible at 96 s;
/// - call 20 (100 s) fails at 101 s, eligible at 181 s, after the last call.
const BACKED_OFF_CALLS: [u64; 6] = [0, 1, 3, 6, 11, 20];

/// The calls of the upload test, which come [`UPLOAD_CALL_EVERY`] apart:
/// an upload fails as soon as it starts, so on a five-second tick its next
/// eligible time would fall exactly on a call. The calls, by index, that
/// start it: 0 (0 s), 1 (3 s, eligible at 8 s), 3 (9 s, 19 s), 7 (21 s,
/// 41 s), 14 (42 s, 82 s, after the last call at 69 s).
const UPLOAD_CALLS: [u64; 5] = [0, 1, 3, 7, 14];

/// The upload test's call tick ([`UPLOAD_CALLS`]).
const UPLOAD_CALL_EVERY: Duration = Duration::from_secs(3);

/// A paused VM, live, on a node whose node-manager refuses every
/// `SyncGuest` after [`SUSPEND_TAKES`] of the drain's clock: each drain
/// suspend of it fails before its capture and rolls it back to paused, so
/// the next one finds it paused again.
fn node_whose_suspends_fail() -> (
    SandboxManagerService,
    crate::node_manager_transport::fake::ServedNodeManager,
    String,
) {
    let served: Arc<OnceLock<SandboxManagerService>> = Arc::default();
    let clock = Arc::clone(&served);
    let node_manager = crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary(
            "SyncGuest",
            move |_: pplx_space_node_mgr_client::proto::SyncGuestRequest| {
                if let Some(service) = clock.get() {
                    service.drain_actions.advance(SUSPEND_TAKES);
                }
                Err::<pplx_space_node_mgr_client::proto::SyncGuestResponse, _>(
                    Status::failed_precondition("the sandbox's runtime is gone"),
                )
            },
        )
        .serve();
    let conn = crate::db::test_conn();
    let orphan = pplx_space_sandbox_model::SandboxId::new().to_string();
    insert_test_sandbox(&conn, &orphan, SandboxState::Paused);
    let service = SandboxManagerService::new_with_options(
        conn,
        crate::service::SandboxManagerServiceOptions {
            node_manager: node_manager.connector(),
            sandbox_runtime_live: Arc::new(|_| true),
            ..crate::service::SandboxManagerServiceOptions::for_test()
        },
    );
    assert!(served.set(service.clone()).is_ok());
    (service, node_manager, orphan)
}

/// How many suspends the drain started: each asks node-manager to sync
/// the guest first.
fn suspends(node_manager: &crate::node_manager_transport::fake::ServedNodeManager) -> usize {
    node_manager
        .calls()
        .iter()
        .filter(|method| *method == "SyncGuest")
        .count()
}

/// An evacuating `DrainNode` call under `generation`, beside a cache disk it
/// doesn't measure, once what it started has ended.
async fn drain_call(service: &SandboxManagerService, generation: u64) -> DrainReport {
    let first = service.begin_drain(generation, EVACUATE).unwrap();
    let report = service
        .finish_drain(generation, &first, DrainScans::default(), work_of(service))
        .await;
    service.drain_actions.wait_idle().await;
    report
}

/// `sandbox_id`'s one pending entry as `(wait, reason code)`.
fn entry(report: &DrainReport, sandbox_id: &str) -> (WireWait, DrainPendingReason) {
    let entries: Vec<_> = report
        .pending
        .iter()
        .filter(|entry| entry.sandbox_id == sandbox_id)
        .map(|entry| (entry.wait(), entry.reason_code()))
        .collect();
    match entries.as_slice() {
        [entry] => *entry,
        _ => panic!("{sandbox_id} is not pending once: {report:?}"),
    }
}

/// An evacuating call under `generation` ([`drain_call`]), then the drain's
/// clock moved on to the next call's tick, `every` after this one started,
/// whatever its work took.
async fn call_on_tick(
    service: &SandboxManagerService,
    generation: u64,
    every: Duration,
) -> DrainReport {
    let started = service.drain_actions.now();
    let report = drain_call(service, generation).await;
    let took = service
        .drain_actions
        .now()
        .saturating_duration_since(started);
    service.drain_actions.advance(every.saturating_sub(took));
    report
}

/// The indices of the calls, of [`CALLS`] made `every` apart on the drain's
/// clock, at which `started` grew: the calls that started the work it
/// counts. Each call's report is checked with `report`.
async fn starts(
    service: &SandboxManagerService,
    generation: u64,
    every: Duration,
    started: impl Fn() -> usize,
    report: impl Fn(&DrainReport),
) -> Vec<u64> {
    let mut at = Vec::new();
    for call in 0..CALLS {
        let before = started();
        report(&call_on_tick(service, generation, every).await);
        if started() > before {
            at.push(call);
        }
    }
    at
}

/// A VM whose drain suspend fails on every attempt, as an orphan's does
/// whose capture the control plane keeps refusing, is suspended on the
/// backoff's schedule over two minutes of calls every five seconds, not on
/// every call, and is reported moving, the drain's work, throughout. Each
/// suspend takes a second, so a single failure must not push its retry past
/// the next call. A new generation starts from no failures: its first call
/// suspends it again, and so does the next one.
#[tokio::test]
async fn a_suspend_that_keeps_failing_is_started_again_on_the_backoff() {
    let (service, node_manager, orphan) = node_whose_suspends_fail();
    let moving = |report: &DrainReport| {
        assert_eq!(
            entry(report, &orphan),
            (WireWait::Moving, DrainPendingReason::DrainWork),
            "{report:?}"
        );
    };
    let at = starts(&service, 7, CALL_EVERY, || suspends(&node_manager), moving).await;
    assert_eq!(at, BACKED_OFF_CALLS, "the calls that started a suspend");
    assert_eq!(
        service.lookup_sandbox(&orphan).unwrap().state,
        SandboxStatus::from(SandboxState::Paused),
        "each failed suspend rolled the live VM back"
    );

    service.cancel_drain(7).unwrap();
    let before = suspends(&node_manager);
    for _ in 0..2 {
        moving(&call_on_tick(&service, 8, CALL_EVERY).await);
    }
    assert_eq!(
        suspends(&node_manager) - before,
        2,
        "a new generation suspends it at once, and again on the next call"
    );
}

/// The upload of a suspended sandbox's pin whose job the backup worker gave
/// up on is started again on the same schedule. Each start reads the failed
/// job and enqueues the upload again, which here is refused at once (this
/// node has no cluster-api wiring to register a backup with): one failure of
/// the drain's per start, as a re-enqueue that the worker gives up on again
/// is. The count is the drain's own, `attempts`, one per finished action.
#[tokio::test]
async fn an_upload_whose_job_gave_up_is_started_again_on_the_backoff() {
    let conn = crate::db::test_conn();
    insert_suspended_row(&conn, "sbx-u", FULL_ARTIFACT, false);
    let job_id = pplx_space_accounts::JobId::new();
    let artifact: pplx_space_snapshot_model::LocalArtifactId = FULL_ARTIFACT.parse().unwrap();
    pplx_space_common_jobs::db::insert_job(
        conn.raw(),
        pplx_space_common_jobs::db::InsertJob {
            job_id: &job_id,
            kind: crate::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND,
            payload: "{}",
            subject_id: Some("sbx-u"),
            dedup_key: Some(&crate::snapshot_upload_jobs::artifact_backup_dedup_key(
                artifact,
            )),
            max_attempts: 1,
            traceparent: None,
            priority: pplx_space_common_jobs::JobPriority::default(),
        },
    )
    .unwrap();
    pplx_space_common_jobs::db::fail_job_permanent(
        conn.raw(),
        &job_id,
        "cluster-api rejected begin_artifact_backup (NotFound)",
        None,
    )
    .unwrap();
    let (service, _) = sealed_service_with(conn, 7);
    let uploads = || {
        service
            .drain_actions
            .failures(7)
            .get(&("sbx-u".to_owned(), DrainAction::Upload))
            .map_or(0, |last| usize::try_from(last.attempts).unwrap())
    };
    let moving = |report: &DrainReport| {
        assert_eq!(
            entry(report, "sbx-u"),
            (WireWait::Moving, DrainPendingReason::DrainWork),
            "{report:?}"
        );
    };
    let at = starts(&service, 7, UPLOAD_CALL_EVERY, uploads, moving).await;
    assert_eq!(at, UPLOAD_CALLS, "the calls that started an upload");
}

/// After a single failure there is no wait; after `n >= 2` failures in a
/// row it is 5 s doubled `n - 2` times, at most five minutes, however many
/// failures there were.
#[test]
fn the_backoff_doubles_from_five_seconds_up_to_five_minutes() {
    let backoffs: Vec<u64> = (1..=10).map(|n| retry_backoff(n).as_secs()).collect();
    assert_eq!(backoffs, [0, 5, 10, 20, 40, 80, 160, 300, 300, 300]);
    assert_eq!(retry_backoff(u32::MAX), DRAIN_RETRY_BACKOFF_CAP);
    assert_eq!(retry_backoff(2), DRAIN_RETRY_BACKOFF_BASE);
    assert_eq!(retry_backoff(0), Duration::ZERO);
}

/// A failure counts one more in a row for its kind of work on the sandbox,
/// and puts its next start a backoff after it, never more than five minutes
/// after; a success of that kind clears the count, and another kind's
/// failures are its own.
#[test]
fn a_success_clears_its_kinds_count() {
    let actions = DrainActions::default();
    assert!(actions.failures(7).is_empty());
    let fail = |kind| {
        assert!(actions.start("a", runs(kind)));
        actions.finish(7, "a", Some("refused".into()));
    };
    let attempts = |kind| {
        actions
            .failures(7)
            .get(&("a".to_owned(), kind))
            .map(|last| last.attempts)
    };
    for _ in 0..12 {
        fail(DrainAction::Suspend);
    }
    fail(DrainAction::Upload);
    assert_eq!(attempts(DrainAction::Suspend), Some(12));
    assert_eq!(attempts(DrainAction::Upload), Some(1));
    let retry_at = actions.failures(7)[&("a".to_owned(), DrainAction::Suspend)].retry_at;
    assert!(
        retry_at <= actions.now() + DRAIN_RETRY_BACKOFF_CAP,
        "the cap holds after twelve failures"
    );

    assert!(actions.start("a", runs(DrainAction::Suspend)));
    actions.finish(7, "a", None);
    assert_eq!(attempts(DrainAction::Suspend), None, "a success clears it");
    assert_eq!(
        attempts(DrainAction::Upload),
        Some(1),
        "another kind's stays"
    );
    fail(DrainAction::Suspend);
    assert_eq!(
        attempts(DrainAction::Suspend),
        Some(1),
        "counted again from one"
    );
}

/// A VM whose suspend failed is held back, pending as the drain's work with
/// its last failure and when it is tried next, until its backoff has passed,
/// and holds no window slot meanwhile: with one slot, another VM's suspend
/// takes it. Once due, it starts again, behind the work with no failure.
#[test]
fn a_backing_off_suspend_holds_no_slot_and_says_when_it_is_tried_next() {
    let now = std::time::Instant::now();
    let rows = [
        row("a", SandboxState::Paused),
        row("b", SandboxState::Paused),
    ];
    let inputs = |retry_in: Duration, window: usize| PlanInputs {
        window,
        failures: BTreeMap::from([(
            ("a".to_owned(), DrainAction::Suspend),
            DrainFailure {
                reason: "refused".to_owned(),
                artifact: None,
                attempts: 3,
                retry_at: now + retry_in,
            },
        )]),
        now,
        ..PlanInputs::default()
    };

    for window in [1, 2] {
        let backing_off = plan(&rows, &inputs(Duration::from_millis(2_500), window));
        assert_eq!(backing_off.actions, [suspend("b")], "window {window}");
        assert_eq!(
            waits(&backing_off),
            expect(&[("b", "suspend"), ("a", "suspend")])
        );
        let a = &backing_off.pending[1];
        assert_eq!(
            (a.wait.reason_code(), a.wait.kind()),
            (
                crate::proto::DrainPendingReason::DrainWork,
                crate::proto::DrainWait::Moving
            )
        );
        assert_eq!(
            a.reason.as_deref(),
            Some("the last suspend failed: refused; next attempt eligible in 3s")
        );
    }

    let due = plan(&rows, &inputs(Duration::ZERO, 2));
    assert_eq!(due.actions, [suspend("b"), suspend("a")]);
    assert_eq!(
        reason_of(&due, "a", "suspend").as_deref(),
        Some("the last suspend failed: refused")
    );
    let one_slot = plan(&rows, &inputs(Duration::ZERO, 1));
    assert_eq!(one_slot.actions, [suspend("b")]);
    assert_eq!(
        waits(&one_slot),
        expect(&[("b", "suspend"), ("a", "queued")])
    );

    // Ahead of the work that holds no VM in the window's order, a VM that
    // is backing off still leaves the one slot to a snapshot's publication.
    let behind = [
        row("a", SandboxState::Paused),
        row("c", SandboxState::Suspended),
    ];
    let published = plan(&behind, &inputs(Duration::from_secs(1), 1));
    assert_eq!(
        published.actions,
        [PlannedAction::PublishSnapshot {
            sandbox_id: "c".into()
        }]
    );
    assert_eq!(
        waits(&published),
        expect(&[("a", "suspend"), ("c", "publish_snapshot")])
    );
}

/// The upload of another of a sandbox's artifacts, which takes no slot,
/// waits out its kind's backoff too.
#[test]
fn a_backing_off_upload_of_another_artifact_waits_too() {
    let now = std::time::Instant::now();
    let mut evacuated = row("a", SandboxState::Suspended);
    evacuated.pin = Some((FULL_ARTIFACT.into(), ArtifactKind::Full));
    let inputs = |retry_in: Duration| PlanInputs {
        local_only: LocalOnlyArtifacts::from([(
            "a".to_owned(),
            vec![(NAMED_ARTIFACT.to_owned(), ArtifactKind::Disk)],
        )]),
        failures: BTreeMap::from([(
            ("a".to_owned(), DrainAction::Upload),
            DrainFailure {
                reason: "refused".to_owned(),
                artifact: Some(NAMED_ARTIFACT.to_owned()),
                attempts: 1,
                retry_at: now + retry_in,
            },
        )]),
        now,
        ..PlanInputs::default()
    };
    let upload = PlannedAction::Upload {
        sandbox_id: "a".into(),
        artifact_id: NAMED_ARTIFACT.into(),
        kind: ArtifactKind::Disk,
    };
    let waiting = plan(
        std::slice::from_ref(&evacuated),
        &inputs(Duration::from_secs(4)),
    );
    assert!(waiting.actions.is_empty(), "{waiting:?}");
    assert_eq!(waits(&waiting), expect(&[("a", "upload")]));
    let due = plan(std::slice::from_ref(&evacuated), &inputs(Duration::ZERO));
    assert_eq!(due.actions, [upload]);
}

/// An upload's count is its artifact's: another artifact's success leaves
/// it, another artifact's failure starts the count again from one, and only
/// a success of the same artifact clears it.
#[test]
fn an_uploads_count_is_its_artifacts() {
    let actions = DrainActions::default();
    assert!(actions.failures(7).is_empty());
    let upload = |artifact: &str, failure: Option<&str>| {
        assert!(actions.start("a", runs_upload_of(artifact)));
        actions.finish(7, "a", failure.map(str::to_owned));
    };
    let last = || {
        actions
            .failures(7)
            .get(&("a".to_owned(), DrainAction::Upload))
            .map(|last| (last.artifact.clone().unwrap(), last.attempts))
    };
    upload(FULL_ARTIFACT, Some("refused"));
    upload(FULL_ARTIFACT, Some("refused"));
    assert_eq!(last(), Some((FULL_ARTIFACT.to_owned(), 2)));
    upload(NAMED_ARTIFACT, None);
    assert_eq!(last(), Some((FULL_ARTIFACT.to_owned(), 2)));
    upload(NAMED_ARTIFACT, Some("refused"));
    assert_eq!(last(), Some((NAMED_ARTIFACT.to_owned(), 1)));
    upload(FULL_ARTIFACT, None);
    assert_eq!(last(), Some((NAMED_ARTIFACT.to_owned(), 1)));
    upload(NAMED_ARTIFACT, None);
    assert_eq!(last(), None);
}

/// One artifact's upload backing off holds back only that artifact's: the
/// pass still starts the upload of another of the sandbox's artifacts, and
/// only the held-back entry says when it is eligible again.
#[test]
fn an_upload_backs_off_for_its_own_artifact_only() {
    const OTHER: &str = "01939e3e-9004-7000-8000-000000000001";
    let now = std::time::Instant::now();
    let upload_of = |artifact: &str, kind| PlannedAction::Upload {
        sandbox_id: "a".into(),
        artifact_id: artifact.into(),
        kind,
    };
    let inputs = |failed: &str, pending_pin: bool| PlanInputs {
        pending_backups: if pending_pin {
            pending("a", FULL_ARTIFACT)
        } else {
            BTreeMap::new()
        },
        local_only: LocalOnlyArtifacts::from([(
            "a".to_owned(),
            vec![
                (NAMED_ARTIFACT.to_owned(), ArtifactKind::Disk),
                (OTHER.to_owned(), ArtifactKind::Disk),
            ],
        )]),
        failures: BTreeMap::from([(
            ("a".to_owned(), DrainAction::Upload),
            DrainFailure {
                reason: "refused".to_owned(),
                artifact: Some(failed.to_owned()),
                attempts: 2,
                retry_at: now + Duration::from_secs(4),
            },
        )]),
        now,
        ..PlanInputs::default()
    };
    let held_back = Some("the last upload failed: refused; next attempt eligible in 4s");
    let mut suspended = row("a", SandboxState::Suspended);
    suspended.pin = Some((FULL_ARTIFACT.into(), ArtifactKind::Full));
    let reasons = |plan: &DrainPlan| -> Vec<Option<String>> {
        plan.pending
            .iter()
            .map(|wait| wait.reason.clone())
            .collect()
    };

    // The pin's upload backs off; the first other artifact's starts. The
    // other artifacts' entries come first, then the windowed pin's.
    let pin_failed = plan(
        std::slice::from_ref(&suspended),
        &inputs(FULL_ARTIFACT, true),
    );
    assert_eq!(
        pin_failed.actions,
        [upload_of(NAMED_ARTIFACT, ArtifactKind::Disk)]
    );
    assert!(waits(&pin_failed).iter().all(|(_, wait)| wait == "upload"));
    assert_eq!(
        reasons(&pin_failed),
        [None, None, held_back.map(str::to_owned)]
    );

    // Another artifact's upload backs off; the pin's starts.
    let other_failed = plan(
        std::slice::from_ref(&suspended),
        &inputs(NAMED_ARTIFACT, true),
    );
    assert_eq!(other_failed.actions, [pin_upload("a")]);
    assert_eq!(
        reasons(&other_failed),
        [held_back.map(str::to_owned), None, None]
    );

    // With the pin durable, the next other artifact's upload starts.
    let evacuated = plan(
        std::slice::from_ref(&suspended),
        &inputs(NAMED_ARTIFACT, false),
    );
    assert_eq!(evacuated.actions, [upload_of(OTHER, ArtifactKind::Disk)]);
    assert_eq!(reasons(&evacuated), [held_back.map(str::to_owned), None]);
}

/// While holding, a paused VM whose suspend backs off has its pending pin
/// uploaded meanwhile, as one whose suspend waits for disk does.
#[test]
fn a_held_vm_whose_suspend_backs_off_has_its_pin_uploaded() {
    let now = std::time::Instant::now();
    let mut paused = row("a", SandboxState::Paused);
    paused.pin = Some((FULL_ARTIFACT.into(), ArtifactKind::Full));
    let planned = plan(
        std::slice::from_ref(&paused),
        &holding(PlanInputs {
            pending_backups: pending("a", FULL_ARTIFACT),
            failures: BTreeMap::from([(
                ("a".to_owned(), DrainAction::Suspend),
                DrainFailure {
                    reason: "refused".to_owned(),
                    artifact: None,
                    attempts: 2,
                    retry_at: now + Duration::from_secs(5),
                },
            )]),
            now,
            ..PlanInputs::default()
        }),
    );
    assert_eq!(planned.actions, [pin_upload("a")], "{planned:?}");
    assert_eq!(waits(&planned), expect(&[("a", "suspend")]));
}

/// Work the backoff doesn't hold back says nothing of when it is next
/// eligible: an upload whose re-enqueued job is still queued or running,
/// and a held VM's pin upload whose job runs, keep their last failure alone.
#[test]
fn only_held_back_work_says_when_it_is_eligible_again() {
    let now = std::time::Instant::now();
    let inputs = PlanInputs {
        pending_backups: pending("a", FULL_ARTIFACT),
        active_uploads: BTreeSet::from([FULL_ARTIFACT.to_owned()]),
        failures: BTreeMap::from([(
            ("a".to_owned(), DrainAction::Upload),
            DrainFailure {
                reason: "refused".to_owned(),
                artifact: Some(FULL_ARTIFACT.to_owned()),
                attempts: 3,
                retry_at: now + Duration::from_secs(10),
            },
        )]),
        now,
        ..PlanInputs::default()
    };
    let mut suspended = row("a", SandboxState::Suspended);
    suspended.pin = Some((FULL_ARTIFACT.into(), ArtifactKind::Full));
    let uploading = plan(std::slice::from_ref(&suspended), &inputs);
    assert!(uploading.actions.is_empty(), "{uploading:?}");
    assert_eq!(
        reason_of(&uploading, "a", "upload").as_deref(),
        Some("the last upload failed: refused")
    );

    let mut started = row("a", SandboxState::Started);
    started.pin = Some((FULL_ARTIFACT.into(), ArtifactKind::Full));
    let held = plan(std::slice::from_ref(&started), &holding(inputs.clone()));
    assert_eq!(
        reason_of(&held, "a", "hold"),
        Some(format!("{PIN_SLOT_NOTE}; the last upload failed: refused"))
    );

    // Another artifact's upload whose job runs, beside a durable pin.
    let other = plan(
        std::slice::from_ref(&suspended),
        &PlanInputs {
            pending_backups: BTreeMap::new(),
            local_only: LocalOnlyArtifacts::from([(
                "a".to_owned(),
                vec![(NAMED_ARTIFACT.to_owned(), ArtifactKind::Disk)],
            )]),
            active_uploads: BTreeSet::from([NAMED_ARTIFACT.to_owned()]),
            failures: BTreeMap::from([(
                ("a".to_owned(), DrainAction::Upload),
                DrainFailure {
                    artifact: Some(NAMED_ARTIFACT.to_owned()),
                    ..inputs.failures[&("a".to_owned(), DrainAction::Upload)].clone()
                },
            )]),
            ..inputs
        },
    );
    assert!(other.actions.is_empty(), "{other:?}");
    assert_eq!(
        reason_of(&other, "a", "upload").as_deref(),
        Some("the last upload failed: refused")
    );
}
