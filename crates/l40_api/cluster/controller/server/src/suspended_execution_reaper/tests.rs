//! # Test matrix
//!
//! ## C — `ReconcilerConfig`
//! - C1 `c1_default_is_disabled_dry_run_with_1h_min_age`
//!
//! ## T — Tick behavior (fake presence + fake sink)
//! - T1 `t1_no_candidates_emits_empty_report`
//! - T2 `t2_missing_pod_candidates_retired_live`
//! - T3 `t3_dry_run_counts_but_never_writes`
//! - T4 `t4_present_lingering_unknown_pods_skipped`
//! - T5 `t5_raced_outcome_counted_not_retried`
//! - T6 `t6_list_error_yields_empty_report`
//! - T7 `t7_cursor_advances_and_wraps_across_ticks`
//! - T8 `t8_terminal_succeeded_pod_is_deleted_then_retired_live`
//! - T9 `t9_terminal_deletion_counts_even_when_retirement_is_refused`
//! - T10 `t10_terminal_succeeded_pod_is_verified_but_not_deleted_in_dry_run`
//! - T11 `t11_terminal_succeeded_cleanup_skip_blocks_retire`
//! - T12 `t12_terminal_failed_pod_is_audit_only`
//! - T13 `t13_terminal_pod_validation_requires_matching_identity`
//! - T14 `t14_terminal_pod_validation_requires_safe_succeeded_status`
//!
//! ## R — Postgres-backed sink (predicate + transaction semantics)
//! - R1 `r1_lists_only_aged_suspended_with_active_execution`
//! - R2 `r2_retire_clears_execution_and_placement_bookkeeping`
//! - R3 `r3_lifecycle_moved_off_suspended_skips`
//! - R4 `r4_execution_identity_changed_skips`
//! - R5 `r5_null_target_node_backfilled_from_active_node`
//! - R6 `r6_cursor_bounds_respected`
//! - R7 `r7_unproven_pin_blocks_retirement`
//! - R8 `r8_no_ready_storage_snapshot_is_not_listed_and_apply_skips`
//! - R9 `r9_activity_after_snapshot_is_not_listed_and_apply_skips`
//! - R10 `r10_newer_non_suspend_snapshot_blocks_retirement`
//! - R11 `r11_direct_rows_do_not_bound_the_sweep_or_get_listed`
//! - R12 `r12_retirement_preserves_the_pinned_restore_source`

use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxId;

use std::collections::BTreeMap;
use std::sync::Mutex as StdMutex;
use std::time::Duration;

use k8s_openapi::api::core::v1::{
    ContainerState, ContainerStateRunning, ContainerStateTerminated, ContainerStatus, Pod,
    PodStatus,
};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use pplx_space_durations::PositiveDuration;
use uuid::Uuid;

use super::*;
use pplx_space_sandbox_pod::{
    SANDBOX_EXECUTION_GENERATION_ANNOTATION, SANDBOX_ID_ANNOTATION, SANDBOX_MANAGED_BY_LABEL,
};

// -----------------------------------------------------------------
// Fakes
// -----------------------------------------------------------------

struct FakePresence {
    /// Status returned per pod name; defaults to `Missing` when absent.
    statuses: StdMutex<std::collections::HashMap<String, PodPresenceStatus>>,
    terminal_cleanup_outcomes:
        StdMutex<std::collections::HashMap<String, TerminalPodCleanupOutcome>>,
    terminal_cleanup_calls: StdMutex<Vec<(StaleExecutionCandidate, TerminalPodAction)>>,
}

impl FakePresence {
    fn all_missing() -> Self {
        Self {
            statuses: StdMutex::new(std::collections::HashMap::new()),
            terminal_cleanup_outcomes: StdMutex::new(std::collections::HashMap::new()),
            terminal_cleanup_calls: StdMutex::new(Vec::new()),
        }
    }

    fn with_status(self, pod_name: &str, status: PodPresenceStatus) -> Self {
        self.statuses
            .lock()
            .unwrap()
            .insert(pod_name.to_string(), status);
        self
    }

    fn with_terminal_cleanup_outcome(
        self,
        pod_name: &str,
        outcome: TerminalPodCleanupOutcome,
    ) -> Self {
        self.terminal_cleanup_outcomes
            .lock()
            .unwrap()
            .insert(pod_name.to_string(), outcome);
        self
    }

    fn terminal_cleanup_calls(&self) -> Vec<(StaleExecutionCandidate, TerminalPodAction)> {
        self.terminal_cleanup_calls.lock().unwrap().clone()
    }
}

impl PodPresence for FakePresence {
    async fn check_pod(&self, pod_name: &str) -> PodPresenceStatus {
        *self
            .statuses
            .lock()
            .unwrap()
            .get(pod_name)
            .unwrap_or(&PodPresenceStatus::Missing)
    }
}

impl TerminalSucceededPodCleaner for FakePresence {
    async fn prepare_terminal_succeeded_pod(
        &self,
        candidate: &StaleExecutionCandidate,
        action: TerminalPodAction,
    ) -> TerminalPodCleanupOutcome {
        self.terminal_cleanup_calls
            .lock()
            .unwrap()
            .push((candidate.clone(), action));
        if let Some(outcome) = self
            .terminal_cleanup_outcomes
            .lock()
            .unwrap()
            .get(&candidate.pod_name)
        {
            *outcome
        } else {
            match action {
                TerminalPodAction::VerifyOnly => TerminalPodCleanupOutcome::ReadyToRetire,
                TerminalPodAction::Delete => TerminalPodCleanupOutcome::DeletedAndReadyToRetire,
            }
        }
    }
}

#[derive(Default)]
struct FakeSinkState {
    /// Candidate pages returned by successive `list_candidates` calls;
    /// `None` entries produce a DB error.
    pages: Vec<Option<Vec<StaleExecutionCandidate>>>,
    /// `(after_sandbox_id, upper_bound)` per `list_candidates` call.
    list_calls: Vec<(Option<SandboxId>, SandboxId)>,
    /// Candidates passed to `retire_stale_execution`, in order.
    retire_calls: Vec<StaleExecutionCandidate>,
    /// Outcome returned for every retire call.
    retire_outcome: Option<RetireOutcome>,
    max_sandbox_id: Option<SandboxId>,
}

struct FakeSink(StdMutex<FakeSinkState>);

impl FakeSink {
    fn new(max_sandbox_id: Option<SandboxId>) -> Self {
        Self(StdMutex::new(FakeSinkState {
            retire_outcome: Some(RetireOutcome::Retired),
            max_sandbox_id,
            ..FakeSinkState::default()
        }))
    }

    fn push_page(&self, page: Option<Vec<StaleExecutionCandidate>>) {
        self.0.lock().unwrap().pages.push(page);
    }

    fn set_retire_outcome(&self, outcome: RetireOutcome) {
        self.0.lock().unwrap().retire_outcome = Some(outcome);
    }

    fn retire_calls(&self) -> Vec<StaleExecutionCandidate> {
        self.0.lock().unwrap().retire_calls.clone()
    }

    fn list_calls(&self) -> Vec<(Option<SandboxId>, SandboxId)> {
        self.0.lock().unwrap().list_calls.clone()
    }
}

impl RetireSink for FakeSink {
    async fn list_candidates(
        &self,
        _batch_size: u32,
        after_sandbox_id: Option<SandboxId>,
        upper_bound: SandboxId,
        _min_age: PositiveDuration,
    ) -> Result<Vec<StaleExecutionCandidate>, DbError> {
        let mut state = self.0.lock().unwrap();
        state.list_calls.push((after_sandbox_id, upper_bound));
        if state.pages.is_empty() {
            return Ok(Vec::new());
        }
        match state.pages.remove(0) {
            Some(page) => Ok(page),
            None => Err(DbError::from(sqlx::Error::PoolClosed)),
        }
    }

    async fn current_max_sandbox_id(&self) -> Result<Option<SandboxId>, DbError> {
        Ok(self.0.lock().unwrap().max_sandbox_id)
    }

    async fn retire_stale_execution(
        &self,
        candidate: &StaleExecutionCandidate,
    ) -> Result<RetireOutcome, DbError> {
        let mut state = self.0.lock().unwrap();
        state.retire_calls.push(candidate.clone());
        Ok(state.retire_outcome.expect("outcome configured"))
    }
}

fn test_config(dry_run: bool) -> ReconcilerConfig {
    ReconcilerConfig {
        enabled: true,
        tick: DEFAULT_TICK,
        min_age: PositiveDuration::new(Duration::from_secs(DEFAULT_MIN_AGE_SECS)).unwrap(),
        batch_size: 10,
        dry_run,
    }
}

fn candidate(pod_name: &str) -> StaleExecutionCandidate {
    StaleExecutionCandidate {
        sandbox_id: SandboxId::new(),
        generation: 1,
        pod_name: pod_name.to_string(),
        pod_uid: Some(Uuid::now_v7().to_string()),
        execution_state: "running".to_string(),
        active_node_id: Some(NodeId::new()),
        current_local_artifact_id: None,
    }
}

fn terminal_pod_for(candidate: &StaleExecutionCandidate) -> Pod {
    let mut labels = BTreeMap::new();
    labels.insert(
        SANDBOX_ID_ANNOTATION.to_string(),
        candidate.sandbox_id.to_string(),
    );
    labels.insert(
        SANDBOX_EXECUTION_GENERATION_ANNOTATION.to_string(),
        candidate.generation.to_string(),
    );
    labels.insert(
        SANDBOX_MANAGED_BY_LABEL.to_string(),
        "space-api".to_string(),
    );
    Pod {
        metadata: ObjectMeta {
            name: Some(candidate.pod_name.clone()),
            uid: candidate.pod_uid.clone(),
            labels: Some(labels),
            ..Default::default()
        },
        status: Some(PodStatus {
            phase: Some("Succeeded".to_string()),
            container_statuses: Some(vec![ContainerStatus {
                state: Some(ContainerState {
                    terminated: Some(ContainerStateTerminated::default()),
                    ..Default::default()
                }),
                ..Default::default()
            }]),
            ..Default::default()
        }),
        ..Default::default()
    }
}

// -----------------------------------------------------------------
// C — Config
// -----------------------------------------------------------------

#[test]
fn c1_default_is_disabled_dry_run_with_1h_min_age() {
    let config = ReconcilerConfig::default();
    assert!(!config.enabled, "reaper must default to disabled");
    assert!(config.dry_run, "reaper must default to dry-run");
    assert_eq!(
        config.min_age.get(),
        Duration::from_secs(DEFAULT_MIN_AGE_SECS)
    );
    assert_eq!(config.batch_size, DEFAULT_BATCH_SIZE);
}

// -----------------------------------------------------------------
// T — Tick behavior
// -----------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn t1_no_candidates_emits_empty_report() {
    let sink = FakeSink::new(Some(SandboxId::new()));
    let mut reconciler = Reconciler::new(test_config(false), FakePresence::all_missing(), sink);
    let report = reconciler.tick().await;
    assert_eq!(report, TickReport::default());
}

#[tokio::test(flavor = "current_thread")]
async fn t2_missing_pod_candidates_retired_live() {
    let sink = FakeSink::new(Some(SandboxId::new()));
    sink.push_page(Some(vec![candidate("pod-a"), candidate("pod-b")]));
    let mut reconciler = Reconciler::new(test_config(false), FakePresence::all_missing(), sink);
    let report = reconciler.tick().await;
    assert_eq!(report.scanned, 2);
    assert_eq!(report.retired, 2);
    assert_eq!(reconciler.sink.retire_calls().len(), 2);
}

#[tokio::test(flavor = "current_thread")]
async fn t3_dry_run_counts_but_never_writes() {
    let sink = FakeSink::new(Some(SandboxId::new()));
    sink.push_page(Some(vec![candidate("pod-a"), candidate("pod-present")]));
    let presence =
        FakePresence::all_missing().with_status("pod-present", PodPresenceStatus::Present);
    let mut reconciler = Reconciler::new(test_config(true), presence, sink);
    let report = reconciler.tick().await;
    assert_eq!(report.scanned, 2);
    assert_eq!(report.retired, 0);
    assert_eq!(report.dry_run_candidates, 1);
    assert!(
        reconciler.sink.retire_calls().is_empty(),
        "dry-run must never call retire_stale_execution"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn t4_present_lingering_unknown_pods_skipped() {
    let sink = FakeSink::new(Some(SandboxId::new()));
    sink.push_page(Some(vec![
        candidate("pod-present"),
        candidate("pod-lingering"),
        candidate("pod-unknown"),
    ]));
    let presence = FakePresence::all_missing()
        .with_status("pod-present", PodPresenceStatus::Present)
        .with_status("pod-lingering", PodPresenceStatus::Unready)
        .with_status("pod-unknown", PodPresenceStatus::Unknown);
    let mut reconciler = Reconciler::new(test_config(false), presence, sink);
    let report = reconciler.tick().await;
    assert_eq!(report.scanned, 3);
    assert_eq!(report.pod_present, 1);
    assert_eq!(report.pod_lingering, 1);
    assert_eq!(report.pod_unknown, 1);
    assert_eq!(report.retired, 0);
    assert!(reconciler.sink.retire_calls().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn t5_raced_outcome_counted_not_retried() {
    let sink = FakeSink::new(Some(SandboxId::new()));
    sink.push_page(Some(vec![candidate("pod-a")]));
    sink.set_retire_outcome(RetireOutcome::SkippedRaced);
    let mut reconciler = Reconciler::new(test_config(false), FakePresence::all_missing(), sink);
    let report = reconciler.tick().await;
    assert_eq!(report.raced, 1);
    assert_eq!(report.retired, 0);
    assert_eq!(reconciler.sink.retire_calls().len(), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn t6_list_error_yields_empty_report() {
    let sink = FakeSink::new(Some(SandboxId::new()));
    sink.push_page(None);
    let mut reconciler = Reconciler::new(test_config(false), FakePresence::all_missing(), sink);
    let report = reconciler.tick().await;
    assert_eq!(report, TickReport::default());
}

#[tokio::test(flavor = "current_thread")]
async fn t7_cursor_advances_and_wraps_across_ticks() {
    let upper = SandboxId::new();
    let sink = FakeSink::new(Some(upper));
    let first = candidate("pod-a");
    let first_id = first.sandbox_id;
    // Tick 1: one page. Tick 2: the cursor passes `first_id`, gets an empty
    // page, wraps, and re-lists from the start within the same tick.
    sink.push_page(Some(vec![first]));
    sink.push_page(Some(Vec::new()));
    sink.push_page(Some(Vec::new()));
    let mut reconciler = Reconciler::new(test_config(false), FakePresence::all_missing(), sink);
    let report = reconciler.tick().await;
    assert_eq!(report.retired, 1);
    let _ = reconciler.tick().await;
    let calls = reconciler.sink.list_calls();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[0], (None, upper), "sweep starts unbounded-left");
    assert_eq!(
        calls[1].0,
        Some(first_id),
        "second list resumes after the last candidate"
    );
    assert_eq!(
        calls[2].0, None,
        "after the wrap the next sweep starts from the smallest id again"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn t8_terminal_succeeded_pod_is_deleted_then_retired_live() {
    let sink = FakeSink::new(Some(SandboxId::new()));
    let terminal = candidate("pod-terminal");
    sink.push_page(Some(vec![terminal.clone()]));
    let presence = FakePresence::all_missing()
        .with_status("pod-terminal", PodPresenceStatus::TerminalSucceeded);

    let mut reconciler = Reconciler::new(test_config(false), presence, sink);
    let report = reconciler.tick().await;

    assert_eq!(report.scanned, 1);
    assert_eq!(report.terminal_deleted, 1);
    assert_eq!(report.retired, 1);
    assert_eq!(reconciler.sink.retire_calls(), vec![terminal.clone()]);
    assert_eq!(
        reconciler.presence.terminal_cleanup_calls(),
        vec![(terminal, TerminalPodAction::Delete)]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn t9_terminal_deletion_counts_even_when_retirement_is_refused() {
    for (outcome, raced, snapshot_not_current) in [
        (RetireOutcome::SkippedRaced, 1, 0),
        (RetireOutcome::SkippedSnapshotNotCurrent, 0, 1),
    ] {
        let sink = FakeSink::new(Some(SandboxId::new()));
        let terminal = candidate("pod-terminal");
        sink.push_page(Some(vec![terminal.clone()]));
        sink.set_retire_outcome(outcome);
        let presence = FakePresence::all_missing()
            .with_status("pod-terminal", PodPresenceStatus::TerminalSucceeded);

        let mut reconciler = Reconciler::new(test_config(false), presence, sink);
        let report = reconciler.tick().await;

        assert_eq!(report.terminal_deleted, 1, "{outcome:?}");
        assert_eq!(report.raced, raced);
        assert_eq!(report.snapshot_not_current, snapshot_not_current);
        assert_eq!(report.retired, 0);
        assert_eq!(reconciler.sink.retire_calls(), vec![terminal]);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn t10_terminal_succeeded_pod_is_verified_but_not_deleted_in_dry_run() {
    let sink = FakeSink::new(Some(SandboxId::new()));
    let terminal = candidate("pod-terminal");
    sink.push_page(Some(vec![terminal.clone()]));
    let presence = FakePresence::all_missing()
        .with_status("pod-terminal", PodPresenceStatus::TerminalSucceeded);

    let mut reconciler = Reconciler::new(test_config(true), presence, sink);
    let report = reconciler.tick().await;

    assert_eq!(report.terminal_deleted, 0);
    assert_eq!(report.retired, 0);
    assert_eq!(report.dry_run_candidates, 1);
    assert!(reconciler.sink.retire_calls().is_empty());
    assert_eq!(
        reconciler.presence.terminal_cleanup_calls(),
        vec![(terminal, TerminalPodAction::VerifyOnly)]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn t11_terminal_succeeded_cleanup_skip_blocks_retire() {
    let sink = FakeSink::new(Some(SandboxId::new()));
    sink.push_page(Some(vec![candidate("pod-terminal")]));
    let presence = FakePresence::all_missing()
        .with_status("pod-terminal", PodPresenceStatus::TerminalSucceeded)
        .with_terminal_cleanup_outcome(
            "pod-terminal",
            TerminalPodCleanupOutcome::Skipped(TerminalPodCleanupSkipReason::IdentityMismatch),
        );

    let mut reconciler = Reconciler::new(test_config(false), presence, sink);
    let report = reconciler.tick().await;

    assert_eq!(report.terminal_cleanup_skipped, 1);
    assert_eq!(
        report
            .terminal_cleanup_skip_reasons
            .iter()
            .find(|(reason, _)| *reason == TerminalPodCleanupSkipReason::IdentityMismatch)
            .map(|(_, count)| count),
        Some(1)
    );
    assert_eq!(
        report
            .terminal_cleanup_skip_reasons
            .iter()
            .find(|(reason, _)| *reason == TerminalPodCleanupSkipReason::DeleteFailed)
            .map(|(_, count)| count),
        Some(0)
    );
    assert_eq!(report.retired, 0);
    assert!(reconciler.sink.retire_calls().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn t12_terminal_failed_pod_is_audit_only() {
    let sink = FakeSink::new(Some(SandboxId::new()));
    sink.push_page(Some(vec![candidate("pod-failed")]));
    let presence =
        FakePresence::all_missing().with_status("pod-failed", PodPresenceStatus::TerminalFailed);

    let mut reconciler = Reconciler::new(test_config(false), presence, sink);
    let report = reconciler.tick().await;

    assert_eq!(report.pod_terminal_failed, 1);
    assert_eq!(report.retired, 0);
    assert!(reconciler.sink.retire_calls().is_empty());
    assert!(reconciler.presence.terminal_cleanup_calls().is_empty());
}

#[test]
fn t13_terminal_pod_validation_requires_matching_identity() {
    let candidate = candidate("pod-terminal");
    let pod = terminal_pod_for(&candidate);
    assert_eq!(
        validate_terminal_succeeded_pod(&SandboxPodView::from(pod.clone()), &candidate),
        Ok(())
    );

    let mut wrong_uid = pod.clone();
    wrong_uid.metadata.uid = Some("other-uid".to_string());
    assert_eq!(
        validate_terminal_succeeded_pod(&SandboxPodView::from(wrong_uid.clone()), &candidate),
        Err(TerminalPodCleanupSkipReason::IdentityMismatch)
    );

    let mut wrong_sandbox = pod.clone();
    wrong_sandbox.metadata.labels.as_mut().unwrap().insert(
        SANDBOX_ID_ANNOTATION.to_string(),
        Uuid::now_v7().to_string(),
    );
    assert_eq!(
        validate_terminal_succeeded_pod(&SandboxPodView::from(wrong_sandbox.clone()), &candidate),
        Err(TerminalPodCleanupSkipReason::IdentityMismatch)
    );

    let mut wrong_generation = pod;
    wrong_generation.metadata.labels.as_mut().unwrap().insert(
        SANDBOX_EXECUTION_GENERATION_ANNOTATION.to_string(),
        "2".to_string(),
    );
    assert_eq!(
        validate_terminal_succeeded_pod(
            &SandboxPodView::from(wrong_generation.clone()),
            &candidate
        ),
        Err(TerminalPodCleanupSkipReason::IdentityMismatch)
    );
}

#[test]
fn t14_terminal_pod_validation_requires_safe_succeeded_status() {
    let candidate = candidate("pod-terminal");
    let mut running = terminal_pod_for(&candidate);
    running.status.as_mut().unwrap().container_statuses = Some(vec![ContainerStatus {
        state: Some(ContainerState {
            running: Some(ContainerStateRunning::default()),
            ..Default::default()
        }),
        ..Default::default()
    }]);
    assert_eq!(
        validate_terminal_succeeded_pod(&SandboxPodView::from(running.clone()), &candidate),
        Err(TerminalPodCleanupSkipReason::NoLongerSucceeded)
    );

    let mut failed = terminal_pod_for(&candidate);
    failed.status.as_mut().unwrap().phase = Some("Failed".to_string());
    assert_eq!(
        validate_terminal_succeeded_pod(&SandboxPodView::from(failed.clone()), &candidate),
        Err(TerminalPodCleanupSkipReason::NoLongerSucceeded)
    );
}

// -----------------------------------------------------------------
// R — Postgres-backed sink
// -----------------------------------------------------------------

mod postgres_backed {

    use super::*;
    use crate::lifecycle_writer_test_support::relabel;
    use crate::suspended_execution_reaper::store::ExecutionDbStore;
    use pplx_space_accounts::{NodeId, OrgId, UserId};
    use pplx_space_artifact_model::ExactStorageUri;
    use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
    use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
    use pplx_space_execution_spec::DiskIoLimits;
    use pplx_space_node_model::SubstrateKind;
    use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId};
    use pplx_space_sandbox_store as sandbox_store;
    use pplx_space_sandbox_store::artifact_marker::set_current_local_artifact;
    use pplx_space_sandbox_store::create::{
        SandboxCreate, finalize_created, insert_unplaced, record_created_placement,
    };
    use pplx_space_sandbox_store::debug_reads::{ExecutionRow, executions, record};
    use pplx_space_sandbox_store::ingest::advance_published_activity;
    use pplx_space_sandbox_store::k8s_executions::claim::insert_creating_claim;
    use pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata;
    use pplx_space_sandbox_store::k8s_executions::retire::finish_generation;
    use pplx_space_sandbox_store::port_exposures::{self, BridgeObservation};
    use pplx_space_sandbox_store::restore_lease::claim_user_restore;
    use pplx_space_sandbox_store::restore_pin::{pin_restore_source, restore_pin_state};
    use pplx_space_sandbox_store::restore_source::{
        RestoreSourceMode, RestoreSourcePlacement, select_restore_source,
    };
    use pplx_space_sandbox_store::wake::record_pod_node_placement;
    use pplx_space_sandbox_test_fixtures::aged;
    use pplx_space_snapshot_model::{
        ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId, SnapshotKind, SnapshotState,
    };
    use pplx_space_snapshot_store as snapshot_store;
    use pplx_space_snapshot_store::disk_artifact::orphan_fork_copy_location;
    use pplx_space_snapshot_store::orphan_locations::delete_if_orphan;
    use pplx_space_snapshot_store::{NewSnapshot, SnapshotArtifact};
    use sqlx::PgPool;
    use time::OffsetDateTime;

    use pplx_space_test_env::TestResult;

    const HOUR_SECS: i64 = 3_600;

    /// Seed a suspended sandbox with a stale active execution: suspended for
    /// 2h, placed on-node with equal active/target node IDs, and a running
    /// execution created 3h ago with no artifact identity.
    struct StaleSandboxSpec {
        sandbox_id: SandboxId,
        managed_by: SubstrateKind,
        lifecycle: &'static str,
        /// `lifecycle_changed_at = NOW() - this`.
        lifecycle_age_secs: i64,
        active_node_id: Option<NodeId>,
        target_node_id: Option<NodeId>,
        generation: i64,
        execution_state: &'static str,
        execution_active: bool,
        /// `sandbox_k8s_executions.created_at = NOW() - this`.
        execution_age_secs: i64,
        pod_uid: Option<&'static str>,
        pod_ip: Option<&'static str>,
        durable_suspend_snapshot: bool,
        snapshot_state: SnapshotState,
        /// Whether the suspend snapshot's only storage location was detached
        /// and stamped orphaned (`snapshot_id = NULL`), as an operator prune
        /// leaves it when its snapshot delete misses after the detach.
        snapshot_location_orphaned: bool,
        /// Whether that orphaned location row was then deleted too, as the
        /// storage sweeper deletes an orphan, leaving the snapshot with no
        /// location row at all.
        snapshot_location_deleted: bool,
        last_activity_after_snapshot: bool,
        newer_non_suspend_snapshot: bool,
    }

    impl StaleSandboxSpec {
        fn stale(sandbox_id: SandboxId, node_id: NodeId) -> Self {
            Self {
                sandbox_id,
                managed_by: SubstrateKind::Kubernetes,
                lifecycle: "suspended",
                lifecycle_age_secs: 2 * HOUR_SECS,
                active_node_id: Some(node_id),
                target_node_id: Some(node_id),
                generation: 1,
                execution_state: "running",
                execution_active: true,
                execution_age_secs: 3 * HOUR_SECS,
                pod_uid: Some("uid-1"),
                pod_ip: Some("10.0.0.7"),
                durable_suspend_snapshot: true,
                snapshot_state: SnapshotState::Ready,
                snapshot_location_orphaned: false,
                snapshot_location_deleted: false,
                last_activity_after_snapshot: false,
                newer_non_suspend_snapshot: false,
            }
        }

        fn pod_name(&self) -> String {
            format!(
                "space-sbx-{}-g{}",
                self.sandbox_id.as_uuid().simple(),
                self.generation
            )
        }
    }

    /// Insert `spec`'s row through the writes production makes: a create
    /// placed on its node, its lifecycle as a failed delete's compensation
    /// puts it back, and a materialized execution of the generation, retired
    /// unless the spec keeps it active. Only the clocks are moved back by
    /// hand: that much time has passed.
    async fn insert_stale_sandbox(pool: &PgPool, spec: &StaleSandboxSpec) -> TestResult {
        let sandbox_id = spec.sandbox_id;
        insert_unplaced(
            pool,
            &SandboxCreate {
                id: sandbox_id,
                name: None,
                user_id: UserId::from_uuid(SEED_USER_ID),
                org_id: OrgId::from_uuid(SEED_ORG_ID),
                managed_by: spec.managed_by.as_str(),
                template: "base",
                content_hash: "sha256:base",
                vcpu: None,
                memory_mib: None,
                disk_mib: None,
                disk_io_limits: DiskIoLimits::default(),
                env: &BTreeMap::new(),
                metadata: &BTreeMap::new(),
                auto_lifecycle: &AutoLifecyclePolicy::default(),
                network_policy_override_json: None,
                egress_profiles: &[],
                activating_client_id: None,
                tenant_id: Default::default(),
            },
            false,
            None,
            0,
        )
        .await?;
        if let Some(active_node_id) = spec.active_node_id {
            record_created_placement(pool, sandbox_id, active_node_id).await?;
        }
        if !finalize_created(
            pool,
            sandbox_id,
            "started",
            "on_node",
            spec.active_node_id,
            true,
            None,
        )
        .await?
        {
            return Err("the create's finalize was refused".into());
        }
        if let Some(target_node_id) = spec.target_node_id {
            record_pod_node_placement(&mut *pool.acquire().await?, sandbox_id, target_node_id)
                .await?;
        }
        relabel(pool, sandbox_id, spec.lifecycle.parse()?).await?;
        // Backdate the suspend. A direct write survives the
        // `sandboxes_touch_lifecycle_changed_at` trigger because the
        // lifecycle column itself does not change in this UPDATE.
        aged::lifecycle_changed_ago(
            pool,
            sandbox_id,
            Duration::from_secs(u64::try_from(spec.lifecycle_age_secs)?),
        )
        .await?;
        // Only the Kubernetes substrate writes executions: a Direct row has
        // none.
        if matches!(spec.managed_by, SubstrateKind::Kubernetes) {
            insert_creating_claim(
                pool,
                sandbox_id,
                spec.generation,
                &spec.pod_name(),
                "sandboxes",
            )
            .await?
            .ok_or("the creating claim was refused")?;
            if !record_pod_metadata(pool, sandbox_id, spec.generation, spec.pod_uid, spec.pod_ip)
                .await?
            {
                return Err("the pod metadata matched no execution".into());
            }
            if !spec.execution_active
                && !finish_generation(pool, sandbox_id, spec.generation, spec.execution_state)
                    .await?
            {
                return Err("the retire matched no execution".into());
            }
            aged::execution_created_ago(
                pool,
                sandbox_id,
                spec.generation,
                Duration::from_secs(u64::try_from(spec.execution_age_secs)?),
            )
            .await?;
        }
        if spec.durable_suspend_snapshot {
            let (snapshot_id, location_id) = insert_snapshot(
                pool,
                spec.sandbox_id,
                LocalArtifactId::new(),
                ArtifactOrigin::Suspend,
                spec.lifecycle_age_secs.saturating_sub(60),
                spec.snapshot_state,
                None,
            )
            .await?;
            if spec.snapshot_location_orphaned
                && !orphan_fork_copy_location(pool, snapshot_id, location_id).await?
            {
                return Err("the location was not orphaned".into());
            }
            if spec.snapshot_location_deleted && !delete_if_orphan(pool, location_id).await? {
                return Err("the orphaned location was not deleted".into());
            }
        }
        if spec.last_activity_after_snapshot {
            let node_id = spec
                .active_node_id
                .expect("activity is published by the node the sandbox is on");
            let now = jiff::Timestamp::now().to_string();
            advance_published_activity(
                pool,
                node_id,
                serde_json::json!([{
                    "sandbox_id": spec.sandbox_id.as_uuid(),
                    "last_access_at": now,
                    "last_command_at": now,
                }]),
            )
            .await?;
        }
        if spec.newer_non_suspend_snapshot {
            insert_snapshot(
                pool,
                spec.sandbox_id,
                LocalArtifactId::new(),
                ArtifactOrigin::Stop,
                spec.lifecycle_age_secs.saturating_sub(90),
                SnapshotState::Ready,
                None,
            )
            .await?;
        }
        Ok(())
    }

    /// Register one full backup attempt and its storage location, dating
    /// the registration `snapshot_age_secs` ago.
    async fn insert_snapshot(
        pool: &PgPool,
        sandbox_id: SandboxId,
        artifact_id: LocalArtifactId,
        artifact_origin: ArtifactOrigin,
        snapshot_age_secs: i64,
        state: SnapshotState,
        generation: Option<ExecutionGeneration>,
    ) -> TestResult<(SnapshotId, Uuid)> {
        let snapshot_id = SnapshotId::new();
        let snapshot = NewSnapshot::new(
            snapshot_id,
            sandbox_id,
            SnapshotKind::Full,
            state,
            OrgId::from_uuid(SEED_ORG_ID),
            ExactStorageUri::parse(&format!(
                "s3://bucket/suspended-execution-reaper-test-{snapshot_id}?region=us-east-1"
            ))?,
        )
        .with_generation(generation)
        .with_artifact(SnapshotArtifact::new(
            Some(artifact_id),
            ArtifactKind::Full,
            artifact_origin,
            None,
        )?);
        let (record, _) = snapshot_store::insert(&mut *pool.acquire().await?, &snapshot).await?;
        let location_id = record
            .storage_location()
            .ok_or("the snapshot has no storage location")?
            .id();
        pplx_space_snapshot_test_fixtures::aged::date_snapshot_in_seconds(
            pool,
            snapshot_id,
            pplx_space_snapshot_test_fixtures::DbTime::seconds_ago(snapshot_age_secs),
        )
        .await?;
        Ok((snapshot_id, location_id))
    }

    /// The execution `spec` seeded, at its generation.
    async fn execution(pool: &PgPool, spec: &StaleSandboxSpec) -> TestResult<ExecutionRow> {
        Ok(executions(pool, spec.sandbox_id)
            .await?
            .into_iter()
            .find(|execution| execution.generation == spec.generation)
            .expect("the seeded execution"))
    }

    async fn selected_snapshot(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<SnapshotId> {
        Ok(select_restore_source(
            pool,
            sandbox_id,
            RestoreSourceMode::PlacementFresh,
            RestoreSourcePlacement::Any,
        )
        .await?
        .selected()
        .ok_or("ordinary wake has no restore source")?
        .snapshot_id)
    }

    fn candidate_for(spec: &StaleSandboxSpec) -> StaleExecutionCandidate {
        StaleExecutionCandidate {
            sandbox_id: spec.sandbox_id,
            generation: spec.generation,
            pod_name: spec.pod_name(),
            pod_uid: spec.pod_uid.map(str::to_string),
            execution_state: spec.execution_state.to_string(),
            active_node_id: spec.active_node_id,
            current_local_artifact_id: None,
        }
    }

    fn default_min_age() -> PositiveDuration {
        PositiveDuration::new(Duration::from_secs(DEFAULT_MIN_AGE_SECS)).unwrap()
    }

    async fn list_all(store: &ExecutionDbStore) -> TestResult<Vec<StaleExecutionCandidate>> {
        let upper = store
            .current_max_sandbox_id()
            .await?
            .expect("at least one sandbox");
        Ok(store
            .list_candidates(100, None, upper, default_min_age())
            .await?)
    }

    /// Only suspended sandboxes whose suspend AND execution row are both
    /// older than `min_age` and whose execution is still active are listed.
    #[tokio::test(flavor = "current_thread")]
    async fn r1_lists_only_aged_suspended_with_active_execution() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let node_id = NodeId::new();

        let stale = StaleSandboxSpec::stale(SandboxId::new(), node_id);
        insert_stale_sandbox(&db.pool, &stale).await?;

        // Suspended only 10 minutes ago — inside the convergence window.
        insert_stale_sandbox(
            &db.pool,
            &StaleSandboxSpec {
                lifecycle_age_secs: 600,
                ..StaleSandboxSpec::stale(SandboxId::new(), node_id)
            },
        )
        .await?;

        // Execution row only 10 minutes old — a fresh claim, possibly with
        // pod creation still in flight.
        insert_stale_sandbox(
            &db.pool,
            &StaleSandboxSpec {
                execution_age_secs: 600,
                ..StaleSandboxSpec::stale(SandboxId::new(), node_id)
            },
        )
        .await?;

        // Live lifecycle — not the reaper's business.
        insert_stale_sandbox(
            &db.pool,
            &StaleSandboxSpec {
                lifecycle: "started",
                ..StaleSandboxSpec::stale(SandboxId::new(), node_id)
            },
        )
        .await?;

        // Already retired execution — converged.
        insert_stale_sandbox(
            &db.pool,
            &StaleSandboxSpec {
                execution_active: false,
                execution_state: "suspended",
                ..StaleSandboxSpec::stale(SandboxId::new(), node_id)
            },
        )
        .await?;

        let store = ExecutionDbStore::new(db.pool.clone());
        let candidates = list_all(&store).await?;
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0], candidate_for(&stale));
        Ok(())
    }

    /// A markerless suspend stays markerless and keeps the same restore
    /// source, wake affinity and placement clock through retirement.
    #[tokio::test(flavor = "current_thread")]
    async fn r2_retire_clears_execution_and_placement_bookkeeping() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let node_id = NodeId::new();
        let spec = StaleSandboxSpec::stale(SandboxId::new(), node_id);
        insert_stale_sandbox(&db.pool, &spec).await?;
        aged::placement_changed_ago(
            &db.pool,
            spec.sandbox_id,
            Duration::from_secs(u64::try_from(4 * HOUR_SECS)?),
        )
        .await?;
        port_exposures::upsert_open(&db.pool, spec.sandbox_id, "tcp", 8080, "public", "user")
            .await?;
        port_exposures::mark_applied(
            &db.pool,
            spec.sandbox_id,
            8080,
            node_id,
            BridgeObservation {
                bridge_status: "direct",
                service_generation: None,
            },
        )
        .await?
        .expect("the open exposure is applied");
        let source = selected_snapshot(&db.pool, spec.sandbox_id).await?;
        let store = ExecutionDbStore::new(db.pool.clone());
        let outcome = store.retire_stale_execution(&candidate_for(&spec)).await?;
        assert_eq!(outcome, RetireOutcome::Retired);
        assert_eq!(selected_snapshot(&db.pool, spec.sandbox_id).await?, source);

        let retired = execution(&db.pool, &spec).await?;
        let (active, state, pod_ip, terminated) = (
            retired.active,
            retired.state,
            retired.pod_ip,
            retired.terminated_at.is_some(),
        );
        assert!(!active, "execution must be retired");
        assert_eq!(state, "suspended");
        assert_eq!(pod_ip, None);
        assert!(terminated, "terminated_at must be stamped");

        let (placement, active_node, target_node, placement_age_secs): (
            String,
            Option<NodeId>,
            Option<NodeId>,
            f64,
        ) = {
            let row = sandbox_store::get(&db.pool, spec.sandbox_id)
                .await?
                .expect("sandbox row");
            assert_eq!(row.current_local_artifact_id, None);
            let placement_changed_at = row.placement_changed_at.expect("placement clock");
            (
                row.placement,
                row.active_node_id,
                row.target_node_id,
                (OffsetDateTime::now_utc() - placement_changed_at).as_seconds_f64(),
            )
        };
        assert_eq!(placement, "unplaced");
        assert_eq!(active_node, None, "stale active_node_id must be cleared");
        assert_eq!(
            target_node,
            Some(node_id),
            "wake-affinity pin must survive the sweep"
        );
        assert!(
            placement_age_secs > 3.0 * HOUR_SECS as f64,
            "placement_changed_at must NOT be bumped (snapshot freshness anchor), \
             but it is only {placement_age_secs}s old"
        );

        let exposure = port_exposures::list(&db.pool, spec.sandbox_id)
            .await?
            .into_iter()
            .next()
            .expect("port exposure row");
        let (apply_state, last_applied_node) =
            (exposure.apply_state, exposure.last_applied_node_id);
        assert_eq!(apply_state, "pending");
        assert_eq!(last_applied_node, None);

        Ok(())
    }

    /// A lifecycle that moved off `suspended` between scan and retire (a
    /// wake claimed the sandbox) aborts the transaction untouched.
    #[tokio::test(flavor = "current_thread")]
    async fn r3_lifecycle_moved_off_suspended_skips() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let node_id = NodeId::new();
        let spec = StaleSandboxSpec::stale(SandboxId::new(), node_id);
        insert_stale_sandbox(&db.pool, &spec).await?;
        let observed = candidate_for(&spec);
        // A wake claims the row after the scan. Its ownership window of 0 s
        // lets the claim past the execution the seed just materialized.
        claim_user_restore(&db.pool, spec.sandbox_id, 300, Uuid::now_v7(), 0, None)
            .await?
            .ok_or("the restore claim matched no row")?;

        let store = ExecutionDbStore::new(db.pool.clone());
        let outcome = store.retire_stale_execution(&observed).await?;
        assert_eq!(outcome, RetireOutcome::SkippedRaced);

        let active = execution(&db.pool, &spec).await?.active;
        let active_node = record(&db.pool, spec.sandbox_id)
            .await?
            .expect("sandbox row")
            .active_node_id;
        assert!(active, "execution must be left to the wake's owner");
        assert_eq!(active_node, Some(node_id));
        Ok(())
    }

    /// An execution whose identity changed since the scan (a replacement
    /// bumped the generation / a recreation rewrote the pod uid) is not the
    /// row we verified — skip.
    #[tokio::test(flavor = "current_thread")]
    async fn r4_execution_identity_changed_skips() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let node_id = NodeId::new();
        let spec = StaleSandboxSpec::stale(SandboxId::new(), node_id);
        insert_stale_sandbox(&db.pool, &spec).await?;
        let observed = candidate_for(&spec);
        // Same-generation pod recreation persisted a fresh uid after our
        // scan+pod-check observed the old one.
        if !record_pod_metadata(
            &db.pool,
            spec.sandbox_id,
            spec.generation,
            Some("uid-2"),
            spec.pod_ip,
        )
        .await?
        {
            return Err("the pod metadata matched no execution".into());
        }

        let store = ExecutionDbStore::new(db.pool.clone());
        let outcome = store.retire_stale_execution(&observed).await?;
        assert_eq!(outcome, RetireOutcome::SkippedRaced);

        let active = execution(&db.pool, &spec).await?.active;
        assert!(active);
        Ok(())
    }

    /// The rare candidate with `target_node_id IS NULL` gets the pin
    /// backfilled from `active_node_id` so the sweep never erases the only
    /// pointer to the node holding local state.
    #[tokio::test(flavor = "current_thread")]
    async fn r5_null_target_node_backfilled_from_active_node() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let node_id = NodeId::new();
        let spec = StaleSandboxSpec {
            target_node_id: None,
            ..StaleSandboxSpec::stale(SandboxId::new(), node_id)
        };
        insert_stale_sandbox(&db.pool, &spec).await?;

        let store = ExecutionDbStore::new(db.pool.clone());
        let outcome = store.retire_stale_execution(&candidate_for(&spec)).await?;
        assert_eq!(outcome, RetireOutcome::Retired);

        let (active_node, target_node) = {
            let row = record(&db.pool, spec.sandbox_id)
                .await?
                .expect("sandbox row");
            (row.active_node_id, row.target_node_id)
        };
        assert_eq!(active_node, None);
        assert_eq!(target_node, Some(node_id));
        Ok(())
    }

    /// A different ready suspend makes the row scannable but cannot
    /// vouch for an unavailable, mismatched or prior-cycle pin.
    #[tokio::test(flavor = "current_thread")]
    async fn r7_unproven_pin_blocks_retirement() -> TestResult {
        use ArtifactOrigin::{Stop, Suspend};
        use SnapshotState::{Creating, Deleting, Failed, Ready};

        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let node_id = NodeId::new();
        let store = ExecutionDbStore::new(db.pool.clone());
        let previous = ExecutionGeneration::new(1)?;
        let current = ExecutionGeneration::new(2)?;
        // Attempts share the pin's identity. Offsets are seconds from suspend.
        for (attempts, origin, orphaned, generation) in [
            (&[][..], Suspend, false, Some(current)),
            (&[(Creating, 30)], Suspend, false, Some(current)),
            (&[(Deleting, 30)], Suspend, false, Some(current)),
            (&[(Ready, 30)], Suspend, true, Some(current)),
            (&[(Ready, 30)], Stop, false, Some(current)),
            (&[(Ready, -30)], Suspend, false, Some(current)),
            (&[(Failed, -30), (Ready, 30)], Suspend, false, Some(current)),
            // First registration after the cutoff does not date the capture.
            // Seed catalog state here, not the backup RPC's admission policy.
            (&[(Ready, 30)], Suspend, false, None),
            (&[(Ready, 30)], Suspend, false, Some(previous)),
        ] {
            let id = SandboxId::new();
            let spec = StaleSandboxSpec {
                generation: current.get(),
                durable_suspend_snapshot: false,
                ..StaleSandboxSpec::stale(id, node_id)
            };
            insert_stale_sandbox(&db.pool, &spec).await?;
            insert_snapshot(
                &db.pool,
                id,
                LocalArtifactId::new(),
                Suspend,
                spec.lifecycle_age_secs - 60,
                Ready,
                Some(current),
            )
            .await?;
            let observed = candidate_for(&spec);
            let pin = LocalArtifactId::new();
            for &(state, offset) in attempts {
                let (snapshot, location) = insert_snapshot(
                    &db.pool,
                    id,
                    pin,
                    origin,
                    spec.lifecycle_age_secs - offset,
                    state,
                    generation,
                )
                .await?;
                if orphaned {
                    assert!(orphan_fork_copy_location(&db.pool, snapshot, location).await?);
                }
            }
            // The pin can change between the scan and the locked recheck.
            set_current_local_artifact(
                &mut *db.pool.acquire().await?,
                id,
                Some((pin, ArtifactKind::Full)),
                ArtifactOrigin::Suspend,
            )
            .await?;
            assert_eq!(
                store.retire_stale_execution(&observed).await?,
                RetireOutcome::SkippedSnapshotNotCurrent,
                "{attempts:?} {origin:?}, orphaned={orphaned}, generation={generation:?}"
            );
            assert!(execution(&db.pool, &spec).await?.active);
            let row = sandbox_store::get(&db.pool, id).await?.expect("sandbox");
            assert_eq!(row.placement, "on_node");
            assert_eq!(row.active_node_id, Some(node_id));
            assert_eq!(row.current_local_artifact_id, Some(pin));
            assert_eq!(row.current_local_artifact_kind.as_deref(), Some("full"));
            assert_eq!(
                row.current_local_artifact_origin.as_deref(),
                Some("suspend")
            );
        }
        Ok(())
    }

    /// A later registration would win by both generation and timestamp if
    /// cleanup erased the choice recorded by the restore pin store.
    #[tokio::test(flavor = "current_thread")]
    async fn r12_retirement_preserves_the_pinned_restore_source() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let id = SandboxId::new();
        let node = NodeId::new();
        let spec = StaleSandboxSpec {
            durable_suspend_snapshot: false,
            ..StaleSandboxSpec::stale(id, node)
        };
        insert_stale_sandbox(&db.pool, &spec).await?;
        aged::placement_changed_ago(&db.pool, id, Duration::from_hours(4)).await?;
        let pin = LocalArtifactId::new();
        let (a, _) = insert_snapshot(
            &db.pool,
            id,
            pin,
            ArtifactOrigin::Suspend,
            spec.lifecycle_age_secs - 60,
            SnapshotState::Ready,
            Some(ExecutionGeneration::new(1)?),
        )
        .await?;
        let state = restore_pin_state(&db.pool, id).await?.expect("sandbox");
        assert!(
            pin_restore_source(
                &db.pool.clone().into(),
                id,
                pin,
                state.lifecycle_changed_at.expect("suspended"),
                state.restore_node_id,
            )
            .await?
        );
        let (b, _) = insert_snapshot(
            &db.pool,
            id,
            LocalArtifactId::new(),
            ArtifactOrigin::Suspend,
            spec.lifecycle_age_secs - 90,
            SnapshotState::Ready,
            Some(ExecutionGeneration::new(2)?),
        )
        .await?;
        let store = ExecutionDbStore::new(db.pool.clone());
        let candidates = list_all(&store).await?;
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].current_local_artifact_id, Some(pin));
        assert_eq!(selected_snapshot(&db.pool, id).await?, a);
        assert_eq!(
            store.retire_stale_execution(&candidates[0]).await?,
            RetireOutcome::Retired
        );
        assert_eq!(
            selected_snapshot(&db.pool, id).await?,
            a,
            "newer backup {b} must not replace the pin"
        );
        let row = sandbox_store::get(&db.pool, id).await?.expect("sandbox");
        assert_eq!(row.current_local_artifact_id, Some(pin));
        assert_eq!(row.current_local_artifact_kind.as_deref(), Some("full"));
        assert_eq!(
            row.current_local_artifact_origin.as_deref(),
            Some("suspend")
        );
        assert!(!execution(&db.pool, &spec).await?.active);
        assert_eq!(row.placement, "unplaced");
        assert_eq!(row.active_node_id, None);
        assert_eq!(row.target_node_id, Some(node));
        assert!(
            snapshot_store::retention::candidates(&db.pool, &[a], 1, 1, None)
                .await?
                .is_empty(),
            "retention must still protect A despite a newer ready sibling"
        );
        Ok(())
    }

    /// The cursor bounds — `id > after`, `id <= upper_bound`, ORDER BY id —
    /// page deterministically through the candidate set.
    #[tokio::test(flavor = "current_thread")]
    async fn r6_cursor_bounds_respected() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let node_id = NodeId::new();
        // v7 ids are time-ordered, so generation order == id order.
        let mut ids = Vec::new();
        for _ in 0..3 {
            let spec = StaleSandboxSpec::stale(SandboxId::new(), node_id);
            insert_stale_sandbox(&db.pool, &spec).await?;
            ids.push(spec.sandbox_id);
        }

        let store = ExecutionDbStore::new(db.pool.clone());
        let upper = store
            .current_max_sandbox_id()
            .await?
            .expect("sandboxes inserted");
        assert_eq!(upper, ids[2]);

        let page = store
            .list_candidates(2, None, upper, default_min_age())
            .await?;
        assert_eq!(
            page.iter().map(|c| c.sandbox_id).collect::<Vec<_>>(),
            vec![ids[0], ids[1]]
        );

        let page = store
            .list_candidates(2, Some(ids[1]), upper, default_min_age())
            .await?;
        assert_eq!(
            page.iter().map(|c| c.sandbox_id).collect::<Vec<_>>(),
            vec![ids[2]]
        );

        // An upper bound below the last id excludes it.
        let page = store
            .list_candidates(10, None, ids[1], default_min_age())
            .await?;
        assert_eq!(
            page.iter().map(|c| c.sandbox_id).collect::<Vec<_>>(),
            vec![ids[0], ids[1]]
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn r8_no_ready_storage_snapshot_is_not_listed_and_apply_skips() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let node_id = NodeId::new();
        let store = ExecutionDbStore::new(db.pool.clone());
        let cases = [
            (
                // The suspend snapshot's only location was orphaned.
                StaleSandboxSpec {
                    snapshot_location_orphaned: true,
                    ..StaleSandboxSpec::stale(SandboxId::new(), node_id)
                },
                "candidate scan must require durable snapshot storage",
            ),
            (
                // The orphaned location was then swept away: no location row
                // is left for the snapshot.
                StaleSandboxSpec {
                    snapshot_location_orphaned: true,
                    snapshot_location_deleted: true,
                    ..StaleSandboxSpec::stale(SandboxId::new(), node_id)
                },
                "candidate scan must require a storage location",
            ),
            (
                // The suspend snapshot's upload is still in flight.
                StaleSandboxSpec {
                    snapshot_state: SnapshotState::Creating,
                    ..StaleSandboxSpec::stale(SandboxId::new(), node_id)
                },
                "candidate scan must require a ready suspend snapshot",
            ),
        ];
        for (spec, message) in &cases {
            insert_stale_sandbox(&db.pool, spec).await?;

            assert!(list_all(&store).await?.is_empty(), "{message}");
            let outcome = store.retire_stale_execution(&candidate_for(spec)).await?;
            assert_eq!(
                outcome,
                RetireOutcome::SkippedSnapshotNotCurrent,
                "{message}"
            );

            let active = execution(&db.pool, spec).await?.active;
            assert!(
                active,
                "artifact guard failure must roll back execution retire ({message})"
            );
        }
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn r9_activity_after_snapshot_is_not_listed_and_apply_skips() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let node_id = NodeId::new();
        let spec = StaleSandboxSpec {
            last_activity_after_snapshot: true,
            ..StaleSandboxSpec::stale(SandboxId::new(), node_id)
        };
        insert_stale_sandbox(&db.pool, &spec).await?;

        let store = ExecutionDbStore::new(db.pool.clone());
        assert!(
            list_all(&store).await?.is_empty(),
            "candidate scan must reject snapshots older than activity evidence"
        );
        let outcome = store.retire_stale_execution(&candidate_for(&spec)).await?;
        assert_eq!(outcome, RetireOutcome::SkippedSnapshotNotCurrent);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn r10_newer_non_suspend_snapshot_blocks_retirement() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let node_id = NodeId::new();
        let store = ExecutionDbStore::new(db.pool.clone());
        for pin in [None, Some(LocalArtifactId::new())] {
            let id = SandboxId::new();
            let spec = StaleSandboxSpec {
                durable_suspend_snapshot: pin.is_none(),
                newer_non_suspend_snapshot: true,
                ..StaleSandboxSpec::stale(id, node_id)
            };
            insert_stale_sandbox(&db.pool, &spec).await?;
            if let Some(pin) = pin {
                // The pin qualifies on its own: registered after suspend but
                // before the fixture's newer stop backup at +90s.
                insert_snapshot(
                    &db.pool,
                    id,
                    pin,
                    ArtifactOrigin::Suspend,
                    spec.lifecycle_age_secs - 60,
                    SnapshotState::Ready,
                    Some(ExecutionGeneration::new(spec.generation)?),
                )
                .await?;
                let state = restore_pin_state(&db.pool, id).await?.expect("sandbox");
                assert!(
                    pin_restore_source(
                        &db.pool.clone().into(),
                        id,
                        pin,
                        state.lifecycle_changed_at.expect("suspended"),
                        state.restore_node_id,
                    )
                    .await?
                );
            }
            assert!(
                list_all(&store).await?.is_empty(),
                "a newer non-suspend full snapshot must block the scan even with pin={pin:?}"
            );
            let mut observed = candidate_for(&spec);
            observed.current_local_artifact_id = pin;
            let outcome = store.retire_stale_execution(&observed).await?;
            assert_eq!(
                outcome,
                RetireOutcome::SkippedSnapshotNotCurrent,
                "pin={pin:?}"
            );
            assert!(execution(&db.pool, &spec).await?.active);
            let row = sandbox_store::get(&db.pool, id).await?.expect("sandbox");
            assert_eq!(row.placement, "on_node");
            assert_eq!(row.active_node_id, spec.active_node_id);
            assert_eq!(row.target_node_id, spec.target_node_id);
            assert_eq!(row.current_local_artifact_id, pin);
            assert_eq!(
                row.current_local_artifact_kind.as_deref(),
                pin.map(|_| "full")
            );
            assert_eq!(
                row.current_local_artifact_origin.as_deref(),
                pin.map(|_| "suspend")
            );
        }
        Ok(())
    }

    /// The sweep's upper bound binds the Kubernetes substrate: a direct row
    /// doesn't bound the sweep. (A direct row with an active Kubernetes
    /// execution, which the candidate scan's substrate scope would refuse, is
    /// a state no writer produces.)
    #[tokio::test(flavor = "current_thread")]
    async fn r11_direct_rows_do_not_bound_the_sweep_or_get_listed() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        // A row's substrate never changes: the direct row is its own row, in
        // the shape of the Kubernetes one below.
        let direct = StaleSandboxSpec {
            managed_by: SubstrateKind::Space,
            ..StaleSandboxSpec::stale(SandboxId::new(), NodeId::new())
        };
        insert_stale_sandbox(&db.pool, &direct).await?;
        let store = ExecutionDbStore::new(db.pool.clone());
        assert_eq!(store.current_max_sandbox_id().await?, None);

        let stale = StaleSandboxSpec::stale(SandboxId::new(), NodeId::new());
        insert_stale_sandbox(&db.pool, &stale).await?;
        assert_eq!(list_all(&store).await?, vec![candidate_for(&stale)]);
        Ok(())
    }
}
