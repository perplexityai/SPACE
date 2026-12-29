//! Unit tests for the orphaned-restore-pod GC: the pure supersession matrix and
//! the reconciler's verify-then-delete flow, driven by in-memory fakes so no
//! kube cluster or Postgres is needed.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use pplx_space_durations::PositiveDuration;
use pplx_space_k8s_ids::PodUid;
use pplx_space_postgres_pool::DbError;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use uuid::Uuid;

use super::*;
use pplx_space_control_plane::controllers::substrate::kubernetes::SandboxPodView;
use pplx_space_sandbox_portability::execution_supersession::{
    ExecutionSupersessionRow, execution_generation_superseded,
};

/// Every `restore_pod` fixture carries this execution generation; store states
/// set the active generation relative to it to drive the supersession fence.
const POD_GEN: i64 = 7;

// ---------------------------------------------------------------------------
// Fakes
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
struct DeleteCall {
    pod_name: String,
    pod_uid: PodUid,
    resource_version: Option<String>,
}

/// How the fresh (authoritative) GET behaves for a given pod name.
#[derive(Clone)]
enum FreshRead {
    /// Return the same object the scan saw (verify passes).
    Same,
    /// The pod vanished between scan and verify.
    Gone,
    /// A different object now holds this name (e.g. a newer-generation pod).
    Replace(Box<RestorePodSnapshot>),
    /// The authoritative GET fails.
    Error,
    /// The authoritative GET never returns (a stalled apiserver).
    Hang,
}

/// A synthetic `kube::Error` for the fake backend's error path. The GC only
/// logs the source, so the exact status doesn't matter.
fn fake_kube_error() -> kube::Error {
    use kube::error::Status;
    kube::Error::Api(
        Status::failure("synthetic kube api error", "Synthetic")
            .with_code(500)
            .boxed(),
    )
}

struct FakePods {
    ready: bool,
    listed: Mutex<Vec<RestorePodSnapshot>>,
    fresh: Mutex<HashMap<String, FreshRead>>,
    delete_outcome: DeleteOutcome,
    delete_fails: bool,
    deletes: Mutex<Vec<DeleteCall>>,
}

impl FakePods {
    fn new(listed: Vec<RestorePodSnapshot>) -> Self {
        Self {
            ready: true,
            listed: Mutex::new(listed),
            fresh: Mutex::new(HashMap::new()),
            delete_outcome: DeleteOutcome::Deleted,
            delete_fails: false,
            deletes: Mutex::new(Vec::new()),
        }
    }

    /// Replace what the pod cache lists (e.g. drop a deleted pod, or show it
    /// terminating), between ticks.
    fn set_listed(&self, listed: Vec<RestorePodSnapshot>) {
        *self.listed.lock().expect("listed lock") = listed;
    }

    fn with_fresh(self, pod_name: &str, read: FreshRead) -> Self {
        self.set_fresh(pod_name, read);
        self
    }

    fn set_fresh(&self, pod_name: &str, read: FreshRead) {
        self.fresh
            .lock()
            .expect("fresh lock")
            .insert(pod_name.to_string(), read);
    }

    fn with_delete_outcome(mut self, outcome: DeleteOutcome) -> Self {
        self.delete_outcome = outcome;
        self
    }

    fn deletes(&self) -> Vec<DeleteCall> {
        self.deletes.lock().expect("deletes lock").clone()
    }
}

impl PodBackend for FakePods {
    fn caches_ready(&self) -> bool {
        self.ready
    }

    async fn list_restore_pods(&self) -> Vec<RestorePodSnapshot> {
        self.listed.lock().expect("listed lock").clone()
    }

    async fn read_pod_fresh(
        &self,
        pod_name: &str,
    ) -> Result<Option<RestorePodSnapshot>, BackendError> {
        let read = self
            .fresh
            .lock()
            .expect("fresh lock")
            .get(pod_name)
            .cloned()
            .unwrap_or(FreshRead::Same);
        match read {
            FreshRead::Same => Ok(self
                .listed
                .lock()
                .expect("listed lock")
                .iter()
                .find(|pod| pod.pod_name == pod_name)
                .cloned()),
            FreshRead::Gone => Ok(None),
            FreshRead::Replace(pod) => Ok(Some(*pod)),
            FreshRead::Error => Err(BackendError::Kube(fake_kube_error())),
            FreshRead::Hang => std::future::pending().await,
        }
    }

    async fn delete_pod(
        &self,
        pod_name: &str,
        pod_uid: &PodUid,
        resource_version: Option<&str>,
    ) -> Result<DeleteOutcome, BackendError> {
        self.deletes.lock().expect("deletes lock").push(DeleteCall {
            pod_name: pod_name.to_string(),
            pod_uid: pod_uid.clone(),
            resource_version: resource_version.map(str::to_string),
        });
        if self.delete_fails {
            return Err(BackendError::Kube(fake_kube_error()));
        }
        Ok(self.delete_outcome)
    }
}

/// Store fake. `states` answers the first `classify_sandboxes` call for an id
/// (the scan); `recheck`, when set for that id, answers subsequent calls (the
/// verify-before-destroy recheck), so a scan→recheck race can be exercised.
#[derive(Default)]
struct FakeStore {
    states: HashMap<SandboxId, SandboxRestoreState>,
    recheck: HashMap<SandboxId, SandboxRestoreState>,
    calls: Mutex<HashMap<SandboxId, u32>>,
    /// Every `(sandbox id, floor)` the store was asked for, in call order.
    floors: Mutex<Vec<(SandboxId, i64)>>,
    /// When true, every `classify_sandboxes` call returns an error.
    fail: bool,
    /// When true, the recheck call (call index >= 1 for an id) errors.
    fail_recheck: bool,
    /// When true, the scan call (call index 0 for an id) blocks effectively
    /// forever, so a test can drive the scan's tick-budget timeout.
    block_scan: bool,
    /// How long the scan takes to answer.
    scan_delay: Duration,
    /// When true, the recheck call (call index >= 1 for an id) blocks
    /// effectively forever, so a test can drive the tick-budget timeout on the
    /// recheck specifically (the scan call at index 0 still succeeds).
    block_recheck: bool,
    /// The scan's and the recheck's backup proof per sandbox; unproven when
    /// absent.
    backups: HashMap<SandboxId, [BackupRead; 2]>,
    /// Every sandbox a backup proof was asked for, in call order.
    proofs: Mutex<Vec<SandboxId>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BackupRead {
    Proven,
    Unproven,
    Error,
    Hang,
    /// Answers after 400 ms.
    Slow(bool),
}

impl FakeStore {
    fn with_backup(mut self, id: SandboxId, scan: BackupRead, recheck: BackupRead) -> Self {
        self.backups.insert(id, [scan, recheck]);
        self
    }

    fn proofs(&self) -> Vec<SandboxId> {
        self.proofs.lock().expect("proofs lock").clone()
    }

    fn with(mut self, id: SandboxId, state: SandboxRestoreState) -> Self {
        self.states.insert(id, state);
        self
    }

    fn with_recheck(mut self, id: SandboxId, state: SandboxRestoreState) -> Self {
        self.recheck.insert(id, state);
        self
    }

    fn failing() -> Self {
        Self {
            fail: true,
            ..Self::default()
        }
    }
}

impl SandboxStore for FakeStore {
    async fn classify_sandboxes(
        &self,
        floors: &[(SandboxId, i64)],
    ) -> Result<HashMap<SandboxId, SandboxRestoreState>, DbError> {
        if self.fail {
            return Err(DbError::from(sqlx::Error::PoolClosed));
        }
        if self.calls.lock().expect("calls lock").is_empty() {
            tokio::time::sleep(self.scan_delay).await;
        }
        self.floors
            .lock()
            .expect("floors lock")
            .extend_from_slice(floors);
        let block = {
            let mut calls = self.calls.lock().expect("calls lock");
            let mut out = HashMap::new();
            let mut block = false;
            for (id, _floor) in floors {
                let count = calls.entry(*id).or_insert(0);
                if *count >= 1 && self.fail_recheck {
                    return Err(DbError::from(sqlx::Error::PoolClosed));
                }
                if (*count >= 1 && self.block_recheck) || (*count == 0 && self.block_scan) {
                    block = true;
                }
                let state = if *count == 0 {
                    self.states.get(id)
                } else {
                    self.recheck.get(id).or_else(|| self.states.get(id))
                };
                *count += 1;
                if let Some(state) = state {
                    out.insert(*id, state.clone());
                }
            }
            if !block {
                return Ok(out);
            }
            block
        };
        // Blocked call: never resolve, so the caller's
        // `timeout_at(deadline, …)` must fire.
        if block {
            std::future::pending::<()>().await;
        }
        unreachable!("pending future never resolves")
    }

    async fn retired_pod_is_backed_up(
        &self,
        sandbox_id: SandboxId,
        _generation: i64,
        _pod_uid: &PodUid,
    ) -> Result<bool, DbError> {
        let earlier = {
            let mut proofs = self.proofs.lock().expect("proofs lock");
            let earlier = proofs.iter().filter(|id| **id == sandbox_id).count();
            proofs.push(sandbox_id);
            earlier
        };
        let read = self
            .backups
            .get(&sandbox_id)
            .map_or(BackupRead::Unproven, |reads| reads[earlier.min(1)]);
        match read {
            BackupRead::Proven => Ok(true),
            BackupRead::Unproven => Ok(false),
            BackupRead::Error => Err(DbError::from(sqlx::Error::PoolClosed)),
            BackupRead::Hang => std::future::pending().await,
            BackupRead::Slow(proven) => {
                tokio::time::sleep(Duration::from_millis(400)).await;
                Ok(proven)
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn sandbox_id() -> SandboxId {
    SandboxId::from_uuid(Uuid::now_v7())
}

fn restore_pod(
    name: &str,
    uid: &str,
    sandbox_id: SandboxId,
    node: Option<&str>,
) -> RestorePodSnapshot {
    RestorePodSnapshot {
        pod_name: name.to_string(),
        pod_uid: Some(uid.parse().expect("non-empty uid")),
        resource_version: Some("100".to_string()),
        sandbox_id: Some(sandbox_id),
        generation: Some(POD_GEN),
        node_name: node.map(str::to_string),
        terminating: false,
        is_restore: true,
        terminal: false,
        running: false,
        warm_pool: false,
        captures_on_teardown: false,
        swept_before_restore: true,
        created_at: None,
    }
}

/// A fresh-create pod whose VM has exited: phase `Succeeded`, no restore
/// annotation, outside the warm pool.
fn terminal_pod(name: &str, uid: &str, sandbox_id: SandboxId) -> RestorePodSnapshot {
    RestorePodSnapshot {
        is_restore: false,
        terminal: true,
        ..restore_pod(name, uid, sandbox_id, Some("node-1"))
    }
}

/// A row whose active execution, when there is one, is a running pod at
/// `active_generation`, and which has no other execution the store returns.
fn state(lifecycle: SandboxLifecycle, active_generation: Option<i64>) -> SandboxRestoreState {
    let executions = active_generation
        .map(|generation| ExecutionSupersessionRow::new(generation, true, false, true))
        .into_iter()
        .collect();
    with_executions(lifecycle, executions)
}

fn with_executions(
    lifecycle: SandboxLifecycle,
    executions: Vec<ExecutionSupersessionRow>,
) -> SandboxRestoreState {
    SandboxRestoreState {
        lifecycle: RowLifecycle::Known(lifecycle),
        executions,
    }
}

/// A row with no active execution whose `POD_GEN` execution was retired, as
/// `replaced` or otherwise.
fn retired_state(lifecycle: SandboxLifecycle, replaced: bool) -> SandboxRestoreState {
    with_executions(
        lifecycle,
        vec![ExecutionSupersessionRow::new(
            POD_GEN, false, replaced, true,
        )],
    )
}

fn config(dry_run: bool) -> ReconcilerConfig {
    ReconcilerConfig {
        enabled: true,
        terminal_pods: false,
        running_pods: false,
        suspended_warm_pods: false,
        running_pod_min_age: PositiveDuration::new_panic(Duration::from_secs(900)),
        dry_run,
        interval: Duration::from_secs(60),
        threshold: PositiveDuration::new_panic(Duration::from_secs(300)),
        max_deletes_per_minute: 60,
        tick_budget: Duration::from_secs(45),
        batch_size: 500,
        teardown_stuck_after: PositiveDuration::new_panic(Duration::from_secs(900)),
    }
}

/// A clock fixed at `base + offset`.
fn fixed_clock(base: Instant, offset: Duration) -> Clock {
    std::sync::Arc::new(move || base + offset)
}

// ---------------------------------------------------------------------------
// Configuration
//
// This crate's tests compile `test-hooks` in, so a test-hook read would pass
// these tests too. `scripts/source_guards/env_test_hook_boundary.py` keeps the
// documented variables off test-hook readers in release code.
// ---------------------------------------------------------------------------

fn config_from(vars: &[(&str, &str)]) -> ReconcilerConfig {
    let mut env = pplx_space_test_env::TestEnv::default();
    for (name, value) in vars {
        env.set(name, value);
    }
    ReconcilerConfig::from_environment(&env)
}

#[test]
fn config_defaults_to_disabled_dry_run() {
    let config = config_from(&[]);
    assert!(!config.enabled);
    assert!(!config.terminal_pods);
    assert!(!config.running_pods);
    assert!(!config.suspended_warm_pods);
    assert!(config.dry_run);
    assert_eq!(config, ReconcilerConfig::default());
}

#[test]
fn config_reads_every_variable_from_the_environment() {
    let config = config_from(&[
        ("SPACE_ORPHANED_RESTORE_POD_GC_ENABLED", "true"),
        ("SPACE_ORPHANED_RESTORE_POD_GC_TERMINAL_PODS", "true"),
        ("SPACE_ORPHANED_RESTORE_POD_GC_RUNNING_PODS", "true"),
        ("SPACE_ORPHANED_RESTORE_POD_GC_SUSPENDED_WARM_PODS", "true"),
        (
            "SPACE_ORPHANED_RESTORE_POD_GC_RUNNING_POD_MIN_AGE_SECS",
            "1800",
        ),
        ("SPACE_ORPHANED_RESTORE_POD_GC_DRY_RUN", "false"),
        ("SPACE_ORPHANED_RESTORE_POD_GC_INTERVAL_SECS", "30"),
        ("SPACE_ORPHANED_RESTORE_POD_GC_THRESHOLD_SECS", "600"),
        ("SPACE_ORPHANED_RESTORE_POD_GC_MAX_DELETES_PER_MINUTE", "5"),
        ("SPACE_ORPHANED_RESTORE_POD_GC_TICK_BUDGET_SECS", "20"),
        ("SPACE_ORPHANED_RESTORE_POD_GC_BATCH_SIZE", "100"),
        (
            "SPACE_ORPHANED_RESTORE_POD_GC_TEARDOWN_STUCK_AFTER_SECS",
            "120",
        ),
    ]);
    assert_eq!(
        config,
        ReconcilerConfig {
            enabled: true,
            terminal_pods: true,
            running_pods: true,
            suspended_warm_pods: true,
            running_pod_min_age: PositiveDuration::new_panic(Duration::from_secs(1800)),
            dry_run: false,
            interval: Duration::from_secs(30),
            threshold: PositiveDuration::new_panic(Duration::from_secs(600)),
            max_deletes_per_minute: 5,
            tick_budget: Duration::from_secs(20),
            batch_size: 100,
            teardown_stuck_after: PositiveDuration::new_panic(Duration::from_secs(120)),
        }
    );
}

#[test]
fn config_keeps_defaults_for_zero_or_invalid_values() {
    for value in ["0", "-1", "ten", ""] {
        let config = config_from(&[
            ("SPACE_ORPHANED_RESTORE_POD_GC_INTERVAL_SECS", value),
            ("SPACE_ORPHANED_RESTORE_POD_GC_THRESHOLD_SECS", value),
            (
                "SPACE_ORPHANED_RESTORE_POD_GC_MAX_DELETES_PER_MINUTE",
                value,
            ),
            ("SPACE_ORPHANED_RESTORE_POD_GC_TICK_BUDGET_SECS", value),
            ("SPACE_ORPHANED_RESTORE_POD_GC_BATCH_SIZE", value),
            (
                "SPACE_ORPHANED_RESTORE_POD_GC_TEARDOWN_STUCK_AFTER_SECS",
                value,
            ),
            (
                "SPACE_ORPHANED_RESTORE_POD_GC_RUNNING_POD_MIN_AGE_SECS",
                value,
            ),
        ]);
        assert_eq!(config, ReconcilerConfig::default(), "{value:?}");
    }
}

#[test]
fn config_clamps_values_above_their_ceilings() {
    for value in ["999999", "99999999999999999999999"] {
        let config = config_from(&[
            ("SPACE_ORPHANED_RESTORE_POD_GC_INTERVAL_SECS", value),
            ("SPACE_ORPHANED_RESTORE_POD_GC_THRESHOLD_SECS", value),
            (
                "SPACE_ORPHANED_RESTORE_POD_GC_MAX_DELETES_PER_MINUTE",
                value,
            ),
            ("SPACE_ORPHANED_RESTORE_POD_GC_TICK_BUDGET_SECS", value),
            ("SPACE_ORPHANED_RESTORE_POD_GC_BATCH_SIZE", value),
            (
                "SPACE_ORPHANED_RESTORE_POD_GC_TEARDOWN_STUCK_AFTER_SECS",
                value,
            ),
        ]);
        let day = Duration::from_secs(24 * 60 * 60);
        assert_eq!(
            config,
            ReconcilerConfig {
                interval: day,
                threshold: PositiveDuration::new_panic(day),
                max_deletes_per_minute: 600,
                tick_budget: day,
                batch_size: 5000,
                teardown_stuck_after: PositiveDuration::new_panic(day),
                ..ReconcilerConfig::default()
            },
            "{value:?}"
        );
    }
}

#[test]
fn config_leaves_dry_run_only_on_an_explicit_false() {
    for value in ["false", "0", "FALSE"] {
        let config = config_from(&[("SPACE_ORPHANED_RESTORE_POD_GC_DRY_RUN", value)]);
        assert!(!config.dry_run, "{value:?}");
    }
    for value in ["true", "fasle", "off", ""] {
        let config = config_from(&[("SPACE_ORPHANED_RESTORE_POD_GC_DRY_RUN", value)]);
        assert!(config.dry_run, "{value:?} should keep dry-run on");
    }
}

// ---------------------------------------------------------------------------
// Pure supersession matrix
// ---------------------------------------------------------------------------

#[test]
fn missing_row_is_orphaned() {
    // A restore pod whose sandbox row was deleted is an orphan: no row-driven
    // reconciler can find it, and a future restore claims a fresh sandbox — it
    // can't adopt this pod.
    assert_eq!(
        classify_disposition(None, POD_GEN),
        Disposition::Orphaned(OrphanReason::SandboxMissing)
    );
}

#[test]
fn restoring_row_is_skipped() {
    let s = state(SandboxLifecycle::Restoring, Some(POD_GEN));
    assert_eq!(
        classify_disposition(Some(&s), POD_GEN),
        Disposition::Skip(SkipClass::RowRestoring)
    );
}

#[test]
fn other_transient_rows_are_skipped() {
    for lifecycle in [
        SandboxLifecycle::Creating,
        SandboxLifecycle::Starting,
        SandboxLifecycle::Pausing,
        SandboxLifecycle::Resuming,
        SandboxLifecycle::Suspending,
        SandboxLifecycle::Stopping,
        SandboxLifecycle::Deleting,
        SandboxLifecycle::Checkpointing,
    ] {
        let s = state(lifecycle, None);
        assert_eq!(
            classify_disposition(Some(&s), POD_GEN),
            Disposition::Skip(SkipClass::RowTransient),
            "lifecycle {lifecycle:?} should defer as transient"
        );
    }
}

#[test]
fn reverted_row_with_no_active_execution_is_orphaned() {
    // A reverted restore's settle states with the pod's execution retired as
    // `replaced`: the backup fence refuses its capture, and a future restore
    // claims a strictly-higher generation.
    for lifecycle in [SandboxLifecycle::Suspended, SandboxLifecycle::Failed] {
        let s = retired_state(lifecycle, true);
        assert_eq!(
            classify_disposition(Some(&s), POD_GEN),
            Disposition::Orphaned(OrphanReason::RowReverted),
            "lifecycle {lifecycle:?} with no active execution should be an orphan"
        );
    }
}

#[test]
fn retired_but_not_replaced_highest_generation_is_skipped() {
    // An activation rollback with abandoned-restore retirement off, and an
    // older control plane's suspend finalization over a node-side rollback to
    // `paused`, both retire the pod's execution as something other than
    // `replaced` while its VM stays resident, and nothing newer exists. The
    // fence admits that generation's capture, so a reap's teardown suspend
    // would register the VM as a `ready` snapshot the next restore selects. A
    // pod whose generation has no execution row at all is admitted too.
    for lifecycle in [SandboxLifecycle::Suspended, SandboxLifecycle::Failed] {
        for s in [
            retired_state(lifecycle, false),
            with_executions(lifecycle, Vec::new()),
        ] {
            assert_eq!(
                classify_disposition(Some(&s), POD_GEN),
                Disposition::Skip(SkipClass::CaptureAdmitted),
                "{s:?}"
            );
        }
    }
}

#[test]
fn retired_not_replaced_is_reaped_once_a_newer_execution_materializes() {
    let own = ExecutionSupersessionRow::new(POD_GEN, false, false, true);
    for lifecycle in [SandboxLifecycle::Suspended, SandboxLifecycle::Failed] {
        // A newer claim abandoned before it created a pod never ran: still
        // admitted, so still skipped.
        let s = with_executions(
            lifecycle,
            vec![
                own,
                ExecutionSupersessionRow::new(POD_GEN + 1, false, true, false),
            ],
        );
        assert_eq!(
            classify_disposition(Some(&s), POD_GEN),
            Disposition::Skip(SkipClass::CaptureAdmitted),
            "{lifecycle:?} with an unmaterialized newer claim"
        );
        // A newer execution that materialized a pod, since retired.
        let s = with_executions(
            lifecycle,
            vec![
                own,
                ExecutionSupersessionRow::new(POD_GEN + 1, false, false, true),
            ],
        );
        assert_eq!(
            classify_disposition(Some(&s), POD_GEN),
            Disposition::Orphaned(OrphanReason::RowReverted),
            "{lifecycle:?} with a materialized newer execution"
        );
    }
}

/// Every combination of the pod's own execution row (absent, or each of the
/// four flags) and a newer row (absent, or each flag) the store could return.
fn execution_shapes() -> Vec<Vec<ExecutionSupersessionRow>> {
    let mut own = vec![None];
    let mut newer = vec![None];
    for active in [false, true] {
        for replaced in [false, true] {
            for materialized in [false, true] {
                own.push(Some(ExecutionSupersessionRow::new(
                    POD_GEN,
                    active,
                    replaced,
                    materialized,
                )));
                newer.push(Some(ExecutionSupersessionRow::new(
                    POD_GEN + 1,
                    active,
                    replaced,
                    materialized,
                )));
            }
        }
    }
    let mut shapes = Vec::new();
    for own in &own {
        for newer in &newer {
            shapes.push(own.iter().chain(newer.iter()).copied().collect());
        }
    }
    shapes
}

#[test]
fn unadoptable_pods_are_reaped_exactly_when_the_shared_predicate_holds() {
    // A reap starts the pod's teardown suspend, so the classifier may only
    // reap a pod whose capture `BeginArtifactBackup` refuses. Over the
    // unadoptable pods (no active execution on a settle state, or below the
    // active execution) it reaps exactly those the shared predicate
    // supersedes, and it reaps nothing else. The fence calls the same
    // function; each query's columns are covered by its own Postgres tests.
    for executions in execution_shapes() {
        let refused = execution_generation_superseded(&executions, POD_GEN);
        let active_generation = executions
            .iter()
            .find(|execution| execution.active)
            .map(|execution| execution.generation);
        for lifecycle in [
            SandboxLifecycle::Created,
            SandboxLifecycle::Started,
            SandboxLifecycle::Paused,
            SandboxLifecycle::Suspended,
            SandboxLifecycle::Stopped,
            SandboxLifecycle::Failed,
        ] {
            let s = with_executions(lifecycle, executions.clone());
            let reaped = matches!(
                classify_disposition(Some(&s), POD_GEN),
                Disposition::Orphaned(_)
            );
            let unadoptable = match active_generation {
                Some(active) => active > POD_GEN,
                None => matches!(
                    lifecycle,
                    SandboxLifecycle::Suspended | SandboxLifecycle::Failed
                ),
            };
            if unadoptable {
                assert_eq!(reaped, refused, "{lifecycle:?} {executions:?}");
            } else {
                assert!(!reaped, "{lifecycle:?} {executions:?}");
            }
        }
    }
}

#[test]
fn other_resident_row_with_no_active_execution_is_skipped() {
    // These lifecycles should carry an active execution. Without one the pod
    // is unadoptable, but nothing proves it holds no unique state (a paused
    // VM lives only in its pod), so the loop leaves it alone.
    for lifecycle in [
        SandboxLifecycle::Created,
        SandboxLifecycle::Started,
        SandboxLifecycle::Paused,
        SandboxLifecycle::Stopped,
    ] {
        let s = state(lifecycle, None);
        assert_eq!(
            classify_disposition(Some(&s), POD_GEN),
            Disposition::Skip(SkipClass::NoActiveExecution),
            "lifecycle {lifecycle:?} with no active execution should be skipped"
        );
    }
}

#[test]
fn quarantined_row_is_never_reaped() {
    // Parked for an operator: skipped whatever the generations say.
    for active_generation in [None, Some(POD_GEN), Some(POD_GEN + 1)] {
        let s = state(SandboxLifecycle::Quarantined, active_generation);
        assert_eq!(
            classify_disposition(Some(&s), POD_GEN),
            Disposition::Skip(SkipClass::RowQuarantined),
            "quarantined with active {active_generation:?}"
        );
    }
}

#[test]
fn strictly_older_generation_is_orphaned() {
    // Active execution advanced past this pod's generation → superseded.
    for lifecycle in [
        SandboxLifecycle::Started,
        SandboxLifecycle::Paused,
        SandboxLifecycle::Suspended,
        SandboxLifecycle::Failed,
    ] {
        let s = state(lifecycle, Some(POD_GEN + 1));
        assert_eq!(
            classify_disposition(Some(&s), POD_GEN),
            Disposition::Orphaned(OrphanReason::RowReverted),
            "lifecycle {lifecycle:?} strictly-older pod should be an orphan"
        );
    }
}

#[test]
fn current_generation_pod_is_skipped() {
    // Same generation as the active execution → the current execution's pod
    // (materialized, or still materializing its UID) → skip. A `stopped` row's
    // is the pod a runtime upgrade boots on while the row stays stopped.
    for lifecycle in [
        SandboxLifecycle::Started,
        SandboxLifecycle::Paused,
        SandboxLifecycle::Stopped,
        SandboxLifecycle::Failed,
    ] {
        let s = state(lifecycle, Some(POD_GEN));
        assert_eq!(
            classify_disposition(Some(&s), POD_GEN),
            Disposition::Skip(SkipClass::ActiveRuntime),
            "lifecycle {lifecycle:?} current-generation pod should be skipped"
        );
    }
}

#[test]
fn same_generation_pod_is_never_reaped_even_when_row_reverted() {
    // A same-generation pod on a `suspended` row whose execution is still
    // active is left alone: a restore resuming that generation could still
    // adopt it, and a suspend that raced a wake leaves this same shape with
    // the only copy of the sandbox's state in the pod. It's tallied apart from
    // the live runtimes so the backlog is visible; once a revert retires the
    // execution as `replaced`, this loop reaps the pod as no-active-execution.
    let s = state(SandboxLifecycle::Suspended, Some(POD_GEN));
    assert_eq!(
        classify_disposition(Some(&s), POD_GEN),
        Disposition::Skip(SkipClass::SuspendedSameGeneration)
    );
}

#[test]
fn future_generation_is_skipped() {
    // A pod claiming a generation above the active execution is anomalous
    // (the active execution is the max); never reap on that basis.
    let s = state(SandboxLifecycle::Started, Some(POD_GEN - 1));
    assert_eq!(
        classify_disposition(Some(&s), POD_GEN),
        Disposition::Skip(SkipClass::ActiveRuntime)
    );
}

#[test]
fn unrecognized_row_is_skipped_even_when_otherwise_superseded() {
    // A row that exists but that this loop can't vouch for (non-Kubernetes
    // `managed_by`, or a lifecycle value with no `SandboxLifecycle` variant)
    // is skipped, even with no active execution — it has an owner.
    let s = SandboxRestoreState {
        lifecycle: RowLifecycle::Unrecognized,
        executions: vec![ExecutionSupersessionRow::new(POD_GEN, false, true, true)],
    };
    assert_eq!(
        classify_disposition(Some(&s), POD_GEN),
        Disposition::Skip(SkipClass::UnrecognizedRow)
    );
}

#[test]
fn from_pod_rejects_non_positive_generation() {
    use k8s_openapi::api::core::v1::Pod;
    use pplx_space_sandbox_pod::{
        SANDBOX_EXECUTION_GENERATION_ANNOTATION, SANDBOX_ID_ANNOTATION,
        SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION,
    };
    let pod_with = |generation: &str| {
        let mut pod = Pod::default();
        pod.metadata.name = Some("sbx-a".to_string());
        pod.metadata.uid = Some("uid-a".to_string());
        pod.metadata.annotations = Some(
            [
                (SANDBOX_ID_ANNOTATION, Uuid::now_v7().to_string()),
                (
                    SANDBOX_EXECUTION_GENERATION_ANNOTATION,
                    generation.to_string(),
                ),
                (
                    SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION,
                    "s3://b/k".to_string(),
                ),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect(),
        );
        pod
    };
    let snap = RestorePodSnapshot::from_pod(&SandboxPodView::from(pod_with("3")));
    assert_eq!(snap.generation, Some(3));
    assert!(snap.is_restore);
    for bad in ["0", "-1", "x"] {
        assert_eq!(
            RestorePodSnapshot::from_pod(&SandboxPodView::from(pod_with(bad))).generation,
            None,
            "{bad}"
        );
    }
}

// ---------------------------------------------------------------------------
// Reconciler flow
// ---------------------------------------------------------------------------

fn reconciler(
    cfg: ReconcilerConfig,
    pods: FakePods,
    store: FakeStore,
    clock: Clock,
) -> Reconciler<FakePods, FakeStore> {
    Reconciler::new(cfg, pods, store).with_clock(clock)
}

/// A store state that makes a `POD_GEN` pod an orphan: suspended row whose
/// execution was already retired as `replaced` (no active execution).
fn orphan_state() -> SandboxRestoreState {
    retired_state(SandboxLifecycle::Suspended, true)
}

#[tokio::test]
async fn reaps_orphan_past_threshold_in_live_mode() {
    let sid = sandbox_id();
    let pod = restore_pod("sbx-a", "uid-a", sid, Some("node-1"));
    let pods = FakePods::new(vec![pod]);
    let store = FakeStore::default().with(sid, orphan_state());
    let base = Instant::now();
    let mut r = reconciler(
        config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.orphans_detected, 1);
    // Accepted, not yet confirmed: the pod is terminating until it leaves.
    assert_eq!(report.delete_requested, 1);
    assert_eq!(report.reaped, 0);
    let deletes = r.pod_backend.deletes();
    assert_eq!(deletes.len(), 1);
    assert_eq!(deletes[0].pod_name, "sbx-a");
    assert_eq!(deletes[0].pod_uid.as_str(), "uid-a");
    // The delete carries the fresh resourceVersion precondition.
    assert_eq!(deletes[0].resource_version.as_deref(), Some("100"));
}

#[tokio::test]
async fn dry_run_reports_but_does_not_delete() {
    let sid = sandbox_id();
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, Some("node-1"))]);
    let store = FakeStore::default().with(sid, orphan_state());
    let base = Instant::now();
    let mut r = reconciler(config(true), pods, store, fixed_clock(base, Duration::ZERO));
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.orphans_detected, 1);
    assert_eq!(report.reaped, 1, "dry-run counts the would-reap");
    assert!(
        r.pod_backend.deletes().is_empty(),
        "dry-run deletes nothing"
    );
}

#[tokio::test]
async fn dry_run_reports_each_orphan_once() {
    // Live mode deletes a pod once, so the preview must count it once too —
    // not once per tick while it lingers.
    let sid = sandbox_id();
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, Some("node-1"))]);
    let store = FakeStore::default().with(sid, orphan_state());
    let base = Instant::now();
    let mut r = reconciler(config(true), pods, store, fixed_clock(base, Duration::ZERO));
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let first = r.tick().await;
    let second = r.tick().await;

    assert_eq!(first.reaped, 1);
    assert_eq!(second.reaped, 0, "already previewed");
    assert_eq!(second.already_previewed, 1);
    assert_eq!(second.orphans_detected, 0);
}

#[tokio::test]
async fn orphan_under_threshold_is_too_young() {
    let sid = sandbox_id();
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, None)]);
    let store = FakeStore::default().with(sid, orphan_state());
    let base = Instant::now();
    // No observe_since seed: first observation, so observed age is 0 < threshold.
    let mut r = reconciler(
        config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );

    let report = r.tick().await;

    assert_eq!(report.orphans_detected, 0);
    assert_eq!(report.too_young, 1);
    assert!(r.pod_backend.deletes().is_empty());
}

#[tokio::test]
async fn restoring_row_is_never_reaped() {
    let sid = sandbox_id();
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, Some("node-1"))]);
    let store = FakeStore::default().with(sid, state(SandboxLifecycle::Restoring, Some(POD_GEN)));
    let base = Instant::now();
    let mut r = reconciler(
        config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.orphans_detected, 0);
    assert_eq!(
        report.skipped.get(&SkipClass::RowRestoring).copied(),
        Some(1)
    );
    assert!(r.pod_backend.deletes().is_empty());
}

#[tokio::test]
async fn current_generation_pod_is_never_reaped() {
    let sid = sandbox_id();
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, Some("node-1"))]);
    // Started sandbox whose active execution is at this pod's generation.
    let store = FakeStore::default().with(sid, state(SandboxLifecycle::Started, Some(POD_GEN)));
    let base = Instant::now();
    let mut r = reconciler(
        config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.orphans_detected, 0);
    assert_eq!(
        report.skipped.get(&SkipClass::ActiveRuntime).copied(),
        Some(1)
    );
    assert!(r.pod_backend.deletes().is_empty());
}

#[tokio::test]
async fn capture_admitted_pod_is_never_reaped_in_live_mode() {
    // The pod's execution was retired as `suspended` with nothing newer: the
    // fence would admit its teardown capture, so live mode leaves it alone and
    // tallies it.
    let sid = sandbox_id();
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, Some("node-1"))]);
    let store = FakeStore::default().with(sid, retired_state(SandboxLifecycle::Suspended, false));
    let base = Instant::now();
    let mut r = reconciler(
        config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.orphans_detected, 0);
    assert_eq!(
        report.skipped.get(&SkipClass::CaptureAdmitted).copied(),
        Some(1)
    );
    assert!(r.pod_backend.deletes().is_empty());
}

#[tokio::test]
async fn scan_asks_for_each_sandboxs_lowest_pod_generation() {
    // The store returns execution rows from the floor up, so the floor must be
    // the lowest generation among the sandbox's pods, or the fence verdict for
    // the lower pod would miss its own row.
    let sid = sandbox_id();
    let mut low = restore_pod("sbx-low", "uid-low", sid, None);
    low.generation = Some(POD_GEN - 2);
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, None), low]);
    let store = FakeStore::default().with(sid, state(SandboxLifecycle::Started, Some(POD_GEN)));
    let base = Instant::now();
    let mut r = reconciler(
        config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );

    r.tick().await;

    assert_eq!(
        *r.store.floors.lock().expect("floors lock"),
        vec![(sid, POD_GEN - 2)]
    );
}

#[tokio::test]
async fn recheck_race_with_new_restore_skips_delete() {
    // Scan classifies the pod an orphan (row suspended, no active execution),
    // but between scan and the verify-before-destroy recheck a new restore
    // CAS'd the row back to `restoring`. The reaper must NOT delete it.
    let sid = sandbox_id();
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, Some("node-1"))]);
    let store = FakeStore::default()
        .with(sid, orphan_state())
        .with_recheck(sid, state(SandboxLifecycle::Restoring, Some(POD_GEN)));
    let base = Instant::now();
    let mut r = reconciler(
        config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.orphans_detected, 1);
    assert_eq!(report.reaped, 0);
    assert!(
        r.pod_backend.deletes().is_empty(),
        "must not delete a pod a new restore re-claimed"
    );
}

#[tokio::test]
async fn recheck_that_finds_the_capture_admitted_skips_delete() {
    // At the scan a newer claim is active, so the pod is below the active
    // execution and the fence would refuse its capture. By the recheck that
    // claim was abandoned as `replaced` before it created a pod, so nothing
    // newer ran and the pod's own execution reads `suspended`: the fence
    // would now admit the capture, and the reaper must not delete the pod.
    let sid = sandbox_id();
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, Some("node-1"))]);
    let own = ExecutionSupersessionRow::new(POD_GEN, false, false, true);
    let store = FakeStore::default()
        .with(
            sid,
            with_executions(
                SandboxLifecycle::Suspended,
                vec![
                    own,
                    ExecutionSupersessionRow::new(POD_GEN + 1, true, false, false),
                ],
            ),
        )
        .with_recheck(
            sid,
            with_executions(
                SandboxLifecycle::Suspended,
                vec![
                    own,
                    ExecutionSupersessionRow::new(POD_GEN + 1, false, true, false),
                ],
            ),
        );
    let base = Instant::now();
    let mut r = reconciler(
        config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.orphans_detected, 1);
    assert_eq!(report.reaped, 0);
    assert_eq!(
        r.store.calls.lock().expect("calls lock").get(&sid).copied(),
        Some(2),
        "the recheck must have run"
    );
    assert!(
        r.pod_backend.deletes().is_empty(),
        "must not delete a pod whose capture the fence would now admit"
    );
}

#[tokio::test]
async fn stale_identity_on_fresh_read_skips_delete() {
    let sid = sandbox_id();
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, Some("node-1"))])
        // A newer-generation pod now holds this name.
        .with_fresh(
            "sbx-a",
            FreshRead::Replace(Box::new(restore_pod("sbx-a", "uid-b", sid, Some("node-1")))),
        );
    let store = FakeStore::default().with(sid, orphan_state());
    let base = Instant::now();
    let mut r = reconciler(
        config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.reaped, 0);
    assert!(r.pod_backend.deletes().is_empty());
    assert_eq!(r.observed_count(), 0, "a replaced pod's clock is dropped");
}

#[tokio::test]
async fn changed_identity_on_fresh_read_skips_delete() {
    // Same UID, but the object no longer matches what the scan classified:
    // its generation moved, its owning sandbox changed, or it lost its
    // restore marker. None may fall through to the delete.
    let sid = sandbox_id();
    let other = sandbox_id();
    let variants: [fn(&mut RestorePodSnapshot, SandboxId); 3] = [
        |pod, _| pod.generation = Some(POD_GEN + 1),
        |pod, other| pod.sandbox_id = Some(other),
        |pod, _| pod.is_restore = false,
    ];
    for mutate in variants {
        let mut changed = restore_pod("sbx-a", "uid-a", sid, Some("node-1"));
        mutate(&mut changed, other);
        let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, Some("node-1"))])
            .with_fresh("sbx-a", FreshRead::Replace(Box::new(changed)));
        let store = FakeStore::default().with(sid, orphan_state());
        let base = Instant::now();
        let mut r = reconciler(
            config(false),
            pods,
            store,
            fixed_clock(base, Duration::ZERO),
        );
        r.observe_since("uid-a", base - Duration::from_secs(301));

        let report = r.tick().await;

        assert_eq!(report.reaped, 0);
        assert!(r.pod_backend.deletes().is_empty());
        assert_eq!(r.observed_count(), 0, "a changed identity drops its clock");
    }
}

#[tokio::test]
async fn terminating_on_fresh_read_skips_delete() {
    let sid = sandbox_id();
    let mut terminating = restore_pod("sbx-a", "uid-a", sid, Some("node-1"));
    terminating.terminating = true;
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, Some("node-1"))])
        .with_fresh("sbx-a", FreshRead::Replace(Box::new(terminating)));
    let store = FakeStore::default().with(sid, orphan_state());
    let base = Instant::now();
    let mut r = reconciler(
        config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.reaped, 0);
    assert!(r.pod_backend.deletes().is_empty());
}

#[tokio::test]
async fn fresh_read_error_resets_the_pod_clock() {
    // An authoritative GET that fails is not verified observation: no
    // delete, and the pod re-ages a full threshold.
    let sid = sandbox_id();
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, Some("node-1"))])
        .with_fresh("sbx-a", FreshRead::Error);
    let store = FakeStore::default().with(sid, orphan_state());
    let base = Instant::now();
    let mut r = reconciler(
        config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.reaped, 0);
    assert!(r.pod_backend.deletes().is_empty());
    assert_eq!(
        r.observed_count(),
        0,
        "a failed fresh read must drop the clock"
    );
}

#[tokio::test]
async fn pod_gone_on_fresh_read_skips_delete() {
    let sid = sandbox_id();
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, None)])
        .with_fresh("sbx-a", FreshRead::Gone);
    // A candidate: its execution was retired as `replaced`, so it classifies
    // as an orphan and reaches the fresh read.
    let store = FakeStore::default().with(sid, retired_state(SandboxLifecycle::Failed, true));
    let base = Instant::now();
    let mut r = reconciler(
        config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.orphans_detected, 1);
    assert_eq!(report.reaped, 0);
    assert!(r.pod_backend.deletes().is_empty());
    // The fresh read stopped it: the store saw only the scan, no recheck.
    assert_eq!(
        r.store.calls.lock().expect("calls lock").get(&sid).copied(),
        Some(1)
    );
}

#[tokio::test]
async fn terminating_pod_is_not_a_candidate() {
    let sid = sandbox_id();
    let mut pod = restore_pod("sbx-a", "uid-a", sid, Some("node-1"));
    pod.terminating = true;
    let pods = FakePods::new(vec![pod]);
    let store = FakeStore::default().with(sid, orphan_state());
    let base = Instant::now();
    let mut r = reconciler(
        config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.terminating, 1);
    assert_eq!(report.orphans_detected, 0);
    assert!(r.pod_backend.deletes().is_empty());
}

#[tokio::test]
async fn cache_outage_resets_observation_clock() {
    let sid = sandbox_id();
    let mut pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, None)]);
    pods.ready = false;
    let store = FakeStore::default().with(sid, orphan_state());
    let base = Instant::now();
    let mut r = reconciler(
        config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert!(report.cache_not_ready);
    assert_eq!(
        r.observed_count(),
        0,
        "cold-cache tick must clear the observation clock"
    );
}

#[tokio::test]
async fn classify_failure_resets_observation_clock() {
    let sid = sandbox_id();
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, None)]);
    let store = FakeStore::failing();
    let base = Instant::now();
    let mut r = reconciler(
        config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.orphans_detected, 0);
    assert_eq!(
        r.observed_count(),
        0,
        "a failed classify query must clear the observation clock"
    );
    assert!(r.pod_backend.deletes().is_empty());
}

#[tokio::test]
async fn classify_timeout_resets_observation_clock() {
    // The scan's classify query shares the tick's deadline, so a stalled
    // Postgres can't hold the tick past its budget.
    let sid = sandbox_id();
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, None)]);
    let store = FakeStore {
        block_scan: true,
        ..FakeStore::default().with(sid, orphan_state())
    };
    let mut cfg = config(false);
    cfg.tick_budget = Duration::from_millis(100);
    let base = Instant::now();
    let mut r = reconciler(cfg, pods, store, fixed_clock(base, Duration::ZERO));
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.orphans_detected, 0);
    assert_eq!(
        r.observed_count(),
        0,
        "a timed-out scan must clear the clock"
    );
    assert!(r.pod_backend.deletes().is_empty());
}

#[tokio::test]
async fn db_recheck_error_resets_the_pod_clock() {
    // A recheck that can't reach Postgres is not verified observation: the
    // pod must re-age a full threshold rather than be deleted next tick.
    let sid = sandbox_id();
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, Some("node-1"))]);
    let store = FakeStore {
        fail_recheck: true,
        ..FakeStore::default().with(sid, orphan_state())
    };
    let base = Instant::now();
    let mut r = reconciler(
        config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.reaped, 0);
    assert!(r.pod_backend.deletes().is_empty());
    assert_eq!(
        r.observed_count(),
        0,
        "a failed recheck must drop the clock"
    );
}

#[tokio::test]
async fn db_recheck_timeout_defers_delete() {
    // The per-candidate recheck must be bounded by the tick deadline so a
    // stalled Postgres can't hold the loop past the budget.
    let sid = sandbox_id();
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, Some("node-1"))]);
    let mut store = FakeStore::default().with(sid, orphan_state());
    store.block_recheck = true;
    let mut cfg = config(false);
    cfg.tick_budget = Duration::from_millis(100);
    let base = Instant::now();
    let mut r = reconciler(cfg, pods, store, fixed_clock(base, Duration::ZERO));
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.orphans_detected, 1);
    assert_eq!(report.reaped, 0);
    assert!(
        r.pod_backend.deletes().is_empty(),
        "a stalled recheck must not fall through to delete"
    );
    assert_eq!(
        r.observed_count(),
        0,
        "a timed-out recheck must drop the clock"
    );
}

#[tokio::test]
async fn rate_limit_caps_deletes_per_tick() {
    let mut listed = Vec::new();
    let mut store = FakeStore::default();
    for i in 0..5 {
        let sid = sandbox_id();
        let name = format!("sbx-{i}");
        let uid = format!("uid-{i}");
        listed.push(restore_pod(&name, &uid, sid, Some("node-1")));
        store = store.with(sid, orphan_state());
    }
    let mut cfg = config(false);
    cfg.max_deletes_per_minute = 2;
    let pods = FakePods::new(listed);
    let base = Instant::now();
    let mut r = reconciler(cfg, pods, store, fixed_clock(base, Duration::ZERO));
    for i in 0..5 {
        r.observe_since(&format!("uid-{i}"), base - Duration::from_secs(301));
    }

    let report = r.tick().await;

    assert_eq!(report.orphans_detected, 5);
    assert_eq!(
        report.delete_requested, 2,
        "only the budget is spent this tick"
    );
    assert_eq!(report.rate_limited, 3);
    assert_eq!(r.pod_backend.deletes().len(), 2);
}

#[tokio::test]
async fn rate_budget_frees_at_the_next_tick() {
    // A tick that starts just before the previous tick's charges leave the
    // window waits for them to expire rather than losing the whole tick to
    // rate limiting. The test clock runs in real time from a settable offset,
    // so the wait is observable.
    let mut listed = Vec::new();
    let mut store = FakeStore::default();
    for i in 0..5 {
        let sid = sandbox_id();
        listed.push(restore_pod(
            &format!("sbx-{i}"),
            &format!("uid-{i}"),
            sid,
            Some("node-1"),
        ));
        store = store.with(sid, orphan_state());
    }
    let mut cfg = config(false);
    cfg.max_deletes_per_minute = 2;
    let base = Instant::now();
    let offset = std::sync::Arc::new(Mutex::new(Duration::ZERO));
    let clock_offset = offset.clone();
    let real = Instant::now();
    let clock: Clock = std::sync::Arc::new(move || {
        base + *clock_offset.lock().expect("clock lock") + real.elapsed()
    });
    let mut r = reconciler(cfg, FakePods::new(listed), store, clock);
    for i in 0..5 {
        r.observe_since(&format!("uid-{i}"), base - Duration::from_secs(301));
    }

    let first = r.tick().await;
    // Land 100ms short of the first tick's charges expiring.
    *offset.lock().expect("clock lock") = Duration::from_millis(59_900) - real.elapsed();
    let second = r.tick().await;

    assert_eq!(first.delete_requested, 2);
    assert_eq!(
        second.delete_requested, 2,
        "the previous tick's charges expired"
    );
}

#[tokio::test]
async fn fairness_cursor_rotates_through_a_sorted_backlog() {
    // Budget 1 per tick, every delete conflicting (409 keeps the pod's clock),
    // pods listed out of UID order. Each tick must try the next pod in UID
    // order rather than retrying the same one.
    let mut listed = Vec::new();
    let mut store = FakeStore::default();
    for i in [2, 0, 1] {
        let sid = sandbox_id();
        listed.push(restore_pod(
            &format!("sbx-{i}"),
            &format!("uid-{i}"),
            sid,
            Some("node-1"),
        ));
        store = store.with(sid, orphan_state());
    }
    let mut cfg = config(false);
    cfg.max_deletes_per_minute = 1;
    let pods = FakePods::new(listed).with_delete_outcome(DeleteOutcome::StaleIdentity);
    let base = Instant::now();
    let offset = std::sync::Arc::new(Mutex::new(Duration::ZERO));
    let clock_offset = offset.clone();
    let clock: Clock =
        std::sync::Arc::new(move || base + *clock_offset.lock().expect("clock lock"));
    let mut r = reconciler(cfg, pods, store, clock);
    for i in 0..3 {
        r.observe_since(&format!("uid-{i}"), base - Duration::from_secs(301));
    }

    for tick in 0..3u32 {
        *offset.lock().expect("clock lock") = Duration::from_secs(61) * tick;
        r.tick().await;
    }

    let order: Vec<String> = r
        .pod_backend
        .deletes()
        .into_iter()
        .map(|call| call.pod_uid.as_str().to_string())
        .collect();
    assert_eq!(order, ["uid-0", "uid-1", "uid-2"]);
}

#[tokio::test]
async fn stale_delete_precondition_is_benign() {
    let sid = sandbox_id();
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, Some("node-1"))])
        .with_delete_outcome(DeleteOutcome::StaleIdentity);
    let store = FakeStore::default().with(sid, orphan_state());
    let base = Instant::now();
    let mut r = reconciler(
        config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    // The delete was attempted (budget spent) but the precondition failed, so
    // nothing was reaped. A resourceVersion-only conflict leaves the same pod
    // in place, so the observation clock is preserved (retry next tick), NOT
    // reset — otherwise a just-changed pod would re-age a full threshold.
    assert_eq!(report.reaped, 0);
    assert_eq!(r.pod_backend.deletes().len(), 1);
    assert_eq!(
        r.observed_count(),
        1,
        "a stale-identity conflict must keep the observation clock for retry"
    );
}

#[tokio::test]
async fn missing_row_orphan_is_reaped() {
    // A restore pod whose sandbox row was deleted has no entry in the store —
    // no row-driven reconciler can find it, so this reaper must.
    let sid = sandbox_id();
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, Some("node-1"))]);
    let store = FakeStore::default(); // no row for `sid`
    let base = Instant::now();
    let mut r = reconciler(
        config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.orphans_detected, 1);
    assert_eq!(report.delete_requested, 1);
    assert_eq!(r.pod_backend.deletes().len(), 1);
    assert_eq!(r.pod_backend.deletes()[0].pod_uid.as_str(), "uid-a");
}

// ---------------------------------------------------------------------------
// Teardown confirmation
// ---------------------------------------------------------------------------

/// A reconciler whose live DELETE of `uid-a` was accepted on the first tick,
/// with a settable clock offset for the follow-up ticks.
async fn reconciler_after_accepted_delete() -> (
    Reconciler<FakePods, FakeStore>,
    std::sync::Arc<Mutex<Duration>>,
    SandboxId,
) {
    let sid = sandbox_id();
    let pods = FakePods::new(vec![restore_pod("sbx-a", "uid-a", sid, Some("node-1"))]);
    let store = FakeStore::default().with(sid, orphan_state());
    let base = Instant::now();
    let offset = std::sync::Arc::new(Mutex::new(Duration::ZERO));
    let clock_offset = offset.clone();
    let clock: Clock =
        std::sync::Arc::new(move || base + *clock_offset.lock().expect("clock lock"));
    let mut r = reconciler(config(false), pods, store, clock);
    r.observe_since("uid-a", base - Duration::from_secs(301));
    let first = r.tick().await;
    assert_eq!(first.delete_requested, 1);
    (r, offset, sid)
}

#[tokio::test]
async fn reap_is_confirmed_only_once_the_pod_is_gone() {
    let (mut r, offset, sid) = reconciler_after_accepted_delete().await;
    let mut terminating = restore_pod("sbx-a", "uid-a", sid, Some("node-1"));
    terminating.terminating = true;

    // Still terminating: not reaped, not re-deleted, not stuck yet.
    r.pod_backend.set_listed(vec![terminating]);
    *offset.lock().expect("clock lock") = Duration::from_secs(60);
    let pending = r.tick().await;
    assert_eq!(pending.reaped, 0);
    assert_eq!(pending.teardown_stuck, 0);
    assert_eq!(r.pod_backend.deletes().len(), 1, "no second DELETE");

    // Gone from the cache: that's the confirmed reap.
    r.pod_backend.set_listed(Vec::new());
    *offset.lock().expect("clock lock") = Duration::from_secs(120);
    let confirmed = r.tick().await;
    assert_eq!(confirmed.reaped, 1);

    // Confirmed once.
    let after = r.tick().await;
    assert_eq!(after.reaped, 0);
}

#[tokio::test]
async fn cached_pod_right_after_delete_is_not_redeleted() {
    // The cache can still show the pod as not terminating right after the
    // DELETE; it's in teardown, not a fresh candidate.
    let (mut r, offset, _sid) = reconciler_after_accepted_delete().await;
    *offset.lock().expect("clock lock") = Duration::from_secs(60);
    let report = r.tick().await;
    assert_eq!(report.orphans_detected, 0);
    assert_eq!(report.terminating, 1);
    assert_eq!(r.pod_backend.deletes().len(), 1);
}

#[tokio::test]
async fn lingering_teardown_is_reported_stuck_once() {
    let (mut r, offset, sid) = reconciler_after_accepted_delete().await;
    let mut terminating = restore_pod("sbx-a", "uid-a", sid, Some("node-1"));
    terminating.terminating = true;
    r.pod_backend.set_listed(vec![terminating]);

    *offset.lock().expect("clock lock") = Duration::from_secs(899);
    assert_eq!(r.tick().await.teardown_stuck, 0, "under the threshold");
    *offset.lock().expect("clock lock") = Duration::from_secs(900);
    assert_eq!(r.tick().await.teardown_stuck, 1);
    *offset.lock().expect("clock lock") = Duration::from_secs(960);
    assert_eq!(r.tick().await.teardown_stuck, 0, "reported once");

    // A stuck teardown that finally finishes is still confirmed.
    r.pod_backend.set_listed(Vec::new());
    assert_eq!(r.tick().await.reaped, 1);
}

#[tokio::test]
async fn stale_cache_teardown_is_confirmed_by_the_authoritative_read() {
    // A stalled watch can keep a deleted pod in the cache. Past the stuck
    // threshold the fresh read decides: gone means the reap completed, not a
    // stuck teardown.
    let (mut r, offset, sid) = reconciler_after_accepted_delete().await;
    let mut terminating = restore_pod("sbx-a", "uid-a", sid, Some("node-1"));
    terminating.terminating = true;
    r.pod_backend.set_listed(vec![terminating]);
    r.pod_backend.set_fresh("sbx-a", FreshRead::Gone);

    *offset.lock().expect("clock lock") = Duration::from_secs(900);
    let report = r.tick().await;
    assert_eq!(report.teardown_stuck, 0);
    assert_eq!(report.reaped, 1);
}

// Paused time: the fakes answer in memory, so the hung GET's minimum budget
// elapses as soon as nothing else can run.
#[tokio::test(start_paused = true)]
async fn a_hung_stuck_check_does_not_starve_reaping() {
    // A teardown due for its stuck check whose authoritative GET hangs must not
    // eat the tick: orphan work runs first, the check gets the leftover budget.
    let stuck_sid = sandbox_id();
    let orphan_sid = sandbox_id();
    let mut terminating = restore_pod("sbx-stuck", "uid-stuck", stuck_sid, Some("node-1"));
    terminating.terminating = true;
    let pods = FakePods::new(vec![
        terminating,
        restore_pod("sbx-orphan", "uid-orphan", orphan_sid, Some("node-1")),
    ])
    .with_fresh("sbx-stuck", FreshRead::Hang);
    let store = FakeStore::default().with(orphan_sid, orphan_state());
    let mut cfg = config(false);
    cfg.tick_budget = Duration::from_millis(200);
    let base = Instant::now();
    let offset = std::sync::Arc::new(Mutex::new(Duration::ZERO));
    let clock_offset = offset.clone();
    let clock: Clock =
        std::sync::Arc::new(move || base + *clock_offset.lock().expect("clock lock"));
    let mut r = reconciler(cfg, pods, store, clock);

    // First sighting starts the stuck clock; the orphan isn't old enough yet.
    r.tick().await;
    // Past both thresholds: the stuck check is due and hangs; the orphan is
    // still reaped this tick.
    *offset.lock().expect("clock lock") = Duration::from_secs(901);
    r.observe_since("uid-orphan", base);
    let report = r.tick().await;
    assert_eq!(report.delete_requested, 1);
    assert_eq!(report.teardown_stuck, 0, "unverified, so not reported yet");
    assert_eq!(r.pod_backend.deletes()[0].pod_uid.as_str(), "uid-orphan");
}

#[tokio::test]
async fn stuck_teardown_is_rechecked_so_a_missed_disappearance_settles() {
    // After the one-time stuck report the pod keeps being re-read: if it goes
    // away while the cache stays stale, the reap is still confirmed.
    let (mut r, offset, sid) = reconciler_after_accepted_delete().await;
    let mut terminating = restore_pod("sbx-a", "uid-a", sid, Some("node-1"));
    terminating.terminating = true;
    r.pod_backend.set_listed(vec![terminating]);

    *offset.lock().expect("clock lock") = Duration::from_secs(900);
    assert_eq!(r.tick().await.teardown_stuck, 1);
    // Gone from the apiserver, but the cache still lists it.
    r.pod_backend.set_fresh("sbx-a", FreshRead::Gone);
    *offset.lock().expect("clock lock") = Duration::from_secs(1000);
    assert_eq!(r.tick().await.reaped, 0, "not due for a re-read yet");
    *offset.lock().expect("clock lock") = Duration::from_secs(1800);
    let report = r.tick().await;
    assert_eq!(report.reaped, 1);
    assert_eq!(report.teardown_stuck, 0, "not reported twice");
}

#[tokio::test]
async fn stuck_teardown_checks_run_when_classification_fails() {
    // Stuck checks only need Kubernetes: a Postgres failure doesn't stop them.
    let sid = sandbox_id();
    let mut terminating = restore_pod("sbx-a", "uid-a", sid, Some("node-1"));
    terminating.terminating = true;
    let base = Instant::now();
    let offset = std::sync::Arc::new(Mutex::new(Duration::ZERO));
    let clock_offset = offset.clone();
    let clock: Clock =
        std::sync::Arc::new(move || base + *clock_offset.lock().expect("clock lock"));
    let pods = FakePods::new(vec![
        terminating,
        restore_pod("sbx-b", "uid-b", sandbox_id(), Some("node-1")),
    ]);
    let mut r = reconciler(config(false), pods, FakeStore::failing(), clock);

    r.tick().await;
    *offset.lock().expect("clock lock") = Duration::from_secs(900);
    assert_eq!(r.tick().await.teardown_stuck, 1);
}

#[tokio::test]
async fn a_stuck_pod_still_present_at_a_re_read_is_reported_once() {
    let (mut r, offset, sid) = reconciler_after_accepted_delete().await;
    let mut terminating = restore_pod("sbx-a", "uid-a", sid, Some("node-1"));
    terminating.terminating = true;
    r.pod_backend.set_listed(vec![terminating]);

    *offset.lock().expect("clock lock") = Duration::from_secs(900);
    assert_eq!(r.tick().await.teardown_stuck, 1);
    // Due for a periodic re-read, still there: not reported again.
    *offset.lock().expect("clock lock") = Duration::from_secs(1800);
    assert_eq!(r.tick().await.teardown_stuck, 0);
    *offset.lock().expect("clock lock") = Duration::from_secs(2700);
    assert_eq!(r.tick().await.teardown_stuck, 0);
}

#[tokio::test]
async fn failing_stuck_checks_rotate_through_the_backlog() {
    // More teardowns are due than the per-tick cap and every read fails: each
    // tick must check different pods, not the same prefix forever.
    let mut listed = Vec::new();
    for i in 0..40 {
        let mut pod = restore_pod(&format!("sbx-{i}"), &format!("uid-{i}"), sandbox_id(), None);
        pod.terminating = true;
        listed.push(pod);
    }
    let pods = FakePods::new(listed);
    for i in 0..40 {
        pods.set_fresh(&format!("sbx-{i}"), FreshRead::Error);
    }
    let base = Instant::now();
    let offset = std::sync::Arc::new(Mutex::new(Duration::ZERO));
    let clock_offset = offset.clone();
    let clock: Clock =
        std::sync::Arc::new(move || base + *clock_offset.lock().expect("clock lock"));
    let mut r = reconciler(config(false), pods, FakeStore::default(), clock);
    r.tick().await;

    // Past the threshold: two ticks cover all 40 (32 then the remaining 8).
    *offset.lock().expect("clock lock") = Duration::from_secs(900);
    r.tick().await;
    *offset.lock().expect("clock lock") = Duration::from_secs(901);
    r.tick().await;
    for i in 0..40 {
        r.pod_backend
            .set_fresh(&format!("sbx-{i}"), FreshRead::Same);
    }
    // All 40 were attempted once, so none is due again until a full
    // `teardown_stuck_after` later — then all are re-read and reported.
    *offset.lock().expect("clock lock") = Duration::from_secs(902);
    assert_eq!(r.tick().await.teardown_stuck, 0);
    *offset.lock().expect("clock lock") = Duration::from_secs(1801);
    let first = r.tick().await.teardown_stuck;
    let second = r.tick().await.teardown_stuck;
    assert_eq!(first + second, 40, "every pod reached, cap-sized batches");
}

#[tokio::test]
async fn terminating_pod_seen_after_restart_is_tracked_for_stuck_teardown() {
    // A fresh reconciler (e.g. after a controller restart) that finds a restore
    // pod already terminating adopts it, so a teardown that never finishes is
    // still reported — but its disappearance isn't this loop's reap.
    let sid = sandbox_id();
    let mut terminating = restore_pod("sbx-a", "uid-a", sid, Some("node-1"));
    terminating.terminating = true;
    let pods = FakePods::new(vec![terminating]);
    let base = Instant::now();
    let offset = std::sync::Arc::new(Mutex::new(Duration::ZERO));
    let clock_offset = offset.clone();
    let clock: Clock =
        std::sync::Arc::new(move || base + *clock_offset.lock().expect("clock lock"));
    let mut r = reconciler(config(false), pods, FakeStore::default(), clock);

    assert_eq!(r.tick().await.teardown_stuck, 0);
    *offset.lock().expect("clock lock") = Duration::from_secs(900);
    assert_eq!(r.tick().await.teardown_stuck, 1);
    r.pod_backend.set_listed(Vec::new());
    assert_eq!(r.tick().await.reaped, 0, "not this loop's delete");
}

// ---------------------------------------------------------------------------
// Postgres-backed store test
//
// Exercises the real classify SQL (the `UNNEST` floors and execution
// `LEFT JOIN`, the `managed_by` handling, the active generation, the
// tombstone rows) against a throwaway Postgres.
// They fail without one unless `SPACE_TEST_DEPS_OPTIONAL` is set.
// ---------------------------------------------------------------------------

mod postgres_backed {
    use std::collections::BTreeMap;

    use pplx_space_accounts::{NodeId, OrgId, UserId};
    use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
    use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
    use pplx_space_execution_spec::DiskIoLimits;
    use pplx_space_node_model::{NodeRole, SubstrateKind};
    use pplx_space_node_registration_store::direct::registry::{RegistryNodeWrite, register_node};
    use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
    use pplx_space_postgres_pool::DbErrorKind;
    use pplx_space_sandbox_model::SandboxId;
    use pplx_space_sandbox_store::action_stamp::{ActionStamp, stamp_action_lifecycle};
    use pplx_space_sandbox_store::create::{
        SandboxCreate, finalize_created, insert_unplaced, record_created_placement,
    };
    use pplx_space_sandbox_store::ingest::{
        SuspendedFinalizationCandidate, finalize_suspended, prune_census_absent_sandboxes,
    };
    use pplx_space_sandbox_store::k8s_executions::{
        claim::{insert_creating_claim, reset_to_creating},
        materialize::record_pod_metadata,
        retire::{abandon_unmaterialized_create_claim, finish_generation},
    };
    use pplx_space_sandbox_store::restore_lease::claim_user_restore;
    use pplx_space_sandbox_test_fixtures::{corrupt, other_release};
    use sqlx::PgPool;
    use uuid::Uuid;

    use crate::orphaned_restore_pod_gc::RowLifecycle;
    use crate::orphaned_restore_pod_gc::backend::SandboxStore;
    use crate::orphaned_restore_pod_gc::store::SandboxDbStore;
    use pplx_space_sandbox_model::SandboxLifecycle;
    use pplx_space_sandbox_portability::execution_supersession::ExecutionSupersessionRow;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

    /// An older release recorded `generation`'s pod UID before the
    /// `pod_materialized_at` record existed, and no backfill has stamped it
    /// since: the reader counts it as materialized through the UID alone.
    async fn recorded_before_materialization_record(
        pool: &PgPool,
        sandbox_id: Uuid,
        generation: i64,
    ) -> TestResult {
        let cleared = other_release::pod_recorded_before_materialization_record(
            pool,
            SandboxId::from_uuid(sandbox_id),
            generation,
        )
        .await;
        if cleared
            .as_ref()
            .is_err_and(|error| error.kind() == DbErrorKind::NotFound)
        {
            return Err(
                format!("{sandbox_id}: generation {generation} has no recorded pod UID").into(),
            );
        }
        cleared?;
        Ok(())
    }

    /// A worker of `managed_by` for the sandboxes to land on: a Kubernetes
    /// worker registers as its Node.
    async fn insert_node(pool: &PgPool, managed_by: SubstrateKind) -> TestResult<NodeId> {
        let node_id = NodeId::new();
        if managed_by == SubstrateKind::Kubernetes {
            let mut tx = pool.begin().await?;
            register_k8s_node(
                &mut *tx,
                K8sNodeRegistration {
                    node_id,
                    name: &format!("ip-test-{node_id}"),
                    uid: &format!("uid-{node_id}"),
                    role: NodeRole::Worker,
                    address: Some("192.0.2.30"),
                    state: "registered",
                    manage_state: false,
                    instance_id: None,
                },
                |_| {},
            )
            .await?;
            tx.commit().await?;
        } else {
            register_node(
                pool,
                node_id,
                &RegistryNodeWrite {
                    address: Some("192.0.2.30"),
                    role: NodeRole::Worker,
                    managed_by,
                    state: None,
                    stamp_heartbeat: false,
                },
            )
            .await?;
        }
        Ok(node_id)
    }

    /// A `managed_by` sandbox a create placed on `node_id` and finished
    /// `started`.
    async fn create_started(
        pool: &PgPool,
        node_id: NodeId,
        id: Uuid,
        managed_by: &str,
    ) -> TestResult {
        let sandbox_id = SandboxId::from_uuid(id);
        insert_unplaced(
            pool,
            &SandboxCreate {
                id: sandbox_id,
                name: None,
                user_id: UserId::from_uuid(SEED_USER_ID),
                org_id: OrgId::from_uuid(SEED_ORG_ID),
                managed_by,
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
            },
            false,
            None,
            0,
        )
        .await?;
        record_created_placement(pool, sandbox_id, node_id).await?;
        if !finalize_created(
            pool,
            sandbox_id,
            "started",
            "on_node",
            Some(node_id),
            true,
            None,
        )
        .await?
        {
            return Err(format!("{id}: the create was not finalized").into());
        }
        Ok(())
    }

    /// Claim execution `generation` of `sandbox_id`, then record its pod
    /// running as `pod_uid` when there is one.
    async fn claim_execution(
        pool: &PgPool,
        sandbox_id: Uuid,
        generation: i64,
        pod_uid: Option<&str>,
    ) -> TestResult {
        let id = SandboxId::from_uuid(sandbox_id);
        insert_creating_claim(
            pool,
            id,
            generation,
            &format!("space-sbx-{}-g{generation}", sandbox_id.simple()),
            "sandboxes",
        )
        .await?
        .ok_or_else(|| format!("{sandbox_id}: generation {generation} was not claimed"))?;
        if let Some(pod_uid) = pod_uid
            && !record_pod_metadata(pool, id, generation, Some(pod_uid), Some("192.0.2.31")).await?
        {
            return Err(
                format!("{sandbox_id}: generation {generation}'s pod was not recorded").into(),
            );
        }
        Ok(())
    }

    /// Retire `sandbox_id`'s active execution `generation` as `state`.
    async fn retire(pool: &PgPool, sandbox_id: Uuid, generation: i64, state: &str) -> TestResult {
        if !finish_generation(pool, SandboxId::from_uuid(sandbox_id), generation, state).await? {
            return Err(format!("{sandbox_id}: generation {generation} is not active").into());
        }
        Ok(())
    }

    /// The node reports `sandbox_id` suspended with no backup artifact: the
    /// row goes `suspended` and its active execution, if any, retires as
    /// `suspended`.
    async fn publish_suspended(pool: &PgPool, sandbox_id: Uuid) -> TestResult {
        let id = SandboxId::from_uuid(sandbox_id);
        let mut tx = pool.begin().await?;
        let finalized = finalize_suspended(
            &mut *tx,
            &[SuspendedFinalizationCandidate {
                sandbox_id: id,
                clear_marker: false,
                published_artifact: None,
                published_execution_identity: None,
            }],
        )
        .await?;
        if !finalized.iter().any(|(finalized, _)| *finalized == id) {
            return Err(format!("{sandbox_id}: the suspend was not finalized").into());
        }
        tx.commit().await?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn classify_sandboxes_reads_lifecycle_and_generation() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let store = SandboxDbStore::new(pool.clone());
        let k8s_node = insert_node(pool, SubstrateKind::Kubernetes).await?;
        let direct_node = insert_node(pool, SubstrateKind::Space).await?;

        let suspended = Uuid::now_v7();
        let started = Uuid::now_v7();
        let non_k8s = Uuid::now_v7();
        let missing = Uuid::now_v7();
        // A soft-delete tombstone (`lifecycle = 'deleted'`) — a value
        // `SandboxLifecycle` has no variant for. Its presence in the batch must
        // NOT abort the query's decode; it is excluded so the caller reaps its
        // pod via the row-absent (`SandboxMissing`) path. A complete Direct
        // census writes it.
        let deleted = Uuid::now_v7();
        // A lifecycle value with no `SandboxLifecycle` variant, standing in for
        // stray lifecycle text. It must come back as `Unrecognized` (skipped),
        // not fail the batch.
        let cleanup_required = Uuid::now_v7();
        create_started(pool, k8s_node, suspended, "k8s").await?;
        claim_execution(pool, suspended, 1, Some("uid-first")).await?;
        retire(pool, suspended, 1, "replaced").await?;
        claim_execution(pool, suspended, 2, Some("uid-old")).await?;
        retire(pool, suspended, 2, "replaced").await?;
        publish_suspended(pool, suspended).await?;
        create_started(pool, k8s_node, started, "k8s").await?;
        // A retired (inactive) execution at or above the floor comes back as
        // a row but must not be mistaken for the active one.
        claim_execution(pool, started, 1, Some("uid-first")).await?;
        retire(pool, started, 1, "replaced").await?;
        claim_execution(pool, started, 2, Some("uid-retired")).await?;
        retire(pool, started, 2, "replaced").await?;
        claim_execution(pool, started, 3, Some("uid-live")).await?;
        create_started(pool, direct_node, non_k8s, "space").await?;
        if !stamp_action_lifecycle(pool, SandboxId::from_uuid(non_k8s), ActionStamp::Suspend)
            .await?
        {
            return Err("the Direct suspend stamp was refused".into());
        }
        create_started(pool, direct_node, deleted, "space").await?;
        let mut tx = pool.begin().await?;
        prune_census_absent_sandboxes(
            &mut *tx,
            direct_node,
            &[SandboxId::from_uuid(deleted)],
            "network-policy",
        )
        .await?;
        tx.commit().await?;
        create_started(pool, k8s_node, cleanup_required, "k8s").await?;
        // Fails with `NotFound` when the cleanup_required row is gone.
        corrupt::node_local_cleanup_status_as_lifecycle(
            pool,
            SandboxId::from_uuid(cleanup_required),
        )
        .await?;
        recorded_before_materialization_record(pool, suspended, 2).await?;

        let states = store
            .classify_sandboxes(&[
                (SandboxId::from_uuid(suspended), 2),
                (SandboxId::from_uuid(started), 2),
                (SandboxId::from_uuid(non_k8s), 1),
                (SandboxId::from_uuid(missing), 1),
                (SandboxId::from_uuid(deleted), 1),
                (SandboxId::from_uuid(cleanup_required), 1),
            ])
            .await?;

        // Suspended: present, no active execution → no generation.
        let s = states
            .get(&SandboxId::from_uuid(suspended))
            .expect("suspended sandbox classified");
        assert_eq!(
            s.lifecycle,
            RowLifecycle::Known(SandboxLifecycle::Suspended)
        );
        assert_eq!(s.active_generation(), None);
        assert_eq!(
            s.executions,
            vec![ExecutionSupersessionRow::new(2, false, true, true)]
        );
        // Started: present, active execution's generation surfaced.
        let s = states
            .get(&SandboxId::from_uuid(started))
            .expect("started sandbox classified");
        assert_eq!(s.lifecycle, RowLifecycle::Known(SandboxLifecycle::Started));
        assert_eq!(s.active_generation(), Some(3));
        let mut executions = s.executions.clone();
        executions.sort_by_key(|execution| execution.generation);
        assert_eq!(
            executions,
            vec![
                ExecutionSupersessionRow::new(2, false, true, true),
                ExecutionSupersessionRow::new(3, true, false, true),
            ]
        );
        // Non-k8s and unrecognized-lifecycle rows are present but
        // `Unrecognized` (skipped at the caller), not absent — an absent row
        // would read as `SandboxMissing` and get its pod reaped.
        for id in [non_k8s, cleanup_required] {
            let s = states
                .get(&SandboxId::from_uuid(id))
                .expect("existing row classified");
            assert_eq!(s.lifecycle, RowLifecycle::Unrecognized);
        }
        // Missing and deleted-tombstone rows are absent (SandboxMissing at the
        // caller).
        assert!(!states.contains_key(&SandboxId::from_uuid(missing)));
        assert!(!states.contains_key(&SandboxId::from_uuid(deleted)));
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn classify_sandboxes_reads_executions_from_the_floor_up() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let store = SandboxDbStore::new(pool.clone());
        let node = insert_node(pool, SubstrateKind::Kubernetes).await?;

        // A suspend finalization's shape: the pod's own execution retired as
        // `suspended` with a pod, nothing newer. Rows below the floor are
        // left out; a newer claim that never created a pod reads as
        // unmaterialized; a sandbox with nothing at or above the floor still
        // comes back, with no rows.
        let sandbox = Uuid::now_v7();
        let empty = Uuid::now_v7();
        // The active execution comes back even below the floor, so the
        // classifier always sees it.
        let active_below = Uuid::now_v7();
        create_started(pool, node, sandbox, "k8s").await?;
        claim_execution(pool, sandbox, 1, Some("uid-1")).await?;
        retire(pool, sandbox, 1, "replaced").await?;
        claim_execution(pool, sandbox, 2, Some("uid-2")).await?;
        publish_suspended(pool, sandbox).await?;
        // A restore whose first claim never created a pod.
        claim_user_restore(
            pool,
            SandboxId::from_uuid(sandbox),
            60,
            Uuid::now_v7(),
            0,
            None,
        )
        .await?
        .ok_or("the restore claim was refused")?;
        claim_execution(pool, sandbox, 3, None).await?;
        if !abandon_unmaterialized_create_claim(pool, SandboxId::from_uuid(sandbox), 3, None)
            .await?
        {
            return Err("generation 3 was not abandoned".into());
        }
        // Materialized by the set-once record alone: its pod UID was
        // cleared after the pod was created, before the node reported the
        // sandbox suspended again.
        claim_execution(pool, sandbox, 4, None).await?;
        if !record_pod_metadata(pool, SandboxId::from_uuid(sandbox), 4, Some("uid-4"), None).await?
        {
            return Err("generation 4's pod was not recorded".into());
        }
        if !reset_to_creating(pool, SandboxId::from_uuid(sandbox), 4, None).await? {
            return Err("generation 4 was not reset".into());
        }
        publish_suspended(pool, sandbox).await?;
        create_started(pool, node, empty, "k8s").await?;
        claim_execution(pool, empty, 1, Some("uid-e")).await?;
        publish_suspended(pool, empty).await?;
        create_started(pool, node, active_below, "k8s").await?;
        claim_execution(pool, active_below, 1, Some("uid-first")).await?;
        retire(pool, active_below, 1, "replaced").await?;
        claim_execution(pool, active_below, 2, Some("uid-a")).await?;
        recorded_before_materialization_record(pool, sandbox, 2).await?;

        let states = store
            .classify_sandboxes(&[
                (SandboxId::from_uuid(sandbox), 2),
                (SandboxId::from_uuid(empty), 5),
                (SandboxId::from_uuid(active_below), 4),
            ])
            .await?;

        let s = states
            .get(&SandboxId::from_uuid(sandbox))
            .expect("sandbox classified");
        let mut executions = s.executions.clone();
        executions.sort_by_key(|execution| execution.generation);
        assert_eq!(
            executions,
            vec![
                ExecutionSupersessionRow::new(2, false, false, true),
                ExecutionSupersessionRow::new(3, false, true, false),
                ExecutionSupersessionRow::new(4, false, false, true),
            ]
        );
        let e = states
            .get(&SandboxId::from_uuid(empty))
            .expect("sandbox with no rows above the floor classified");
        assert_eq!(
            e.lifecycle,
            RowLifecycle::Known(SandboxLifecycle::Suspended)
        );
        assert!(e.executions.is_empty());
        let a = states
            .get(&SandboxId::from_uuid(active_below))
            .expect("sandbox with its active execution below the floor classified");
        assert_eq!(
            a.executions,
            vec![ExecutionSupersessionRow::new(2, true, false, true)]
        );
        assert_eq!(a.active_generation(), Some(2));
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Terminal pods
// ---------------------------------------------------------------------------

/// Restore and terminal pods only; `running_pods` off.
fn terminal_scope(terminal_pods: bool) -> ScanScope {
    ScanScope {
        terminal_pods,
        suspended_warm_pods: false,
        running_pods_created_before: None,
    }
}

fn terminal_config(dry_run: bool) -> ReconcilerConfig {
    ReconcilerConfig {
        terminal_pods: true,
        ..config(dry_run)
    }
}

/// A terminal pod is reaped exactly when nothing owns it: no row, or a
/// `suspended` row with no active execution.
#[test]
fn a_terminal_pod_is_orphaned_only_when_nothing_owns_it() {
    use SandboxLifecycle as L;
    assert_eq!(
        classify_terminal_pod(None),
        Disposition::Orphaned(OrphanReason::SandboxMissing)
    );
    for replaced in [false, true] {
        assert_eq!(
            classify_terminal_pod(Some(&retired_state(L::Suspended, replaced))),
            Disposition::Orphaned(OrphanReason::SuspendedTerminalPod),
            "replaced={replaced}"
        );
    }
    assert_eq!(
        classify_terminal_pod(Some(&state(L::Suspended, None))),
        Disposition::Orphaned(OrphanReason::SuspendedTerminalPod)
    );
    for lifecycle in [
        L::Created,
        L::Creating,
        L::Started,
        L::Starting,
        L::Stopped,
        L::Stopping,
        L::Paused,
        L::Pausing,
        L::Resuming,
        L::Suspending,
        L::Restoring,
        L::Deleting,
        L::Checkpointing,
        L::Failed,
        L::Quarantined,
    ] {
        for active in [None, Some(POD_GEN)] {
            assert_eq!(
                classify_terminal_pod(Some(&state(lifecycle, active))),
                Disposition::Skip(SkipClass::TerminalPodOwned),
                "{lifecycle:?} active={active:?}"
            );
        }
    }
    // A suspended row whose execution is still active: the suspend hasn't
    // finished retiring it.
    assert_eq!(
        classify_terminal_pod(Some(&state(L::Suspended, Some(POD_GEN)))),
        Disposition::Skip(SkipClass::TerminalPodOwned)
    );
    assert_eq!(
        classify_terminal_pod(Some(&SandboxRestoreState {
            lifecycle: RowLifecycle::Unrecognized,
            executions: Vec::new(),
        })),
        Disposition::Skip(SkipClass::UnrecognizedRow)
    );
}

/// A restore pod whose VM exited after a later suspend is the capture-admitted
/// shape for a running pod, but holds nothing once terminal: with
/// `terminal_pods` on it is reaped, and off it keeps the restore verdict.
#[test]
fn a_terminal_restore_pod_on_a_suspended_row_is_reaped_only_with_terminal_pods() {
    let sid = sandbox_id();
    let pod = RestorePodSnapshot {
        terminal: true,
        ..restore_pod("sbx-a", "uid-a", sid, Some("node-1"))
    };
    let suspended = retired_state(SandboxLifecycle::Suspended, false);
    assert_eq!(
        classify_pod(Some(&suspended), &pod, POD_GEN, terminal_scope(false)),
        Disposition::Skip(SkipClass::CaptureAdmitted)
    );
    assert_eq!(
        classify_pod(Some(&suspended), &pod, POD_GEN, terminal_scope(true)),
        Disposition::Orphaned(OrphanReason::SuspendedTerminalPod)
    );
    // A running restore pod keeps the restore verdict either way.
    let running = restore_pod("sbx-a", "uid-a", sid, Some("node-1"));
    assert_eq!(
        classify_pod(Some(&suspended), &running, POD_GEN, terminal_scope(true)),
        Disposition::Skip(SkipClass::CaptureAdmitted)
    );
    // A restore pod the restore verdict reaps is reaped whatever the switch.
    let missing = classify_pod(None, &running, POD_GEN, terminal_scope(false));
    assert_eq!(missing, Disposition::Orphaned(OrphanReason::SandboxMissing));
}

#[test]
fn from_pod_reads_the_phase_and_the_warm_pool_label() {
    use k8s_openapi::api::core::v1::{Pod, PodStatus};
    use pplx_space_sandbox_pod::{SANDBOX_POOL_ROLE_KEY, SANDBOX_POOL_ROLE_WARM};
    let pod_with = |phase: &str, warm: bool| {
        let mut pod = Pod::default();
        pod.metadata.name = Some("sbx-a".to_string());
        pod.metadata.uid = Some("uid-a".to_string());
        if warm {
            pod.metadata.labels = Some(
                [(
                    SANDBOX_POOL_ROLE_KEY.to_string(),
                    SANDBOX_POOL_ROLE_WARM.to_string(),
                )]
                .into_iter()
                .collect(),
            );
        }
        pod.status = Some(PodStatus {
            phase: Some(phase.to_string()),
            ..PodStatus::default()
        });
        RestorePodSnapshot::from_pod(&SandboxPodView::from(pod))
    };
    for (phase, terminal) in [
        ("Succeeded", true),
        ("Failed", true),
        ("Running", false),
        ("Pending", false),
    ] {
        let snap = pod_with(phase, false);
        assert_eq!(snap.terminal, terminal, "{phase}");
        assert!(!snap.warm_pool, "{phase}");
        assert_eq!(snap.is_scanned(terminal_scope(true)), terminal, "{phase}");
        assert!(!snap.is_scanned(terminal_scope(false)), "{phase}");
    }
    let warm = pod_with("Succeeded", true);
    assert!(warm.terminal && warm.warm_pool);
    assert!(
        !warm.is_scanned(terminal_scope(true)),
        "the warm-pool sweep owns warm pods"
    );
}

/// The idle or timeout delete: the row is gone and the pod stays `Completed`.
#[tokio::test]
async fn a_terminal_pod_whose_sandbox_was_deleted_is_reaped() {
    let sid = sandbox_id();
    let pods = FakePods::new(vec![terminal_pod("sbx-a", "uid-a", sid)]);
    let base = Instant::now();
    let mut r = reconciler(
        terminal_config(false),
        pods,
        FakeStore::default(),
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.scanned, 1);
    assert_eq!(report.delete_requested, 1);
    let deletes = r.pod_backend.deletes();
    assert_eq!(deletes.len(), 1);
    assert_eq!(deletes[0].pod_name, "sbx-a");
    assert_eq!(deletes[0].pod_uid.as_str(), "uid-a");
    assert_eq!(deletes[0].resource_version.as_deref(), Some("100"));
}

/// The idle or timeout suspend: the row is `suspended`, its execution retired
/// as `suspended`, and the pod stays `Completed`.
#[tokio::test]
async fn a_terminal_pod_whose_sandbox_suspended_is_reaped() {
    let sid = sandbox_id();
    let pods = FakePods::new(vec![terminal_pod("sbx-a", "uid-a", sid)]);
    let store = FakeStore::default().with(sid, retired_state(SandboxLifecycle::Suspended, false));
    let base = Instant::now();
    let mut r = reconciler(
        terminal_config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.delete_requested, 1);
    assert_eq!(r.pod_backend.deletes().len(), 1);
}

#[tokio::test]
async fn terminal_pods_are_left_alone_with_the_switch_off() {
    let sid = sandbox_id();
    let pods = FakePods::new(vec![terminal_pod("sbx-a", "uid-a", sid)]);
    let base = Instant::now();
    let mut r = reconciler(
        config(false),
        pods,
        FakeStore::default(),
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.scanned, 0);
    assert!(r.pod_backend.deletes().is_empty());
}

/// A terminal pod something still owns, and a terminal pod of the warm pool,
/// are never deleted; nor is one too young to have outlasted the threshold.
#[tokio::test]
async fn owned_warm_or_young_terminal_pods_are_never_reaped() {
    let stopped = sandbox_id();
    let warm = sandbox_id();
    let young = sandbox_id();
    let pods = FakePods::new(vec![
        terminal_pod("sbx-stopped", "uid-stopped", stopped),
        RestorePodSnapshot {
            warm_pool: true,
            ..terminal_pod("sbx-warm", "uid-warm", warm)
        },
        terminal_pod("sbx-young", "uid-young", young),
    ]);
    let store = FakeStore::default().with(stopped, state(SandboxLifecycle::Stopped, Some(POD_GEN)));
    let base = Instant::now();
    let mut r = reconciler(
        terminal_config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-stopped", base - Duration::from_secs(301));
    r.observe_since("uid-warm", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.scanned, 2, "the warm pod isn't scanned");
    assert_eq!(report.skipped.get(&SkipClass::TerminalPodOwned), Some(&1));
    assert_eq!(report.too_young, 1);
    assert!(r.pod_backend.deletes().is_empty());
}

/// A terminal pod the re-read finds is no longer one this loop scans (here,
/// the warm pool took it over) is a changed identity: it is left alone before
/// the owning row is read again.
#[tokio::test]
async fn a_terminal_pod_whose_identity_changed_on_the_fresh_read_is_left_alone() {
    let sid = sandbox_id();
    let pod = terminal_pod("sbx-a", "uid-a", sid);
    let pods = FakePods::new(vec![pod.clone()]).with_fresh(
        "sbx-a",
        FreshRead::Replace(Box::new(RestorePodSnapshot {
            warm_pool: true,
            ..pod
        })),
    );
    let base = Instant::now();
    let mut r = reconciler(
        terminal_config(false),
        pods,
        FakeStore::default(),
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    r.tick().await;

    assert!(r.pod_backend.deletes().is_empty());
    assert_eq!(
        r.store.calls.lock().expect("calls lock").get(&sid),
        Some(&1),
        "only the scan reads the row; a changed identity is never rechecked"
    );
}

/// A row recreated or resumed between the scan and the delete stops the
/// delete: the recheck classifies the terminal pod from Postgres again.
#[tokio::test]
async fn a_terminal_pod_whose_row_reappears_on_recheck_is_left_alone() {
    let sid = sandbox_id();
    let pods = FakePods::new(vec![terminal_pod("sbx-a", "uid-a", sid)]);
    let store = FakeStore::default()
        .with(sid, retired_state(SandboxLifecycle::Suspended, false))
        .with_recheck(sid, state(SandboxLifecycle::Restoring, Some(POD_GEN + 1)));
    let base = Instant::now();
    let mut r = reconciler(
        terminal_config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    r.tick().await;

    assert!(r.pod_backend.deletes().is_empty());
}

// ---------------------------------------------------------------------------
// Running pods
// ---------------------------------------------------------------------------

/// The age floor `running_config` sets.
const RUNNING_MIN_AGE: Duration = Duration::from_secs(900);

fn running_config(dry_run: bool) -> ReconcilerConfig {
    ReconcilerConfig {
        running_pods: true,
        running_pod_min_age: PositiveDuration::new_panic(RUNNING_MIN_AGE),
        ..config(dry_run)
    }
}

/// A running fresh-create pod created `age` ago.
fn running_pod(name: &str, uid: &str, sandbox_id: SandboxId, age: Duration) -> RestorePodSnapshot {
    RestorePodSnapshot {
        is_restore: false,
        created_at: Some(jiff::Timestamp::now() - age),
        ..restore_pod(name, uid, sandbox_id, Some("node-1"))
    }
}

/// Old enough for `running_config`'s floor, with margin.
const OLD: Duration = Duration::from_secs(3600);

/// A running pod is reaped exactly when its row is gone; a row in any
/// lifecycle, or one this loop can't read, keeps it.
#[test]
fn a_running_pod_is_orphaned_only_when_its_row_is_gone() {
    use SandboxLifecycle as L;
    assert_eq!(
        classify_running_pod(None),
        Disposition::Orphaned(OrphanReason::SandboxMissing)
    );
    for lifecycle in [
        L::Created,
        L::Creating,
        L::Started,
        L::Starting,
        L::Stopped,
        L::Stopping,
        L::Paused,
        L::Pausing,
        L::Resuming,
        L::Suspended,
        L::Suspending,
        L::Restoring,
        L::Deleting,
        L::Checkpointing,
        L::Failed,
        L::Quarantined,
    ] {
        for active in [None, Some(POD_GEN)] {
            assert_eq!(
                classify_running_pod(Some(&state(lifecycle, active))),
                Disposition::Skip(SkipClass::RunningPodOwned),
                "{lifecycle:?} active={active:?}"
            );
        }
    }
    assert_eq!(
        classify_running_pod(Some(&SandboxRestoreState {
            lifecycle: RowLifecycle::Unrecognized,
            executions: Vec::new(),
        })),
        Disposition::Skip(SkipClass::RunningPodOwned)
    );
}

/// The running scope takes only running or pending pods that are neither
/// restore nor warm-pool pods and are older than the floor; it is empty with
/// the switch off.
#[test]
fn the_running_scope_takes_only_old_non_restore_pods_outside_the_warm_pool() {
    let sid = sandbox_id();
    let on = running_config(false).scan_scope(jiff::Timestamp::now());
    let off = config(false).scan_scope(jiff::Timestamp::now());
    let old = running_pod("sbx-a", "uid-a", sid, OLD);
    assert!(old.is_scanned(on));
    assert!(!old.is_scanned(off), "the switch is off");
    let young = running_pod("sbx-a", "uid-a", sid, Duration::from_secs(60));
    assert!(!young.is_scanned(on), "younger than the floor");
    let undated = RestorePodSnapshot {
        created_at: None,
        ..old.clone()
    };
    assert!(!undated.is_scanned(on), "no creation time to age");
    let warm = RestorePodSnapshot {
        warm_pool: true,
        ..old.clone()
    };
    assert!(!warm.is_scanned(on), "the warm-pool sweep owns warm pods");
    let terminal = RestorePodSnapshot {
        terminal: true,
        ..old.clone()
    };
    assert!(
        !terminal.is_scanned(on),
        "a terminal pod is in the terminal scope only"
    );
    let restore = RestorePodSnapshot {
        is_restore: true,
        ..old
    };
    assert!(!restore.is_running_scanned(on));
    // A restore pod keeps its own verdict, so a row that owns it can still
    // supersede it.
    assert_eq!(
        classify_pod(
            Some(&state(SandboxLifecycle::Started, Some(POD_GEN + 1))),
            &restore,
            POD_GEN,
            on,
        ),
        Disposition::Orphaned(OrphanReason::RowReverted)
    );
}

/// The shape a delete leaves when its teardown never reached the pod: the row
/// is gone and the pod keeps running. It is deleted under its UID and
/// resourceVersion.
#[tokio::test]
async fn a_running_pod_whose_sandbox_was_deleted_is_reaped() {
    let sid = sandbox_id();
    let pods = FakePods::new(vec![running_pod("sbx-a", "uid-a", sid, OLD)]);
    let base = Instant::now();
    let mut r = reconciler(
        running_config(false),
        pods,
        FakeStore::default(),
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.scanned, 1);
    assert_eq!(report.delete_requested, 1);
    let deletes = r.pod_backend.deletes();
    assert_eq!(deletes.len(), 1);
    assert_eq!(deletes[0].pod_name, "sbx-a");
    assert_eq!(deletes[0].pod_uid.as_str(), "uid-a");
    assert_eq!(deletes[0].resource_version.as_deref(), Some("100"));
}

#[tokio::test]
async fn running_pods_are_left_alone_with_the_switch_off() {
    let sid = sandbox_id();
    let pods = FakePods::new(vec![running_pod("sbx-a", "uid-a", sid, OLD)]);
    let base = Instant::now();
    let mut r = reconciler(
        terminal_config(false),
        pods,
        FakeStore::default(),
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.scanned, 0);
    assert!(r.pod_backend.deletes().is_empty());
}

/// A running pod whose row exists, a warm-pool pod, a pod younger than the
/// age floor and an orphan not yet observed for the threshold are never
/// deleted, and dry-run deletes nothing.
#[tokio::test]
async fn owned_warm_young_or_unaged_running_pods_are_never_reaped() {
    let owned = sandbox_id();
    let warm = sandbox_id();
    let young = sandbox_id();
    let fresh = sandbox_id();
    let pods = FakePods::new(vec![
        running_pod("sbx-owned", "uid-owned", owned, OLD),
        RestorePodSnapshot {
            warm_pool: true,
            ..running_pod("sbx-warm", "uid-warm", warm, OLD)
        },
        running_pod("sbx-young", "uid-young", young, Duration::from_secs(60)),
        running_pod("sbx-fresh", "uid-fresh", fresh, OLD),
    ]);
    let store = FakeStore::default().with(owned, state(SandboxLifecycle::Started, Some(POD_GEN)));
    let base = Instant::now();
    let mut r = reconciler(
        running_config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    for uid in ["uid-owned", "uid-warm", "uid-young"] {
        r.observe_since(uid, base - Duration::from_secs(301));
    }

    let report = r.tick().await;

    assert_eq!(
        report.scanned, 2,
        "neither the warm nor the young pod is scanned"
    );
    assert_eq!(report.skipped.get(&SkipClass::RunningPodOwned), Some(&1));
    assert_eq!(
        report.too_young, 1,
        "the unaged orphan waits for the threshold"
    );
    assert!(r.pod_backend.deletes().is_empty());
}

#[tokio::test]
async fn a_running_orphan_is_only_reported_in_dry_run() {
    let sid = sandbox_id();
    let pods = FakePods::new(vec![running_pod("sbx-a", "uid-a", sid, OLD)]);
    let base = Instant::now();
    let mut r = reconciler(
        running_config(true),
        pods,
        FakeStore::default(),
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.reaped, 1, "counted as would-reap");
    assert!(r.pod_backend.deletes().is_empty());
}

/// A row that reappears between the scan and the delete stops it: the
/// recheck classifies the running pod from Postgres again.
#[tokio::test]
async fn a_running_pod_whose_row_reappears_on_recheck_is_left_alone() {
    let sid = sandbox_id();
    let pods = FakePods::new(vec![running_pod("sbx-a", "uid-a", sid, OLD)]);
    let store =
        FakeStore::default().with_recheck(sid, state(SandboxLifecycle::Started, Some(POD_GEN)));
    let base = Instant::now();
    let mut r = reconciler(
        running_config(false),
        pods,
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    r.tick().await;

    assert!(r.pod_backend.deletes().is_empty());
}

// ---------------------------------------------------------------------------
// Suspended warm pods
// ---------------------------------------------------------------------------

fn suspended_warm_config(dry_run: bool) -> ReconcilerConfig {
    ReconcilerConfig {
        suspended_warm_pods: true,
        ..config(dry_run)
    }
}

/// A running warm-pool pod at its first generation.
fn warm_pod(name: &str, uid: &str, sandbox_id: SandboxId) -> RestorePodSnapshot {
    RestorePodSnapshot {
        warm_pool: true,
        running: true,
        generation: Some(1),
        ..running_pod(name, uid, sandbox_id, OLD)
    }
}

fn execution(generation: i64, active: bool) -> ExecutionSupersessionRow {
    ExecutionSupersessionRow::new(generation, active, false, true)
}

/// A completed suspend: the first execution is retired and nothing is newer.
fn suspended_row() -> SandboxRestoreState {
    with_executions(SandboxLifecycle::Suspended, vec![execution(1, false)])
}

#[test]
fn a_warm_pod_is_a_candidate_only_after_a_completed_suspend() {
    use SandboxLifecycle as L;
    let owned = Disposition::Skip(SkipClass::WarmPodOwned);
    let candidate = Disposition::Orphaned(OrphanReason::SuspendedWarmPod);
    assert_eq!(
        classify_suspended_warm_pod(None, 1),
        Disposition::Skip(SkipClass::WarmPodUnclaimed)
    );
    assert_eq!(
        classify_suspended_warm_pod(
            Some(&SandboxRestoreState {
                lifecycle: RowLifecycle::Unrecognized,
                executions: vec![execution(1, false)],
            }),
            1
        ),
        Disposition::Skip(SkipClass::UnrecognizedRow)
    );
    for lifecycle in [
        L::Created,
        L::Creating,
        L::Started,
        L::Starting,
        L::Stopped,
        L::Stopping,
        L::Paused,
        L::Pausing,
        L::Resuming,
        L::Suspended,
        L::Suspending,
        L::Restoring,
        L::Deleting,
        L::Checkpointing,
        L::Failed,
        L::Quarantined,
    ] {
        let retired = with_executions(lifecycle, vec![execution(1, false)]);
        let want = if lifecycle == L::Suspended {
            candidate
        } else {
            owned
        };
        assert_eq!(
            classify_suspended_warm_pod(Some(&retired), 1),
            want,
            "{lifecycle:?}"
        );
    }
    for (label, executions) in [
        ("active", vec![execution(1, true)]),
        (
            "newer active",
            vec![execution(1, false), execution(2, true)],
        ),
        (
            "newer retired",
            vec![execution(1, false), execution(2, false)],
        ),
        ("none recorded", Vec::new()),
    ] {
        assert_eq!(
            classify_suspended_warm_pod(Some(&with_executions(L::Suspended, executions)), 1),
            owned,
            "{label}"
        );
    }
}

/// The switch takes running warm pods at generation 1 that capture nothing on
/// teardown, and neither it nor `running_pods` widens the other.
#[test]
fn the_suspended_warm_scope_is_separate_from_the_running_scope() {
    let now = jiff::Timestamp::now();
    let on = suspended_warm_config(false).scan_scope(now);
    let warm = warm_pod("sbx-a", "uid-a", sandbox_id());
    assert!(warm.is_scanned(on));
    for other in [config(false), running_config(false), terminal_config(false)] {
        assert!(!warm.is_scanned(other.scan_scope(now)), "{other:?}");
    }
    for (label, pod) in [
        (
            "outside the warm pool",
            RestorePodSnapshot {
                warm_pool: false,
                ..warm.clone()
            },
        ),
        (
            "not running",
            RestorePodSnapshot {
                running: false,
                ..warm.clone()
            },
        ),
        (
            "restored since",
            RestorePodSnapshot {
                generation: Some(2),
                ..warm.clone()
            },
        ),
        (
            "captures on teardown",
            RestorePodSnapshot {
                captures_on_teardown: true,
                ..warm.clone()
            },
        ),
        (
            "no identity annotations",
            RestorePodSnapshot {
                swept_before_restore: false,
                ..warm
            },
        ),
    ] {
        assert!(!pod.is_scanned(on), "{label}");
    }
}

#[test]
fn a_warm_pod_snapshot_reads_the_phase_teardown_protocol_and_identity() {
    let read = |phase: &str, annotations: serde_json::Value| {
        let pod: k8s_openapi::api::core::v1::Pod = serde_json::from_value(serde_json::json!({
            "metadata": {
                "name": "sbx-a", "uid": "uid-a",
                "labels": { "space.pplx.net/pool-role": "warm" },
                "annotations": annotations,
            },
            "status": { "phase": phase },
        }))
        .expect("pod");
        let pod = RestorePodSnapshot::from_pod(&SandboxPodView::from(pod));
        assert!(pod.warm_pool);
        (
            pod.running,
            pod.captures_on_teardown,
            pod.swept_before_restore,
        )
    };
    let identity = serde_json::json!({
        "space.pplx.net/sandbox-id": sandbox_id().to_string(),
        "space.pplx.net/execution-generation": "1",
    });
    let mut unhyphenated = identity.clone();
    unhyphenated["space.pplx.net/sandbox-id"] = sandbox_id().to_string().replace('-', "").into();
    assert_eq!(read("Running", unhyphenated), (true, false, false));
    assert_eq!(read("Running", identity.clone()), (true, false, true));
    assert_eq!(read("Pending", identity), (false, false, true));
    assert_eq!(
        read(
            "Running",
            serde_json::json!({ "space.pplx.net/teardown-protocol": "generation-suspend-v1" })
        ),
        (true, true, false)
    );
}

/// Only a pod whose backup is proven at the scan and again right before the
/// delete is deleted, under its UID and resourceVersion. Anything else drops
/// it from the observation clock.
#[tokio::test(start_paused = true)]
async fn a_suspended_warm_pod_is_reaped_only_with_its_backup_proven_twice() {
    use BackupRead::{Error, Hang, Proven, Unproven};
    let waking = || with_executions(SandboxLifecycle::Restoring, vec![execution(1, false)]);
    let woken = || {
        with_executions(
            SandboxLifecycle::Started,
            vec![execution(1, false), execution(2, true)],
        )
    };
    for (label, scan, recheck, row_on_recheck, reaped) in [
        ("proven", Proven, Proven, None, true),
        ("unproven", Unproven, Proven, None, false),
        ("scan read fails", Error, Proven, None, false),
        ("scan read hangs", Hang, Proven, None, false),
        ("unproven on recheck", Proven, Unproven, None, false),
        ("recheck read fails", Proven, Error, None, false),
        ("recheck read hangs", Proven, Hang, None, false),
        ("wake starts", Proven, Proven, Some(waking()), false),
        ("wake completes", Proven, Proven, Some(woken()), false),
    ] {
        let sid = sandbox_id();
        let mut store = FakeStore::default()
            .with(sid, suspended_row())
            .with_backup(sid, scan, recheck);
        if let Some(row) = row_on_recheck {
            store = store.with_recheck(sid, row);
        }
        let base = Instant::now();
        let mut r = reconciler(
            suspended_warm_config(false),
            FakePods::new(vec![warm_pod("sbx-a-g1", "uid-a", sid)]),
            store,
            fixed_clock(base, Duration::ZERO),
        );
        r.observe_since("uid-a", base - Duration::from_secs(301));

        let report = r.tick().await;

        let want = if reaped {
            vec![DeleteCall {
                pod_name: "sbx-a-g1".to_owned(),
                pod_uid: "uid-a".parse().expect("uid"),
                resource_version: Some("100".to_owned()),
            }]
        } else {
            Vec::new()
        };
        assert_eq!(r.pod_backend.deletes(), want, "{label}");
        assert_eq!(report.delete_requested, u32::from(reaped), "{label}");
        assert_eq!(r.observed_count(), 0, "{label}");
        assert_eq!(
            report.skipped.contains_key(&SkipClass::BackupUnproven),
            scan != Proven,
            "{label}"
        );
    }
}

/// A restore pod needs no backup to be reaped, so a warm pod that reads as one
/// right before the delete isn't the pod the scan judged.
#[tokio::test]
async fn a_warm_pod_that_turns_into_a_restore_pod_is_left_alone() {
    let sid = sandbox_id();
    let pod = warm_pod("sbx-a-g1", "uid-a", sid);
    let restore = RestorePodSnapshot {
        is_restore: true,
        ..pod.clone()
    };
    let base = Instant::now();
    let mut r = reconciler(
        suspended_warm_config(false),
        FakePods::new(vec![pod]).with_fresh("sbx-a-g1", FreshRead::Replace(Box::new(restore))),
        FakeStore::default()
            .with(sid, suspended_row())
            .with_recheck(
                sid,
                with_executions(SandboxLifecycle::Suspended, vec![execution(2, true)]),
            )
            .with_backup(sid, BackupRead::Proven, BackupRead::Unproven),
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    r.tick().await;

    assert!(r.pod_backend.deletes().is_empty());
    assert_eq!(r.observed_count(), 0);
}

/// An unclaimed warm pod has no row, and is never deleted or even asked about,
/// with every switch on.
#[tokio::test]
async fn an_unclaimed_warm_pod_is_never_touched() {
    let sid = sandbox_id();
    let base = Instant::now();
    let mut r = reconciler(
        ReconcilerConfig {
            terminal_pods: true,
            running_pods: true,
            ..suspended_warm_config(false)
        },
        FakePods::new(vec![warm_pod("sbx-a-g1", "uid-a", sid)]),
        FakeStore::default().with_backup(sid, BackupRead::Proven, BackupRead::Proven),
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));

    let report = r.tick().await;

    assert_eq!(report.skipped.get(&SkipClass::WarmPodUnclaimed), Some(&1));
    assert!(r.pod_backend.deletes().is_empty());
    assert!(r.store.proofs().is_empty());
}

#[tokio::test]
async fn a_suspended_warm_pod_waits_for_the_threshold_and_dry_run_only_reports_it() {
    for (dry_run, observed, too_young, reaped) in [(false, 299, 1, 0), (true, 301, 0, 1)] {
        let sid = sandbox_id();
        let base = Instant::now();
        let mut r = reconciler(
            suspended_warm_config(dry_run),
            FakePods::new(vec![warm_pod("sbx-a-g1", "uid-a", sid)]),
            FakeStore::default().with(sid, suspended_row()).with_backup(
                sid,
                BackupRead::Proven,
                BackupRead::Proven,
            ),
            fixed_clock(base, Duration::ZERO),
        );
        r.observe_since("uid-a", base - Duration::from_secs(observed));

        let report = r.tick().await;

        assert_eq!((report.too_young, report.reaped), (too_young, reaped));
        assert!(r.pod_backend.deletes().is_empty(), "dry_run={dry_run}");
    }
}

/// A proof the earlier ones left too little time for goes first in the next
/// tick, and one that hangs for the whole budget lets the next pod go.
#[tokio::test(start_paused = true)]
async fn a_timed_out_backup_proof_does_not_hold_up_the_queue() {
    for (first, second) in [
        (BackupRead::Slow(false), BackupRead::Slow(true)),
        (BackupRead::Hang, BackupRead::Proven),
    ] {
        let ids = [sandbox_id(), sandbox_id()];
        let mut config = suspended_warm_config(false);
        // Proofs get half: enough for one slow read, not two.
        config.tick_budget = Duration::from_secs(1);
        let mut r = reconciler(
            config,
            FakePods::new(vec![
                warm_pod("sbx-0-g1", "uid-0", ids[0]),
                warm_pod("sbx-1-g1", "uid-1", ids[1]),
            ]),
            FakeStore::default()
                .with(ids[0], suspended_row())
                .with(ids[1], suspended_row())
                .with_backup(ids[0], first, first)
                .with_backup(ids[1], second, second),
            fixed_clock(Instant::now(), Duration::ZERO),
        );

        r.tick().await;
        assert_eq!(r.observed_count(), 0, "{first:?}");
        r.tick().await;
        assert_eq!(r.observed_count(), 1, "{first:?}");
    }
}

/// However late the scan leaves the tick, a hung proof keeps time for the
/// orphans that need no proof.
#[tokio::test(start_paused = true)]
async fn a_hung_backup_proof_leaves_time_for_other_orphans() {
    let (warm, other) = (sandbox_id(), sandbox_id());
    let base = Instant::now();
    let mut r = reconciler(
        suspended_warm_config(false),
        FakePods::new(vec![
            warm_pod("sbx-0-g1", "uid-0", warm),
            restore_pod("sbx-1", "uid-1", other, Some("node-1")),
        ]),
        FakeStore {
            scan_delay: config(false).tick_budget * 3 / 4,
            ..FakeStore::default()
        }
        .with(warm, suspended_row())
        .with(other, orphan_state())
        .with_backup(warm, BackupRead::Hang, BackupRead::Hang),
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-1", base - Duration::from_secs(301));

    assert_eq!(r.tick().await.delete_requested, 1);
    assert_eq!(r.pod_backend.deletes()[0].pod_name, "sbx-1");
}

/// A failed read says nothing new, so it doesn't get the pod reported again.
#[tokio::test]
async fn a_failed_backup_read_keeps_a_dry_run_report() {
    let sid = sandbox_id();
    let base = Instant::now();
    let mut r = reconciler(
        suspended_warm_config(true),
        FakePods::new(vec![warm_pod("sbx-a-g1", "uid-a", sid)]),
        FakeStore::default().with(sid, suspended_row()).with_backup(
            sid,
            BackupRead::Proven,
            BackupRead::Proven,
        ),
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));
    assert_eq!(r.tick().await.reaped, 1);

    for read in [BackupRead::Error, BackupRead::Proven] {
        r.store.backups.insert(sid, [read, read]);
        let report = r.tick().await;
        assert_eq!((report.already_previewed, report.reaped), (1, 0));
    }
}

/// Proofs are capped per tick: a pod already being observed keeps its place,
/// and the rest take turns.
#[tokio::test]
async fn backup_proofs_are_capped_and_take_turns() {
    let ids: Vec<SandboxId> = (0..4).map(|_| sandbox_id()).collect();
    let pods = ids
        .iter()
        .enumerate()
        .map(|(i, id)| warm_pod(&format!("sbx-{i}-g1"), &format!("uid-{i}"), *id))
        .collect();
    let mut store =
        FakeStore::default().with_backup(ids[3], BackupRead::Proven, BackupRead::Proven);
    for id in &ids {
        store = store.with(*id, suspended_row());
    }
    let base = Instant::now();
    let mut r = reconciler(
        ReconcilerConfig {
            max_deletes_per_minute: 2,
            ..suspended_warm_config(false)
        },
        FakePods::new(pods),
        store,
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-3", base);

    for _ in 0..3 {
        r.tick().await;
    }

    assert_eq!(
        r.store.proofs(),
        [ids[3], ids[0], ids[3], ids[1], ids[3], ids[2]]
    );
    assert_eq!(r.observed_count(), 1);
}

/// With more proven pods than proof slots, one that was reported, or whose
/// delete keeps failing, gives its slot up to the next.
#[tokio::test]
async fn an_acted_on_pod_does_not_hold_a_proof_slot() {
    for dry_run in [true, false] {
        let ids = [sandbox_id(), sandbox_id(), sandbox_id()];
        let mut store = FakeStore::default();
        for id in ids {
            store = store.with(id, suspended_row()).with_backup(
                id,
                BackupRead::Proven,
                BackupRead::Proven,
            );
        }
        let mut pods = FakePods::new(vec![
            warm_pod("sbx-0-g1", "uid-0", ids[0]),
            warm_pod("sbx-1-g1", "uid-1", ids[1]),
            warm_pod("sbx-2-g1", "uid-2", ids[2]),
        ]);
        pods.delete_fails = true;
        let base = Instant::now();
        let elapsed = Arc::new(Mutex::new(Duration::ZERO));
        let clock = Arc::clone(&elapsed);
        let mut r = reconciler(
            ReconcilerConfig {
                max_deletes_per_minute: 1,
                ..suspended_warm_config(dry_run)
            },
            pods,
            store,
            Arc::new(move || base + *clock.lock().expect("clock")),
        );

        let mut reaped = 0;
        for minute in 0..30 {
            *elapsed.lock().expect("clock") = Duration::from_secs(61 * minute);
            reaped += r.tick().await.reaped;
        }

        if dry_run {
            assert_eq!(reaped, 3, "each pod is reported once");
        } else {
            let tried: HashSet<String> = r
                .pod_backend
                .deletes()
                .into_iter()
                .map(|d| d.pod_name)
                .collect();
            assert_eq!(tried.len(), 3, "{tried:?}");
        }
    }
}

/// Reported pods take turns too, so one that loses its backup stops counting.
#[tokio::test]
async fn reported_pods_take_turns_at_a_backup_proof() {
    let ids = [sandbox_id(), sandbox_id()];
    let mut store = FakeStore::default();
    for id in ids {
        store =
            store
                .with(id, suspended_row())
                .with_backup(id, BackupRead::Proven, BackupRead::Proven);
    }
    let base = Instant::now();
    let elapsed = Arc::new(Mutex::new(Duration::ZERO));
    let clock = Arc::clone(&elapsed);
    let mut r = reconciler(
        ReconcilerConfig {
            max_deletes_per_minute: 1,
            ..suspended_warm_config(true)
        },
        FakePods::new(vec![
            warm_pod("sbx-0-g1", "uid-0", ids[0]),
            warm_pod("sbx-1-g1", "uid-1", ids[1]),
        ]),
        store,
        Arc::new(move || base + *clock.lock().expect("clock")),
    );
    let mut tick = 0;
    let mut advance = || {
        tick += 1;
        *elapsed.lock().expect("clock") = Duration::from_secs(301 * tick);
    };
    let mut reaped = 0;
    for _ in 0..4 {
        advance();
        reaped += r.tick().await.reaped;
    }
    assert_eq!(reaped, 2, "both are reported");

    // The second stays unproven for good, which must not hide the first.
    for id in [ids[1], ids[0]] {
        r.store
            .backups
            .insert(id, [BackupRead::Unproven, BackupRead::Unproven]);
        let mut still_reported = 0;
        for _ in 0..3 {
            advance();
            still_reported = r.tick().await.already_previewed;
        }
        assert_eq!(still_reported, u32::from(id == ids[1]));
    }
}

/// A deleted pod whose phase turns terminal while it shuts down is out of
/// scope but not gone, so its reap isn't confirmed yet.
#[tokio::test]
async fn a_reap_is_confirmed_only_once_the_warm_pod_leaves_the_cache() {
    let sid = sandbox_id();
    let pod = warm_pod("sbx-a-g1", "uid-a", sid);
    let base = Instant::now();
    let mut r = reconciler(
        suspended_warm_config(false),
        FakePods::new(vec![pod.clone()]),
        FakeStore::default().with(sid, suspended_row()).with_backup(
            sid,
            BackupRead::Proven,
            BackupRead::Proven,
        ),
        fixed_clock(base, Duration::ZERO),
    );
    r.observe_since("uid-a", base - Duration::from_secs(301));
    assert_eq!(r.tick().await.delete_requested, 1);

    r.pod_backend.set_listed(vec![RestorePodSnapshot {
        running: false,
        terminal: true,
        terminating: true,
        ..pod
    }]);
    let report = r.tick().await;
    assert_eq!((report.terminating, report.reaped), (1, 0));

    r.pod_backend.set_listed(Vec::new());
    assert_eq!(r.tick().await.reaped, 1);
}
