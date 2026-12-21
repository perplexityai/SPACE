use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_cluster_trigger_queue::ref_claims::{claim_node_refs, retry_claimed_ref};
use pplx_space_cluster_trigger_queue::{
    QueuedRefConflict, queue_node_reconcile_refs, reconcile_queue_depth,
};
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_node_model::{NodeRole, SubstrateKind};
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use pplx_space_node_status_store::{
    EnvironmentRefsWrite, LocalBackupReportedAt, NodeStatusPublication, upsert_from_publish,
};
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxActivationAttemptId};
use pplx_space_sandbox_quarantine_store::{active_quarantine, quarantine_history};
use pplx_space_sandbox_store::action_stamp::{ActionStamp, StartSubstrate, stamp_action_lifecycle};
use pplx_space_sandbox_store::artifact_marker::set_current_local_artifact;
use pplx_space_sandbox_store::create::{finalize_created, insert_unplaced};
use pplx_space_sandbox_store::debug_reads::{ExecutionRow, SandboxDebugRecord, executions, record};
use pplx_space_sandbox_store::delete::mark_deleting;
use pplx_space_sandbox_store::ingest::{
    advance_published_activity, record_published_idle_deadlines,
};
use pplx_space_sandbox_store::k8s_executions::activation_fence::{
    claim_attempt_adopting_legacy_route, claim_attempt_with_published_route,
    publish_acknowledged_legacy_route,
};
use pplx_space_sandbox_store::k8s_executions::claim::{insert_creating_claim, mint_generation};
use pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata;
use pplx_space_sandbox_store::k8s_executions::pod_placement::claim_pod_materialization;
use pplx_space_sandbox_store::suspend::{self as suspend_store, record_committed_artifact};
use pplx_space_sandbox_store::wake::record_pod_node_placement;
use pplx_space_sandbox_store::{SandboxCreate, SandboxMetadata, port_exposures};
use pplx_space_sandbox_teardown::direct::observed_publication::{
    DegradedObservedState, write_degraded_observed_states,
};
use pplx_space_sandbox_test_fixtures::aged;
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId, SnapshotKind, SnapshotState,
};
use pplx_space_snapshot_store::upload::finalize_attempt;
use pplx_space_snapshot_store::{NewSnapshot, SnapshotArtifact};
use pplx_space_sql_locator::sql;
use sqlx::PgPool;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use super::*;
use crate::lifecycle_writer_test_support::KUBERNETES_NAMESPACE;
use k8s_openapi::api::core::v1::{
    ContainerState, ContainerStateRunning, ContainerStateTerminated, ContainerStateWaiting,
    ContainerStatus, Pod, PodStatus,
};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use pplx_space_auto_lifecycle::{
    AutoLifecycleConditionSet, AutoLifecycleConditionSetId, AutoLifecycleIdleAction,
    AutoLifecyclePolicy, AutoLifecycleStage,
};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};

use crate::lifecycle_writer_test_support::{
    UnsettledUpgradePod, assert_left_for_retry, insert_unsettled_stopped_runtime_upgrade,
    kubernetes_substrate, seed_stopped_upgrade_row, unsettled_upgrade_row,
};

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn classified_counter_count(
    counters: &[pplx_space_metrics_emit::test_capture::CapturedCounter],
    outcome: &str,
    mode: &str,
) -> usize {
    counters
        .iter()
        .filter(|counter| {
            counter.name == "sandbox.api.reconciler.rows_classified"
                && counter.tags.iter().any(|tag| tag == outcome)
                && counter.tags.iter().any(|tag| tag == mode)
        })
        .count()
}

#[derive(Default)]
struct FakePresence {
    present: Vec<String>,
    unready: Vec<String>,
    unknown: Vec<String>,
}

impl FakePresence {
    fn with_present<I: IntoIterator<Item = String>>(present: I) -> Self {
        Self {
            present: present.into_iter().collect(),
            unready: Vec::new(),
            unknown: Vec::new(),
        }
    }

    fn with_unready<I: IntoIterator<Item = String>>(unready: I) -> Self {
        Self {
            present: Vec::new(),
            unready: unready.into_iter().collect(),
            unknown: Vec::new(),
        }
    }

    fn with_unknown<I: IntoIterator<Item = String>>(unknown: I) -> Self {
        Self {
            present: Vec::new(),
            unready: Vec::new(),
            unknown: unknown.into_iter().collect(),
        }
    }
}

impl PodPresence for FakePresence {
    async fn check_pod(&self, pod_name: &str) -> PodPresenceStatus {
        if self.present.iter().any(|p| p == pod_name) {
            PodPresenceStatus::Present
        } else if self.unready.iter().any(|p| p == pod_name) {
            PodPresenceStatus::Unready
        } else if self.unknown.iter().any(|p| p == pod_name) {
            PodPresenceStatus::Unknown
        } else {
            PodPresenceStatus::Missing
        }
    }

    /// Every pod lives in the namespace the candidates record, so the
    /// answer is the same.
    async fn check_pod_in(&self, _pod_namespace: &str, pod_name: &str) -> PodPresenceStatus {
        self.check_pod(pod_name).await
    }

    async fn confirm_pod(&self, _pod_namespace: &str, pod_name: &str) -> PodPresenceStatus {
        self.check_pod(pod_name).await
    }
}

#[derive(Default)]
struct FakeSink {
    candidates: Mutex<Vec<OrphanCandidate>>,
    actions: Mutex<Vec<(SandboxId, ClassifyGuard)>>,
    fail_action_for: Mutex<Vec<SandboxId>>,
    quarantine_for: Mutex<Vec<SandboxId>>,
    /// Plan these lost when the guard's pod evidence admits it, and
    /// quarantine them otherwise, as the real plan does for a lost-shaped,
    /// idle row.
    lost_for: Mutex<Vec<SandboxId>>,
    /// Lost-shaped rows not yet idle: deferred when the pod evidence admits
    /// the lost outcome, and quarantined otherwise.
    awaiting_idle_for: Mutex<Vec<SandboxId>>,
    defer_for: Mutex<Vec<SandboxId>>,
    skip_terminal_for: Mutex<Vec<SandboxId>>,
    active_quarantine_count: Mutex<u32>,
    /// Drop a candidate from later scans once it's classified, as the real
    /// store does when the row leaves the candidate predicate.
    resolve_on_action: Mutex<bool>,
    /// Rows given up through `mark_lost`, in order.
    lost_actions: Mutex<Vec<SandboxId>>,
    /// The namespace each `mark_lost` was given, in order.
    lost_write_namespaces: Mutex<Vec<String>>,
    /// `mark_lost` fails for these, as a store error would.
    fail_lost_write_for: Mutex<Vec<SandboxId>>,
    /// `mark_lost`'s guarded write refuses these, as for a row that changed.
    refuse_lost_write_for: Mutex<Vec<SandboxId>>,
    /// Candidate pages listed, in order: how many batches the ticks took.
    listed_pages: Mutex<u32>,
}

impl FakeSink {
    fn new(candidates: Vec<OrphanCandidate>) -> Self {
        Self {
            candidates: Mutex::new(candidates),
            ..Default::default()
        }
    }

    fn action_count(&self) -> usize {
        self.actions.lock().unwrap().len()
    }
}

impl OrphanActionSink for FakeSink {
    async fn list_candidates(
        &self,
        batch_size: u32,
        after_sandbox_id: Option<SandboxId>,
        upper_bound: SandboxId,
    ) -> Result<Vec<OrphanCandidate>, DbError> {
        let candidates = self.candidates.lock().unwrap();
        let mut page: Vec<_> = candidates
            .iter()
            .filter(|candidate| {
                after_sandbox_id
                    .map(|after| candidate.sandbox_id > after)
                    .unwrap_or(true)
                    && candidate.sandbox_id <= upper_bound
            })
            .cloned()
            .collect();
        // The real query orders by id, and the cursor depends on it.
        page.sort_by_key(|candidate| candidate.sandbox_id);
        page.truncate(batch_size as usize);
        if !page.is_empty() {
            *self.listed_pages.lock().unwrap() += 1;
        }
        Ok(page)
    }

    async fn current_max_sandbox_id(&self) -> Result<Option<SandboxId>, DbError> {
        Ok(self
            .candidates
            .lock()
            .unwrap()
            .iter()
            .map(|c| c.sandbox_id)
            .max())
    }

    async fn classify_orphan(
        &self,
        sandbox_id: SandboxId,
        guard: ClassifyGuard,
    ) -> Result<ClassifyOutcome, OrphanClassifyError> {
        let Some(plan) = self.plan_orphan(sandbox_id, guard.clone()).await? else {
            return Ok(ClassifyOutcome::SkippedTerminal);
        };
        let outcome = match plan.disposition {
            OrphanDisposition::FinalizeDelete(reason) => ClassifyOutcome::Deleted {
                from_lifecycle: plan.from_lifecycle,
                reason,
            },
            OrphanDisposition::RecoverSuspended => ClassifyOutcome::RecoveredSuspended {
                from_lifecycle: plan.from_lifecycle,
            },
            OrphanDisposition::QuarantineAmbiguous => ClassifyOutcome::Quarantined {
                from_lifecycle: plan.from_lifecycle,
            },
            // As the real sink: only `mark_lost` gives a row up.
            OrphanDisposition::MarkLost => {
                return Ok(ClassifyOutcome::Deferred {
                    from_lifecycle: plan.from_lifecycle,
                    reason: OrphanDeferReason::LostPlanChanged,
                });
            }
            OrphanDisposition::Defer(reason) => {
                return Ok(ClassifyOutcome::Deferred {
                    from_lifecycle: plan.from_lifecycle,
                    reason,
                });
            }
        };
        self.actions.lock().unwrap().push((sandbox_id, guard));
        if *self.resolve_on_action.lock().unwrap() {
            self.candidates
                .lock()
                .unwrap()
                .retain(|candidate| candidate.sandbox_id != sandbox_id);
        }
        Ok(outcome)
    }

    async fn plan_orphan(
        &self,
        sandbox_id: SandboxId,
        guard: ClassifyGuard,
    ) -> Result<Option<OrphanPlan>, OrphanClassifyError> {
        if self.fail_action_for.lock().unwrap().contains(&sandbox_id) {
            return Err(OrphanClassifyError::Database(DbError::from(
                sqlx::Error::RowNotFound,
            )));
        }
        if self.skip_terminal_for.lock().unwrap().contains(&sandbox_id) {
            return Ok(None);
        }
        let from_lifecycle = self
            .candidates
            .lock()
            .unwrap()
            .iter()
            .find(|candidate| candidate.sandbox_id == sandbox_id)
            .map(|candidate| candidate.lifecycle)
            .expect("classified sandbox should come from the candidate scan");
        let disposition = if self.defer_for.lock().unwrap().contains(&sandbox_id) {
            OrphanDisposition::Defer(OrphanDeferReason::InFlightSnapshot)
        } else if matches!(guard, ClassifyGuard::LegacyDeleting { .. }) {
            OrphanDisposition::FinalizeDelete(OrphanDeleteReason::ExplicitDeleting)
        } else if from_lifecycle == SandboxLifecycle::Creating {
            OrphanDisposition::FinalizeDelete(OrphanDeleteReason::AbandonedCreate)
        } else if self.lost_for.lock().unwrap().contains(&sandbox_id) {
            if guard.lost_admitted() {
                OrphanDisposition::MarkLost
            } else {
                OrphanDisposition::QuarantineAmbiguous
            }
        } else if self.awaiting_idle_for.lock().unwrap().contains(&sandbox_id) {
            if guard.lost_admitted() {
                OrphanDisposition::Defer(OrphanDeferReason::AwaitingLostIdle)
            } else {
                OrphanDisposition::QuarantineAmbiguous
            }
        } else if self.quarantine_for.lock().unwrap().contains(&sandbox_id) {
            OrphanDisposition::QuarantineAmbiguous
        } else {
            OrphanDisposition::RecoverSuspended
        };
        Ok(Some(OrphanPlan {
            from_lifecycle,
            disposition,
        }))
    }

    async fn mark_lost(
        &self,
        sandbox_id: SandboxId,
        guard: ClassifyGuard,
        pod_namespace: &str,
    ) -> Result<ClassifyOutcome, OrphanClassifyError> {
        self.lost_write_namespaces
            .lock()
            .unwrap()
            .push(pod_namespace.to_string());
        let Some(plan) = self.plan_orphan(sandbox_id, guard.clone()).await? else {
            return Ok(ClassifyOutcome::SkippedTerminal);
        };
        if self
            .fail_lost_write_for
            .lock()
            .unwrap()
            .contains(&sandbox_id)
        {
            return Err(OrphanClassifyError::Database(DbError::from(
                sqlx::Error::PoolTimedOut,
            )));
        }
        if plan.disposition != OrphanDisposition::MarkLost
            || self
                .refuse_lost_write_for
                .lock()
                .unwrap()
                .contains(&sandbox_id)
        {
            return Ok(ClassifyOutcome::Deferred {
                from_lifecycle: plan.from_lifecycle,
                reason: OrphanDeferReason::LostPlanChanged,
            });
        }
        self.lost_actions.lock().unwrap().push(sandbox_id);
        self.actions.lock().unwrap().push((sandbox_id, guard));
        if *self.resolve_on_action.lock().unwrap() {
            self.candidates
                .lock()
                .unwrap()
                .retain(|candidate| candidate.sandbox_id != sandbox_id);
        }
        Ok(ClassifyOutcome::Lost {
            from_lifecycle: plan.from_lifecycle,
        })
    }

    async fn active_quarantine_count(&self) -> Result<u32, OrphanClassifyError> {
        Ok(*self.active_quarantine_count.lock().unwrap())
    }
}

impl FakeSink {
    fn quarantine(&self, sandbox_id: SandboxId) {
        self.quarantine_for.lock().unwrap().push(sandbox_id);
    }

    fn lose(&self, sandbox_id: SandboxId) {
        self.lost_for.lock().unwrap().push(sandbox_id);
    }

    fn await_idle(&self, sandbox_id: SandboxId) {
        self.awaiting_idle_for.lock().unwrap().push(sandbox_id);
    }

    fn lost_actions(&self) -> Vec<SandboxId> {
        self.lost_actions.lock().unwrap().clone()
    }

    fn listed_pages(&self) -> u32 {
        *self.listed_pages.lock().unwrap()
    }

    fn defer(&self, sandbox_id: SandboxId) {
        self.defer_for.lock().unwrap().push(sandbox_id);
    }

    fn fail_action(&self, sandbox_id: SandboxId) {
        self.fail_action_for.lock().unwrap().push(sandbox_id);
    }

    fn clear_action_failures(&self) {
        self.fail_action_for.lock().unwrap().clear();
    }

    fn skip_terminal(&self, sandbox_id: SandboxId) {
        self.skip_terminal_for.lock().unwrap().push(sandbox_id);
    }

    fn set_active_quarantine_count(&self, count: u32) {
        *self.active_quarantine_count.lock().unwrap() = count;
    }

    fn resolve_on_action(&self) {
        *self.resolve_on_action.lock().unwrap() = true;
    }

    fn acted_on(&self, sandbox_id: SandboxId) -> bool {
        self.actions
            .lock()
            .unwrap()
            .iter()
            .any(|(acted, _)| *acted == sandbox_id)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FakePodCleanupResult {
    Outcome(K8sBlockingDeleteOutcome),
    DeleteTimeout,
}

struct FakePodCleaner {
    result: FakePodCleanupResult,
    calls: Mutex<Vec<String>>,
    /// The UID precondition each call was given, in order.
    expected_uids: Mutex<Vec<Option<PodUid>>>,
}

impl FakePodCleaner {
    fn new(outcome: K8sBlockingDeleteOutcome) -> Self {
        Self {
            result: FakePodCleanupResult::Outcome(outcome),
            calls: Mutex::new(Vec::new()),
            expected_uids: Mutex::new(Vec::new()),
        }
    }

    fn timeout() -> Self {
        Self {
            result: FakePodCleanupResult::DeleteTimeout,
            calls: Mutex::new(Vec::new()),
            expected_uids: Mutex::new(Vec::new()),
        }
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    fn expected_uids(&self) -> Vec<Option<PodUid>> {
        self.expected_uids.lock().unwrap().clone()
    }
}

struct LifecycleRacePodCleaner {
    pool: PgPool,
    sandbox_id: SandboxId,
}

#[async_trait::async_trait]
impl ProjectionPodCleaner for LifecycleRacePodCleaner {
    fn namespace(&self) -> &str {
        KUBERNETES_NAMESPACE
    }

    async fn delete_projection_pod(
        &self,
        _name: &str,
        _expected_uid: Option<&PodUid>,
    ) -> Result<K8sBlockingDeleteOutcome, K8sBlockingDeleteError> {
        let stamped = stamp_action_lifecycle(
            &self.pool,
            self.sandbox_id,
            ActionStamp::Start(StartSubstrate::ClaimsRestoring),
        )
        .await
        .expect("test lifecycle race update should succeed");
        assert!(stamped, "the racing start stamp must admit the row");
        Ok(K8sBlockingDeleteOutcome::Deleted)
    }
}

#[async_trait::async_trait]
impl ProjectionPodCleaner for FakePodCleaner {
    fn namespace(&self) -> &str {
        KUBERNETES_NAMESPACE
    }

    async fn delete_projection_pod(
        &self,
        name: &str,
        expected_uid: Option<&PodUid>,
    ) -> Result<K8sBlockingDeleteOutcome, K8sBlockingDeleteError> {
        self.calls.lock().unwrap().push(name.to_string());
        self.expected_uids
            .lock()
            .unwrap()
            .push(expected_uid.cloned());
        match self.result {
            FakePodCleanupResult::Outcome(outcome) => Ok(outcome),
            FakePodCleanupResult::DeleteTimeout => Err(K8sBlockingDeleteError::DeleteTimeout {
                pod_name: name.to_string(),
                timeout_secs: 1,
            }),
        }
    }
}

fn config(grace_secs: u64, max_per_min: u32, dry_run: bool) -> ReconcilerConfig {
    ReconcilerConfig {
        enabled: true,
        interval: Duration::from_secs(60),
        grace_period: Duration::from_secs(grace_secs),
        batch_size: 500,
        max_classifications_per_minute: max_per_min,
        max_active_quarantines: DEFAULT_MAX_ACTIVE_QUARANTINES,
        max_new_quarantines_per_sweep: DEFAULT_MAX_NEW_QUARANTINES_PER_SWEEP,
        max_quarantine_percentage: DEFAULT_MAX_QUARANTINE_PERCENTAGE,
        lost_idle: DEFAULT_LOST_IDLE,
        max_lost_per_minute: DEFAULT_MAX_LOST_PER_MINUTE,
        dry_run,
    }
}

fn candidate(pod: &str) -> OrphanCandidate {
    OrphanCandidate {
        sandbox_id: SandboxId::new(),
        pod_name: pod.to_string(),
        pod_namespace: KUBERNETES_NAMESPACE.to_string(),
        pod_uid: Some(PodUid::parse(format!("{pod}-uid")).unwrap()),
        kind: OrphanKind::Normal,
        lifecycle: SandboxLifecycle::Started,
    }
}

fn candidate_with_id(id: u128, pod: &str) -> OrphanCandidate {
    OrphanCandidate {
        sandbox_id: SandboxId::from_uuid(Uuid::from_u128(id)),
        pod_name: pod.to_string(),
        pod_namespace: KUBERNETES_NAMESPACE.to_string(),
        pod_uid: Some(PodUid::parse(format!("{pod}-uid")).unwrap()),
        kind: OrphanKind::Normal,
        lifecycle: SandboxLifecycle::Started,
    }
}

fn forgotten_candidate() -> OrphanCandidate {
    OrphanCandidate {
        sandbox_id: SandboxId::new(),
        pod_name: String::new(),
        pod_namespace: String::new(),
        pod_uid: None,
        kind: OrphanKind::Forgotten,
        lifecycle: SandboxLifecycle::Started,
    }
}

fn legacy_deleting_candidate() -> OrphanCandidate {
    OrphanCandidate {
        sandbox_id: SandboxId::new(),
        pod_name: String::new(),
        pod_namespace: String::new(),
        pod_uid: None,
        kind: OrphanKind::LegacyDeleting,
        lifecycle: SandboxLifecycle::Deleting,
    }
}

fn pod_with_phase(phase: &str, pod_ip: Option<&str>) -> Pod {
    Pod {
        metadata: ObjectMeta::default(),
        status: Some(PodStatus {
            phase: Some(phase.to_string()),
            pod_ip: pod_ip.map(ToString::to_string),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn pod_with_phase_and_container_state(phase: &str, state: ContainerState) -> Pod {
    Pod {
        metadata: ObjectMeta::default(),
        status: Some(PodStatus {
            phase: Some(phase.to_string()),
            container_statuses: Some(vec![ContainerStatus {
                state: Some(state),
                ..Default::default()
            }]),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn terminated_container_state() -> ContainerState {
    ContainerState {
        terminated: Some(ContainerStateTerminated::default()),
        ..Default::default()
    }
}

fn running_container_state() -> ContainerState {
    ContainerState {
        running: Some(ContainerStateRunning::default()),
        ..Default::default()
    }
}

fn waiting_container_state() -> ContainerState {
    ContainerState {
        waiting: Some(ContainerStateWaiting::default()),
        ..Default::default()
    }
}

/// A Kubernetes worker registered as its Node.
async fn insert_node(pool: &PgPool, node_id: NodeId) -> TestResult {
    let mut tx = pool.begin().await?;
    register_k8s_node(
        &mut *tx,
        K8sNodeRegistration {
            node_id,
            name: &format!("ip-test-{node_id}"),
            uid: &format!("uid-{node_id}"),
            role: NodeRole::Worker,
            address: Some("10.0.0.5"),
            state: "registered",
            manage_state: false,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

/// The sandbox's row; an error when it is gone.
async fn sandbox_row(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<SandboxDebugRecord> {
    Ok(record(pool, sandbox_id)
        .await?
        .ok_or("the sandbox row is gone")?)
}

/// The sandbox's stored lifecycle; an error when it is gone.
async fn stored_lifecycle(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<SandboxLifecycle> {
    Ok(sandbox_row(pool, sandbox_id).await?.lifecycle.parse()?)
}

/// How many `sandboxes` rows have the sandbox's id: 0 or 1.
async fn sandbox_rows(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<i64> {
    Ok(i64::from(record(pool, sandbox_id).await?.is_some()))
}

/// The sandbox's active executions.
async fn active_executions(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Vec<ExecutionRow>> {
    Ok(executions(pool, sandbox_id)
        .await?
        .into_iter()
        .filter(|execution| execution.active)
        .collect())
}

/// The sandbox's only port exposure; an error unless it has exactly one.
async fn only_port_exposure(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<port_exposures::PortExposureRecord> {
    let [exposure]: [port_exposures::PortExposureRecord; 1] =
        port_exposures::list(pool, sandbox_id)
            .await?
            .try_into()
            .map_err(|rows: Vec<port_exposures::PortExposureRecord>| {
                format!("expected one port exposure, found {}", rows.len())
            })?;
    Ok(exposure)
}

/// An open exposure of TCP 8080 whose last application on `node_id` failed
/// because the pod's network namespace is gone.
async fn insert_failed_port_exposure(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    port_exposures::upsert_open(pool, sandbox_id, "tcp", 8080, "private", "api").await?;
    port_exposures::mark_applied(
        pool,
        sandbox_id,
        8080,
        node_id,
        port_exposures::BridgeObservation {
            bridge_status: "failed",
            service_generation: None,
        },
    )
    .await?
    .ok_or("the open exposure was not marked applied")?;
    if !port_exposures::mark_failed(
        pool,
        sandbox_id,
        8080,
        node_id,
        "expose port: pod network namespace is gone",
        None,
        0,
    )
    .await?
    {
        return Err("the exposure was not marked failed".into());
    }
    Ok(())
}

/// The pod IP a running execution's pod reports.
const POD_IP: &str = "10.244.0.10";

/// A Kubernetes create's `creating`, unplaced row with `auto_lifecycle`, as
/// the create commits it before it claims an execution.
async fn insert_k8s_row(
    pool: &PgPool,
    sandbox_id: SandboxId,
    auto_lifecycle: &AutoLifecyclePolicy,
) -> TestResult {
    let env = BTreeMap::new();
    let metadata = SandboxMetadata::new();
    insert_unplaced(
        pool,
        &SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by: SubstrateKind::Kubernetes.as_str(),
            template: "app-runtime",
            content_hash: "sha256:test",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: DiskIoLimits::default(),
            env: &env,
            metadata: &metadata,
            auto_lifecycle,
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
        },
        false,
        None,
        0,
    )
    .await?;
    Ok(())
}

/// A Kubernetes create of `sandbox_id` up to its pod landing on `node_id`:
/// the `creating` row with `auto_lifecycle`, its generation-1 execution
/// tracking the pod (`running` with `pod_ip`, `created` without), and the
/// pod's node as the row's active and target node. The create has not
/// finished, so the row stays `creating`.
async fn insert_k8s_create(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    auto_lifecycle: &AutoLifecyclePolicy,
    pod_ip: Option<&str>,
) -> TestResult {
    insert_k8s_row(pool, sandbox_id, auto_lifecycle).await?;
    let mut tx = pool.begin().await?;
    let generation = mint_generation(&mut *tx, sandbox_id).await?;
    insert_creating_claim(
        &mut *tx,
        sandbox_id,
        generation,
        &format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple()),
        "sandboxes",
    )
    .await?
    .ok_or("the execution claim conflicted")?;
    tx.commit().await?;
    if !record_pod_metadata(
        pool,
        sandbox_id,
        generation,
        Some(&format!("{}-uid", sandbox_id.as_uuid().simple())),
        pod_ip,
    )
    .await?
    {
        return Err("the pod metadata was not recorded".into());
    }
    place_pod(pool, sandbox_id, node_id).await
}

/// The sandbox's pod was scheduled on `node_id`.
async fn place_pod(pool: &PgPool, sandbox_id: SandboxId, node_id: NodeId) -> TestResult {
    let mut tx = pool.begin().await?;
    record_pod_node_placement(&mut *tx, sandbox_id, node_id).await?;
    tx.commit().await?;
    Ok(())
}

/// A finished Kubernetes create: `started` on `node_id`, with a `running`
/// generation-1 execution.
async fn insert_started_sandbox_with_active_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    insert_k8s_create(
        pool,
        sandbox_id,
        node_id,
        &AutoLifecyclePolicy::default(),
        Some(POD_IP),
    )
    .await?;
    finish_create(pool, sandbox_id, node_id).await
}

async fn finish_create(pool: &PgPool, sandbox_id: SandboxId, node_id: NodeId) -> TestResult {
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
        return Err("the create was not finalized".into());
    }
    Ok(())
}

/// A started sandbox whose delete committed its `deleting` intent and then
/// stopped before the substrate delete finished, as a crashed API delete or
/// the old orphan cleanup path leaves it, with its execution still active.
/// Returns the execution's pod name.
async fn insert_deleting_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult<String> {
    insert_started_sandbox_with_active_execution(pool, sandbox_id, node_id).await?;
    let mut tx = pool.begin().await?;
    mark_deleting(&mut *tx, sandbox_id).await?;
    tx.commit().await?;
    Ok(format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple()))
}

/// `node_id` publishes `sandbox_id`, which must be placed on it.
async fn insert_observed_sandbox_state(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    let written = write_degraded_observed_states(
        pool,
        node_id,
        &[DegradedObservedState {
            sandbox_id,
            status: Some("suspended".to_owned()),
        }],
    )
    .await?;
    if written != [sandbox_id] {
        return Err(format!("the publication wrote {written:?}, not {sandbox_id}").into());
    }
    Ok(())
}

/// `other_node_id` published `sandbox_id` while its pod ran there, and the
/// pod then moved to `node_id`. The other node's report stays until the
/// projection GC bounds it.
async fn insert_observed_sandbox_state_before_move(
    pool: &PgPool,
    sandbox_id: SandboxId,
    other_node_id: NodeId,
    node_id: NodeId,
) -> TestResult {
    place_pod(pool, sandbox_id, other_node_id).await?;
    insert_observed_sandbox_state(pool, sandbox_id, other_node_id).await?;
    place_pod(pool, sandbox_id, node_id).await
}

/// The sandbox's observed state was last published `age_secs` ago.
async fn age_observed_sandbox_state(
    pool: &PgPool,
    sandbox_id: SandboxId,
    age_secs: i64,
) -> TestResult {
    let aged = sqlx::query(sql!(
        "UPDATE sandbox_observed_states
            SET observed_at = NOW() - make_interval(secs => $2::BIGINT),
                updated_at = NOW() - make_interval(secs => $2::BIGINT)
          WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .bind(age_secs)
    .execute(pool)
    .await?
    .rows_affected();
    if aged != 1 {
        return Err("the observed state is gone".into());
    }
    Ok(())
}

/// `node_id` publishes the sandbox's last access and command, `ago` before
/// now by its own clock.
async fn publish_activity(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    ago: Duration,
) -> TestResult {
    let at = (OffsetDateTime::now_utc() - ago).format(&Rfc3339)?;
    advance_published_activity(
        pool,
        node_id,
        serde_json::json!([{
            "sandbox_id": sandbox_id,
            "last_used_at": at,
            "last_access_at": at,
            "last_command_at": at,
        }]),
    )
    .await?;
    let landed = record(pool, sandbox_id)
        .await?
        .is_some_and(|row| row.last_used_at.is_some());
    if !landed {
        return Err(format!("the activity publication did not land on {sandbox_id}").into());
    }
    Ok(())
}

/// Mark `artifact_id`, a full artifact a suspend published, as the
/// sandbox's current local artifact.
async fn set_suspend_marker(
    pool: &PgPool,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
) -> TestResult {
    let mut tx = pool.begin().await?;
    set_current_local_artifact(
        &mut *tx,
        sandbox_id,
        Some((artifact_id, ArtifactKind::Full)),
        ArtifactOrigin::Suspend,
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Start uploading a full snapshot of `sandbox_id`, of the suspend artifact
/// `artifact_id` when there is one. It is registered `creating`, timestamped
/// by the database clock, so it postdates everything written before it.
async fn begin_full_snapshot_upload(
    pool: &PgPool,
    sandbox_id: SandboxId,
    artifact_id: Option<LocalArtifactId>,
) -> TestResult<SnapshotId> {
    let snapshot_id = SnapshotId::new();
    let mut snapshot = NewSnapshot::new(
        snapshot_id,
        sandbox_id,
        SnapshotKind::Full,
        SnapshotState::Creating,
        OrgId::from_uuid(SEED_ORG_ID),
        ExactStorageUri::parse(&format!(
            "s3://space-test/snapshots/{snapshot_id}?region=us-east-1"
        ))?,
    );
    if let Some(artifact_id) = artifact_id {
        snapshot = snapshot.with_artifact(SnapshotArtifact::new(
            Some(artifact_id),
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
            None,
        )?);
    }
    let mut tx = pool.begin().await?;
    pplx_space_snapshot_store::insert(&mut *tx, &snapshot).await?;
    tx.commit().await?;
    Ok(snapshot_id)
}

/// A full snapshot of the suspend artifact `artifact_id` whose upload
/// finished in `state`.
async fn insert_full_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
    state: SnapshotState,
) -> TestResult {
    let snapshot_id = begin_full_snapshot_upload(pool, sandbox_id, Some(artifact_id)).await?;
    finalize_attempt(pool, snapshot_id, state, None, None)
        .await?
        .ok_or("the upload is no longer creating")?;
    Ok(())
}

async fn insert_ready_full_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
) -> TestResult {
    insert_full_snapshot(pool, sandbox_id, artifact_id, SnapshotState::Ready).await
}

async fn insert_failed_full_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
) -> TestResult {
    insert_full_snapshot(pool, sandbox_id, artifact_id, SnapshotState::Failed).await
}

/// `node_id`'s desired-state ref for `element_ref`, claimed and retried
/// `attempts` times after failing with `error`.
async fn insert_failing_queue_ref(
    pool: &PgPool,
    node_id: NodeId,
    element_ref: &ReconcileElementRef,
    attempts: usize,
    error: &str,
) -> TestResult {
    let facet = element_ref.facet_str();
    let element = element_ref.element_string();
    queue_node_reconcile_refs(
        pool,
        &[node_id],
        &[(facet.to_owned(), element.clone())],
        QueuedRefConflict::KeepProgress,
    )
    .await?;
    for _ in 0..attempts {
        let claimed = claim_node_refs(pool, node_id, 10, 60, "node-ctl").await?;
        if !claimed
            .iter()
            .any(|claimed| claimed.facet == facet && claimed.element.as_deref() == Some(&element))
        {
            return Err("the queue ref was not claimed".into());
        }
        if retry_claimed_ref(pool, node_id, facet, Some(&element), "node-ctl", error, 0).await? != 1
        {
            return Err("the queue ref was not retried".into());
        }
    }
    Ok(())
}

/// How many refs of `facet` are queued on any node for any element, in any
/// state.
async fn queued_refs(pool: &PgPool, facet: &str) -> TestResult<i64> {
    Ok(reconcile_queue_depth(pool)
        .await?
        .into_iter()
        .filter(|depth| depth.facet == facet)
        .map(|depth| depth.count)
        .sum())
}

/// The sandbox's active execution; an error unless it has exactly one.
async fn only_active_execution(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<ExecutionRow> {
    let [execution]: [ExecutionRow; 1] = active_executions(pool, sandbox_id)
        .await?
        .try_into()
        .map_err(|rows: Vec<ExecutionRow>| {
            format!("expected one active execution, found {}", rows.len())
        })?;
    Ok(execution)
}

/// Claim the suspend of the started sandbox's generation-1 execution and
/// record `artifact_id` as the artifact its node committed.
async fn begin_suspend(
    pool: &PgPool,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
) -> TestResult {
    if !suspend_store::claim(
        pool,
        sandbox_id,
        ExecutionGeneration::new(1)?,
        &PodUid::parse(format!("{}-uid", sandbox_id.as_uuid().simple()))?,
        SandboxLifecycle::Started,
    )
    .await?
    {
        return Err("the suspend claim refused the row".into());
    }
    let mut tx = pool.begin().await?;
    if !record_committed_artifact(&mut *tx, sandbox_id, artifact_id, ArtifactKind::Full).await? {
        return Err("the row is no longer suspending".into());
    }
    tx.commit().await?;
    Ok(())
}

/// The sandbox's active execution was last updated `age_secs` ago.
async fn age_active_execution(pool: &PgPool, sandbox_id: SandboxId, age_secs: i64) -> TestResult {
    // Fails with `NotFound` when the sandbox has no active execution.
    aged::active_execution_idle_for(
        pool,
        sandbox_id,
        std::time::Duration::from_secs(u64::try_from(age_secs)?),
    )
    .await?;
    Ok(())
}

/// A Kubernetes create whose pod materialized but which never finished: the
/// row is still `creating` and its execution was last updated an hour ago.
async fn insert_abandoned_create(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    insert_k8s_create(
        pool,
        sandbox_id,
        node_id,
        &AutoLifecyclePolicy::default(),
        None,
    )
    .await?;
    age_active_execution(pool, sandbox_id, 3_600).await
}

/// The started sandbox's node published its last activity ten minutes ago,
/// then marked `artifact_id` as its current suspend artifact, whose upload
/// finished `ready` after that activity. The sandbox then paused and resumed
/// with no further activity, so its last lifecycle change postdates the
/// snapshot: the exact marker covers it, the newest-snapshot rule doesn't.
async fn insert_current_suspend_artifact(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    artifact_id: LocalArtifactId,
) -> TestResult {
    publish_activity(pool, sandbox_id, node_id, Duration::from_secs(600)).await?;
    set_suspend_marker(pool, sandbox_id, artifact_id).await?;
    insert_ready_full_snapshot(pool, sandbox_id, artifact_id).await?;
    for stamp in [ActionStamp::Pause, ActionStamp::Resume] {
        if !stamp_action_lifecycle(pool, sandbox_id, stamp).await? {
            return Err("the stamp refused the row".into());
        }
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn split_operation_expired_stopped_row_has_no_orphan_owner_proof() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id).await?;
    insert_started_sandbox_with_active_execution(&db.pool, sandbox_id, node_id).await?;
    // One activation publishes the execution's route, a second claims the
    // fence, and a stop overtakes it. The claim's lease then runs out.
    let route_attempt = SandboxActivationAttemptId::new();
    let mut tx = db.pool.begin().await?;
    claim_attempt_adopting_legacy_route(&mut *tx, sandbox_id, 1, route_attempt, "started", 60)
        .await?
        .ok_or("the legacy route claim refused the execution")?;
    tx.commit().await?;
    publish_acknowledged_legacy_route(
        &db.pool,
        sandbox_id,
        1,
        route_attempt,
        &format!("{}-uid", sandbox_id.as_uuid().simple()),
    )
    .await?
    .ok_or("the route was not published")?;
    let mut tx = db.pool.begin().await?;
    claim_attempt_with_published_route(
        &mut *tx,
        sandbox_id,
        1,
        SandboxActivationAttemptId::new(),
        "started",
        60,
    )
    .await?
    .ok_or("the second activation claim refused the execution")?;
    tx.commit().await?;
    if !stamp_action_lifecycle(&db.pool, sandbox_id, ActionStamp::Stop).await? {
        return Err("the stamp refused the started row".into());
    }
    // Fails with `NotFound` when the execution is gone.
    aged::activation_attempts_lapsed_and_idle_an_hour(&db.pool, sandbox_id).await?;
    if pplx_space_sandbox_store::debug_reads::executions(&db.pool, sandbox_id)
        .await?
        .len()
        != 1
    {
        return Err("the sandbox must hold exactly one execution".into());
    }
    for _ in 0..3 {
        let candidates = list_candidates_after(
            &Db::from(db.pool.clone()),
            None,
            SandboxId::from_uuid(Uuid::max()),
            100,
        )
        .await?;
        assert!(candidates.iter().all(|row| row.sandbox_id != sandbox_id));
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_stopped_runtime_upgrade_execution_is_never_an_orphan_candidate() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let cursor = SandboxId::from_uuid(Uuid::max());
    for lease_secs in [300_i64, -3600] {
        let sandbox_id = seed_stopped_upgrade_row(&db.pool, lease_secs, false).await?;
        let rows = list_candidates_after(&Db::from(db.pool.clone()), None, cursor, 100).await?;
        assert!(
            rows.iter().all(|row| row.sandbox_id != sandbox_id),
            "lease {lease_secs}s"
        );
    }
    Ok(())
}

#[rstest::rstest]
#[case::with_its_pod(UnsettledUpgradePod::Running)]
#[case::before_its_pod(UnsettledUpgradePod::NeverCreated)]
#[tokio::test(flavor = "current_thread")]
async fn an_unsettled_stopped_runtime_upgrade_row_is_left_for_its_retry(
    #[case] pod: UnsettledUpgradePod,
) -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox_id = insert_unsettled_stopped_runtime_upgrade(pool, pod).await?;
    let before = unsettled_upgrade_row(pool, sandbox_id)
        .await?
        .ok_or("seeded row missing")?;
    let sink = SubstrateActionSink::new(
        pool.clone(),
        Arc::new(kubernetes_substrate(pool)?),
        DEFAULT_LOST_IDLE,
    );
    let mut reconciler = Reconciler::new(config(0, 1000, false), FakePresence::default(), sink);

    assert_eq!(reconciler.tick(Instant::now()).await, TickReport::default());
    assert_left_for_retry(
        &before,
        unsettled_upgrade_row(pool, sandbox_id).await?.as_ref(),
        "orphaned-sandbox tick",
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn candidate_scan_lists_missing_pod_without_node_observation() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id).await?;
    insert_started_sandbox_with_active_execution(&db.pool, sandbox_id, node_id).await?;

    let candidates = list_candidates_after(
        &Db::from(db.pool.clone()),
        None,
        SandboxId::from_uuid(Uuid::max()),
        10,
    )
    .await?;

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].sandbox_id, sandbox_id);
    assert_eq!(candidates[0].lifecycle, SandboxLifecycle::Started);
    let expected_pod_uid = format!("{}-uid", sandbox_id.as_uuid().simple());
    assert_eq!(
        candidates[0].pod_uid.as_ref().map(PodUid::as_str),
        Some(expected_pod_uid.as_str())
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn classification_reports_lifecycle_observed_inside_guarded_transaction() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id).await?;
    insert_started_sandbox_with_active_execution(&db.pool, sandbox_id, node_id).await?;

    let sink = SubstrateActionSink::new_without_substrate(db.pool.clone());
    let mut candidates = sink
        .list_candidates(10, None, SandboxId::from_uuid(Uuid::max()))
        .await?;
    let candidate = candidates
        .pop()
        .expect("candidate scan should find sandbox");
    assert_eq!(candidate.lifecycle, SandboxLifecycle::Started);

    if !stamp_action_lifecycle(&db.pool, sandbox_id, ActionStamp::Pause).await? {
        return Err("the stamp refused the started row".into());
    }

    let outcome = sink
        .classify_orphan(
            sandbox_id,
            ClassifyGuard::PodName {
                name: candidate.pod_name,
                uid: candidate.pod_uid,
                gone: PodGone::Unconfirmed,
            },
        )
        .await?;

    assert_eq!(
        outcome,
        ClassifyOutcome::Quarantined {
            from_lifecycle: SandboxLifecycle::Paused,
        },
        "live telemetry must use the lifecycle read under the classification lock"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn candidate_scan_skips_sandbox_with_node_observation() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id).await?;
    insert_started_sandbox_with_active_execution(&db.pool, sandbox_id, node_id).await?;
    insert_observed_sandbox_state(&db.pool, sandbox_id, node_id).await?;

    let candidates = list_candidates_after(
        &Db::from(db.pool.clone()),
        None,
        SandboxId::from_uuid(Uuid::max()),
        10,
    )
    .await?;

    assert!(
        candidates.is_empty(),
        "node-local observation means the sandbox still exists and must not be pruned"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn candidate_scan_defers_to_projection_gc_for_observed_rows() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id).await?;
    insert_started_sandbox_with_active_execution(&db.pool, sandbox_id, node_id).await?;
    insert_observed_sandbox_state(&db.pool, sandbox_id, node_id).await?;
    age_observed_sandbox_state(&db.pool, sandbox_id, 3_600).await?;

    let candidates = list_candidates_after(
        &Db::from(db.pool.clone()),
        None,
        SandboxId::from_uuid(Uuid::max()),
        10,
    )
    .await?;

    assert!(
        candidates.is_empty(),
        "orphan reconciliation should not prune rows while the node projection still carries them"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn candidate_scan_ignores_observation_from_other_node() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let active_node_id = NodeId::new();
    let other_node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, active_node_id).await?;
    insert_node(&db.pool, other_node_id).await?;
    insert_started_sandbox_with_active_execution(&db.pool, sandbox_id, active_node_id).await?;
    insert_observed_sandbox_state_before_move(&db.pool, sandbox_id, other_node_id, active_node_id)
        .await?;

    let candidates = list_candidates_after(
        &Db::from(db.pool.clone()),
        None,
        SandboxId::from_uuid(Uuid::max()),
        10,
    )
    .await?;

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].sandbox_id, sandbox_id);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn candidate_scan_lists_legacy_deleting_row() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id).await?;
    let pod_name = insert_deleting_sandbox(&db.pool, sandbox_id, node_id).await?;

    let candidates = list_candidates_after(
        &Db::from(db.pool.clone()),
        None,
        SandboxId::from_uuid(Uuid::max()),
        10,
    )
    .await?;

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].sandbox_id, sandbox_id);
    assert_eq!(candidates[0].pod_name.as_deref(), Some(pod_name.as_str()));
    assert_eq!(candidates[0].lifecycle, SandboxLifecycle::Deleting);
    Ok(())
}

/// A paused row on `node_id` whose marker names a ready full snapshot taken
/// after its last recorded activity: what a sandbox restored from that
/// snapshot and paused looks like, and what the orphan revert can select.
async fn insert_paused_sandbox_restored_from_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    let artifact_id = LocalArtifactId::new();
    insert_started_sandbox_with_active_execution(pool, sandbox_id, node_id).await?;
    publish_activity(pool, sandbox_id, node_id, Duration::from_secs(600)).await?;
    set_suspend_marker(pool, sandbox_id, artifact_id).await?;
    insert_ready_full_snapshot(pool, sandbox_id, artifact_id).await?;
    if !stamp_action_lifecycle(pool, sandbox_id, ActionStamp::Pause).await? {
        return Err("the stamp refused the started row".into());
    }
    Ok(())
}

/// The guard for the generation-1 pod
/// [`insert_started_sandbox_with_active_execution`] records, observed missing.
fn missing_pod_guard(sandbox_id: SandboxId) -> ClassifyGuard {
    ClassifyGuard::PodName {
        name: format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple()),
        uid: Some(
            PodUid::parse(format!("{}-uid", sandbox_id.as_uuid().simple()))
                .expect("a uuid-derived pod uid parses"),
        ),
        gone: PodGone::Absent,
    }
}

/// `node_id` publishes its state with a complete sandbox census, fresh for a
/// minute; that census was accepted `census_age_secs` ago.
async fn insert_census(pool: &PgPool, node_id: NodeId, census_age_secs: i64) -> TestResult {
    upsert_from_publish(
        pool,
        &NodeStatusPublication {
            node_id,
            reported_window_secs: Some(60.0),
            scheduling_status: None,
            scheduling_reason: None,
            network_slots_ready: None,
            network_pool_min_ready: None,
            network_slots_degraded: None,
            network_slots_quarantined: None,
            network_slots_total: None,
            network_slots_leased: None,
            network_pool_max_slots: None,
            node_ctl: None,
            stamps_sandbox_inventory_pruned_at: true,
            local_backup_inventory_reported_at: LocalBackupReportedAt::Preserve,
            execution_inventory_status: None,
            execution_policy: None,
            default_window_secs: 60.0,
            environment_refs: EnvironmentRefsWrite::Preserve,
        },
    )
    .await?;
    if census_age_secs == 0 {
        return Ok(());
    }
    let aged = sqlx::query(sql!(
        "UPDATE node_status_snapshots
            SET sandbox_inventory_pruned_at = NOW() - make_interval(secs => $2::BIGINT)
          WHERE node_id = $1"
    ))
    .bind(node_id)
    .bind(census_age_secs)
    .execute(pool)
    .await?
    .rows_affected();
    if aged != 1 {
        return Err("the node's status snapshot is gone".into());
    }
    Ok(())
}

/// A paused sandbox whose pod is gone keeps its VM and disk on its node, and
/// its marker names the snapshot it was last restored from. Its activity
/// clocks predate that snapshot, which is what lets the revert select it, but
/// the sandbox may have written since without a command or access. While its
/// active node reports it, whatever that node's census age, the revert waits
/// for that node. Another node's report, or a
/// census that leaves it out, doesn't hold the revert.
#[tokio::test(flavor = "current_thread")]
async fn classify_missing_pod_defers_while_its_node_reports_the_sandbox() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    // (case, census age on the placed node, who reports the sandbox, whether
    // the revert waits)
    enum Reporter {
        PlacedNode,
        OtherNode,
        Nobody,
    }
    let cases = [
        ("recent census", Some(0), Reporter::PlacedNode, true),
        ("stale census", Some(600), Reporter::PlacedNode, true),
        ("no census", None, Reporter::PlacedNode, true),
        (
            "another node reports it",
            Some(0),
            Reporter::OtherNode,
            false,
        ),
        ("census leaves it out", Some(0), Reporter::Nobody, false),
    ];
    let sink = SubstrateActionSink::new_without_substrate(db.pool.clone());
    for (case, census_age_secs, reporter, defers) in cases {
        let node_id = NodeId::new();
        let other_node_id = NodeId::new();
        let sandbox_id = SandboxId::new();
        insert_node(&db.pool, node_id).await?;
        insert_node(&db.pool, other_node_id).await?;
        insert_paused_sandbox_restored_from_snapshot(&db.pool, sandbox_id, node_id).await?;
        if let Some(age) = census_age_secs {
            insert_census(&db.pool, node_id, age).await?;
        }
        match reporter {
            Reporter::PlacedNode => {
                insert_observed_sandbox_state(&db.pool, sandbox_id, node_id).await?
            }
            Reporter::OtherNode => {
                insert_observed_sandbox_state_before_move(
                    &db.pool,
                    sandbox_id,
                    other_node_id,
                    node_id,
                )
                .await?
            }
            Reporter::Nobody => {}
        }

        let outcome = sink
            .classify_orphan(sandbox_id, missing_pod_guard(sandbox_id))
            .await?;
        let lifecycle = stored_lifecycle(&db.pool, sandbox_id).await?;
        if defers {
            assert_eq!(
                outcome,
                ClassifyOutcome::Deferred {
                    from_lifecycle: SandboxLifecycle::Paused,
                    reason: OrphanDeferReason::NodeReportsLocalCopy,
                },
                "{case}"
            );
            assert_eq!(lifecycle, SandboxLifecycle::Paused, "{case}");
        } else {
            assert_eq!(
                outcome,
                ClassifyOutcome::RecoveredSuspended {
                    from_lifecycle: SandboxLifecycle::Paused,
                },
                "{case}"
            );
            assert_eq!(lifecycle, SandboxLifecycle::Suspended, "{case}");
        }
    }
    Ok(())
}

/// A pod probe that commits what the node's publish
/// would: an accepted census and the sandbox's observed state. That lands the
/// node's report between the sweep's candidate listing, which saw none, and
/// the plan, which is the window the defer guards.
struct PublishDuringProbe {
    pool: PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    publish: bool,
}

impl PodPresence for PublishDuringProbe {
    async fn check_pod(&self, _pod_name: &str) -> PodPresenceStatus {
        if self.publish {
            insert_census(&self.pool, self.node_id, 0)
                .await
                .expect("census inserts");
            insert_observed_sandbox_state(&self.pool, self.sandbox_id, self.node_id)
                .await
                .expect("observed state inserts");
        }
        PodPresenceStatus::Missing
    }

    async fn check_pod_in(&self, _pod_namespace: &str, pod_name: &str) -> PodPresenceStatus {
        self.check_pod(pod_name).await
    }
}

/// The candidate listing skips a row whose node reports it, so the plan sees
/// the node's report only when the node's publish lands after the listing:
/// a sandbox restored onto a node whose earlier publishes there failed. Main
/// reverted such a row to the snapshot it was restored from, past the writes
/// the node still holds; the defer keeps it. Without the publish the revert
/// runs, as before.
#[tokio::test(flavor = "current_thread")]
async fn a_publish_landing_between_listing_and_plan_holds_the_revert() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    for publish in [true, false] {
        let node_id = NodeId::new();
        let sandbox_id = SandboxId::new();
        insert_node(&db.pool, node_id).await?;
        insert_paused_sandbox_restored_from_snapshot(&db.pool, sandbox_id, node_id).await?;
        let presence = PublishDuringProbe {
            pool: db.pool.clone(),
            sandbox_id,
            node_id,
            publish,
        };
        let mut reconciler = Reconciler::new(
            config(0, 1000, false),
            presence,
            SubstrateActionSink::new_without_substrate(db.pool.clone()),
        );
        let report = reconciler.tick(Instant::now()).await;
        let lifecycle = stored_lifecycle(&db.pool, sandbox_id).await?;
        if publish {
            assert_eq!(report.deferred, 1, "{report:?}");
            assert_eq!(lifecycle, SandboxLifecycle::Paused);
        } else {
            assert_eq!(report.recovered_suspended, 1, "{report:?}");
            assert_eq!(lifecycle, SandboxLifecycle::Suspended);
        }
    }
    Ok(())
}

/// The recovery's own statement checks the node's report itself, so a
/// caller that reaches it while the active node reports the sandbox, for
/// instance with a report committed after that caller's plan read, is
/// refused whatever the node's census age. Without a report it recovers.
#[tokio::test(flavor = "current_thread")]
async fn the_recovery_statement_refuses_while_the_node_reports_the_sandbox() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    // (case, census age on the active node, whether the node reports the
    // sandbox, whether the recovery writes)
    for (case, census_age_secs, reported, recovers) in [
        ("fresh census", 0, true, false),
        ("stale census", 600, true, false),
        ("no report", 0, false, true),
    ] {
        let node_id = NodeId::new();
        let sandbox_id = SandboxId::new();
        insert_node(&db.pool, node_id).await?;
        insert_paused_sandbox_restored_from_snapshot(&db.pool, sandbox_id, node_id).await?;
        insert_census(&db.pool, node_id, census_age_secs).await?;
        if reported {
            insert_observed_sandbox_state(&db.pool, sandbox_id, node_id).await?;
        }
        let guard = missing_pod_guard(sandbox_id);

        let mut tx = db.pool.begin().await?;
        let written = orphan::recover_orphan_to_suspended(
            &mut *tx,
            sandbox_id,
            ORPHAN_RECONCILER_STOP_LIFECYCLES,
            &guard.store_guard(duration_secs(DEFAULT_LOST_IDLE)),
        )
        .await?;
        tx.rollback().await?;
        assert_eq!(written.is_some(), recovers, "{case}");
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn classify_missing_pod_with_current_artifact_recovers_to_suspended() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let artifact_id = LocalArtifactId::new();
    insert_node(&db.pool, node_id).await?;
    insert_started_sandbox_with_active_execution(&db.pool, sandbox_id, node_id).await?;
    insert_current_suspend_artifact(&db.pool, sandbox_id, node_id, artifact_id).await?;
    insert_failed_port_exposure(&db.pool, sandbox_id, node_id).await?;
    let desired_state_ref = ReconcileElementRef::sandbox_desired_state(sandbox_id);
    insert_failing_queue_ref(
        &db.pool,
        node_id,
        &desired_state_ref,
        12,
        "local sandbox state unavailable",
    )
    .await?;

    let sink = SubstrateActionSink::new_without_substrate(db.pool.clone());
    let pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
    let pod_uid = Some(PodUid::parse(format!(
        "{}-uid",
        sandbox_id.as_uuid().simple()
    ))?);
    let guard = ClassifyGuard::PodName {
        name: pod_name,
        uid: pod_uid,
        gone: PodGone::Absent,
    };
    let outcome = sink.classify_orphan(sandbox_id, guard).await?;

    assert_eq!(
        outcome,
        ClassifyOutcome::RecoveredSuspended {
            from_lifecycle: SandboxLifecycle::Started,
        }
    );
    let lifecycle = stored_lifecycle(&db.pool, sandbox_id).await?;
    assert_eq!(lifecycle, SandboxLifecycle::Suspended);
    let active_execution_count =
        i64::try_from(active_executions(&db.pool, sandbox_id).await?.len())?;
    assert_eq!(active_execution_count, 0);
    let quarantine_count = i64::from(active_quarantine(&db.pool, sandbox_id).await?.is_some());
    assert_eq!(quarantine_count, 0);
    // User port intent survives the recovery with its application
    // observation reset, so the exposure re-applies after restore.
    let exposure = only_port_exposure(&db.pool, sandbox_id).await?;
    let (desired_state, apply_state, last_applied_node_id) = (
        exposure.desired_state,
        exposure.apply_state,
        exposure.last_applied_node_id,
    );
    assert_eq!(desired_state, "open");
    assert_eq!(apply_state, "pending");
    assert_eq!(last_applied_node_id, None);
    // The old node's desired-state queue ref is dropped alongside the
    // node-assignment retirement, same as the quarantine branch.
    let queue_refs = queued_refs(&db.pool, desired_state_ref.facet_str()).await?;
    assert_eq!(queue_refs, 0);
    Ok(())
}

/// A marker that names an older suspend snapshot doesn't block recovery when a
/// newer suspend snapshot covers the sandbox's last lifecycle change, command
/// and access. The row recovers from that newer snapshot, and the stale marker
/// is cleared so the next restore selects it rather than the marker's older
/// bytes.
#[tokio::test(flavor = "current_thread")]
async fn classify_missing_pod_with_stale_marker_recovers_and_clears_marker() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let marked_artifact_id = LocalArtifactId::new();
    let newer_artifact_id = LocalArtifactId::new();
    insert_node(&db.pool, node_id).await?;
    insert_started_sandbox_with_active_execution(&db.pool, sandbox_id, node_id).await?;
    // The pause and resume after the marked snapshot are the row's last
    // lifecycle change. The newer snapshot postdates them and the published
    // activity; the marked one is the older.
    insert_current_suspend_artifact(&db.pool, sandbox_id, node_id, marked_artifact_id).await?;
    insert_ready_full_snapshot(&db.pool, sandbox_id, newer_artifact_id).await?;

    let sink = SubstrateActionSink::new_without_substrate(db.pool.clone());
    let pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
    let pod_uid = Some(PodUid::parse(format!(
        "{}-uid",
        sandbox_id.as_uuid().simple()
    ))?);
    let guard = ClassifyGuard::PodName {
        name: pod_name,
        uid: pod_uid,
        gone: PodGone::Absent,
    };
    let outcome = sink.classify_orphan(sandbox_id, guard).await?;

    assert_eq!(
        outcome,
        ClassifyOutcome::RecoveredSuspended {
            from_lifecycle: SandboxLifecycle::Started,
        }
    );
    let row = pplx_space_sandbox_store::get(&db.pool, sandbox_id)
        .await?
        .ok_or("the sandbox row is gone")?;
    let (lifecycle, marker): (SandboxLifecycle, Option<LocalArtifactId>) =
        (row.lifecycle.parse()?, row.current_local_artifact_id);
    assert_eq!(lifecycle, SandboxLifecycle::Suspended);
    assert_eq!(
        marker, None,
        "the stale marker must be cleared so restore selects the newer snapshot"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn failed_retry_of_exact_ready_artifact_does_not_block_recovery() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let artifact_id = LocalArtifactId::new();
    insert_node(&db.pool, node_id).await?;
    insert_started_sandbox_with_active_execution(&db.pool, sandbox_id, node_id).await?;
    insert_current_suspend_artifact(&db.pool, sandbox_id, node_id, artifact_id).await?;
    insert_failed_full_snapshot(&db.pool, sandbox_id, artifact_id).await?;

    let sink = SubstrateActionSink::new_without_substrate(db.pool.clone());
    let outcome = sink
        .classify_orphan(
            sandbox_id,
            ClassifyGuard::PodName {
                name: format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple()),
                uid: Some(PodUid::parse(format!(
                    "{}-uid",
                    sandbox_id.as_uuid().simple()
                ))?),
                gone: PodGone::Absent,
            },
        )
        .await?;

    assert_eq!(
        outcome,
        ClassifyOutcome::RecoveredSuspended {
            from_lifecycle: SandboxLifecycle::Started,
        }
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn failed_retry_of_different_artifact_remains_ambiguous() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let artifact_id = LocalArtifactId::new();
    insert_node(&db.pool, node_id).await?;
    insert_started_sandbox_with_active_execution(&db.pool, sandbox_id, node_id).await?;
    insert_current_suspend_artifact(&db.pool, sandbox_id, node_id, artifact_id).await?;
    insert_failed_full_snapshot(&db.pool, sandbox_id, LocalArtifactId::new()).await?;

    let sink = SubstrateActionSink::new_without_substrate(db.pool.clone());
    let plan = sink
        .plan_orphan(
            sandbox_id,
            ClassifyGuard::PodName {
                name: format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple()),
                uid: Some(PodUid::parse(format!(
                    "{}-uid",
                    sandbox_id.as_uuid().simple()
                ))?),
                gone: PodGone::Absent,
            },
        )
        .await?
        .expect("guarded orphan should still exist");

    assert_eq!(plan.disposition, OrphanDisposition::QuarantineAmbiguous);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn due_auto_lifecycle_delete_without_durable_claim_is_quarantined() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id).await?;

    let policy = AutoLifecyclePolicy {
        wake: Default::default(),
        condition_sets: BTreeMap::from([(
            AutoLifecycleConditionSetId::AccessIdle,
            AutoLifecycleConditionSet::access_idle(),
        )]),
        stages: vec![AutoLifecycleStage {
            condition_set: AutoLifecycleConditionSetId::AccessIdle,
            at: 300,
            action: AutoLifecycleIdleAction::Delete,
        }],
    };
    insert_k8s_create(&db.pool, sandbox_id, node_id, &policy, Some(POD_IP)).await?;
    finish_create(&db.pool, sandbox_id, node_id).await?;
    // The node armed the access-idle stage ten minutes ago and published its
    // delete deadline, which has since passed.
    let deadline = (OffsetDateTime::now_utc() - Duration::from_secs(300)).format(&Rfc3339)?;
    record_published_idle_deadlines(
        &db.pool,
        node_id,
        serde_json::json!([{ "sandbox_id": sandbox_id, "next_auto_event_at": deadline }]),
    )
    .await?;

    let sink = SubstrateActionSink::new_without_substrate(db.pool.clone());
    let guard = |gone| -> TestResult<ClassifyGuard> {
        Ok(ClassifyGuard::PodName {
            name: format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple()),
            uid: Some(PodUid::parse(format!(
                "{}-uid",
                sandbox_id.as_uuid().simple()
            ))?),
            gone,
        })
    };

    // With its pod confirmed absent the row is one the lost outcome gives
    // up once idle, so it waits for that instead of taking a quarantine.
    let outcome = sink
        .classify_orphan(sandbox_id, guard(PodGone::Absent)?)
        .await?;
    assert_eq!(
        outcome,
        ClassifyOutcome::Deferred {
            from_lifecycle: SandboxLifecycle::Started,
            reason: OrphanDeferReason::AwaitingLostIdle,
        }
    );

    let outcome = sink
        .classify_orphan(sandbox_id, guard(PodGone::Unconfirmed)?)
        .await?;
    assert_eq!(
        outcome,
        ClassifyOutcome::Quarantined {
            from_lifecycle: SandboxLifecycle::Started,
        }
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn abandoned_initial_create_is_finalized_instead_of_quarantined() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id).await?;
    insert_abandoned_create(&db.pool, sandbox_id, node_id).await?;

    let sink = SubstrateActionSink::new_without_substrate(db.pool.clone());
    let outcome = sink
        .classify_orphan(
            sandbox_id,
            ClassifyGuard::PodName {
                name: format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple()),
                uid: Some(PodUid::parse(format!(
                    "{}-uid",
                    sandbox_id.as_uuid().simple()
                ))?),
                gone: PodGone::Absent,
            },
        )
        .await?;

    assert_eq!(
        outcome,
        ClassifyOutcome::Deleted {
            from_lifecycle: SandboxLifecycle::Creating,
            reason: OrphanDeleteReason::AbandonedCreate,
        }
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn abandoned_create_superseded_pod_uid_completes_without_deleting_replacement() -> TestResult
{
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id).await?;
    insert_abandoned_create(&db.pool, sandbox_id, node_id).await?;

    let pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
    let recorded_uid = PodUid::parse(format!("{}-uid", sandbox_id.as_uuid().simple()))?;
    let cleaner = Arc::new(FakePodCleaner::new(
        K8sBlockingDeleteOutcome::PreconditionFailed,
    ));
    let sink = SubstrateActionSink::new_with_pod_cleaner(db.pool.clone(), cleaner.clone());
    let outcome = sink
        .classify_orphan(
            sandbox_id,
            ClassifyGuard::PodName {
                name: pod_name.clone(),
                uid: Some(recorded_uid.clone()),
                gone: PodGone::Unconfirmed,
            },
        )
        .await?;

    assert_eq!(cleaner.calls(), vec![pod_name]);
    assert_eq!(cleaner.expected_uids(), vec![Some(recorded_uid)]);
    assert_eq!(
        outcome,
        ClassifyOutcome::Deleted {
            from_lifecycle: SandboxLifecycle::Creating,
            reason: OrphanDeleteReason::AbandonedCreate,
        }
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn advisory_plan_does_not_wait_for_sandbox_row_lock() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id).await?;
    insert_started_sandbox_with_active_execution(&db.pool, sandbox_id, node_id).await?;
    let mut lock_tx = db.pool.begin().await?;
    sqlx::query(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(sandbox_id)
        .fetch_one(&mut *lock_tx)
        .await?;
    let sink = SubstrateActionSink::new_without_substrate(db.pool.clone());

    let plan = tokio::time::timeout(
        Duration::from_secs(1),
        sink.plan_orphan(
            sandbox_id,
            ClassifyGuard::PodName {
                name: format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple()),
                uid: Some(PodUid::parse(format!(
                    "{}-uid",
                    sandbox_id.as_uuid().simple()
                ))?),
                gone: PodGone::Absent,
            },
        ),
    )
    .await
    .expect("advisory planning must not wait for the mutation row lock")?;

    assert!(plan.is_some());
    lock_tx.rollback().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn unconfirmed_cleanup_keeps_abandoned_create_for_retry() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id).await?;
    insert_abandoned_create(&db.pool, sandbox_id, node_id).await?;

    let pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
    let cleaner = Arc::new(FakePodCleaner::timeout());
    let sink = SubstrateActionSink::new_with_pod_cleaner(db.pool.clone(), cleaner.clone());
    let outcome = sink
        .classify_orphan(
            sandbox_id,
            ClassifyGuard::PodName {
                name: pod_name.clone(),
                uid: Some(PodUid::parse(format!(
                    "{}-uid",
                    sandbox_id.as_uuid().simple()
                ))?),
                gone: PodGone::Absent,
            },
        )
        .await?;

    assert!(matches!(
        outcome,
        ClassifyOutcome::Deferred {
            from_lifecycle: SandboxLifecycle::Creating,
            reason: OrphanDeferReason::PodCleanupUnconfirmed,
        }
    ));
    assert_eq!(cleaner.calls(), vec![pod_name]);
    let sandbox_count = sandbox_rows(&db.pool, sandbox_id).await?;
    assert_eq!(
        sandbox_count, 1,
        "an unconfirmed pod cleanup must leave the row eligible for retry"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn lifecycle_change_during_cleanup_prevents_database_delete() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id).await?;
    insert_abandoned_create(&db.pool, sandbox_id, node_id).await?;
    let cleaner = Arc::new(LifecycleRacePodCleaner {
        pool: db.pool.clone(),
        sandbox_id,
    });
    let sink = SubstrateActionSink::new_with_pod_cleaner(db.pool.clone(), cleaner);

    let outcome = sink
        .classify_orphan(
            sandbox_id,
            ClassifyGuard::PodName {
                name: format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple()),
                uid: Some(PodUid::parse(format!(
                    "{}-uid",
                    sandbox_id.as_uuid().simple()
                ))?),
                gone: PodGone::Absent,
            },
        )
        .await?;

    assert_eq!(outcome, ClassifyOutcome::SkippedTerminal);
    let lifecycle = stored_lifecycle(&db.pool, sandbox_id).await?;
    assert_eq!(lifecycle, SandboxLifecycle::Started);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn creating_snapshot_defers_disposition() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id).await?;
    insert_started_sandbox_with_active_execution(&db.pool, sandbox_id, node_id).await?;
    begin_full_snapshot_upload(&db.pool, sandbox_id, None).await?;

    let sink = SubstrateActionSink::new_without_substrate(db.pool.clone());
    let outcome = sink
        .classify_orphan(
            sandbox_id,
            ClassifyGuard::PodName {
                name: format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple()),
                uid: Some(PodUid::parse(format!(
                    "{}-uid",
                    sandbox_id.as_uuid().simple()
                ))?),
                gone: PodGone::Absent,
            },
        )
        .await?;

    assert_eq!(
        outcome,
        ClassifyOutcome::Deferred {
            from_lifecycle: SandboxLifecycle::Started,
            reason: OrphanDeferReason::InFlightSnapshot,
        }
    );
    let lifecycle = stored_lifecycle(&db.pool, sandbox_id).await?;
    assert_eq!(lifecycle, SandboxLifecycle::Started);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn post_commit_pod_cleanup_failure_keeps_recovered_classification() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let artifact_id = LocalArtifactId::new();
    insert_node(&db.pool, node_id).await?;
    insert_started_sandbox_with_active_execution(&db.pool, sandbox_id, node_id).await?;
    insert_current_suspend_artifact(&db.pool, sandbox_id, node_id, artifact_id).await?;

    let pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
    let cleaner = Arc::new(FakePodCleaner::timeout());
    let sink = SubstrateActionSink::new_with_pod_cleaner(db.pool.clone(), cleaner.clone());
    let outcome = sink
        .classify_orphan(
            sandbox_id,
            ClassifyGuard::PodName {
                name: pod_name.clone(),
                uid: Some(PodUid::parse(format!(
                    "{}-uid",
                    sandbox_id.as_uuid().simple()
                ))?),
                gone: PodGone::Absent,
            },
        )
        .await?;

    assert_eq!(
        outcome,
        ClassifyOutcome::RecoveredSuspended {
            from_lifecycle: SandboxLifecycle::Started,
        }
    );
    assert_eq!(cleaner.calls(), vec![pod_name]);
    let lifecycle = stored_lifecycle(&db.pool, sandbox_id).await?;
    assert_eq!(lifecycle, SandboxLifecycle::Suspended);
    let active_execution_count =
        i64::try_from(active_executions(&db.pool, sandbox_id).await?.len())?;
    assert_eq!(active_execution_count, 0);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn same_name_new_uid_recreation_skips_classification_without_cleanup() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let artifact_id = LocalArtifactId::new();
    insert_node(&db.pool, node_id).await?;
    insert_started_sandbox_with_active_execution(&db.pool, sandbox_id, node_id).await?;
    insert_current_suspend_artifact(&db.pool, sandbox_id, node_id, artifact_id).await?;

    let pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
    let observed_uid = PodUid::parse(format!("{}-uid", sandbox_id.as_uuid().simple()))?;
    let replacement_uid = format!("{}-replacement-uid", sandbox_id.as_uuid().simple());
    // A pod recreated under the same name reports a new UID.
    if !record_pod_metadata(
        &db.pool,
        sandbox_id,
        1,
        Some(&replacement_uid),
        Some(POD_IP),
    )
    .await?
    {
        return Err("the replacement pod was not recorded".into());
    }

    let cleaner = Arc::new(FakePodCleaner::new(K8sBlockingDeleteOutcome::Deleted));
    let sink = SubstrateActionSink::new_with_pod_cleaner(db.pool.clone(), cleaner.clone());
    let outcome = sink
        .classify_orphan(
            sandbox_id,
            ClassifyGuard::PodName {
                name: pod_name.clone(),
                uid: Some(observed_uid.clone()),
                gone: PodGone::Absent,
            },
        )
        .await?;

    assert_eq!(outcome, ClassifyOutcome::SkippedTerminal);
    assert!(cleaner.calls().is_empty());
    let row = sandbox_row(&db.pool, sandbox_id).await?;
    let (lifecycle, active_node_id) = (row.lifecycle, row.active_node_id);
    assert_eq!(lifecycle, "started");
    assert_eq!(active_node_id, Some(node_id));
    let active_execution_uid = only_active_execution(&db.pool, sandbox_id)
        .await?
        .pod_uid
        .map(|uid| uid.as_str().to_owned());
    assert_eq!(active_execution_uid, Some(replacement_uid));
    let quarantine_count = i64::from(active_quarantine(&db.pool, sandbox_id).await?.is_some());
    assert_eq!(quarantine_count, 0);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn fresh_materialization_lease_skips_classification_without_cleanup() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let artifact_id = LocalArtifactId::new();
    insert_node(&db.pool, node_id).await?;
    insert_started_sandbox_with_active_execution(&db.pool, sandbox_id, node_id).await?;
    insert_current_suspend_artifact(&db.pool, sandbox_id, node_id, artifact_id).await?;

    let pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
    // A new pod's materialization claims the execution.
    let mut tx = db.pool.begin().await?;
    if !claim_pod_materialization(&mut *tx, sandbox_id, 1, None).await? {
        return Err("generation 1 is no longer the active execution".into());
    }
    tx.commit().await?;

    let cleaner = Arc::new(FakePodCleaner::new(K8sBlockingDeleteOutcome::Deleted));
    let sink = SubstrateActionSink::new_with_pod_cleaner(db.pool.clone(), cleaner.clone());
    let outcome = sink
        .classify_orphan(
            sandbox_id,
            ClassifyGuard::PodName {
                name: pod_name.clone(),
                // `claim_pod_materialization` clears `pod_uid` to `NULL`, so `None` matches
                // the `pod_uid IS NOT DISTINCT FROM` guard and forces the lease-timestamp check.
                uid: None,
                gone: PodGone::Absent,
            },
        )
        .await?;

    assert_eq!(outcome, ClassifyOutcome::SkippedTerminal);
    assert!(cleaner.calls().is_empty());
    let row = sandbox_row(&db.pool, sandbox_id).await?;
    let (lifecycle, active_node_id) = (row.lifecycle, row.active_node_id);
    assert_eq!(lifecycle, "started");
    assert_eq!(active_node_id, Some(node_id));
    let execution = only_active_execution(&db.pool, sandbox_id).await?;
    let (active_execution_state, active_execution_uid) = (execution.state, execution.pod_uid);
    assert_eq!(active_execution_state, "creating");
    assert_eq!(active_execution_uid, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn lifecycle_race_to_suspending_skips_classification_without_cleanup() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let artifact_id = LocalArtifactId::new();
    insert_node(&db.pool, node_id).await?;
    insert_started_sandbox_with_active_execution(&db.pool, sandbox_id, node_id).await?;
    publish_activity(&db.pool, sandbox_id, node_id, Duration::from_secs(600)).await?;
    begin_suspend(&db.pool, sandbox_id, artifact_id).await?;
    insert_ready_full_snapshot(&db.pool, sandbox_id, artifact_id).await?;

    let pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
    let pod_uid = Some(PodUid::parse(format!(
        "{}-uid",
        sandbox_id.as_uuid().simple()
    ))?);
    let cleaner = Arc::new(FakePodCleaner::new(K8sBlockingDeleteOutcome::Deleted));
    let sink = SubstrateActionSink::new_with_pod_cleaner(db.pool.clone(), cleaner.clone());
    let outcome = sink
        .classify_orphan(
            sandbox_id,
            ClassifyGuard::PodName {
                name: pod_name,
                uid: pod_uid,
                gone: PodGone::Absent,
            },
        )
        .await?;

    assert_eq!(outcome, ClassifyOutcome::SkippedTerminal);
    assert!(cleaner.calls().is_empty());
    let row = sandbox_row(&db.pool, sandbox_id).await?;
    let (lifecycle, active_node_id) = (row.lifecycle, row.active_node_id);
    assert_eq!(lifecycle, "suspending");
    assert_eq!(active_node_id, Some(node_id));
    let active_execution_count =
        i64::try_from(active_executions(&db.pool, sandbox_id).await?.len())?;
    assert_eq!(active_execution_count, 1);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn classify_missing_pod_with_stale_artifact_quarantines_and_preserves_row() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let artifact_id = LocalArtifactId::new();
    insert_node(&db.pool, node_id).await?;
    insert_started_sandbox_with_active_execution(&db.pool, sandbox_id, node_id).await?;
    // The node published activity after the marked snapshot's upload.
    set_suspend_marker(&db.pool, sandbox_id, artifact_id).await?;
    insert_ready_full_snapshot(&db.pool, sandbox_id, artifact_id).await?;
    // Time passes: the upload finished ten minutes before the node's
    // latest activity, on the database clock.
    let aged = pplx_space_snapshot_test_fixtures::aged::date_sandbox_snapshots(
        &db.pool,
        sandbox_id,
        pplx_space_snapshot_test_fixtures::DbTime::Ago(std::time::Duration::from_secs(10 * 60)),
    )
    .await?;
    if aged != 1 {
        return Err("the backup is gone".into());
    }
    publish_activity(&db.pool, sandbox_id, node_id, Duration::ZERO).await?;
    // Reproduce the poison-loop shape: an open exposure whose apply
    // observation failed on the (now pod-less) node, plus the node's
    // pending sandbox-desired-state queue ref that keeps retrying it.
    insert_failed_port_exposure(&db.pool, sandbox_id, node_id).await?;
    let desired_state_ref = ReconcileElementRef::sandbox_desired_state(sandbox_id);
    insert_failing_queue_ref(
        &db.pool,
        node_id,
        &desired_state_ref,
        12,
        "local sandbox state unavailable",
    )
    .await?;

    let sink = SubstrateActionSink::new_without_substrate(db.pool.clone());
    let pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
    let pod_uid = Some(PodUid::parse(format!(
        "{}-uid",
        sandbox_id.as_uuid().simple()
    ))?);
    let guard = ClassifyGuard::PodName {
        name: pod_name,
        uid: pod_uid,
        gone: PodGone::Absent,
    };
    let outcome = sink.classify_orphan(sandbox_id, guard).await?;

    assert_eq!(
        outcome,
        ClassifyOutcome::Quarantined {
            from_lifecycle: SandboxLifecycle::Started,
        }
    );
    let lifecycle = stored_lifecycle(&db.pool, sandbox_id).await?;
    assert_eq!(lifecycle, SandboxLifecycle::Quarantined);
    let sandbox_count = sandbox_rows(&db.pool, sandbox_id).await?;
    assert_eq!(sandbox_count, 1);
    // The old node assignment is retired so the desired-state query stops
    // returning this sandbox (and its exposures) for the old node.
    let row = sandbox_row(&db.pool, sandbox_id).await?;
    let (placement, active_node_id, target_node_id) =
        (row.placement, row.active_node_id, row.target_node_id);
    assert_eq!(placement, "unplaced");
    assert_eq!(active_node_id, None);
    assert_eq!(target_node_id, None);
    // Durable user intent survives; only the application observation is
    // reset so a later operator recovery re-applies the exposure.
    let exposure = only_port_exposure(&db.pool, sandbox_id).await?;
    let (desired_state, apply_state, last_applied_node_id, last_error) = (
        exposure.desired_state,
        exposure.apply_state,
        exposure.last_applied_node_id,
        exposure.last_error,
    );
    assert_eq!(desired_state, "open");
    assert_eq!(apply_state, "pending");
    assert_eq!(last_applied_node_id, None);
    assert_eq!(last_error, None);
    // The poison queue ref is removed in the same transaction.
    let queue_refs = queued_refs(&db.pool, desired_state_ref.facet_str()).await?;
    assert_eq!(queue_refs, 0);
    let quarantine = active_quarantine(&db.pool, sandbox_id)
        .await?
        .ok_or("the sandbox is not quarantined")?;
    let quarantine = (
        quarantine.source,
        quarantine.reason_code,
        quarantine.last_observed_node_id,
    );
    assert_eq!(
        quarantine.0,
        SandboxQuarantineSource::ClusterController.as_str()
    );
    assert_eq!(
        quarantine.1,
        SandboxQuarantineReasonCode::OrphanedExecutionMissingArtifact.as_str()
    );
    assert_eq!(quarantine.2, Some(node_id));
    let history_count = i64::try_from(
        quarantine_history(&db.pool, sandbox_id, u32::MAX)
            .await?
            .len(),
    )?;
    assert_eq!(history_count, 1);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn classify_legacy_deleting_finalizes_delete() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    // A create that committed its row and stopped before claiming an
    // execution, then a delete that committed its intent and stopped
    // before the substrate delete: `deleting`, unplaced, no execution.
    insert_k8s_row(&db.pool, sandbox_id, &AutoLifecyclePolicy::default()).await?;
    let mut tx = db.pool.begin().await?;
    mark_deleting(&mut *tx, sandbox_id).await?;
    tx.commit().await?;

    let sink = SubstrateActionSink::new_without_substrate(db.pool.clone());
    let outcome = sink
        .classify_orphan(
            sandbox_id,
            ClassifyGuard::LegacyDeleting {
                pod_name: Some("legacy-pod".to_string()),
            },
        )
        .await?;

    assert_eq!(
        outcome,
        ClassifyOutcome::Deleted {
            from_lifecycle: SandboxLifecycle::Deleting,
            reason: OrphanDeleteReason::ExplicitDeleting,
        }
    );
    let sandbox_count = sandbox_rows(&db.pool, sandbox_id).await?;
    assert_eq!(sandbox_count, 0);
    Ok(())
}

#[test]
fn pod_presence_classifies_running_pod_with_ip_as_present() {
    let pod = pod_with_phase("Running", Some("10.90.0.8"));

    let status = classify_pod_presence(&SandboxPodView::from(pod));

    assert_eq!(status, PodPresenceStatus::Present);
}

#[test]
fn pod_presence_classifies_pending_pod_as_unready() {
    let pod = pod_with_phase("Pending", None);

    let status = classify_pod_presence(&SandboxPodView::from(pod));

    assert_eq!(status, PodPresenceStatus::Unready);
}

#[test]
fn pod_presence_classifies_succeeded_pod_with_terminated_containers() {
    let pod = pod_with_phase_and_container_state("Succeeded", terminated_container_state());

    let status = classify_pod_presence(&SandboxPodView::from(pod));

    assert_eq!(status, PodPresenceStatus::TerminalSucceeded);
}

#[test]
fn pod_presence_classifies_failed_pod_with_terminated_containers() {
    let pod = pod_with_phase_and_container_state("Failed", terminated_container_state());

    let status = classify_pod_presence(&SandboxPodView::from(pod));

    assert_eq!(status, PodPresenceStatus::TerminalFailed);
}

#[test]
fn pod_presence_requires_container_statuses_for_terminal_phase() {
    let pod = pod_with_phase("Succeeded", None);

    let status = classify_pod_presence(&SandboxPodView::from(pod));

    assert_eq!(status, PodPresenceStatus::Unready);
}

#[test]
fn pod_presence_rejects_terminal_phase_with_live_container_state() {
    let running = pod_with_phase_and_container_state("Succeeded", running_container_state());
    let waiting = pod_with_phase_and_container_state("Succeeded", waiting_container_state());

    assert_eq!(
        classify_pod_presence(&SandboxPodView::from(running)),
        PodPresenceStatus::Unready
    );
    assert_eq!(
        classify_pod_presence(&SandboxPodView::from(waiting)),
        PodPresenceStatus::Unready
    );
}

#[tokio::test]
async fn grace_period_holds_action_until_threshold() {
    let cand = candidate("ghost-1");
    let sink = FakeSink::new(vec![cand.clone()]);
    let presence = FakePresence::default();
    let mut r = Reconciler::new(config(60, 1000, false), presence, sink);

    let t0 = Instant::now();
    let r0 = r.tick(t0).await;
    assert_eq!(r0.within_grace, 1);
    assert_eq!(r0.recovered_suspended, 0);
    assert_eq!(r.sink.action_count(), 0);

    let r1 = r.tick(t0 + Duration::from_secs(30)).await;
    assert_eq!(r1.within_grace, 1);
    assert_eq!(r.sink.action_count(), 0);

    let r2 = r.tick(t0 + Duration::from_secs(70)).await;
    assert_eq!(r2.within_grace, 0);
    assert_eq!(r2.recovered_suspended, 1);
    assert_eq!(r.sink.action_count(), 1);
}

#[tokio::test]
async fn pod_returning_resets_grace_clock() {
    let cand = candidate("ghost-flap");
    let sink = FakeSink::new(vec![cand.clone()]);
    let mut r = Reconciler::new(config(60, 1000, false), FakePresence::default(), sink);

    let t0 = Instant::now();
    r.tick(t0).await;
    r.tick(t0 + Duration::from_secs(30)).await;

    // Pod comes back at t=40s.
    r.presence = FakePresence::with_present([cand.pod_name.clone()]);
    let r_back = r.tick(t0 + Duration::from_secs(40)).await;
    assert_eq!(r_back.pod_present, 1);
    assert!(r.first_missing_at.is_empty());

    // Pod disappears again at t=50s. The grace clock must restart from
    // here, so a tick at t=80s (40s after re-disappearance) is still
    // within grace.
    r.presence = FakePresence::default();
    let r_gone = r.tick(t0 + Duration::from_secs(50)).await;
    assert_eq!(r_gone.within_grace, 1);
    let r_partial = r.tick(t0 + Duration::from_secs(80)).await;
    assert_eq!(r_partial.within_grace, 1);
    assert_eq!(r.sink.action_count(), 0);

    // ...and a tick at t=120s (70s after re-disappearance) is past it.
    let r_done = r.tick(t0 + Duration::from_secs(120)).await;
    assert_eq!(r_done.recovered_suspended, 1);
    assert_eq!(r.sink.action_count(), 1);
}

#[tokio::test]
async fn dry_run_reports_candidate_but_performs_no_action() {
    let cand = candidate("ghost-dry");
    let sink = FakeSink::new(vec![cand.clone()]);
    let mut r = Reconciler::new(config(0, 1000, true), FakePresence::default(), sink);

    let r0 = r.tick(Instant::now()).await;
    assert_eq!(r0.dry_run_classified, 1);
    assert_eq!(r.sink.action_count(), 0);
}

#[tokio::test]
async fn rate_limit_caps_per_minute() {
    let cands: Vec<_> = (0..200).map(|i| candidate(&format!("ghost-{i}"))).collect();
    let sink = FakeSink::new(cands);
    let mut r = Reconciler::new(config(0, 60, false), FakePresence::default(), sink);

    let report = r.tick(Instant::now()).await;
    assert_eq!(report.recovered_suspended, 60);
    assert_eq!(report.rate_limited, 140);
    assert_eq!(r.sink.action_count(), 60);
}

/// A `creating` candidate, which the fake plans as an abandoned create to
/// finalize: cleanup that no user is waiting on.
fn abandoned_create_with_id(id: u128) -> OrphanCandidate {
    OrphanCandidate {
        lifecycle: SandboxLifecycle::Creating,
        ..candidate_with_id(id, &format!("abandoned-{id}"))
    }
}

/// A `started` sandbox whose pod is gone must not wait for a later sweep
/// because cleanup rows earlier in its batch used the minute's budget. Here
/// 100 abandoned creates precede it and the budget is 5; in id order it
/// would wait, sweep after sweep, until fewer than the budget's worth of
/// creates remained ahead of it.
#[tokio::test]
async fn live_candidate_takes_the_budget_before_cleanup_rows_in_its_batch() {
    let mut candidates: Vec<_> = (1..=100).map(abandoned_create_with_id).collect();
    let live = candidate_with_id(101, "live-started");
    candidates.push(live.clone());
    let sink = FakeSink::new(candidates);
    sink.resolve_on_action();
    let mut r = Reconciler::new(config(60, 5, false), FakePresence::default(), sink);
    let t0 = Instant::now();

    let first = r.tick(t0).await;
    assert_eq!(first.within_grace, 101);

    let classified = r.tick(t0 + Duration::from_secs(70)).await;
    assert_eq!(classified.recovered_suspended, 1);
    assert_eq!(classified.deleted, 4);
    assert_eq!(classified.rate_limited, 96);
    assert!(r.sink.acted_on(live.sandbox_id));
}

/// Non-cleanup candidates go first in id order, cleanup ones after them in
/// id order, and the cursor still moves past the whole batch.
#[tokio::test]
async fn batch_evaluates_repairs_before_cleanup_and_moves_past_the_batch() {
    let candidates = vec![
        abandoned_create_with_id(1),
        abandoned_create_with_id(2),
        candidate_with_id(3, "live-a"),
        abandoned_create_with_id(4),
        candidate_with_id(5, "live-b"),
    ];
    let sink = FakeSink::new(candidates.clone());
    let mut r = Reconciler::new(config(0, 3, false), FakePresence::default(), sink);

    let report = r.tick(Instant::now()).await;

    assert_eq!(report.recovered_suspended, 2);
    assert_eq!(report.deleted, 1);
    assert_eq!(report.rate_limited, 2);
    let acted: Vec<_> = r
        .sink
        .actions
        .lock()
        .unwrap()
        .iter()
        .map(|(id, _)| *id)
        .collect();
    assert_eq!(
        acted,
        vec![
            candidates[2].sandbox_id,
            candidates[4].sandbox_id,
            candidates[0].sandbox_id,
        ]
    );
    assert_eq!(r.scan_after, Some(candidates[4].sandbox_id));
}

/// A tick that starts with the shared window full still evaluates its batch:
/// the lost outcome, which has its own budget, gives its rows up, and the
/// rows that need the shared budget are skipped as `rate_limited`. The
/// cursor moves past the batch, so those wait for the next sweep where they
/// used to wait for the next tick.
#[tokio::test]
async fn window_full_at_tick_start_still_gives_rows_up_as_lost() {
    let sink = FakeSink::new(Vec::new());
    let mut candidates: Vec<_> = (1..=2)
        .map(|id| candidate_with_id(id, &format!("live-{id}")))
        .collect();
    for id in 3..=4 {
        let candidate = candidate_with_id(id, &format!("lost-{id}"));
        sink.lose(candidate.sandbox_id);
        candidates.push(candidate);
    }
    *sink.candidates.lock().unwrap() = candidates.clone();
    let mut r = Reconciler::new(config(0, 2, false), FakePresence::default(), sink);
    let t0 = Instant::now();
    r.action_history.extend([t0, t0]);

    let full = r.tick(t0 + Duration::from_secs(1)).await;
    assert!(full.window_full);
    assert_eq!(full.lost, 2);
    assert_eq!(full.rate_limited, 2);
    assert_eq!(full.recovered_suspended, 0);
    assert_eq!(r.scan_after, Some(candidates[3].sandbox_id));
}

/// Every lifecycle but the two cleanup ones takes the budget ahead of an
/// abandoned create earlier in its batch, `starting` included. The table
/// covers lifecycles the candidate query never returns too, so adding a
/// variant forces a decision here.
#[tokio::test]
async fn every_lifecycle_but_cleanup_goes_before_cleanup_rows() {
    for &lifecycle in SandboxLifecycle::all() {
        let cleanup = match lifecycle {
            SandboxLifecycle::Creating | SandboxLifecycle::Deleting => true,
            SandboxLifecycle::Created
            | SandboxLifecycle::Starting
            | SandboxLifecycle::Started
            | SandboxLifecycle::Restoring
            | SandboxLifecycle::Pausing
            | SandboxLifecycle::Paused
            | SandboxLifecycle::Resuming
            | SandboxLifecycle::Suspending
            | SandboxLifecycle::Suspended
            | SandboxLifecycle::Stopping
            | SandboxLifecycle::Stopped
            | SandboxLifecycle::Checkpointing
            | SandboxLifecycle::Quarantined
            | SandboxLifecycle::Failed => false,
        };
        let create = abandoned_create_with_id(1);
        let later = OrphanCandidate {
            lifecycle,
            kind: if lifecycle == SandboxLifecycle::Deleting {
                OrphanKind::LegacyDeleting
            } else {
                OrphanKind::Normal
            },
            ..candidate_with_id(2, "later")
        };
        let sink = FakeSink::new(vec![create.clone(), later.clone()]);
        let mut r = Reconciler::new(config(0, 1, false), FakePresence::default(), sink);

        let report = r.tick(Instant::now()).await;

        assert_eq!(report.rate_limited, 1, "{lifecycle:?}");
        assert_eq!(r.sink.acted_on(later.sandbox_id), !cleanup, "{lifecycle:?}");
        assert_eq!(r.sink.acted_on(create.sandbox_id), cleanup, "{lifecycle:?}");
    }
}

#[tokio::test]
async fn quarantine_outcome_is_counted_separately() {
    let cand = candidate("ghost-quarantine");
    let sink = FakeSink::new(vec![cand.clone()]);
    sink.quarantine(cand.sandbox_id);
    let mut r = Reconciler::new(config(0, 1000, false), FakePresence::default(), sink);

    let report = r.tick(Instant::now()).await;
    assert_eq!(report.recovered_suspended, 0);
    assert_eq!(report.quarantined, 1);
    assert_eq!(r.sink.action_count(), 1);
}

#[tokio::test]
async fn quarantine_circuit_breaker_stops_mutations_at_configured_ceiling() {
    let candidates: Vec<_> = (0..25)
        .map(|index| candidate(&format!("ambiguous-{index}")))
        .collect();
    let sink = FakeSink::new(candidates.clone());
    for candidate in &candidates {
        sink.quarantine(candidate.sandbox_id);
    }
    let mut reconciler = Reconciler::new(
        ReconcilerConfig {
            max_new_quarantines_per_sweep: 3,
            ..config(0, 1000, false)
        },
        FakePresence::default(),
        sink,
    );

    let counters = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    let report = reconciler.tick(Instant::now()).await;
    let counters = counters.finish();

    assert_eq!(report.quarantined, 3);
    assert_eq!(report.circuit_breaker, 22);
    assert_eq!(reconciler.sink.action_count(), 3);
    assert!(reconciler.circuit_open);
    assert_eq!(
        classified_counter_count(&counters, "outcome:quarantine_blocked", "mode:live"),
        22
    );
    assert_eq!(
        classified_counter_count(&counters, "outcome:quarantined", "mode:live"),
        3
    );
}

#[tokio::test]
async fn fresh_reconciler_honors_persisted_active_quarantine_ceiling() {
    let candidate = candidate("ambiguous-after-restart");
    let sink = FakeSink::new(vec![candidate.clone()]);
    sink.quarantine(candidate.sandbox_id);
    sink.set_active_quarantine_count(DEFAULT_MAX_ACTIVE_QUARANTINES);
    let mut reconciler = Reconciler::new(config(0, 1000, false), FakePresence::default(), sink);

    let report = reconciler.tick(Instant::now()).await;

    assert_eq!(report.quarantined, 0);
    assert_eq!(report.circuit_breaker, 1);
    assert_eq!(reconciler.sink.action_count(), 0);
    assert!(reconciler.circuit_open);
}

#[tokio::test]
async fn active_quarantine_ceiling_does_not_block_recovery_or_deletion() {
    let mut deleting = candidate_with_id(1, "explicit-delete");
    deleting.kind = OrphanKind::LegacyDeleting;
    deleting.lifecycle = SandboxLifecycle::Deleting;
    let recovery = candidate_with_id(2, "recoverable");
    let ambiguous = candidate_with_id(3, "ambiguous");
    let sink = FakeSink::new(vec![deleting, recovery, ambiguous.clone()]);
    sink.quarantine(ambiguous.sandbox_id);
    sink.set_active_quarantine_count(DEFAULT_MAX_ACTIVE_QUARANTINES);
    let mut reconciler = Reconciler::new(config(0, 1000, false), FakePresence::default(), sink);

    let report = reconciler.tick(Instant::now()).await;

    assert_eq!(report.deleted, 1);
    assert_eq!(report.recovered_suspended, 1);
    assert_eq!(report.quarantined, 0);
    assert_eq!(report.circuit_breaker, 1);
    assert_eq!(reconciler.sink.action_count(), 2);
}

#[tokio::test]
async fn quarantine_percentage_uses_strict_threshold_and_excludes_deferrals() {
    let candidates: Vec<_> = (1..=23)
        .map(|id| candidate_with_id(id, &format!("candidate-{id}")))
        .collect();
    let sink = FakeSink::new(candidates.clone());
    for candidate in candidates.iter().skip(15).take(2) {
        sink.defer(candidate.sandbox_id);
    }
    for candidate in candidates.iter().skip(17) {
        sink.quarantine(candidate.sandbox_id);
    }
    let mut reconciler = Reconciler::new(
        ReconcilerConfig {
            max_quarantine_percentage: 25,
            ..config(0, 1000, false)
        },
        FakePresence::default(),
        sink,
    );

    let report = reconciler.tick(Instant::now()).await;

    assert_eq!(report.recovered_suspended, 15);
    assert_eq!(report.deferred, 2);
    assert_eq!(report.quarantined, 5);
    assert_eq!(report.circuit_breaker, 1);
}

#[tokio::test]
async fn dry_run_shadow_evaluates_active_quarantine_ceiling() {
    let ambiguous = candidate("dry-run-ambiguous");
    let sink = FakeSink::new(vec![ambiguous.clone()]);
    sink.quarantine(ambiguous.sandbox_id);
    sink.set_active_quarantine_count(DEFAULT_MAX_ACTIVE_QUARANTINES);
    let mut reconciler = Reconciler::new(config(0, 1000, true), FakePresence::default(), sink);

    let counters = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    let report = reconciler.tick(Instant::now()).await;
    let counters = counters.finish();

    assert_eq!(report.dry_run_classified, 1);
    assert_eq!(report.circuit_breaker, 1);
    assert_eq!(reconciler.sink.action_count(), 0);
    assert_eq!(
        classified_counter_count(&counters, "outcome:quarantine_blocked", "mode:dry_run"),
        1
    );
    assert_eq!(
        classified_counter_count(&counters, "outcome:quarantined", "mode:dry_run"),
        0
    );
}

#[tokio::test]
async fn pod_present_skips_action_and_clears_state() {
    let cand = candidate("ghost-then-back");
    let sink = FakeSink::new(vec![cand.clone()]);
    let mut r = Reconciler::new(config(60, 1000, false), FakePresence::default(), sink);

    let t0 = Instant::now();
    r.tick(t0).await;
    assert_eq!(r.first_missing_at.len(), 1);

    r.presence = FakePresence::with_present([cand.pod_name.clone()]);
    let report = r.tick(t0 + Duration::from_secs(10)).await;
    assert_eq!(report.pod_present, 1);
    assert_eq!(report.recovered_suspended, 0);
    assert!(r.first_missing_at.is_empty());
}

#[tokio::test]
async fn pod_unready_uses_grace_then_classifies() {
    let cand = candidate("stuck-container-creating");
    let sink = FakeSink::new(vec![cand.clone()]);
    let mut r = Reconciler::new(
        config(60, 1000, false),
        FakePresence::with_unready([cand.pod_name.clone()]),
        sink,
    );

    let t0 = Instant::now();
    let first = r.tick(t0).await;
    assert_eq!(first.pod_unready, 1);
    assert_eq!(first.within_grace, 1);
    assert_eq!(first.recovered_suspended, 0);
    assert_eq!(r.sink.action_count(), 0);

    let second = r.tick(t0 + Duration::from_secs(70)).await;
    assert_eq!(second.pod_unready, 1);
    assert_eq!(second.within_grace, 0);
    assert_eq!(second.recovered_suspended, 1);
    assert_eq!(r.sink.action_count(), 1);
}

#[tokio::test]
async fn pod_unknown_skips_action_and_keeps_state_for_retry() {
    let cand = candidate("ghost-unknown");
    let sink = FakeSink::new(vec![cand.clone()]);
    let mut r = Reconciler::new(config(60, 1000, false), FakePresence::default(), sink);

    let t0 = Instant::now();
    let missing = r.tick(t0).await;
    assert_eq!(missing.within_grace, 1);
    assert!(r.first_missing_at.contains_key(&cand.sandbox_id));

    r.presence = FakePresence::with_unknown([cand.pod_name.clone()]);
    let report = r.tick(t0 + Duration::from_secs(30)).await;
    assert_eq!(report.pod_unknown, 1);
    assert_eq!(report.recovered_suspended, 0);
    assert_eq!(r.sink.action_count(), 0);
    assert!(r.first_missing_at.contains_key(&cand.sandbox_id));
}

#[tokio::test]
async fn classification_failure_keeps_first_missing_for_retry() {
    let cand = candidate("ghost-fail");
    let sink = FakeSink::new(vec![cand.clone()]);
    sink.fail_action(cand.sandbox_id);
    let mut r = Reconciler::new(config(0, 1000, false), FakePresence::default(), sink);

    let t0 = Instant::now();
    let report = r.tick(t0).await;
    assert_eq!(report.recovered_suspended, 0);
    assert!(r.first_missing_at.contains_key(&cand.sandbox_id));
    assert!(r.action_history.is_empty());

    r.sink.clear_action_failures();
    let retry = r.tick(t0 + Duration::from_secs(1)).await;
    assert_eq!(retry.recovered_suspended, 1);
    assert_eq!(r.sink.action_count(), 1);
    assert!(r.first_missing_at.is_empty());
}

#[tokio::test]
async fn scan_cursor_advances_past_healthy_first_page() {
    let healthy = candidate_with_id(1, "healthy-first");
    let orphan = candidate_with_id(2, "orphan-second");
    let ordered = vec![healthy.clone(), orphan.clone()];
    let sink = FakeSink::new(ordered);
    let mut r = Reconciler::new(
        ReconcilerConfig {
            batch_size: 1,
            ..config(0, 1000, false)
        },
        FakePresence::with_present([healthy.pod_name.clone()]),
        sink,
    );

    let t0 = Instant::now();
    let first = r.tick(t0).await;
    assert_eq!(first.scanned, 1);
    assert_eq!(first.pod_present, 1);
    assert_eq!(r.sink.action_count(), 0);

    r.presence = FakePresence::with_present([healthy.pod_name]);
    let second = r.tick(t0 + Duration::from_secs(1)).await;
    assert_eq!(second.scanned, 1);
    assert_eq!(second.recovered_suspended, 1);
    assert_eq!(r.sink.action_count(), 1);
    assert_eq!(r.sink.actions.lock().unwrap()[0].0, orphan.sandbox_id);
}

#[tokio::test]
async fn forgotten_applies_grace_and_uses_forgotten_guard() {
    // Forgotten row: API path already cleared the active execution.
    // Reconciler has no pod_name to check_pod, so presence is skipped,
    // but grace MUST still be applied — between scan and classification a
    // legitimate state transition (e.g. into 'suspended') or recovery
    // could land. The `Forgotten` guard re-checks both inside the
    // UPDATE.
    let forgotten = forgotten_candidate();
    let sink = FakeSink::new(vec![forgotten.clone()]);
    let mut r = Reconciler::new(config(60, 1000, false), FakePresence::default(), sink);

    let t0 = Instant::now();
    let r0 = r.tick(t0).await;
    assert_eq!(r0.within_grace, 1, "first observation enters grace");
    assert_eq!(r0.recovered_suspended, 0);

    let r1 = r.tick(t0 + Duration::from_secs(70)).await;
    assert_eq!(
        r1.recovered_suspended, 1,
        "after grace, classification proceeds"
    );
    let recorded = r.sink.actions.lock().unwrap();
    assert_eq!(recorded[0].0, forgotten.sandbox_id);
    assert_eq!(recorded[0].1, ClassifyGuard::Forgotten);
}

#[tokio::test]
async fn legacy_deleting_skips_presence_but_waits_for_grace() {
    let mut deleting = legacy_deleting_candidate();
    deleting.pod_name = "legacy-pod".to_string();
    let sink = FakeSink::new(vec![deleting.clone()]);
    let presence = FakePresence::with_unknown([String::new()]);
    let mut r = Reconciler::new(config(60, 1000, false), presence, sink);

    let now = Instant::now();
    let first = r.tick(now).await;
    assert_eq!(first.deleted, 0);
    assert_eq!(first.within_grace, 1);
    assert_eq!(first.pod_unknown, 0);
    assert_eq!(r.sink.action_count(), 0);

    let after_grace = r.tick(now + Duration::from_secs(61)).await;
    assert_eq!(after_grace.deleted, 1);
    assert_eq!(after_grace.within_grace, 0);
    assert_eq!(after_grace.pod_unknown, 0);
    let recorded = r.sink.actions.lock().unwrap();
    assert_eq!(recorded[0].0, deleting.sandbox_id);
    assert_eq!(
        recorded[0].1,
        ClassifyGuard::LegacyDeleting {
            pod_name: Some("legacy-pod".to_string())
        }
    );
}

#[tokio::test]
async fn classify_orphan_passes_pod_name_for_normal_path() {
    // Normal orphan path: reconciler should pass the observed pod_name
    // via `ClassifyGuard::PodName(...)` so the sink's UPDATE can guard
    // against a concurrent wake that swapped in a new active execution
    // with a different pod_name.
    let cand = candidate("ghost-witness");
    let sink = FakeSink::new(vec![cand.clone()]);
    let mut r = Reconciler::new(config(0, 1000, false), FakePresence::default(), sink);

    let report = r.tick(Instant::now()).await;
    assert_eq!(report.recovered_suspended, 1);
    let recorded = r.sink.actions.lock().unwrap();
    assert_eq!(recorded[0].0, cand.sandbox_id);
    assert_eq!(
        recorded[0].1,
        ClassifyGuard::PodName {
            name: "ghost-witness".to_string(),
            uid: Some(PodUid::parse("ghost-witness-uid").unwrap()),
            gone: PodGone::Absent,
        }
    );
}

#[tokio::test]
async fn new_pod_uid_same_name_resets_grace_clock() {
    // Same-generation pod recreation: `ensure_pod_exists` reuses the
    // active execution row (same pod_name) but the new pod gets a new
    // pod_uid via `persist_pod_metadata`. If the new pod is also
    // missing on the next tick (e.g., still being scheduled), the
    // reconciler must restart its grace clock — not reuse the
    // timestamp from the prior incarnation.
    let cand_a = OrphanCandidate {
        sandbox_id: SandboxId::from_uuid(Uuid::from_u128(7)),
        pod_name: "pod-x".to_string(),
        pod_namespace: KUBERNETES_NAMESPACE.to_string(),
        pod_uid: Some(PodUid::parse("uid-a").unwrap()),
        kind: OrphanKind::Normal,
        lifecycle: SandboxLifecycle::Started,
    };
    let sink = FakeSink::new(vec![cand_a]);
    let mut r = Reconciler::new(config(60, 1000, false), FakePresence::default(), sink);

    let t0 = Instant::now();
    let r0 = r.tick(t0).await;
    assert_eq!(r0.within_grace, 1);
    assert_eq!(r0.recovered_suspended, 0);

    // ensure_pod_exists recreates: same pod_name, new pod_uid.
    *r.sink.candidates.lock().unwrap() = vec![OrphanCandidate {
        sandbox_id: SandboxId::from_uuid(Uuid::from_u128(7)),
        pod_name: "pod-x".to_string(),
        pod_namespace: KUBERNETES_NAMESPACE.to_string(),
        pod_uid: Some(PodUid::parse("uid-b").unwrap()),
        kind: OrphanKind::Normal,
        lifecycle: SandboxLifecycle::Started,
    }];

    // Long after t0 — but this is the first observation of the new
    // incarnation. Grace clock must restart, not carry t0 forward.
    let r1 = r.tick(t0 + Duration::from_secs(120)).await;
    assert_eq!(r1.within_grace, 1, "new pod_uid restarts grace");
    assert_eq!(r1.recovered_suspended, 0);
    assert_eq!(r.sink.action_count(), 0);
}

#[tokio::test]
async fn normal_path_with_null_pod_uid_still_classifies() {
    // Active execution exists with pod_name set but pod_uid still NULL
    // (pod creation never reached `persist_pod_metadata`, e.g. crashed
    // mid-create or legacy row). The reconciler must NOT silently skip
    // these — that would regress orphan classification for legacy or
    // crashed-mid-create rows. The UPDATE's NULL-safe
    // `IS NOT DISTINCT FROM` handles it:
    // we observed NULL, the UPDATE confirms NULL, the row is classified.
    let cand = OrphanCandidate {
        sandbox_id: SandboxId::new(),
        pod_name: "ghost-no-uid".to_string(),
        pod_namespace: KUBERNETES_NAMESPACE.to_string(),
        pod_uid: None,
        kind: OrphanKind::Normal,
        lifecycle: SandboxLifecycle::Creating,
    };
    let sink = FakeSink::new(vec![cand.clone()]);
    let mut r = Reconciler::new(config(0, 1000, false), FakePresence::default(), sink);

    let report = r.tick(Instant::now()).await;
    assert_eq!(report.deleted, 1);
    let recorded = r.sink.actions.lock().unwrap();
    assert_eq!(recorded[0].0, cand.sandbox_id);
    assert_eq!(
        recorded[0].1,
        ClassifyGuard::PodName {
            name: "ghost-no-uid".to_string(),
            uid: None,
            gone: PodGone::Absent,
        }
    );
}

#[test]
fn normal_pod_cleanup_uses_observed_name_after_classification() {
    assert_eq!(
        ClassifyGuard::PodName {
            name: "space-sbx-a-g1".to_string(),
            uid: Some(PodUid::parse("uid-a").unwrap()),
            gone: PodGone::Absent,
        }
        .observed_pod_cleanup_name(),
        Some("space-sbx-a-g1".to_string())
    );
    assert_eq!(
        ClassifyGuard::PodName {
            name: "space-sbx-a-g1".to_string(),
            uid: None,
            gone: PodGone::Absent,
        }
        .observed_pod_cleanup_name(),
        Some("space-sbx-a-g1".to_string())
    );
}

#[test]
fn legacy_deleting_cleanup_target_preserves_name_only_delete() {
    assert_eq!(
        ClassifyGuard::LegacyDeleting {
            pod_name: Some("space-sbx-a-g1".to_string()),
        }
        .observed_pod_cleanup_name(),
        Some("space-sbx-a-g1".to_string())
    );
    assert_eq!(
        ClassifyGuard::LegacyDeleting { pod_name: None }.observed_pod_cleanup_name(),
        None
    );
}

#[tokio::test]
async fn new_pod_name_resets_grace_clock_across_executions() {
    // Sandbox X was observed Missing on pod-a at t0 (within grace).
    // Then the user stops/suspends X (X drops out of the candidate set
    // because the active execution is cleared). Later they start X
    // again with a new active execution pod-b. The reconciler should
    // restart the grace clock for pod-b — not reuse pod-a's stale
    // timestamp from t0, which would skip grace and classify a healthy
    // sandbox on the first observation.
    let cand_a = candidate_with_id(1, "pod-a");
    let sink = FakeSink::new(vec![cand_a]);
    let mut r = Reconciler::new(config(60, 1000, false), FakePresence::default(), sink);

    let t0 = Instant::now();
    let r0 = r.tick(t0).await;
    assert_eq!(r0.within_grace, 1);
    assert_eq!(r0.recovered_suspended, 0);

    // Restart: same sandbox_id, new pod_name.
    *r.sink.candidates.lock().unwrap() = vec![candidate_with_id(1, "pod-b")];

    // Long after t0 — but pod-b has only just been observed for the
    // first time. Without the per-pod_name reset, this tick would see
    // 120s > 60s grace and immediately classify the row.
    let r1 = r.tick(t0 + Duration::from_secs(120)).await;
    assert_eq!(
        r1.within_grace, 1,
        "new pod_name must restart the grace clock"
    );
    assert_eq!(r1.recovered_suspended, 0);
    assert_eq!(r.sink.action_count(), 0);
}

#[tokio::test]
async fn high_water_mark_excludes_rows_created_mid_sweep() {
    // v7 UUID IDs are time-ordered. Without a per-sweep high-water mark,
    // continuous sandbox creation extends the cursor's right edge
    // forever and older candidates that were within grace, rate-limited,
    // or failed classification never get revisited. The bound captured at
    // sweep start excludes new rows so the sweep makes progress.
    let cands: Vec<_> = (1u128..=4)
        .map(|i| candidate_with_id(i, &format!("g-{i}")))
        .collect();
    let sink = FakeSink::new(cands);
    let mut r = Reconciler::new(
        // dry_run so the fake's candidate list isn't mutated by actions;
        // we want to observe sweep state, not action bookkeeping.
        ReconcilerConfig {
            batch_size: 2,
            ..config(0, 1000, true)
        },
        FakePresence::default(),
        sink,
    );

    let t0 = Instant::now();
    let r0 = r.tick(t0).await;
    assert_eq!(r0.scanned, 2, "first page A,B");
    assert_eq!(
        r.sweep_upper_bound,
        Some(SandboxId::from_uuid(Uuid::from_u128(4)))
    );

    // New sandbox created mid-sweep, id=5 > upper_bound=4.
    r.sink
        .candidates
        .lock()
        .unwrap()
        .push(candidate_with_id(5, "g-5"));

    let r1 = r.tick(t0 + Duration::from_secs(1)).await;
    assert_eq!(r1.scanned, 2, "second page C,D — E excluded by upper bound");

    // Cursor reached upper bound; tick wraps and retries with a fresh
    // bound that now includes id=5. So scanned > 0.
    let r2 = r.tick(t0 + Duration::from_secs(2)).await;
    assert!(
        r2.scanned > 0,
        "after wrap, fresh sweep picks up newly-created rows"
    );
    assert_eq!(
        r.sweep_upper_bound,
        Some(SandboxId::from_uuid(Uuid::from_u128(5)))
    );
}

#[tokio::test]
async fn first_missing_at_is_garbage_collected_on_sweep_wrap() {
    // Sandbox A is observed missing alongside sandbox B → first_missing_at
    // gains both entries. Then A disappears from the candidate set
    // through another path. Without GC, first_missing_at would retain A's
    // stale tuple forever. With GC, a full sweep that doesn't see A
    // drops the stale entry; B (still in the set) is retained.
    let cand_a = candidate_with_id(1, "ghost-a");
    let cand_b = candidate_with_id(2, "ghost-b");
    let sink = FakeSink::new(vec![cand_a.clone(), cand_b.clone()]);
    let mut r = Reconciler::new(
        ReconcilerConfig {
            batch_size: 10,
            ..config(120, 1000, false)
        },
        FakePresence::default(),
        sink,
    );

    // Sweep 1 — A and B both observed, sweep 1 wraps the next tick.
    let t0 = Instant::now();
    r.tick(t0).await; // page 1 returns [A, B]
    r.tick(t0 + Duration::from_secs(1)).await; // page 2 empty → wrap
    assert!(
        r.first_missing_at.contains_key(&cand_a.sandbox_id),
        "A's grace clock was set during sweep 1"
    );
    assert!(
        r.first_missing_at.contains_key(&cand_b.sandbox_id),
        "B's grace clock was set during sweep 1"
    );

    // A vanishes between sweeps.
    r.sink
        .candidates
        .lock()
        .unwrap()
        .retain(|c| c.sandbox_id != cand_a.sandbox_id);

    // Sweep 2 — only B is in the candidate set; sweep 2's wrap GCs A.
    r.tick(t0 + Duration::from_secs(2)).await; // page 1 returns [B]
    r.tick(t0 + Duration::from_secs(3)).await; // page 2 empty → wrap → GC

    assert!(
        !r.first_missing_at.contains_key(&cand_a.sandbox_id),
        "A's stale grace clock was pruned on sweep 2's wrap"
    );
    assert!(
        r.first_missing_at.contains_key(&cand_b.sandbox_id),
        "B's grace clock survives because B was seen in sweep 2"
    );
}

#[tokio::test]
async fn empty_table_returns_default_without_panic() {
    let sink = FakeSink::new(vec![]);
    let mut r = Reconciler::new(config(0, 1000, false), FakePresence::default(), sink);

    let report = r.tick(Instant::now()).await;
    assert_eq!(report, TickReport::default());
    assert!(r.sweep_upper_bound.is_none());
}

#[tokio::test]
async fn skipped_terminal_does_not_count_as_recovered_suspended() {
    // Sink reports SkippedTerminal — e.g., the predicated UPDATE
    // matched zero rows because a concurrent wake replaced the active
    // execution. The reconciler should not count this as an action or
    // consume rate-limit budget.
    let cand = candidate("ghost-raced");
    let sink = FakeSink::new(vec![cand.clone()]);
    sink.skip_terminal(cand.sandbox_id);
    let mut r = Reconciler::new(config(0, 1, false), FakePresence::default(), sink);

    let report = r.tick(Instant::now()).await;
    assert_eq!(report.skipped_terminal, 1);
    assert_eq!(report.recovered_suspended, 0);
    assert_eq!(r.sink.action_count(), 0);
    // first_missing_at cleared so the row isn't held forever in state.
    assert!(r.first_missing_at.is_empty());
}

#[test]
fn classification_rate_limit_from_env_clamps_to_a_finite_ceiling() {
    const RATE: &str = "SPACE_API_RECONCILER_MAX_CLASSIFICATIONS_PER_MINUTE";
    let rate = |env: &pplx_space_test_env::TestEnv| {
        ReconcilerConfig::from_environment(env).max_classifications_per_minute
    };
    let mut env = pplx_space_test_env::TestEnv::default();

    env.set(RATE, "10");
    assert_eq!(rate(&env), 10);

    for over in ["60000", "99999999999999999999"] {
        env.set(RATE, over);
        assert_eq!(
            rate(&env),
            MAX_CLASSIFICATIONS_PER_MINUTE_CEILING,
            "{over:?}"
        );
    }

    for invalid in ["0", "-5", "sixty", "5000000000abc"] {
        env.set(RATE, invalid);
        assert_eq!(
            rate(&env),
            DEFAULT_MAX_CLASSIFICATIONS_PER_MINUTE,
            "{invalid:?}"
        );
    }
}

#[test]
fn quarantine_breakers_from_env_clamp_to_finite_ceilings() {
    const ACTIVE: &str = "SPACE_API_RECONCILER_MAX_ACTIVE_QUARANTINES";
    const PER_SWEEP: &str = "SPACE_API_RECONCILER_MAX_NEW_QUARANTINES_PER_SWEEP";
    const PERCENTAGE: &str = "SPACE_API_RECONCILER_MAX_QUARANTINE_PERCENTAGE";
    let breakers = |env: &pplx_space_test_env::TestEnv| {
        let cfg = ReconcilerConfig::from_environment(env);
        (
            cfg.max_active_quarantines,
            cfg.max_new_quarantines_per_sweep,
            cfg.max_quarantine_percentage,
        )
    };
    let set_all = |env: &mut pplx_space_test_env::TestEnv, value: &str| {
        for var in [ACTIVE, PER_SWEEP, PERCENTAGE] {
            env.set(var, value);
        }
    };
    let mut env = pplx_space_test_env::TestEnv::default();
    let defaults = (
        DEFAULT_MAX_ACTIVE_QUARANTINES,
        DEFAULT_MAX_NEW_QUARANTINES_PER_SWEEP,
        DEFAULT_MAX_QUARANTINE_PERCENTAGE,
    );

    set_all(&mut env, "7");
    assert_eq!(breakers(&env), (7, 7, 7));

    // `0` is the kill switch, not a request for the default.
    set_all(&mut env, "0");
    assert_eq!(breakers(&env), (0, 0, 0));

    // However many digits a typo adds, a breaker can't clamp to "no limit".
    let ceilings = (
        MAX_ACTIVE_QUARANTINES_CEILING,
        MAX_NEW_QUARANTINES_PER_SWEEP_CEILING,
        MAX_QUARANTINE_PERCENTAGE_CEILING,
    );
    for over in ["5000", "5000000000", "99999999999999999999"] {
        set_all(&mut env, over);
        assert_eq!(breakers(&env), ceilings, "{over:?}");
    }

    for invalid in ["", "-5", "fifty", "50 ", "5000000000abc"] {
        set_all(&mut env, invalid);
        assert_eq!(breakers(&env), defaults, "{invalid:?}");
    }
}

#[test]
fn config_from_env_uses_defaults_when_unset() {
    let env = pplx_space_test_env::TestEnv::default();
    let cfg = ReconcilerConfig::from_environment(&env);
    assert_eq!(cfg.interval, DEFAULT_INTERVAL);
    assert_eq!(cfg.grace_period, DEFAULT_GRACE_PERIOD);
    assert_eq!(cfg.batch_size, DEFAULT_BATCH_SIZE);
    assert_eq!(
        cfg.max_classifications_per_minute,
        DEFAULT_MAX_CLASSIFICATIONS_PER_MINUTE
    );
    assert_eq!(cfg.max_active_quarantines, DEFAULT_MAX_ACTIVE_QUARANTINES);
    assert_eq!(
        cfg.max_new_quarantines_per_sweep,
        DEFAULT_MAX_NEW_QUARANTINES_PER_SWEEP
    );
    assert_eq!(
        cfg.max_quarantine_percentage,
        DEFAULT_MAX_QUARANTINE_PERCENTAGE
    );
    // The loop is enabled by default, while fresh deployments remain dry-run.
    assert!(cfg.enabled);
    // Dry-run defaults to true so a fresh deployment doesn't write.
    assert!(cfg.dry_run);
}

#[test]
fn config_from_env_reads_classification_rate_limit() {
    let mut env = pplx_space_test_env::TestEnv::default();
    env.set("SPACE_API_RECONCILER_MAX_CLASSIFICATIONS_PER_MINUTE", "11");

    let cfg = ReconcilerConfig::from_environment(&env);
    assert_eq!(cfg.max_classifications_per_minute, 11);
}

/// The candidate scan and the sweep's upper bound both bind the Kubernetes
/// substrate: an otherwise-orphaned direct row neither bounds the sweep nor
/// is listed. The direct row is one a delete left `deleting`, which the scan
/// lists on its own when it is a Kubernetes row.
#[tokio::test(flavor = "current_thread")]
async fn direct_rows_do_not_bound_the_sweep_or_become_candidates() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let direct_sandbox_id = SandboxId::new();
    let env = BTreeMap::new();
    let metadata = SandboxMetadata::new();
    insert_unplaced(
        &db.pool,
        &SandboxCreate {
            id: direct_sandbox_id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by: SubstrateKind::Space.as_str(),
            template: "app-runtime",
            content_hash: "sha256:test",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: DiskIoLimits::default(),
            env: &env,
            metadata: &metadata,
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
    let mut tx = db.pool.begin().await?;
    mark_deleting(&mut *tx, direct_sandbox_id).await?;
    tx.commit().await?;
    let sink = SubstrateActionSink::new_without_substrate(db.pool.clone());
    let upper = SandboxId::from_uuid(Uuid::max());
    assert_eq!(sink.current_max_sandbox_id().await?, None);
    assert!(
        list_candidates_after(&Db::from(db.pool.clone()), None, upper, 10)
            .await?
            .is_empty()
    );

    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id).await?;
    insert_started_sandbox_with_active_execution(&db.pool, sandbox_id, node_id).await?;
    assert_eq!(sink.current_max_sandbox_id().await?, Some(sandbox_id));
    assert_eq!(
        list_candidates_after(&Db::from(db.pool.clone()), None, upper, 10)
            .await?
            .len(),
        1,
        "the k8s fixture is a candidate"
    );
    Ok(())
}

mod lost;
