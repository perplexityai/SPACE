//! # Test matrix
//!
//! ## C - `ReconcilerConfig`
//! - C1 `c1_default_is_disabled`
//! - C2 `c2_enabled_env_var_turns_it_on`
//!
//! ## T - Tick behavior (fake sink and lookup)
//! - T1 `t1_terminated_and_deleted_sources_are_marked_lost`
//! - T2 `t2_live_unverifiable_and_lookup_failures_are_left_alone`
//! - T3 `t3_one_lookup_per_node_per_tick`
//! - T4 `t4_per_tick_cap_rate_limits_the_rest`
//! - T5 `t5_refused_and_failed_flips_are_counted`
//! - T6 `t6_cursor_advances_on_a_full_page_and_wraps_on_a_short_one`
//! - T7 `t7_node_in_the_reflector_is_live_without_an_ec2_call`
//! - T8 `t8_node_the_api_server_still_has_is_live`
//! - T9 `t9_cold_or_empty_reflector_defers_registered_sources_only`
//! - T10 `t10_failed_direct_node_lookup_defers`
//! - T11 `t11_run_stops_mid_tick_when_cancelled`
//! - T12 `t12_absence_must_last_the_grace_and_restarts_on_return`
//!
//! ## P - Postgres-backed sink
//! - P1 `p1_stale_snapshot_and_terminated_source_ends_lost`
//! - P2 `p2_live_source_node_stays_retryable`
//! - P3 `p3_deleted_source_node_row_ends_lost`
//! - P4 `p4_snapshot_covering_activity_is_not_listed`
//! - P5 `p5_inflight_upload_vetoes_until_it_is_provably_dead`
//! - P6 `p6_rearmed_execution_refuses_the_flip`
//! - P7 `p7_replacement_node_uid_refuses_the_flip`
//! - P8 `p8_draining_source_node_is_left_to_the_drain`
//! - P9 `p9_only_recovery_failed_started_kubernetes_rows_are_listed`
//! - P10 `p10_flip_rechecks_restore_sources_and_generation`
//! - P11 `p11_flip_rechecks_placement_drain_and_lifecycle`

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::DbError;
use pplx_space_sandbox_model::SandboxId;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex as StdMutex};

use crate::orphaned_nodes::InstanceLookupError;

use super::*;

// -----------------------------------------------------------------
// Fakes
// -----------------------------------------------------------------

#[derive(Default)]
struct FakeLookup {
    verdicts: StdMutex<HashMap<String, Result<InstanceLookupOutcome, String>>>,
    calls: StdMutex<Vec<String>>,
}

impl FakeLookup {
    fn with(self, name: &str, verdict: Result<InstanceLookupOutcome, String>) -> Self {
        self.verdicts
            .lock()
            .unwrap()
            .insert(name.to_string(), verdict);
        self
    }

    fn live(self, name: &str) -> Self {
        self.with(
            name,
            Ok(InstanceLookupOutcome::Live {
                instance_id: "i-live".to_string(),
                state: "running".to_string(),
            }),
        )
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
}

impl InstanceLookup for Arc<FakeLookup> {
    async fn lookup_by_private_dns(
        &self,
        private_dns_name: String,
    ) -> Result<InstanceLookupOutcome, InstanceLookupError> {
        self.calls.lock().unwrap().push(private_dns_name.clone());
        match self
            .verdicts
            .lock()
            .unwrap()
            .get(&private_dns_name)
            .cloned()
        {
            Some(Ok(outcome)) => Ok(outcome),
            Some(Err(message)) => Err(InstanceLookupError::Backend(message)),
            None => Ok(InstanceLookupOutcome::Gone),
        }
    }
}

/// A warm reflector that lists only `listed`, and an API server that has only
/// `existing`.
struct FakePresence {
    live: StdMutex<Option<HashSet<String>>>,
    existing: HashSet<String>,
    /// Names whose direct GET errors.
    failing: HashSet<String>,
    direct_calls: StdMutex<Vec<String>>,
}

impl FakePresence {
    fn listing(names: &[&str]) -> Self {
        Self {
            live: StdMutex::new(Some(names.iter().map(|name| (*name).to_string()).collect())),
            existing: HashSet::new(),
            failing: HashSet::new(),
            direct_calls: StdMutex::new(Vec::new()),
        }
    }

    fn existing(mut self, name: &str) -> Self {
        self.existing.insert(name.to_string());
        self
    }

    fn failing(mut self, name: &str) -> Self {
        self.failing.insert(name.to_string());
        self
    }

    fn cold() -> Self {
        let presence = Self::listing(&[]);
        *presence.live.lock().unwrap() = None;
        presence
    }

    fn set_listing(&self, names: &[&str]) {
        *self.live.lock().unwrap() = Some(names.iter().map(|name| (*name).to_string()).collect());
    }

    fn direct_calls(&self) -> Vec<String> {
        self.direct_calls.lock().unwrap().clone()
    }
}

/// The reflector lists some other node, so it reads as warm.
fn presence() -> Arc<FakePresence> {
    Arc::new(FakePresence::listing(&["some-other-node"]))
}

#[derive(Debug, thiserror::Error)]
#[error("fake node lookup error")]
struct FakeNodeLookupError;

impl KubeNodePresence for Arc<FakePresence> {
    type LookupError = FakeNodeLookupError;

    fn live_node_names(&self) -> Option<HashSet<String>> {
        self.live.lock().unwrap().clone()
    }

    async fn node_exists(&self, node_name: String) -> Result<bool, FakeNodeLookupError> {
        self.direct_calls.lock().unwrap().push(node_name.clone());
        if self.failing.contains(&node_name) {
            return Err(FakeNodeLookupError);
        }
        Ok(self.existing.contains(&node_name))
    }
}

#[derive(Default)]
struct FakeSinkState {
    pages: Vec<Vec<LostCandidate>>,
    list_calls: Vec<Option<SandboxId>>,
    mark_calls: Vec<SandboxId>,
    /// `None` means the flip errors.
    mark_result: Option<bool>,
}

struct FakeSink(StdMutex<FakeSinkState>);

impl FakeSink {
    fn new(pages: Vec<Vec<LostCandidate>>) -> Arc<Self> {
        Arc::new(Self(StdMutex::new(FakeSinkState {
            pages,
            mark_result: Some(true),
            ..FakeSinkState::default()
        })))
    }

    fn mark_calls(&self) -> Vec<SandboxId> {
        self.0.lock().unwrap().mark_calls.clone()
    }
}

impl LostStartedSink for Arc<FakeSink> {
    async fn list_candidates(
        &self,
        _limit: u32,
        after: Option<SandboxId>,
    ) -> Result<Vec<LostCandidate>, DbError> {
        let mut state = self.0.lock().unwrap();
        state.list_calls.push(after);
        if state.pages.is_empty() {
            return Ok(Vec::new());
        }
        Ok(state.pages.remove(0))
    }

    async fn mark_lost(&self, candidate: &LostCandidate) -> Result<bool, DbError> {
        let mut state = self.0.lock().unwrap();
        state.mark_calls.push(candidate.sandbox_id);
        state
            .mark_result
            .ok_or(DbError::from(sqlx::Error::PoolTimedOut))
    }
}

fn registered(name: &str, uid: Option<&str>) -> SourceNode {
    SourceNode::Registered {
        k8s_node_name: name.to_string(),
        k8s_node_uid: uid.map(str::to_string),
    }
}

fn candidate(source_node: SourceNode) -> LostCandidate {
    LostCandidate {
        sandbox_id: SandboxId::new(),
        generation: 7,
        source_node_id: NodeId::new(),
        source_node,
    }
}

/// No absence grace, so a registered node absent from the reflector is checked
/// on its first tick; T12 covers the grace.
fn config() -> ReconcilerConfig {
    ReconcilerConfig {
        enabled: true,
        absence_grace: Duration::ZERO,
        ..ReconcilerConfig::default()
    }
}

// -----------------------------------------------------------------
// C — config
// -----------------------------------------------------------------

#[test]
fn c1_default_is_disabled() {
    let env = pplx_space_test_env::TestEnv::default();
    let config = ReconcilerConfig::from_environment(&env);
    assert!(!config.enabled);
    assert_eq!(config.tick, DEFAULT_TICK);
    assert_eq!(config.batch_size, DEFAULT_BATCH_SIZE);
    assert_eq!(config.max_lost_per_tick, DEFAULT_MAX_LOST_PER_TICK);
}

#[test]
fn c2_enabled_env_var_turns_it_on() {
    let mut env = pplx_space_test_env::TestEnv::default();
    env.set("SPACE_LOST_STARTED_SANDBOXES_ENABLED", "true");
    assert!(ReconcilerConfig::from_environment(&env).enabled);
}

// -----------------------------------------------------------------
// T — tick behavior
// -----------------------------------------------------------------

#[tokio::test]
async fn t1_terminated_and_deleted_sources_are_marked_lost() {
    let terminated = candidate(registered("ip-10-0-0-1.ec2.internal", Some("uid-1")));
    let deleted = candidate(SourceNode::RowDeleted);
    let sink = FakeSink::new(vec![vec![terminated.clone(), deleted.clone()]]);
    let lookup = Arc::new(FakeLookup::default());

    let report = Reconciler::new(config(), sink.clone(), lookup.clone(), presence())
        .tick()
        .await;

    assert_eq!(report.scanned, 2);
    assert_eq!(report.marked_lost, 2);
    assert_eq!(
        sink.mark_calls(),
        vec![terminated.sandbox_id, deleted.sandbox_id]
    );
    // A deleted row needs no EC2 lookup.
    assert_eq!(lookup.calls(), vec!["ip-10-0-0-1.ec2.internal".to_string()]);
}

#[tokio::test]
async fn t2_live_unverifiable_and_lookup_failures_are_left_alone() {
    let sink = FakeSink::new(vec![vec![
        candidate(registered("live", None)),
        candidate(SourceNode::Unverifiable),
        candidate(registered("flaky", None)),
    ]]);
    let lookup = Arc::new(
        FakeLookup::default()
            .live("live")
            .with("flaky", Err("throttled".to_string())),
    );

    let report = Reconciler::new(config(), sink.clone(), lookup.clone(), presence())
        .tick()
        .await;

    assert_eq!(report.source_live, 1);
    assert_eq!(report.unverifiable, 1);
    assert_eq!(report.lookup_errors, 1);
    assert_eq!(report.marked_lost, 0);
    assert!(sink.mark_calls().is_empty());
}

#[tokio::test]
async fn t3_one_lookup_per_node_per_tick() {
    let sink = FakeSink::new(vec![vec![
        candidate(registered("dead", None)),
        candidate(registered("dead", None)),
        candidate(registered("dead", None)),
    ]]);
    let lookup = Arc::new(FakeLookup::default());

    let report = Reconciler::new(config(), sink.clone(), lookup.clone(), presence())
        .tick()
        .await;

    assert_eq!(report.marked_lost, 3);
    assert_eq!(lookup.calls(), vec!["dead".to_string()]);
}

#[tokio::test]
async fn t4_per_tick_cap_rate_limits_the_rest() {
    let sink = FakeSink::new(vec![
        (0..4).map(|_| candidate(SourceNode::RowDeleted)).collect(),
    ]);
    let lookup = Arc::new(FakeLookup::default());
    let config = ReconcilerConfig {
        max_lost_per_tick: 2,
        ..config()
    };

    let report = Reconciler::new(config, sink.clone(), lookup.clone(), presence())
        .tick()
        .await;

    assert_eq!(report.marked_lost, 2);
    assert_eq!(report.rate_limited, 2);
    assert_eq!(sink.mark_calls().len(), 2);
}

#[tokio::test]
async fn t5_refused_and_failed_flips_are_counted() {
    let lookup = Arc::new(FakeLookup::default());

    let refused = FakeSink::new(vec![vec![candidate(SourceNode::RowDeleted)]]);
    refused.0.lock().unwrap().mark_result = Some(false);
    let report = Reconciler::new(config(), refused.clone(), lookup.clone(), presence())
        .tick()
        .await;
    assert_eq!((report.marked_lost, report.cas_lost), (0, 1));

    let failing = FakeSink::new(vec![vec![candidate(SourceNode::RowDeleted)]]);
    failing.0.lock().unwrap().mark_result = None;
    let report = Reconciler::new(config(), failing.clone(), lookup.clone(), presence())
        .tick()
        .await;
    assert_eq!((report.marked_lost, report.errors), (0, 1));
}

#[tokio::test]
async fn t6_cursor_advances_on_a_full_page_and_wraps_on_a_short_one() {
    let full: Vec<LostCandidate> = (0..2)
        .map(|_| candidate(registered("live", None)))
        .collect();
    let last = full.last().unwrap().sandbox_id;
    let sink = FakeSink::new(vec![full, vec![candidate(registered("live", None))]]);
    let lookup = Arc::new(FakeLookup::default().live("live"));
    let config = ReconcilerConfig {
        batch_size: 2,
        ..config()
    };
    let mut reconciler = Reconciler::new(config, sink.clone(), lookup.clone(), presence());

    reconciler.tick().await;
    reconciler.tick().await;
    reconciler.tick().await;

    assert_eq!(
        sink.0.lock().unwrap().list_calls,
        vec![None, Some(last), None]
    );
}

#[tokio::test]
async fn t7_node_in_the_reflector_is_live_without_an_ec2_call() {
    let sink = FakeSink::new(vec![vec![candidate(registered("listed", None))]]);
    let lookup = Arc::new(FakeLookup::default());
    let presence = Arc::new(FakePresence::listing(&["listed"]));

    let report = Reconciler::new(config(), sink.clone(), lookup.clone(), presence.clone())
        .tick()
        .await;

    assert_eq!((report.source_live, report.marked_lost), (1, 0));
    assert!(lookup.calls().is_empty());
    assert!(presence.direct_calls().is_empty());
}

#[tokio::test]
async fn t8_node_the_api_server_still_has_is_live() {
    // EC2 answers gone (no match), the reflector misses it, but the API server
    // still has the Node: an EC2 lookup against the wrong account looks like
    // this, and the sandbox must be left alone.
    let sink = FakeSink::new(vec![vec![candidate(registered("lagging", None))]]);
    let lookup = Arc::new(FakeLookup::default());
    let presence = Arc::new(FakePresence::listing(&["some-other-node"]).existing("lagging"));

    let report = Reconciler::new(config(), sink.clone(), lookup.clone(), presence.clone())
        .tick()
        .await;

    assert_eq!((report.source_live, report.marked_lost), (1, 0));
    assert_eq!(presence.direct_calls(), vec!["lagging".to_string()]);
    assert!(sink.mark_calls().is_empty());
}

#[tokio::test]
async fn t9_cold_or_empty_reflector_defers_registered_sources_only() {
    for presence in [FakePresence::cold(), FakePresence::listing(&[])] {
        let deleted = candidate(SourceNode::RowDeleted);
        let sink = FakeSink::new(vec![vec![
            candidate(registered("dead", None)),
            deleted.clone(),
        ]]);
        let lookup = Arc::new(FakeLookup::default());

        let report = Reconciler::new(config(), sink.clone(), lookup.clone(), Arc::new(presence))
            .tick()
            .await;

        assert_eq!((report.unverifiable, report.marked_lost), (1, 1));
        assert_eq!(sink.mark_calls(), vec![deleted.sandbox_id]);
        assert!(lookup.calls().is_empty());
    }
}

#[tokio::test]
async fn t10_failed_direct_node_lookup_defers() {
    let sink = FakeSink::new(vec![vec![candidate(registered("flaky", None))]]);
    let lookup = Arc::new(FakeLookup::default());
    let presence = Arc::new(FakePresence::listing(&["some-other-node"]).failing("flaky"));

    let report = Reconciler::new(config(), sink.clone(), lookup.clone(), presence.clone())
        .tick()
        .await;

    assert_eq!((report.lookup_errors, report.marked_lost), (1, 0));
    assert_eq!(presence.direct_calls(), vec!["flaky".to_string()]);
    assert!(sink.mark_calls().is_empty());
}

/// A sink whose scan never returns, standing in for a tick stuck on slow
/// lookups.
struct HangingSink {
    scans: Arc<StdMutex<u32>>,
}

impl LostStartedSink for HangingSink {
    async fn list_candidates(
        &self,
        _limit: u32,
        _after: Option<SandboxId>,
    ) -> Result<Vec<LostCandidate>, DbError> {
        *self.scans.lock().unwrap() += 1;
        std::future::pending().await
    }

    async fn mark_lost(&self, _candidate: &LostCandidate) -> Result<bool, DbError> {
        unreachable!("the scan never returns")
    }
}

#[tokio::test]
async fn t11_run_stops_mid_tick_when_cancelled() {
    let scans = Arc::new(StdMutex::new(0));
    let token = CancellationToken::new();
    let config = ReconcilerConfig {
        tick: Duration::from_millis(10),
        ..config()
    };
    let handle = tokio::spawn(run(
        config,
        HangingSink {
            scans: scans.clone(),
        },
        Arc::new(FakeLookup::default()),
        presence(),
        token.clone(),
    ));
    while *scans.lock().unwrap() == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    token.cancel();

    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("run returns while its tick is in flight")
        .expect("run doesn't panic");
}

#[tokio::test(start_paused = true)]
async fn t12_absence_must_last_the_grace_and_restarts_on_return() {
    let stuck = candidate(registered("dead", None));
    let pages: Vec<Vec<LostCandidate>> = (0..4).map(|_| vec![stuck.clone()]).collect();
    let sink = FakeSink::new(pages);
    let lookup = Arc::new(FakeLookup::default());
    let presence = Arc::new(FakePresence::listing(&["some-other-node"]));
    let config = ReconcilerConfig {
        absence_grace: Duration::from_secs(600),
        ..config()
    };
    let mut reconciler = Reconciler::new(config, sink.clone(), lookup.clone(), presence.clone());

    // First seen absent: too fresh to ask EC2 about.
    let report = reconciler.tick().await;
    assert_eq!((report.unverifiable, report.marked_lost), (1, 0));

    // Listed again before the grace ran out: the absence clock restarts.
    tokio::time::advance(Duration::from_secs(400)).await;
    presence.set_listing(&["dead", "some-other-node"]);
    assert_eq!(reconciler.tick().await.source_live, 1);
    presence.set_listing(&["some-other-node"]);
    tokio::time::advance(Duration::from_secs(400)).await;
    assert_eq!(reconciler.tick().await.unverifiable, 1);
    assert!(lookup.calls().is_empty());

    // Absent for the whole grace: EC2 and the API server are asked, and it flips.
    tokio::time::advance(Duration::from_secs(600)).await;
    let report = reconciler.tick().await;
    assert_eq!(report.marked_lost, 1);
    assert_eq!(lookup.calls(), vec!["dead".to_string()]);
    assert_eq!(sink.mark_calls(), vec![stuck.sandbox_id]);
}

// -----------------------------------------------------------------
// P — Postgres-backed sink
// -----------------------------------------------------------------

mod postgres_backed {
    use std::collections::BTreeMap;

    use pplx_space_accounts::{OrgId, UserId};
    use pplx_space_artifact_model::ExactStorageUri;
    use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
    use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
    use pplx_space_execution_spec::DiskIoLimits;
    use pplx_space_node_model::{NodeRole, SubstrateKind};
    use pplx_space_node_registration_store::drain_write::{
        DrainColumnsUpdate, update_drain_columns,
    };
    use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
    use pplx_space_sandbox_model::{ExecutionGeneration, SandboxLifecycle};
    use pplx_space_sandbox_store::create::{
        SandboxCreate, finalize_created, insert_unplaced, record_created_placement,
    };
    use pplx_space_sandbox_store::debug_reads::{executions, record};
    use pplx_space_sandbox_store::ingest::advance_published_activity;
    use pplx_space_sandbox_store::k8s_executions::claim::insert_creating_claim;
    use pplx_space_sandbox_store::k8s_executions::materialize::{
        record_node_name, record_pod_metadata,
    };
    use pplx_space_sandbox_store::k8s_executions::pod_tracking::{
        backfill_missing_pod_uid, clear_absent_recovery_pod,
    };
    use pplx_space_sandbox_store::k8s_executions::retire::finish_active;
    use pplx_space_sandbox_store::k8s_executions::started_recovery;
    use pplx_space_sandbox_store::wake::record_pod_node_placement;
    use pplx_space_snapshot_model::{
        ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId, SnapshotKind, SnapshotState,
    };
    use pplx_space_snapshot_store as snapshot_store;
    use pplx_space_snapshot_store::disk_artifact::orphan_fork_copy_location;
    use pplx_space_snapshot_store::{NewSnapshot, SnapshotArtifact, delete_snapshot_catalog};
    use pplx_space_test_env::TestResult;
    use sqlx::PgPool;
    use uuid::Uuid;

    use super::*;
    use crate::lifecycle_writer_test_support::relabel;
    use crate::lost_started_sandboxes::store::LostStartedDbStore;

    const NODE_NAME: &str = "ip-10-9-8-7.ec2.internal";
    const NODE_UID: &str = "node-uid-1";

    struct Seeded {
        sandbox_id: SandboxId,
        node_id: NodeId,
    }

    /// An active `recovery_failed` execution at `generation` that tracks no
    /// pod: the shape a failed started recovery leaves when it never got a
    /// restore source to start one. The recovery creates the execution,
    /// claims it, and fails it.
    async fn insert_failed_recovery(
        pool: &PgPool,
        sandbox_id: SandboxId,
        generation: i64,
    ) -> TestResult {
        let pod_name = format!("space-sbx-{}-g{generation}", sandbox_id.as_uuid().simple());
        insert_creating_claim(pool, sandbox_id, generation, &pod_name, "sandboxes")
            .await?
            .ok_or("the creating claim was refused")?;
        started_recovery::claim(pool, sandbox_id, generation, true, 0)
            .await?
            .ok_or("the recovery claim was refused")?;
        fail_recovery(pool, sandbox_id, generation).await
    }

    /// Fail the `recovering` execution at `generation`, which holds no
    /// activation attempt.
    async fn fail_recovery(pool: &PgPool, sandbox_id: SandboxId, generation: i64) -> TestResult {
        started_recovery::fail(
            pool,
            sandbox_id,
            generation,
            "recovery_failed",
            "recovering",
            None,
        )
        .await?
        .ok_or("the recovery failure was refused")?;
        Ok(())
    }

    /// Re-arm the execution at `generation` for a recovery, as a wake does.
    async fn rearm(pool: &PgPool, sandbox_id: SandboxId, generation: i64) -> TestResult {
        started_recovery::claim(pool, sandbox_id, generation, false, 0)
            .await?
            .ok_or("the recovery claim was refused")?;
        Ok(())
    }

    async fn insert_node(pool: &PgPool, node_id: NodeId, name: &str) -> TestResult {
        register_k8s_worker(pool, node_id, name, NODE_UID).await
    }

    /// Register Kubernetes node `name` under `uid` as `node_id`, a `registered`
    /// worker at `10.9.8.7`. Registering it again under another uid is a
    /// same-name replacement's registration: it records the new uid, stamps
    /// `node_k8s.updated_at`, and clears the node's drain columns, or is
    /// refused while a drain engine holds the row.
    async fn register_k8s_worker(
        pool: &PgPool,
        node_id: NodeId,
        name: &str,
        uid: &str,
    ) -> TestResult {
        register_k8s_node(
            &mut *pool.acquire().await?,
            K8sNodeRegistration {
                node_id,
                name,
                uid,
                role: NodeRole::Worker,
                address: Some("10.9.8.7"),
                state: "registered",
                manage_state: false,
                instance_id: None,
            },
            |_| {},
        )
        .await?;
        Ok(())
    }

    /// The stuck shape: a `started` sandbox placed on `node_id`, its active
    /// execution `recovery_failed`, and a ready full snapshot taken an hour
    /// before its last command.
    async fn seed_stuck(pool: &PgPool, with_node_row: bool) -> TestResult<Seeded> {
        seed_stuck_with(pool, with_node_row, true).await
    }

    /// [`seed_stuck`], or with `active` false a sandbox that never published
    /// activity and has no snapshot yet.
    async fn seed_stuck_with(
        pool: &PgPool,
        with_node_row: bool,
        active: bool,
    ) -> TestResult<Seeded> {
        let sandbox_id = SandboxId::new();
        let node_id = NodeId::new();
        if with_node_row {
            insert_node(pool, node_id, NODE_NAME).await?;
        }
        // A create placed on the node, started there.
        insert_unplaced(
            pool,
            &SandboxCreate {
                id: sandbox_id,
                name: None,
                user_id: UserId::from_uuid(SEED_USER_ID),
                org_id: OrgId::from_uuid(SEED_ORG_ID),
                managed_by: SubstrateKind::Kubernetes.as_str(),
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
            return Err("the create's finalize was refused".into());
        }
        place_on(pool, sandbox_id, node_id).await?;
        insert_failed_recovery(pool, sandbox_id, 7).await?;
        if active {
            let snapshot = insert_snapshot(pool, sandbox_id, "ready", "2 hours", None).await?;
            // The node publishes a command and an access an hour after the
            // snapshot, by the database clock that stamped it.
            let at = snapshot_store::get(pool, snapshot)
                .await?
                .expect("snapshot row")
                .timestamp()
                + jiff::SignedDuration::from_hours(1);
            advance_published_activity(
                pool,
                node_id,
                serde_json::json!([{
                    "sandbox_id": sandbox_id.as_uuid(),
                    "last_access_at": at.to_string(),
                    "last_command_at": at.to_string(),
                }]),
            )
            .await?;
        }
        Ok(Seeded {
            sandbox_id,
            node_id,
        })
    }

    /// Record the sandbox's pod as scheduled on `node_id`: its active and
    /// target node, `on_node`.
    async fn place_on(pool: &PgPool, sandbox_id: SandboxId, node_id: NodeId) -> TestResult {
        record_pod_node_placement(&mut *pool.acquire().await?, sandbox_id, node_id).await?;
        Ok(())
    }

    /// Register a full suspend snapshot in `state` with its storage location,
    /// as a snapshot upload does, taken `age` ago.
    async fn insert_snapshot(
        pool: &PgPool,
        sandbox_id: SandboxId,
        state: &str,
        age: &str,
        source_node_id: Option<NodeId>,
    ) -> TestResult<SnapshotId> {
        Ok(
            insert_located_snapshot(pool, sandbox_id, state, age, source_node_id)
                .await?
                .0,
        )
    }

    /// [`insert_snapshot`], also returning its storage location's id.
    async fn insert_located_snapshot(
        pool: &PgPool,
        sandbox_id: SandboxId,
        state: &str,
        age: &str,
        source_node_id: Option<NodeId>,
    ) -> TestResult<(SnapshotId, Uuid)> {
        let snapshot_id = SnapshotId::new();
        let snapshot = NewSnapshot::new(
            snapshot_id,
            sandbox_id,
            SnapshotKind::Full,
            state.parse::<SnapshotState>()?,
            OrgId::from_uuid(SEED_ORG_ID),
            ExactStorageUri::parse(&format!(
                "s3://bucket/snapshot-{snapshot_id}?region=us-east-1"
            ))?,
        )
        .with_source_node_id(source_node_id)
        .with_artifact(SnapshotArtifact::new(
            Some(LocalArtifactId::new()),
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
            None,
        )?);
        let (record, _) = snapshot_store::insert(&mut *pool.acquire().await?, &snapshot).await?;
        let location_id = record
            .storage_location()
            .ok_or("the snapshot has no storage location")?
            .id();
        pplx_space_snapshot_test_fixtures::aged::date_snapshot(pool, snapshot_id, db_age(age)?)
            .await?;
        Ok((snapshot_id, location_id))
    }

    /// `age`, a count and a unit such as `"2 hours"`, as an age on the
    /// database clock.
    fn db_age(age: &str) -> TestResult<pplx_space_snapshot_test_fixtures::DbTime> {
        let (count, unit) = age.split_once(' ').ok_or("an age is `<count> <unit>`")?;
        let unit_secs = match unit.trim_end_matches('s') {
            "minute" => 60,
            "hour" => 60 * 60,
            "day" => 24 * 60 * 60,
            _ => return Err(format!("{age}: unknown unit").into()),
        };
        Ok(pplx_space_snapshot_test_fixtures::DbTime::Ago(
            std::time::Duration::from_secs(count.parse::<u64>()? * unit_secs),
        ))
    }

    async fn listed(store: &LostStartedDbStore) -> TestResult<Vec<LostCandidate>> {
        Ok(store.list_candidates(100, None).await?)
    }

    async fn sandbox_state(
        pool: &PgPool,
        sandbox_id: SandboxId,
    ) -> TestResult<(String, Option<NodeId>, i64)> {
        let sandbox = record(pool, sandbox_id).await?.expect("sandbox row");
        let active = executions(pool, sandbox_id)
            .await?
            .iter()
            .filter(|execution| execution.active)
            .count();
        Ok((
            sandbox.lifecycle,
            sandbox.active_node_id,
            i64::try_from(active)?,
        ))
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p1_stale_snapshot_and_terminated_source_ends_lost() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let seeded = seed_stuck(&db.pool, true).await?;
        let store = LostStartedDbStore::new(db.pool.clone());
        let lookup = Arc::new(FakeLookup::default());

        let report = Reconciler::new(config(), store, lookup.clone(), presence())
            .tick()
            .await;

        assert_eq!(report.marked_lost, 1);
        assert_eq!(lookup.calls(), vec![NODE_NAME.to_string()]);
        assert_eq!(
            sandbox_state(&db.pool, seeded.sandbox_id).await?,
            ("failed".to_string(), None, 0)
        );
        let execution = executions(&db.pool, seeded.sandbox_id)
            .await?
            .into_iter()
            .find(|execution| execution.generation == 7)
            .expect("generation 7 execution");
        let (state, active, terminated) = (
            execution.state,
            execution.active,
            execution.terminated_at.is_some(),
        );
        assert_eq!(
            (state.as_str(), active, terminated),
            ("forgotten", false, true)
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p2_live_source_node_stays_retryable() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let seeded = seed_stuck(&db.pool, true).await?;
        let store = LostStartedDbStore::new(db.pool.clone());
        let lookup = Arc::new(FakeLookup::default().live(NODE_NAME));

        let report = Reconciler::new(config(), store, lookup.clone(), presence())
            .tick()
            .await;

        assert_eq!((report.source_live, report.marked_lost), (1, 0));
        assert_eq!(
            sandbox_state(&db.pool, seeded.sandbox_id).await?,
            ("started".to_string(), Some(seeded.node_id), 1)
        );
        let state = executions(&db.pool, seeded.sandbox_id)
            .await?
            .into_iter()
            .find(|execution| execution.active)
            .expect("active execution")
            .state;
        assert_eq!(
            state, "recovery_failed",
            "the next wake can still re-arm it"
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p3_deleted_source_node_row_ends_lost() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let seeded = seed_stuck(&db.pool, false).await?;
        let store = LostStartedDbStore::new(db.pool.clone());
        let candidates = listed(&store).await?;
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].source_node, SourceNode::RowDeleted);

        assert!(store.mark_lost(&candidates[0]).await?);
        assert_eq!(
            sandbox_state(&db.pool, seeded.sandbox_id).await?,
            ("failed".to_string(), None, 0)
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p4_snapshot_covering_activity_is_not_listed() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let seeded = seed_stuck(&db.pool, true).await?;
        let store = LostStartedDbStore::new(db.pool.clone());
        assert_eq!(listed(&store).await?.len(), 1);

        // Newer than the last command and access: restoring it rolls nothing
        // back, so started recovery may still use it.
        insert_snapshot(&db.pool, seeded.sandbox_id, "ready", "1 minute", None).await?;
        assert!(listed(&store).await?.is_empty());

        // With no recorded activity, any ready snapshot covers it, however
        // old.
        let never_active = seed_stuck_with(&db.pool, false, false).await?;
        assert_eq!(listed(&store).await?.len(), 1);
        insert_snapshot(&db.pool, never_active.sandbox_id, "ready", "2 hours", None).await?;
        assert!(listed(&store).await?.is_empty());
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p5_inflight_upload_vetoes_until_it_is_provably_dead() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let seeded = seed_stuck(&db.pool, true).await?;
        let store = LostStartedDbStore::new(db.pool.clone());

        // From another node: it may still finalize.
        let other_node = insert_snapshot(
            &db.pool,
            seeded.sandbox_id,
            "creating",
            "1 day",
            Some(NodeId::new()),
        )
        .await?;
        assert!(listed(&store).await?.is_empty());
        delete_snapshot_catalog(&mut *db.pool.acquire().await?, other_node).await?;

        // From the gone node, inside the settle window: a finalize may be in
        // flight.
        let recent = insert_snapshot(
            &db.pool,
            seeded.sandbox_id,
            "creating",
            "1 minute",
            Some(seeded.node_id),
        )
        .await?;
        assert!(listed(&store).await?.is_empty());
        delete_snapshot_catalog(&mut *db.pool.acquire().await?, recent).await?;

        // From the gone node, quiet past the window: dead, and finalized
        // `failed` with the flip.
        let dead = insert_snapshot(
            &db.pool,
            seeded.sandbox_id,
            "creating",
            "1 hour",
            Some(seeded.node_id),
        )
        .await?;
        let candidates = listed(&store).await?;
        assert_eq!(candidates.len(), 1);
        assert!(store.mark_lost(&candidates[0]).await?);
        let state = snapshot_store::get(&db.pool, dead)
            .await?
            .expect("snapshot row")
            .state();
        assert_eq!(state.as_str(), "failed");
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p6_rearmed_execution_refuses_the_flip() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let seeded = seed_stuck(&db.pool, true).await?;
        let store = LostStartedDbStore::new(db.pool.clone());
        let candidate = listed(&store).await?.remove(0);

        // A wake re-armed the execution after the scan.
        rearm(&db.pool, seeded.sandbox_id, 7).await?;

        assert!(!store.mark_lost(&candidate).await?);
        assert_eq!(
            sandbox_state(&db.pool, seeded.sandbox_id).await?.0,
            "started"
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p7_replacement_node_uid_refuses_the_flip() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let seeded = seed_stuck(&db.pool, true).await?;
        let store = LostStartedDbStore::new(db.pool.clone());
        let candidate = listed(&store).await?.remove(0);

        // A same-name replacement registered after the EC2 lookup.
        register_k8s_worker(&db.pool, seeded.node_id, NODE_NAME, "replacement-uid").await?;

        assert!(!store.mark_lost(&candidate).await?);

        // And a node row that reappeared refuses a deleted-row candidate.
        let deleted_row = LostCandidate {
            source_node: SourceNode::RowDeleted,
            ..candidate.clone()
        };
        assert!(!store.mark_lost(&deleted_row).await?);
        assert_eq!(
            sandbox_state(&db.pool, seeded.sandbox_id).await?.0,
            "started"
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p8_draining_source_node_is_left_to_the_drain() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let seeded = seed_stuck(&db.pool, true).await?;
        update_drain_columns(
            &db.pool,
            seeded.node_id,
            DrainColumnsUpdate {
                phase: Some("draining"),
                set_started_at: false,
                clear_started_at: false,
                terminate_decrement_capacity: None,
                drain_mode: None,
            },
        )
        .await?;
        let store = LostStartedDbStore::new(db.pool.clone());
        assert!(listed(&store).await?.is_empty());
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p10_flip_rechecks_restore_sources_and_generation() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let seeded = seed_stuck(&db.pool, true).await?;
        let store = LostStartedDbStore::new(db.pool.clone());
        let candidate = listed(&store).await?.remove(0);

        // Each source appears after the scan; the flip must still refuse.
        for (state, age, source) in [
            ("ready", "1 minute", None),
            ("creating", "1 minute", Some(seeded.node_id)),
            ("creating", "1 day", Some(NodeId::new())),
            ("creating", "1 day", None),
        ] {
            let snapshot = insert_snapshot(&db.pool, seeded.sandbox_id, state, age, source).await?;
            assert!(
                !store.mark_lost(&candidate).await?,
                "{state} snapshot aged {age} from {source:?} must refuse the flip"
            );
            delete_snapshot_catalog(&mut *db.pool.acquire().await?, snapshot).await?;
        }

        // A covering ready snapshot whose only location is orphaned can't be
        // restored, so it doesn't keep the sandbox. No writer leaves this
        // row: the admin prune detaches a live sandbox's locations only from
        // a snapshot older than its newest ready one, which would cover the
        // activity clocks too and keep the sandbox. The give-up's
        // restore-source check (`started_restore_source_absent`) still
        // handles it: a covering snapshot counts only through a live
        // location. No other test gives a covering snapshot only an orphaned
        // location.
        let (orphaned, location) =
            insert_located_snapshot(&db.pool, seeded.sandbox_id, "ready", "1 minute", None).await?;
        if !orphan_fork_copy_location(&db.pool, orphaned, location).await? {
            return Err("the location was not orphaned".into());
        }

        // An execution that tracks a pod refuses the flip and leaves the
        // scan: the pod may be live on another node.
        for pod_column in ["pod_uid", "pod_ip", "k8s_node_name"] {
            let (pod_uid, pod_ip, node) = match pod_column {
                "pod_uid" => {
                    let backfilled = backfill_missing_pod_uid(
                        &mut *db.pool.acquire().await?,
                        seeded.sandbox_id,
                        Some(7),
                        None,
                        "replacement-pod-uid",
                        None,
                    )
                    .await?;
                    if !backfilled {
                        return Err("the pod UID matched no execution".into());
                    }
                    (Some("replacement-pod-uid"), None, None)
                }
                "pod_ip" => {
                    // A recovery recorded the IP before it failed.
                    rearm(&db.pool, seeded.sandbox_id, 7).await?;
                    if !record_pod_metadata(&db.pool, seeded.sandbox_id, 7, None, Some("10.9.8.9"))
                        .await?
                    {
                        return Err("the pod IP matched no execution".into());
                    }
                    fail_recovery(&db.pool, seeded.sandbox_id, 7).await?;
                    (None, Some("10.9.8.9"), None)
                }
                _ => {
                    if !record_node_name(&db.pool, seeded.sandbox_id, "another-node").await? {
                        return Err("the node name matched no execution".into());
                    }
                    (None, None, Some("another-node"))
                }
            };
            assert!(!store.mark_lost(&candidate).await?, "{pod_column}");
            assert!(listed(&store).await?.is_empty(), "{pod_column}");
            // The pod is found absent and forgotten.
            let cleared = clear_absent_recovery_pod(
                &mut *db.pool.acquire().await?,
                seeded.sandbox_id,
                ExecutionGeneration::new(7)?,
                "recovery_failed",
                pod_uid,
                pod_ip,
                node,
            )
            .await?;
            if cleared.is_none() {
                return Err("the absent pod matched no execution".into());
            }
        }

        // A wake that replaced the execution with a new generation refuses.
        finish_active(&db.pool, seeded.sandbox_id, "recovery_failed").await?;
        insert_failed_recovery(&db.pool, seeded.sandbox_id, 8).await?;
        assert!(!store.mark_lost(&candidate).await?);

        // The rescanned candidate carries the new generation and flips.
        let rescanned = listed(&store).await?.remove(0);
        assert_eq!(rescanned.generation, 8);
        assert!(store.mark_lost(&rescanned).await?);
        assert_eq!(
            sandbox_state(&db.pool, seeded.sandbox_id).await?,
            ("failed".to_string(), None, 0)
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p11_flip_rechecks_placement_drain_and_lifecycle() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let seeded = seed_stuck(&db.pool, true).await?;
        let store = LostStartedDbStore::new(db.pool.clone());
        let candidate = listed(&store).await?.remove(0);

        // Each change lands after the scan and must refuse the flip; undoing
        // it makes the candidate flippable again. Neither the sandbox's
        // substrate nor its node's ever changes.
        let draining = |phase| DrainColumnsUpdate {
            phase,
            set_started_at: false,
            clear_started_at: false,
            terminate_decrement_capacity: None,
            drain_mode: None,
        };
        for change in ["moved to another node", "node draining", "suspending"] {
            match change {
                // Only the active node moves, as a create's placement record
                // moves it; the target node still names the source, so a flip
                // that read the target instead would not refuse.
                "moved to another node" => {
                    record_created_placement(&db.pool, seeded.sandbox_id, NodeId::new()).await?;
                }
                "node draining" => {
                    if !update_drain_columns(&db.pool, seeded.node_id, draining(Some("draining")))
                        .await?
                    {
                        return Err("the drain columns matched no node".into());
                    }
                }
                _ => relabel(&db.pool, seeded.sandbox_id, SandboxLifecycle::Suspending).await?,
            }
            assert!(!store.mark_lost(&candidate).await?, "{change}");
            match change {
                "moved to another node" => {
                    record_created_placement(&db.pool, seeded.sandbox_id, seeded.node_id).await?;
                }
                "node draining" => {
                    if !update_drain_columns(&db.pool, seeded.node_id, draining(None)).await? {
                        return Err("the drain columns matched no node".into());
                    }
                }
                _ => relabel(&db.pool, seeded.sandbox_id, SandboxLifecycle::Started).await?,
            }
        }

        assert!(store.mark_lost(&candidate).await?);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p9_only_recovery_failed_started_kubernetes_rows_are_listed() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let seeded = seed_stuck(&db.pool, false).await?;
        let store = LostStartedDbStore::new(db.pool.clone());
        assert_eq!(listed(&store).await?.len(), 1);

        // A row's substrate never changes, so only the execution's state and
        // the row's lifecycle move here.
        for column_update in ["execution running", "suspended"] {
            match column_update {
                "execution running" => {
                    // A recovery that got its execution running.
                    rearm(&db.pool, seeded.sandbox_id, 7).await?;
                    if started_recovery::complete(
                        &db.pool,
                        seeded.sandbox_id,
                        7,
                        "running",
                        "recovering",
                    )
                    .await?
                        != 1
                    {
                        return Err("the recovery completion matched no execution".into());
                    }
                }
                _ => relabel(&db.pool, seeded.sandbox_id, SandboxLifecycle::Suspended).await?,
            }
            assert!(listed(&store).await?.is_empty(), "{column_update}");
            match column_update {
                "execution running" => {
                    rearm(&db.pool, seeded.sandbox_id, 7).await?;
                    fail_recovery(&db.pool, seeded.sandbox_id, 7).await?;
                }
                _ => relabel(&db.pool, seeded.sandbox_id, SandboxLifecycle::Started).await?,
            }
        }
        assert_eq!(listed(&store).await?.len(), 1);
        Ok(())
    }
}
