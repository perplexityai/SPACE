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
//! - T13 `t13_rollbacks_are_counted_and_share_the_cap`
//! - T14 `t14_stuck_sink_calls_hit_the_deadline_and_are_not_retried`
//! - T15 `t15_skip_reasons_classify_timeouts_apart_from_errors`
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
//! - P12 `p12_durable_marker_suspend_rolls_back_and_resets_activity_clocks`
//! - P13 `p13_newer_live_snapshot_refuses_the_rollback_but_a_dead_upload_does_not`
//! - P14 `p14_marker_without_a_durable_copy_ends_lost`
//! - P15 `p15_rollback_needs_proof_the_source_node_is_gone`

use pplx_space_accounts::NodeId;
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
    mark_result: Option<LostDisposition>,
    /// The scan or the flip never returns, like a call stuck on a lock or a
    /// pooled connection.
    list_hangs: bool,
    mark_hangs: bool,
    /// How long the flip's `COMMIT` and what follows it take, after the
    /// deadline-bounded part returned.
    commit_delay: Option<Duration>,
}

struct FakeSink(StdMutex<FakeSinkState>);

impl FakeSink {
    fn new(pages: Vec<Vec<LostCandidate>>) -> Arc<Self> {
        Arc::new(Self(StdMutex::new(FakeSinkState {
            pages,
            mark_result: Some(LostDisposition::Failed),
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
    ) -> Result<Vec<LostCandidate>, sqlx::Error> {
        let hangs = {
            let mut state = self.0.lock().unwrap();
            state.list_calls.push(after);
            state.list_hangs
        };
        if hangs {
            std::future::pending::<()>().await;
        }
        let mut state = self.0.lock().unwrap();
        if state.pages.is_empty() {
            return Ok(Vec::new());
        }
        Ok(state.pages.remove(0))
    }

    async fn mark_lost(&self, candidate: &LostCandidate) -> Result<LostDisposition, sqlx::Error> {
        let (hangs, result, commit_delay) = {
            let mut state = self.0.lock().unwrap();
            state.mark_calls.push(candidate.sandbox_id);
            (state.mark_hangs, state.mark_result, state.commit_delay)
        };
        // Bounded the way the Postgres sink bounds its work before `COMMIT`.
        super::before_commit(async {
            if hangs {
                std::future::pending::<()>().await;
            }
            Ok(())
        })
        .await?;
        if let Some(delay) = commit_delay {
            tokio::time::sleep(delay).await;
        }
        result.ok_or(sqlx::Error::PoolTimedOut)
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
    refused.0.lock().unwrap().mark_result = Some(LostDisposition::Refused);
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

/// A sink call that never returns is dropped at the deadline: a stuck scan
/// skips the tick with nothing scanned, and a stuck flip counts as a skip and
/// an error for that candidate, is not retried within the tick, and the tick
/// moves on. The deadline stops at the flip's `COMMIT`: a slow commit still
/// counts as the flip it is.
#[tokio::test(start_paused = true)]
async fn t14_stuck_sink_calls_hit_the_deadline_and_are_not_retried() {
    let lookup = Arc::new(FakeLookup::default());

    let stuck_scan = FakeSink::new(vec![vec![candidate(SourceNode::RowDeleted)]]);
    stuck_scan.0.lock().unwrap().list_hangs = true;
    let report = Reconciler::new(config(), stuck_scan.clone(), lookup.clone(), presence())
        .tick()
        .await;
    assert_eq!(
        report,
        TickReport {
            scan_skipped: Some(SkipReason::Timeout),
            ..TickReport::default()
        }
    );
    assert!(stuck_scan.mark_calls().is_empty());
    assert_eq!(
        stuck_scan.0.lock().unwrap().list_calls.len(),
        1,
        "the timed-out scan isn't retried"
    );

    let stuck_flip = FakeSink::new(vec![vec![
        candidate(SourceNode::RowDeleted),
        candidate(SourceNode::RowDeleted),
    ]]);
    stuck_flip.0.lock().unwrap().mark_hangs = true;
    let report = Reconciler::new(config(), stuck_flip.clone(), lookup.clone(), presence())
        .tick()
        .await;
    assert_eq!(
        (report.scanned, report.errors, report.marked_lost),
        (2, 2, 0)
    );
    assert_eq!(report.scan_skipped, None);
    assert_eq!(
        stuck_flip.mark_calls().len(),
        2,
        "one attempt per candidate"
    );

    let slow_commit = FakeSink::new(vec![vec![candidate(SourceNode::RowDeleted)]]);
    slow_commit.0.lock().unwrap().commit_delay = Some(DB_CALL_DEADLINE * 4);
    let report = Reconciler::new(config(), slow_commit.clone(), lookup.clone(), presence())
        .tick()
        .await;
    assert_eq!((report.marked_lost, report.errors), (1, 0));
}

#[test]
fn t15_skip_reasons_classify_timeouts_apart_from_errors() {
    let deadline = sqlx::Error::Io(std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        "deadline",
    ));
    assert_eq!(SkipReason::of(&deadline), SkipReason::Timeout);
    assert_eq!(
        SkipReason::of(&sqlx::Error::PoolTimedOut),
        SkipReason::Timeout
    );
    assert_eq!(SkipReason::of(&sqlx::Error::RowNotFound), SkipReason::Error);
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
    ) -> Result<Vec<LostCandidate>, sqlx::Error> {
        *self.scans.lock().unwrap() += 1;
        std::future::pending().await
    }

    async fn mark_lost(&self, _candidate: &LostCandidate) -> Result<LostDisposition, sqlx::Error> {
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

#[tokio::test]
async fn t13_rollbacks_are_counted_and_share_the_cap() {
    let sink = FakeSink::new(vec![
        (0..3).map(|_| candidate(SourceNode::RowDeleted)).collect(),
    ]);
    sink.0.lock().unwrap().mark_result = Some(LostDisposition::RolledBack(
        pplx_space_sandbox_store::lost::LostStartedRollback {
            snapshot_timestamp: time::OffsetDateTime::UNIX_EPOCH,
            last_activity_at: None,
        },
    ));
    let lookup = Arc::new(FakeLookup::default());
    let config = ReconcilerConfig {
        max_lost_per_tick: 2,
        ..config()
    };

    let report = Reconciler::new(config, sink.clone(), lookup.clone(), presence())
        .tick()
        .await;

    assert_eq!((report.rolled_back, report.marked_lost), (2, 0));
    assert_eq!(report.rate_limited, 1);
    assert_eq!(sink.mark_calls().len(), 2);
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
    use pplx_space_durations::PositiveDuration;
    use pplx_space_execution_spec::DiskIoLimits;
    use pplx_space_node_model::{NodeRole, SubstrateKind};
    use pplx_space_node_registration_store::drain_write::{
        DrainColumnsUpdate, update_drain_columns,
    };
    use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
    use pplx_space_node_status_store::{
        EnvironmentRefsWrite, LocalBackupReportedAt, NodeStatusPublication, upsert_from_publish,
    };
    use pplx_space_sandbox_model::{ExecutionGeneration, SandboxLifecycle};
    use pplx_space_sandbox_portability::restore_retry_source_snapshot_is_current;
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
    use pplx_space_sandbox_store::restore_source::{self, SuspendRestoreSnapshot};
    use pplx_space_sandbox_store::suspend::record_committed_artifact;
    use pplx_space_sandbox_store::sweeper;
    use pplx_space_sandbox_store::wake::record_pod_node_placement;
    use pplx_space_sandbox_teardown::direct::observed_publication::{
        PublishedObservedState, write_published_observed_states,
    };
    use pplx_space_snapshot_model::{
        ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId, SnapshotKind, SnapshotState,
    };
    use pplx_space_snapshot_store as snapshot_store;
    use pplx_space_snapshot_store::disk_artifact::orphan_fork_copy_location;
    use pplx_space_snapshot_store::upload::finalize_attempt;
    use pplx_space_snapshot_store::{NewSnapshot, SnapshotArtifact, delete_snapshot_catalog};
    use pplx_space_sql_locator::sql;
    use pplx_space_test_env::TestResult;
    use sqlx::PgPool;
    use uuid::Uuid;

    use super::*;
    use crate::lifecycle_writer_test_support::{relabel, relabel_on};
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
        sqlx::query(sql!(
            "UPDATE snapshots SET timestamp = NOW() - $2::INTERVAL WHERE id = $1"
        ))
        .bind(snapshot_id)
        .bind(age)
        .execute(pool)
        .await?;
        Ok((snapshot_id, location_id))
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

        assert_eq!(
            store.mark_lost(&candidates[0]).await?,
            LostDisposition::Failed
        );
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
        assert_eq!(
            store.mark_lost(&candidates[0]).await?,
            LostDisposition::Failed
        );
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

        assert_eq!(store.mark_lost(&candidate).await?, LostDisposition::Refused);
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

        assert_eq!(store.mark_lost(&candidate).await?, LostDisposition::Refused);

        // And a node row that reappeared refuses a deleted-row candidate.
        let deleted_row = LostCandidate {
            source_node: SourceNode::RowDeleted,
            ..candidate.clone()
        };
        assert_eq!(
            store.mark_lost(&deleted_row).await?,
            LostDisposition::Refused
        );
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
            assert_eq!(
                store.mark_lost(&candidate).await?,
                LostDisposition::Refused,
                "{state} snapshot aged {age} from {source:?} must refuse the flip"
            );
            delete_snapshot_catalog(&mut *db.pool.acquire().await?, snapshot).await?;
        }

        // A covering ready snapshot whose only location is orphaned can't be
        // restored, so it doesn't keep the sandbox.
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
            assert_eq!(
                store.mark_lost(&candidate).await?,
                LostDisposition::Refused,
                "{pod_column}"
            );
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
            if !cleared {
                return Err("the absent pod matched no execution".into());
            }
        }

        // A wake that replaced the execution with a new generation refuses.
        finish_active(&db.pool, seeded.sandbox_id, "recovery_failed").await?;
        insert_failed_recovery(&db.pool, seeded.sandbox_id, 8).await?;
        assert_eq!(store.mark_lost(&candidate).await?, LostDisposition::Refused);

        // The rescanned candidate carries the new generation and flips.
        let rescanned = listed(&store).await?.remove(0);
        assert_eq!(rescanned.generation, 8);
        assert_eq!(store.mark_lost(&rescanned).await?, LostDisposition::Failed);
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
            assert_eq!(
                store.mark_lost(&candidate).await?,
                LostDisposition::Refused,
                "{change}"
            );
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

        assert_eq!(store.mark_lost(&candidate).await?, LostDisposition::Failed);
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

    /// Point the sandbox's marker at its newest snapshot, the shape a
    /// `started` row has after it woke from that suspend: the suspend records
    /// the artifact it committed, and the wake puts the row back in `started`.
    async fn mark_newest_snapshot_current(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
        let (artifact_id, artifact_kind): (Uuid, String) = sqlx::query_as(sql!(
            "SELECT local_artifact_id, artifact_kind
               FROM snapshots
              WHERE sandbox_id = $1
              ORDER BY timestamp DESC
              LIMIT 1"
        ))
        .bind(sandbox_id)
        .fetch_one(pool)
        .await?;
        let mut tx = pool.begin().await?;
        relabel_on(&mut tx, sandbox_id, SandboxLifecycle::Suspending).await?;
        if !record_committed_artifact(
            &mut *tx,
            sandbox_id,
            LocalArtifactId::from_uuid(artifact_id),
            artifact_kind.parse::<ArtifactKind>()?,
        )
        .await?
        {
            return Err("the committed artifact matched no suspending row".into());
        }
        relabel_on(&mut tx, sandbox_id, SandboxLifecycle::Started).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Publish a fresh, reachable status for `node_id`, as its node-state
    /// publication does.
    async fn publish_node_status(pool: &PgPool, node_id: NodeId) -> TestResult {
        upsert_from_publish(
            pool,
            &NodeStatusPublication {
                node_id,
                reported_window_secs: Some(60.0),
                scheduling_status: Some("ready"),
                scheduling_reason: None,
                network_slots_ready: None,
                network_pool_min_ready: None,
                network_slots_degraded: None,
                network_slots_quarantined: None,
                network_slots_total: None,
                network_slots_leased: None,
                network_pool_max_slots: None,
                node_ctl: None,
                stamps_sandbox_inventory_pruned_at: false,
                local_backup_inventory_reported_at: LocalBackupReportedAt::Preserve,
                execution_inventory_status: None,
                execution_policy: None,
                default_window_secs: 60.0,
                environment_refs: EnvironmentRefsWrite::Preserve,
            },
        )
        .await?;
        Ok(())
    }

    /// Publish `sandbox_id` as `running` from `node_id`, the node it's placed
    /// on, as a node's state publication does.
    async fn publish_running(pool: &PgPool, node_id: NodeId, sandbox_id: SandboxId) -> TestResult {
        let accepted = write_published_observed_states(
            pool,
            node_id,
            &[PublishedObservedState {
                sandbox_id,
                status: Some("running"),
                state_changed_at: None,
                template: None,
                runtime: None,
                spaced_version: None,
                runtime_version: None,
                guest_os: None,
                guest_arch: None,
                state_format_name: None,
                state_format_version: None,
                execution_metadata: None,
                pid: None,
                namespace: None,
                uptime: None,
                sandbox_owner: None,
                sandbox_user: None,
                image_hash: None,
                snapshots_enabled: false,
                pool_template: None,
                failure_reason: None,
                observed_created_at: None,
                network_tx_bytes: None,
                network_rx_bytes: None,
                disk_usage_bytes: None,
                auto_lifecycle_authority: None,
            }],
        )
        .await?;
        if accepted.len() != 1 {
            return Err("the publication was refused".into());
        }
        Ok(())
    }

    async fn rollback_state(
        pool: &PgPool,
        sandbox_id: SandboxId,
    ) -> TestResult<(String, String, Option<NodeId>, Option<NodeId>, bool)> {
        Ok(sqlx::query_as(sql!(
            "SELECT lifecycle, placement, active_node_id, target_node_id,
                    current_local_artifact_id IS NOT NULL
               FROM sandboxes
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .fetch_one(pool)
        .await?)
    }

    type Clocks = (
        Option<time::OffsetDateTime>,
        Option<time::OffsetDateTime>,
        Option<time::OffsetDateTime>,
    );

    /// `last_command_at`, `last_access_at` and `last_used_at`.
    async fn activity_clocks(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Clocks> {
        Ok(sqlx::query_as(sql!(
            "SELECT last_command_at, last_access_at, last_used_at
               FROM sandboxes WHERE id = $1"
        ))
        .bind(sandbox_id)
        .fetch_one(pool)
        .await?)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p12_durable_marker_suspend_rolls_back_and_resets_activity_clocks() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        // The stuck shape, but the stale ready snapshot is the suspend the
        // sandbox woke from: the node took an hour of activity with it, and
        // everything before that is still in object storage.
        let seeded = seed_stuck(&db.pool, true).await?;
        mark_newest_snapshot_current(&db.pool, seeded.sandbox_id).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET last_used_at = NOW() - INTERVAL '30 minutes' WHERE id = $1"
        ))
        .bind(seeded.sandbox_id)
        .execute(&db.pool)
        .await?;
        let (_, _, used_before) = activity_clocks(&db.pool, seeded.sandbox_id).await?;
        let store = LostStartedDbStore::new(db.pool.clone());

        let report = Reconciler::new(config(), store, Arc::new(FakeLookup::default()), presence())
            .tick()
            .await;

        assert_eq!((report.rolled_back, report.marked_lost), (1, 0));
        assert_eq!(
            rollback_state(&db.pool, seeded.sandbox_id).await?,
            (
                "suspended".to_string(),
                "unplaced".to_string(),
                None,
                None,
                true
            ),
            "suspended and unplaced, with the marker kept for the next restore"
        );
        let (state, active, terminated): (String, bool, bool) = sqlx::query_as(sql!(
            "SELECT state, active, terminated_at IS NOT NULL
               FROM sandbox_k8s_executions
              WHERE sandbox_id = $1 AND generation = 7"
        ))
        .bind(seeded.sandbox_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            (state.as_str(), active, terminated),
            ("suspended", false, true)
        );

        // Both activity clocks now sit at the marker snapshot; last_used_at,
        // which idle timers read, is untouched.
        let (marker_timestamp,): (time::OffsetDateTime,) = sqlx::query_as(sql!(
            "SELECT sn.timestamp
               FROM snapshots sn
               JOIN sandboxes s ON s.id = sn.sandbox_id
              WHERE s.id = $1
                AND sn.local_artifact_id = s.current_local_artifact_id"
        ))
        .bind(seeded.sandbox_id)
        .fetch_one(&db.pool)
        .await?;
        let (command, access, used_after) = activity_clocks(&db.pool, seeded.sandbox_id).await?;
        assert_eq!(command, Some(marker_timestamp));
        assert_eq!(access, Some(marker_timestamp));
        assert_eq!(used_after, used_before);

        // Re-woken from the marker, then its pod is lost before any new
        // activity lands: started recovery must find the marker as a restore
        // source instead of refusing it as stale again.
        place_on(&db.pool, seeded.sandbox_id, seeded.node_id).await?;
        relabel(&db.pool, seeded.sandbox_id, SandboxLifecycle::Started).await?;
        let absent = pplx_space_sandbox_portability::started_restore_source_absent("s", "$2");
        let query = format!("SELECT {absent} FROM sandboxes s WHERE s.id = $1");
        let (source_absent,): (bool,) = sqlx::query_as(sqlx::AssertSqlSafe(sql!(query.as_str())))
            .bind(seeded.sandbox_id)
            .bind(
                pplx_space_sandbox_store::lost::DEAD_UPLOAD_SETTLE
                    .as_secs()
                    .cast_signed(),
            )
            .fetch_one(&db.pool)
            .await?;
        assert!(
            !source_absent,
            "the marker covers the reset clocks, so started recovery restores it"
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p16_a_source_node_still_reporting_defers_both_outcomes() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        // Gone by every absence check, but the node's own status publication,
        // then its observed-state report of the sandbox, is fresh. Each defers
        // the row untouched; once both are older than the grace, the row
        // settles as before: rolled back with a marker, failed without.
        for with_marker in [false, true] {
            let seeded = seed_stuck(&db.pool, true).await?;
            if with_marker {
                mark_newest_snapshot_current(&db.pool, seeded.sandbox_id).await?;
            }
            publish_node_status(&db.pool, seeded.node_id).await?;
            let tick = || {
                let store = LostStartedDbStore::new(db.pool.clone());
                Reconciler::new(config(), store, Arc::new(FakeLookup::default()), presence())
            };

            let report = tick().tick().await;
            assert_eq!(
                (
                    report.source_reporting,
                    report.rolled_back,
                    report.marked_lost
                ),
                (1, 0, 0)
            );
            assert_eq!(
                sandbox_state(&db.pool, seeded.sandbox_id).await?,
                ("started".to_string(), Some(seeded.node_id), 1),
                "a fresh node status leaves the row untouched"
            );

            sqlx::query(sql!(
                "UPDATE node_status_snapshots SET observed_at = NOW() - INTERVAL '601 seconds'
                  WHERE node_id = $1"
            ))
            .bind(seeded.node_id)
            .execute(&db.pool)
            .await?;
            publish_running(&db.pool, seeded.node_id, seeded.sandbox_id).await?;
            let report = tick().tick().await;
            assert_eq!(
                (
                    report.source_reporting,
                    report.rolled_back,
                    report.marked_lost
                ),
                (1, 0, 0)
            );
            assert_eq!(
                sandbox_state(&db.pool, seeded.sandbox_id).await?,
                ("started".to_string(), Some(seeded.node_id), 1),
                "a fresh observed state leaves the row untouched"
            );

            sqlx::query(sql!(
                "UPDATE sandbox_observed_states SET observed_at = NOW() - INTERVAL '601 seconds'
                  WHERE sandbox_id = $1"
            ))
            .bind(seeded.sandbox_id)
            .execute(&db.pool)
            .await?;
            let report = tick().tick().await;
            let settled = sandbox_state(&db.pool, seeded.sandbox_id).await?;
            if with_marker {
                assert_eq!((report.rolled_back, report.marked_lost), (1, 0));
                assert_eq!(settled, ("suspended".to_string(), None, 0));
            } else {
                assert_eq!((report.rolled_back, report.marked_lost), (0, 1));
                assert_eq!(settled, ("failed".to_string(), None, 0));
            }
            assert_eq!(report.source_reporting, 0);
        }
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p15_rollback_needs_proof_the_source_node_is_gone() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        // A row the rollback would accept, on a node the lookup reports live,
        // then on one whose lookup fails: neither is proof the node's newer
        // local state is gone, so neither may roll back.
        let seeded = seed_stuck(&db.pool, true).await?;
        mark_newest_snapshot_current(&db.pool, seeded.sandbox_id).await?;
        for lookup in [
            FakeLookup::default().live(NODE_NAME),
            FakeLookup::default().with(NODE_NAME, Err("throttled".to_string())),
        ] {
            let store = LostStartedDbStore::new(db.pool.clone());
            let report = Reconciler::new(config(), store, Arc::new(lookup), presence())
                .tick()
                .await;

            assert_eq!((report.rolled_back, report.marked_lost), (0, 0));
            assert_eq!(
                sandbox_state(&db.pool, seeded.sandbox_id).await?,
                ("started".to_string(), Some(seeded.node_id), 1),
                "an unproven node loss leaves the sandbox started and retryable"
            );
        }
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p13_newer_live_snapshot_refuses_the_rollback_but_a_dead_upload_does_not() -> TestResult
    {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };

        // A dead upload from the gone node, quiet past the settle window and
        // newer than the marker, is failed first and doesn't block.
        let dead_upload = seed_stuck(&db.pool, true).await?;
        mark_newest_snapshot_current(&db.pool, dead_upload.sandbox_id).await?;
        insert_snapshot(
            &db.pool,
            dead_upload.sandbox_id,
            "creating",
            "90 minutes",
            Some(dead_upload.node_id),
        )
        .await?;
        // An upload that had already failed before the loss, with a storage
        // location, and a failed row older than the marker.
        let (_, earlier_failure_location) = insert_located_snapshot(
            &db.pool,
            dead_upload.sandbox_id,
            "failed",
            "100 minutes",
            None,
        )
        .await?;
        let older_failure =
            insert_snapshot(&db.pool, dead_upload.sandbox_id, "failed", "3 hours", None).await?;
        let store = LostStartedDbStore::new(db.pool.clone());
        let candidate = listed(&store)
            .await?
            .into_iter()
            .find(|candidate| candidate.sandbox_id == dead_upload.sandbox_id)
            .expect("the dead upload doesn't hide the candidate");
        assert!(matches!(
            store.mark_lost(&candidate).await?,
            LostDisposition::RolledBack(_)
        ));

        // The rollback keeps both newer `failed` rows, the dead upload it
        // failed and the earlier failure with its location, so their public
        // ids still read with their failure.
        let (newer_failed, older_kept): (i64, bool) = sqlx::query_as(sql!(
            "SELECT COUNT(*) FILTER (WHERE sn.timestamp > NOW() - INTERVAL '2 hours'
                                       AND sn.state = 'failed'),
                    BOOL_OR(sn.id = $2)
               FROM snapshots sn
              WHERE sn.sandbox_id = $1"
        ))
        .bind(dead_upload.sandbox_id)
        .bind(older_failure)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(newer_failed, 2, "the newer failed rows stay");
        assert!(older_kept, "a failed row older than the marker stays");
        let attached: bool = sqlx::query_scalar(sql!(
            "SELECT snapshot_id IS NOT NULL AND orphaned_at IS NULL
               FROM snapshot_storage_locations
              WHERE id = $1"
        ))
        .bind(earlier_failure_location)
        .fetch_one(&db.pool)
        .await?;
        assert!(attached, "the failed row keeps its location");

        // Before the wake's claim, the suspended selector picks the marker by
        // identity, past both.
        let marker_uri: Option<String> = Some(
            sqlx::query_scalar(sql!(
                "SELECT l.storage_connection_string
                   FROM sandboxes s
                   JOIN snapshots sn
                     ON sn.sandbox_id = s.id
                    AND sn.local_artifact_id = s.current_local_artifact_id
                   JOIN snapshot_storage_locations l ON l.snapshot_id = sn.id
                  WHERE s.id = $1"
            ))
            .bind(dead_upload.sandbox_id)
            .fetch_one(&db.pool)
            .await?,
        );
        let selected = |snapshot| {
            restore_source::suspend_restore_storage_uri(&db.pool, dead_upload.sandbox_id, snapshot)
        };
        assert_eq!(
            selected(SuspendRestoreSnapshot::PlacementFresh).await?,
            marker_uri,
            "the suspended selector picks the marker"
        );

        // The wake claims the row `restoring` and re-reads it, so its first
        // restore, like the retry of an interrupted one, selects through the
        // restoring retry selector, which accepts the marker past both
        // `failed` rows too.
        relabel(
            &db.pool,
            dead_upload.sandbox_id,
            SandboxLifecycle::Restoring,
        )
        .await?;
        assert_eq!(
            selected(SuspendRestoreSnapshot::RestoreRetrySource).await?,
            marker_uri,
            "the first restore and its retry select the marker"
        );
        let current = restore_retry_source_snapshot_is_current("s", "sn");
        let retry_accepts_marker: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (
                 SELECT 1
                   FROM sandboxes s
                   JOIN snapshots sn ON sn.sandbox_id = s.id
                  WHERE s.id = $1
                    AND sn.state = 'ready'
                    AND sn.local_artifact_id = s.current_local_artifact_id
                    AND {current}
             )"
        )))
        .bind(dead_upload.sandbox_id)
        .fetch_one(&db.pool)
        .await?;
        assert!(
            retry_accepts_marker,
            "the restoring retry's source check accepts the marker"
        );
        // Aged, the sweeper never fails it as unrestorable, and lists it for
        // the revert to `suspended` with a source.
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET lifecycle_changed_at = NOW() - INTERVAL '30 minutes',
                    placement_changed_at = NOW() - INTERVAL '30 minutes'
              WHERE id = $1"
        ))
        .bind(dead_upload.sandbox_id)
        .execute(&db.pool)
        .await?;
        let age = PositiveDuration::new_panic(std::time::Duration::from_secs(60));
        let unrestorable = sweeper::list_unrestorable_restoring(&db.pool, "k8s", age, 1000).await?;
        assert!(
            unrestorable
                .iter()
                .all(|row| row.id != dead_upload.sandbox_id),
            "the unrestorable sweep doesn't select it"
        );
        let aged = sweeper::list_aged_transient(
            &db.pool,
            "k8s",
            SandboxLifecycle::Restoring,
            age,
            1000,
            None,
        )
        .await?;
        assert!(
            aged.iter()
                .any(|row| row.id == dead_upload.sandbox_id && row.ready_snapshot),
            "the aged restoring revert selects it with a source"
        );

        // A newer `creating` row of another artifact from before the claim
        // still defers the retry, as before.
        let newer = insert_snapshot(
            &db.pool,
            dead_upload.sandbox_id,
            "creating",
            "80 minutes",
            None,
        )
        .await?;
        assert_eq!(
            selected(SuspendRestoreSnapshot::RestoreRetrySource).await?,
            None,
            "a newer creating row defers the retry"
        );
        // Once it is `ready` the retry selects it, not the marker, as before.
        if finalize_attempt(&db.pool, newer, SnapshotState::Ready, None, None)
            .await?
            .is_none()
        {
            return Err("the newer upload matched no creating row".into());
        }
        assert_eq!(
            selected(SuspendRestoreSnapshot::RestoreRetrySource).await?,
            Some(format!("s3://bucket/snapshot-{newer}?region=us-east-1")),
            "a newer ready row supersedes the marker"
        );

        // A newer ready snapshot that still predates the activity names
        // bytes newer than the marker; the rollback must not skip over them,
        // so the give-up falls back to failing the sandbox.
        let newer_ready = seed_stuck(&db.pool, false).await?;
        mark_newest_snapshot_current(&db.pool, newer_ready.sandbox_id).await?;
        insert_snapshot(
            &db.pool,
            newer_ready.sandbox_id,
            "ready",
            "90 minutes",
            None,
        )
        .await?;
        let candidate = listed(&store)
            .await?
            .into_iter()
            .find(|candidate| candidate.sandbox_id == newer_ready.sandbox_id)
            .expect("listed");
        assert_eq!(store.mark_lost(&candidate).await?, LostDisposition::Failed);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p14_marker_without_a_durable_copy_ends_lost() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let seeded = seed_stuck(&db.pool, false).await?;
        mark_newest_snapshot_current(&db.pool, seeded.sandbox_id).await?;
        let locations: Vec<(Uuid, Uuid)> = sqlx::query_as(sql!(
            "SELECT l.snapshot_id, l.id
               FROM snapshot_storage_locations l
               JOIN snapshots sn ON sn.id = l.snapshot_id
              WHERE sn.sandbox_id = $1"
        ))
        .bind(seeded.sandbox_id)
        .fetch_all(&db.pool)
        .await?;
        for (snapshot_id, location_id) in locations {
            if !orphan_fork_copy_location(&db.pool, SnapshotId::from_uuid(snapshot_id), location_id)
                .await?
            {
                return Err("the location was not orphaned".into());
            }
        }
        let store = LostStartedDbStore::new(db.pool.clone());
        let candidate = listed(&store).await?.remove(0);

        assert_eq!(store.mark_lost(&candidate).await?, LostDisposition::Failed);
        assert_eq!(
            sandbox_state(&db.pool, seeded.sandbox_id).await?,
            ("failed".to_string(), None, 0)
        );
        Ok(())
    }
}
