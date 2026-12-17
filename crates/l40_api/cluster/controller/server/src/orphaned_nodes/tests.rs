//! # Test matrix
//!
//! Every behavior the reconciler exhibits maps to one test below.
//!
//! ## C — `ReconcilerConfig` + env parsing
//! - `c1_defaults_when_env_unset`
//! - `c2_each_env_var_overrides_default`
//! - `c3_invalid_env_values_fall_back_to_defaults`
//!
//! ## R — `run()` loop lifecycle
//! - `r1_disabled_returns_on_shutdown_without_ticking`
//!
//! ## T — Tick behavior
//! - `t1_empty_candidate_list_is_noop`
//! - `t2_gone_verdict_deletes_row`
//! - `t3_live_verdict_skips_row`
//! - `t4_unknown_state_treated_as_live_via_lookup_impl`
//! - `t5_lookup_error_skips_row_without_failing_tick`
//! - `t6_delete_returns_false_is_drift_skip`
//! - `t7_delete_error_recorded_but_other_rows_still_processed`
//! - `t8_max_per_tick_caps_deletes`
//! - `t9_passes_observed_uid_through_to_delete`
//!
//! ## P — Postgres-backed store
//! - `placement_gate_blocks_on_each_pinning_column_independently`
//! - `direct_nodes_are_neither_candidates_nor_deleted`

use pplx_space_accounts::{NodeId, OrgId, UserId};

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::reconcile_queue_gc::detector::DIRECT_NODE_LOOKUP_TIMEOUT;
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_k8s_node_id::Ec2InstanceId;
use pplx_space_node_model::{NodeRole, SubstrateKind};
use pplx_space_node_registration_store::direct::{
    admin_node,
    registry::{RegistryNodeWrite, register_node},
};
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::create::{finalize_created, record_created_placement};
use pplx_space_sandbox_store::ingest::{
    SuspendedFinalizationCandidate, finalize_suspended, mark_published_failed,
};
use pplx_space_sandbox_store::{SandboxCreate, SandboxMetadata, insert_pooled, insert_unplaced};
use pplx_space_test_env::TestResult;

use super::*;

// -----------------------------------------------------------------
// Fakes
// -----------------------------------------------------------------

#[derive(Default)]
struct FakeSink {
    candidates: Mutex<Vec<OrphanCandidate>>,
    pinned_candidates: Mutex<Vec<PinnedOrphanCandidate>>,
    pinned_list_cursors: Mutex<Vec<Option<NodeId>>>,
    /// (node_id, expected_uid) recorded for every call.
    delete_calls: Mutex<Vec<(NodeId, Option<String>)>>,
    drain_calls: Mutex<Vec<(NodeId, Option<String>, String)>>,
    drain_write_attempts: Mutex<usize>,
    cancel_on_drain_write: Mutex<Option<CancellationToken>>,
    /// node_ids whose conditional DELETE should return `Ok(false)`.
    refuse_delete: Mutex<Vec<NodeId>>,
    /// node_ids whose DELETE should return an `sqlx` error.
    fail_delete: Mutex<Vec<NodeId>>,
}

impl FakeSink {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn set_candidates(&self, rows: Vec<OrphanCandidate>) {
        *self.candidates.lock().unwrap() = rows;
    }

    fn set_pinned_candidates(&self, rows: Vec<PinnedOrphanCandidate>) {
        *self.pinned_candidates.lock().unwrap() = rows;
    }

    fn refuse(&self, node_id: NodeId) {
        self.refuse_delete.lock().unwrap().push(node_id);
    }

    fn fail(&self, node_id: NodeId) {
        self.fail_delete.lock().unwrap().push(node_id);
    }

    fn delete_calls(&self) -> Vec<(NodeId, Option<String>)> {
        self.delete_calls.lock().unwrap().clone()
    }

    fn drain_calls(&self) -> Vec<(NodeId, Option<String>, String)> {
        self.drain_calls.lock().unwrap().clone()
    }

    fn take_drain_calls(&self) -> Vec<(NodeId, Option<String>, String)> {
        std::mem::take(&mut *self.drain_calls.lock().unwrap())
    }
}

impl OrphanedNodesSink for Arc<FakeSink> {
    async fn list_candidates(
        &self,
        limit: i64,
        after: Option<NodeId>,
    ) -> Result<Vec<OrphanCandidate>, DbError> {
        let all = self.candidates.lock().unwrap().clone();
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        Ok(all
            .into_iter()
            .filter(|c| after.map(|a| c.node_id > a).unwrap_or(true))
            .take(limit)
            .collect())
    }

    async fn delete_node_if_orphan(
        &self,
        node_id: NodeId,
        expected_uid: Option<String>,
    ) -> Result<bool, DbError> {
        self.delete_calls
            .lock()
            .unwrap()
            .push((node_id, expected_uid.clone()));
        if self.fail_delete.lock().unwrap().contains(&node_id) {
            return Err(DbError::from(sqlx::Error::PoolClosed));
        }
        if self.refuse_delete.lock().unwrap().contains(&node_id) {
            return Ok(false);
        }
        Ok(true)
    }

    async fn list_pinned_candidates(
        &self,
        limit: i64,
        after: Option<NodeId>,
        live_k8s_node_names: &[String],
    ) -> Result<Vec<PinnedOrphanCandidate>, DbError> {
        self.pinned_list_cursors.lock().unwrap().push(after);
        let live_set: HashSet<&str> = live_k8s_node_names.iter().map(String::as_str).collect();
        let all = self.pinned_candidates.lock().unwrap().clone();
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        Ok(all
            .into_iter()
            .filter(|c| !live_set.contains(c.k8s_node_name.as_str()))
            .filter(|c| after.is_none_or(|a| c.node_id > a))
            .take(limit)
            .collect())
    }

    async fn start_forced_drain_if_gone(
        &self,
        node_id: NodeId,
        expected_uid: Option<String>,
        expected_instance_id: String,
    ) -> Result<bool, DbError> {
        *self.drain_write_attempts.lock().unwrap() += 1;
        let cancel = self.cancel_on_drain_write.lock().unwrap().take();
        if let Some(token) = cancel {
            token.cancel();
            std::future::pending::<()>().await;
        }
        self.drain_calls
            .lock()
            .unwrap()
            .push((node_id, expected_uid, expected_instance_id));
        Ok(true)
    }
}

#[derive(Default)]
struct FakeLookup {
    verdicts: Mutex<HashMap<String, Result<InstanceLookupOutcome, String>>>,
    dns_calls: Mutex<Vec<String>>,
    id_verdicts: Mutex<HashMap<String, Result<InstanceIdVerdict, String>>>,
    id_calls: Mutex<Vec<String>>,
}

impl FakeLookup {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn set_gone(&self, dns: &str) {
        self.verdicts
            .lock()
            .unwrap()
            .insert(dns.to_string(), Ok(InstanceLookupOutcome::Gone));
    }

    fn set_live(&self, dns: &str, instance_id: &str, state: &str) {
        self.verdicts.lock().unwrap().insert(
            dns.to_string(),
            Ok(InstanceLookupOutcome::Live {
                instance_id: instance_id.to_string(),
                state: state.to_string(),
            }),
        );
    }

    fn set_error(&self, dns: &str, msg: &str) {
        self.verdicts
            .lock()
            .unwrap()
            .insert(dns.to_string(), Err(msg.to_string()));
    }

    fn set_id_verdict(&self, instance_id: &str, verdict: Result<InstanceIdVerdict, &str>) {
        self.id_verdicts
            .lock()
            .unwrap()
            .insert(instance_id.to_string(), verdict.map_err(str::to_string));
    }

    fn dns_calls(&self) -> Vec<String> {
        self.dns_calls.lock().unwrap().clone()
    }

    fn id_calls(&self) -> Vec<String> {
        self.id_calls.lock().unwrap().clone()
    }
}

impl InstanceLookup for Arc<FakeLookup> {
    async fn lookup_by_private_dns(
        &self,
        private_dns_name: String,
    ) -> Result<InstanceLookupOutcome, InstanceLookupError> {
        self.dns_calls
            .lock()
            .unwrap()
            .push(private_dns_name.clone());
        match self
            .verdicts
            .lock()
            .unwrap()
            .get(&private_dns_name)
            .cloned()
        {
            Some(Ok(outcome)) => Ok(outcome),
            Some(Err(msg)) => Err(InstanceLookupError::Backend(msg)),
            None => Ok(InstanceLookupOutcome::Gone),
        }
    }

    async fn lookup_by_instance_id(
        &self,
        instance_id: String,
    ) -> Result<InstanceIdVerdict, InstanceLookupError> {
        self.id_calls.lock().unwrap().push(instance_id.clone());
        match self.id_verdicts.lock().unwrap().get(&instance_id).cloned() {
            Some(Ok(verdict)) => Ok(verdict),
            Some(Err(msg)) => Err(InstanceLookupError::Backend(msg)),
            None => Ok(InstanceIdVerdict::Gone),
        }
    }
}

fn candidate(node_id: NodeId, dns: &str, uid: Option<&str>) -> OrphanCandidate {
    OrphanCandidate {
        node_id,
        k8s_node_name: dns.to_string(),
        k8s_node_uid: uid.map(str::to_string),
    }
}

fn config(max_per_tick: u32) -> ReconcilerConfig {
    ReconcilerConfig {
        enabled: true,
        tick: Duration::from_secs(60),
        max_per_tick,
        ..ReconcilerConfig::default()
    }
}

impl<S: OrphanedNodesSink, L: InstanceLookup> Reconciler<S, L, Arc<FakePresence>> {
    fn new(config: ReconcilerConfig, sink: S, lookup: L) -> Self {
        Self::new_with_presence(
            config,
            sink,
            lookup,
            FakePresence::warm_with(&["ip-cluster-live"]),
        )
    }
}

// -----------------------------------------------------------------
// C — config
// -----------------------------------------------------------------

#[test]
fn c1_defaults_when_env_unset() {
    let env = pplx_space_test_env::TestEnv::default();
    let c = ReconcilerConfig::from_environment(&env);
    assert!(!c.enabled);
    assert!(!c.forced_drain_enabled);
    assert_eq!(c.tick, DEFAULT_TICK);
    assert_eq!(c.max_per_tick, DEFAULT_MAX_PER_TICK);
}

#[test]
fn c2_enabled_env_var_overrides_default() {
    let mut env = pplx_space_test_env::TestEnv::default();
    env.set("SPACE_ORPHANED_NODES_ENABLED", "true");
    let c = ReconcilerConfig::from_environment(&env);
    assert!(c.enabled);
    assert!(!c.forced_drain_enabled);
    assert_eq!(c.tick, DEFAULT_TICK);
    assert_eq!(c.max_per_tick, DEFAULT_MAX_PER_TICK);
    env.set(FORCED_DRAIN_ENABLED_ENV, "true");
    assert!(ReconcilerConfig::from_environment(&env).forced_drain_enabled);
}

// -----------------------------------------------------------------
// R — run loop
// -----------------------------------------------------------------

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn r1_disabled_returns_on_shutdown_without_ticking() {
    let sink = FakeSink::new();
    let lookup = FakeLookup::new();
    // Seed a gone-node candidate and let virtual tick intervals elapse
    // before cancelling, so the emptiness assert below is falsifiable: a
    // regressed disabled gate would tick and delete inside this window.
    let node = NodeId::new();
    sink.set_candidates(vec![candidate(node, "ip-10-0-0-1", Some("uid-1"))]);
    let token = CancellationToken::new();
    let disabled = ReconcilerConfig {
        enabled: false,
        tick: Duration::from_secs(60),
        max_per_tick: DEFAULT_MAX_PER_TICK,
        ..ReconcilerConfig::default()
    };
    let token_for_cancel = token.clone();
    let sink_for_run = sink.clone();
    let lookup_for_run = lookup.clone();
    let handle = tokio::spawn(async move {
        run(
            disabled,
            sink_for_run,
            lookup_for_run,
            FakePresence::warm_with(&["ip-cluster-live"]),
            token,
        )
        .await;
    });
    tokio::time::sleep(Duration::from_secs(300)).await;
    token_for_cancel.cancel();
    handle.await.unwrap();
    assert!(
        sink.delete_calls().is_empty(),
        "disabled reconciler must never call list_candidates/delete_node_if_orphan"
    );
}

// -----------------------------------------------------------------
// T — tick behavior
// -----------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn t1_empty_candidate_list_is_noop() {
    let sink = FakeSink::new();
    let lookup = FakeLookup::new();
    let mut reconciler = Reconciler::new(config(10), sink.clone(), lookup);
    let report = reconciler.tick().await;
    assert_eq!(report, TickReport::default());
    assert!(sink.delete_calls().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn t2_gone_verdict_deletes_row() {
    let node = NodeId::new();
    let sink = FakeSink::new();
    sink.set_candidates(vec![candidate(node, "ip-10-0-0-1", Some("uid-1"))]);
    let lookup = FakeLookup::new();
    lookup.set_gone("ip-10-0-0-1");
    let mut reconciler = Reconciler::new(config(10), sink.clone(), lookup);
    let report = reconciler.tick().await;
    assert_eq!(report.deleted, 1);
    assert_eq!(report.skipped_live, 0);
    assert_eq!(sink.delete_calls(), vec![(node, Some("uid-1".to_string()))]);
}

#[tokio::test(flavor = "current_thread")]
async fn t3_live_verdict_skips_row() {
    let node = NodeId::new();
    let sink = FakeSink::new();
    sink.set_candidates(vec![candidate(node, "ip-10-0-0-1", Some("uid-1"))]);
    let lookup = FakeLookup::new();
    lookup.set_live("ip-10-0-0-1", "i-live", "running");
    let mut reconciler = Reconciler::new(config(10), sink.clone(), lookup);
    let report = reconciler.tick().await;
    assert_eq!(report.deleted, 0);
    assert_eq!(report.skipped_live, 1);
    assert!(sink.delete_calls().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn t4_unknown_state_treated_as_live_via_lookup_impl() {
    // The lookup impl is the source of truth on what counts as "live";
    // the reconciler treats anything Live as a skip. The Ec2InstanceLookup
    // unit tests in aws.rs verify that an unknown EC2 state classifies as
    // Live — this test just confirms the reconciler honors that.
    let node = NodeId::new();
    let sink = FakeSink::new();
    sink.set_candidates(vec![candidate(node, "ip-10-0-0-1", Some("uid-1"))]);
    let lookup = FakeLookup::new();
    lookup.set_live("ip-10-0-0-1", "i-unknown", "future-mystery-state");
    let mut reconciler = Reconciler::new(config(10), sink.clone(), lookup);
    let report = reconciler.tick().await;
    assert_eq!(report.deleted, 0);
    assert_eq!(report.skipped_live, 1);
}

#[tokio::test(flavor = "current_thread")]
async fn t5_lookup_error_skips_row_without_failing_tick() {
    let node_a = NodeId::new();
    let node_b = NodeId::new();
    let sink = FakeSink::new();
    sink.set_candidates(vec![
        candidate(node_a, "ip-10-0-0-1", Some("uid-a")),
        candidate(node_b, "ip-10-0-0-2", Some("uid-b")),
    ]);
    let lookup = FakeLookup::new();
    lookup.set_error("ip-10-0-0-1", "throttled");
    lookup.set_gone("ip-10-0-0-2");
    let mut reconciler = Reconciler::new(config(10), sink.clone(), lookup);
    let report = reconciler.tick().await;
    assert_eq!(report.lookup_errors, 1);
    assert_eq!(report.deleted, 1);
    assert_eq!(
        sink.delete_calls(),
        vec![(node_b, Some("uid-b".to_string()))]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn t6_delete_returns_false_is_drift_skip() {
    let node = NodeId::new();
    let sink = FakeSink::new();
    sink.set_candidates(vec![candidate(node, "ip-10-0-0-1", Some("uid-1"))]);
    sink.refuse(node);
    let lookup = FakeLookup::new();
    lookup.set_gone("ip-10-0-0-1");
    let mut reconciler = Reconciler::new(config(10), sink.clone(), lookup);
    let report = reconciler.tick().await;
    assert_eq!(report.deleted, 0);
    assert_eq!(report.skipped_drift, 1);
}

#[tokio::test(flavor = "current_thread")]
async fn t7_delete_error_recorded_but_other_rows_still_processed() {
    let node_a = NodeId::new();
    let node_b = NodeId::new();
    let sink = FakeSink::new();
    sink.set_candidates(vec![
        candidate(node_a, "ip-10-0-0-1", Some("uid-a")),
        candidate(node_b, "ip-10-0-0-2", Some("uid-b")),
    ]);
    sink.fail(node_a);
    let lookup = FakeLookup::new();
    lookup.set_gone("ip-10-0-0-1");
    lookup.set_gone("ip-10-0-0-2");
    let mut reconciler = Reconciler::new(config(10), sink.clone(), lookup);
    let report = reconciler.tick().await;
    assert_eq!(report.deleted, 1);
    assert_eq!(report.delete_errors, 1);
}

#[tokio::test(flavor = "current_thread")]
async fn t8_max_per_tick_caps_deletes() {
    let n1 = NodeId::new();
    let n2 = NodeId::new();
    let n3 = NodeId::new();
    let sink = FakeSink::new();
    sink.set_candidates(vec![
        candidate(n1, "ip-a", None),
        candidate(n2, "ip-b", None),
        candidate(n3, "ip-c", None),
    ]);
    let lookup = FakeLookup::new();
    lookup.set_gone("ip-a");
    lookup.set_gone("ip-b");
    lookup.set_gone("ip-c");
    let mut reconciler = Reconciler::new(config(2), sink.clone(), lookup);
    let report = reconciler.tick().await;
    assert_eq!(report.deleted, 2);
    assert_eq!(report.rate_limited, 1);
}

#[tokio::test(flavor = "current_thread")]
async fn t9_passes_observed_uid_through_to_delete() {
    let node = NodeId::new();
    let sink = FakeSink::new();
    sink.set_candidates(vec![candidate(node, "ip-10-0-0-1", Some("uid-observed"))]);
    let lookup = FakeLookup::new();
    lookup.set_gone("ip-10-0-0-1");
    let mut reconciler = Reconciler::new(config(10), sink.clone(), lookup);
    let _ = reconciler.tick().await;
    assert_eq!(
        sink.delete_calls(),
        vec![(node, Some("uid-observed".to_string()))],
    );
}

/// Regression for the codex-flagged starvation case: if every tick scans
/// the same prefix from the front of the ascending-`id` order, a fully-live
/// prefix permanently blocks later orphan candidates. The cursor must
/// advance even when no row was deleted, so subsequent ticks see new rows.
#[tokio::test(flavor = "current_thread")]
async fn t10_cursor_advances_past_live_rows_to_reach_later_orphans() {
    // Two live rows up front; one orphan after them. With `max_per_tick=1`
    // and `limit = 2 * max_per_tick = 2`, the first tick scans the two
    // live rows. Without a cursor, the second tick would see the same two
    // rows again and never reach the orphan. With the cursor, the second
    // tick scans rows > live_b and finds the orphan.
    let live_a = NodeId::new();
    let live_b = NodeId::new();
    let orphan = NodeId::new();
    assert!(
        live_a < live_b && live_b < orphan,
        "UUIDv7 ordering invariant"
    );

    let sink = FakeSink::new();
    sink.set_candidates(vec![
        candidate(live_a, "ip-live-a", None),
        candidate(live_b, "ip-live-b", None),
        candidate(orphan, "ip-orphan", None),
    ]);
    let lookup = FakeLookup::new();
    lookup.set_live("ip-live-a", "i-a", "running");
    lookup.set_live("ip-live-b", "i-b", "running");
    lookup.set_gone("ip-orphan");

    let mut reconciler = Reconciler::new(config(1), sink.clone(), lookup);

    let r1 = reconciler.tick().await;
    assert_eq!(r1.deleted, 0);
    assert_eq!(r1.skipped_live, 2);
    assert!(sink.delete_calls().is_empty());

    let r2 = reconciler.tick().await;
    assert_eq!(r2.deleted, 1);
    assert_eq!(sink.delete_calls(), vec![(orphan, None)]);
}

/// Companion to t10: when a tick consumes a non-full page, the cursor
/// resets to `None` so the next tick starts a fresh sweep from the
/// beginning. Otherwise newly-created orphan rows would be ignored
/// forever (the cursor would sit at the end of the table).
#[tokio::test(flavor = "current_thread")]
async fn t11_cursor_wraps_to_start_after_a_short_page() {
    let n1 = NodeId::new();
    let sink = FakeSink::new();
    sink.set_candidates(vec![candidate(n1, "ip-1", None)]);
    let lookup = FakeLookup::new();
    lookup.set_gone("ip-1");
    let mut reconciler = Reconciler::new(config(10), sink.clone(), lookup);
    let _ = reconciler.tick().await;
    // A new orphan appears at the front of the candidate set after the
    // first tick — the cursor must have wrapped to `None`, otherwise the
    // second tick filters this row out via `n.id > scan_after`.
    let n_new = NodeId::new();
    assert!(n_new > n1, "UUIDv7 monotonicity");
    sink.set_candidates(vec![candidate(n_new, "ip-new", None)]);
    let _ = reconciler.tick().await;
    assert_eq!(
        sink.delete_calls()
            .into_iter()
            .map(|(id, _)| id)
            .collect::<Vec<_>>(),
        vec![n1, n_new],
    );
}

/// Postgres-backed pin of the live-placement gate's two halves. Each probe
/// (active_node_id, target_node_id) must independently block candidacy and
/// deletion: a broken or dropped target probe would pass any test that only
/// seeds active-pinned rows, and target-only pinning is the real at-rest
/// case (suspended sandbox, active NULL, artifacts on the node's disk).
#[tokio::test(flavor = "current_thread")]
async fn placement_gate_blocks_on_each_pinning_column_independently() -> TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let active_pinned = NodeId::new();
    let target_pinned = NodeId::new();
    let terminal_pinned = NodeId::new();
    for (node_id, name) in [
        (active_pinned, "orphan-active"),
        (target_pinned, "orphan-target"),
        (terminal_pinned, "orphan-terminal"),
    ] {
        register_kubernetes_worker(&db.pool, node_id, name).await?;
    }
    // active-pinned: running sandbox on the node.
    start_sandbox_on(&db.pool, active_pinned).await?;
    // target-pinned: suspended sandbox at rest on the node, active NULL.
    let suspended = start_sandbox_on(&db.pool, target_pinned).await?;
    let mut conn = db.pool.acquire().await?;
    let finalized = finalize_suspended(
        &mut *conn,
        &[SuspendedFinalizationCandidate {
            sandbox_id: suspended,
            clear_marker: false,
            published_artifact: None,
            published_execution_identity: None,
        }],
    )
    .await?;
    drop(conn);
    if finalized != [(suspended, false)] {
        return Err(format!("the suspend finalized {finalized:?}, not {suspended}").into());
    }
    // terminal-pinned: rows exist but every one is terminal.
    fail_pooled_sandbox_on(&db.pool, terminal_pinned).await?;

    let store = NodeDbStore::new(db.pool.clone());
    let candidates = store.list_candidates(100, None).await?;
    let ids: Vec<NodeId> = candidates.iter().map(|c| c.node_id).collect();

    assert!(
        !ids.contains(&active_pinned),
        "active-pinned node must not be an orphan candidate"
    );
    assert!(
        !ids.contains(&target_pinned),
        "target-only-pinned node must not be an orphan candidate"
    );
    assert!(
        ids.contains(&terminal_pinned),
        "node with only terminal pinned rows is a candidate"
    );

    assert!(
        !store
            .delete_node_if_orphan(target_pinned, Some(node_uid(target_pinned)))
            .await?,
        "delete re-check must refuse a target-only-pinned node"
    );
    assert!(
        !store
            .delete_node_if_orphan(active_pinned, Some(node_uid(active_pinned)))
            .await?,
        "delete re-check must refuse an active-pinned node"
    );
    Ok(())
}

/// A direct worker of `managed_by`, at `10.0.0.1`, in the default state.
async fn register_worker(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    managed_by: SubstrateKind,
) -> TestResult {
    register_node(
        pool,
        node_id,
        &RegistryNodeWrite {
            address: Some("10.0.0.1"),
            role: NodeRole::Worker,
            managed_by,
            state: None,
            stamp_heartbeat: false,
        },
    )
    .await?;
    Ok(())
}

/// The Kubernetes Node UID [`register_kubernetes_worker`] registers.
fn node_uid(node_id: NodeId) -> String {
    format!("uid-{node_id}")
}

/// A Kubernetes worker registered as its Node `name` under [`node_uid`].
async fn register_kubernetes_worker(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    name: &str,
) -> TestResult {
    let mut tx = pool.begin().await?;
    register_k8s_node(
        &mut *tx,
        K8sNodeRegistration {
            node_id,
            name,
            uid: &node_uid(node_id),
            role: NodeRole::Worker,
            address: Some("10.0.0.1"),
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

/// The create input of a Kubernetes sandbox.
fn sandbox_create<'a>(
    sandbox_id: SandboxId,
    env: &'a BTreeMap<String, String>,
    metadata: &'a SandboxMetadata,
    auto_lifecycle: &'a AutoLifecyclePolicy,
) -> SandboxCreate<'a> {
    SandboxCreate {
        id: sandbox_id,
        name: None,
        user_id: UserId::from_uuid(pplx_space_db_test_fixtures::SEED_USER_ID),
        org_id: OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
        managed_by: "k8s",
        template: "orphan-template",
        content_hash: "orphan-content",
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
        disk_io_limits: DiskIoLimits::default(),
        env,
        metadata,
        auto_lifecycle,
        network_policy_override_json: None,
        egress_profiles: &[],
        activating_client_id: None,
        tenant_id: Default::default(),
    }
}

/// A sandbox created on `node_id` and `started` there (the create's insert,
/// placement and finalize): active on the node, with no target.
async fn start_sandbox_on(pool: &sqlx::PgPool, node_id: NodeId) -> TestResult<SandboxId> {
    let sandbox_id = SandboxId::new();
    let (env, metadata, auto_lifecycle) = Default::default();
    insert_unplaced(
        pool,
        &sandbox_create(sandbox_id, &env, &metadata, &auto_lifecycle),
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
        return Err("the create's finalize matched no row".into());
    }
    Ok(sandbox_id)
}

/// A sandbox adopted from a warm pool on `node_id`, active and targeted
/// there, that the node then reports `failed`.
async fn fail_pooled_sandbox_on(pool: &sqlx::PgPool, node_id: NodeId) -> TestResult {
    let sandbox_id = SandboxId::new();
    let (env, metadata, auto_lifecycle) = Default::default();
    let mut conn = pool.acquire().await?;
    insert_pooled(
        &mut *conn,
        &sandbox_create(sandbox_id, &env, &metadata, &auto_lifecycle),
        Some(node_id),
    )
    .await?;
    drop(conn);
    let failed = mark_published_failed(
        pool,
        node_id,
        serde_json::json!([{ "sandbox_id": sandbox_id, "published_lifecycle": "failed" }]),
    )
    .await?;
    if failed != [(sandbox_id, "paused".to_owned())] {
        return Err(format!("the failure projection moved {failed:?}, not {sandbox_id}").into());
    }
    Ok(())
}

/// Both store statements bind the Kubernetes substrate: an otherwise-orphaned
/// direct node is neither a candidate nor deleted. The direct node has no
/// `node_k8s` row, as no registration writes one for it, so the candidate
/// listing's `node_k8s` join already leaves it out; the delete reads a missing
/// uid as the unset expected one, so only the substrate bind refuses it.
#[tokio::test(flavor = "current_thread")]
async fn direct_nodes_are_neither_candidates_nor_deleted() -> TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let k8s_node = NodeId::new();
    let direct_node = NodeId::new();
    register_kubernetes_worker(&db.pool, k8s_node, "orphan-k8s").await?;
    register_worker(&db.pool, direct_node, SubstrateKind::Space).await?;

    let store = NodeDbStore::new(db.pool.clone());
    let ids: Vec<NodeId> = store
        .list_candidates(100, None)
        .await?
        .iter()
        .map(|c| c.node_id)
        .collect();
    assert_eq!(ids, vec![k8s_node]);
    assert!(
        !store.delete_node_if_orphan(direct_node, None).await?,
        "the delete must refuse a direct node"
    );
    assert!(
        store
            .delete_node_if_orphan(k8s_node, Some(node_uid(k8s_node)))
            .await?
    );
    Ok(())
}

// -----------------------------------------------------------------
// Forced-drain handoff
// -----------------------------------------------------------------

fn pinned_candidate(
    id: NodeId,
    d: &str,
    u: Option<&str>,
    i: Option<&str>,
) -> PinnedOrphanCandidate {
    PinnedOrphanCandidate {
        node_id: id,
        k8s_node_name: d.to_string(),
        k8s_node_uid: u.map(str::to_string),
        instance_id: i.map(str::to_string),
    }
}

fn synthetic_instance_id(node_id: NodeId) -> String {
    let low = (node_id.as_uuid().as_u128() & u128::from(u64::MAX)) as u64;
    format!("i-0{low:016x}")
}

fn forced_drain_config(max_per_tick: u32) -> ReconcilerConfig {
    ReconcilerConfig {
        forced_drain_enabled: true,
        ..config(max_per_tick)
    }
}

impl<S: OrphanedNodesSink, L: InstanceLookup, P: KubeNodePresence> Reconciler<S, L, P> {
    fn with_drain_handoff(config: ReconcilerConfig, sink: S, lookup: L, presence: P) -> Self {
        Self::new_with_presence(config, sink, lookup, presence)
    }
}

#[derive(Clone)]
enum DirectNodeVerdict {
    Exists(bool),
    Err,
    Hang,
    CancelAndHang(CancellationToken),
}

#[derive(Default)]
struct FakePresence {
    live_names: Mutex<Option<HashSet<String>>>,
    direct_verdicts: Mutex<HashMap<String, VecDeque<DirectNodeVerdict>>>,
    direct_polls: Mutex<Vec<String>>,
}

impl FakePresence {
    fn warm_with(names: &[&str]) -> Arc<Self> {
        let p = Arc::new(Self::default());
        p.set_live(names);
        p
    }

    fn set_live(&self, names: &[&str]) {
        *self.live_names.lock().unwrap() = Some(names.iter().map(|s| (*s).to_string()).collect());
    }

    fn set_cold(&self) {
        *self.live_names.lock().unwrap() = None;
    }

    fn set_direct(&self, name: &str, verdict: DirectNodeVerdict) {
        self.set_direct_seq(name, [verdict]);
    }

    fn set_direct_seq<I: IntoIterator<Item = DirectNodeVerdict>>(&self, name: &str, seq: I) {
        let mut dv = self.direct_verdicts.lock().unwrap();
        dv.insert(name.to_string(), seq.into_iter().collect());
    }

    fn take_direct_polls(&self) -> Vec<String> {
        std::mem::take(&mut *self.direct_polls.lock().unwrap())
    }
}

impl KubeNodePresence for Arc<FakePresence> {
    type LookupError = std::io::Error;

    fn live_node_names(&self) -> Option<HashSet<String>> {
        self.live_names.lock().unwrap().clone()
    }

    async fn node_exists(&self, node_name: String) -> Result<bool, Self::LookupError> {
        self.direct_polls.lock().unwrap().push(node_name.clone());
        let v = self
            .direct_verdicts
            .lock()
            .unwrap()
            .get_mut(&node_name)
            .and_then(|q| {
                (q.len() > 1)
                    .then(|| q.pop_front())
                    .flatten()
                    .or_else(|| q.front().cloned())
            });
        match v.unwrap_or(DirectNodeVerdict::Exists(false)) {
            DirectNodeVerdict::Exists(exists) => Ok(exists),
            DirectNodeVerdict::Err => Err(std::io::Error::other("kube apiserver unavailable")),
            DirectNodeVerdict::Hang => std::future::pending().await,
            DirectNodeVerdict::CancelAndHang(token) => {
                token.cancel();
                std::future::pending().await
            }
        }
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn forced_drain_flag_and_sustained_absence_with_terminated_ec2_gate_handoff() {
    let [empty, live, gone] = std::array::from_fn(|_| NodeId::new());
    let (live_iid, gone_iid) = (synthetic_instance_id(live), synthetic_instance_id(gone));
    let sink = FakeSink::new();
    sink.set_candidates(vec![candidate(empty, "ip-empty", Some("uid-empty"))]);
    sink.set_pinned_candidates(vec![
        pinned_candidate(live, "ip-live", Some("uid-live"), Some(&live_iid)),
        pinned_candidate(gone, "ip-gone", Some("uid-gone"), Some(&gone_iid)),
    ]);
    let lookup = FakeLookup::new();
    let presence = FakePresence::warm_with(&["ip-live"]);

    // Default `forced_drain_enabled = false` leaves pinned workers untouched while
    // still deleting empty orphans confirmed absent from Kubernetes and EC2.
    let mut off_rec =
        Reconciler::with_drain_handoff(config(10), sink.clone(), lookup.clone(), presence.clone());
    let _ = off_rec.tick().await;
    tokio::time::advance(DEFAULT_ABSENCE_GRACE + Duration::from_secs(1)).await;
    let _ = off_rec.tick().await;
    assert!(sink.pinned_list_cursors.lock().unwrap().is_empty());
    assert!(sink.drain_calls().is_empty());
    assert_eq!(sink.delete_calls().len(), 2);
    assert_eq!(
        presence.take_direct_polls(),
        vec!["ip-empty".to_string(), "ip-empty".to_string()]
    );

    sink.set_candidates(vec![]);
    let cfg = forced_drain_config(10);
    let mut rec =
        Reconciler::with_drain_handoff(cfg, sink.clone(), lookup.clone(), presence.clone());
    let _ = rec.tick().await;
    tokio::time::advance(DEFAULT_ABSENCE_GRACE - Duration::from_secs(1)).await;
    let _ = rec.tick().await;
    assert!(sink.drain_calls().is_empty());
    assert!(presence.take_direct_polls().is_empty());

    use DirectNodeVerdict::Err as VErr;
    let two_polls = vec!["ip-gone".to_string(), "ip-gone".to_string()];
    let (f, t) = (
        DirectNodeVerdict::Exists(false),
        DirectNodeVerdict::Exists(true),
    );
    presence.set_direct_seq("ip-gone", [f.clone(), VErr, f.clone(), t, f]);
    tokio::time::advance(Duration::from_secs(2)).await;
    let _ = rec.tick().await;
    assert_eq!(presence.take_direct_polls(), two_polls);
    assert!(sink.drain_calls().is_empty());

    let _ = rec.tick().await;
    assert_eq!(presence.take_direct_polls(), two_polls);
    assert!(sink.drain_calls().is_empty());
    let _ = rec.tick().await;
    assert!(presence.take_direct_polls().is_empty());

    tokio::time::advance(DEFAULT_ABSENCE_GRACE + Duration::from_secs(1)).await;
    let _ = rec.tick().await;
    assert_eq!(presence.take_direct_polls(), two_polls);
    assert_eq!(lookup.id_calls().len(), 3);
    assert_eq!(
        sink.drain_calls(),
        vec![(gone, Some("uid-gone".into()), gone_iid)]
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn missing_or_unconfirmed_or_live_instance_id_and_k8s_errors_park_without_forced_drain() {
    let sink = FakeSink::new();
    let ids: [NodeId; 10] = std::array::from_fn(|_| NodeId::new());
    let [a, b, unc, ex, err, hang, live, ec2_err, tail, empty_c] = ids;
    let iids: [String; 10] = ids.map(synthetic_instance_id);
    sink.set_pinned_candidates(vec![
        pinned_candidate(a, "ip-no-iid", Some("u"), None),
        pinned_candidate(b, "ip-bad-iid", Some("u"), Some("bad-id")),
        pinned_candidate(unc, "ip-unc", Some("u"), Some(&iids[2])),
        pinned_candidate(ex, "ip-ex", Some("u"), Some(&iids[3])),
        pinned_candidate(err, "ip-err", Some("u"), Some(&iids[4])),
        pinned_candidate(hang, "ip-hang", Some("u"), Some(&iids[5])),
        pinned_candidate(live, "ip-ec2-live", Some("u"), Some(&iids[6])),
        pinned_candidate(ec2_err, "ip-ec2-err", Some("u"), Some(&iids[7])),
        pinned_candidate(tail, "ip-gone-tail", Some("u"), Some(&iids[8])),
    ]);

    let lookup = FakeLookup::new();
    lookup.set_id_verdict(&iids[2], Ok(InstanceIdVerdict::Unconfirmed));
    let live_v = Ok(InstanceIdVerdict::Live {
        state: "running".into(),
    });
    lookup.set_id_verdict(&iids[6], live_v);
    lookup.set_id_verdict(&iids[7], Err("throttled"));

    let presence = FakePresence::warm_with(&["ip-live"]);
    presence.set_direct("ip-ex", DirectNodeVerdict::Exists(true));
    presence.set_direct("ip-err", DirectNodeVerdict::Err);
    presence.set_direct("ip-hang", DirectNodeVerdict::Hang);

    let mut cfg = forced_drain_config(10);
    cfg.pinned_pass_budget = DIRECT_NODE_LOOKUP_TIMEOUT;
    let mut rec =
        Reconciler::with_drain_handoff(cfg, sink.clone(), lookup.clone(), presence.clone());
    let _ = rec.tick().await;
    tokio::time::advance(DEFAULT_ABSENCE_GRACE + Duration::from_secs(1)).await;

    sink.set_candidates(vec![candidate(empty_c, "ip-empty", Some("u0"))]);
    let hang_started = tokio::time::Instant::now();
    let r1 = rec.tick().await;
    assert!(hang_started.elapsed() <= DIRECT_NODE_LOOKUP_TIMEOUT + Duration::from_millis(100));
    assert_eq!(r1.pinned_parked, 3);
    assert_eq!(sink.delete_calls(), vec![(empty_c, Some("u0".into()))]);
    assert!(sink.drain_calls().is_empty());
    assert_eq!(lookup.id_calls(), vec![iids[2].clone()]);

    sink.set_candidates(vec![]);
    let cancel_tok = CancellationToken::new();
    *sink.cancel_on_drain_write.lock().unwrap() = Some(cancel_tok.clone());
    let _ = rec.tick_until(&cancel_tok).await;
    assert_eq!(
        (
            *sink.drain_write_attempts.lock().unwrap(),
            sink.drain_calls().len()
        ),
        (1, 0)
    );

    let _ = rec.tick().await;
    assert_eq!(
        sink.pinned_list_cursors.lock().unwrap().last().copied(),
        Some(Some(ec2_err))
    );
    assert_eq!(
        sink.drain_calls(),
        vec![(tail, Some("u".into()), iids[8].clone())]
    );

    let c_hang = pinned_candidate(hang, "ip-hang", Some("u"), Some(&iids[5]));
    sink.set_pinned_candidates(vec![c_hang]);
    let direct_cancel = CancellationToken::new();
    let verdict = DirectNodeVerdict::CancelAndHang(direct_cancel.clone());
    presence.set_direct("ip-hang", verdict);
    let _ = presence.take_direct_polls();
    let start = tokio::time::Instant::now();
    let _ = rec.tick_until(&direct_cancel).await;
    assert_eq!(presence.take_direct_polls(), vec!["ip-hang".to_string()]);
    assert!(start.elapsed() < DIRECT_NODE_LOOKUP_TIMEOUT);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn reflector_flaps_replacements_pagination_and_cap_preserve_safety() {
    let mut ids: [NodeId; 5] = std::array::from_fn(|_| NodeId::new());
    ids.sort();
    let [e1, e2, filler, other, worker] = ids;
    let [_, _, filler_iid, other_iid, worker_iid] = ids.map(synthetic_instance_id);
    let w = |u, i| pinned_candidate(worker, "ip-flap", Some(u), Some(i));
    let sink = FakeSink::new();
    sink.set_pinned_candidates(vec![w("u1", &worker_iid)]);
    let presence = FakePresence::warm_with(&["ip-live"]);
    let cfg = forced_drain_config(1);
    let mut rec =
        Reconciler::with_drain_handoff(cfg, sink.clone(), FakeLookup::new(), presence.clone());
    let _ = rec.tick().await;

    for make_cold in [false, true] {
        tokio::time::advance(DEFAULT_ABSENCE_GRACE - Duration::from_secs(5)).await;
        if make_cold {
            presence.set_cold();
        } else {
            presence.set_live(&[]);
        }
        let _ = rec.tick().await;
        tokio::time::advance(Duration::from_secs(10)).await;
        presence.set_live(&["ip-live"]);
        let _ = rec.tick().await;
        assert!(sink.drain_calls().is_empty());
    }

    let replacement_iid = synthetic_instance_id(NodeId::new());
    for (uid, iid) in [
        ("u2", worker_iid.as_str()),
        ("u2", replacement_iid.as_str()),
    ] {
        tokio::time::advance(DEFAULT_ABSENCE_GRACE - Duration::from_secs(5)).await;
        sink.set_pinned_candidates(vec![w(uid, iid)]);
        tokio::time::advance(Duration::from_secs(10)).await;
        let _ = rec.tick().await;
        assert!(sink.drain_calls().is_empty());
        tokio::time::advance(DEFAULT_ABSENCE_GRACE).await;
        let _ = rec.tick().await;
        assert_eq!(
            sink.take_drain_calls(),
            vec![(worker, Some(uid.into()), iid.to_string())]
        );
        presence.set_live(&["ip-live", "ip-flap"]);
        let _ = rec.tick().await;
        presence.set_live(&["ip-live"]);
        let _ = rec.tick().await;
    }

    rec.config.pinned_scan_limit = 1;
    sink.set_pinned_candidates(vec![
        pinned_candidate(filler, "ip-filler", Some("f"), Some(&filler_iid)),
        pinned_candidate(other, "ip-other", Some("u0"), Some(&other_iid)),
        w("u2", &replacement_iid),
    ]);
    tokio::time::advance(DEFAULT_ABSENCE_GRACE - Duration::from_secs(10)).await;
    presence.set_live(&["ip-live", "ip-flap"]);
    let _ = rec.tick().await;
    tokio::time::advance(Duration::from_secs(5)).await;
    presence.set_live(&["ip-live"]);
    rec.config.pinned_scan_limit = 2;
    let _ = rec.tick().await;
    let _ = presence.take_direct_polls();
    tokio::time::advance(Duration::from_secs(10)).await;
    rec.pinned_scan_after = Some(filler);
    let _ = rec.tick().await;
    assert!(presence.take_direct_polls().is_empty());
    assert!(sink.drain_calls().is_empty());

    tokio::time::advance(DEFAULT_ABSENCE_GRACE).await;
    rec.config.pinned_scan_limit = 10;
    rec.pinned_scan_after = None;
    sink.set_pinned_candidates(vec![
        pinned_candidate(other, "ip-other", Some("u0"), Some(&other_iid)),
        w("u2", &replacement_iid),
    ]);
    sink.set_candidates(vec![
        candidate(e1, "ip-e1", Some("u0")),
        candidate(e2, "ip-e2", Some("u0")),
    ]);
    let counts = || (sink.delete_calls().len(), sink.drain_calls().len());
    rec.pinned_first = false;
    let _ = rec.tick().await;
    assert_eq!(counts(), (1, 0));
    sink.set_candidates(vec![candidate(e2, "ip-e2", Some("u0"))]);
    let _ = rec.tick().await;
    assert_eq!(counts(), (1, 1));
    sink.set_pinned_candidates(vec![w("u2", &replacement_iid)]);
    let _ = rec.tick().await;
    assert_eq!(counts(), (2, 1));
    sink.set_candidates(vec![]);
    let _ = rec.tick().await;
    assert_eq!(
        sink.drain_calls(),
        vec![
            (other, Some("u0".into()), other_iid),
            (worker, Some("u2".into()), replacement_iid),
        ]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn store_deletes_empty_orphan_drains_terminated_pinned_worker_and_parks_null_instance_id()
-> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let ids: [NodeId; 4] = std::array::from_fn(|_| NodeId::new());
    let [empty, pinned_gone, pinned_null, live] = ids;
    let iids = ids.map(synthetic_instance_id);
    let mut tx = db.pool.begin().await?;
    for (name, uid, id, iid) in [
        ("ip-e", "u-e", empty, Some(iids[0].as_str())),
        ("ip-p", "u-p", pinned_gone, Some(iids[1].as_str())),
        ("ip-null", "u-n", pinned_null, None),
        ("ip-l", "u-l", live, Some(iids[3].as_str())),
    ] {
        let parsed = iid.and_then(Ec2InstanceId::parse);
        let reg = K8sNodeRegistration {
            node_id: id,
            name,
            uid,
            role: NodeRole::Worker,
            address: Some("192.0.2.1"),
            state: "ready",
            manage_state: true,
            instance_id: parsed.as_ref(),
        };
        register_k8s_node(&mut *tx, reg, |_| {}).await?;
    }
    tx.commit().await?;
    for pinned in [pinned_gone, pinned_null, live] {
        start_sandbox_on(&db.pool, pinned).await?;
    }

    let lookup = FakeLookup::new();
    lookup.set_live("ip-l", &iids[3], "running");
    let mut cfg = forced_drain_config(10);
    cfg.absence_grace = Duration::ZERO;
    let store = NodeDbStore::new(db.pool.clone());
    let live_p = FakePresence::warm_with(&["ip-l"]);
    let mut rec = Reconciler::with_drain_handoff(cfg, store, lookup.clone(), live_p);
    let _ = rec.tick().await;
    assert_eq!(lookup.id_calls(), vec![iids[1].clone()]);

    let read = |id| admin_node::<serde_json::Value, serde_json::Value>(&db.pool, id);
    assert!(read(empty).await?.is_none());
    let g = read(pinned_gone).await?.unwrap();
    let obs = (g.drain_phase, g.drain_mode, g.drain_engine);
    assert_eq!(obs, (Some("draining".into()), Some("forced".into()), None));
    assert!(!g.terminate_decrement_capacity);
    assert_eq!(read(pinned_null).await?.unwrap().drain_phase, None);
    assert_eq!(read(live).await?.unwrap().drain_phase, None);
    Ok(())
}

/// Immediate orphan deletion fails closed on cold/empty reflectors, skips live
/// Kubernetes workers (even when their `k8s_node_name` is not an EC2 private
/// DNS name and EC2 would return `Gone`), confirms absence with a direct `Node`
/// GET, and deletes immediately once absent without waiting for `absence_grace`.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn kube_presence_gates_immediate_deletion() {
    let [non_ec2_live, stale_live, direct_err, gone_now] = std::array::from_fn(|_| NodeId::new());
    let sink = FakeSink::new();
    sink.set_candidates(vec![
        candidate(non_ec2_live, "kind-worker-1", Some("uid-1")),
        candidate(stale_live, "custom-node-2", Some("uid-2")),
        candidate(direct_err, "ip-10-0-0-3", Some("uid-3")),
        candidate(gone_now, "ip-10-0-0-4", Some("uid-4")),
    ]);
    // EC2 reports Gone for all four (including the non-EC2 names).
    let lookup = FakeLookup::new();
    let presence = Arc::new(FakePresence::default());
    let mut rec =
        Reconciler::new_with_presence(config(10), sink.clone(), lookup.clone(), presence.clone());

    // 1. Cold reflector (None) and frozen-empty reflector (Some({})) fail closed.
    for empty_warm in [false, true] {
        if empty_warm {
            presence.set_live(&[]);
        } else {
            presence.set_cold();
        }
        let r = rec.tick().await;
        assert_eq!(r, TickReport::default());
        assert!(lookup.dns_calls().is_empty());
        assert!(sink.delete_calls().is_empty());
    }

    // 2. Warm reflector containing `kind-worker-1`: skips it without EC2 lookup
    //    or direct poll; catches `custom-node-2` via direct Node GET (stale
    //    reflector); fails closed on direct GET error for `ip-10-0-0-3`; and
    //    deletes `ip-10-0-0-4` immediately (t=0, before DEFAULT_ABSENCE_GRACE).
    presence.set_live(&["kind-worker-1"]);
    presence.set_direct("custom-node-2", DirectNodeVerdict::Exists(true));
    presence.set_direct("ip-10-0-0-3", DirectNodeVerdict::Err);
    presence.set_direct("ip-10-0-0-4", DirectNodeVerdict::Exists(false));

    let r = rec.tick().await;
    assert_eq!(r.scanned, 4);
    assert_eq!(r.skipped_live, 2);
    assert_eq!(r.lookup_errors, 1);
    assert_eq!(r.deleted, 1);
    assert_eq!(
        lookup.dns_calls(),
        vec!["custom-node-2", "ip-10-0-0-3", "ip-10-0-0-4"]
    );
    assert_eq!(
        presence.take_direct_polls(),
        vec!["custom-node-2", "ip-10-0-0-3", "ip-10-0-0-4"]
    );
    assert_eq!(
        sink.delete_calls(),
        vec![(gone_now, Some("uid-4".to_string()))]
    );
}
