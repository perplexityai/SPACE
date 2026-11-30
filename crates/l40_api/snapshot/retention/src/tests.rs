//! Snapshot-retention behavior and Postgres contract tests.
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::SnapshotId;

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pplx_space_observability::test_capture::{CapturedEventsLayer, field_value};
use tracing_subscriber::layer::SubscriberExt;
use uuid::Uuid;

use super::backend::{
    DeletePrefixError, DeletePrefixOutcome, StorageBackend, StorageBackendRegistry,
};
use super::*;

mod concurrency;

// -----------------------------------------------------------------
// Fakes
// -----------------------------------------------------------------

#[derive(Default)]
struct FakeSink {
    /// Stateful protocol oracle for concurrent workflows. SQL transitions are
    /// covered by the Postgres lifecycle tests below.
    enforce_protocol: bool,
    backend_visits: Mutex<Vec<SnapshotId>>,
    backend_returns: Mutex<Vec<SnapshotId>>,
    candidates: Mutex<Vec<PruneCandidate>>,
    candidate_page_size: Option<usize>,
    claimed: Mutex<Vec<PruneCandidate>>,
    fail_candidate_scan: Mutex<bool>,
    fail_claimed_scan: Mutex<bool>,
    prune_calls: Mutex<Vec<SnapshotId>>,
    claim_calls: Mutex<Vec<SnapshotId>>,
    /// Ids whose `claim_prune` should return [`ClaimOutcome::Refused`].
    refuse_claim_ids: Mutex<Vec<SnapshotId>>,
    /// Ids whose `claim_prune` should return a database error.
    claim_err_ids: Mutex<Vec<SnapshotId>>,
    /// Ids whose `finalize_prune` should return `AlreadyGone`.
    gone_ids: Mutex<Vec<SnapshotId>>,
    /// Ids whose `finalize_prune` should return `Pruned { floor_ok: false }`.
    breach_ids: Mutex<Vec<SnapshotId>>,
    /// Ids whose `finalize_prune` should return `Pruned { marker_ok: false }`.
    marker_breach_ids: Mutex<Vec<SnapshotId>>,
    /// Ids whose `finalize_prune` should return a database error.
    fail_prune: Mutex<Vec<SnapshotId>>,
    last_keep_n: Mutex<Option<i64>>,
    last_min_age: Mutex<Option<Option<Duration>>>,
    /// Cursor the reconciler passed to the most recent `list_claimed`.
    last_claimed_after: Mutex<Option<Option<SnapshotId>>>,
}

impl FakeSink {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn set_candidates(&self, rows: Vec<PruneCandidate>) {
        *self.candidates.lock().unwrap() = rows;
    }

    fn set_claimed(&self, rows: Vec<PruneCandidate>) {
        *self.claimed.lock().unwrap() = rows;
    }

    fn fail_candidate_scan(&self) {
        *self.fail_candidate_scan.lock().unwrap() = true;
    }

    fn fail_claimed_scan(&self) {
        *self.fail_claimed_scan.lock().unwrap() = true;
    }

    fn refuse_claim(&self, id: SnapshotId) {
        self.refuse_claim_ids.lock().unwrap().push(id);
    }

    fn fail_claim(&self, id: SnapshotId) {
        self.claim_err_ids.lock().unwrap().push(id);
    }

    fn mark_gone(&self, id: SnapshotId) {
        self.gone_ids.lock().unwrap().push(id);
    }

    fn mark_breach(&self, id: SnapshotId) {
        self.breach_ids.lock().unwrap().push(id);
    }

    fn mark_marker_breach(&self, id: SnapshotId) {
        self.marker_breach_ids.lock().unwrap().push(id);
    }

    fn fail(&self, id: SnapshotId) {
        self.fail_prune.lock().unwrap().push(id);
    }

    fn prune_calls(&self) -> Vec<SnapshotId> {
        self.prune_calls.lock().unwrap().clone()
    }

    fn claim_calls(&self) -> Vec<SnapshotId> {
        self.claim_calls.lock().unwrap().clone()
    }

    fn last_keep_n(&self) -> Option<i64> {
        *self.last_keep_n.lock().unwrap()
    }

    fn last_claimed_after(&self) -> Option<Option<SnapshotId>> {
        *self.last_claimed_after.lock().unwrap()
    }
}

impl RetentionSink for Arc<FakeSink> {
    async fn list_candidates(
        &self,
        keep_n: i64,
        limit: i64,
        after: Option<SnapshotId>,
        min_age: Option<Duration>,
    ) -> Result<CandidatePage, RetentionStoreError> {
        if *self.fail_candidate_scan.lock().unwrap() {
            return Err(DbError::from(sqlx::Error::PoolClosed).into());
        }
        self.last_keep_n.lock().unwrap().replace(keep_n);
        self.last_min_age.lock().unwrap().replace(min_age);
        let all = self.candidates.lock().unwrap().clone();
        let limit = usize::try_from(limit)
            .unwrap_or(usize::MAX)
            .min(self.candidate_page_size.unwrap_or(usize::MAX));
        let candidates: Vec<_> = all
            .into_iter()
            .filter(|c| after.map(|a| c.snapshot_id > a).unwrap_or(true))
            .take(limit)
            .collect();
        Ok(CandidatePage {
            scanned_through: candidates.last().map(|c| c.snapshot_id),
            exhausted: candidates.len() < limit,
            candidates,
        })
    }

    async fn claimed_scan_epoch(&self) -> Result<Option<ClaimedScanEpoch>, RetentionStoreError> {
        if *self.fail_claimed_scan.lock().unwrap() {
            return Err(DbError::from(sqlx::Error::PoolClosed).into());
        }
        let claimed = self.claimed.lock().unwrap();
        Ok(claimed
            .iter()
            .map(|candidate| candidate.snapshot_id)
            .max()
            .map(|through| ClaimedScanEpoch { through }))
    }

    async fn list_claimed(
        &self,
        limit: i64,
        after: Option<SnapshotId>,
        through: SnapshotId,
    ) -> Result<Vec<PruneCandidate>, RetentionStoreError> {
        if *self.fail_claimed_scan.lock().unwrap() {
            return Err(DbError::from(sqlx::Error::PoolClosed).into());
        }
        self.last_claimed_after.lock().unwrap().replace(after);
        let all = self.claimed.lock().unwrap().clone();
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        Ok(all
            .into_iter()
            .filter(|c| after.map(|a| c.snapshot_id > a).unwrap_or(true))
            .filter(|c| c.snapshot_id <= through)
            .take(limit)
            .collect())
    }

    async fn claim_prune(
        &self,
        candidate: PruneCandidate,
        _keep_n: i64,
        _min_age: Option<Duration>,
    ) -> Result<ClaimOutcome, RetentionStoreError> {
        let snapshot_id = candidate.snapshot_id;
        self.claim_calls.lock().unwrap().push(snapshot_id);
        if self.claim_err_ids.lock().unwrap().contains(&snapshot_id) {
            return Err(DbError::from(sqlx::Error::PoolClosed).into());
        }
        if self.refuse_claim_ids.lock().unwrap().contains(&snapshot_id) {
            return Ok(ClaimOutcome::Refused(ClaimRefusalReason::KeepNFloor));
        }
        if self.enforce_protocol {
            self.candidates
                .lock()
                .unwrap()
                .retain(|row| row.snapshot_id != snapshot_id);
            self.claimed.lock().unwrap().push(candidate.clone());
        }
        Ok(ClaimOutcome::Claimed(candidate))
    }

    async fn finalize_prune(
        &self,
        snapshot_id: SnapshotId,
        _keep_n: i64,
    ) -> Result<PruneFinalize, RetentionStoreError> {
        if self.enforce_protocol {
            assert!(self.backend_returns.lock().unwrap().contains(&snapshot_id));
            assert!(
                self.claimed
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|row| row.snapshot_id == snapshot_id)
            );
        }
        self.prune_calls.lock().unwrap().push(snapshot_id);
        if self.fail_prune.lock().unwrap().contains(&snapshot_id) {
            return Err(DbError::from(sqlx::Error::PoolClosed).into());
        }
        if self.gone_ids.lock().unwrap().contains(&snapshot_id) {
            return Ok(PruneFinalize::AlreadyGone);
        }
        if self.enforce_protocol {
            self.claimed
                .lock()
                .unwrap()
                .retain(|row| row.snapshot_id != snapshot_id);
        }
        let floor_ok = !self.breach_ids.lock().unwrap().contains(&snapshot_id);
        let marker_ok = !self
            .marker_breach_ids
            .lock()
            .unwrap()
            .contains(&snapshot_id);
        Ok(PruneFinalize::Pruned {
            floor_ok,
            marker_ok,
        })
    }
}

/// Canned backend error (kept `Clone` so the fake's outcome map can hold
/// it; `DeletePrefixError` itself isn't `Clone`).
#[derive(Clone)]
enum FakeErr {
    InvalidUri,
    Backend(String),
    OutOfScope,
}

/// Fake backend registered under the `s3` scheme. Maps a connection
/// string to a canned outcome/error; unmapped strings default to a
/// successful delete.
#[derive(Default)]
struct FakeBackend {
    delay: Duration,
    outcomes: Mutex<HashMap<String, Result<DeletePrefixOutcome, FakeErr>>>,
    calls: Mutex<Vec<String>>,
}

impl FakeBackend {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn set_outcome(&self, conn: &str, outcome: DeletePrefixOutcome) {
        self.outcomes
            .lock()
            .unwrap()
            .insert(conn.to_string(), Ok(outcome));
    }

    fn set_error(&self, conn: &str, err: FakeErr) {
        self.outcomes
            .lock()
            .unwrap()
            .insert(conn.to_string(), Err(err));
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
}

impl StorageBackend for FakeBackend {
    fn scheme(&self) -> &'static str {
        "s3"
    }

    fn validate_route(&self, connection_string: &str) -> Result<(), DeletePrefixError> {
        // Mirror the real contract: routing verdicts (parse/scope) are
        // knowable without I/O, transient backend outcomes are not.
        let outcomes = match self.outcomes.lock() {
            Ok(outcomes) => outcomes,
            Err(poisoned) => poisoned.into_inner(),
        };
        match outcomes.get(connection_string) {
            Some(Err(FakeErr::InvalidUri)) => Err(DeletePrefixError::InvalidUri),
            Some(Err(FakeErr::OutOfScope)) => Err(DeletePrefixError::OutOfScope {
                backend: "s3",
                container: "other-bucket".into(),
            }),
            _ => Ok(()),
        }
    }

    fn delete_prefix<'a>(
        &'a self,
        connection_string: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<DeletePrefixOutcome, DeletePrefixError>> + Send + 'a>>
    {
        self.calls
            .lock()
            .unwrap()
            .push(connection_string.to_string());
        let result = match self
            .outcomes
            .lock()
            .unwrap()
            .get(connection_string)
            .cloned()
        {
            Some(Ok(outcome)) => Ok(outcome),
            Some(Err(FakeErr::InvalidUri)) => Err(DeletePrefixError::InvalidUri),
            Some(Err(FakeErr::Backend(message))) => Err(DeletePrefixError::Backend(message)),
            Some(Err(FakeErr::OutOfScope)) => Err(DeletePrefixError::OutOfScope {
                backend: "s3",
                container: "other-bucket".into(),
            }),
            None => Ok(DeletePrefixOutcome::Deleted { count: 1 }),
        };
        Box::pin(async move {
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            result
        })
    }
}

fn registry_with(fake: Arc<FakeBackend>) -> StorageBackendRegistry {
    let mut registry = StorageBackendRegistry::new();
    registry.register(fake);
    registry
}

const TEST_BUCKET: &str = "example-snapshots";

fn fixture_uri(snap: &str) -> String {
    format!(
        "s3://{TEST_BUCKET}\
         /clusters/test-cluster/suspend_snapshots/aa/sandbox-{snap}/snap-{snap}\
         ?region=us-east-1"
    )
}

fn candidate(uri: &str, has_encrypted_fields: bool) -> PruneCandidate {
    PruneCandidate {
        snapshot_id: SnapshotId::new(),
        sandbox_id: SandboxId::new(),
        storage_location: Some(SnapshotStorageLocation::new(
            Uuid::now_v7(),
            uri.to_string(),
            has_encrypted_fields,
        )),
        age_secs: 7200,
    }
}

/// A candidate already in `state = 'deleting'`: a durable claim from a
/// prior tick or a crashed process, resurfaced for finish-forward.
fn claimed_candidate(uri: &str) -> PruneCandidate {
    candidate(uri, false)
}

fn candidate_route(candidate: &PruneCandidate) -> &str {
    candidate
        .storage_location
        .as_ref()
        .map(SnapshotStorageLocation::connection_string)
        .expect("test candidate has a storage route")
}

fn config(max_per_tick: u32) -> RetentionPolicy {
    RetentionPolicy {
        // Tick tests exercise the live prune path; dry-run is covered
        // separately by t14.
        dry_run: false,
        keep_n: 3,
        max_per_tick,
        max_concurrent_deletes: NonZeroU32::MIN,
        min_age: None,
    }
}

// -----------------------------------------------------------------
// T — tick behavior
// -----------------------------------------------------------------

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn slow_backend_does_not_spend_the_discovery_budget() {
    let sink = Arc::new(FakeSink {
        candidate_page_size: Some(1),
        ..Default::default()
    });
    let first = candidate(&fixture_uri("slow-first"), false);
    let second = candidate(&fixture_uri("slow-second"), false);
    sink.candidates.lock().unwrap().extend([first, second]);
    let backend = Arc::new(FakeBackend {
        delay: Duration::from_secs(6),
        ..Default::default()
    });
    let mut reconciler = Reconciler::new(config(2), sink, registry_with(backend.clone()));
    let report = reconciler.tick().await;
    assert_eq!(
        report.pruned, 2,
        "backend time must not prevent visiting the next sparse discovery page"
    );
    assert_eq!(backend.calls().len(), 2);
}

// Real latency is opt-in independently of nextest's --run-ignored all:
// SPACE_RETENTION_BENCHMARK_BACKEND_DELAY_MS=150 SPACE_CI_MAIN_ONLY_TESTS=1 \
//   SPACE_CI_REQUIRE_TEST_DEPS=1 \
//   cargo nextest run -p pplx-space-snapshot-retention -E 'test(benchmark_)' --no-capture
// Use 1 instead of 150 for a short real-timer smoke run. With no variable set,
// normal CI exercises the same workloads and assertions without backend sleeps.
// SPACE_CI_MAIN_ONLY_TESTS is what admits the Postgres-backed benchmark; the
// fake-sink ones run everywhere.
fn benchmark_backend_delay() -> Duration {
    match std::env::var("SPACE_RETENTION_BENCHMARK_BACKEND_DELAY_MS") {
        Ok(value) => {
            Duration::from_millis(value.parse().expect("backend delay must be milliseconds"))
        }
        Err(std::env::VarError::NotPresent) => Duration::ZERO,
        Err(error) => panic!("invalid benchmark backend delay: {error}"),
    }
}

/// True when this run includes the tests only main CI pays for.
///
/// A runtime gate rather than `#[ignore]`: the Rust suite runs nextest with
/// `--run-ignored all --ignore-default-filter`, so neither the attribute nor a
/// default filter expression can hold a test back, and the checks script
/// deliberately carries no test-name selectors. Reads its variable with the
/// same semantics as `SPACE_CI_REQUIRE_TEST_DEPS`: present, non-empty and not
/// `0` means on, so one variable can be set or unset per pipeline step.
fn main_only_tests() -> bool {
    std::env::var_os("SPACE_CI_MAIN_ONLY_TESTS")
        .is_some_and(|value| !value.is_empty() && value != "0")
}

/// Sparse/dense behavioral coverage, with optional real backend latency.
#[tokio::test(flavor = "current_thread")]
async fn benchmark_reconciler_sparse_and_dense_backend() {
    let delay = benchmark_backend_delay();
    for page_size in [100, 2_000] {
        let sink = Arc::new(FakeSink {
            candidate_page_size: Some(page_size),
            ..Default::default()
        });
        for i in 0..1_000 {
            sink.candidates
                .lock()
                .unwrap()
                .push(candidate(&fixture_uri(&format!("bench-{i}")), false));
        }
        let backend = Arc::new(FakeBackend {
            delay,
            ..Default::default()
        });
        let mut reconciler = Reconciler::new(config(1_000), sink, registry_with(backend.clone()));
        let started = std::time::Instant::now();
        let report = reconciler.tick().await;
        println!(
            "page_size={page_size} backend_delay_ms={} concurrency=1 cap=1000 elapsed_ms={} pruned={} backend_calls={}",
            delay.as_millis(),
            started.elapsed().as_millis(),
            report.pruned,
            backend.calls().len()
        );
        assert_eq!(report.pruned, 1_000);
        assert_eq!(backend.calls().len(), 1_000);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn t1_empty_candidate_list_is_noop() {
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let mut r = Reconciler::new(config(10), sink.clone(), registry_with(backend.clone()));
    let report = r.tick().await;
    assert_eq!(report, TickReport::default());
}

#[tokio::test(flavor = "current_thread")]
async fn t1b_fresh_scan_gauges_require_a_completed_scan() {
    let sink = FakeSink::new();
    sink.fail_candidate_scan();
    let backend = FakeBackend::new();
    let mut reconciler = Reconciler::new(config(10), sink, registry_with(backend));

    let failure_counters = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    let failed_capture = pplx_space_metrics_emit::test_capture::capture_values_guard();
    let failed_report = reconciler.tick().await;
    let failed_values = failed_capture.finish();
    assert!(failure_counters.finish().iter().any(|counter| {
        counter.name == "snapshot_retention_sweeper.failed"
            && counter.tags.iter().any(|tag| tag == "reason:fresh_scan")
    }));
    assert_eq!(failed_report.scanned, 0);
    let scan_volume = failed_values
        .iter()
        .filter(|value| value.name == "snapshot_retention_sweeper.scan_volume")
        .collect::<Vec<_>>();
    assert_eq!(
        scan_volume.len(),
        1,
        "scan volume must be emitted once per tick"
    );
    assert!(
        scan_volume[0].value.abs() < f64::EPSILON,
        "a failed fresh scan observed no rows"
    );
    assert!(
        failed_values.iter().all(|value| {
            value.name != "snapshot_retention_sweeper.candidates_scanned"
                && value.name != "snapshot_retention_sweeper.rate_limited"
        }),
        "a failed fresh scan must not emit zero-valued liveness gauges: {failed_values:?}"
    );

    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let mut reconciler = Reconciler::new(config(10), sink, registry_with(backend));
    let success_capture = pplx_space_metrics_emit::test_capture::capture_values_guard();
    let success_report = reconciler.tick().await;
    let success_values = success_capture.finish();
    assert_eq!(success_report.scanned, 0);
    for name in [
        "snapshot_retention_sweeper.scan_volume",
        "snapshot_retention_sweeper.claimed_scanned",
        "snapshot_retention_sweeper.candidates_scanned",
        "snapshot_retention_sweeper.rate_limited",
    ] {
        let matching = success_values
            .iter()
            .filter(|value| value.name == name)
            .collect::<Vec<_>>();
        assert_eq!(matching.len(), 1, "{name} must be emitted once");
        assert!(
            matching[0].value.abs() < f64::EPSILON,
            "{name} must report an empty scan"
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn t1c_scan_volume_combines_fresh_and_claimed_rows() {
    let sink = FakeSink::new();
    sink.set_candidates(vec![
        candidate(&fixture_uri("fresh-1"), false),
        candidate(&fixture_uri("fresh-2"), false),
    ]);
    sink.set_claimed(vec![claimed_candidate(&fixture_uri("claimed"))]);
    let backend = FakeBackend::new();
    let mut cfg = config(10);
    cfg.dry_run = true;
    let mut reconciler = Reconciler::new(cfg, sink, registry_with(backend));

    let values_capture = pplx_space_metrics_emit::test_capture::capture_values_guard();
    let report = reconciler.tick().await;
    let values = values_capture.finish();

    assert_eq!(report.scanned, 2);
    assert_eq!(report.claimed_scanned, 1);
    let scan_volume = values
        .iter()
        .filter(|value| value.name == "snapshot_retention_sweeper.scan_volume")
        .collect::<Vec<_>>();
    assert_eq!(
        scan_volume.len(),
        1,
        "scan volume must be emitted once per tick"
    );
    assert!((scan_volume[0].value - 3.0).abs() < f64::EPSILON);
}

#[tokio::test(flavor = "current_thread")]
async fn t1d_claimed_scan_failure_is_loud_and_silences_its_heartbeat() {
    let sink = FakeSink::new();
    sink.fail_claimed_scan();
    let backend = FakeBackend::new();
    let mut reconciler = Reconciler::new(config(10), sink, registry_with(backend));

    let values_capture = pplx_space_metrics_emit::test_capture::capture_values_guard();
    let counter_capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    let report = reconciler.tick().await;
    let counters = counter_capture.finish();
    let values = values_capture.finish();

    assert_eq!(report, TickReport::default());
    assert!(counters.iter().any(|counter| {
        counter.name == "snapshot_retention_sweeper.failed"
            && counter.tags.iter().any(|tag| tag == "reason:claimed_scan")
    }));
    assert!(
        values
            .iter()
            .all(|value| value.name != "snapshot_retention_sweeper.claimed_scanned"),
        "a failed claimed scan must not emit a healthy liveness gauge: {values:?}"
    );
    for name in [
        "snapshot_retention_sweeper.candidates_scanned",
        "snapshot_retention_sweeper.rate_limited",
    ] {
        assert!(
            values.iter().any(|value| value.name == name),
            "fresh work must retain its independent heartbeat: {values:?}"
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn t2_unencrypted_candidate_is_pruned() {
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let c = candidate(&fixture_uri("1"), false);
    backend.set_outcome(
        candidate_route(&c),
        DeletePrefixOutcome::Deleted { count: 4 },
    );
    sink.set_candidates(vec![c.clone()]);
    let mut r = Reconciler::new(config(10), sink.clone(), registry_with(backend.clone()));
    let report = r.tick().await;
    assert_eq!(report.pruned, 1);
    assert_eq!(sink.prune_calls(), vec![c.snapshot_id]);
    assert_eq!(backend.calls(), vec![candidate_route(&c).to_string()]);
}

#[tokio::test(flavor = "current_thread")]
async fn t3_empty_prefix_treated_as_already_gone() {
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let c = candidate(&fixture_uri("1"), false);
    backend.set_outcome(candidate_route(&c), DeletePrefixOutcome::AlreadyGone);
    sink.set_candidates(vec![c.clone()]);
    let mut r = Reconciler::new(config(10), sink.clone(), registry_with(backend.clone()));
    let report = r.tick().await;
    assert_eq!(report.already_gone, 1);
    assert_eq!(report.pruned, 0);
    assert_eq!(sink.prune_calls(), vec![c.snapshot_id]);
}

#[tokio::test(flavor = "current_thread")]
async fn t3b_claimed_row_without_a_location_finalizes_as_already_gone() {
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let mut claimed = claimed_candidate(&fixture_uri("claimed-no-route"));
    claimed.storage_location = None;
    sink.set_claimed(vec![claimed.clone()]);
    let mut reconciler = Reconciler::new(config(10), sink.clone(), registry_with(backend.clone()));

    let report = reconciler.tick().await;

    assert_eq!(report.already_gone, 1);
    assert_eq!(report.resumed, 1);
    assert_eq!(sink.prune_calls(), vec![claimed.snapshot_id]);
    assert!(backend.calls().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn t3c_fresh_row_without_a_location_remains_unclaimed() {
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let mut missing = candidate(&fixture_uri("fresh-missing-route"), false);
    missing.storage_location = None;
    sink.set_candidates(vec![missing.clone()]);
    let mut reconciler = Reconciler::new(config(10), sink.clone(), registry_with(backend.clone()));

    let report = reconciler.tick().await;

    assert_eq!(report.scanned, 1);
    assert_eq!(report.missing_locations, 1);
    assert!(sink.claim_calls().is_empty());
    assert!(sink.prune_calls().is_empty());
    assert!(backend.calls().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn t4_encrypted_row_skipped() {
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    sink.set_candidates(vec![candidate(&fixture_uri("1"), true)]);
    let mut r = Reconciler::new(config(10), sink.clone(), registry_with(backend.clone()));
    let report = r.tick().await;
    assert_eq!(report.skipped_encrypted, 1);
    assert!(sink.prune_calls().is_empty());
    assert!(backend.calls().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn t5_invalid_uri_skips_candidate_before_claim() {
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let c = candidate(&fixture_uri("invalid"), false);
    backend.set_error(candidate_route(&c), FakeErr::InvalidUri);
    sink.set_candidates(vec![c]);
    let mut r = Reconciler::new(config(10), sink.clone(), registry_with(backend.clone()));
    let report = r.tick().await;
    assert_eq!(report.parse_errors, 1);
    assert!(
        backend.calls().is_empty(),
        "the route must validate before the prefix is deleted"
    );
    assert!(
        sink.claim_calls().is_empty(),
        "an invalid route must not be claimed"
    );
    assert!(sink.prune_calls().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn t12b_failed_byte_deletes_still_consume_the_cap() {
    // The cap bounds destructive commitments: a claim that then fails its
    // byte delete has still de-advertised a row, so it must consume the
    // cap — otherwise one transient backend outage lets a single tick
    // claim the whole fetched page instead of `max_per_tick` rows.
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let c1 = candidate(&fixture_uri("1"), false);
    let c2 = candidate(&fixture_uri("2"), false);
    backend.set_error(candidate_route(&c1), FakeErr::Backend("throttled".into()));
    backend.set_error(candidate_route(&c2), FakeErr::Backend("throttled".into()));
    sink.set_candidates(vec![c1.clone(), c2.clone()]);
    let mut r = Reconciler::new(config(1), sink.clone(), registry_with(backend.clone()));
    let report = r.tick().await;
    assert_eq!(report.backend_errors, 1);
    assert_eq!(
        report.rate_limited, 1,
        "the second candidate must be capped"
    );
    assert_eq!(
        sink.claim_calls(),
        vec![c1.snapshot_id],
        "only one claim may commit under max_per_tick = 1"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn t6_transient_backend_error_skips_db_delete() {
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let c = candidate(&fixture_uri("1"), false);
    backend.set_error(candidate_route(&c), FakeErr::Backend("throttled".into()));
    sink.set_candidates(vec![c]);
    let mut r = Reconciler::new(config(10), sink.clone(), registry_with(backend.clone()));
    let report = r.tick().await;
    assert_eq!(report.backend_errors, 1);
    assert!(sink.prune_calls().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn t6a_claimed_backend_error_does_not_log_connection_credentials() {
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let c = claimed_candidate(&fixture_uri("secret"));
    let secret = "https://user:password@example.invalid";
    backend.set_error(candidate_route(&c), FakeErr::Backend(secret.to_string()));
    sink.set_claimed(vec![c]);

    let layer = CapturedEventsLayer::new();
    let events = layer.events();
    let subscriber = tracing_subscriber::registry().with(layer);
    let guard = tracing::subscriber::set_default(subscriber);
    let report = Reconciler::new(config(10), sink, registry_with(backend))
        .tick()
        .await;
    drop(guard);

    assert_eq!(report.backend_errors, 1);
    let captured = events.events();
    let event = captured
        .iter()
        .find(|event| field_value(event, "error_bytes").is_some())
        .expect("backend failure must retain bounded diagnostic metadata");
    assert_eq!(field_value(event, "error_bytes"), Some("37"));
    assert!(
        event.iter().all(|(_, value)| !value.contains(secret)),
        "backend error credentials must not appear in tracing fields: {event:?}"
    );
    assert!(
        field_value(event, "error").is_none(),
        "the raw backend error field must remain absent"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn t7_db_prune_failure_after_reap_is_db_error() {
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let c = candidate(&fixture_uri("1"), false);
    sink.fail(c.snapshot_id);
    sink.set_candidates(vec![c.clone()]);
    let mut r = Reconciler::new(config(10), sink.clone(), registry_with(backend.clone()));
    let report = r.tick().await;
    assert_eq!(report.db_errors, 1);
    assert_eq!(report.pruned, 0);
    assert_eq!(backend.calls().len(), 1, "reap ran before the DB delete");
}

#[tokio::test(flavor = "current_thread")]
async fn t8_refused_claim_skips_without_backend_call() {
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let c = candidate(&fixture_uri("1"), false);
    sink.refuse_claim(c.snapshot_id);
    sink.set_candidates(vec![c.clone()]);
    let mut r = Reconciler::new(config(10), sink.clone(), registry_with(backend.clone()));
    let report = r.tick().await;
    assert_eq!(report.drift_skips, 1);
    assert_eq!(sink.claim_calls(), vec![c.snapshot_id]);
    assert!(
        backend.calls().is_empty(),
        "no destructive delete when the claim is refused"
    );
    assert!(sink.prune_calls().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn t8b_claim_error_is_distinct_from_db_error() {
    // The claim transaction errors. It rolls back cleanly — no blob is
    // reaped and no finalize is attempted — so this must count as
    // `claim_errors`, NOT `db_errors`: the two map to different
    // `failed{reason=...}` series so an on-call can tell a failing claim
    // from a failing post-reap finalize.
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let c = candidate(&fixture_uri("1"), false);
    sink.fail_claim(c.snapshot_id);
    sink.set_candidates(vec![c.clone()]);
    let mut r = Reconciler::new(config(10), sink.clone(), registry_with(backend.clone()));
    let report = r.tick().await;
    assert_eq!(report.claim_errors, 1);
    assert_eq!(report.db_errors, 0, "no post-reap delete was attempted");
    assert_eq!(report.drift_skips, 0);
    assert_eq!(sink.claim_calls(), vec![c.snapshot_id]);
    assert!(
        backend.calls().is_empty(),
        "no destructive delete when the claim transaction fails"
    );
    assert!(sink.prune_calls().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn t8c_claimed_candidate_resumes_without_reclaiming() {
    // A row claimed by a prior tick (or a crashed process) resurfaces via
    // the recovery scan and finishes forward: no second claim, straight
    // to the reap + finalize, counted as both resumed and pruned.
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let c = claimed_candidate(&fixture_uri("1"));
    sink.set_claimed(vec![c.clone()]);
    let mut r = Reconciler::new(config(10), sink.clone(), registry_with(backend.clone()));
    let report = r.tick().await;
    assert_eq!(report.resumed, 1);
    assert_eq!(report.pruned, 1);
    assert!(
        sink.claim_calls().is_empty(),
        "an already-claimed row must not be re-claimed"
    );
    assert_eq!(backend.calls().len(), 1);
    assert_eq!(sink.prune_calls(), vec![c.snapshot_id]);
}

#[tokio::test(flavor = "current_thread")]
async fn t8d_dry_run_parks_claimed_rows_loudly() {
    // Dry run touches nothing, including claims left behind by a previous
    // live configuration: the row stays `deleting` (de-advertised, bytes
    // intact) and is surfaced as a stuck claim rather than finished.
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let mut c = claimed_candidate(&fixture_uri("1"));
    c.storage_location
        .as_mut()
        .expect("test candidate has a storage route")
        .has_encrypted_fields = true;
    sink.set_claimed(vec![c.clone()]);
    let mut cfg = config(10);
    cfg.dry_run = true;
    let mut r = Reconciler::new(cfg, sink.clone(), registry_with(backend.clone()));
    let report = r.tick().await;
    assert_eq!(report.stuck_claims, 1);
    assert_eq!(
        report.skipped_encrypted, 0,
        "dry run must classify the claim as stuck"
    );
    assert_eq!(report.resumed, 0);
    assert_eq!(report.would_prune, 0, "a stuck claim is not a would-prune");
    assert!(sink.claim_calls().is_empty());
    assert!(backend.calls().is_empty());
    assert!(sink.prune_calls().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn t8d_live_encrypted_claim_is_parked_not_benignly_skipped() {
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let mut c = claimed_candidate(&fixture_uri("1"));
    c.storage_location
        .as_mut()
        .expect("test candidate has a storage route")
        .has_encrypted_fields = true;
    sink.set_claimed(vec![c]);
    let mut r = Reconciler::new(config(10), sink.clone(), registry_with(backend.clone()));

    let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    let report = r.tick().await;
    let counters = capture.finish();

    assert_eq!(report.skipped_encrypted, 1);
    assert!(backend.calls().is_empty());
    assert!(sink.prune_calls().is_empty());
    assert!(counters.iter().any(|counter| {
        counter.name == "snapshot_retention_sweeper.failed"
            && counter.tags.iter().any(|tag| tag == "reason:parked_claim")
    }));
    assert!(!counters.iter().any(|counter| {
        counter.name == "snapshot_retention_sweeper.failed"
            && counter
                .tags
                .iter()
                .any(|tag| tag == "reason:encrypted_unsupported")
    }));
}

#[tokio::test(flavor = "current_thread")]
async fn t8g_claimed_scan_reaches_high_watermark_with_alternating_odd_budget() {
    // `max_per_tick = 3` alternates recovery pages of two and one. Epoch
    // completion must follow the cursor to its fixed high-water mark rather
    // than count pages using whichever page size happened to start it.
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let claim_id = |i: u128| SnapshotId::from_uuid(Uuid::from_u128(i + 1));
    let mut claimed: Vec<PruneCandidate> = (0..8u128)
        .map(|i| {
            let uri = format!("s3://{TEST_BUCKET}/parked-{i}");
            backend.set_error(&uri, FakeErr::InvalidUri);
            PruneCandidate {
                snapshot_id: claim_id(i),
                ..claimed_candidate(&uri)
            }
        })
        .collect();
    sink.set_claimed(claimed.clone());
    let mut reconciler = Reconciler::new(config(3), sink.clone(), registry_with(backend.clone()));

    let first = reconciler.tick().await;
    assert_eq!(first.claimed_scanned, 2);
    let tail_uri = format!("s3://{TEST_BUCKET}/next-epoch");
    backend.set_error(&tail_uri, FakeErr::InvalidUri);
    claimed.push(PruneCandidate {
        snapshot_id: SnapshotId::from_uuid(Uuid::from_u128(100)),
        ..claimed_candidate(&tail_uri)
    });
    sink.set_claimed(claimed);

    for (budget, expected_page) in [(3, 1), (5, 3), (1, 0), (3, 2)] {
        reconciler.set_work_limits(NonZeroU32::new(budget).unwrap(), NonZeroU32::MIN);
        assert_eq!(reconciler.tick().await.claimed_scanned, expected_page);
    }

    let calls = backend.calls();
    for i in 0..8u128 {
        let uri = format!("s3://{TEST_BUCKET}/parked-{i}");
        assert_eq!(
            calls.iter().filter(|called| *called == &uri).count(),
            1,
            "every claim inside the starting high-water mark is visited once"
        );
    }
    assert!(
        !calls.contains(&tail_uri),
        "a higher-id claim waits for the next recovery epoch"
    );

    reconciler.tick().await;
    assert_eq!(
        sink.last_claimed_after(),
        Some(None),
        "reaching the high-water mark wraps the next epoch to its oldest claim"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn t8h_one_unit_budget_alternates_recovery_and_fresh_work() {
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let claimed = claimed_candidate(&fixture_uri("claimed"));
    let fresh = candidate(&fixture_uri("fresh"), false);
    sink.set_claimed(vec![claimed.clone()]);
    sink.set_candidates(vec![fresh.clone()]);
    let mut reconciler = Reconciler::new(config(1), sink.clone(), registry_with(backend));

    let first = reconciler.tick().await;
    assert_eq!(first.resumed, 1);
    assert_eq!(first.pruned + first.already_gone, 1);
    assert!(sink.claim_calls().is_empty());

    let second = reconciler.tick().await;
    assert_eq!(second.claimed_scanned, 0);
    assert_eq!(second.pruned + second.already_gone, 1);
    assert_eq!(sink.claim_calls(), vec![fresh.snapshot_id]);
}

#[tokio::test(flavor = "current_thread")]
async fn t9_finalize_already_gone_is_benign_drift() {
    // The snapshot row vanished between the reap and finalize (e.g. a
    // concurrent sandbox-delete cascade). Reaping its blobs was redundant;
    // no prune is counted and the floor isn't breached.
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let c = candidate(&fixture_uri("1"), false);
    sink.mark_gone(c.snapshot_id);
    sink.set_candidates(vec![c.clone()]);
    let mut r = Reconciler::new(config(10), sink.clone(), registry_with(backend.clone()));
    let report = r.tick().await;
    assert_eq!(report.drift_skips, 1);
    assert_eq!(report.pruned, 0);
    assert_eq!(report.floor_breaches, 0);
    assert_eq!(sink.prune_calls(), vec![c.snapshot_id]);
}

#[tokio::test(flavor = "current_thread")]
async fn t9b_floor_breach_still_prunes_but_is_surfaced() {
    // A newer snapshot was deleted concurrently in the reap→finalize
    // window, so the prune dropped the sandbox below keep_n. The row is
    // still removed (its blobs are gone → unrestorable), and the breach
    // is counted distinctly rather than silently leaving a `ready` row.
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let c = candidate(&fixture_uri("1"), false);
    sink.mark_breach(c.snapshot_id);
    sink.set_candidates(vec![c.clone()]);
    let mut r = Reconciler::new(config(10), sink.clone(), registry_with(backend.clone()));
    let report = r.tick().await;
    assert_eq!(report.pruned, 1, "the unrestorable row is still removed");
    assert_eq!(report.floor_breaches, 1);
    assert_eq!(report.marker_breaches, 0);
    assert_eq!(report.drift_skips, 0);
    assert_eq!(sink.prune_calls(), vec![c.snapshot_id]);
}

#[tokio::test(flavor = "current_thread")]
async fn t9c_marker_breach_still_prunes_but_is_surfaced() {
    // The marker changed after the claim and before finalization, so a live
    // restore target was destroyed. The row must still be removed because its
    // blobs are gone, and the breach stays distinct from a keep-N floor breach.
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let c = candidate(&fixture_uri("1"), false);
    sink.mark_marker_breach(c.snapshot_id);
    sink.set_candidates(vec![c.clone()]);
    let mut r = Reconciler::new(config(10), sink.clone(), registry_with(backend.clone()));
    let report = r.tick().await;
    assert_eq!(report.pruned, 1, "the unrestorable row is still removed");
    assert_eq!(report.marker_breaches, 1);
    assert_eq!(report.floor_breaches, 0, "distinct from a floor breach");
    assert_eq!(report.drift_skips, 0);
    assert_eq!(sink.prune_calls(), vec![c.snapshot_id]);
}

#[tokio::test(flavor = "current_thread")]
async fn t10_out_of_scope_candidate_skipped() {
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let c = candidate(&fixture_uri("1"), false);
    backend.set_error(candidate_route(&c), FakeErr::OutOfScope);
    sink.set_candidates(vec![c]);
    let mut r = Reconciler::new(config(10), sink.clone(), registry_with(backend.clone()));
    let report = r.tick().await;
    assert_eq!(report.bucket_out_of_scope, 1);
    assert!(sink.prune_calls().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn t11_unsupported_scheme_candidate_skipped() {
    let sink = FakeSink::new();
    let backend = FakeBackend::new(); // registered under "s3"
    // A gs:// candidate has no registered backend → unsupported scheme,
    // and the s3 fake is never called.
    let c = candidate("gs://some-bucket/path/snap-1", false);
    sink.set_candidates(vec![c]);
    let mut r = Reconciler::new(config(10), sink.clone(), registry_with(backend.clone()));
    let report = r.tick().await;
    assert_eq!(report.unsupported_scheme, 1);
    assert!(backend.calls().is_empty());
    assert!(sink.prune_calls().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn t12_max_per_tick_caps_processing() {
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let rows: Vec<PruneCandidate> = (0..5)
        .map(|i| candidate(&fixture_uri(&i.to_string()), false))
        .collect();
    for c in &rows {
        backend.set_outcome(
            candidate_route(c),
            DeletePrefixOutcome::Deleted { count: 1 },
        );
    }
    sink.set_candidates(rows);
    let mut r = Reconciler::new(config(2), sink.clone(), registry_with(backend.clone()));
    let report = r.tick().await;
    // The tick fetches `2 * max_per_tick` rows (here 4 of the 5 staged),
    // prunes up to `max_per_tick` (2), and rate-limits the rest of what it
    // fetched (2). The 5th row isn't fetched this tick; the cursor picks it
    // up next tick.
    assert_eq!(report.pruned, 2);
    assert_eq!(report.rate_limited, 2);
    // Increasing the budget must continue past the first two rows, even
    // though this fixture retains finalized rows in its candidate list.
    r.set_work_limits(NonZeroU32::new(3).unwrap(), NonZeroU32::new(2).unwrap());
    assert_eq!(r.tick().await.pruned, 3);
    let calls = sink.prune_calls();
    assert_eq!(calls.len(), 5);
    assert_eq!(
        calls.iter().collect::<std::collections::HashSet<_>>().len(),
        5
    );
}

#[tokio::test(flavor = "current_thread")]
async fn t13_keep_n_threaded_through_to_sink() {
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let mut cfg = config(10);
    cfg.keep_n = 7;
    let mut r = Reconciler::new(cfg, sink.clone(), registry_with(backend.clone()));
    let _ = r.tick().await;
    assert_eq!(sink.last_keep_n(), Some(7));
}

#[tokio::test(flavor = "current_thread")]
async fn t14_dry_run_counts_would_prune_without_side_effects() {
    // A candidate that passes the keep-N safety gate is counted as
    // `would_prune` but never reaches the destructive reap or the DB
    // finalize: no backend call, no finalize call, nothing in `pruned`.
    let sink = FakeSink::new();
    let backend = FakeBackend::new();
    let c = candidate(&fixture_uri("1"), false);
    sink.set_candidates(vec![c.clone()]);
    let mut cfg = config(10);
    cfg.dry_run = true;
    let mut r = Reconciler::new(cfg, sink.clone(), registry_with(backend.clone()));
    let report = r.tick().await;
    assert_eq!(report.would_prune, 1);
    assert_eq!(report.pruned, 0);
    assert_eq!(report.already_gone, 0);
    // Dry run stops before the claim: it must not write the `deleting`
    // tombstone, so the count is scan-level by design.
    assert!(
        sink.claim_calls().is_empty(),
        "dry-run must not take the durable claim"
    );
    assert!(
        backend.calls().is_empty(),
        "dry-run performs no S3 list/delete"
    );
    assert!(
        sink.prune_calls().is_empty(),
        "dry-run performs no DB finalize"
    );
}

// -----------------------------------------------------------------
// P — Postgres store
// -----------------------------------------------------------------

#[cfg(test)]
mod postgres {
    use std::collections::BTreeMap;

    use pplx_space_accounts::{OrgId, UserId};
    use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
    use pplx_space_db_test_fixtures::{
        SEED_ORG_ID as SEEDED_ORG_ID, SEED_USER_ID as SEEDED_USER_ID, try_pg_test_db,
    };
    use pplx_space_execution_spec::DiskIoLimits;
    use pplx_space_postgres_pool::Db;
    use pplx_space_public_api::{OperationId, OperationKind, OperationTargetType};
    use pplx_space_public_operation_store::operations::NewOperation;
    use pplx_space_sandbox_model::SandboxId;
    use pplx_space_sandbox_store::restore_source::{
        RestoreSourceMode, RestoreSourcePlacement, RestoreSourceSelection, select_restore_source,
    };
    use pplx_space_sandbox_store::{SandboxCreate, SandboxMetadata};
    use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId};
    use pplx_space_sql_locator::sql;
    use sqlx::PgPool;
    use uuid::Uuid;

    use super::super::store::SnapshotRetentionDbStore;
    use super::super::{
        ClaimOutcome, ClaimRefusalReason, PruneCandidate, PruneFinalize, RetentionSink,
        RetentionStoreError,
    };

    use pplx_space_test_env::TestResult;

    mod disk_artifacts;

    #[tokio::test(flavor = "current_thread")]
    async fn discovery_candidate_cap_keeps_siblings_outside_the_raw_page() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        // A raw page and candidate cap a hundredth of production's 10,000 and
        // 2,000, in the same proportion, so the cap still binds several times
        // inside each raw page.
        const RAW_PAGE: usize = 100;
        const CAP: i64 = 20;
        let history = insert_sandbox(&db.pool).await?;
        // One long history spanning the raw ID page, with ages increasing by
        // id so every sibling probe finds its keeper on the first index row it
        // reads. The two newest rows deliberately tie: the keep floor then has
        // to break the tie on the higher UUID for id `RAW_PAGE` to be a
        // candidate at all, which is what pins the tuple comparison in the
        // probe.
        //
        // Ties are the expensive shape here — with every row tied, the probe
        // for candidate g filters g rows before it finds one that sorts
        // above g, so the scan is quadratic in the history. Two tied rows buy
        // the same tie-break coverage at a constant cost.
        sqlx::query(sql!(
            "INSERT INTO snapshots (id,sandbox_id,type,state,timestamp)
             SELECT ('20000000-0000-7000-8000-' || lpad(to_hex(g),12,'0'))::uuid,
                    $1,'full','ready',
                    NOW() - INTERVAL '14 days' + (LEAST(g,$2) * INTERVAL '1 second')
               FROM generate_series(1,$2 + 1) g"
        ))
        .bind(history)
        .bind(RAW_PAGE as i32)
        .execute(&db.pool)
        .await?;
        // The row that makes this test's name true. Its keeper's id sorts
        // above every id in the first raw page while the candidate itself
        // sorts below all of them, so the first page's eligibility pass has
        // to reach a sibling the page does not contain. Bounding the sibling
        // probe by the page's id range drops this candidate and nothing else;
        // the long history above cannot show that, because by the time
        // paging reaches its late candidates their keeper is inside the
        // window.
        let crossing = insert_sandbox(&db.pool).await?;
        let crossing_candidate =
            SnapshotId::from_uuid(Uuid::from_u128(0x20000000000070008000000000000000));
        let crossing_keeper = Uuid::from_u128(0x2000000000007000800000000000fffe);
        sqlx::query(sql!(
            "INSERT INTO snapshots (id,sandbox_id,type,state,timestamp)
             VALUES ($1,$3,'full','ready',NOW()-INTERVAL '14 days'),
                    ($2,$3,'full','ready',NOW()-INTERVAL '13 days')"
        ))
        .bind(crossing_candidate)
        .bind(crossing_keeper)
        .bind(crossing)
        .execute(&db.pool)
        .await?;
        sqlx::query(sql!(
            "INSERT INTO snapshot_storage_locations (snapshot_id,storage_connection_string)
             SELECT id, 's3://test-bucket/snap/' || id FROM snapshots"
        ))
        .execute(&db.pool)
        .await?;
        let store =
            SnapshotRetentionDbStore::with_raw_page_size(Db::from(db.pool.clone()), RAW_PAGE);
        let mut cursor = None;
        let mut discovered = Vec::new();
        loop {
            let page = store
                .list_candidates(1, CAP, cursor, Some(std::time::Duration::from_secs(604800)))
                .await?;
            assert!(page.candidates.len() as i64 <= CAP);
            if !page.exhausted {
                assert!(page.scanned_through > cursor);
            }
            discovered.extend(page.candidates.into_iter().map(|c| c.snapshot_id));
            cursor = page.scanned_through;
            if page.exhausted {
                break;
            }
        }
        let expected: Vec<SnapshotId> = std::iter::once(crossing_candidate)
            .chain((1..=RAW_PAGE as u128).map(|n| {
                SnapshotId::from_uuid(Uuid::from_u128(0x20000000000070008000000000000000 + n))
            }))
            .collect();
        assert_eq!(discovered, expected);
        let empty = store.list_candidates(1, CAP, cursor, None).await?;
        assert!(empty.candidates.is_empty() && empty.exhausted);
        assert_eq!(empty.scanned_through, None);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn discovery_rechecks_state_after_ids_and_retries_failed_eligibility() -> TestResult {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let sandbox = insert_sandbox(&db.pool).await?;
        let old = SnapshotId::from_uuid(Uuid::from_u128(0x20000000000070008000000000000001));
        let inserted = SnapshotId::from_uuid(Uuid::from_u128(0x20000000000070008000000000000002));
        let newest = SnapshotId::from_uuid(Uuid::from_u128(0x20000000000070008000000000000003));
        insert_snapshot_with_id(&db.pool, sandbox, old, "full", "ready", 1209600).await?;
        insert_snapshot_with_id(&db.pool, sandbox, newest, "full", "ready", 1209500).await?;
        for (fail_read, insert_between) in [(false, false), (true, false), (false, true)] {
            sqlx::query(sql!("UPDATE snapshots SET state = 'ready' WHERE id = $1"))
                .bind(old)
                .execute(&db.pool)
                .await?;
            let armed = Arc::new(AtomicBool::new(false));
            let hook = armed.clone();
            // A one-connection pool holds the connection during this hook,
            // deterministically placing the mutation/fault between the reads.
            let pool = sqlx::postgres::PgPoolOptions::new()
                .max_connections(1)
                .after_release(move |conn, _| {
                    let fire = hook.swap(false, Ordering::SeqCst);
                    Box::pin(async move {
                        if fire {
                            if fail_read {
                                sqlx::query(sql!("SET search_path = pg_catalog"))
                                    .execute(conn)
                                    .await?;
                            } else if insert_between {
                                sqlx::query(sql!(
                                    "INSERT INTO snapshots (id,sandbox_id,type,state,timestamp)
                                     VALUES ($1,$2,'full','ready',NOW()-INTERVAL '14 days')"
                                ))
                                .bind(inserted)
                                .bind(sandbox)
                                .execute(conn)
                                .await?;
                            } else {
                                pplx_space_snapshot_store::retention::claim(conn, old).await?;
                            }
                        }
                        Ok(true)
                    })
                })
                .connect_with((*db.pool.connect_options()).clone())
                .await?;
            armed.store(true, Ordering::SeqCst);
            let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
            let result = store.list_candidates(1, 2000, None, None).await;
            if fail_read {
                let error =
                    result.expect_err("eligibility read must fail without returning progress");
                let error = match error {
                    RetentionStoreError::Database(error) => sqlx::Error::from(error),
                    other => panic!("eligibility read must fail in the database, not {other:?}"),
                };
                assert_eq!(
                    error.as_database_error().and_then(|e| e.code()).as_deref(),
                    Some("42P01")
                );
                sqlx::query(sql!("SET search_path = public"))
                    .execute(&pool)
                    .await?;
                let retry = store.list_candidates(1, 2000, None, None).await?;
                assert_eq!(
                    retry
                        .candidates
                        .iter()
                        .map(|c| c.snapshot_id)
                        .collect::<Vec<_>>(),
                    vec![old]
                );
            } else {
                let page = result?;
                if insert_between {
                    // A concurrent insert inside the ID range was not supplied
                    // by discovery. It becomes visible on the next wrap.
                    assert_eq!(
                        page.candidates
                            .iter()
                            .map(|c| c.snapshot_id)
                            .collect::<Vec<_>>(),
                        vec![old]
                    );
                    let wrapped = store.list_candidates(1, 2000, None, None).await?;
                    assert_eq!(
                        wrapped
                            .candidates
                            .iter()
                            .map(|c| c.snapshot_id)
                            .collect::<Vec<_>>(),
                        vec![old, inserted]
                    );
                } else {
                    assert!(page.candidates.is_empty());
                }
                assert!(page.exhausted && page.scanned_through.is_some());
            }
            pool.close().await;
        }
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn bounded_discovery_crosses_keepers_and_preserves_partial_budget_on_restart()
    -> TestResult {
        let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db_with_max_connections(1).await?
        else {
            return Ok(());
        };
        let pool = &db.pool;
        // Pages a hundredth of production's, so crossing two of them needs a
        // hundredth of the rows.
        const RAW_PAGE: usize = 100;
        // Singleton histories are keepers even though every snapshot is older
        // than TTL. The eligible tail starts beyond two raw discovery pages.
        sqlx::query(sql!(
            "INSERT INTO sandboxes (id, user_id, org_id, network_policy_generation)
             SELECT ('10000000-0000-7000-8000-' || lpad(to_hex(g),12,'0'))::uuid,
                    $1::uuid, $2::uuid, 1 FROM generate_series(1,$3) g"
        ))
        .bind(SEEDED_USER_ID)
        .bind(SEEDED_ORG_ID)
        .bind(2 * RAW_PAGE as i32 + 1)
        .execute(pool)
        .await?;
        sqlx::query(sql!(
            "INSERT INTO snapshots (id,sandbox_id,type,state,timestamp)
             SELECT ('20000000-0000-7000-8000-' || lpad(to_hex(g),12,'0'))::uuid,
                    ('10000000-0000-7000-8000-' || lpad(to_hex(g),12,'0'))::uuid,
                    'full','ready',NOW()-INTERVAL '14 days'
               FROM generate_series(1,$1) g"
        ))
        .bind(2 * RAW_PAGE as i32 + 1)
        .execute(pool)
        .await?;
        sqlx::query(sql!(
            "INSERT INTO snapshot_storage_locations (snapshot_id,storage_connection_string)
             SELECT id, 's3://test-bucket/snap/' || id FROM snapshots"
        ))
        .execute(pool)
        .await?;
        let tail_sandbox = insert_sandbox(pool).await?;
        let mut tail = Vec::new();
        for g in 1..=4 {
            let id = SnapshotId::from_uuid(Uuid::from_u128(0x30000000000070008000000000000000 + g));
            insert_snapshot_with_id(
                pool,
                tail_sandbox,
                id,
                "full",
                "ready",
                1_209_600 - g as i64,
            )
            .await?;
            tail.push(id);
        }
        let ttl = Some(std::time::Duration::from_secs(604_800));
        for mode in ["force_custom_plan", "force_generic_plan"] {
            sqlx::query(sql!("SELECT set_config('plan_cache_mode', $1, false)"))
                .bind(mode)
                .execute(pool)
                .await?;
            let store =
                SnapshotRetentionDbStore::with_raw_page_size(Db::from(pool.clone()), RAW_PAGE);
            let first = store.list_candidates(1, 2, None, ttl).await?;
            assert!(
                first.candidates.is_empty(),
                "the initial keeper prefix is ineligible"
            );
            assert!(!first.exhausted);
            let high = first
                .scanned_through
                .expect("empty eligible pages must advance");
            let restarted = store.list_candidates(1, 2, None, ttl).await?;
            assert_eq!(restarted.scanned_through, Some(high));
            let mut after = Some(high);
            let mut found = Vec::new();
            for _ in 0..10 {
                let page = store.list_candidates(1, 2, after, ttl).await?;
                found.extend(page.candidates.iter().map(|c| c.snapshot_id));
                if page.exhausted {
                    break;
                }
                assert!(page.scanned_through > after);
                after = page.scanned_through;
            }
            assert_eq!(
                found,
                tail[..3],
                "keep-N=1 preserves latest even beyond one-week TTL"
            );

            // A restarted controller traverses multiple empty pages in one tick.
            // Each tick may consume only one of a returned two-candidate batch.
            let mut policy = super::config(1);
            policy.keep_n = 1;
            policy.min_age = ttl;
            policy.dry_run = true;
            let mut reconciler = super::Reconciler::new(
                policy,
                store,
                super::registry_with(super::FakeBackend::new()),
            );
            for expected in &tail[..3] {
                let report = reconciler.tick().await;
                assert_eq!(report.would_prune, 1);
                assert_eq!(
                    reconciler.scan_after,
                    if *expected == tail[2] {
                        None
                    } else {
                        Some(*expected)
                    }
                );
            }
            assert_eq!(reconciler.tick().await.would_prune, 1);
            assert_eq!(reconciler.scan_after, Some(tail[0]));
            let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
            assert!(store.claimed_scan_epoch().await?.is_none());
            claim_snapshot(pool, tail[0]).await?;
            let epoch = store.claimed_scan_epoch().await?.expect("sparse claim");
            assert_eq!(epoch.through, tail[0]);
            let claimed = store.list_claimed(1, None, epoch.through).await?;
            assert_eq!(claimed[0].snapshot_id, tail[0]);
            assert!(
                store
                    .list_claimed(1, Some(tail[0]), epoch.through)
                    .await?
                    .is_empty()
            );
            sqlx::query(sql!("UPDATE snapshots SET state = 'ready' WHERE id = $1"))
                .bind(tail[0])
                .execute(pool)
                .await?;
        }
        Ok(())
    }

    /// Real store/claims/finalization and production deletion cap coverage,
    /// with optional real backend latency via `benchmark_backend_delay`.
    ///
    /// **Main CI only**, gated on `SPACE_CI_MAIN_ONLY_TESTS`. Seeding 100,000
    /// sandbox histories and committing 4,000 claims costs tens of seconds on
    /// every run, while the reconciler tick it exists to exercise is a
    /// fraction of a second of that. Nothing it asserts is unique to the
    /// scale: the delete cap is pinned by `t12_max_per_tick_caps_processing`
    /// and `benchmark_reconciler_sparse_and_dense_backend`, the
    /// discovery/claim/finalize round trip against real Postgres by
    /// `bounded_discovery_crosses_keepers_and_preserves_partial_budget_on_restart`
    /// and the `p3`..`p18` claim tests. What the full-scale run adds is
    /// confidence that the same numbers hold when the planner is working with
    /// production-sized statistics, which is worth one run per merge rather
    /// than one per pull request.
    #[tokio::test(flavor = "current_thread")]
    async fn benchmark_postgres_reconciler_current_and_week_policy() -> TestResult {
        if !super::main_only_tests() {
            // Deliberately not `report_dependency_skip`: every dependency this
            // test needs is present, and a SPACE-TEST-DEP-SKIP marker would
            // be counted by the CI soak audit as missing infrastructure.
            eprintln!(
                "skipping benchmark_postgres_reconciler_current_and_week_policy: \
                 main-CI-only test, set SPACE_CI_MAIN_ONLY_TESTS=1 to run it"
            );
            return Ok(());
        }
        let delay = super::benchmark_backend_delay();
        for (keep_n, sparse, min_age) in [
            (5, true, None),
            (1, false, Some(std::time::Duration::from_secs(604_800))),
        ] {
            let Some(db) = try_pg_test_db().await? else {
                return Ok(());
            };
            let pool = &db.pool;
            let histories = if sparse { 100_000 } else { 1_000 };
            sqlx::query(sql!(
                "INSERT INTO sandboxes(id,user_id,org_id,network_policy_generation)
                 SELECT ('10000000-0000-7000-8000-' || lpad(to_hex(g),12,'0'))::uuid,
                        $1::uuid,$2::uuid,1 FROM generate_series(1,$3::int) g"
            ))
            .bind(SEEDED_USER_ID)
            .bind(SEEDED_ORG_ID)
            .bind(histories)
            .execute(pool)
            .await?;
            sqlx::query(sql!(
                "INSERT INTO snapshots(id,sandbox_id,type,state,timestamp)
                 SELECT ('20000000-0000-7000-8000-' || lpad(to_hex(g),12,'0'))::uuid,
                        ('10000000-0000-7000-8000-' || lpad(to_hex(g),12,'0'))::uuid,
                        'full','ready',NOW()-INTERVAL '14 days'
                   FROM generate_series(1,$1::int) g"
            ))
            .bind(histories)
            .execute(pool)
            .await?;
            sqlx::query(sql!(
                "INSERT INTO snapshots(id,sandbox_id,type,state,timestamp)
                 SELECT space_uuid_v7(),
                        ('10000000-0000-7000-8000-' || lpad(to_hex(g),12,'0'))::uuid,
                        'full','ready',NOW()-INTERVAL '1 day'
                   FROM generate_series(1,$1::int) g CROSS JOIN generate_series(1,$2::int) k
                  WHERE g % $3::int = 0"
            ))
            .bind(histories)
            .bind(keep_n)
            .bind(if sparse { 100 } else { 1 })
            .execute(pool)
            .await?;
            // Explicit ids: the column default is the PL/pgSQL
            // `space_uuid_v7()`, which costs about 8x a `gen_random_uuid()`
            // call and is paid 105,000 times here. Location ids are never
            // ordered on — discovery joins them by `snapshot_id` and the
            // unique constraint keeps the join one-to-one — so the id
            // generator is free to change. The snapshot ids above are not:
            // discovery pages by snapshot id, so their ordering relative to
            // the explicitly numbered rows is part of the fixture.
            sqlx::query(sql!(
                "INSERT INTO snapshot_storage_locations(id,snapshot_id,storage_connection_string)
                 SELECT gen_random_uuid(), id, 's3://test-bucket/snap/' || id FROM snapshots"
            ))
            .execute(pool)
            .await?;
            for query in [
                "ANALYZE snapshots",
                "ANALYZE sandboxes",
                "ANALYZE snapshot_storage_locations",
            ] {
                sqlx::query(sqlx::AssertSqlSafe(sql!(query)))
                    .execute(pool)
                    .await?;
            }
            let backend = std::sync::Arc::new(super::FakeBackend {
                delay,
                ..Default::default()
            });
            let mut policy = super::config(1_000);
            policy.keep_n = u32::try_from(keep_n)?;
            policy.min_age = min_age;
            let mut reconciler = super::Reconciler::new(
                policy,
                SnapshotRetentionDbStore::new(Db::from(pool.clone())),
                super::registry_with(backend.clone()),
            );
            let started = std::time::Instant::now();
            let report = reconciler.tick().await;
            println!(
                "postgres=true sparse={sparse} keep_n={keep_n} ttl={min_age:?} candidate_cap=2000 delete_cap=1000 concurrency=1 backend_ms={} elapsed_ms={} pruned={} backend_calls={}",
                delay.as_millis(),
                started.elapsed().as_millis(),
                report.pruned,
                backend.calls().len()
            );
            assert_eq!(report.pruned, 1_000);
            assert_eq!(backend.calls().len(), 1_000);
            let remaining: i64 = sqlx::query_scalar(sql!("SELECT count(*) FROM snapshots"))
                .fetch_one(pool)
                .await?;
            assert_eq!(
                remaining,
                i64::from(histories) + 1_000 * i64::from(keep_n) - 1_000
            );
        }
        Ok(())
    }

    /// Discovery is advisory and the claim authorizes deletion, so a row a
    /// fixture shows as shielded must also be refused at the claim, as a
    /// protected restore source.
    async fn expect_protected(
        store: &SnapshotRetentionDbStore,
        snapshot_id: SnapshotId,
        keep_n: i64,
    ) -> TestResult {
        assert_eq!(
            store.claim_prune(snapshot_id, keep_n).await?,
            ClaimOutcome::Refused(ClaimRefusalReason::ProtectedRestoreSource),
            "snapshot {snapshot_id}"
        );
        Ok(())
    }

    fn expect_claimed(outcome: ClaimOutcome) -> PruneCandidate {
        match outcome {
            ClaimOutcome::Claimed(candidate) => candidate,
            ClaimOutcome::Refused(reason) => {
                panic!("snapshot prune claim was unexpectedly refused: {reason}")
            }
        }
    }

    async fn insert_sandbox(pool: &PgPool) -> TestResult<SandboxId> {
        let sandbox_id = SandboxId::new();
        let env = BTreeMap::new();
        let metadata = SandboxMetadata::new();
        let auto_lifecycle = AutoLifecyclePolicy::default();
        pplx_space_sandbox_store::insert_unplaced(
            pool,
            &SandboxCreate {
                id: sandbox_id,
                name: None,
                user_id: UserId::from_uuid(SEEDED_USER_ID),
                org_id: OrgId::from_uuid(SEEDED_ORG_ID),
                managed_by: "space",
                template: "retention-template",
                content_hash: "retention-content",
                vcpu: None,
                memory_mib: None,
                disk_mib: None,
                disk_io_limits: DiskIoLimits::default(),
                env: &env,
                metadata: &metadata,
                auto_lifecycle: &auto_lifecycle,
                network_policy_override_json: None,
                egress_profiles: &[],
                activating_client_id: None,
            },
            false,
            None,
            0,
        )
        .await?;
        Ok(sandbox_id)
    }

    /// Claim `ready` snapshot `id` for deletion, `ready -> deleting`, with
    /// the retention claim's last step.
    async fn claim_snapshot(pool: &PgPool, id: SnapshotId) -> TestResult {
        let mut conn = pool.acquire().await?;
        if !pplx_space_snapshot_store::retention::claim(&mut *conn, id).await? {
            return Err(format!("snapshot {id} was not ready to claim").into());
        }
        Ok(())
    }

    /// What a restore of `sandbox_id` selects once its pin is cleared and
    /// `excluded` is pruned. Both happen in a transaction that rolls back.
    async fn unpinned_selection_without(
        pool: &PgPool,
        sandbox_id: SandboxId,
        excluded: Option<SnapshotId>,
    ) -> TestResult<RestoreSourceSelection> {
        unpinned_selection_without_in(pool, sandbox_id, excluded, RestoreSourceMode::NewestFull)
            .await
    }

    /// [`unpinned_selection_without`] under the selection rule `mode`.
    async fn unpinned_selection_without_in(
        pool: &PgPool,
        sandbox_id: SandboxId,
        excluded: Option<SnapshotId>,
        mode: RestoreSourceMode,
    ) -> TestResult<RestoreSourceSelection> {
        let mut tx = pool.begin().await?;
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET current_local_artifact_id = NULL,
                    current_local_artifact_kind = NULL,
                    current_local_artifact_origin = NULL
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(&mut *tx)
        .await?;
        if let Some(excluded) = excluded {
            for statement in [
                "DELETE FROM snapshot_storage_locations WHERE snapshot_id = $1",
                "DELETE FROM snapshots WHERE id = $1",
            ] {
                sqlx::query(sqlx::AssertSqlSafe(sql!(statement)))
                    .bind(excluded)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        let selection =
            select_restore_source(&mut *tx, sandbox_id, mode, RestoreSourcePlacement::Any).await?;
        tx.rollback().await?;
        Ok(selection)
    }

    /// Insert a snapshot dated `age_secs` in the past, plus its storage
    /// location. Callers insert oldest-first so the UUIDv7 ids increase
    /// with recency and agree with the `timestamp DESC` rank ordering.
    async fn insert_snapshot(
        pool: &PgPool,
        sandbox_id: SandboxId,
        snapshot_type: &str,
        state: &str,
        age_secs: i64,
    ) -> TestResult<SnapshotId> {
        let id = SnapshotId::new();
        insert_snapshot_with_id(pool, sandbox_id, id, snapshot_type, state, age_secs).await?;
        Ok(id)
    }

    async fn insert_snapshot_with_id(
        pool: &PgPool,
        sandbox_id: SandboxId,
        id: SnapshotId,
        snapshot_type: &str,
        state: &str,
        age_secs: i64,
    ) -> TestResult {
        sqlx::query(
            "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp)
             VALUES ($1, $2, $3, $4, NOW() - make_interval(secs => $5::BIGINT))",
        )
        .bind(id)
        .bind(sandbox_id)
        .bind(snapshot_type)
        .bind(state)
        .bind(age_secs)
        .execute(pool)
        .await?;
        sqlx::query(
            "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string)
             VALUES ($1, $2)",
        )
        .bind(id)
        .bind(format!("s3://test-bucket/snap/{id}?region=us-east-1"))
        .execute(pool)
        .await?;
        Ok(())
    }

    async fn set_equal_timestamp(pool: &PgPool, ids: &[SnapshotId], age_secs: i64) -> TestResult {
        sqlx::query(
            "UPDATE snapshots
                SET timestamp = NOW() - make_interval(secs => $2::BIGINT)
              WHERE id = ANY($1)",
        )
        .bind(ids)
        .bind(age_secs)
        .execute(pool)
        .await?;
        Ok(())
    }

    async fn ranked_candidate_ids(
        pool: &PgPool,
        keep_n: i64,
        limit: i64,
        after: Option<SnapshotId>,
        min_age: Option<std::time::Duration>,
    ) -> TestResult<Vec<SnapshotId>> {
        let min_age_secs = min_age.map(|duration| duration.as_secs() as i64);
        // Keep the former production CTE intact as a test oracle. Comparing
        // complete pages against it makes semantic drift in the bounded
        // query visible without preserving the full-history scan at runtime.
        Ok(sqlx::query_scalar(
            "WITH ranked AS (
                 SELECT
                     s.id AS snapshot_id,
                     s.timestamp,
                     ROW_NUMBER() OVER (
                         PARTITION BY s.sandbox_id
                         ORDER BY s.timestamp DESC, s.id DESC
                     ) AS rn
                 FROM snapshots s
                 WHERE s.state = 'ready' AND s.type = 'full'
             )
             SELECT r.snapshot_id
             FROM ranked r
             JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = r.snapshot_id
             WHERE r.rn > $1
               AND ($3::UUID IS NULL OR r.snapshot_id > $3)
               AND ($4::BIGINT IS NULL
                    OR r.timestamp < NOW() - make_interval(secs => $4::BIGINT))
             ORDER BY r.snapshot_id ASC
             LIMIT $2",
        )
        .bind(keep_n)
        .bind(limit)
        .bind(after)
        .bind(min_age_secs)
        .fetch_all(pool)
        .await?)
    }

    /// Insert a `ready` full snapshot that carries an artifact identity,
    /// plus its storage location. The schema's identity check requires
    /// `artifact_origin` alongside the id and kind; `suspend` is the
    /// origin a live suspended instance's artifact carries.
    async fn insert_artifact_snapshot(
        pool: &PgPool,
        sandbox_id: SandboxId,
        age_secs: i64,
        artifact_id: Uuid,
        artifact_kind: &str,
    ) -> TestResult<SnapshotId> {
        insert_typed_artifact_snapshot(
            pool,
            sandbox_id,
            "full",
            age_secs,
            artifact_id,
            (artifact_kind, "suspend"),
        )
        .await
    }

    /// [`insert_artifact_snapshot`] with the snapshot type and the artifact's
    /// `(kind, origin)` chosen by the caller.
    async fn insert_typed_artifact_snapshot(
        pool: &PgPool,
        sandbox_id: SandboxId,
        snapshot_type: &str,
        age_secs: i64,
        artifact_id: Uuid,
        (artifact_kind, artifact_origin): (&str, &str),
    ) -> TestResult<SnapshotId> {
        // Reuse `insert_snapshot` so both helpers share one storage-location
        // shape; only the artifact identity is layered on afterwards.
        let id = insert_snapshot(pool, sandbox_id, snapshot_type, "ready", age_secs).await?;
        sqlx::query(
            "UPDATE snapshots
                SET local_artifact_id = $2,
                    artifact_kind = $3,
                    artifact_origin = $4
              WHERE id = $1",
        )
        .bind(id)
        .bind(artifact_id)
        .bind(artifact_kind)
        .bind(artifact_origin)
        .execute(pool)
        .await?;
        Ok(id)
    }

    /// Point the sandbox's current-artifact marker at `artifact_id`, the
    /// identity a suspended restore resolves its source snapshot by.
    async fn pin_current_artifact(
        pool: &PgPool,
        sandbox_id: SandboxId,
        artifact_id: Uuid,
        artifact_kind: &str,
    ) -> TestResult<()> {
        pin_artifact(pool, sandbox_id, artifact_id, (artifact_kind, "suspend")).await
    }

    /// [`pin_current_artifact`] with the marker's `(kind, origin)` chosen by
    /// the caller.
    async fn pin_artifact(
        pool: &PgPool,
        sandbox_id: SandboxId,
        artifact_id: Uuid,
        (artifact_kind, artifact_origin): (&str, &str),
    ) -> TestResult<()> {
        let mut conn = pool.acquire().await?;
        pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
            &mut *conn,
            sandbox_id,
            Some((
                LocalArtifactId::from_uuid(artifact_id),
                artifact_kind.parse::<ArtifactKind>()?,
            )),
            artifact_origin.parse::<ArtifactOrigin>()?,
        )
        .await?;
        Ok(())
    }

    async fn snapshot_state(pool: &PgPool, id: SnapshotId) -> TestResult<Option<String>> {
        Ok(pplx_space_snapshot_store::get(pool, id)
            .await?
            .map(|snapshot| snapshot.state().as_str().to_owned()))
    }

    async fn snapshot_exists(pool: &PgPool, id: SnapshotId) -> TestResult<bool> {
        Ok(pplx_space_snapshot_store::get(pool, id).await?.is_some())
    }

    /// Whether `snapshot_id` has a storage location. A location can't
    /// outlive its snapshot (the foreign key restricts the delete), and a
    /// snapshot has at most one, so the snapshot read carries it.
    async fn location_exists(pool: &PgPool, snapshot_id: SnapshotId) -> TestResult<bool> {
        Ok(pplx_space_snapshot_store::get(pool, snapshot_id)
            .await?
            .is_some_and(|snapshot| snapshot.storage_location().is_some()))
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p1_candidate_probe_matches_rank_at_keep_floor() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;

        let mut expected = Vec::new();
        let mut six_snapshot_sandbox = None;
        for count in 0_i64..=8 {
            let sandbox = insert_sandbox(pool).await?;
            if count == 6 {
                six_snapshot_sandbox = Some(sandbox);
            }
            let mut ids = Vec::new();
            for age in (1_i64..=count).rev().map(|rank| rank * 100) {
                ids.push(insert_snapshot(pool, sandbox, "full", "ready", age).await?);
            }
            expected.extend(ids.into_iter().take(usize::try_from((count - 5).max(0))?));
        }

        // These rows are interleaved with the ready/full history but
        // neither count toward the keep floor nor become candidates.
        let six_snapshot_sandbox = six_snapshot_sandbox.expect("six-snapshot fixture is present");
        insert_snapshot(pool, six_snapshot_sandbox, "full", "creating", 25).await?;
        insert_snapshot(pool, six_snapshot_sandbox, "full", "failed", 20).await?;
        insert_snapshot(pool, six_snapshot_sandbox, "disk", "ready", 15).await?;

        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        let candidates = store.list_candidates(5, 100, None, None).await?.candidates;
        let got: Vec<SnapshotId> = candidates.iter().map(|c| c.snapshot_id).collect();
        let ranked = ranked_candidate_ids(pool, 5, 100, None, None).await?;

        expected.sort_unstable();
        assert_eq!(got, expected);
        assert_eq!(got, ranked);
        assert!(candidates.iter().all(|c| c.age_secs > 0));
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p2_candidate_probe_preserves_ties_age_and_pagination() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;

        // All six snapshots have the same timestamp. The UUID is the
        // deterministic tie-breaker, so the lowest UUID is the only row
        // outside a keep-five set.
        let tie_sandbox = insert_sandbox(pool).await?;
        let tie_ids: Vec<SnapshotId> = (1..=6)
            .map(|n| SnapshotId::from_uuid(Uuid::from_u128(n)))
            .collect();
        for id in &tie_ids {
            insert_snapshot_with_id(pool, tie_sandbox, *id, "full", "ready", 7200).await?;
        }
        set_equal_timestamp(pool, &tie_ids, 7200).await?;

        // The candidate is old enough, while all five newer siblings are
        // younger than the grace period. Age applies only to the candidate;
        // the young siblings must still satisfy the keep-five floor.
        let mixed_age_sandbox = insert_sandbox(pool).await?;
        let old_candidate = insert_snapshot(pool, mixed_age_sandbox, "full", "ready", 7200).await?;
        for age in [50, 40, 30, 20, 10] {
            insert_snapshot(pool, mixed_age_sandbox, "full", "ready", age).await?;
        }

        // Two more old candidates make the first page full and the second
        // page short. A separate all-young history proves that an otherwise
        // eligible candidate is excluded by its own age.
        let paged_sandbox = insert_sandbox(pool).await?;
        let mut paged_ids = Vec::new();
        for age in [7700, 7600, 7500, 7400, 7300, 7200, 7100] {
            paged_ids.push(insert_snapshot(pool, paged_sandbox, "full", "ready", age).await?);
        }
        let young_sandbox = insert_sandbox(pool).await?;
        for age in [60, 50, 40, 30, 20, 10] {
            insert_snapshot(pool, young_sandbox, "full", "ready", age).await?;
        }

        let min_age = Some(std::time::Duration::from_secs(3600));
        let mut expected = [tie_ids[0], old_candidate, paged_ids[0], paged_ids[1]];
        expected.sort_unstable();

        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        let first_page = store.list_candidates(5, 3, None, min_age).await?.candidates;
        let first_ids: Vec<SnapshotId> = first_page
            .iter()
            .map(|candidate| candidate.snapshot_id)
            .collect();
        assert_eq!(first_ids, expected[..3]);
        assert_eq!(
            first_ids,
            ranked_candidate_ids(pool, 5, 3, None, min_age).await?
        );

        let after = first_ids.last().copied();
        let second_page = store
            .list_candidates(5, 3, after, min_age)
            .await?
            .candidates;
        let second_ids: Vec<SnapshotId> = second_page
            .iter()
            .map(|candidate| candidate.snapshot_id)
            .collect();
        assert_eq!(second_ids, expected[3..]);
        assert_eq!(
            second_ids,
            ranked_candidate_ids(pool, 5, 3, after, min_age).await?
        );
        assert_eq!(first_page.len(), 3, "the first page must reach its limit");
        assert_eq!(second_page.len(), 1, "the final page must be short");
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p3_claim_prune_enforces_the_keep_n_floor() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        let oldest = insert_snapshot(pool, sandbox, "full", "ready", 400).await?;
        let second = insert_snapshot(pool, sandbox, "full", "ready", 300).await?;
        let third = insert_snapshot(pool, sandbox, "full", "ready", 200).await?;
        insert_snapshot(pool, sandbox, "full", "ready", 100).await?;

        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        expect_claimed(store.claim_prune(oldest, 2).await?);
        expect_claimed(store.claim_prune(second, 2).await?);
        assert_eq!(
            store.claim_prune(third, 2).await?,
            ClaimOutcome::Refused(ClaimRefusalReason::KeepNFloor)
        );
        assert_eq!(
            snapshot_state(pool, oldest).await?.as_deref(),
            Some("deleting")
        );
        assert_eq!(snapshot_state(pool, third).await?.as_deref(), Some("ready"));
        assert!(location_exists(pool, oldest).await?);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p3b_unusable_newer_snapshot_does_not_satisfy_keep_floor() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        for orphaned in [false, true] {
            let sandbox = insert_sandbox(pool).await?;
            let durable = insert_snapshot(pool, sandbox, "full", "ready", 200).await?;
            let unusable = insert_snapshot(pool, sandbox, "full", "ready", 100).await?;
            if orphaned {
                sqlx::query(
                    "UPDATE snapshot_storage_locations SET orphaned_at = NOW() WHERE snapshot_id = $1",
                )
                .bind(unusable)
                .execute(pool)
                .await?;
            } else {
                sqlx::query("DELETE FROM snapshot_storage_locations WHERE snapshot_id = $1")
                    .bind(unusable)
                    .execute(pool)
                    .await?;
            }

            let candidates = store.list_candidates(1, 100, None, None).await?.candidates;
            assert!(
                candidates
                    .iter()
                    .all(|candidate| candidate.snapshot_id != durable),
                "an unusable sibling cannot authorize pruning the last durable copy"
            );
            assert_eq!(
                store.claim_prune(durable, 1).await?,
                ClaimOutcome::Refused(ClaimRefusalReason::KeepNFloor)
            );
            assert_eq!(
                snapshot_state(pool, durable).await?.as_deref(),
                Some("ready")
            );
            assert!(location_exists(pool, durable).await?);
            if orphaned {
                sqlx::query(
                    "UPDATE snapshot_storage_locations SET orphaned_at = NULL WHERE snapshot_id = $1",
                )
                .bind(unusable)
                .execute(pool)
                .await?;
                assert!(
                    store
                        .list_candidates(1, 100, None, None)
                        .await?
                        .candidates
                        .iter()
                        .any(|candidate| candidate.snapshot_id == durable)
                );
                assert!(matches!(
                    store.claim_prune(durable, 1).await?,
                    ClaimOutcome::Claimed(_)
                ));
            }
        }
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p4_finalize_deletes_snapshot_and_storage_location() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        let oldest = insert_artifact_snapshot(pool, sandbox, 300, Uuid::now_v7(), "full").await?;
        insert_snapshot(pool, sandbox, "full", "ready", 200).await?;
        insert_snapshot(pool, sandbox, "full", "ready", 100).await?;

        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        // Protocol order: claim (de-advertise) first, finalize after the
        // (out-of-band) reap.
        expect_claimed(store.claim_prune(oldest, 2).await?);
        assert_eq!(
            store.finalize_prune(oldest, 2).await?,
            PruneFinalize::Pruned {
                floor_ok: true,
                marker_ok: true
            }
        );
        assert!(!snapshot_exists(pool, oldest).await?);
        assert!(!location_exists(pool, oldest).await?);
        // A second finalize of the now-gone row is a benign no-op — the
        // crash-after-byte-delete recovery shape.
        assert_eq!(
            store.finalize_prune(oldest, 2).await?,
            PruneFinalize::AlreadyGone
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p4b_finalize_refuses_an_unclaimed_snapshot() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        let snapshot = insert_snapshot(pool, sandbox, "full", "ready", 300).await?;
        insert_snapshot(pool, sandbox, "full", "ready", 100).await?;

        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        assert_eq!(
            store.finalize_prune(snapshot, 1).await?,
            PruneFinalize::NotClaimed
        );
        assert_eq!(
            snapshot_state(pool, snapshot).await?.as_deref(),
            Some("ready")
        );
        assert!(location_exists(pool, snapshot).await?);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p5_finalize_below_floor_still_deletes_and_reports_breach() -> TestResult {
        // Regression for the reap→finalize race: even when fewer than
        // `keep_n` newer ready snapshots remain (a newer one was deleted
        // concurrently after the reap was authorized), finalize must still
        // delete the now-unrestorable row — never leave a `ready` row with
        // no backing storage — and report the floor breach.
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        let oldest = insert_snapshot(pool, sandbox, "full", "ready", 300).await?;
        insert_snapshot(pool, sandbox, "full", "ready", 200).await?;
        insert_snapshot(pool, sandbox, "full", "ready", 100).await?;

        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        // The claim passes at keep_n = 2 with two newer ready siblings...
        expect_claimed(store.claim_prune(oldest, 2).await?);
        // ...then finalize re-counts at keep_n = 5 (standing in for an
        // external deleter shrinking the keep-set in the claim→finalize
        // window) → floor breached, yet the unrestorable row is still
        // removed.
        assert_eq!(
            store.finalize_prune(oldest, 5).await?,
            PruneFinalize::Pruned {
                floor_ok: false,
                marker_ok: true
            }
        );
        assert!(!snapshot_exists(pool, oldest).await?);
        assert!(!location_exists(pool, oldest).await?);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p6_pinned_current_artifact_is_never_a_candidate() -> TestResult {
        // A suspended sandbox restores by *exact artifact identity*, not by
        // recency: its marker names the snapshot restore will load, and the
        // suspended selector has no newest-snapshot fallback. Recency rank
        // alone would surface that snapshot once `keep_n` newer ones exist,
        // and pruning it destroys the sandbox's only restore source.
        //
        // The newer rows here deliberately carry *no* artifact identity
        // while the sandbox *is* marked. That is the mirror of `p8` and the
        // only place the guard's `sn.local_artifact_id IS NOT NULL` arm is
        // exercised through the real query: without it those rows compare
        // `NULL = <uuid>` → NULL, and `NOT NULL` filters them out of the
        // candidate set instead of keeping them. Don't "simplify" this into
        // `p9` — that test gives every row an identity and loses this case.
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        let pinned_artifact = Uuid::now_v7();
        // Oldest-first. The oldest row carries the artifact the sandbox is
        // pinned to, so it is the oldest of five and has four newer ready
        // full siblings — well past keep_n=2.
        let pinned = insert_artifact_snapshot(pool, sandbox, 500, pinned_artifact, "full").await?;
        let mut newer = Vec::new();
        for age in [400, 300, 200, 100] {
            newer.push(insert_snapshot(pool, sandbox, "full", "ready", age).await?);
        }
        pin_current_artifact(pool, sandbox, pinned_artifact, "full").await?;

        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        let candidates = store.list_candidates(2, 100, None, None).await?.candidates;
        let got: Vec<SnapshotId> = candidates.iter().map(|c| c.snapshot_id).collect();

        assert!(
            !got.contains(&pinned),
            "the sandbox's tracked current-artifact restore target must never \
             be a prune candidate, got {got:?}"
        );
        // The guard is targeted, not a blanket per-sandbox exemption: the
        // other out-of-keep-set snapshots stay prunable.
        for id in [newer[0], newer[1]] {
            assert!(got.contains(&id), "unpinned old snapshot {id} should prune");
        }
        assert_eq!(got.len(), 2);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p7_claim_prune_refuses_the_pinned_current_artifact() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        let pinned_artifact = Uuid::now_v7();
        let pinned = insert_artifact_snapshot(pool, sandbox, 500, pinned_artifact, "full").await?;
        for age in [400, 300, 200, 100] {
            insert_snapshot(pool, sandbox, "full", "ready", age).await?;
        }

        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        pin_current_artifact(pool, sandbox, pinned_artifact, "full").await?;
        assert_eq!(
            store.claim_prune(pinned, 2).await?,
            ClaimOutcome::Refused(ClaimRefusalReason::ProtectedRestoreSource)
        );
        assert_eq!(
            snapshot_state(pool, pinned).await?.as_deref(),
            Some("ready")
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p7b_claim_revalidates_marker_after_waiting_for_the_sandbox_lock() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        let artifact = Uuid::now_v7();
        let candidate = insert_artifact_snapshot(pool, sandbox, 500, artifact, "full").await?;
        for age in [400, 300, 200, 100] {
            insert_snapshot(pool, sandbox, "full", "ready", age).await?;
        }

        let mut marker_writer = pool.begin().await?;
        pplx_space_sandbox_store::row_locks::lock_id(&mut *marker_writer, sandbox)
            .await?
            .expect("the sandbox exists");

        let claim_pool = pool.clone();
        let claim = tokio::spawn(async move {
            SnapshotRetentionDbStore::new(Db::from(claim_pool))
                .claim_prune(candidate, 2)
                .await
        });
        tokio::task::yield_now().await;
        assert!(
            !claim.is_finished(),
            "the claim must wait behind the marker writer's sandbox lock"
        );

        pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
            &mut *marker_writer,
            sandbox,
            Some((LocalArtifactId::from_uuid(artifact), ArtifactKind::Full)),
            ArtifactOrigin::Suspend,
        )
        .await?;
        marker_writer.commit().await?;

        let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), claim).await???;
        assert_eq!(
            outcome,
            ClaimOutcome::Refused(ClaimRefusalReason::ProtectedRestoreSource)
        );
        assert_eq!(
            snapshot_state(pool, candidate).await?.as_deref(),
            Some("ready"),
            "post-wait revalidation must refuse before committing the claim"
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p8_markerless_sandbox_still_prunes_its_old_artifacts() -> TestResult {
        // Rollout-skew rows carry artifact identities on their snapshots but
        // a NULL marker. The guard must not over-match: a NULL marker shields
        // nothing, otherwise the sweep silently stops reclaiming anything.
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        let oldest = insert_artifact_snapshot(pool, sandbox, 500, Uuid::now_v7(), "full").await?;
        for age in [400, 300] {
            insert_artifact_snapshot(pool, sandbox, age, Uuid::now_v7(), "full").await?;
        }

        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        let got: Vec<SnapshotId> = store
            .list_candidates(2, 100, None, None)
            .await?
            .candidates
            .iter()
            .map(|c| c.snapshot_id)
            .collect();
        assert_eq!(got, vec![oldest], "markerless rows keep pruning by recency");
        expect_claimed(store.claim_prune(oldest, 2).await?);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p9_marker_shields_only_its_exact_artifact_identity() -> TestResult {
        // The marker is matched on (id, kind) exactly, mirroring how the
        // restore selector resolves it. A different artifact id, or the same
        // id under a different kind, is a different artifact and stays
        // prunable — otherwise one marker would shield unrelated snapshots.
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        let pinned_artifact = Uuid::now_v7();
        let other_artifact = Uuid::now_v7();
        // Same artifact id as the marker but kind `disk`, so it is a
        // different artifact identity and must not be shielded.
        let wrong_kind =
            insert_artifact_snapshot(pool, sandbox, 600, pinned_artifact, "disk").await?;
        let wrong_id = insert_artifact_snapshot(pool, sandbox, 500, other_artifact, "full").await?;
        let pinned = insert_artifact_snapshot(pool, sandbox, 400, pinned_artifact, "full").await?;
        for age in [300, 200] {
            insert_snapshot(pool, sandbox, "full", "ready", age).await?;
        }
        pin_current_artifact(pool, sandbox, pinned_artifact, "full").await?;

        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        let got: Vec<SnapshotId> = store
            .list_candidates(2, 100, None, None)
            .await?
            .candidates
            .iter()
            .map(|c| c.snapshot_id)
            .collect();
        assert!(
            !got.contains(&pinned),
            "exact marker match must be shielded"
        );
        assert!(
            got.contains(&wrong_kind),
            "same artifact id under a different kind is a different artifact"
        );
        assert!(got.contains(&wrong_id), "unrelated artifact stays prunable");
        expect_claimed(store.claim_prune(wrong_kind, 2).await?);
        expect_claimed(store.claim_prune(wrong_id, 2).await?);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p11_restoring_retry_source_is_shielded_from_pruning() -> TestResult {
        // A row already in `restoring` does NOT restore by marker — it
        // retries from the pre-restore source window, deliberately ignoring
        // later artifacts a failed restore branch published after the row
        // entered `restoring`. Those later artifacts still count toward the
        // retention rank, so once `keep_n` of them pile up the retry's actual
        // source falls outside the keep-set. Recency rank plus the marker
        // guard alone would prune it and strand a sandbox mid-restore.
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        // The pre-restore source, taken after the last placement move.
        let retry_source =
            insert_artifact_snapshot(pool, sandbox, 5000, Uuid::now_v7(), "full").await?;
        // Restore claims the row. The marker points at a *different* artifact
        // than the retry source — which is precisely why the marker guard
        // does not cover this case.
        sqlx::query(
            "UPDATE sandboxes
                SET lifecycle = 'restoring',
                    placement_changed_at = NOW() - make_interval(secs => 6000),
                    current_local_artifact_id = $2,
                    current_local_artifact_kind = 'full',
                    current_local_artifact_origin = 'suspend'
              WHERE id = $1",
        )
        .bind(sandbox)
        .bind(Uuid::now_v7())
        .execute(pool)
        .await?;
        // `sandboxes_touch_lifecycle_changed_at` forces `lifecycle_changed_at`
        // to NOW() on any lifecycle change, so backdate it in a second update
        // that leaves `lifecycle` alone (the trigger only fires when the
        // lifecycle value actually changes). Without this the restore claim
        // would be "now" and no snapshot could postdate it.
        sqlx::query(
            "UPDATE sandboxes
                SET lifecycle_changed_at = NOW() - make_interval(secs => 4000)
              WHERE id = $1",
        )
        .bind(sandbox)
        .execute(pool)
        .await?;
        // Five later artifacts published by failed restore branches — all
        // postdating the restore claim, so the retry window excludes them
        // while the retention rank still counts them, pushing the real source
        // out to rank 6.
        let mut failed_branch = Vec::new();
        for age in [900, 800, 700, 600, 500] {
            failed_branch
                .push(insert_artifact_snapshot(pool, sandbox, age, Uuid::now_v7(), "full").await?);
        }

        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        let got: Vec<SnapshotId> = store
            .list_candidates(5, 100, None, None)
            .await?
            .candidates
            .iter()
            .map(|c| c.snapshot_id)
            .collect();
        assert!(
            !got.contains(&retry_source),
            "the pre-restore retry source must not be a candidate, got {got:?}"
        );
        assert_eq!(
            store.claim_prune(retry_source, 5).await?,
            ClaimOutcome::Refused(ClaimRefusalReason::ProtectedRestoreSource),
            "the pre-restore retry source must not be claimed for deletion"
        );
        // The failed-branch artifacts sit inside the keep-set, so nothing is
        // prunable here at all.
        for id in failed_branch {
            assert!(!got.contains(&id), "keep-set row {id} should not prune");
        }
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p11_pre_placement_evidence_the_retry_ranks_by_is_shielded() -> TestResult {
        // The retry's window starts at the placement, but it ranks the
        // window's captures against pre-claim captures from before it. P, a
        // generation-5 capture from before the placement, keeps the window's
        // generation-5 capture G from ranking the unstamped U, so the retry
        // refuses. A generation-6 capture after the claim ranks U in the full
        // history, which lifts every other guard on P. Pruned, P would let G
        // rank U, and the same retry would load G with the claim unchanged.
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        let mut captures = Vec::new();
        for (age, generation) in [(7000, Some(5_i64)), (5500, None), (5000, Some(5))] {
            let id = insert_artifact_snapshot(pool, sandbox, age, Uuid::now_v7(), "full").await?;
            sqlx::query(sql!("UPDATE snapshots SET generation = $2 WHERE id = $1"))
                .bind(id)
                .bind(generation)
                .execute(pool)
                .await?;
            captures.push(id);
        }
        let pre_placement = captures[0];
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET lifecycle = 'restoring',
                    placement_changed_at = NOW() - make_interval(secs => 6000)
              WHERE id = $1"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET lifecycle_changed_at = NOW() - make_interval(secs => 4000)
              WHERE id = $1"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
        for age in [900, 800] {
            let id = insert_artifact_snapshot(pool, sandbox, age, Uuid::now_v7(), "full").await?;
            sqlx::query(sql!("UPDATE snapshots SET generation = 6 WHERE id = $1"))
                .bind(id)
                .execute(pool)
                .await?;
        }

        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        let got: Vec<SnapshotId> = store
            .list_candidates(2, 100, None, None)
            .await?
            .candidates
            .iter()
            .map(|c| c.snapshot_id)
            .collect();
        assert!(
            !got.contains(&pre_placement),
            "the pre-placement capture the retry ranks by must not be a candidate, got {got:?}"
        );
        assert_eq!(
            store.claim_prune(pre_placement, 2).await?,
            ClaimOutcome::Refused(ClaimRefusalReason::ProtectedRestoreSource),
        );
        // P decides the retry: with it, the retry refuses; pruned, G ranks U
        // and the retry would load G with the claim unchanged.
        assert_eq!(
            unpinned_selection_without_in(pool, sandbox, None, RestoreSourceMode::Retry).await?,
            RestoreSourceSelection::Unordered,
            "with the pre-placement capture"
        );
        let without = unpinned_selection_without_in(
            pool,
            sandbox,
            Some(pre_placement),
            RestoreSourceMode::Retry,
        )
        .await?;
        assert!(
            matches!(
                &without,
                RestoreSourceSelection::Selected(source) if source.snapshot_id == captures[2]
            ),
            "without the pre-placement capture: {without:?}"
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p14_markerless_latest_capture_is_shielded_from_later_re_uploads() -> TestResult {
        // An unpinned suspended sandbox restores its latest capture by
        // generation, but the rank counts registration order. Two re-uploads
        // of an older capture (generation 3), registered after the first two
        // rows, push those out of a keep-set of two; pruning the restore's
        // pick would leave it older bytes. Each case lists the snapshots
        // oldest first and which of the first two may still be pruned.
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        type Row = (Option<i64>, &'static str);
        let cases: [(&str, &str, [Row; 5], [bool; 2]); 5] = [
            // The latest capture, generation 5, is kept; generation 4 prunes.
            (
                "re-upload",
                "suspended",
                [
                    (Some(4), "ready"),
                    (Some(5), "ready"),
                    (None, "skip"),
                    (Some(3), "ready"),
                    (Some(3), "ready"),
                ],
                [true, false],
            ),
            // A node recovering a started sandbox's runtime restores the
            // same capture.
            (
                "started",
                "started",
                [
                    (Some(4), "ready"),
                    (Some(5), "ready"),
                    (None, "skip"),
                    (Some(3), "ready"),
                    (Some(3), "ready"),
                ],
                [true, false],
            ),
            // The row without a generation registered after generation 5 and no later
            // execution's capture followed it, so the history is unordered
            // and the restore refuses it: both sides are kept for an
            // operator to choose between.
            (
                "mixed",
                "suspended",
                [
                    (Some(5), "ready"),
                    (None, "ready"),
                    (None, "skip"),
                    (Some(3), "ready"),
                    (Some(3), "ready"),
                ],
                [false, false],
            ),
            // A failed upload of generation 6 outranks generation 5, so the
            // unpinned restore refuses it until an operator pins a capture or
            // generation 6 is re-uploaded. Generation 5 stays shielded: it's
            // the latest ready copy, which a pin can load.
            (
                "failed-later-upload",
                "suspended",
                [
                    (Some(4), "ready"),
                    (Some(5), "ready"),
                    (Some(6), "failed"),
                    (Some(3), "ready"),
                    (Some(3), "ready"),
                ],
                [true, false],
            ),
            // No generation anywhere: the restore loads the latest capture,
            // which the rank keeps too.
            (
                "no-generation",
                "suspended",
                [
                    (None, "ready"),
                    (None, "ready"),
                    (None, "skip"),
                    (None, "ready"),
                    (None, "ready"),
                ],
                [true, true],
            ),
        ];
        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        for (case, lifecycle, rows, prunable) in cases {
            let sandbox = insert_sandbox(pool).await?;
            sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
                .bind(sandbox)
                .bind(lifecycle)
                .execute(pool)
                .await?;
            let mut ids = Vec::new();
            for (age, (generation, state)) in [600, 500, 450, 400, 300].into_iter().zip(rows) {
                if state == "skip" {
                    continue;
                }
                let id =
                    insert_artifact_snapshot(pool, sandbox, age, Uuid::now_v7(), "full").await?;
                sqlx::query(sql!(
                    "UPDATE snapshots SET generation = $2, state = $3 WHERE id = $1"
                ))
                .bind(id)
                .bind(generation)
                .bind(state)
                .execute(pool)
                .await?;
                ids.push(id);
            }
            let candidates: Vec<SnapshotId> = store
                .list_candidates(2, 100, None, None)
                .await?
                .candidates
                .iter()
                .map(|c| c.snapshot_id)
                .collect();
            for (id, prunable) in ids[..2].iter().zip(prunable) {
                assert_eq!(
                    candidates.contains(id),
                    prunable,
                    "{case}: snapshot {id} prunable"
                );
                if !prunable {
                    assert_eq!(
                        store.claim_prune(*id, 2).await?,
                        ClaimOutcome::Refused(ClaimRefusalReason::ProtectedRestoreSource),
                        "{case}: snapshot {id} must not be claimed for deletion"
                    );
                }
            }
            // A claim changes the catalog, so the prunable rows are claimed
            // once every row has been checked.
            for (id, prunable) in ids[..2].iter().zip(prunable) {
                if prunable {
                    expect_claimed(store.claim_prune(*id, 2).await?);
                }
            }
        }

        // With no generation anywhere, two re-uploads of capture A's artifact
        // registered after capture B push B out of the keep-set. The restore
        // still loads B, by its capture's first registration, so B is kept.
        // So is A's first backup, which anchors that registration: pruned,
        // A's re-uploads would sort as a capture newer than B.
        let sandbox = insert_sandbox(pool).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = 'suspended' WHERE id = $1"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
        let a = Uuid::now_v7();
        let a_first = insert_artifact_snapshot(pool, sandbox, 600, a, "full").await?;
        let b = insert_artifact_snapshot(pool, sandbox, 500, Uuid::now_v7(), "full").await?;
        insert_artifact_snapshot(pool, sandbox, 400, a, "full").await?;
        insert_artifact_snapshot(pool, sandbox, 300, a, "full").await?;
        let candidates: Vec<SnapshotId> = store
            .list_candidates(2, 100, None, None)
            .await?
            .candidates
            .iter()
            .map(|c| c.snapshot_id)
            .collect();
        assert!(!candidates.contains(&a_first), "{candidates:?}");
        expect_protected(&store, a_first, 2).await?;
        assert!(!candidates.contains(&b), "{candidates:?}");
        assert_eq!(
            store.claim_prune(b, 2).await?,
            ClaimOutcome::Refused(ClaimRefusalReason::ProtectedRestoreSource),
        );

        // Two captures without an artifact id registered at the same instant
        // tie, and the restore breaks the tie on the higher snapshot id, so
        // that one is kept and the other prunes like any outranked capture.
        let sandbox = insert_sandbox(pool).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = 'suspended' WHERE id = $1"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
        let a = Uuid::now_v7();
        insert_artifact_snapshot(pool, sandbox, 600, a, "full").await?;
        let mut tied = [SnapshotId::new(), SnapshotId::new()];
        tied.sort();
        // The higher id goes in first, so insertion order can't stand in for it.
        for id in [tied[1], tied[0]] {
            insert_snapshot_with_id(pool, sandbox, id, "full", "ready", 500).await?;
        }
        set_equal_timestamp(pool, &tied, 500).await?;
        insert_artifact_snapshot(pool, sandbox, 300, a, "full").await?;
        let selection = unpinned_selection_without(pool, sandbox, None).await?;
        assert!(
            matches!(
                &selection,
                RestoreSourceSelection::Selected(source) if source.snapshot_id == tied[1]
            ),
            "{selection:?}"
        );
        let candidates: Vec<SnapshotId> = store
            .list_candidates(1, 100, None, None)
            .await?
            .candidates
            .iter()
            .map(|c| c.snapshot_id)
            .collect();
        assert!(candidates.contains(&tied[0]), "{candidates:?}");
        assert!(!candidates.contains(&tied[1]), "{candidates:?}");
        expect_protected(&store, tied[1], 1).await?;
        expect_claimed(store.claim_prune(tied[0], 1).await?);

        // Two distinct captures tied on rank and first registration break the
        // tie on higher local_artifact_id before (timestamp, id), so later
        // re-uploads of the lower-artifact capture don't unshield the winner.
        let sandbox = insert_sandbox(pool).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = 'suspended' WHERE id = $1"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
        let mut tied_artifacts = [Uuid::now_v7(), Uuid::now_v7()];
        tied_artifacts.sort();
        let [low_artifact, high_artifact] = tied_artifacts;
        let high = insert_artifact_snapshot(pool, sandbox, 500, high_artifact, "full").await?;
        let low_first = insert_artifact_snapshot(pool, sandbox, 500, low_artifact, "full").await?;
        sqlx::query(sql!(
            "UPDATE snapshots SET timestamp = (SELECT timestamp FROM snapshots WHERE id = $1)
              WHERE id = $2"
        ))
        .bind(high)
        .bind(low_first)
        .execute(pool)
        .await?;
        let low_reupload =
            insert_artifact_snapshot(pool, sandbox, 300, low_artifact, "full").await?;
        // A newer named snapshot fills the keep-set of one without competing
        // as a suspend source, so the lower artifact's re-upload is outside it.
        let named = insert_snapshot(pool, sandbox, "full", "ready", 200).await?;
        sqlx::query(sql!(
            "UPDATE snapshots
                SET local_artifact_id = $2, artifact_kind = 'full', artifact_origin = 'snapshot',
                    artifact_snapshot_name = 'named-keep'
              WHERE id = $1"
        ))
        .bind(named)
        .bind(Uuid::now_v7())
        .execute(pool)
        .await?;
        let candidates: Vec<SnapshotId> = store
            .list_candidates(1, 100, None, None)
            .await?
            .candidates
            .iter()
            .map(|c| c.snapshot_id)
            .collect();
        assert!(!candidates.contains(&high), "{candidates:?}");
        assert!(
            candidates.contains(&low_reupload),
            "the lower artifact's re-upload isn't the restore's pick: {candidates:?}"
        );
        assert_eq!(
            store.claim_prune(high, 1).await?,
            ClaimOutcome::Refused(ClaimRefusalReason::ProtectedRestoreSource),
        );
        expect_claimed(store.claim_prune(low_reupload, 1).await?);

        // Capture A's first backup records no generation and a later one
        // records 3, which the first ranks by. Re-uploads of capture B push
        // both out of the keep-set; the one with a generation stays while the first
        // remains, or the first would rank as unordered against B and refuse
        // the restore. B outranks A, so the first prunes, and then the
        // one with a generation can.
        let sandbox = insert_sandbox(pool).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = 'suspended' WHERE id = $1"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
        let (a, b) = (Uuid::now_v7(), Uuid::now_v7());
        let (mut a_first, mut a_with_generation) = (None, None);
        for (age, artifact, generation) in [
            (600, b, Some(5_i64)),
            (500, a, None),
            (400, a, Some(3)),
            (300, b, Some(5)),
            (200, b, Some(5)),
        ] {
            let id = insert_artifact_snapshot(pool, sandbox, age, artifact, "full").await?;
            sqlx::query(sql!("UPDATE snapshots SET generation = $2 WHERE id = $1"))
                .bind(id)
                .bind(generation)
                .execute(pool)
                .await?;
            match age {
                500 => a_first = Some(id),
                400 => a_with_generation = Some(id),
                _ => {}
            }
        }
        let a_with_generation = a_with_generation.expect("A's backup with a generation");
        let candidates: Vec<SnapshotId> = store
            .list_candidates(2, 100, None, None)
            .await?
            .candidates
            .iter()
            .map(|c| c.snapshot_id)
            .collect();
        assert!(!candidates.contains(&a_with_generation), "{candidates:?}");
        // While the first backup is still ready, the claim refuses the one
        // with a generation too.
        expect_protected(&store, a_with_generation, 2).await?;
        let a_first = a_first.expect("A's first backup");
        assert!(candidates.contains(&a_first), "{candidates:?}");
        // Once the first backup is gone, the one with a generation no longer
        // anchors anything that orders the history, and B's two later ready
        // backups still fill the keep-set of two: it prunes.
        expect_claimed(store.claim_prune(a_first, 2).await?);
        // Claimed, the first backup is `deleting` but still in the catalog,
        // and still ranks by the one with a generation: that one stays
        // protected until finalization removes the first.
        assert_eq!(
            store.claim_prune(a_with_generation, 2).await?,
            ClaimOutcome::Refused(ClaimRefusalReason::ProtectedRestoreSource),
        );
        assert!(matches!(
            store.finalize_prune(a_first, 2).await?,
            PruneFinalize::Pruned { .. }
        ));
        expect_claimed(store.claim_prune(a_with_generation, 2).await?);

        // Captures A and B of one generation order by first registration, so
        // A's first backup stays while its re-uploads push it out of the
        // keep-set: pruned, they'd sort A after B and restore it.
        let sandbox = insert_sandbox(pool).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = 'suspended' WHERE id = $1"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
        let (a, b) = (Uuid::now_v7(), Uuid::now_v7());
        let mut ids = Vec::new();
        for (age, artifact) in [(600, a), (500, b), (400, a), (300, a)] {
            let id = insert_artifact_snapshot(pool, sandbox, age, artifact, "full").await?;
            sqlx::query(sql!("UPDATE snapshots SET generation = 5 WHERE id = $1"))
                .bind(id)
                .execute(pool)
                .await?;
            ids.push(id);
        }
        let candidates: Vec<SnapshotId> = store
            .list_candidates(2, 100, None, None)
            .await?
            .candidates
            .iter()
            .map(|c| c.snapshot_id)
            .collect();
        assert!(!candidates.contains(&ids[0]), "A's anchor: {candidates:?}");
        assert!(!candidates.contains(&ids[1]), "B: {candidates:?}");
        expect_protected(&store, ids[0], 2).await?;
        expect_protected(&store, ids[1], 2).await?;

        // A capture A without a generation ranks below a later execution's capture B by
        // its first registration. A's first backup stays while A's re-uploads
        // remain, though B outranks A: pruned, A would register after B and
        // the history would turn unordered.
        let sandbox = insert_sandbox(pool).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = 'suspended' WHERE id = $1"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
        let (a, b) = (Uuid::now_v7(), Uuid::now_v7());
        let mut ids = Vec::new();
        for (age, artifact, generation) in [
            (600, a, None),
            (500, b, Some(5_i64)),
            (400, a, None),
            (300, a, None),
        ] {
            let id = insert_artifact_snapshot(pool, sandbox, age, artifact, "full").await?;
            sqlx::query(sql!("UPDATE snapshots SET generation = $2 WHERE id = $1"))
                .bind(id)
                .bind(generation)
                .execute(pool)
                .await?;
            ids.push(id);
        }
        let candidates: Vec<SnapshotId> = store
            .list_candidates(2, 100, None, None)
            .await?
            .candidates
            .iter()
            .map(|c| c.snapshot_id)
            .collect();
        assert!(!candidates.contains(&ids[0]), "A's anchor: {candidates:?}");
        assert!(!candidates.contains(&ids[1]), "B: {candidates:?}");
        expect_protected(&store, ids[0], 2).await?;
        expect_protected(&store, ids[1], 2).await?;

        // A named snapshot isn't a restore source for an unpinned row, so it
        // doesn't shadow the suspend capture it registered after, though it
        // has the newer registration: with the suspend capture's generation,
        // and in a history where nothing records one, as a node registers
        // named backups.
        for stamped in [true, false] {
            let sandbox = insert_sandbox(pool).await?;
            sqlx::query(sql!(
                "UPDATE sandboxes SET lifecycle = 'suspended' WHERE id = $1"
            ))
            .bind(sandbox)
            .execute(pool)
            .await?;
            let suspend = insert_typed_artifact_snapshot(
                pool,
                sandbox,
                "full",
                600,
                Uuid::now_v7(),
                ("full", "suspend"),
            )
            .await?;
            let named = insert_snapshot(pool, sandbox, "full", "ready", 500).await?;
            sqlx::query(sql!(
                "UPDATE snapshots
                    SET local_artifact_id = $2, artifact_kind = 'full', artifact_origin = 'snapshot',
                        artifact_snapshot_name = 'named'
                  WHERE id = $1"
            ))
            .bind(named)
            .bind(Uuid::now_v7())
            .execute(pool)
            .await?;
            if stamped {
                sqlx::query(sql!(
                    "UPDATE snapshots SET generation = 5 WHERE sandbox_id = $1"
                ))
                .bind(sandbox)
                .execute(pool)
                .await?;
            }
            let named_later = insert_snapshot(pool, sandbox, "full", "ready", 400).await?;
            sqlx::query(sql!(
                "UPDATE snapshots
                    SET local_artifact_id = $2, artifact_kind = 'full', artifact_origin = 'snapshot',
                        artifact_snapshot_name = 'named-later'
                  WHERE id = $1"
            ))
            .bind(named_later)
            .bind(Uuid::now_v7())
            .execute(pool)
            .await?;
            let found: Vec<SnapshotId> = store
                .list_candidates(1, 100, None, None)
                .await?
                .candidates
                .iter()
                .map(|c| c.snapshot_id)
                .collect();
            assert!(
                !found.contains(&suspend),
                "stamped {stamped}, the suspend capture: {found:?}"
            );
            expect_protected(&store, suspend, 1).await?;
            assert!(
                found.contains(&named),
                "stamped {stamped}, older named snapshot prunes once keep_n newer full snapshots exist: {found:?}"
            );
            expect_claimed(store.claim_prune(named, 1).await?);
        }

        // B without a generation ranks below C because C's execution started
        // after B's first backup registered. That first backup stays while
        // B's re-upload remains, though C outranks B: pruned, B's capture
        // would register at the re-upload, after C's execution started, and
        // the history would turn unordered. C registers after that re-upload,
        // so it's the execution's start that decides, not C's registration.
        let sandbox = insert_sandbox(pool).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = 'suspended' WHERE id = $1"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
        let b = Uuid::now_v7();
        let mut ids = Vec::new();
        for (age, artifact, generation) in [
            (600, b, None),
            (250, Uuid::now_v7(), Some(6_i64)),
            (300, b, None),
        ] {
            let id = insert_artifact_snapshot(pool, sandbox, age, artifact, "full").await?;
            sqlx::query(sql!("UPDATE snapshots SET generation = $2 WHERE id = $1"))
                .bind(id)
                .bind(generation)
                .execute(pool)
                .await?;
            ids.push(id);
        }
        sqlx::query(sql!(
            "INSERT INTO sandbox_k8s_executions (
                 sandbox_id, generation, pod_name, pod_namespace, state, active, created_at
             )
             VALUES ($1, 6, 'space-sbx-retention-g6', 'sandboxes', 'suspended', FALSE,
                     NOW() - INTERVAL '550 seconds')"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
        let selection = unpinned_selection_without(pool, sandbox, None).await?;
        assert!(
            matches!(
                &selection,
                RestoreSourceSelection::Selected(source) if source.snapshot_id == ids[1]
            ),
            "C outranks B: {selection:?}"
        );
        assert_eq!(
            unpinned_selection_without(pool, sandbox, Some(ids[0])).await?,
            RestoreSourceSelection::Unordered,
            "without B's first backup"
        );
        let found: Vec<SnapshotId> = store
            .list_candidates(1, 100, None, None)
            .await?
            .candidates
            .iter()
            .map(|c| c.snapshot_id)
            .collect();
        assert!(!found.contains(&ids[0]), "B's anchor: {found:?}");
        // C keeps keep-one, so only the anchor guard can refuse the claim.
        assert_eq!(
            store.claim_prune(ids[0], 1).await?,
            ClaimOutcome::Refused(ClaimRefusalReason::ProtectedRestoreSource),
        );
        assert!(
            found.contains(&ids[2]),
            "B's re-upload neither anchors B nor is the pick: {found:?}"
        );
        expect_claimed(store.claim_prune(ids[2], 1).await?);

        // A with a generation 5, then B without one, then D, E and F with
        // generation 5: B can't be ordered against them, and the restore
        // refuses. Pruning A would leave B first registered before every
        // capture with a generation, ordered below them, and the restore would
        // choose. So nothing registered up to B prunes, pinned or not, since a
        // pin can be cleared later; D, a capture registered after B that F
        // follows, prunes by rank. Each pin state gets its own history, since
        // claiming D changes the catalog.
        for pinned in [false, true] {
            let sandbox = insert_sandbox(pool).await?;
            sqlx::query(sql!(
                "UPDATE sandboxes SET lifecycle = 'suspended' WHERE id = $1"
            ))
            .bind(sandbox)
            .execute(pool)
            .await?;
            let f = Uuid::now_v7();
            let mut ids = Vec::new();
            for (age, artifact, generation) in [
                (600, Uuid::now_v7(), Some(5_i64)),
                (500, Uuid::now_v7(), None),
                (400, Uuid::now_v7(), Some(5)),
                (300, Uuid::now_v7(), Some(5)),
                (200, f, Some(5)),
            ] {
                let id = insert_artifact_snapshot(pool, sandbox, age, artifact, "full").await?;
                sqlx::query(sql!("UPDATE snapshots SET generation = $2 WHERE id = $1"))
                    .bind(id)
                    .bind(generation)
                    .execute(pool)
                    .await?;
                ids.push(id);
            }
            if pinned {
                sqlx::query(sql!(
                    "UPDATE sandboxes
                        SET current_local_artifact_id = $2, current_local_artifact_kind = 'full',
                            current_local_artifact_origin = 'suspend'
                      WHERE id = $1"
                ))
                .bind(sandbox)
                .bind(f)
                .execute(pool)
                .await?;
            }
            let found: Vec<SnapshotId> = store
                .list_candidates(2, 100, None, None)
                .await?
                .candidates
                .iter()
                .map(|c| c.snapshot_id)
                .collect();
            assert!(!found.contains(&ids[0]), "pinned {pinned}, A: {found:?}");
            assert!(!found.contains(&ids[1]), "pinned {pinned}, B: {found:?}");
            expect_protected(&store, ids[0], 2).await?;
            expect_protected(&store, ids[1], 2).await?;
            assert!(found.contains(&ids[2]), "pinned {pinned}, D: {found:?}");
            expect_claimed(store.claim_prune(ids[2], 2).await?);
        }

        // A without a generation, then execution 5 starts, then B without a
        // generation and C with generation 5, then a re-upload of A, which is
        // pinned. B can't be ordered against C, which registered after B, so
        // only C keeps the history unordered: pruned, every capture left has
        // no generation, the history orders by registration, and the restore
        // would choose once the pin is cleared. So C, the latest capture with
        // a generation, is held though it registered after B.
        let sandbox = insert_sandbox(pool).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = 'suspended' WHERE id = $1"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
        let a = Uuid::now_v7();
        let mut ids = Vec::new();
        for (age, artifact, generation) in [
            (600, a, None),
            (500, Uuid::now_v7(), None),
            (400, Uuid::now_v7(), Some(5_i64)),
            (300, a, None),
        ] {
            let id = insert_artifact_snapshot(pool, sandbox, age, artifact, "full").await?;
            sqlx::query(sql!("UPDATE snapshots SET generation = $2 WHERE id = $1"))
                .bind(id)
                .bind(generation)
                .execute(pool)
                .await?;
            ids.push(id);
        }
        sqlx::query(sql!(
            "INSERT INTO sandbox_k8s_executions (
                 sandbox_id, generation, pod_name, pod_namespace, state, active, created_at
             )
             VALUES ($1, 5, 'space-sbx-retention-g5', 'sandboxes', 'suspended', FALSE,
                     NOW() - INTERVAL '550 seconds')"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
        sqlx::query(
            sql!("UPDATE sandboxes SET current_local_artifact_id = $2, current_local_artifact_kind = 'full',
                    current_local_artifact_origin = 'suspend'
              WHERE id = $1"),
        )
        .bind(sandbox)
        .bind(a)
        .execute(pool)
        .await?;
        let selection = unpinned_selection_without(pool, sandbox, None).await?;
        assert_eq!(selection, RestoreSourceSelection::Unordered);
        let selection = unpinned_selection_without(pool, sandbox, Some(ids[2])).await?;
        assert!(
            matches!(
                &selection,
                RestoreSourceSelection::Selected(source) if source.snapshot_id == ids[1]
            ),
            "without C the history orders, and B is its latest capture: {selection:?}"
        );
        let found: Vec<SnapshotId> = store
            .list_candidates(1, 100, None, None)
            .await?
            .candidates
            .iter()
            .map(|c| c.snapshot_id)
            .collect();
        assert!(!found.contains(&ids[2]), "C: {found:?}");
        assert!(!found.contains(&ids[1]), "B: {found:?}");
        expect_protected(&store, ids[1], 1).await?;
        // The claim, which authorizes deletion, refuses C with the pin set.
        assert_eq!(
            store.claim_prune(ids[2], 1).await?,
            ClaimOutcome::Refused(ClaimRefusalReason::ProtectedRestoreSource),
        );

        // Ordered: a later execution's capture C (generation 6) follows B, so B
        // ranks below it, and nothing is held for B's order. A and B, both
        // outranked, prune by rank, pinned or not.
        for pinned in [false, true] {
            let sandbox = insert_sandbox(pool).await?;
            sqlx::query(sql!(
                "UPDATE sandboxes SET lifecycle = 'suspended' WHERE id = $1"
            ))
            .bind(sandbox)
            .execute(pool)
            .await?;
            let c = Uuid::now_v7();
            let mut ids = Vec::new();
            for (age, artifact, generation) in [
                (600, Uuid::now_v7(), Some(5_i64)),
                (500, Uuid::now_v7(), None),
                (300, c, Some(6)),
                (200, c, Some(6)),
            ] {
                let id = insert_artifact_snapshot(pool, sandbox, age, artifact, "full").await?;
                sqlx::query(sql!("UPDATE snapshots SET generation = $2 WHERE id = $1"))
                    .bind(id)
                    .bind(generation)
                    .execute(pool)
                    .await?;
                ids.push(id);
            }
            if pinned {
                sqlx::query(sql!(
                    "UPDATE sandboxes SET current_local_artifact_id = $2,
                            current_local_artifact_kind = 'full',
                            current_local_artifact_origin = 'suspend'
                      WHERE id = $1"
                ))
                .bind(sandbox)
                .bind(c)
                .execute(pool)
                .await?;
            }
            let found: Vec<SnapshotId> = store
                .list_candidates(2, 100, None, None)
                .await?
                .candidates
                .iter()
                .map(|c| c.snapshot_id)
                .collect();
            assert!(
                found.contains(&ids[0]),
                "ordered, pinned {pinned}, A: {found:?}"
            );
            assert!(
                found.contains(&ids[1]),
                "ordered, pinned {pinned}, B: {found:?}"
            );
            expect_claimed(store.claim_prune(ids[0], 2).await?);
            expect_claimed(store.claim_prune(ids[1], 2).await?);
        }

        // One generation-3 capture registered first, then generations 4 and
        // 5, then two re-uploads of that same generation-3 artifact. The
        // re-uploads push generations 4 and 5 out of a keep-set of two, but
        // they sort with their capture's first backup, so the restore still
        // loads generation 5: it's kept. The generation-3 capture's first
        // backup isn't: generation 5 outranks it, so its registration decides
        // nothing.
        let sandbox = insert_sandbox(pool).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = 'suspended' WHERE id = $1"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
        let older = Uuid::now_v7();
        let mut rows = Vec::new();
        for (age, artifact, generation) in [
            (700, older, 3_i64),
            (600, Uuid::now_v7(), 4),
            (500, Uuid::now_v7(), 5),
            (400, older, 3),
            (300, older, 3),
        ] {
            let id = insert_artifact_snapshot(pool, sandbox, age, artifact, "full").await?;
            sqlx::query(sql!("UPDATE snapshots SET generation = $2 WHERE id = $1"))
                .bind(id)
                .bind(generation)
                .execute(pool)
                .await?;
            rows.push(id);
        }
        let (older_first, latest) = (rows[0], rows[2]);
        let found: Vec<SnapshotId> = store
            .list_candidates(2, 100, None, None)
            .await?
            .candidates
            .iter()
            .map(|c| c.snapshot_id)
            .collect();
        assert!(
            !found.contains(&latest),
            "re-uploads of one older capture: generation 5 kept, got {found:?}"
        );
        assert_eq!(
            store.claim_prune(latest, 2).await?,
            ClaimOutcome::Refused(ClaimRefusalReason::ProtectedRestoreSource),
        );
        assert!(
            found.contains(&older_first),
            "re-uploads of one older capture: its outranked first backup prunes, got {found:?}"
        );
        expect_claimed(store.claim_prune(older_first, 2).await?);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p15_restoring_source_re_upload_is_shielded_from_pruning() -> TestResult {
        // The claim's source upload failed and its artifact was backed up
        // again after the claim, outside the retry window. A node asking where
        // to restore from gets that backup, so later failed-branch artifacts
        // must not push it out of the keep-set.
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        let source = Uuid::now_v7();
        let failed_upload = insert_artifact_snapshot(pool, sandbox, 5000, source, "full").await?;
        sqlx::query(sql!("UPDATE snapshots SET state = 'failed' WHERE id = $1"))
            .bind(failed_upload)
            .execute(pool)
            .await?;
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET lifecycle = 'restoring',
                    current_local_artifact_id = $2,
                    current_local_artifact_kind = 'full',
                    current_local_artifact_origin = 'suspend'
              WHERE id = $1"
        ))
        .bind(sandbox)
        .bind(Uuid::now_v7())
        .execute(pool)
        .await?;
        // Backdated in a second update, as in p11: the lifecycle trigger
        // stamps NOW() on the lifecycle change itself.
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET lifecycle_changed_at = NOW() - make_interval(secs => 4000)
              WHERE id = $1"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
        // Another artifact's backup, also registered after the claim and
        // older than the re-upload: below the keep floor, and not the source.
        let unrelated =
            insert_artifact_snapshot(pool, sandbox, 2000, Uuid::now_v7(), "full").await?;
        let reupload = insert_artifact_snapshot(pool, sandbox, 1000, source, "full").await?;
        for age in [900, 800] {
            insert_artifact_snapshot(pool, sandbox, age, Uuid::now_v7(), "full").await?;
        }

        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        let got: Vec<SnapshotId> = store
            .list_candidates(2, 100, None, None)
            .await?
            .candidates
            .iter()
            .map(|c| c.snapshot_id)
            .collect();
        assert!(!got.contains(&reupload), "got {got:?}");
        assert!(got.contains(&unrelated), "got {got:?}");
        // The pin names another artifact and has no backup, so it doesn't
        // predate the claim. The window holds only the failed upload, and a
        // node's lookup falls back to the re-upload of its artifact.
        let lookup = select_restore_source(
            pool,
            sandbox,
            RestoreSourceMode::NodeLookup,
            RestoreSourcePlacement::Any,
        )
        .await?;
        assert!(
            matches!(
                &lookup,
                RestoreSourceSelection::Selected(selected) if selected.snapshot_id == reupload
            ),
            "{lookup:?}"
        );
        assert_eq!(
            store.claim_prune(reupload, 2).await?,
            ClaimOutcome::Refused(ClaimRefusalReason::ProtectedRestoreSource),
        );
        // The shield is the source's alone: registering after the claim
        // doesn't keep the other backup.
        let claimed = store.claim_prune(unrelated, 2).await?;
        assert!(
            matches!(&claimed, ClaimOutcome::Claimed(candidate) if candidate.snapshot_id == unrelated),
            "{claimed:?}"
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p13_marker_on_a_restoring_row_is_not_a_breach() -> TestResult {
        // A `restoring` row's selector deliberately ignores the marker and
        // reads the pre-restore window instead, so the marker is not that
        // row's restore source. A failed restore branch publishing a late
        // artifact that becomes the marker is therefore not a destroyed
        // restore target, and must not raise the data-loss alarm — even
        // though the exact-marker predicate matches.
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        let artifact = Uuid::now_v7();
        let pinned = insert_artifact_snapshot(pool, sandbox, 500, artifact, "full").await?;
        for age in [400, 300, 200] {
            insert_snapshot(pool, sandbox, "full", "ready", age).await?;
        }
        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        // The claim lands while the sandbox is unmarked and not restoring...
        expect_claimed(store.claim_prune(pinned, 2).await?);
        // ...then the row enters `restoring` with the marker pointing at the
        // claimed artifact — same fixture as `p10`, except mid-restore.
        sqlx::query(
            "UPDATE sandboxes
                SET lifecycle = 'restoring',
                    current_local_artifact_id = $2,
                    current_local_artifact_kind = 'full',
                    current_local_artifact_origin = 'suspend'
              WHERE id = $1",
        )
        .bind(sandbox)
        .bind(artifact)
        .execute(pool)
        .await?;

        assert_eq!(
            store.finalize_prune(pinned, 2).await?,
            PruneFinalize::Pruned {
                floor_ok: true,
                marker_ok: true
            },
            "the marker is not the restore source while the row is restoring, \
             so pruning it must not report a destroyed target"
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p12_retry_window_membership_alone_is_not_a_breach() -> TestResult {
        // The deletion guard is deliberately wider than the restore selector
        // — it shields every row in a `restoring` row's retry window, while
        // the selector loads only the newest. Finalize's breach telemetry
        // must NOT inherit that width: a row that merely joined the window
        // after authorization has not destroyed anyone's restore target, and
        // reporting it would raise a false data-loss alarm on a metric whose
        // whole contract is "expected zero, investigate if not".
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        let older = insert_artifact_snapshot(pool, sandbox, 5000, Uuid::now_v7(), "full").await?;
        // A newer in-window row — this is the one the selector would load.
        insert_artifact_snapshot(pool, sandbox, 4500, Uuid::now_v7(), "full").await?;
        for age in [300, 200] {
            insert_snapshot(pool, sandbox, "full", "ready", age).await?;
        }
        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        // The claim lands before the restore starts...
        expect_claimed(store.claim_prune(older, 2).await?);
        // ...then the row enters `restoring` pinned to some *other*
        // artifact, so `older` is inside the retry window but is not the
        // exact marker.
        sqlx::query(
            "UPDATE sandboxes
                SET lifecycle = 'restoring',
                    placement_changed_at = NOW() - make_interval(secs => 6000),
                    current_local_artifact_id = $2,
                    current_local_artifact_kind = 'full',
                    current_local_artifact_origin = 'suspend'
              WHERE id = $1",
        )
        .bind(sandbox)
        .bind(Uuid::now_v7())
        .execute(pool)
        .await?;

        assert_eq!(
            store.finalize_prune(older, 2).await?,
            PruneFinalize::Pruned {
                floor_ok: true,
                marker_ok: true
            },
            "retry-window membership alone must not report a destroyed \
             restore target"
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p10_finalize_reports_a_marker_that_landed_after_the_claim() -> TestResult {
        // The claim de-advertises the row, then the sandbox marker changes to
        // the claimed artifact before finalization.
        // Finalize must still delete the row (its blobs are gone, so it is
        // unrestorable) but report the breach so the loss is not silent.
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        let artifact = Uuid::now_v7();
        let oldest = insert_artifact_snapshot(pool, sandbox, 500, artifact, "full").await?;
        for age in [400, 300, 200] {
            insert_snapshot(pool, sandbox, "full", "ready", age).await?;
        }

        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        // Claimed while unpinned...
        expect_claimed(store.claim_prune(oldest, 2).await?);
        // ...then the marker changes before the reap completes.
        pin_current_artifact(pool, sandbox, artifact, "full").await?;
        assert_eq!(
            store.finalize_prune(oldest, 2).await?,
            PruneFinalize::Pruned {
                floor_ok: true,
                marker_ok: false
            }
        );
        assert!(!snapshot_exists(pool, oldest).await?);
        assert!(!location_exists(pool, oldest).await?);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p14_claimed_rows_finish_forward_through_the_recovery_scan() -> TestResult {
        // Finish-forward discovery: a `deleting` row (claimed by a crashed
        // process) must come back from `list_claimed`, bypassing the keep-N
        // floor, the grace, and the restore-source guard — none of which can
        // apply to a claim that can only move forward. A marker pointing at
        // the claimed artifact must not hide it either.
        // And the claim must be *invisible* to `list_candidates`: claims page
        // separately so a parked backlog cannot crowd out fresh work or drag
        // its cursor.
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        let artifact = Uuid::now_v7();
        let claimed = insert_artifact_snapshot(pool, sandbox, 500, artifact, "full").await?;
        let claimed_second = insert_snapshot(pool, sandbox, "full", "ready", 400).await?;
        insert_snapshot(pool, sandbox, "full", "ready", 100).await?;

        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        // Simulate a crashed claimer holding two claims: the rows are
        // durably `deleting`, and the sandbox is even marked at the first
        // (worst case for rediscovery).
        for id in [claimed, claimed_second] {
            claim_snapshot(pool, id).await?;
        }
        pin_current_artifact(pool, sandbox, artifact, "full").await?;

        let epoch = store
            .claimed_scan_epoch()
            .await?
            .expect("inserted claims establish a high-water mark");
        let through = epoch.through;
        let recovered = store.list_claimed(100, None, through).await?;
        let ids: Vec<SnapshotId> = recovered.iter().map(|c| c.snapshot_id).collect();
        assert!(
            ids.contains(&claimed) && ids.contains(&claimed_second),
            "every outstanding claim must surface through the recovery scan"
        );

        // The recovery page rotates on its own keyset cursor: a one-row
        // page, then a cursor past it, must reach the claim parked behind
        // the first — this is what keeps a large parked cohort from
        // permanently hiding the claims sorted after it.
        let (first, second) = if claimed < claimed_second {
            (claimed, claimed_second)
        } else {
            (claimed_second, claimed)
        };
        let page = store.list_claimed(1, None, through).await?;
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].snapshot_id, first);
        let behind = store.list_claimed(1, Some(first), through).await?;
        assert_eq!(behind.len(), 1);
        assert_eq!(behind[0].snapshot_id, second);

        // No guard hides a claim, and no claim leaks into the fresh scan:
        // with every guard maximally permissive, `list_candidates` must
        // still return only `ready` rows.
        let candidates = store.list_candidates(1, 100, None, None).await?.candidates;
        assert!(
            candidates
                .iter()
                .all(|c| c.snapshot_id != claimed && c.snapshot_id != claimed_second),
            "claimed rows must never occupy the fresh candidate page"
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p15_claimed_row_projects_one_optional_location() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        let claimed = insert_snapshot(pool, sandbox, "full", "deleting", 500).await?;
        sqlx::query("DELETE FROM snapshot_storage_locations WHERE snapshot_id = $1")
            .bind(claimed)
            .execute(pool)
            .await?;

        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        let through = store
            .claimed_scan_epoch()
            .await?
            .expect("the committed claim establishes a high-water mark")
            .through;
        let recovered = store.list_claimed(100, None, through).await?;

        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].snapshot_id, claimed);
        assert!(recovered[0].storage_location.is_none());

        sqlx::query(
            "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string)
             VALUES ($1, $2)",
        )
        .bind(claimed)
        .bind(format!("s3://test-bucket/first/{claimed}?region=us-east-1"))
        .execute(pool)
        .await?;
        let recovered = store.list_claimed(100, None, through).await?;
        assert_eq!(recovered.len(), 1, "one claim must occupy one page row");
        assert_eq!(recovered[0].snapshot_id, claimed);
        assert!(recovered[0].storage_location.is_some());

        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p16_unusable_location_is_projected_once_and_claim_refuses() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));

        for orphaned in [false, true] {
            let sandbox = insert_sandbox(pool).await?;
            let unusable = insert_snapshot(pool, sandbox, "full", "ready", 500).await?;
            insert_snapshot(pool, sandbox, "full", "ready", 100).await?;
            if orphaned {
                sqlx::query(
                    "UPDATE snapshot_storage_locations SET orphaned_at = NOW() WHERE snapshot_id = $1",
                )
                .bind(unusable)
                .execute(pool)
                .await?;
            } else {
                sqlx::query("DELETE FROM snapshot_storage_locations WHERE snapshot_id = $1")
                    .bind(unusable)
                    .execute(pool)
                    .await?;
            }

            let candidates = store.list_candidates(1, 100, None, None).await?.candidates;
            let unusable_candidate = candidates
                .iter()
                .find(|candidate| candidate.snapshot_id == unusable)
                .expect("the unusable route should surface for repair telemetry");
            assert!(unusable_candidate.storage_location.is_none());
            assert_eq!(
                store.claim_prune(unusable, 1).await?,
                ClaimOutcome::Refused(ClaimRefusalReason::StorageLocationUnusable),
                "missing and orphaned locations are both unusable"
            );
            assert_eq!(
                snapshot_state(pool, unusable).await?.as_deref(),
                Some("ready")
            );
            if orphaned {
                sqlx::query(
                    "UPDATE snapshot_storage_locations SET orphaned_at = NULL WHERE snapshot_id = $1",
                )
                .bind(unusable)
                .execute(pool)
                .await?;
                let page = store.list_candidates(1, 100, None, None).await?;
                let candidate = page
                    .candidates
                    .iter()
                    .find(|candidate| candidate.snapshot_id == unusable)
                    .expect("a repaired location remains discoverable");
                assert!(candidate.storage_location.is_some());
                assert!(matches!(
                    store.claim_prune(unusable, 1).await?,
                    ClaimOutcome::Claimed(_)
                ));
            }
        }
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p17_claim_revalidates_database_age_and_the_exact_location() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;

        let age_sandbox = insert_sandbox(pool).await?;
        let aged = insert_snapshot(pool, age_sandbox, "full", "ready", 500).await?;
        insert_snapshot(pool, age_sandbox, "full", "ready", 100).await?;
        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        let aged_candidate = store
            .list_candidates(1, 100, None, None)
            .await?
            .candidates
            .into_iter()
            .find(|candidate| candidate.snapshot_id == aged)
            .expect("the old snapshot is initially eligible");
        sqlx::query(
            "UPDATE snapshots
                SET timestamp = NOW() - INTERVAL '200 seconds'
              WHERE id = $1",
        )
        .bind(aged)
        .execute(pool)
        .await?;
        // Both age and floor fail here; classification reports the floor first.
        assert_eq!(
            <SnapshotRetentionDbStore as RetentionSink>::claim_prune(
                &store,
                aged_candidate.clone(),
                2,
                Some(std::time::Duration::from_secs(300)),
            )
            .await?,
            ClaimOutcome::Refused(ClaimRefusalReason::KeepNFloor),
        );
        assert_eq!(
            <SnapshotRetentionDbStore as RetentionSink>::claim_prune(
                &store,
                aged_candidate,
                1,
                Some(std::time::Duration::from_secs(300)),
            )
            .await?,
            ClaimOutcome::Refused(ClaimRefusalReason::AgeGate),
            "the claim uses the database clock rather than trusting scan-time age"
        );

        let route_sandbox = insert_sandbox(pool).await?;
        let route_snapshot = insert_snapshot(pool, route_sandbox, "full", "ready", 500).await?;
        insert_snapshot(pool, route_sandbox, "full", "ready", 100).await?;
        let route_candidate = store
            .list_candidates(1, 100, None, None)
            .await?
            .candidates
            .into_iter()
            .find(|candidate| candidate.snapshot_id == route_snapshot)
            .expect("the old snapshot is initially eligible");
        sqlx::query(
            "UPDATE snapshot_storage_locations
                SET storage_connection_string = $2
              WHERE snapshot_id = $1",
        )
        .bind(route_snapshot)
        .bind(format!(
            "s3://test-bucket/replaced/{route_snapshot}?region=us-east-1"
        ))
        .execute(pool)
        .await?;
        assert_eq!(
            <SnapshotRetentionDbStore as RetentionSink>::claim_prune(
                &store,
                route_candidate,
                1,
                None,
            )
            .await?,
            ClaimOutcome::Refused(ClaimRefusalReason::StorageLocationChanged),
            "a route changed after validation must never be claimed"
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn claim_refusal_identifies_missing_rows_and_snapshot_shape() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        let snapshot = insert_snapshot(pool, sandbox, "full", "ready", 500).await?;
        insert_snapshot(pool, sandbox, "full", "ready", 100).await?;
        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        let candidate = store
            .list_candidates(1, 100, None, None)
            .await?
            .candidates
            .into_iter()
            .find(|candidate| candidate.snapshot_id == snapshot)
            .unwrap();

        for missing_sandbox in [false, true] {
            let mut missing = candidate.clone();
            if missing_sandbox {
                missing.sandbox_id = SandboxId::new();
            } else {
                missing.snapshot_id = SnapshotId::new();
            }
            assert_eq!(
                <SnapshotRetentionDbStore as RetentionSink>::claim_prune(&store, missing, 1, None)
                    .await?,
                ClaimOutcome::Refused(ClaimRefusalReason::MissingSandboxOrSnapshot),
            );
        }
        for state in ["creating", "failed", "deleting"] {
            sqlx::query(sql!("UPDATE snapshots SET state = $2 WHERE id = $1"))
                .bind(snapshot)
                .bind(state)
                .execute(pool)
                .await?;
            assert_eq!(
                <SnapshotRetentionDbStore as RetentionSink>::claim_prune(
                    &store,
                    candidate.clone(),
                    1,
                    None
                )
                .await?,
                ClaimOutcome::Refused(ClaimRefusalReason::SnapshotNotReady),
            );
            assert_eq!(
                snapshot_state(pool, snapshot).await?.as_deref(),
                Some(state)
            );
            assert!(location_exists(pool, snapshot).await?);
        }
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p18_active_fork_blocks_claim_until_the_operation_is_terminal() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        let oldest = insert_snapshot(pool, sandbox, "full", "ready", 500).await?;
        insert_snapshot(pool, sandbox, "full", "ready", 100).await?;
        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        let candidate = store
            .list_candidates(1, 100, None, None)
            .await?
            .candidates
            .into_iter()
            .find(|candidate| candidate.snapshot_id == oldest)
            .expect("the old snapshot is initially eligible");

        let operation_id = Uuid::now_v7();
        let target_id = sandbox.to_string();
        pplx_space_public_operation_store::operations::insert(
            pool,
            NewOperation {
                operation_id: OperationId::from_uuid(operation_id),
                org_id: OrgId::from_uuid(SEEDED_ORG_ID),
                actor_user_id: None,
                api_product: "native",
                kind: OperationKind::ForkSandbox,
                target_type: Some(&OperationTargetType::Sandbox),
                target_id: Some(&target_id),
                // An empty object, the column's default.
                payload_json: "{}".parse()?,
                gc_after_days: 7,
                traceparent: None,
            },
        )
        .await?;
        assert_eq!(
            <SnapshotRetentionDbStore as RetentionSink>::claim_prune(
                &store,
                candidate.clone(),
                1,
                None,
            )
            .await?,
            ClaimOutcome::Refused(ClaimRefusalReason::ActiveForkSource)
        );
        assert_eq!(
            snapshot_state(pool, oldest).await?.as_deref(),
            Some("ready")
        );

        sqlx::query("UPDATE public_operations SET state = 'succeeded' WHERE operation_id = $1")
            .bind(operation_id)
            .execute(pool)
            .await?;
        let claimed = expect_claimed(
            <SnapshotRetentionDbStore as RetentionSink>::claim_prune(
                &store,
                candidate.clone(),
                1,
                None,
            )
            .await?,
        );
        assert_eq!(
            claimed.storage_location, candidate.storage_location,
            "the committed claim returns the exact route authorized for deletion"
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn p19_claim_waits_for_the_fork_source_lifecycle_lock() -> TestResult {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let sandbox = insert_sandbox(pool).await?;
        let oldest = insert_snapshot(pool, sandbox, "full", "ready", 500).await?;
        insert_snapshot(pool, sandbox, "full", "ready", 100).await?;
        let store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        let candidate = store
            .list_candidates(1, 100, None, None)
            .await?
            .candidates
            .into_iter()
            .find(|candidate| candidate.snapshot_id == oldest)
            .expect("the old snapshot is initially eligible");

        let mut fork_guard = pool.begin().await?;
        pplx_space_sandbox_store::fork_source_lifecycle::lock_fork_source_lifecycle(
            &mut *fork_guard,
            sandbox,
        )
        .await?;

        let claim_store = SnapshotRetentionDbStore::new(Db::from(pool.clone()));
        let mut claim = tokio::spawn(async move {
            <SnapshotRetentionDbStore as RetentionSink>::claim_prune(
                &claim_store,
                candidate,
                1,
                None,
            )
            .await
        });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(150), &mut claim)
                .await
                .is_err(),
            "retention must wait while fork admission owns the source lock"
        );

        fork_guard.commit().await?;
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), claim)
            .await
            .expect("claim resumes after the fork lock is released")??;
        expect_claimed(outcome);
        assert_eq!(
            snapshot_state(pool, oldest).await?.as_deref(),
            Some("deleting")
        );
        Ok(())
    }
}
