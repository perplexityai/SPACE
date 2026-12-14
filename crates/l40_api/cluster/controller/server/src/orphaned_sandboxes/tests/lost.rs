//! The lost outcome against the reconciler's fakes: where it sits in the
//! disposition order, its own budget and batches, its time bound, its
//! dry-run label, the quarantine breakers it stays out of, and the pod
//! evidence it needs; and, against Postgres and an apiserver double, the
//! sink and pod reads behind it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};

use axum::response::IntoResponse;
use pplx_space_db_test_fixtures::{insert_pool_slot_receipt, pool_slot_receipt_state};

use super::*;
use crate::lifecycle_writer_test_support::{ApiserverRequests, CLOSED_PORT};

/// A presence whose cache, apiserver reads and fresh confirmations each
/// answer as scripted, recording the namespace of every apiserver read.
#[derive(Default)]
struct ScriptedPresence {
    /// Names the cache holds, with their status.
    cached: HashMap<String, PodPresenceStatus>,
    /// Answers of the read after a cache miss, by namespace and name;
    /// `Missing` when unscripted.
    read: HashMap<(String, String), PodPresenceStatus>,
    /// Answers of the fresh confirmation; the read's answer when unscripted.
    confirm: HashMap<(String, String), PodPresenceStatus>,
    /// Answers from a pod's second read on, when its status changes after
    /// the first.
    later: HashMap<(String, String), PodPresenceStatus>,
    reads: Mutex<Vec<(String, String)>>,
    confirms: Mutex<Vec<(String, String)>>,
}

impl ScriptedPresence {
    fn answer(&self, pod_namespace: &str, pod_name: &str) -> PodPresenceStatus {
        self.read
            .get(&(pod_namespace.to_string(), pod_name.to_string()))
            .copied()
            .unwrap_or(PodPresenceStatus::Missing)
    }
}

impl PodPresence for ScriptedPresence {
    /// The reconciler reads pods by namespace; a read without one has no
    /// answer here.
    async fn check_pod(&self, _pod_name: &str) -> PodPresenceStatus {
        PodPresenceStatus::Unknown
    }

    async fn check_pod_in(&self, pod_namespace: &str, pod_name: &str) -> PodPresenceStatus {
        let key = (pod_namespace.to_string(), pod_name.to_string());
        let mut reads = self.reads.lock().unwrap();
        let read_before = reads.contains(&key);
        reads.push(key.clone());
        drop(reads);
        if read_before && let Some(status) = self.later.get(&key) {
            return *status;
        }
        if let Some(status) = self.cached.get(pod_name) {
            return *status;
        }
        self.answer(pod_namespace, pod_name)
    }

    async fn confirm_pod(&self, pod_namespace: &str, pod_name: &str) -> PodPresenceStatus {
        self.confirms
            .lock()
            .unwrap()
            .push((pod_namespace.to_string(), pod_name.to_string()));
        match self
            .confirm
            .get(&(pod_namespace.to_string(), pod_name.to_string()))
        {
            Some(status) => *status,
            None => self.answer(pod_namespace, pod_name),
        }
    }
}

/// `count` candidates from `first_id` on, each planned lost.
fn lost_candidates(sink: &FakeSink, first_id: u128, count: u128) -> Vec<OrphanCandidate> {
    (first_id..first_id + count)
        .map(|id| {
            let candidate = candidate_with_id(id, &format!("lost-{id}"));
            sink.lose(candidate.sandbox_id);
            candidate
        })
        .collect()
}

fn lost_config(dry_run: bool, max_lost_per_minute: u32) -> ReconcilerConfig {
    ReconcilerConfig {
        max_lost_per_minute,
        ..config(60, 60, dry_run)
    }
}

/// A clock that reads `now` for its first `reads` reads and the end of the
/// tick's time budget after them. The tick reads it once per row it would
/// admit as lost and once after each batch.
fn clock_running_out_after(now: Instant, reads: u32) -> impl Fn() -> Instant + Send + Sync {
    let count = AtomicU32::new(0);
    move || {
        if count.fetch_add(1, Ordering::Relaxed) < reads {
            now
        } else {
            now + TICK_TIME_BUDGET
        }
    }
}

fn plan_row(lifecycle: SandboxLifecycle) -> orphan::plan::OrphanPlanRow {
    orphan::plan::OrphanPlanRow {
        from_lifecycle: lifecycle,
        recoverable: false,
        creating_snapshot: false,
        node_reports_copy: false,
        lost_shape: true,
        lost_idle: true,
    }
}

fn pod_guard(gone: PodGone) -> ClassifyGuard {
    ClassifyGuard::PodName {
        name: "pod".to_string(),
        uid: None,
        gone,
    }
}

/// The lost disposition sits after everything that keeps a row (an in-flight
/// snapshot, a delete to finish, a recovery) and before the quarantine,
/// which it takes over only when the apiserver's pod evidence admits it.
#[test]
fn lost_comes_after_every_keeping_disposition_and_before_quarantine() {
    let absent = pod_guard(PodGone::Absent);
    let started = SandboxLifecycle::Started;
    let cases: [(
        &str,
        orphan::plan::OrphanPlanRow,
        ClassifyGuard,
        OrphanDisposition,
    ); 10] = [
        (
            "lost",
            plan_row(started),
            absent.clone(),
            OrphanDisposition::MarkLost,
        ),
        (
            "terminal pod",
            plan_row(started),
            pod_guard(PodGone::Terminal),
            OrphanDisposition::MarkLost,
        ),
        (
            "snapshot in flight",
            orphan::plan::OrphanPlanRow {
                creating_snapshot: true,
                ..plan_row(started)
            },
            absent.clone(),
            OrphanDisposition::Defer(OrphanDeferReason::InFlightSnapshot),
        ),
        (
            "recoverable",
            orphan::plan::OrphanPlanRow {
                recoverable: true,
                ..plan_row(started)
            },
            absent.clone(),
            OrphanDisposition::RecoverSuspended,
        ),
        (
            "abandoned create",
            plan_row(SandboxLifecycle::Creating),
            absent.clone(),
            OrphanDisposition::FinalizeDelete(OrphanDeleteReason::AbandonedCreate),
        ),
        (
            "legacy deleting",
            plan_row(SandboxLifecycle::Deleting),
            ClassifyGuard::LegacyDeleting { pod_name: None },
            OrphanDisposition::FinalizeDelete(OrphanDeleteReason::ExplicitDeleting),
        ),
        (
            "not idle yet",
            orphan::plan::OrphanPlanRow {
                lost_idle: false,
                ..plan_row(started)
            },
            absent.clone(),
            OrphanDisposition::Defer(OrphanDeferReason::AwaitingLostIdle),
        ),
        (
            "node reports it",
            orphan::plan::OrphanPlanRow {
                node_reports_copy: true,
                ..plan_row(started)
            },
            absent.clone(),
            OrphanDisposition::QuarantineAmbiguous,
        ),
        (
            "not the lost shape",
            orphan::plan::OrphanPlanRow {
                lost_shape: false,
                ..plan_row(started)
            },
            absent,
            OrphanDisposition::QuarantineAmbiguous,
        ),
        (
            "pod unconfirmed",
            plan_row(started),
            pod_guard(PodGone::Unconfirmed),
            OrphanDisposition::QuarantineAmbiguous,
        ),
    ];
    for (case, row, guard, expected) in cases {
        assert_eq!(decide_disposition(&row, &guard), expected, "{case}");
    }
    assert_eq!(
        decide_disposition(&plan_row(started), &ClassifyGuard::Forgotten),
        OrphanDisposition::QuarantineAmbiguous,
        "a forgotten execution has no pod to confirm absent"
    );
}

/// A lost row is given up on its first sighting, without the grace period
/// and without the shared budget. Once its own budget is spent, the rest of
/// the tick's first batch is still evaluated: lost rows past the budget are
/// passed over as `lost_rate_limited`, and the rows above them get the
/// shared budget in the same tick. The passed-over rows wait for the next
/// sweep.
#[tokio::test]
async fn a_spent_lost_budget_passes_lost_rows_over_and_the_batch_goes_on() {
    let sink = FakeSink::new(Vec::new());
    let mut candidates = lost_candidates(&sink, 1, 8);
    candidates.extend((100..103).map(|id| candidate_with_id(id, &format!("recover-{id}"))));
    *sink.candidates.lock().unwrap() = candidates.clone();
    sink.resolve_on_action();
    let config = ReconcilerConfig {
        max_lost_per_minute: 5,
        ..config(0, 2, false)
    };
    let mut reconciler = Reconciler::new(config, FakePresence::default(), sink);
    let now = Instant::now();

    let report = reconciler.tick(now).await;
    assert_eq!(report.lost, 5);
    assert_eq!(report.lost_rate_limited, 3);
    assert_eq!(report.recovered_suspended, 2);
    assert_eq!(report.rate_limited, 1);
    assert_eq!(report.scanned, 11);
    assert_eq!(reconciler.sink.lost_actions().len(), 5);
    assert_eq!(reconciler.action_history.len(), 2);
    assert_eq!(
        reconciler.scan_after,
        candidates.last().map(|candidate| candidate.sandbox_id),
        "the cursor passes the whole first batch"
    );

    // The next sweep takes the rows passed over, with both budgets back.
    let report = reconciler.tick(now + Duration::from_secs(61)).await;
    assert_eq!(report.lost, 3);
    assert_eq!(report.recovered_suspended, 1);
    assert_eq!(reconciler.sink.lost_actions().len(), 8);
}

/// A tick that keeps giving rows up lists the next batch while its lost
/// budget lasts. An extra batch stops where the budget runs out, with the
/// cursor just before the row it couldn't admit: no candidate is passed
/// over.
#[tokio::test]
async fn lost_works_through_batches_and_resumes_at_the_row_its_budget_missed() {
    let sink = FakeSink::new(Vec::new());
    let candidates = lost_candidates(&sink, 1, 30);
    let ids: Vec<SandboxId> = candidates.iter().map(|c| c.sandbox_id).collect();
    *sink.candidates.lock().unwrap() = candidates;
    let config = ReconcilerConfig {
        batch_size: 10,
        ..lost_config(false, 12)
    };
    let mut reconciler = Reconciler::new(config, FakePresence::default(), sink);
    let now = Instant::now();

    let report = reconciler.tick(now).await;
    assert_eq!(report.batches, 2);
    assert_eq!(report.lost, 12);
    assert_eq!(report.lost_rate_limited, 1);
    assert_eq!(
        report.scanned, 13,
        "the rows past the stop are not evaluated"
    );
    assert_eq!(reconciler.scan_after, Some(ids[11]));

    let report = reconciler.tick(now + Duration::from_secs(60)).await;
    assert_eq!(report.batches, 2);
    assert_eq!(report.lost, 12);
    let report = reconciler.tick(now + Duration::from_secs(120)).await;
    assert_eq!(report.lost, 6);
    let mut given_up = reconciler.sink.lost_actions();
    given_up.sort();
    assert_eq!(given_up, ids, "every row, once");
}

/// An extra batch whose first lost row can't be admitted, here because the
/// tick's time bound passed, stops at once and puts the cursor back to the
/// end of the batch before it.
#[tokio::test]
async fn an_extra_batch_rewinds_when_its_first_lost_row_is_not_admitted() {
    let sink = FakeSink::new(Vec::new());
    let candidates = lost_candidates(&sink, 1, 20);
    let ids: Vec<SandboxId> = candidates.iter().map(|c| c.sandbox_id).collect();
    *sink.candidates.lock().unwrap() = candidates;
    let config = ReconcilerConfig {
        batch_size: 10,
        ..lost_config(false, 100)
    };
    let now = Instant::now();
    // Ten admissions and the check after the first batch fit in the bound.
    let mut reconciler = Reconciler::new(config, FakePresence::default(), sink)
        .with_clock(clock_running_out_after(now, 11));

    let report = reconciler.tick(now).await;
    assert_eq!(report.batches, 2);
    assert_eq!(report.lost, 10);
    assert_eq!(report.lost_rate_limited, 1);
    assert_eq!(reconciler.scan_after, Some(ids[9]));
}

/// The time bound is checked as each lost row is admitted, not only between
/// batches: rows the first batch reaches after it passed are passed over.
#[tokio::test]
async fn time_passing_inside_a_batch_stops_admitting_lost_rows() {
    let sink = FakeSink::new(Vec::new());
    let candidates = lost_candidates(&sink, 1, 10);
    let ids: Vec<SandboxId> = candidates.iter().map(|c| c.sandbox_id).collect();
    *sink.candidates.lock().unwrap() = candidates;
    let now = Instant::now();
    let mut reconciler = Reconciler::new(lost_config(false, 100), FakePresence::default(), sink)
        .with_clock(clock_running_out_after(now, 4));

    let report = reconciler.tick(now).await;
    assert_eq!(report.lost, 4);
    assert_eq!(report.lost_rate_limited, 6);
    assert_eq!(report.batches, 1);
    assert_eq!(reconciler.scan_after, Some(ids[9]));
}

/// Without lost work a tick stays at one batch; with it, the tick's time
/// budget ends the batches too.
#[tokio::test]
async fn further_batches_need_lost_work_and_time_left() {
    let sink = FakeSink::new(
        (1..=30)
            .map(|id| candidate_with_id(id, &format!("present-{id}")))
            .collect(),
    );
    let presence = FakePresence::with_present((1..=30).map(|id| format!("present-{id}")));
    let config = ReconcilerConfig {
        batch_size: 10,
        ..lost_config(false, 100)
    };
    let mut reconciler = Reconciler::new(config.clone(), presence, sink);
    let report = reconciler.tick(Instant::now()).await;
    assert_eq!((report.batches, report.scanned), (1, 10));

    let sink = FakeSink::new(Vec::new());
    let candidates = lost_candidates(&sink, 1, 30);
    *sink.candidates.lock().unwrap() = candidates;
    let now = Instant::now();
    let mut reconciler = Reconciler::new(config, FakePresence::default(), sink)
        .with_clock(clock_running_out_after(now, 10));
    let report = reconciler.tick(now).await;
    assert_eq!((report.batches, report.lost), (1, 10));
    assert_eq!(reconciler.sink.listed_pages(), 1);
}

/// Dry-run writes nothing and paces itself by the lost budget as a live run
/// would.
#[tokio::test]
async fn dry_run_reports_lost_without_writing() {
    let sink = FakeSink::new(Vec::new());
    let candidates = lost_candidates(&sink, 1, 4);
    *sink.candidates.lock().unwrap() = candidates;
    let mut reconciler = Reconciler::new(lost_config(true, 3), FakePresence::default(), sink);

    let report = reconciler.tick(Instant::now()).await;

    assert_eq!(report.dry_run_classified, 3);
    assert_eq!(report.lost, 0);
    assert_eq!(report.lost_rate_limited, 1);
    assert_eq!(reconciler.sink.action_count(), 0);
}

/// A queued lost write that fails, or that its guarded write refuses, spends
/// none of the lost budget: the next tick in the same minute still has it.
#[tokio::test]
async fn a_failed_or_refused_lost_write_spends_no_budget() {
    let sink = FakeSink::new(Vec::new());
    let candidates = lost_candidates(&sink, 1, 5);
    sink.fail_lost_write_for
        .lock()
        .unwrap()
        .push(candidates[0].sandbox_id);
    sink.refuse_lost_write_for
        .lock()
        .unwrap()
        .push(candidates[1].sandbox_id);
    *sink.candidates.lock().unwrap() = candidates;
    sink.resolve_on_action();
    let mut reconciler = Reconciler::new(lost_config(false, 3), FakePresence::default(), sink);
    let now = Instant::now();

    let report = reconciler.tick(now).await;
    assert_eq!(report.lost, 1);
    assert_eq!(report.deferred, 1);
    assert_eq!(report.lost_rate_limited, 2);
    assert_eq!(reconciler.lost_history.len(), 1);

    reconciler.sink.fail_lost_write_for.lock().unwrap().clear();
    reconciler
        .sink
        .refuse_lost_write_for
        .lock()
        .unwrap()
        .clear();
    let report = reconciler.tick(now + Duration::from_secs(1)).await;
    assert_eq!(report.lost, 2, "two of the three are still unspent");
}

/// Lost plans stay out of the quarantine breakers' arithmetic: a sweep that
/// gives up a hundred rows and then plans nothing but quarantines still trips
/// the percentage breaker at its minimum plan count. Counted, the hundred
/// would hold the quarantines' share under the limit.
#[tokio::test]
async fn lost_plans_do_not_dilute_the_quarantine_percentage() {
    let sink = FakeSink::new(Vec::new());
    let mut candidates = lost_candidates(&sink, 1, 100);
    for id in 1000..1025 {
        let candidate = candidate_with_id(id, &format!("ambiguous-{id}"));
        sink.quarantine(candidate.sandbox_id);
        candidates.push(candidate);
    }
    *sink.candidates.lock().unwrap() = candidates;
    let config = ReconcilerConfig {
        max_new_quarantines_per_sweep: MAX_NEW_QUARANTINES_PER_SWEEP_CEILING,
        max_active_quarantines: MAX_ACTIVE_QUARANTINES_CEILING,
        max_lost_per_minute: 1000,
        ..config(0, 60, false)
    };
    let mut reconciler = Reconciler::new(config, FakePresence::default(), sink);

    let report = reconciler.tick(Instant::now()).await;
    assert_eq!(report.lost, 100);
    assert_eq!(report.quarantined, QUARANTINE_PERCENTAGE_MIN_PLANS - 1);
    assert_eq!(
        report.circuit_breaker,
        25 - (QUARANTINE_PERCENTAGE_MIN_PLANS - 1)
    );
    assert_eq!(reconciler.planned_this_sweep, 25);
    assert_eq!(reconciler.new_quarantines_this_sweep, 19);
}

/// A row with an unready pod keeps today's path: the grace, then the
/// quarantine and its breakers.
#[tokio::test]
async fn an_unready_pod_keeps_the_quarantine_path() {
    let candidate = candidate_with_id(1, "unready");
    let sink = FakeSink::new(vec![candidate.clone()]);
    sink.lose(candidate.sandbox_id);
    let presence = FakePresence::with_unready(["unready".to_string()]);
    let mut reconciler = Reconciler::new(lost_config(false, 60), presence, sink);
    let now = Instant::now();

    let report = reconciler.tick(now).await;
    assert_eq!(report.within_grace, 1);
    let report = reconciler.tick(now + Duration::from_secs(61)).await;
    assert_eq!(report.quarantined, 1);
    assert_eq!(report.lost, 0);
}

/// A row not idle yet waits, deferred, rather than being quarantined.
#[tokio::test]
async fn a_row_not_idle_yet_is_deferred_not_quarantined() {
    let candidate = candidate_with_id(1, "recent");
    let sink = FakeSink::new(vec![candidate.clone()]);
    sink.await_idle(candidate.sandbox_id);
    let mut reconciler = Reconciler::new(lost_config(false, 60), FakePresence::default(), sink);
    let now = Instant::now();

    reconciler.tick(now).await;
    let report = reconciler.tick(now + Duration::from_secs(61)).await;
    assert_eq!(report.deferred, 1);
    assert_eq!(report.quarantined, 0);
}

/// A lost limit of `0` turns the outcome off: a row it would give up, or
/// hold until idle, with its pod absent, waits out the grace and is then
/// planned a quarantine, in dry-run and live alike, with no lost write.
#[tokio::test]
async fn a_zero_lost_limit_keeps_the_quarantine_path() {
    for dry_run in [false, true] {
        let idle = candidate_with_id(1, "idle");
        let recent = candidate_with_id(2, "recent");
        let sink = FakeSink::new(vec![idle.clone(), recent.clone()]);
        sink.lose(idle.sandbox_id);
        sink.await_idle(recent.sandbox_id);
        let mut reconciler =
            Reconciler::new(lost_config(dry_run, 0), FakePresence::default(), sink);
        let now = Instant::now();

        let report = reconciler.tick(now).await;
        assert_eq!(report.within_grace, 2, "dry_run={dry_run}");
        assert_eq!(reconciler.planned_quarantines_this_sweep, 0);

        let report = reconciler.tick(now + Duration::from_secs(61)).await;
        assert_eq!(
            reconciler.planned_quarantines_this_sweep, 2,
            "dry_run={dry_run}"
        );
        if dry_run {
            assert_eq!(report.dry_run_classified, 2);
            assert_eq!(reconciler.sink.action_count(), 0);
        } else {
            assert_eq!(report.quarantined, 2);
        }
        assert_eq!(report.deferred, 0, "dry_run={dry_run}");
        assert_eq!(report.lost, 0, "dry_run={dry_run}");
        assert_eq!(report.batches, 1, "dry_run={dry_run}");
        assert!(reconciler.lost_history.is_empty(), "dry_run={dry_run}");
        assert!(
            reconciler
                .sink
                .lost_write_namespaces
                .lock()
                .unwrap()
                .is_empty(),
            "dry_run={dry_run}"
        );
    }
}

/// A terminal pod the cache reports is re-read from the apiserver before the
/// row is given up; an unknown answer there defers it, and so does a cache
/// miss whose read can't answer.
#[tokio::test]
async fn an_unknown_pod_answer_defers_the_lost_outcome() {
    let sink = FakeSink::new(Vec::new());
    let candidates = lost_candidates(&sink, 1, 3);
    *sink.candidates.lock().unwrap() = candidates;
    let ns = |name: &str| (KUBERNETES_NAMESPACE.to_string(), name.to_string());
    let presence = ScriptedPresence {
        cached: HashMap::from([
            ("lost-1".to_string(), PodPresenceStatus::TerminalFailed),
            ("lost-2".to_string(), PodPresenceStatus::TerminalSucceeded),
        ]),
        read: HashMap::from([(ns("lost-3"), PodPresenceStatus::Unknown)]),
        confirm: HashMap::from([
            (ns("lost-1"), PodPresenceStatus::Unknown),
            (ns("lost-2"), PodPresenceStatus::TerminalSucceeded),
        ]),
        ..ScriptedPresence::default()
    };
    let mut reconciler = Reconciler::new(lost_config(false, 60), presence, sink);

    let report = reconciler.tick(Instant::now()).await;
    assert_eq!(report.pod_unknown, 2);
    assert_eq!(report.lost, 1);
    assert_eq!(
        reconciler.sink.lost_actions(),
        vec![SandboxId::from_uuid(Uuid::from_u128(2))]
    );
    assert_eq!(reconciler.presence.confirms.lock().unwrap().len(), 2);
}

/// A presence that only answers from the cache and the configured namespace
/// gives nothing up: its namespaced reads answer unknown, and the row defers.
#[tokio::test]
async fn a_presence_without_namespaced_reads_defers_the_lost_outcome() {
    struct ConfiguredNamespaceOnly;
    impl PodPresence for ConfiguredNamespaceOnly {
        async fn check_pod(&self, _pod_name: &str) -> PodPresenceStatus {
            PodPresenceStatus::Missing
        }
    }
    let sink = FakeSink::new(Vec::new());
    let candidates = lost_candidates(&sink, 1, 2);
    *sink.candidates.lock().unwrap() = candidates;
    let mut reconciler = Reconciler::new(lost_config(false, 60), ConfiguredNamespaceOnly, sink);

    let report = reconciler.tick(Instant::now()).await;
    assert_eq!((report.pod_unknown, report.lost), (2, 0));
    assert_eq!(reconciler.sink.action_count(), 0);
}

/// The pod is read in the namespace its execution recorded, here not the
/// configured one, and a live pod there that the cache doesn't hold, as an
/// unlabelled one never is, keeps its row.
#[tokio::test]
async fn pods_are_read_in_the_recorded_namespace_and_a_live_one_keeps_its_row() {
    let sink = FakeSink::new(Vec::new());
    let candidates: Vec<_> = lost_candidates(&sink, 1, 2)
        .into_iter()
        .map(|candidate| OrphanCandidate {
            pod_namespace: "recorded-ns".to_string(),
            ..candidate
        })
        .collect();
    *sink.candidates.lock().unwrap() = candidates.clone();
    let presence = ScriptedPresence {
        read: HashMap::from([(
            ("recorded-ns".to_string(), "lost-1".to_string()),
            PodPresenceStatus::Present,
        )]),
        ..ScriptedPresence::default()
    };
    let mut reconciler = Reconciler::new(lost_config(false, 60), presence, sink);

    let report = reconciler.tick(Instant::now()).await;
    assert_eq!(report.pod_present, 1);
    assert_eq!(report.lost, 1);
    assert_eq!(
        reconciler.sink.lost_actions(),
        vec![candidates[1].sandbox_id]
    );
    let mut reads = reconciler.presence.reads.lock().unwrap().clone();
    reads.sort();
    reads.dedup();
    assert_eq!(
        reads,
        vec![
            ("recorded-ns".to_string(), "lost-1".to_string()),
            ("recorded-ns".to_string(), "lost-2".to_string()),
        ]
    );
    assert_eq!(
        *reconciler.sink.lost_write_namespaces.lock().unwrap(),
        vec!["recorded-ns".to_string()],
        "the lost write deletes a terminated pod only where it was read"
    );
}

/// An answer read ahead stands when it says the pod is gone or that it
/// couldn't be read. A pod read ahead as unready or terminated is read again
/// when its row is evaluated, and judged on what it is then: here running,
/// so nothing acts on it. A pod read ahead as unknown is read once, and its
/// row defers.
#[tokio::test]
async fn a_pod_read_ahead_as_present_in_some_form_is_read_again_at_evaluation() {
    let sink = FakeSink::new(Vec::new());
    let mut candidates = lost_candidates(&sink, 1, 1);
    candidates.push(candidate_with_id(2, "recover-2"));
    candidates.extend(lost_candidates(&sink, 3, 1));
    *sink.candidates.lock().unwrap() = candidates;
    let ns = |name: &str| (KUBERNETES_NAMESPACE.to_string(), name.to_string());
    let presence = ScriptedPresence {
        read: HashMap::from([
            (ns("lost-1"), PodPresenceStatus::Unready),
            (ns("recover-2"), PodPresenceStatus::TerminalFailed),
            (ns("lost-3"), PodPresenceStatus::Unknown),
        ]),
        later: HashMap::from([
            (ns("lost-1"), PodPresenceStatus::Present),
            (ns("recover-2"), PodPresenceStatus::Present),
            (ns("lost-3"), PodPresenceStatus::Missing),
        ]),
        ..ScriptedPresence::default()
    };
    let config = ReconcilerConfig {
        max_lost_per_minute: 60,
        ..config(0, 60, false)
    };
    let mut reconciler = Reconciler::new(config, presence, sink);

    let report = reconciler.tick(Instant::now()).await;
    assert_eq!(
        (report.pod_present, report.pod_unready, report.pod_unknown),
        (2, 0, 1)
    );
    assert_eq!(reconciler.sink.action_count(), 0);
    let reads = reconciler.presence.reads.lock().unwrap().clone();
    let count = |name: &str| reads.iter().filter(|read| **read == ns(name)).count();
    assert_eq!(
        (count("lost-1"), count("recover-2"), count("lost-3")),
        (2, 2, 1)
    );
}

/// A confirmation read that finds the cached terminated pod alive, running
/// or unready, starts the row's grace window again: its next sighting not
/// present, a grace period after the first, is inside a new window, and
/// nothing acts on it.
#[tokio::test]
async fn a_confirmation_read_that_finds_the_pod_alive_starts_the_grace_window_again() {
    let sink = FakeSink::new(Vec::new());
    let candidates = lost_candidates(&sink, 1, 2);
    *sink.candidates.lock().unwrap() = candidates;
    let ns = |name: &str| (KUBERNETES_NAMESPACE.to_string(), name.to_string());
    let presence = ScriptedPresence {
        cached: HashMap::from([
            ("lost-1".to_string(), PodPresenceStatus::TerminalFailed),
            ("lost-2".to_string(), PodPresenceStatus::TerminalSucceeded),
        ]),
        confirm: HashMap::from([
            (ns("lost-1"), PodPresenceStatus::Present),
            (ns("lost-2"), PodPresenceStatus::Unready),
        ]),
        ..ScriptedPresence::default()
    };
    let mut reconciler = Reconciler::new(lost_config(false, 60), presence, sink);
    let now = Instant::now();

    let first = reconciler.tick(now).await;
    assert_eq!((first.pod_present, first.lost), (1, 0));
    assert_eq!(reconciler.presence.confirms.lock().unwrap().len(), 2);

    for status in reconciler.presence.cached.values_mut() {
        *status = PodPresenceStatus::Unready;
    }
    let second = reconciler.tick(now + Duration::from_secs(60)).await;
    assert_eq!(second.within_grace, 2);
    assert_eq!(reconciler.sink.action_count(), 0);
}

/// The reflector presence answers a cache miss with an uncached read by name
/// in the namespace it is given, with no label selector: a running pod
/// without the sandbox label, in a namespace other than the configured one,
/// reads as present there and absent in the configured one. The cache, which
/// holds the configured namespace's pods, answers only for that namespace: a
/// cached pod's name in another namespace is read there, and a blank
/// namespace answers unknown with no read. A read by name alone still takes
/// the cache's answer.
#[tokio::test]
async fn reflector_presence_reads_by_name_in_the_given_namespace() -> TestResult {
    let requests: ApiserverRequests = Arc::default();
    let recorded = Arc::clone(&requests);
    let apiserver = axum::Router::new().fallback(move |request: axum::extract::Request| {
        let recorded = Arc::clone(&recorded);
        async move {
            recorded
                .lock()
                .unwrap()
                .push(format!("{} {}", request.method(), request.uri()));
            if request.uri().path() == "/api/v1/namespaces/recorded-ns/pods/unlabelled" {
                return axum::Json(serde_json::json!({
                    "apiVersion": "v1",
                    "kind": "Pod",
                    "metadata": {"name": "unlabelled", "namespace": "recorded-ns", "uid": "u-1"},
                    "status": {"phase": "Running", "podIP": "10.0.0.9"},
                }))
                .into_response();
            }
            (
                axum::http::StatusCode::NOT_FOUND,
                axum::Json(serde_json::json!({
                    "kind": "Status",
                    "apiVersion": "v1",
                    "status": "Failure",
                    "reason": "NotFound",
                    "code": 404,
                })),
            )
                .into_response()
        }
    });
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy(&format!("postgres://127.0.0.1:{CLOSED_PORT}/unused"))?;
    let cached = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": "cached", "namespace": KUBERNETES_NAMESPACE, "uid": "u-2"},
        "status": {"phase": "Running", "podIP": "10.0.0.8"},
    }))?;
    let substrate = KubernetesSubstrate::with_seeded_caches(
        pool,
        kube::Client::new(apiserver, KUBERNETES_NAMESPACE),
        CLOSED_PORT,
        vec![cached],
    );
    let presence = ReflectorPresence::new(Arc::new(substrate));

    assert_eq!(
        presence.check_pod_in("recorded-ns", "unlabelled").await,
        PodPresenceStatus::Present
    );
    assert_eq!(
        presence.confirm_pod("recorded-ns", "unlabelled").await,
        PodPresenceStatus::Present
    );
    assert_eq!(
        presence
            .check_pod_in(KUBERNETES_NAMESPACE, "unlabelled")
            .await,
        PodPresenceStatus::Missing
    );
    // No namespace recorded: no read, and no answer that the pod is gone.
    assert_eq!(
        presence.check_pod_in("", "unlabelled").await,
        PodPresenceStatus::Unknown
    );
    assert_eq!(
        presence.confirm_pod("  ", "unlabelled").await,
        PodPresenceStatus::Unknown
    );
    // The cache answers for the configured namespace, and for no other.
    assert_eq!(
        presence.check_pod_in(KUBERNETES_NAMESPACE, "cached").await,
        PodPresenceStatus::Present
    );
    assert_eq!(
        presence.check_pod_in("recorded-ns", "cached").await,
        PodPresenceStatus::Missing
    );
    assert_eq!(
        presence.check_pod_in(" ", "cached").await,
        PodPresenceStatus::Unknown
    );
    assert_eq!(
        presence.check_pod("cached").await,
        PodPresenceStatus::Present
    );
    let requests = requests.lock().unwrap().clone();
    assert_eq!(
        requests,
        vec![
            "GET /api/v1/namespaces/recorded-ns/pods/unlabelled".to_string(),
            "GET /api/v1/namespaces/recorded-ns/pods/unlabelled".to_string(),
            format!("GET /api/v1/namespaces/{KUBERNETES_NAMESPACE}/pods/unlabelled"),
            "GET /api/v1/namespaces/recorded-ns/pods/cached".to_string(),
        ],
        "one read by name each, with no label selector"
    );
    Ok(())
}

/// A row idle enough to give up as lost, with a pending desired-state queue
/// ref on its node and a claimed warm-pool slot.
async fn insert_idle_lost_row(pool: &PgPool) -> TestResult<(SandboxId, ReconcileElementRef)> {
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(pool, node_id).await?;
    insert_started_sandbox_with_active_execution(pool, sandbox_id, node_id).await?;
    let desired_state_ref = ReconcileElementRef::sandbox_desired_state(sandbox_id);
    insert_failing_queue_ref(pool, node_id, &desired_state_ref, 1, "unavailable").await?;
    insert_pool_slot_receipt(pool, sandbox_id, "claimed").await?;
    Ok((sandbox_id, desired_state_ref))
}

/// The classify path never gives a row up as lost, even when its locked plan
/// has crossed into that disposition since the advisory one: it defers, and
/// the row is given up through `mark_lost`.
#[tokio::test(flavor = "current_thread")]
async fn classify_defers_a_row_its_locked_plan_would_give_up() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (sandbox_id, _) = insert_idle_lost_row(&db.pool).await?;
    let sink =
        SubstrateActionSink::new_without_substrate(db.pool.clone()).with_lost_idle(Duration::ZERO);

    let outcome = sink
        .classify_orphan(sandbox_id, missing_pod_guard(sandbox_id))
        .await?;
    assert_eq!(
        outcome,
        ClassifyOutcome::Deferred {
            from_lifecycle: SandboxLifecycle::Started,
            reason: OrphanDeferReason::LostPlanChanged,
        }
    );
    assert_eq!(
        stored_lifecycle(&db.pool, sandbox_id).await?,
        SandboxLifecycle::Started
    );
    Ok(())
}

/// The lost write drops the sandbox's reconcile-queue state and the
/// warm-pool slot its execution claimed, in its transaction.
#[tokio::test(flavor = "current_thread")]
async fn mark_lost_drops_the_queue_state_and_the_claimed_slot() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (sandbox_id, desired_state_ref) = insert_idle_lost_row(&db.pool).await?;
    let facet = desired_state_ref.facet_str();
    assert_eq!(queued_refs(&db.pool, facet).await?, 1);
    assert!(
        pool_slot_receipt_state(&db.pool, sandbox_id)
            .await?
            .is_some()
    );
    let sink =
        SubstrateActionSink::new_without_substrate(db.pool.clone()).with_lost_idle(Duration::ZERO);

    let outcome = sink
        .mark_lost(
            sandbox_id,
            missing_pod_guard(sandbox_id),
            KUBERNETES_NAMESPACE,
        )
        .await?;
    assert_eq!(
        outcome,
        ClassifyOutcome::Lost {
            from_lifecycle: SandboxLifecycle::Started,
        }
    );
    assert_eq!(
        stored_lifecycle(&db.pool, sandbox_id).await?,
        SandboxLifecycle::Failed
    );
    assert_eq!(queued_refs(&db.pool, facet).await?, 0);
    assert_eq!(pool_slot_receipt_state(&db.pool, sandbox_id).await?, None);
    Ok(())
}

/// After the lost write, a terminated pod is deleted only when it was read
/// in the namespace the cleaner deletes in, and only on the execution's
/// recorded pod UID, so a pod of that name with another UID is left alone.
/// A pod read in another namespace, or one whose execution recorded no UID,
/// is left as it is, and nothing is deleted in its stead.
#[tokio::test(flavor = "current_thread")]
async fn mark_lost_deletes_a_terminated_pod_only_where_it_was_read() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    for (pod_namespace, uid_recorded, deleted) in [
        ("recorded-ns", true, false),
        (KUBERNETES_NAMESPACE, true, true),
        (KUBERNETES_NAMESPACE, false, false),
    ] {
        let case = format!("{pod_namespace}, uid recorded: {uid_recorded}");
        let (sandbox_id, _) = insert_idle_lost_row(&db.pool).await?;
        let cleaner = Arc::new(FakePodCleaner::new(K8sBlockingDeleteOutcome::Deleted));
        let sink = SubstrateActionSink::new_with_pod_cleaner(db.pool.clone(), cleaner.clone())
            .with_lost_idle(Duration::ZERO);
        let ClassifyGuard::PodName { name, uid, .. } = missing_pod_guard(sandbox_id) else {
            return Err("a missing-pod guard names its pod".into());
        };
        let uid = if uid_recorded {
            uid
        } else {
            clear_pod_uid(&db.pool, sandbox_id).await?;
            None
        };
        let guard = ClassifyGuard::PodName {
            name: name.clone(),
            uid: uid.clone(),
            gone: PodGone::Terminal,
        };

        let outcome = sink.mark_lost(sandbox_id, guard, pod_namespace).await?;
        assert!(
            matches!(outcome, ClassifyOutcome::Lost { .. }),
            "{case}: {outcome:?}"
        );
        let (names, uids) = if deleted {
            (vec![name], vec![uid])
        } else {
            (Vec::new(), Vec::new())
        };
        assert_eq!(cleaner.calls(), names, "{case}");
        assert_eq!(cleaner.expected_uids(), uids, "{case}");
    }
    Ok(())
}

/// The sandbox's execution recorded no pod UID.
async fn clear_pod_uid(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    let cleared = sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET pod_uid = NULL WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?
    .rows_affected();
    if cleared != 1 {
        return Err("the sandbox has no active execution".into());
    }
    Ok(())
}

#[test]
fn classify_pod_presence_marks_preempted_pods_even_while_deleting() {
    let from_json = |value: serde_json::Value| -> SandboxPodView {
        serde_json::from_value::<k8s_openapi::api::core::v1::Pod>(value)
            .expect("valid pod")
            .into()
    };

    // Kueue sets DisruptionTarget=True (TerminationByKueue) and deletes the pod.
    let kueue_preempted = from_json(serde_json::json!({
        "metadata": {
            "name": "sbx-kueue-preempted",
            "deletionTimestamp": "2026-04-12T00:00:00Z",
        },
        "status": {
            "phase": "Running",
            "podIP": "10.0.0.2",
            "conditions": [{
                "type": "DisruptionTarget",
                "status": "True",
                "reason": "TerminationByKueue",
            }],
        },
    }));
    assert_eq!(
        classify_pod_presence(&kueue_preempted),
        PodPresenceStatus::Preempted {
            terminal_failed: false,
        }
    );

    // Failed/Evicted pod without container statuses is Preempted but not confirmed terminal_failed.
    let evicted = from_json(serde_json::json!({
        "metadata": {"name": "sbx-evicted"},
        "status": {
            "phase": "Failed",
            "reason": "Evicted",
        },
    }));
    assert_eq!(
        classify_pod_presence(&evicted),
        PodPresenceStatus::Preempted {
            terminal_failed: false,
        }
    );

    // Failed/Evicted pod with all containers terminated is confirmed terminal_failed.
    let evicted_terminal = from_json(serde_json::json!({
        "metadata": {"name": "sbx-evicted-terminal"},
        "status": {
            "phase": "Failed",
            "reason": "Evicted",
            "containerStatuses": [{
                "name": "sandbox",
                "ready": false,
                "restartCount": 0,
                "image": "sandbox:test",
                "imageID": "docker-pullable://sandbox@sha256:0000",
                "state": {
                    "terminated": {
                        "exitCode": 137,
                    }
                }
            }],
        },
    }));
    assert_eq!(
        classify_pod_presence(&evicted_terminal),
        PodPresenceStatus::Preempted {
            terminal_failed: true,
        }
    );

    // A normal deleting pod without a preemption signal stays Unready.
    let normal_deleting = from_json(serde_json::json!({
        "metadata": {
            "name": "sbx-deleting",
            "deletionTimestamp": "2026-04-12T00:00:00Z",
        },
        "status": {
            "phase": "Running",
            "podIP": "10.0.0.3",
        },
    }));
    assert_eq!(
        classify_pod_presence(&normal_deleting),
        PodPresenceStatus::Unready
    );
}

#[test]
fn preempted_pod_bypasses_only_lost_idle_in_decide_disposition() {
    let started = SandboxLifecycle::Started;
    let non_idle = orphan::plan::OrphanPlanRow {
        lost_idle: false,
        ..plan_row(started)
    };

    // Non-preempted Absent/Terminal pods still wait for lost_idle.
    assert_eq!(
        decide_disposition(&non_idle, &pod_guard(PodGone::Absent)),
        OrphanDisposition::Defer(OrphanDeferReason::AwaitingLostIdle)
    );
    assert_eq!(
        decide_disposition(&non_idle, &pod_guard(PodGone::Terminal)),
        OrphanDisposition::Defer(OrphanDeferReason::AwaitingLostIdle)
    );

    // Preempted pod bypasses lost_idle and transitions to MarkLost immediately.
    assert_eq!(
        decide_disposition(&non_idle, &pod_guard(PodGone::Preempted)),
        OrphanDisposition::MarkLost
    );

    // Every other safety guard still holds for a preempted pod.
    assert_eq!(
        decide_disposition(
            &orphan::plan::OrphanPlanRow {
                creating_snapshot: true,
                ..non_idle
            },
            &pod_guard(PodGone::Preempted),
        ),
        OrphanDisposition::Defer(OrphanDeferReason::InFlightSnapshot)
    );
    assert_eq!(
        decide_disposition(
            &orphan::plan::OrphanPlanRow {
                recoverable: true,
                ..non_idle
            },
            &pod_guard(PodGone::Preempted),
        ),
        OrphanDisposition::RecoverSuspended
    );
    assert_eq!(
        decide_disposition(
            &orphan::plan::OrphanPlanRow {
                node_reports_copy: true,
                ..non_idle
            },
            &pod_guard(PodGone::Preempted),
        ),
        OrphanDisposition::QuarantineAmbiguous
    );
    assert_eq!(
        decide_disposition(
            &orphan::plan::OrphanPlanRow {
                lost_shape: false,
                ..non_idle
            },
            &pod_guard(PodGone::Preempted),
        ),
        OrphanDisposition::QuarantineAmbiguous
    );
}

#[tokio::test]
async fn preempted_pod_reconfirms_with_apiserver_and_marks_lost_on_first_sighting() {
    let candidate = candidate_with_id(1, "preempted-1");
    let sink = FakeSink::new(vec![candidate.clone()]);
    sink.lose(candidate.sandbox_id);
    sink.resolve_on_action();

    let mut presence = ScriptedPresence::default();
    presence.cached.insert(
        candidate.pod_name.clone(),
        PodPresenceStatus::Preempted {
            terminal_failed: false,
        },
    );
    presence.confirm.insert(
        (candidate.pod_namespace.clone(), candidate.pod_name.clone()),
        PodPresenceStatus::Preempted {
            terminal_failed: false,
        },
    );

    let mut reconciler = Reconciler::new(lost_config(false, 5), presence, sink);
    let report = reconciler.tick(Instant::now()).await;
    assert_eq!(report.lost, 1);
    assert_eq!(reconciler.sink.lost_actions(), vec![candidate.sandbox_id]);
    assert_eq!(
        reconciler.presence.confirms.lock().unwrap().as_slice(),
        &[(candidate.pod_namespace.clone(), candidate.pod_name.clone())]
    );

    // If the apiserver says the pod is actually Present, do not mark lost.
    let alive = candidate_with_id(2, "preempted-stale-cache");
    let sink = FakeSink::new(vec![alive.clone()]);
    sink.lose(alive.sandbox_id);
    let mut presence = ScriptedPresence::default();
    presence.cached.insert(
        alive.pod_name.clone(),
        PodPresenceStatus::Preempted {
            terminal_failed: false,
        },
    );
    presence.confirm.insert(
        (alive.pod_namespace.clone(), alive.pod_name.clone()),
        PodPresenceStatus::Present,
    );
    let mut reconciler = Reconciler::new(lost_config(false, 5), presence, sink);
    let report = reconciler.tick(Instant::now()).await;
    assert_eq!(report.lost, 0);
    assert!(reconciler.sink.lost_actions().is_empty());
}

/// A transient pod-delete failure on a preempted pod must NOT commit the
/// sandbox as `failed`: it returns a retryable `Deferred` outcome so the next
/// sweep retries, and once pod deletion succeeds it commits `failed`.
#[tokio::test(flavor = "current_thread")]
async fn mark_lost_preempted_defers_on_transient_delete_failure_and_commits_on_success()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (sandbox_id, _) = insert_idle_lost_row(&db.pool).await?;
    let ClassifyGuard::PodName { name, uid, .. } = missing_pod_guard(sandbox_id) else {
        return Err("a missing-pod guard names its pod".into());
    };
    let guard = ClassifyGuard::PodName {
        name: name.clone(),
        uid: uid.clone(),
        gone: PodGone::Preempted,
    };

    // First attempt: transient pod-delete failure defers without committing `failed`.
    let failing_cleaner = Arc::new(FakePodCleaner::new(K8sBlockingDeleteOutcome::TimedOut));
    let failing_sink =
        SubstrateActionSink::new_with_pod_cleaner(db.pool.clone(), failing_cleaner.clone())
            .with_lost_idle(Duration::from_secs(7 * 24 * 60 * 60));
    let deferred = failing_sink
        .mark_lost(sandbox_id, guard.clone(), KUBERNETES_NAMESPACE)
        .await?;
    assert_eq!(
        deferred,
        ClassifyOutcome::Deferred {
            from_lifecycle: SandboxLifecycle::Started,
            reason: OrphanDeferReason::PodCleanupUnconfirmed,
        }
    );
    assert_eq!(failing_cleaner.calls(), vec![name.clone()]);
    assert_eq!(failing_cleaner.expected_uids(), vec![uid.clone()]);
    let lifecycle_after_failure: String =
        sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
            .bind(sandbox_id)
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(lifecycle_after_failure, "started");

    // Second attempt: pod deletion succeeds and transitions the row to `failed`.
    let ok_cleaner = Arc::new(FakePodCleaner::new(K8sBlockingDeleteOutcome::Deleted));
    let ok_sink = SubstrateActionSink::new_with_pod_cleaner(db.pool.clone(), ok_cleaner.clone())
        .with_lost_idle(Duration::from_secs(7 * 24 * 60 * 60));
    let outcome = ok_sink
        .mark_lost(sandbox_id, guard, KUBERNETES_NAMESPACE)
        .await?;
    assert!(
        matches!(
            outcome,
            ClassifyOutcome::Lost {
                from_lifecycle: SandboxLifecycle::Started
            }
        ),
        "expected Lost after delete succeeded, got {outcome:?}"
    );
    assert_eq!(ok_cleaner.calls(), vec![name]);
    assert_eq!(ok_cleaner.expected_uids(), vec![uid]);
    let lifecycle_after_success: String =
        sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
            .bind(sandbox_id)
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(lifecycle_after_success, "failed");

    Ok(())
}

/// Preempted sandboxes must never commit `failed` when pod deletion cannot be
/// confirmed: a missing pod cleaner, a namespace mismatch between the pod and
/// cleaner, or an execution without a recorded pod UID must all defer with
/// `PodCleanupUnconfirmed` and leave the row untouched.
#[tokio::test(flavor = "current_thread")]
async fn mark_lost_preempted_defers_when_cleanup_cannot_be_confirmed() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };

    // Case 1: missing pod UID on the execution.
    {
        let (sandbox_id, _) = insert_idle_lost_row(&db.pool).await?;
        let ClassifyGuard::PodName { name, .. } = missing_pod_guard(sandbox_id) else {
            return Err("a missing-pod guard names its pod".into());
        };
        clear_pod_uid(&db.pool, sandbox_id).await?;
        let cleaner = Arc::new(FakePodCleaner::new(K8sBlockingDeleteOutcome::Deleted));
        let sink = SubstrateActionSink::new_with_pod_cleaner(db.pool.clone(), cleaner.clone())
            .with_lost_idle(Duration::from_secs(7 * 24 * 60 * 60));
        let guard = ClassifyGuard::PodName {
            name,
            uid: None,
            gone: PodGone::Preempted,
        };

        let outcome = sink
            .mark_lost(sandbox_id, guard, KUBERNETES_NAMESPACE)
            .await?;
        assert_eq!(
            outcome,
            ClassifyOutcome::Deferred {
                from_lifecycle: SandboxLifecycle::Started,
                reason: OrphanDeferReason::PodCleanupUnconfirmed,
            }
        );
        assert!(cleaner.calls().is_empty());
        assert_eq!(
            stored_lifecycle(&db.pool, sandbox_id).await?,
            SandboxLifecycle::Started
        );
    }

    // Case 2: pod namespace does not match cleaner namespace.
    {
        let (sandbox_id, _) = insert_idle_lost_row(&db.pool).await?;
        let ClassifyGuard::PodName { name, uid, .. } = missing_pod_guard(sandbox_id) else {
            return Err("a missing-pod guard names its pod".into());
        };
        let cleaner = Arc::new(FakePodCleaner::new(K8sBlockingDeleteOutcome::Deleted));
        let sink = SubstrateActionSink::new_with_pod_cleaner(db.pool.clone(), cleaner.clone())
            .with_lost_idle(Duration::from_secs(7 * 24 * 60 * 60));
        let guard = ClassifyGuard::PodName {
            name,
            uid,
            gone: PodGone::Preempted,
        };

        let outcome = sink.mark_lost(sandbox_id, guard, "other-ns").await?;
        assert_eq!(
            outcome,
            ClassifyOutcome::Deferred {
                from_lifecycle: SandboxLifecycle::Started,
                reason: OrphanDeferReason::PodCleanupUnconfirmed,
            }
        );
        assert!(cleaner.calls().is_empty());
        assert_eq!(
            stored_lifecycle(&db.pool, sandbox_id).await?,
            SandboxLifecycle::Started
        );
    }

    // Case 3: sink has no pod cleaner configured.
    {
        let (sandbox_id, _) = insert_idle_lost_row(&db.pool).await?;
        let ClassifyGuard::PodName { name, uid, .. } = missing_pod_guard(sandbox_id) else {
            return Err("a missing-pod guard names its pod".into());
        };
        let sink = SubstrateActionSink::new_without_substrate(db.pool.clone())
            .with_lost_idle(Duration::from_secs(7 * 24 * 60 * 60));
        let guard = ClassifyGuard::PodName {
            name,
            uid,
            gone: PodGone::Preempted,
        };

        let outcome = sink
            .mark_lost(sandbox_id, guard, KUBERNETES_NAMESPACE)
            .await?;
        assert_eq!(
            outcome,
            ClassifyOutcome::Deferred {
                from_lifecycle: SandboxLifecycle::Started,
                reason: OrphanDeferReason::PodCleanupUnconfirmed,
            }
        );
        assert_eq!(
            stored_lifecycle(&db.pool, sandbox_id).await?,
            SandboxLifecycle::Started
        );
    }

    Ok(())
}
