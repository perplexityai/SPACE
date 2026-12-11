use std::sync::{Arc, Mutex};

use super::*;

#[derive(Clone, Default)]
struct FakeSink {
    requests: Arc<Mutex<Vec<(Duration, u32)>>>,
    reports: Arc<Mutex<Vec<TickReport>>>,
    cancel_after_first: Option<CancellationToken>,
}

impl FakeSink {
    fn push_report(&self, report: TickReport) {
        self.reports.lock().unwrap().push(report);
    }

    fn requests(&self) -> Vec<(Duration, u32)> {
        self.requests.lock().unwrap().clone()
    }
}

impl RetentionSink for FakeSink {
    async fn gc_expired_sessions(
        &self,
        grace: Duration,
        max_records: u32,
    ) -> Result<TickReport, DbError> {
        self.requests.lock().unwrap().push((grace, max_records));
        if let Some(token) = &self.cancel_after_first {
            token.cancel();
        }
        Ok(self.reports.lock().unwrap().pop().unwrap_or_default())
    }
}

fn config(
    grace_secs: u64,
    max_records_per_batch: u32,
    max_batches_per_tick: u32,
) -> ReconcilerConfig {
    ReconcilerConfig {
        tick: Duration::from_secs(60),
        grace: Duration::from_secs(grace_secs),
        max_records_per_batch,
        max_batches_per_tick,
    }
}

fn batch(sessions_deleted: u64) -> TickReport {
    TickReport { sessions_deleted }
}

#[tokio::test]
async fn tick_uses_configured_batch_and_grace() {
    let sink = FakeSink::default();
    sink.push_report(batch(7));
    let reconciler = Reconciler::new(config(900, 42, 20), sink.clone());

    let report = reconciler.tick().await.expect("tick should succeed");

    assert_eq!(sink.requests(), vec![(Duration::from_secs(900), 42)]);
    assert_eq!(report, batch(7));
}

/// A full batch means more may be expired, so the tick runs another, until
/// one comes back short.
#[tokio::test]
async fn tick_keeps_deleting_while_batches_come_back_full() {
    let sink = FakeSink::default();
    // Reports are popped from the end: two full batches, then a short batch.
    for report in [batch(3), batch(10), batch(10)] {
        sink.push_report(report);
    }
    let reconciler = Reconciler::new(config(900, 10, 20), sink.clone());

    let report = reconciler.tick().await.expect("tick should succeed");

    assert_eq!(sink.requests().len(), 3);
    assert_eq!(report, batch(23));
}

/// However far behind retention is, one tick runs at most its budget of
/// batches and leaves the rest for the next.
#[tokio::test]
async fn tick_stops_at_its_batch_budget() {
    let sink = FakeSink::default();
    for _ in 0..5 {
        sink.push_report(batch(10));
    }
    let reconciler = Reconciler::new(config(900, 10, 3), sink.clone());

    let report = reconciler.tick().await.expect("tick should succeed");

    assert_eq!(sink.requests().len(), 3);
    assert_eq!(report, batch(30));
}

/// When shutdown is requested during a full batch, the tick finishes that
/// batch and does not start another.
#[tokio::test]
async fn tick_stops_between_batches_on_shutdown() {
    let shutdown = CancellationToken::new();
    let sink = FakeSink {
        cancel_after_first: Some(shutdown.clone()),
        ..FakeSink::default()
    };
    for _ in 0..5 {
        sink.push_report(batch(10));
    }
    let reconciler = Reconciler::new(config(900, 10, 20), sink.clone());

    let report = reconciler
        .tick_until(&shutdown)
        .await
        .expect("tick should succeed");

    assert_eq!(sink.requests().len(), 1);
    assert_eq!(report, batch(10));
}
