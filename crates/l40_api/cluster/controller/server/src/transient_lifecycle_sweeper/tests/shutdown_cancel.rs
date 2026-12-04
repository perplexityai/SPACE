//! Shutdown cancellation during slow worker `node-api` probes (`tick / 2` = 30s
//! vs `SHUTDOWN_DRAIN_TIMEOUT` = 10s).

use std::sync::Arc;
use std::time::Duration;

use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use super::*;

async fn run_tick_aborted_on_probe_hang(
    config: ReconcilerConfig,
    setup: impl FnOnce(&FakeSink),
) -> (Reconciler<FakeSink>, TickReport) {
    let sink = FakeSink::new();
    let entered = Arc::new(Notify::new());
    let entered_for_task = Arc::clone(&entered);
    sink.set_probe_hang(entered);
    setup(&sink);

    let reconciler = Reconciler::new(config, sink);
    let shutdown_token = CancellationToken::new();
    let cancel = shutdown_token.clone();
    tokio::spawn(async move {
        entered_for_task.notified().await;
        cancel.cancel();
    });

    let report = tokio::time::timeout(
        Duration::from_secs(1),
        reconciler.tick_until(&shutdown_token),
    )
    .await
    .expect("tick_until must exit promptly once shutdown_token fires");
    assert_eq!(reconciler.sink.probe_calls().len(), 1);
    (reconciler, report)
}

#[tokio::test(start_paused = true)]
async fn tick_until_aborts_inflight_transient_probe_on_shutdown() {
    let (reconciler, report) = run_tick_aborted_on_probe_hang(sweep_config(), |sink| {
        let mut row = candidate(SandboxLifecycle::Creating);
        row.node_name = Some("worker-restarting".to_string());
        sink.enqueue_candidates(SandboxLifecycle::Creating, vec![row]);
    })
    .await;

    assert_eq!(report.aged_out, 0);
    assert_eq!(report.deferred, 0);
    assert!(reconciler.sink.fail_calls().is_empty());
    assert!(reconciler.sink.cleanup_calls().is_empty());
}

#[tokio::test(start_paused = true)]
async fn tick_until_aborts_inflight_failed_cleanup_probe_on_shutdown() {
    let mut config = sweep_config();
    config.enabled = false;
    config.failed_cleanup_enabled = true;
    let (reconciler, report) = run_tick_aborted_on_probe_hang(config, |sink| {
        let mut row = failed_candidate(SandboxId::new());
        row.node_name = Some("worker-restarting".to_string());
        sink.enqueue_failed_cleanup(vec![row]);
    })
    .await;

    assert_eq!(report.failed_cleanup_attempts, 0);
    assert!(reconciler.sink.failed_cleanup_attempts().is_empty());
    assert!(reconciler.sink.failed_execution_cleanup_calls().is_empty());
}
