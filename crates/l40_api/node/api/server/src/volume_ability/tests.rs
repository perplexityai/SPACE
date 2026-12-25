use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

use super::*;

#[test]
fn node_api_does_not_yet_serve_s3_volumes() {
    assert_eq!(
        report(),
        ReportVolumeCapabilityRequest {
            serves_s3_volumes: false,
        }
    );
}

#[test]
fn the_report_interval_is_shorter_than_node_ctl_keeps_a_report() {
    // node-ctl forgets a report after 60 s. That limit is private to node-ctl, so it is repeated.
    assert!(REPORT_INTERVAL < Duration::from_secs(60));
    assert_eq!(REPORT_INTERVAL, Duration::from_secs(15));
}

/// Counts the reports that failed, by the one line the report loop logs for each.
struct FailedReports(Arc<AtomicUsize>);

impl Subscriber for FailedReports {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_event() && metadata.target().ends_with("::volume_ability")
    }

    fn event(&self, _: &Event<'_>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

#[tokio::test(start_paused = true)]
async fn a_failed_report_is_sent_again_until_shutdown() {
    let failed = Arc::new(AtomicUsize::new(0));
    let _log = tracing::subscriber::set_default(FailedReports(Arc::clone(&failed)));
    let shutdown = CancellationToken::new();
    // Nothing listens at the test's own socket, so every report fails.
    let dir = tempfile::tempdir().expect("tempdir");
    let reports = tokio::spawn(report_to_node_ctl(
        pplx_space_node_api_client::node_ctl_lazy_at(&dir.path().join("node-ctl.sock")),
        shutdown.clone(),
    ));
    tokio::time::sleep(REPORT_INTERVAL * 2 + Duration::from_secs(1)).await;
    assert_eq!(failed.load(Ordering::SeqCst), 3);

    shutdown.cancel();
    tokio::time::timeout(REPORT_INTERVAL, reports)
        .await
        .expect("the report loop stops on shutdown")
        .expect("the report task");
}
