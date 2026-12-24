use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;
use crate::runtime_supervisor_client::tests::{SupervisorScript, scripted_in_process_client};
use crate::service::tests::service_tests::{
    allocate_test_lease, bind_test_execution, root_request, service_for_unit_tests,
    stale_test_fence,
};

const SANDBOX: &str = "00000000-0000-4000-8000-000000000001";

/// A Firecracker API that reports `state` until the test ends.
fn firecracker(state: &'static str) -> (tempfile::TempDir, FcApiClient) {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("firecracker.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    tokio::spawn(async move {
        while let Ok((mut connection, _)) = listener.accept().await {
            let _ = connection.read(&mut [0; 4096]).await;
            let body = format!(r#"{{"state":"{state}"}}"#);
            let _ = connection
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await;
        }
    });
    (directory, FcApiClient::new(&socket))
}

type Sent = Arc<Mutex<Vec<(UsageTransition, String)>>>;

/// A metering service whose supervisor records each report, failing those
/// `refuse` names.
async fn metering_service(refuse: Option<UsageTransition>) -> (NodeManagerService, Sent) {
    let sent = Sent::default();
    let mut service = service_for_unit_tests().await;
    service.usage_reports = UsageReports {
        // Not the host's own cache, which the test may be unable to read.
        sandbox_cache: Path::new("/nonexistent").into(),
        ..UsageReports::new(true)
    };
    service.runtime_supervisor = scripted_in_process_client(SupervisorScript {
        usage_transition: Some(Arc::new({
            let sent = Arc::clone(&sent);
            move |request| {
                assert!(usage_report::instant_at(request.observed_monotonic_ns).is_some());
                sent.lock()
                    .unwrap()
                    .push((request.transition(), request.continuity_id.clone()));
                if Some(request.transition()) == refuse {
                    return Err(Status::internal("injected refusal"));
                }
                Ok(())
            }
        })),
        ..Default::default()
    });
    (service, sent)
}

fn running(fence: crate::proto::ExecutionFence) -> ReportSandboxRunningRequest {
    ReportSandboxRunningRequest {
        usage_owner_json: None,
        sandbox_id: SANDBOX.to_owned(),
        execution_fence: Some(fence),
    }
}

/// Only the bound execution's VM, seen running, is reported.
#[tokio::test]
async fn a_running_report_needs_the_bound_execution_and_a_running_vm() {
    let (service, sent) = metering_service(None).await;
    allocate_test_lease(&service, SANDBOX);
    let fence = bind_test_execution(&service, SANDBOX);
    let (_paused, paused_vm) = firecracker("Paused");
    let (_running, running_vm) = firecracker("Running");

    for (client, fence) in [
        (&running_vm, stale_test_fence()),
        (&paused_vm, fence.clone()),
    ] {
        let error = service
            .report_running_vm(client, running(fence))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    }
    assert!(sent.lock().unwrap().is_empty());

    service
        .report_running_vm(&running_vm, running(fence))
        .await
        .unwrap();
    assert_eq!(
        *sent.lock().unwrap(),
        [(
            UsageTransition::VerifiedRunning,
            service.usage_reports.process.to_string()
        )]
    );
}

/// The pause's own result stands whatever happens to its reports, and every
/// report after one that may be lost carries a new continuity.
#[tokio::test]
async fn a_pause_reports_its_outcome_and_a_lost_report_changes_the_continuity() {
    use UsageTransition::{HaltRequested, Paused, VerifiedRunning};
    let failed = || Err(Status::internal("injected pause failure"));
    for (case, pause, vm_state, refuse, outcome, changed_after) in [
        ("paused", Ok(()), "Paused", None, Some(Paused), None),
        ("unknown state", failed(), "Paused", None, None, Some(1)),
        (
            "lost outcome",
            Ok(()),
            "Paused",
            Some(Paused),
            Some(Paused),
            Some(2),
        ),
        (
            "lost request",
            Ok(()),
            "Paused",
            Some(HaltRequested),
            Some(Paused),
            Some(1),
        ),
    ] {
        let (service, sent) = metering_service(refuse).await;
        allocate_test_lease(&service, SANDBOX);
        let fence = bind_test_execution(&service, SANDBOX);
        let (_vm, client) = firecracker(vm_state);
        let expected = pause.is_ok();
        let result = service
            .pause_reported(&client, SANDBOX, &fence.execution_id, async { pause })
            .await;
        assert_eq!(result.is_ok(), expected, "{case}");

        let (_resumed, client) = firecracker("Running");
        for _ in 0..2 {
            service
                .report_running_vm(&client, running(fence.clone()))
                .await
                .unwrap();
        }
        let sent = sent.lock().unwrap();
        let kinds: Vec<_> = [HaltRequested]
            .into_iter()
            .chain(outcome)
            .chain([VerifiedRunning; 2])
            .collect();
        assert_eq!(
            sent.iter().map(|(kind, _)| *kind).collect::<Vec<_>>(),
            kinds,
            "{case}"
        );
        let changes: Vec<_> = (1..sent.len())
            .filter(|&index| sent[index].1 != sent[index - 1].1)
            .collect();
        assert_eq!(changes, Vec::from_iter(changed_after), "{case}");
    }
}

/// Without Firecracker's own answer the pause may still land, so a VM seen
/// running afterwards does not continue the count.
#[tokio::test]
async fn only_a_pause_that_firecracker_refused_continues_the_count() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Reply {
        Refusal,
        Disconnect,
        Silence,
    }
    for reply in [Reply::Refusal, Reply::Disconnect, Reply::Silence] {
        let (service, sent) = metering_service(None).await;
        let (_running, probed) = firecracker("Running");
        let directory = tempfile::tempdir().unwrap();
        let socket = directory.path().join("firecracker.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let server = tokio::spawn(async move {
            let (mut connection, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"}") {
                assert_ne!(connection.read_buf(&mut request).await.unwrap(), 0);
            }
            match reply {
                Reply::Refusal => connection
                    .write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
                    .await
                    .unwrap(),
                Reply::Disconnect => {}
                Reply::Silence => std::future::pending().await,
            }
        });
        let pausing = FcApiClient::new(&socket);
        let pause = crate::service::snapshots::set_firecracker_paused(
            &pausing,
            true,
            std::time::Duration::from_millis(500),
        );
        let error = service
            .pause_reported(&probed, SANDBOX, "", pause)
            .await
            .unwrap_err();
        server.abort();
        let source = std::error::Error::source(&error).and_then(|source| source.downcast_ref());
        match reply {
            Reply::Refusal => assert!(matches!(source, Some(FcApiError::Status { .. }))),
            Reply::Disconnect => assert!(matches!(source, Some(FcApiError::Hyper(_)))),
            Reply::Silence => assert_eq!(error.code(), tonic::Code::DeadlineExceeded),
        }

        let refused = reply == Reply::Refusal;
        let reported_failure = sent
            .lock()
            .unwrap()
            .iter()
            .any(|(kind, _)| *kind == UsageTransition::PauseFailed);
        assert_eq!(reported_failure, refused, "{reply:?}");
        assert_eq!(
            service.usage_reports.broken().is_empty(),
            refused,
            "{reply:?}"
        );
    }
}

/// A stop reports the time up to it, and is not held back by a failed report.
#[tokio::test]
async fn a_stop_is_announced_before_the_runtime_is_stopped() {
    let (mut service, sent) = metering_service(None).await;
    allocate_test_lease(&service, SANDBOX);
    bind_test_execution(&service, SANDBOX);
    let stopped = Arc::new(Mutex::new(None));
    service.runtime_supervisor = scripted_in_process_client(SupervisorScript {
        usage_transition: Some(Arc::new({
            let sent = Arc::clone(&sent);
            move |request| {
                sent.lock()
                    .unwrap()
                    .push((request.transition(), request.continuity_id));
                Err(Status::internal("injected refusal"))
            }
        })),
        stop_runtime: Some(Arc::new({
            let (sent, stopped) = (Arc::clone(&sent), Arc::clone(&stopped));
            move |_| {
                *stopped.lock().unwrap() = Some(sent.lock().unwrap().len());
                Ok(Default::default())
            }
        })),
        ..Default::default()
    });
    crate::service::cleanup_helpers::stop_sandbox_runtime_with_supervisor(
        &service, SANDBOX, true, None,
    )
    .await
    .unwrap();
    assert_eq!(*stopped.lock().unwrap(), Some(1));
    assert_eq!(sent.lock().unwrap()[0].0, UsageTransition::HaltRequested);
    assert!(service.usage_reports.broken().is_empty());
}

/// Off by default: the sender learns to stop, and pauses report nothing.
#[tokio::test]
async fn a_node_without_accounting_reports_nothing() {
    let (mut service, sent) = metering_service(None).await;
    service.usage_reports = UsageReports::new(false);
    let reply = service
        .report_sandbox_running(root_request(running(stale_test_fence())))
        .await
        .unwrap();
    assert!(!reply.into_inner().accounting_enabled);
    let (_vm, client) = firecracker("Running");
    service
        .pause_reported(&client, SANDBOX, "", async { Ok(()) })
        .await
        .unwrap();
    assert!(sent.lock().unwrap().is_empty());
}

/// Reads left behind by reports that gave up are bounded, and a finished one
/// makes room again.
#[tokio::test]
async fn hung_metadata_reads_do_not_pile_up() {
    let (service, _) = metering_service(None).await;
    let reports = &service.usage_reports;
    let (release, hang) = std::sync::mpsc::channel::<()>();
    let hang = Arc::new(Mutex::new(hang));
    let results = futures_util::future::join_all((0..METADATA_READS + 3).map(|_| {
        let hang = Arc::clone(&hang);
        reports.read_metadata(&service, move || {
            // Until `release` is dropped.
            let _ = hang.lock().unwrap().recv();
            Ok(())
        })
    }))
    .await;
    for result in results {
        assert_eq!(result.unwrap_err().code(), tonic::Code::Unavailable);
    }
    // Held by the reads, not by the reports that gave up.
    assert_eq!(reports.metadata_reads.available_permits(), 0);
    drop(release);
    reports.read_metadata(&service, || Ok(())).await.unwrap();
}

/// A pause of an execution that already stopped leaves nothing behind once the
/// sandbox next stops.
#[tokio::test]
async fn a_failed_report_is_forgotten_when_the_sandbox_next_stops() {
    let (mut service, _) = metering_service(None).await;
    service.runtime_supervisor = scripted_in_process_client(SupervisorScript {
        usage_transition: Some(Arc::new(|_| Ok(()))),
        stop_runtime: Some(Arc::new(|_| Ok(Default::default()))),
        ..Default::default()
    });
    let reports = &service.usage_reports;
    let gone = FcApiClient::new("/nonexistent/firecracker.sock");
    service
        .pause_reported(&gone, SANDBOX, "stopped-before", async {
            Err(Status::unavailable("no VM"))
        })
        .await
        .unwrap_err();
    assert_ne!(reports.continuity(SANDBOX), reports.process);
    allocate_test_lease(&service, SANDBOX);
    bind_test_execution(&service, SANDBOX);
    crate::service::cleanup_helpers::stop_sandbox_runtime_with_supervisor(
        &service, SANDBOX, true, None,
    )
    .await
    .unwrap();
    assert!(reports.broken().is_empty());
}
