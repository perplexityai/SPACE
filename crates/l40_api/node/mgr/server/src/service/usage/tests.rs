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
    service.usage_reports = UsageReports::new(true);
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
    use UsageTransition::{HaltRequested, PauseFailed, Paused, VerifiedRunning};
    let failed = || Err(Status::internal("injected pause failure"));
    for (case, pause, vm_state, refuse, outcome, changed_after) in [
        ("paused", Ok(()), "Paused", None, Some(Paused), None),
        (
            "still running",
            failed(),
            "Running",
            None,
            Some(PauseFailed),
            None,
        ),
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
    service.usage_reports = UsageReports::default();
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
