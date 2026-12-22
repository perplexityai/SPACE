use std::sync::Arc;

use pplx_space_node_mgr_client::proto::ReportSandboxRunningResponse;
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};

use super::*;
use crate::node_manager_transport::fake::FakeNodeManager;

fn insert(conn: &crate::db::Connection, state: SandboxState) -> String {
    let id = SandboxId::new().to_string();
    crate::db::fixture::insert_test_sandbox(conn, &id, state);
    conn.execute(
        "UPDATE sandboxes SET node_execution_id = ?2 WHERE id = ?1",
        [&id, &SandboxActivationAttemptId::new().to_string()],
    )
    .unwrap();
    id
}

/// Only a sandbox that runs for a user is reported, by the first resync or as
/// soon as it becomes started.
#[tokio::test]
async fn running_user_sandboxes_are_reported_at_startup_and_when_they_start() {
    let conn = crate::db::test_conn();
    let started = insert(&conn, SandboxState::Started);
    let resuming = insert(&conn, SandboxState::Resuming);
    let pooled = insert(&conn, SandboxState::Started);
    crate::db::set_pool_template(&conn, &pooled, Some("template")).unwrap();
    let db = SharedConnection::new(conn);

    let (sender, mut reported) = tokio::sync::mpsc::unbounded_channel();
    let node = FakeNodeManager::default()
        .unary(
            "ReportSandboxRunning",
            move |request: ReportSandboxRunningRequest| {
                // The empty request only asks whether the node meters.
                if !request.sandbox_id.is_empty() {
                    assert!(request.execution_fence.is_some());
                    sender.send(request.sandbox_id).unwrap();
                }
                Ok(ReportSandboxRunningResponse {
                    accounting_enabled: true,
                })
            },
        )
        .serve();
    let shutdown = CancellationToken::new();
    let worker = tokio::spawn(run(db.clone(), node.connector(), shutdown.clone()));
    // Well before the next resync.
    let mut next = async || {
        tokio::time::timeout(Duration::from_secs(10), reported.recv())
            .await
            .unwrap()
    };
    assert_eq!(next().await, Some(started));

    sandbox_started(&pooled);
    crate::service::auth_lookup::finish_resident_resume_after_guest_setup(
        &db,
        &resuming,
        Ok(()),
        None,
    )
    .unwrap();
    assert_eq!(next().await, Some(resuming));

    shutdown.cancel();
    worker.await.unwrap();
    reported.try_recv().unwrap_err();
}

/// A node that does not meter, or is too old to know the report, ends the pass.
#[tokio::test]
async fn a_node_without_accounting_is_not_sent_the_rest() {
    let request = || ReportSandboxRunningRequest {
        sandbox_id: SandboxId::new().to_string(),
        execution_fence: None,
    };
    for reply in [
        Ok(ReportSandboxRunningResponse {
            accounting_enabled: false,
        }),
        Err(tonic::Status::unimplemented("unknown method")),
    ] {
        let calls = Arc::new(Mutex::new(0));
        let node = FakeNodeManager::default()
            .unary("ReportSandboxRunning", {
                let calls = Arc::clone(&calls);
                move |_: ReportSandboxRunningRequest| {
                    *calls.lock().unwrap() += 1;
                    reply.clone()
                }
            })
            .serve();
        let requests = (0..10 * REPORT_CONCURRENCY).map(|_| request()).collect();
        assert!(!report(&node.connector(), requests).await);
        assert!(*calls.lock().unwrap() < 10 * REPORT_CONCURRENCY);
    }
}
