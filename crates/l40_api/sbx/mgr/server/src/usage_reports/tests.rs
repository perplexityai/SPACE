use std::sync::Arc;

use pplx_space_node_mgr_client::proto::ReportSandboxRunningResponse;
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};

use super::*;
use crate::node_manager_transport::fake::FakeNodeManager;
use crate::state::SandboxState;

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

#[test]
fn an_owner_that_cannot_be_saved_is_cleared() {
    let conn = crate::db::test_conn();
    let id = insert(&conn, SandboxState::Started);
    save_owner(&conn, &id, "previous");
    conn.execute_batch(
        "CREATE TRIGGER refuse_owner BEFORE UPDATE OF usage_owner_json ON sandboxes
         WHEN NEW.usage_owner_json IS NOT NULL
         BEGIN SELECT RAISE(ROLLBACK, 'full'); END;",
    )
    .unwrap();
    save_owner(&conn, &id, "next");
    assert_eq!(crate::db::usage_owner(&conn, &id).unwrap(), None);
}

/// Only a sandbox that runs for a user is reported, by the first resync or as
/// soon as it becomes started.
#[tokio::test]
async fn running_user_sandboxes_are_reported_at_startup_and_when_they_start() {
    let conn = crate::db::test_conn();
    let started = insert(&conn, SandboxState::Started);
    let owner = r#"{"tenant_id":null,"metadata":{"tag":"fixture"}}"#;
    crate::db::set_usage_owner(&conn, &started, owner).unwrap();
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
                    sender
                        .send((request.sandbox_id, request.usage_owner_json))
                        .unwrap();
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
    assert_eq!(next().await, Some((started, Some(owner.to_owned()))));

    sandbox_started(&pooled);
    crate::service::auth_lookup::finish_resident_resume_after_guest_setup(
        &db,
        &resuming,
        Ok(()),
        None,
        Some(owner),
    )
    .unwrap();
    assert_eq!(next().await, Some((resuming, Some(owner.to_owned()))));

    shutdown.cancel();
    worker.await.unwrap();
    reported.try_recv().unwrap_err();
}

/// A new sandbox waits neither for a resync that node-manager is slow to
/// answer, nor for the next one after node-manager failed to say whether it
/// meters.
#[tokio::test]
async fn a_new_sandbox_does_not_wait_for_a_resync() {
    for probe_fails in [false, true] {
        let conn = crate::db::test_conn();
        let stuck: HashSet<String> = (0..2 * REPORT_CONCURRENCY)
            .map(|_| insert(&conn, SandboxState::Started))
            .collect();
        let new = insert(&conn, SandboxState::Started);
        crate::db::set_pool_template(&conn, &new, Some("template")).unwrap();
        let db = SharedConnection::new(conn);
        let (sender, mut reported) = tokio::sync::mpsc::unbounded_channel();
        let node = FakeNodeManager::default()
            .unary_async("ReportSandboxRunning", {
                let stuck = stuck.clone();
                move |request: ReportSandboxRunningRequest| {
                    let hang = stuck.contains(&request.sandbox_id);
                    let fail = probe_fails && request.sandbox_id.is_empty();
                    sender.send(request.sandbox_id).unwrap();
                    async move {
                        if hang {
                            std::future::pending::<()>().await;
                        }
                        if fail {
                            return Err(tonic::Status::unavailable("restarting"));
                        }
                        Ok(ReportSandboxRunningResponse {
                            accounting_enabled: true,
                        })
                    }
                }
            })
            .serve();
        let queue = Started::default();
        let reporter = Reporter::new(db.clone(), node.connector(), &queue);
        if probe_fails {
            assert!(!reporter.probe().await);
            assert_eq!(reported.recv().await.unwrap(), "");
        }
        let start_one = async {
            assert_eq!(reported.recv().await.unwrap(), "");
            if !probe_fails {
                for _ in 0..REPORT_CONCURRENCY {
                    assert!(stuck.contains(&reported.recv().await.unwrap()));
                }
            }
            crate::db::set_pool_template(&db.lock().unwrap(), &new, None).unwrap();
            queue.add(&new);
            assert_eq!(reported.recv().await, Some(new));
        };
        tokio::select! {
            () = reporter.run(CancellationToken::new()) => unreachable!(),
            // Before the stuck reports time out.
            result = tokio::time::timeout(REPORT_TIMEOUT / 2, start_one) => result.unwrap(),
        }
    }
}

/// A node that does not meter, or is too old to know the report, ends the pass.
#[tokio::test]
async fn a_node_without_accounting_is_not_sent_the_rest() {
    let running = || RunningExecution {
        usage_owner_json: None,
        sandbox_id: SandboxId::new().to_string(),
        execution: SandboxActivationAttemptId::new(),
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
        let running = (0..10 * REPORT_CONCURRENCY).map(|_| running()).collect();
        assert!(!report(&node.connector(), running).await);
        assert!(*calls.lock().unwrap() < 10 * REPORT_CONCURRENCY);
    }
}
