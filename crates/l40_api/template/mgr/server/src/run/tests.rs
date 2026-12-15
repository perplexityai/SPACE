use std::future::{pending, ready};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use super::*;

#[test]
fn runtime_stops_detached_tasks_before_releasing_service_ownership() {
    struct ObserveOwnershipOnDrop {
        contender: std::fs::File,
        retained: Arc<AtomicBool>,
    }

    impl Drop for ObserveOwnershipOnDrop {
        fn drop(&mut self) {
            self.retained.store(
                matches!(
                    self.contender.try_lock(),
                    Err(std::fs::TryLockError::WouldBlock)
                ),
                Ordering::SeqCst,
            );
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("service.mutex");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let service_mutex = runtime
        .block_on(ServiceMutex::acquire(
            &path,
            CancellationToken::new(),
            Duration::from_millis(1),
            None,
        ))
        .unwrap();
    let service = ServiceRuntime {
        runtime,
        service_mutex: Some(service_mutex),
    };
    let retained = Arc::new(AtomicBool::new(false));
    let witness = ObserveOwnershipOnDrop {
        contender: std::fs::File::open(&path).unwrap(),
        retained: Arc::clone(&retained),
    };
    let (started, running) = tokio::sync::oneshot::channel();
    service.runtime.spawn(async move {
        let _witness = witness;
        started.send(()).unwrap();
        pending::<()>().await;
    });
    service.runtime.block_on(running).unwrap();

    drop(service);

    assert!(retained.load(Ordering::SeqCst));
    std::fs::File::open(path).unwrap().try_lock().unwrap();
}

#[tokio::test]
async fn drain_requires_worker_and_server_quiescence() {
    for (worker_quiescent, server_quiescent) in
        [(false, false), (false, true), (true, false), (true, true)]
    {
        let completed = drain_service(
            ready(worker_quiescent),
            async {
                if !server_quiescent {
                    pending::<()>().await;
                }
            },
            Duration::ZERO,
        )
        .await;
        assert_eq!(
            completed,
            worker_quiescent && server_quiescent,
            "worker_quiescent={worker_quiescent}, server_quiescent={server_quiescent}",
        );
    }
}

/// Template Manager advertises forward rules exactly while it stores them, so
/// node-controller sends it a template policy with rules only then.
#[tokio::test]
async fn forward_rules_capability_matches_what_template_manager_stores() {
    use tonic_health::pb::health_server::Health;
    let (reporter, _service) = pplx_space_grpc_server::grpc_health_service();
    advertise_capabilities(&reporter).await;
    let health = tonic_health::server::HealthService::from_health_reporter(reporter);
    let status = health
        .check(tonic::Request::new(tonic_health::pb::HealthCheckRequest {
            service: pplx_space_template_mgr_client::EGRESS_FORWARD_RULES_POLICIES_HEALTH_SERVICE
                .to_owned(),
        }))
        .await
        .expect("the capability is registered")
        .into_inner()
        .status;
    let expected = if crate::service::STORES_EGRESS_FORWARD_RULES {
        tonic_health::pb::health_check_response::ServingStatus::Serving
    } else {
        tonic_health::pb::health_check_response::ServingStatus::NotServing
    };
    assert_eq!(status, expected as i32);
}
