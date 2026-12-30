use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::sync::oneshot;
use tokio_stream::wrappers::UnixListenerStream;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_server::{Health, HealthServer};
use tonic_health::pb::{HealthCheckRequest, HealthCheckResponse};

use super::*;

/// What a swap does once this server's second check arrives: puts the next
/// server's socket at the path the reader dials, and starts this server's
/// shutdown.
struct Swap {
    next: PathBuf,
    socket: PathBuf,
    shutdown: oneshot::Sender<()>,
}

/// A health service that reports every service serving. Given a [`Swap`],
/// its second check performs it and answers only after the shutdown has
/// begun, so the connection closes once that answer is sent.
struct AllServing {
    checks: AtomicUsize,
    swap: Mutex<Option<Swap>>,
}

impl AllServing {
    fn new(swap: Option<Swap>) -> Self {
        Self {
            checks: AtomicUsize::new(0),
            swap: Mutex::new(swap),
        }
    }
}

#[tonic::async_trait]
impl Health for AllServing {
    async fn check(
        &self,
        _request: tonic::Request<HealthCheckRequest>,
    ) -> Result<tonic::Response<HealthCheckResponse>, tonic::Status> {
        if self.checks.fetch_add(1, Ordering::SeqCst) == 1 {
            let swap = self.swap.lock().unwrap().take();
            if let Some(swap) = swap {
                std::fs::rename(&swap.next, &swap.socket).unwrap();
                swap.shutdown.send(()).unwrap();
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        Ok(tonic::Response::new(HealthCheckResponse {
            status: ServingStatus::Serving as i32,
        }))
    }

    type WatchStream = Pin<
        Box<dyn tokio_stream::Stream<Item = Result<HealthCheckResponse, tonic::Status>> + Send>,
    >;

    async fn watch(
        &self,
        _request: tonic::Request<HealthCheckRequest>,
    ) -> Result<tonic::Response<Self::WatchStream>, tonic::Status> {
        Err(tonic::Status::unimplemented("watch"))
    }
}

/// Serve `health` on a new socket at `path` until `shutdown` resolves.
fn serve(
    path: &Path,
    health: AllServing,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    let listener = tokio::net::UnixListener::bind(path).unwrap();
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(HealthServer::new(health))
            .serve_with_incoming_shutdown(UnixListenerStream::new(listener), shutdown)
            .await
            .unwrap();
    })
}

#[tokio::test]
async fn one_manager_answers_all_three_checks() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("sbx-mgr.sock");
    let _server = serve(&socket, AllServing::new(None), std::future::pending());
    assert_eq!(
        SandboxManagerHealth::new(&socket).read().await,
        ManagerAnswer {
            guarded_lifecycle_v2: true,
            accepts_forward_rules: true,
            enforces_forward_rules: true,
        }
    );
}

#[tokio::test]
async fn a_manager_swapped_after_the_second_answer_fails_the_third_check() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("sbx-mgr.sock");
    let next = dir.path().join("next.sock");
    let _next = serve(&next, AllServing::new(None), std::future::pending());
    let (shutdown, stop) = oneshot::channel();
    let first = serve(
        &socket,
        AllServing::new(Some(Swap {
            next,
            socket: socket.clone(),
            shutdown,
        })),
        async {
            let _ = stop.await;
        },
    );
    assert_eq!(
        SandboxManagerHealth::new(&socket).read().await,
        ManagerAnswer {
            guarded_lifecycle_v2: true,
            accepts_forward_rules: true,
            enforces_forward_rules: false,
        }
    );
    first.await.unwrap();
}

#[tokio::test]
async fn no_manager_answers_nothing() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(
        SandboxManagerHealth::new(dir.path().join("missing.sock"))
            .read()
            .await,
        ManagerAnswer::default()
    );
}

/// Where test hooks are compiled in, the hook names one worker; elsewhere it
/// is never read.
#[test]
fn the_assume_hook_names_only_this_worker() {
    let cases = [
        (None, "kind-worker", ManagerAssumption::None),
        (
            Some("kind-worker"),
            "kind-worker",
            ManagerAssumption::ForwardRules,
        ),
        (
            Some(" kind-worker "),
            "kind-worker",
            ManagerAssumption::ForwardRules,
        ),
        (Some("kind-worker2"), "kind-worker", ManagerAssumption::None),
        (Some(" "), "", ManagerAssumption::None),
    ];
    for (hook, node_name, expected) in cases {
        let mut env = pplx_space_test_env::TestEnv::default();
        if let Some(hook) = hook {
            env.set(
                "SPACE_NODECTL_TEST_EGRESS_FORWARD_RULES_ASSUME_SERVED",
                hook,
            );
        }
        let hooks_live =
            pplx_space_test_hooks::test_hook(&env, ASSUME_FORWARD_RULES_HOOK).is_some();
        let expected = if hooks_live || hook.is_none() {
            expected
        } else {
            ManagerAssumption::None
        };
        assert_eq!(assumption(&env, node_name), expected, "{hook:?}");
    }
}
