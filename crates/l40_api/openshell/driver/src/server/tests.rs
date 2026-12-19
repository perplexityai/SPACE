use std::time::Duration;

use hyper_util::rt::TokioIo;
use pplx_space_openshell_protocol::COMPUTE_CONTRACT_CAPABILITY;
use pplx_space_openshell_protocol::openshell::compute::v1::compute_driver_client::ComputeDriverClient;
use pplx_space_openshell_protocol::openshell::compute::v1::{
    AuthenticateSandboxRequest, GetCapabilitiesRequest, ListSandboxesRequest,
    SuspendSandboxRequest, WatchSandboxesRequest,
};
use pplx_space_openshell_protocol::openshell::extension::v1::{PeerMetadata, ProtocolVersion};
use tokio::net::UnixStream;
use tokio::task::JoinHandle;
use tonic::Code;
use tonic::transport::{Endpoint, Uri};
use tower::service_fn;

use super::*;
use crate::capabilities::{CAP_NO_GUEST_SUPERVISOR, CAP_SANDBOX_WIDE_NETWORK_POLICY, DRIVER_NAME};
use crate::test_support::FakeSpace;

async fn connect_uds(socket_path: PathBuf) -> ComputeDriverClient<tonic::transport::Channel> {
    let channel = Endpoint::try_from("http://[::]:50051")
        .expect("static URI is valid")
        .connect_timeout(WAIT)
        .timeout(WAIT)
        .connect_with_connector(service_fn(move |_: Uri| {
            let path = socket_path.clone();
            async move {
                let stream = UnixStream::connect(path).await?;
                Ok::<_, std::io::Error>(TokioIo::new(stream))
            }
        }))
        .await
        .expect("client should connect to Unix socket");
    ComputeDriverClient::new(channel)
}

/// Upper bound for each wait in these tests, including every unary RPC, so a
/// regression fails instead of hanging.
const WAIT: Duration = Duration::from_secs(10);

/// OpenShell v0.1.13 Gateway metadata that requires `capability` of the driver.
fn gateway_requiring(capability: &str) -> PeerMetadata {
    PeerMetadata {
        protocol_version: Some(ProtocolVersion { major: 1, minor: 0 }),
        implementation_name: "openshell/gateway".to_owned(),
        implementation_version: "0.1.13".to_owned(),
        supported_capabilities: vec![COMPUTE_CONTRACT_CAPABILITY.to_owned()],
        required_capabilities: vec![capability.to_owned()],
    }
}

fn test_config(socket_path: &Path, default_image: &str) -> DriverConfig {
    let mut cfg = DriverConfig::new(
        socket_path.to_path_buf(),
        "https://space.example.invalid"
            .parse()
            .expect("valid endpoint"),
    );
    cfg.default_image = default_image.to_owned();
    cfg
}

/// Starts `serve` and waits until the driver answers `GetCapabilities` on
/// `socket_path`.
async fn start_driver(
    cfg: DriverConfig,
) -> (CancellationToken, JoinHandle<Result<(), ServeError>>) {
    start_driver_on(cfg, &FakeSpace::new()).await
}

async fn start_driver_on(
    cfg: DriverConfig,
    space: &FakeSpace,
) -> (CancellationToken, JoinHandle<Result<(), ServeError>>) {
    let socket_path = cfg.socket_path.clone();
    let shutdown_token = CancellationToken::new();
    let server_task = tokio::spawn(serve(cfg, space.api(), shutdown_token.clone()));
    tokio::time::timeout(WAIT, async {
        while UnixStream::connect(&socket_path).await.is_err() {
            assert!(!server_task.is_finished(), "driver exited before serving");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("driver should start serving");
    (shutdown_token, server_task)
}

async fn stop_driver(
    shutdown_token: CancellationToken,
    server_task: JoinHandle<Result<(), ServeError>>,
) {
    shutdown_token.cancel();
    tokio::time::timeout(WAIT, server_task)
        .await
        .expect("driver should exit after shutdown")
        .expect("server join")
        .expect("server clean shutdown");
}

async fn advertised_image(socket_path: &Path) -> String {
    let mut client = connect_uds(socket_path.to_path_buf()).await;
    tokio::time::timeout(
        WAIT,
        client.get_capabilities(GetCapabilitiesRequest {
            gateway: Some(gateway_requiring(COMPUTE_CONTRACT_CAPABILITY)),
        }),
    )
    .await
    .expect("GetCapabilities should answer")
    .expect("GetCapabilities should succeed")
    .into_inner()
    .default_image
}

async fn serve_expecting_failure(cfg: DriverConfig) -> ServeError {
    tokio::time::timeout(
        WAIT,
        serve(cfg, FakeSpace::new().api(), CancellationToken::new()),
    )
    .await
    .expect("rejected start should return promptly")
    .expect_err("start should be rejected")
}

#[tokio::test]
async fn unix_socket_handshake_and_unsupported_rpcs() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sock = dir.path().join("space-driver.sock");
    let cfg = DriverConfig::new(
        sock.clone(),
        "https://space.example.invalid"
            .parse()
            .expect("valid endpoint"),
    );
    let (shutdown_token, server_task) = start_driver(cfg).await;

    let mut client = connect_uds(sock.clone()).await;

    // 1. Compatible gateway handshake succeeds.
    let caps = client
        .get_capabilities(GetCapabilitiesRequest {
            gateway: Some(gateway_requiring(COMPUTE_CONTRACT_CAPABILITY)),
        })
        .await
        .expect("compatible handshake must succeed")
        .into_inner();
    assert_eq!(caps.driver_name, DRIVER_NAME);
    assert!(caps.driver_reports_runtime_readiness);
    assert!(!caps.supports_sandbox_authentication);
    assert!(
        !caps.gateway_manages_lifecycle,
        "a default config must not ask the Gateway to manage lifecycle"
    );
    let supported = caps
        .extension
        .expect("extension metadata")
        .supported_capabilities;
    assert!(supported.iter().any(|c| c == CAP_NO_GUEST_SUPERVISOR));
    assert!(
        supported
            .iter()
            .any(|c| c == CAP_SANDBOX_WIDE_NETWORK_POLICY)
    );

    // 2. Gateway demanding an unsupported capability fails closed.
    let err = client
        .get_capabilities(GetCapabilitiesRequest {
            gateway: Some(gateway_requiring(
                "openshell.compute.per-program-network-policy",
            )),
        })
        .await
        .expect_err("unsupported required capability must be rejected");
    assert_eq!(err.code(), Code::FailedPrecondition);

    // 3. Startup inventory returns empty list cleanly.
    let list = client
        .list_sandboxes(ListSandboxesRequest {})
        .await
        .expect("list_sandboxes should succeed")
        .into_inner();
    assert!(list.sandboxes.is_empty());

    // 4. Unsupported guest-auth and suspend RPCs fail closed with UNIMPLEMENTED.
    let auth_err = client
        .authenticate_sandbox(AuthenticateSandboxRequest {
            credential: "unused".to_owned(),
            supervisor_registration: false,
        })
        .await
        .expect_err("authenticate_sandbox must be unimplemented");
    assert_eq!(auth_err.code(), Code::Unimplemented);

    let suspend_err = client
        .suspend_sandbox(SuspendSandboxRequest {
            sandbox: "sbx-1".to_owned(),
        })
        .await
        .expect_err("suspend_sandbox must be unimplemented");
    assert_eq!(suspend_err.code(), Code::Unimplemented);

    stop_driver(shutdown_token, server_task).await;
    assert!(!sock.exists(), "socket file should be removed on shutdown");
}

#[tokio::test]
async fn driver_starts_while_space_is_unreachable_and_recovers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sock = dir.path().join("space-driver.sock");
    let space = FakeSpace::new();
    let sandbox_id = space.insert(crate::test_support::binding("sb-1", "user-1").to_metadata());
    space.set_unavailable(true);
    let (shutdown_token, server_task) =
        start_driver_on(test_config(&sock, "seed:latest"), &space).await;
    let mut client = connect_uds(sock.clone()).await;

    assert_eq!(advertised_image(&sock).await, "seed:latest");
    let unavailable = client.list_sandboxes(ListSandboxesRequest {}).await;
    assert_eq!(unavailable.unwrap_err().code(), Code::Unavailable);

    space.set_unavailable(false);
    let listed = client
        .list_sandboxes(ListSandboxesRequest {})
        .await
        .expect("list_sandboxes should succeed once SPACE answers")
        .into_inner()
        .sandboxes;
    assert_eq!(listed.len(), 1);
    assert_eq!(
        listed[0].status.as_ref().unwrap().instance_id,
        sandbox_id.to_string()
    );

    stop_driver(shutdown_token, server_task).await;
}

#[tokio::test]
async fn driver_serves_and_stops_while_the_startup_listing_never_answers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sock = dir.path().join("space-driver.sock");
    let space = FakeSpace::new();
    space.stall_reads();
    let (shutdown_token, server_task) =
        start_driver_on(test_config(&sock, "seed:latest"), &space).await;

    assert_eq!(advertised_image(&sock).await, "seed:latest");

    stop_driver(shutdown_token, server_task).await;
    assert!(!sock.exists(), "socket file should be removed on shutdown");
}

#[tokio::test]
async fn regular_file_at_socket_path_is_refused_and_preserved() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sock = dir.path().join("space-driver.sock");
    std::fs::write(&sock, b"operator data").expect("write regular file");

    let err = serve_expecting_failure(test_config(&sock, "image-a")).await;
    assert!(
        matches!(&err, ServeError::PathIsNotSocket { path } if *path == sock),
        "{err:?}"
    );
    assert_eq!(
        std::fs::read(&sock).expect("regular file must survive"),
        b"operator data"
    );
}

#[tokio::test]
async fn second_driver_on_same_path_is_refused_and_first_keeps_serving() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sock = dir.path().join("space-driver.sock");
    let (shutdown_a, server_a) = start_driver(test_config(&sock, "image-a")).await;

    let err = serve_expecting_failure(test_config(&sock, "image-b")).await;
    assert!(
        matches!(&err, ServeError::SocketInUse { path } if *path == sock),
        "{err:?}"
    );
    assert_eq!(advertised_image(&sock).await, "image-a");

    stop_driver(shutdown_a, server_a).await;
    assert!(!sock.exists(), "driver A should remove its own socket");
}

#[tokio::test]
async fn held_ownership_lock_refuses_start_before_any_socket_exists() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sock = dir.path().join("space-driver.sock");
    let lock = File::create(lock_path_for(&sock)).expect("create lock file");
    lock.try_lock().expect("take ownership lock");

    let err = serve_expecting_failure(test_config(&sock, "image-a")).await;
    assert!(
        matches!(&err, ServeError::SocketInUse { path } if *path == sock),
        "{err:?}"
    );
    assert!(!sock.exists(), "a refused start must not bind the socket");
}

#[tokio::test]
async fn listener_with_full_accept_queue_is_refused_without_hanging() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sock = dir.path().join("space-driver.sock");

    // A live listener that never accepts: with a zero backlog, one pending
    // connection fills its queue and a blocking connect would wait forever.
    let foreign = socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None)
        .expect("create foreign socket");
    foreign
        .bind(&socket2::SockAddr::unix(&sock).expect("socket address"))
        .expect("bind foreign");
    foreign.listen(0).expect("listen");
    let _pending = std::os::unix::net::UnixStream::connect(&sock).expect("fill the accept queue");

    let err = serve_expecting_failure(test_config(&sock, "image-a")).await;
    assert!(
        matches!(&err, ServeError::SocketInUse { path } if *path == sock),
        "{err:?}"
    );
    assert!(sock.exists(), "the foreign socket must be left in place");
}

#[tokio::test]
async fn shutdown_leaves_an_entry_that_replaced_the_socket() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sock = dir.path().join("space-driver.sock");
    let (shutdown_token, server_task) = start_driver(test_config(&sock, "image-a")).await;

    std::fs::remove_file(&sock).expect("remove the driver's socket");
    std::fs::write(&sock, b"operator data").expect("write replacement");

    stop_driver(shutdown_token, server_task).await;
    assert_eq!(
        std::fs::read(&sock).expect("replacement must survive shutdown"),
        b"operator data"
    );
}

#[tokio::test]
async fn existing_socket_is_reclaimed_only_when_nothing_answers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sock = dir.path().join("space-driver.sock");

    // A live listener that does not take the ownership lock.
    let foreign = std::os::unix::net::UnixListener::bind(&sock).expect("bind foreign");
    let err = serve_expecting_failure(test_config(&sock, "image-a")).await;
    assert!(
        matches!(&err, ServeError::SocketInUse { path } if *path == sock),
        "{err:?}"
    );
    std::os::unix::net::UnixStream::connect(&sock).expect("foreign listener must stay reachable");

    // Closing the listener leaves a stale socket file behind.
    drop(foreign);
    assert!(sock.exists(), "stale socket file should remain");
    let (shutdown_token, server_task) = start_driver(test_config(&sock, "image-a")).await;
    assert_eq!(advertised_image(&sock).await, "image-a");
    stop_driver(shutdown_token, server_task).await;
    assert!(!sock.exists(), "socket file should be removed on shutdown");
}

#[tokio::test]
async fn shutdown_ends_open_watch_and_removes_socket() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sock = dir.path().join("space-driver.sock");
    let (shutdown_token, server_task) = start_driver(test_config(&sock, "image-a")).await;

    let mut client = connect_uds(sock.clone()).await;
    let mut watch = tokio::time::timeout(WAIT, client.watch_sandboxes(WatchSandboxesRequest {}))
        .await
        .expect("WatchSandboxes should open")
        .expect("WatchSandboxes should succeed")
        .into_inner();

    // The client keeps `watch` open; shutdown alone must end it.
    stop_driver(shutdown_token, server_task).await;
    assert!(!sock.exists(), "socket file should be removed on shutdown");

    let end = tokio::time::timeout(WAIT, watch.message())
        .await
        .expect("watch stream should end after shutdown")
        .expect("watch stream should end cleanly");
    assert!(end.is_none(), "unexpected watch event: {end:?}");
}
