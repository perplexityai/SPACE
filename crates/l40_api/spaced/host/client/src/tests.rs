use super::*;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio_stream::Stream;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::{Request, Status};

type EventStream = Pin<Box<dyn Stream<Item = Result<proto::ProcessEvent, Status>> + Send>>;
type ProcessInfoStream = Pin<Box<dyn Stream<Item = Result<proto::ProcessInfo, Status>> + Send>>;

const INVALID_PROCESS_ID: &str = "";
const SECRET_INPUT: &[u8] = b"secret";

#[test]
fn process_options_debug_redacts_environment_values() {
    let mut options =
        StartProcessOptions::new(ProcessCommand::new(vec!["true".to_owned()]).expect("command"));
    options.env = pplx_space_guest_process::EnvMap::try_from(std::collections::HashMap::from([(
        "TOKEN".to_owned(),
        "spaced-test-secret-value".to_owned(),
    )]))
    .expect("valid environment");
    let rendered = format!("{options:?}");
    assert!(!rendered.contains("spaced-test-secret-value"));
}

#[derive(Clone)]
struct RejectingControlService {
    calls: Arc<AtomicUsize>,
}

#[tonic::async_trait]
impl proto::process_server::Process for RejectingControlService {
    type StartStream = EventStream;
    type ConnectProcessStream = EventStream;
    type ListProcessesStream = ProcessInfoStream;

    async fn start(
        &self,
        _request: Request<proto::StartRequest>,
    ) -> Result<tonic::Response<Self::StartStream>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn connect_process(
        &self,
        _request: Request<proto::ConnectProcessRequest>,
    ) -> Result<tonic::Response<Self::ConnectProcessStream>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn list_processes(
        &self,
        _request: Request<proto::ListProcessesRequest>,
    ) -> Result<tonic::Response<Self::ListProcessesStream>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn send_signal(
        &self,
        _request: Request<proto::SendSignalRequest>,
    ) -> Result<tonic::Response<proto::SendSignalResponse>, Status> {
        self.reject()
    }

    async fn send_input(
        &self,
        _request: Request<proto::SendInputRequest>,
    ) -> Result<tonic::Response<proto::SendInputResponse>, Status> {
        self.reject()
    }

    async fn close_stdin(
        &self,
        _request: Request<proto::CloseStdinRequest>,
    ) -> Result<tonic::Response<proto::CloseStdinResponse>, Status> {
        self.reject()
    }

    async fn resize_pty(
        &self,
        _request: Request<proto::ResizePtyRequest>,
    ) -> Result<tonic::Response<proto::ResizePtyResponse>, Status> {
        self.reject()
    }

    async fn kill(
        &self,
        _request: Request<proto::KillRequest>,
    ) -> Result<tonic::Response<proto::KillResponse>, Status> {
        self.reject()
    }
}

#[tonic::async_trait]
impl proto::networking_server::Networking for RejectingControlService {
    async fn open_loopback_bridge(
        &self,
        _request: Request<proto::OpenLoopbackBridgeRequest>,
    ) -> Result<tonic::Response<proto::OpenLoopbackBridgeResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn close_loopback_bridge(
        &self,
        _request: Request<proto::CloseLoopbackBridgeRequest>,
    ) -> Result<tonic::Response<proto::CloseLoopbackBridgeResponse>, Status> {
        self.reject()
    }
}

impl RejectingControlService {
    fn reject<T>(&self) -> Result<tonic::Response<T>, Status> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(Status::unavailable("ambiguous transport failure"))
    }
}

#[test]
fn connect_process_request_preserves_output_cursor() {
    let process_id = ProcessId::new();

    let request = connect_process_request(&process_id, None, Some(7), true);

    assert_eq!(request.process_id, process_id.as_str());
    assert_eq!(request.output_cursor, Some(7));
    assert!(request.resume_from_oldest_retained);
}

#[tokio::test]
async fn single_attempt_controls_do_not_replay_retryable_failures() {
    let temp_dir = tempfile::tempdir().unwrap();
    let socket_path = temp_dir.path().join("spaced-host.sock");
    let listener = tokio::net::UnixListener::bind(&socket_path).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let service = RejectingControlService {
        calls: Arc::clone(&calls),
    };
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(proto::process_server::ProcessServer::new(service.clone()))
            .add_service(proto::networking_server::NetworkingServer::new(service))
            .serve_with_incoming(UnixListenerStream::new(listener))
            .await
            .unwrap();
    });
    let retry_policy = RetryPolicy {
        min_delay: std::time::Duration::ZERO,
        max_delay: std::time::Duration::ZERO,
        steps: 1,
        max_retry_count: 3,
    };
    let client = SpacedHostClient::new_with_config(
        SpacedHostClientConfig::default()
            .with_socket_path(socket_path)
            .with_command_retry_policy(retry_policy),
    )
    .await
    .unwrap();
    let process_id = ProcessId::new().to_string();

    let malformed_process_id_error = client
        .send_input(INVALID_PROCESS_ID.to_string(), SECRET_INPUT.to_vec())
        .await
        .unwrap_err();
    assert_eq!(
        malformed_process_id_error.code(),
        tonic::Code::InvalidArgument
    );

    for error in [
        client
            .send_input(process_id.clone(), SECRET_INPUT.to_vec())
            .await
            .expect_err("input failure"),
        client
            .close_stdin(process_id.clone())
            .await
            .expect_err("close failure"),
        client
            .send_signal(process_id.clone(), 15)
            .await
            .expect_err("signal failure"),
        client
            .resize_pty(process_id.clone(), proto::PtySize { cols: 80, rows: 24 })
            .await
            .expect_err("resize failure"),
        client
            .kill_process(process_id)
            .await
            .expect_err("kill failure"),
        client
            .close_loopback_bridge(8080)
            .await
            .expect_err("loopback close failure"),
    ] {
        assert_eq!(error.code(), tonic::Code::Unavailable);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 6);

    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
}

const VOLUME_OWNER: volumes::VolumeOwner = volumes::VolumeOwner {
    uid: 1000,
    gid: 1001,
};

/// The host's `Volumes` service as a test sees it: it writes down each
/// request and answers with `failure`, or with success.
#[derive(Clone, Default)]
struct RecordingVolumesService {
    failure: Option<Status>,
    checks: Arc<Mutex<Vec<volumes::CheckVolumeMountRequest>>>,
    mounts: Arc<Mutex<Vec<volumes::MountVolumeRequest>>>,
    unmounts: Arc<Mutex<Vec<volumes::UnmountVolumeRequest>>>,
}

impl RecordingVolumesService {
    fn answer<T>(&self, response: T) -> Result<tonic::Response<T>, Status> {
        match &self.failure {
            Some(failure) => Err(failure.clone()),
            None => Ok(tonic::Response::new(response)),
        }
    }
}

#[tonic::async_trait]
impl proto::volumes_server::Volumes for RecordingVolumesService {
    async fn check_mount(
        &self,
        request: Request<volumes::CheckVolumeMountRequest>,
    ) -> Result<tonic::Response<volumes::CheckVolumeMountResponse>, Status> {
        self.checks
            .lock()
            .expect("checks")
            .push(request.into_inner());
        self.answer(volumes::CheckVolumeMountResponse {
            owner: Some(VOLUME_OWNER),
        })
    }

    async fn mount(
        &self,
        request: Request<volumes::MountVolumeRequest>,
    ) -> Result<tonic::Response<volumes::MountVolumeResponse>, Status> {
        self.mounts
            .lock()
            .expect("mounts")
            .push(request.into_inner());
        self.answer(volumes::MountVolumeResponse {})
    }

    async fn unmount(
        &self,
        request: Request<volumes::UnmountVolumeRequest>,
    ) -> Result<tonic::Response<volumes::UnmountVolumeResponse>, Status> {
        self.unmounts
            .lock()
            .expect("unmounts")
            .push(request.into_inner());
        self.answer(volumes::UnmountVolumeResponse {})
    }
}

/// A client of a host that serves `Volumes` alone.
struct VolumesHost {
    client: SpacedHostClient,
    service: RecordingVolumesService,
    server: tokio::task::JoinHandle<()>,
    _directory: tempfile::TempDir,
}

impl VolumesHost {
    /// The host answers each volume call with `failure`, or with success.
    /// The retry policy of the client's commands would send a failed call
    /// three times more, so a call that the host sees once did not use it.
    async fn start(failure: Option<Status>) -> Self {
        let directory = tempfile::tempdir().expect("directory");
        let socket_path = directory.path().join("spaced-host.sock");
        let listener = tokio::net::UnixListener::bind(&socket_path).expect("listener");
        let service = RecordingVolumesService {
            failure,
            ..RecordingVolumesService::default()
        };
        let served = service.clone();
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(proto::volumes_server::VolumesServer::new(served))
                .serve_with_incoming(UnixListenerStream::new(listener))
                .await
                .expect("server");
        });
        let client = SpacedHostClient::new_with_config(
            SpacedHostClientConfig::default()
                .with_socket_path(socket_path)
                .with_command_retry_policy(RetryPolicy {
                    min_delay: std::time::Duration::ZERO,
                    max_delay: std::time::Duration::ZERO,
                    steps: 1,
                    max_retry_count: 3,
                }),
        )
        .await
        .expect("client");
        Self {
            client,
            service,
            server,
            _directory: directory,
        }
    }

    /// A host that fails each volume call in the way a client may send again.
    async fn start_failing() -> Self {
        Self::start(Some(Status::unavailable("ambiguous transport failure"))).await
    }

    async fn stop(self) {
        self.server.abort();
        assert!(self.server.await.expect_err("server").is_cancelled());
    }
}

fn check_volume_mount_request() -> volumes::CheckVolumeMountRequest {
    volumes::CheckVolumeMountRequest {
        entries: volume_mount_entries(),
        time_left: time_left(5),
    }
}

/// The time a caller gives a volume call to wait for its turn.
fn time_left(seconds: i64) -> Option<prost_types::Duration> {
    Some(prost_types::Duration { seconds, nanos: 0 })
}

fn volume_mount_entries() -> Vec<volumes::VolumeMountEntry> {
    vec![volumes::VolumeMountEntry {
        path: "/data".to_owned(),
        subpath: Some("cache/v1".to_owned()),
        access: volumes::VolumeAccess::Write as i32,
    }]
}

fn mount_volume_request() -> volumes::MountVolumeRequest {
    volumes::MountVolumeRequest {
        slot: 3,
        filesystem_uuid: "0f3c9a52-6d1e-4b7a-9c58-2e4d7f1a8b60".to_owned(),
        volume_id: "vol-client".to_owned(),
        vm_run_id: "88888888-0000-4000-8000-000000000001".to_owned(),
        attachment_id: "55555555-0000-4000-8000-000000000001".to_owned(),
        entries: volume_mount_entries(),
        time_left: time_left(20),
    }
}

fn unmount_volume_request() -> volumes::UnmountVolumeRequest {
    volumes::UnmountVolumeRequest {
        slot: 3,
        volume_id: "vol-client".to_owned(),
        vm_run_id: "88888888-0000-4000-8000-000000000001".to_owned(),
        attachment_id: "55555555-0000-4000-8000-000000000001".to_owned(),
        time_left: time_left(15),
    }
}

/// The check of a volume mount gives its caller the owner that the host
/// answers, and the failure that the host answers; the host gets the request
/// as the caller made it, once.
#[tokio::test]
async fn a_volume_mount_check_returns_what_the_host_answers_and_is_sent_once() {
    let host = VolumesHost::start(None).await;
    let response = host
        .client
        .check_volume_mount(check_volume_mount_request())
        .await
        .expect("check");
    assert_eq!(
        response,
        volumes::CheckVolumeMountResponse {
            owner: Some(VOLUME_OWNER),
        }
    );
    assert_eq!(
        *host.service.checks.lock().expect("checks"),
        vec![check_volume_mount_request()]
    );
    host.stop().await;

    let host = VolumesHost::start_failing().await;
    let error = host
        .client
        .check_volume_mount(check_volume_mount_request())
        .await
        .expect_err("check failure");
    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert_eq!(error.message(), "ambiguous transport failure");
    assert_eq!(
        *host.service.checks.lock().expect("checks"),
        vec![check_volume_mount_request()]
    );
    host.stop().await;
}

/// A volume mount succeeds for its caller only when the host took the request
/// as the caller made it; a failure of the host is the caller's failure, and
/// the request is sent once.
#[tokio::test]
async fn a_volume_mount_reaches_the_host_once_and_returns_what_it_answers() {
    let host = VolumesHost::start(None).await;
    let response = host
        .client
        .mount_volume(mount_volume_request())
        .await
        .expect("mount");
    assert_eq!(response, volumes::MountVolumeResponse {});
    assert_eq!(
        *host.service.mounts.lock().expect("mounts"),
        vec![mount_volume_request()]
    );
    host.stop().await;

    let host = VolumesHost::start_failing().await;
    let error = host
        .client
        .mount_volume(mount_volume_request())
        .await
        .expect_err("mount failure");
    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert_eq!(error.message(), "ambiguous transport failure");
    assert_eq!(
        *host.service.mounts.lock().expect("mounts"),
        vec![mount_volume_request()]
    );
    host.stop().await;
}

/// A volume unmount succeeds for its caller only when the host took the
/// request as the caller made it; a failure of the host is the caller's
/// failure, and the request is sent once.
#[tokio::test]
async fn a_volume_unmount_reaches_the_host_once_and_returns_what_it_answers() {
    let host = VolumesHost::start(None).await;
    let response = host
        .client
        .unmount_volume(unmount_volume_request())
        .await
        .expect("unmount");
    assert_eq!(response, volumes::UnmountVolumeResponse {});
    assert_eq!(
        *host.service.unmounts.lock().expect("unmounts"),
        vec![unmount_volume_request()]
    );
    host.stop().await;

    let host = VolumesHost::start_failing().await;
    let error = host
        .client
        .unmount_volume(unmount_volume_request())
        .await
        .expect_err("unmount failure");
    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert_eq!(error.message(), "ambiguous transport failure");
    assert_eq!(
        *host.service.unmounts.lock().expect("unmounts"),
        vec![unmount_volume_request()]
    );
    host.stop().await;
}
