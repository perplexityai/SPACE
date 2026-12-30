use nix::unistd::{Uid, User};
use pplx_space_guest_process::GuestUserName;
use pplx_space_spaced_guest_protocol::proto::volumes::{
    GetVolumeSlotRequest, GetVolumeSlotResponse, VolumeSlotContent,
};
use pplx_space_spaced_guest_server::{
    FilesystemExecutionMode, HostConnectorType, SpacedGuestService, SpacedGuestServiceConfig,
};
use pplx_space_spaced_protocol::proto::bridge_host::meta_server::{Meta, MetaServer};
use pplx_space_spaced_protocol::proto::bridge_host::volume_slots_server::{
    VolumeSlots, VolumeSlotsServer,
};
use pplx_space_spaced_protocol::proto::bridge_host::{
    RequestActiveForRequest, RequestActiveForResponse,
    RequestShutdownRequest as BridgeHostShutdownRequest, RequestShutdownResponse,
    SetActivityStateRequest, SetActivityStateResponse,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::net::{UnixListener, UnixStream};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::UnixListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};

#[derive(Debug, PartialEq)]
pub(crate) enum BridgeHostCall {
    Activity(SetActivityStateRequest),
    ActiveFor(RequestActiveForRequest),
    Shutdown(BridgeHostShutdownRequest),
    VolumeSlot(GetVolumeSlotRequest),
}

type BridgeHostCalls = std::sync::Arc<std::sync::Mutex<Vec<BridgeHostCall>>>;
struct MockBridgeHost(BridgeHostCalls);

pub(crate) fn test_guest_uptime() -> prost_types::Duration {
    prost_types::Duration {
        seconds: 123,
        nanos: 456_000_000,
    }
}

fn test_guest_uptime_source() -> Option<prost_types::Duration> {
    Some(test_guest_uptime())
}

#[tonic::async_trait]
impl Meta for MockBridgeHost {
    async fn set_activity_state(
        &self,
        request: Request<SetActivityStateRequest>,
    ) -> Result<Response<SetActivityStateResponse>, Status> {
        self.0
            .lock()
            .unwrap()
            .push(BridgeHostCall::Activity(request.into_inner()));
        Ok(Response::new(SetActivityStateResponse { outcome: None }))
    }

    async fn request_active_for(
        &self,
        request: Request<RequestActiveForRequest>,
    ) -> Result<Response<RequestActiveForResponse>, Status> {
        let request = request.into_inner();
        let never_answered = request.hold_for == Some(NEVER_ANSWERED_HOLD);
        self.0
            .lock()
            .unwrap()
            .push(BridgeHostCall::ActiveFor(request));
        if never_answered {
            std::future::pending::<()>().await;
        }
        Ok(Response::new(RequestActiveForResponse { outcome: None }))
    }

    async fn request_shutdown(
        &self,
        request: Request<BridgeHostShutdownRequest>,
    ) -> Result<Response<RequestShutdownResponse>, Status> {
        self.0
            .lock()
            .unwrap()
            .push(BridgeHostCall::Shutdown(request.into_inner()));
        Ok(Response::new(RequestShutdownResponse { outcome: None }))
    }
}

/// A request to stay active for this time is taken and never answered.
pub(crate) const NEVER_ANSWERED_HOLD: prost_types::Duration = prost_types::Duration {
    seconds: 987,
    nanos: 0,
};

/// What a mock bridge host holds in its volume slots. A slot that is not
/// named holds nothing.
pub(crate) type HostVolumeSlots =
    std::sync::Arc<std::sync::Mutex<std::collections::HashMap<u32, VolumeSlotContent>>>;

/// The VM a mock bridge host says it runs.
pub(crate) const VM_RUN_ID: &str = "88888888-0000-4000-8000-000000000001";

/// A slot that holds this volume is asked about with an answer that names no
/// VM, as that of a host from before the field.
pub(crate) const NO_VM_NAMED: &str = "volume-no-vm-named";

/// A slot that holds this volume is asked about and never answered.
pub(crate) const NEVER_ANSWERED: &str = "volume-never-answered";

/// A slot that holds this volume cannot be asked about the first two times,
/// as while the server behind the host restarts.
pub(crate) const AWAY_TWICE: &str = "volume-host-away-twice";

struct MockVolumeSlots {
    slots: HostVolumeSlots,
    calls: BridgeHostCalls,
}

#[tonic::async_trait]
impl VolumeSlots for MockVolumeSlots {
    async fn get(
        &self,
        request: Request<GetVolumeSlotRequest>,
    ) -> Result<Response<GetVolumeSlotResponse>, Status> {
        let request = request.into_inner();
        let content = self.slots.lock().unwrap().get(&request.slot).cloned();
        let asked = {
            let mut calls = self.calls.lock().unwrap();
            calls.push(BridgeHostCall::VolumeSlot(request));
            calls
                .iter()
                .filter(|call| matches!(call, BridgeHostCall::VolumeSlot(_)))
                .count()
        };
        if asked <= 2
            && content
                .as_ref()
                .is_some_and(|content| content.volume_id == AWAY_TWICE)
        {
            return Err(Status::unavailable("the server is restarting"));
        }
        if content
            .as_ref()
            .is_some_and(|content| content.volume_id == NEVER_ANSWERED)
        {
            std::future::pending::<()>().await;
        }
        let named = !content
            .as_ref()
            .is_some_and(|content| content.volume_id == NO_VM_NAMED);
        Ok(Response::new(GetVolumeSlotResponse {
            content,
            vm_run_id: if named {
                VM_RUN_ID.into()
            } else {
                String::new()
            },
        }))
    }
}

/// A bridge host that cannot say what its volume slots hold, as a host from
/// before that question.
pub(crate) async fn start_mock_bridge_host(
    socket_path: std::path::PathBuf,
) -> (tokio::task::JoinHandle<()>, BridgeHostCalls) {
    start_mock_bridge_host_that_says(socket_path, None, Arc::default()).await
}

/// A bridge host that also says what its volume slots hold.
pub(crate) async fn start_mock_bridge_host_with_slots(
    socket_path: std::path::PathBuf,
    slots: HostVolumeSlots,
    connections: Arc<AtomicUsize>,
) -> (tokio::task::JoinHandle<()>, BridgeHostCalls) {
    start_mock_bridge_host_that_says(socket_path, Some(slots), connections).await
}

async fn start_mock_bridge_host_that_says(
    socket_path: std::path::PathBuf,
    slots: Option<HostVolumeSlots>,
    connections: Arc<AtomicUsize>,
) -> (tokio::task::JoinHandle<()>, BridgeHostCalls) {
    let listener = match UnixListener::bind(&socket_path) {
        Ok(listener) => listener,
        Err(error) => panic!(
            "failed to bind mock bridge host socket {}: {error}",
            socket_path.display()
        ),
    };
    let calls = BridgeHostCalls::default();
    let mock = MockBridgeHost(calls.clone());
    let volume_slots = slots.map(|slots| {
        VolumeSlotsServer::new(MockVolumeSlots {
            slots,
            calls: calls.clone(),
        })
    });
    let task = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(MetaServer::new(mock))
            .add_optional_service(volume_slots)
            .serve_with_incoming(UnixListenerStream::new(listener).map(move |accepted| {
                connections.fetch_add(1, Ordering::SeqCst);
                accepted
            }))
            .await;
    });
    (task, calls)
}

pub(crate) struct GuestFixture {
    pub(crate) channel: tonic::transport::Channel,
    shutdown: CancellationToken,
    service: tokio::task::JoinHandle<()>,
    host: tokio::task::JoinHandle<()>,
}

impl GuestFixture {
    pub(crate) async fn start(directory: &std::path::Path) -> Self {
        let host_socket = directory.join("spaced-bridge-host.sock");
        let guest_socket = directory.join("spaced-bridge-guest.sock");
        let (host, _) = start_mock_bridge_host(host_socket.clone()).await;
        let (service, shutdown) =
            create_ready_guest_service(host_socket, None, Some(guest_socket.clone()));
        let service = tokio::spawn(async move { service.run().await.expect("service stopped") });
        Self {
            channel: connect_uds(guest_socket).await,
            shutdown,
            service,
            host,
        }
    }

    /// Cancels the service shutdown token without waiting for the service.
    pub(crate) fn begin_shutdown(&self) {
        self.shutdown.cancel();
    }

    pub(crate) async fn stop(mut self) {
        self.shutdown.cancel();
        (&mut self.service).await.expect("service joined");
        self.host.abort();
        assert!((&mut self.host).await.unwrap_err().is_cancelled());
    }
}

impl Drop for GuestFixture {
    fn drop(&mut self) {
        self.shutdown.cancel();
        self.service.abort();
        self.host.abort();
    }
}

pub(crate) fn create_guest_service(
    bridge_host_socket: std::path::PathBuf,
    local_socket: Option<std::path::PathBuf>,
    bridge_guest_socket: Option<std::path::PathBuf>,
) -> (SpacedGuestService, CancellationToken) {
    create_guest_service_with(
        bridge_host_socket,
        local_socket,
        bridge_guest_socket,
        |_| {},
    )
}

/// As [`create_guest_service`], letting a caller adjust the service
/// configuration before the service is built. Everything the adjustment does
/// not touch keeps its deployed default.
pub(crate) fn create_guest_service_with(
    bridge_host_socket: std::path::PathBuf,
    local_socket: Option<std::path::PathBuf>,
    bridge_guest_socket: Option<std::path::PathBuf>,
    adjust: impl FnOnce(&mut SpacedGuestServiceConfig),
) -> (SpacedGuestService, CancellationToken) {
    let current = User::from_uid(Uid::current())
        .expect("current user lookup works")
        .expect("current user exists");
    let shutdown = CancellationToken::new();
    let mut config = SpacedGuestServiceConfig {
        host_connector_type: HostConnectorType::Uds(bridge_host_socket),
        local_socket_path: local_socket,
        bridge_socket_path: bridge_guest_socket,
        guest_uptime_source: test_guest_uptime_source,
        default_operation_user: GuestUserName::parse(current.name)
            .expect("current test user is a valid guest user"),
        filesystem_execution: FilesystemExecutionMode::Direct,
        ..Default::default()
    };
    adjust(&mut config);
    let service = SpacedGuestService::with_config(shutdown.clone(), config).expect("guest service");
    (service, shutdown)
}

pub(crate) fn create_ready_guest_service(
    bridge_host_socket: std::path::PathBuf,
    local_socket: Option<std::path::PathBuf>,
    bridge_guest_socket: Option<std::path::PathBuf>,
) -> (SpacedGuestService, CancellationToken) {
    create_ready_guest_service_with(
        bridge_host_socket,
        local_socket,
        bridge_guest_socket,
        |_| {},
    )
}

/// As [`create_ready_guest_service`], with the configuration adjustment
/// [`create_guest_service_with`] takes.
pub(crate) fn create_ready_guest_service_with(
    bridge_host_socket: std::path::PathBuf,
    local_socket: Option<std::path::PathBuf>,
    bridge_guest_socket: Option<std::path::PathBuf>,
    adjust: impl FnOnce(&mut SpacedGuestServiceConfig),
) -> (SpacedGuestService, CancellationToken) {
    let (service, shutdown) = create_guest_service_with(
        bridge_host_socket,
        local_socket,
        bridge_guest_socket,
        adjust,
    );
    service.ready();
    (service, shutdown)
}

pub(crate) async fn connect_uds(socket_path: std::path::PathBuf) -> tonic::transport::Channel {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let path = socket_path.clone();
            let endpoint = tonic::transport::Endpoint::from_static("http://[::]:50051");
            match endpoint
                .connect_with_connector(tower::service_fn(move |_| {
                    let path = path.clone();
                    async move {
                        let stream = UnixStream::connect(path).await?;
                        Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(stream))
                    }
                }))
                .await
            {
                Ok(channel) => return channel,
                Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out connecting to {}", socket_path.display()))
}
