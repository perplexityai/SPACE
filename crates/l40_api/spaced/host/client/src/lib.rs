//! Typed convenience client for the spaced host socket.
//!
//! Handles can be cloned or shared by reference. File listings, reads, and process
//! output are streaming: callers choose their own collection limits. Opening a
//! stream may retry; consuming it does not silently restart it. Process starts
//! generate an idempotency key when absent; interactive effects are single-attempt.
//! Dropping a process response stream does not terminate the guest process.

use futures_util::StreamExt;
use pplx_space_guest_process::{
    GuestPath, GuestUserName, IdempotencyKey, ProcessCommand, ProcessId, ProcessSignal,
    ReadyTimeout, RelativeGlobPattern, WatchRoot,
};
use pplx_space_pii::Pii;
use prost::Message as _;
use proto::{
    ConfigureProcessEnvRequest, ConnectProcessRequest, CreateWatcherRequest,
    DisableFileChangesRequest, EnableFileChangesRequest, FlushGuestFilesystemsRequest,
    GetModifiedFilesRequest, GetStatusRequest, GetWatcherEventsRequest, IsConnectedRequest,
    KillRequest, ListProcessesRequest, ListRequest, MkdirRequest, NormalizeWatchRootRequest,
    NotifyResumeRequest, PingGuestRequest, PingRequest, PrepareSuspendRequest, RemoveRequest,
    RemoveWatcherRequest, RenameRequest, ResumeReason, SendSignalRequest, StartRequest,
    StatRequest, WaitReadyRequest, WatchRequest, WriteBatchEntry, WriteBatchRequest, WriteRequest,
};
use tonic::Response;

mod config;

pub mod operations {
    pub use pplx_space_spaced_guest_protocol::proto::operations::*;
}

pub use pplx_space_spaced_protocol::proto::host as proto;

pub use config::SpacedHostClientConfig;
pub use pplx_space_spaced_client::ConnectError;
use pplx_space_spaced_guest_protocol::{
    invalid_argument_status, parse_env, proto_duration, proto_env, proto_globs,
    proto_idempotency_key,
};

pub type RawSpacedHostMetaClient = proto::meta_client::MetaClient<tonic::transport::Channel>;
pub type RawSpacedHostFilesystemClient =
    proto::filesystem_client::FilesystemClient<tonic::transport::Channel>;
pub type RawSpacedHostProcessClient =
    proto::process_client::ProcessClient<tonic::transport::Channel>;
pub type RawSpacedHostNetworkingClient =
    proto::networking_client::NetworkingClient<tonic::transport::Channel>;
pub type RawSpacedHostSshClient = proto::ssh_client::SshClient<tonic::transport::Channel>;
pub type RawSpacedHostGuestUpdateClient =
    proto::guest_update_client::GuestUpdateClient<tonic::transport::Channel>;

pub use pplx_space_spaced_client::{
    DEFAULT_COMMAND_RETRY_POLICY, DEFAULT_CONNECT_RETRY_POLICY, RetryPolicy,
};

/// The spaced-host socket: under [`SPACED_HOST_SOCKET_DIR`] on Linux, and in
/// the temporary directory on other hosts, which have no node layout.
///
/// [`SPACED_HOST_SOCKET_DIR`]: pplx_space_host_layout::paths::SPACED_HOST_SOCKET_DIR
pub fn default_host_uds_path() -> std::path::PathBuf {
    let socket_dir = if cfg!(target_os = "linux") {
        std::path::PathBuf::from(pplx_space_host_layout::paths::SPACED_HOST_SOCKET_DIR)
    } else {
        std::env::temp_dir()
    };
    pplx_space_host_layout::paths::host_uds_path(
        socket_dir,
        pplx_space_host_layout::paths::SPACED_HOST_SOCKET_FILE,
    )
}

#[derive(Clone, Debug)]
pub struct SpacedHostClient {
    meta: RawSpacedHostMetaClient,
    filesystem: RawSpacedHostFilesystemClient,
    process: RawSpacedHostProcessClient,
    networking: RawSpacedHostNetworkingClient,
    ssh: RawSpacedHostSshClient,
    guest_update: RawSpacedHostGuestUpdateClient,
    config: SpacedHostClientConfig,
}

#[derive(Clone, Debug)]
pub struct StartProcessOptions {
    pub command: ProcessCommand,
    pub cwd: Option<GuestPath>,
    pub env: pplx_space_guest_process::EnvMap,
    pub user: Option<GuestUserName>,
    pub timeout: Option<std::time::Duration>,
    pub background: bool,
    pub idempotency_key: Option<IdempotencyKey>,
    pub tag: Option<String>,
    pub stdin: bool,
    pub pty: Option<proto::PtyConfig>,
    pub clean_env: bool,
    /// Caller-assigned process identity. `None` lets the guest mint one.
    pub process_id: Option<ProcessId>,
    /// Refuse the start unless this is the guest agent's instance.
    pub expected_instance_id: Option<String>,
    /// How long the guest keeps the output after the exit. `None` keeps its
    /// default.
    pub output_retention: Option<std::time::Duration>,
    /// Restrictions the guest must apply to the command, or refuse the start.
    /// A service that predates the field drops it and starts the command
    /// unconfined, so set it only once every service on the path knows it.
    pub confinement: Option<proto::ConfinementRequest>,
}

impl StartProcessOptions {
    /// A validated command is required; all other options are opt-in.
    pub fn new(command: ProcessCommand) -> Self {
        Self {
            command,
            cwd: None,
            env: Default::default(),
            user: None,
            timeout: None,
            background: false,
            idempotency_key: None,
            process_id: None,
            expected_instance_id: None,
            output_retention: None,
            confinement: None,
            tag: None,
            stdin: false,
            pty: None,
            clean_env: false,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct WatchOptions {
    pub recursive: bool,
    pub include_metadata_events: bool,
    pub include_globs: Vec<RelativeGlobPattern>,
    pub exclude_globs: Vec<RelativeGlobPattern>,
    pub use_default_excludes: Option<bool>,
    pub user: Option<GuestUserName>,
}

// Generated tonic clients differ only in their type and cache field here.
macro_rules! client_call {
    ($method:ident, $field:ident, $client:ty) => {
        client_call!($method, $field, $client, true);
    };
    ($method:ident, $field:ident, $client:ty, $replay:literal) => {
        async fn $method<T, F, Fut>(
            &self,
            command: &'static str,
            mut call: F,
        ) -> Result<T, tonic::Status>
        where
            F: FnMut($client) -> Fut,
            Fut: std::future::Future<Output = Result<Response<T>, tonic::Status>>,
        {
            pplx_space_spaced_client::retry_status(
                "spaced host",
                command,
                if $replay {
                    self.config.command_retry_policy
                } else {
                    RetryPolicy::none()
                },
                || {
                    let response = call(self.$field.clone());
                    async move { response.await.map(Response::into_inner) }
                },
            )
            .await
        }
    };
}

mod file_watch;
mod filesystem;
mod meta;
mod networking;
mod process;

#[allow(unused_imports)]
use filesystem::*;
#[allow(unused_imports)]
use process::*;

impl SpacedHostClient {
    client_call!(call_process, process, RawSpacedHostProcessClient, false);
    client_call!(call_meta, meta, RawSpacedHostMetaClient);
    client_call!(call_filesystem, filesystem, RawSpacedHostFilesystemClient);
    client_call!(
        call_networking_once,
        networking,
        RawSpacedHostNetworkingClient,
        false
    );
    client_call!(call_meta_once, meta, RawSpacedHostMetaClient, false);
    client_call!(
        call_filesystem_once,
        filesystem,
        RawSpacedHostFilesystemClient,
        false
    );

    pub async fn new_with_config(config: SpacedHostClientConfig) -> Result<Self, ConnectError> {
        let channel = pplx_space_spaced_client::connect_uds_channel_with_retry(
            "spaced host service",
            &config.socket_path,
            config.connect_retry_policy,
        )
        .await?;
        Ok(Self::from_channel(channel, config))
    }

    /// Connect to the expected host process. The authenticated channel is
    /// pinned to that connection and will not reconnect to a replacement PID;
    /// callers must construct a new client after re-attesting the endpoint.
    pub async fn new_with_config_and_expected_peer(
        config: SpacedHostClientConfig,
        expected_peer: pplx_space_spaced_client::ExpectedUdsPeer,
    ) -> Result<Self, ConnectError> {
        let channel = pplx_space_spaced_client::connect_uds_channel_with_expected_peer_and_retry(
            "spaced host service",
            &config.socket_path,
            expected_peer,
            config.connect_retry_policy,
        )
        .await?;
        Ok(Self::from_channel(channel, config))
    }

    fn from_channel(channel: tonic::transport::Channel, config: SpacedHostClientConfig) -> Self {
        let meta = RawSpacedHostMetaClient::new(channel.clone());
        let filesystem = RawSpacedHostFilesystemClient::new(channel.clone());
        let process = RawSpacedHostProcessClient::new(channel.clone());
        let networking = RawSpacedHostNetworkingClient::new(channel.clone());
        let ssh = RawSpacedHostSshClient::new(channel.clone());
        let guest_update = RawSpacedHostGuestUpdateClient::new(channel)
            .max_decoding_message_size(128 * 1024)
            .max_encoding_message_size(128 * 1024);
        Self {
            meta,
            filesystem,
            process,
            networking,
            ssh,
            guest_update,
            config,
        }
    }

    pub async fn relay_ssh<S>(
        &self,
        sandbox_id: &str,
        inbound: S,
    ) -> Result<tonic::Streaming<proto::SshRelayFrame>, tonic::Status>
    where
        S: tonic::codegen::tokio_stream::Stream<Item = proto::SshRelayFrame> + Send + 'static,
    {
        let mut client = self.ssh.clone();
        let mut request = tonic::Request::new(inbound);
        request.metadata_mut().insert(
            "space-ssh-sandbox",
            sandbox_id
                .parse()
                .map_err(|_| tonic::Status::invalid_argument("invalid SSH grant"))?,
        );
        let response = client.relay(request).await?;
        Ok(response.into_inner())
    }

    /// Single-attempt maintenance calls over this client's already-attested
    /// endpoint. The manager owns retry and durable operation reconciliation.
    pub fn guest_update(&self) -> RawSpacedHostGuestUpdateClient {
        self.guest_update.clone()
    }
}

#[cfg(test)]
mod tests;
