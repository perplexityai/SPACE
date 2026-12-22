use std::path::{Path, PathBuf};

use crate::RetryPolicy;

#[derive(Debug, thiserror::Error)]
pub enum UdsConnectError {
    #[error("failed to create gRPC endpoint: {0}")]
    Endpoint(#[source] tonic::transport::Error),
    #[error("failed to connect to {service_name} at {path}: {source}")]
    Transport {
        service_name: &'static str,
        path: PathBuf,
        #[source]
        source: tonic::transport::Error,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExpectedUdsPeer {
    pub pid: i32,
    pub uid: u32,
    hidden_pid_allowed: bool,
}

impl ExpectedUdsPeer {
    pub const fn new(pid: i32, uid: u32) -> Self {
        Self {
            pid,
            uid,
            hidden_pid_allowed: false,
        }
    }

    /// Also accept a peer whose PID this process cannot see. The kernel then
    /// reports PID 0, which no process in our own PID namespace can have, so
    /// a visible peer must still match exactly. Use only when the socket path
    /// itself identifies the peer.
    pub const fn or_outside_pid_namespace(mut self) -> Self {
        self.hidden_pid_allowed = true;
        self
    }

    fn matches(self, pid: Option<i32>, uid: u32) -> bool {
        uid == self.uid && (pid == Some(self.pid) || (self.hidden_pid_allowed && pid == Some(0)))
    }
}

pub(crate) fn claim_single_connection(
    claimed: &std::sync::atomic::AtomicBool,
) -> std::io::Result<()> {
    if claimed.swap(true, std::sync::atomic::Ordering::AcqRel) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "authenticated UDS channel cannot reconnect without re-attestation",
        ));
    }
    Ok(())
}

/// Reports whether the one connection behind an authenticated channel closed.
///
/// That channel cannot reconnect, so every RPC dispatched after the close
/// fails. Replace the channel, re-attesting the peer, instead of using it.
#[derive(Clone, Debug)]
pub struct PinnedConnection(std::sync::Arc<PinnedState>);

#[derive(Debug, Default)]
struct PinnedState {
    closed: std::sync::atomic::AtomicBool,
    close: tokio_util::sync::CancellationToken,
}

impl PinnedConnection {
    pub(crate) fn new() -> Self {
        Self(std::sync::Arc::default())
    }

    pub fn is_closed(&self) -> bool {
        self.0.closed.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Fail the transport and every RPC on it. Dropping a stream is not enough
    /// when HTTP/2 flow control holds its last frame for a peer that no longer
    /// reads.
    pub fn close(&self) {
        self.0.close.cancel();
    }
}

/// The transport side of a [`PinnedConnection`]. HTTP/2 drops its transport
/// when the connection ends for any reason: EOF, I/O error, or GOAWAY.
pub struct PinnedIo<S> {
    stream: S,
    connection: PinnedConnection,
    end: std::pin::Pin<Box<dyn Future<Output = ()> + Send>>,
    ended: bool,
}

impl<S> PinnedIo<S> {
    pub(crate) fn new(stream: S, connection: &PinnedConnection) -> Self {
        Self {
            stream,
            connection: connection.clone(),
            end: Box::pin(connection.0.close.clone().cancelled_owned()),
            ended: false,
        }
    }

    /// Fail the transport once `end` completes.
    pub fn ending_with(stream: S, end: impl Future<Output = ()> + Send + 'static) -> Self {
        let mut io = Self::new(stream, &PinnedConnection::new());
        io.end = Box::pin(end);
        io
    }

    fn check_open(&mut self, cx: &mut std::task::Context<'_>) -> std::io::Result<()> {
        self.ended = self.ended || self.end.as_mut().poll(cx).is_ready();
        if self.ended {
            return Err(std::io::ErrorKind::ConnectionAborted.into());
        }
        Ok(())
    }
}

impl<S: tonic::transport::server::Connected> tonic::transport::server::Connected for PinnedIo<S> {
    type ConnectInfo = S::ConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.stream.connect_info()
    }
}

impl<S> Drop for PinnedIo<S> {
    fn drop(&mut self) {
        self.connection
            .0
            .closed
            .store(true, std::sync::atomic::Ordering::Release);
    }
}

impl<S: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for PinnedIo<S> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let this = self.get_mut();
        this.check_open(cx)?;
        std::pin::Pin::new(&mut this.stream).poll_read(cx, buf)
    }
}

impl<S: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for PinnedIo<S> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        this.check_open(cx)?;
        std::pin::Pin::new(&mut this.stream).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        this.check_open(cx)?;
        std::pin::Pin::new(&mut this.stream).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }
}

pub(crate) fn validate_expected_uds_peer(
    stream: &tokio::net::UnixStream,
    expected_peer: ExpectedUdsPeer,
) -> std::io::Result<()> {
    let credentials = stream.peer_cred()?;
    if expected_peer.matches(credentials.pid(), credentials.uid()) {
        return Ok(());
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::PermissionDenied,
        format!(
            "UDS peer credential mismatch: expected pid={} uid={}, got pid={:?} uid={}",
            expected_peer.pid,
            expected_peer.uid,
            credentials.pid(),
            credentials.uid(),
        ),
    ))
}

pub async fn connect_uds_channel_with_retry(
    service_name: &'static str,
    socket_path: &Path,
    retry_policy: RetryPolicy,
) -> Result<tonic::transport::Channel, UdsConnectError> {
    crate::retry_policy::retry_connect(service_name, retry_policy, || {
        connect_uds_channel(service_name, socket_path)
    })
    .await
}

/// Retry establishment of the initial authenticated UDS connection. Once
/// established, the returned channel does not reconnect to a replacement peer.
pub async fn connect_uds_channel_with_expected_peer_and_retry(
    service_name: &'static str,
    socket_path: &Path,
    expected_peer: ExpectedUdsPeer,
    retry_policy: RetryPolicy,
) -> Result<tonic::transport::Channel, UdsConnectError> {
    crate::retry_policy::retry_connect(service_name, retry_policy, || {
        connect_uds_channel_with_expected_peer(service_name, socket_path, expected_peer)
    })
    .await
}

pub async fn connect_uds_channel(
    service_name: &'static str,
    socket_path: &Path,
) -> Result<tonic::transport::Channel, UdsConnectError> {
    connect_uds_channel_inner(service_name, socket_path, None, false)
        .await
        .map(|(channel, _)| channel)
}

/// Connect to one authenticated UDS peer without allowing transparent channel
/// reconnection. A caller that needs to reconnect must obtain and validate a
/// fresh peer identity before constructing another channel.
pub async fn connect_uds_channel_with_expected_peer(
    service_name: &'static str,
    socket_path: &Path,
    expected_peer: ExpectedUdsPeer,
) -> Result<tonic::transport::Channel, UdsConnectError> {
    connect_uds_channel_inner(service_name, socket_path, Some(expected_peer), true)
        .await
        .map(|(channel, _)| channel)
}

/// One physical channel for connection-scoped protocol negotiation. Reconnects
/// require a new channel and a fresh negotiation before dispatch.
pub async fn connect_uds_channel_pinned(
    service_name: &'static str,
    socket_path: &Path,
) -> Result<(tonic::transport::Channel, PinnedConnection), UdsConnectError> {
    connect_uds_channel_inner(service_name, socket_path, None, true).await
}

async fn connect_uds_channel_inner(
    service_name: &'static str,
    socket_path: &Path,
    expected_peer: Option<ExpectedUdsPeer>,
    pin_connection: bool,
) -> Result<(tonic::transport::Channel, PinnedConnection), UdsConnectError> {
    let path = socket_path.to_path_buf();
    let endpoint = tonic::transport::Endpoint::try_from("http://[::]:50051")
        .map(|endpoint| endpoint.max_frame_size(crate::BULK_HTTP2_MAX_FRAME_SIZE))
        .map_err(UdsConnectError::Endpoint)?;
    // A channel authenticated only by a PID must not transparently reconnect:
    // the PID can be reused after the original peer exits. The caller can
    // validate stronger activation evidence after this initial connection;
    // any later reconnect has to restart that entire attestation sequence.
    let connection_claimed = (expected_peer.is_some() || pin_connection)
        .then(|| std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)));
    let connection = PinnedConnection::new();
    let observed_connection = connection.clone();
    endpoint
        .connect_with_connector(tower::service_fn(move |_| {
            let socket_path = path.clone();
            let connection_claimed = connection_claimed.clone();
            let connection = connection.clone();
            async move {
                if let Some(claimed) = connection_claimed {
                    claim_single_connection(&claimed)?;
                }
                let stream = tokio::net::UnixStream::connect(&socket_path).await?;
                if let Some(expected_peer) = expected_peer {
                    validate_expected_uds_peer(&stream, expected_peer)?;
                }
                Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(PinnedIo::new(
                    stream,
                    &connection,
                )))
            }
        }))
        .await
        .map(|channel| (channel, observed_connection))
        .map_err(|source| UdsConnectError::Transport {
            service_name,
            path: socket_path.to_path_buf(),
            source,
        })
}

#[cfg(test)]
mod tests;

pub fn default_bridge_guest_uds_path() -> PathBuf {
    pplx_space_guest_process::linux::paths::default_guest_uds_path(
        pplx_space_guest_process::linux::paths::SPACED_BRIDGE_GUEST_SOCKET_FILE,
    )
}

pub fn default_bridge_host_uds_path() -> PathBuf {
    pplx_space_guest_process::linux::paths::default_guest_uds_path(
        pplx_space_guest_process::linux::paths::SPACED_BRIDGE_HOST_SOCKET_FILE,
    )
}
