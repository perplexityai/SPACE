//! Establish a marked outbound TCP connection, directly or through the
//! configured upstream proxy.
use crate::orig_dst;
use crate::upstream_proxy::{Route, UpstreamProxy};
use std::{io, net::SocketAddr, time::Duration};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Bigger than any real proxy reply to `CONNECT`, small enough that a
/// misbehaving proxy cannot make the gateway buffer without limit.
const MAX_PROXY_RESPONSE_HEAD_BYTES: usize = 8 * 1024;

#[derive(Debug, thiserror::Error)]
pub(super) enum Error {
    #[error("TCP connect exceeded its ten-second deadline")]
    Timeout,
    #[error("TCP connect failed ({kind:?})", kind = .0.kind())]
    Io(#[from] io::Error),
    #[error("the destination is the upstream proxy address")]
    ProxyAddress,
    #[error("upstream proxy CONNECT failed: {0}")]
    Proxy(#[from] ProxyError),
}

/// A `CONNECT` that the proxy did not complete. The variants carry no proxy
/// text, so a proxy cannot put its own content into gateway logs.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub(super) enum ProxyError {
    #[error("the proxy refused with status {0}")]
    Refused(u16),
    #[error("the proxy reply is not an HTTP/1.x status line")]
    Malformed,
    #[error("the proxy closed the connection before its reply ended")]
    Closed,
    #[error("the proxy reply head is too large")]
    HeadTooLarge,
}

impl ProxyError {
    /// The fixed failure label for TLS interception and metrics.
    pub(super) const fn reason(self) -> &'static str {
        match self {
            Self::Refused(_) => "upstream_proxy_refused",
            Self::Malformed => "upstream_proxy_malformed",
            Self::Closed => "upstream_proxy_closed",
            Self::HeadTooLarge => "upstream_proxy_head_too_large",
        }
    }
}

impl Error {
    pub(super) fn io_kind(&self) -> Option<io::ErrorKind> {
        match self {
            Self::Timeout | Self::ProxyAddress | Self::Proxy(_) => None,
            Self::Io(error) => Some(error.kind()),
        }
    }
}

/// Dials the origin of a flow that policy has already admitted. The address
/// given to [`Dialer::connect`] is the admitted destination, and it is the
/// only target that the proxy is asked to reach.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Dialer {
    upstream_proxy: Option<UpstreamProxy>,
}

impl Dialer {
    pub(super) const fn new(upstream_proxy: Option<UpstreamProxy>) -> Self {
        Self { upstream_proxy }
    }

    /// The deadline covers the proxy handshake too, so a proxy that accepts
    /// and then stalls holds the guest no longer than an unreachable origin.
    pub(super) async fn connect(self, dst: SocketAddr) -> Result<TcpStream, Error> {
        match UpstreamProxy::route(self.upstream_proxy, dst) {
            Route::Direct => connect_marked(dst).await,
            Route::ProxyAddress => Err(Error::ProxyAddress),
            Route::Proxy(proxy) => tokio::time::timeout(CONNECT_TIMEOUT, async {
                let stream = connect_marked(SocketAddr::V4(proxy)).await?;
                connect_tunnel(stream, dst).await
            })
            .await
            .map_err(|_| Error::Timeout)?,
        }
    }
}

/// `SO_MARK` keeps the reply from being re-captured by this gateway's own TPROXY
/// rule, which would otherwise make it connect to itself.
async fn connect_marked(dst: SocketAddr) -> Result<TcpStream, Error> {
    let socket = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    orig_dst::set_so_mark(&socket, pplx_space_net_gateway_client::OUTBOUND_MARK)?;
    socket.set_nonblocking(true)?;
    match socket.connect(&dst.into()) {
        Ok(()) => {}
        Err(error) if connect_in_progress(&error) => {}
        Err(error) => return Err(error.into()),
    }

    // A non-blocking connect signals completion by becoming writable, and
    // reports failure only through SO_ERROR — a failed connect is writable too.
    let upstream = TcpStream::from_std(std::net::TcpStream::from(socket))?;
    tokio::time::timeout(CONNECT_TIMEOUT, upstream.writable())
        .await
        .map_err(|_| Error::Timeout)??;
    match upstream.take_error()? {
        Some(error) => Err(error.into()),
        None => Ok(upstream),
    }
}

fn connect_in_progress(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(libc::EINPROGRESS) | Some(libc::EALREADY)
    ) || error.kind() == io::ErrorKind::WouldBlock
}

/// Asks the proxy for a tunnel to `target` and returns the stream once the
/// proxy accepts. `target` is formatted from the socket address, so the
/// request holds only an IP literal and a port and cannot carry guest text.
async fn connect_tunnel<S>(mut stream: S, target: SocketAddr) -> Result<S, Error>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let request = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n");
    stream.write_all(request.as_bytes()).await?;
    stream.flush().await?;
    let head = read_response_head(&mut stream).await?;
    match status_code(&head) {
        Some(status) if (200..300).contains(&status) => Ok(stream),
        Some(status) => Err(ProxyError::Refused(status).into()),
        None => Err(ProxyError::Malformed.into()),
    }
}

/// Reads one byte at a time: the origin's first bytes can follow the reply in
/// the same segment, and they belong to the relay, not to this parser.
async fn read_response_head<S>(stream: &mut S) -> Result<Vec<u8>, Error>
where
    S: AsyncRead + Unpin,
{
    let mut head = Vec::with_capacity(64);
    while !head.ends_with(b"\r\n\r\n") {
        if head.len() == MAX_PROXY_RESPONSE_HEAD_BYTES {
            return Err(ProxyError::HeadTooLarge.into());
        }
        let mut byte = [0_u8; 1];
        if stream.read(&mut byte).await? == 0 {
            return Err(ProxyError::Closed.into());
        }
        head.push(byte[0]);
    }
    Ok(head)
}

fn status_code(head: &[u8]) -> Option<u16> {
    let line = head.split(|byte| *byte == b'\n').next()?;
    let line = line.strip_suffix(b"\r")?;
    let mut parts = line.splitn(3, |byte| *byte == b' ');
    let version = parts.next()?;
    let status = parts.next()?;
    if !matches!(version, b"HTTP/1.0" | b"HTTP/1.1")
        || status.len() != 3
        || !status.iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    std::str::from_utf8(status).ok()?.parse().ok()
}

#[cfg(test)]
mod tests;
