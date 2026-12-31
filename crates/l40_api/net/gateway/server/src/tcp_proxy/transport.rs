//! Establish a marked outbound TCP connection, directly or through the
//! configured upstream proxy.
use crate::orig_dst;
use crate::upstream_proxy::{ProxyDialPlan, ResolvedUpstreamProxy, Route};
use std::{
    future::Future,
    io,
    net::{SocketAddr, SocketAddrV4},
    time::Duration,
};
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

    /// The fixed label of a failure that only the upstream proxy causes, so
    /// that a proxy refusal is not reported the same as a timeout. `None` for
    /// the failures that a direct dial also has, which keep their labels.
    pub(super) const fn proxy_reason(&self) -> Option<&'static str> {
        match self {
            Self::ProxyAddress => Some("upstream_proxy_address"),
            Self::Proxy(error) => Some(error.reason()),
            Self::Timeout | Self::Io(_) => None,
        }
    }
}

/// Dials the origin of a flow that policy has already admitted. The address
/// given to [`Dialer::connect`] is the admitted destination, and it is the
/// only target that the proxy is asked to reach.
#[derive(Clone, Debug, Default)]
pub(super) struct Dialer {
    upstream_proxy: Option<ResolvedUpstreamProxy>,
}

impl Dialer {
    pub(super) const fn new(upstream_proxy: Option<ResolvedUpstreamProxy>) -> Self {
        Self { upstream_proxy }
    }

    pub(super) async fn connect(&self, dst: SocketAddr) -> Result<TcpStream, Error> {
        let Some(proxy) = &self.upstream_proxy else {
            return connect_marked(dst).await;
        };
        proxy.refresh_if_stale().await;
        match ResolvedUpstreamProxy::route(Some(proxy), dst) {
            Route::Direct => connect_marked(dst).await,
            Route::ProxyAddress => Err(Error::ProxyAddress),
            Route::Proxy(plan) => connect_through(proxy, plan, dst, CONNECT_TIMEOUT).await,
        }
    }
}

/// The deadline covers the proxy handshake too, so a proxy that accepts and
/// then stalls holds the guest no longer than an unreachable origin.
async fn connect_through(
    proxy: &ResolvedUpstreamProxy,
    plan: ProxyDialPlan,
    dst: SocketAddr,
    deadline: Duration,
) -> Result<TcpStream, Error> {
    connect_through_with(proxy, plan, dst, deadline, |addr, timeout| {
        connect_marked_with_timeout(SocketAddr::V4(addr), timeout)
    })
    .await
}

enum CandidateAttempt<S> {
    Connected(S),
    /// The proxy answered or failed the `CONNECT` handshake (or stalled after
    /// accepting TCP), so trying other proxy addresses is not appropriate.
    Terminal(Error),
    /// TCP connect to every candidate failed (`Io` or `Timeout`).
    ConnectFailed(Error),
}

async fn connect_through_with<C, Fut, S>(
    proxy: &ResolvedUpstreamProxy,
    plan: ProxyDialPlan,
    dst: SocketAddr,
    deadline: Duration,
    connect: C,
) -> Result<S, Error>
where
    C: Fn(SocketAddrV4, Duration) -> Fut,
    Fut: Future<Output = Result<S, Error>>,
    S: AsyncRead + AsyncWrite + Unpin,
{
    let deadline_at = tokio::time::Instant::now() + deadline;
    let mut tried = Vec::with_capacity(plan.addresses.len());
    let last_error =
        match try_proxy_candidates(&plan.addresses, &mut tried, dst, deadline_at, &connect).await {
            CandidateAttempt::Connected(stream) => return Ok(stream),
            CandidateAttempt::Terminal(error) => {
                if plan.is_dynamic && matches!(error, Error::Timeout) {
                    proxy.mark_stale();
                }
                return Err(error);
            }
            CandidateAttempt::ConnectFailed(error) => error,
        };

    if !plan.is_dynamic {
        return Err(last_error);
    }

    let remaining = deadline_at.saturating_duration_since(tokio::time::Instant::now());
    if remaining.is_zero() {
        proxy.mark_stale();
        return Err(last_error);
    }

    // All cached A records failed TCP connect. Re-resolve once and try any
    // newly discovered addresses within the remaining connect deadline.
    proxy
        .refresh_after_connect_failure(plan.attempt_seq, remaining)
        .await;
    let refreshed_plan = match ResolvedUpstreamProxy::route(Some(proxy), dst) {
        Route::Proxy(new_plan) => new_plan,
        Route::ProxyAddress => return Err(Error::ProxyAddress),
        Route::Direct => return Err(last_error),
    };
    let untried: Vec<SocketAddrV4> = refreshed_plan
        .addresses
        .into_iter()
        .filter(|addr| !tried.contains(addr))
        .collect();
    if untried.is_empty() {
        return Err(last_error);
    }

    match try_proxy_candidates(&untried, &mut tried, dst, deadline_at, &connect).await {
        CandidateAttempt::Connected(stream) => Ok(stream),
        CandidateAttempt::Terminal(error) => Err(error),
        CandidateAttempt::ConnectFailed(error) => {
            if deadline_at
                .saturating_duration_since(tokio::time::Instant::now())
                .is_zero()
            {
                proxy.mark_stale();
            }
            Err(error)
        }
    }
}

async fn try_proxy_candidates<C, Fut, S>(
    candidates: &[SocketAddrV4],
    tried: &mut Vec<SocketAddrV4>,
    dst: SocketAddr,
    deadline_at: tokio::time::Instant,
    connect: &C,
) -> CandidateAttempt<S>
where
    C: Fn(SocketAddrV4, Duration) -> Fut,
    Fut: Future<Output = Result<S, Error>>,
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut last_error = Error::Timeout;
    for (index, &proxy_addr) in candidates.iter().enumerate() {
        let remaining = deadline_at.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return CandidateAttempt::ConnectFailed(last_error);
        }
        tried.push(proxy_addr);
        // Divide the remaining budget across untried candidates so one
        // blackholed A record cannot exhaust the deadline before trying its
        // peers. Fast failures like ECONNREFUSED leave the full remaining
        // budget for the next candidate.
        let remaining_candidates = u32::try_from(candidates.len() - index).unwrap_or(u32::MAX);
        let connect_timeout = (remaining / remaining_candidates)
            .max(Duration::from_millis(1))
            .min(remaining);
        let stream = match connect(proxy_addr, connect_timeout).await {
            Ok(stream) => stream,
            Err(error @ (Error::Io(_) | Error::Timeout)) => {
                last_error = error;
                continue;
            }
            Err(error) => return CandidateAttempt::Terminal(error),
        };
        let tunnel_budget = deadline_at.saturating_duration_since(tokio::time::Instant::now());
        if tunnel_budget.is_zero() {
            return CandidateAttempt::Terminal(Error::Timeout);
        }
        return match tokio::time::timeout(tunnel_budget, connect_tunnel(stream, dst)).await {
            Ok(Ok(stream)) => CandidateAttempt::Connected(stream),
            Ok(Err(error)) => CandidateAttempt::Terminal(error),
            Err(_) => CandidateAttempt::Terminal(Error::Timeout),
        };
    }
    CandidateAttempt::ConnectFailed(last_error)
}

/// `SO_MARK` keeps the reply from being re-captured by this gateway's own TPROXY
/// rule, which would otherwise make it connect to itself.
async fn connect_marked(dst: SocketAddr) -> Result<TcpStream, Error> {
    connect_marked_with_timeout(dst, CONNECT_TIMEOUT).await
}

async fn connect_marked_with_timeout(
    dst: SocketAddr,
    timeout: Duration,
) -> Result<TcpStream, Error> {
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
    tokio::time::timeout(timeout, upstream.writable())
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
    match response_status(&head) {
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

/// Checks the whole reply head, not only its status line: a reply that is not
/// a well-formed HTTP/1.x head is not a proxy that opened a tunnel, whatever
/// its status. `head` ends with the empty line.
fn response_status(head: &[u8]) -> Option<u16> {
    let mut lines = head
        .strip_suffix(b"\r\n")?
        .split_inclusive(|byte| *byte == b'\n')
        .map(|line| line.strip_suffix(b"\r\n"));
    let status = status_code(lines.next()??)?;
    lines
        .all(|line| line.is_some_and(is_header_field))
        .then_some(status)
}

fn status_code(line: &[u8]) -> Option<u16> {
    let mut parts = line.splitn(3, |byte| *byte == b' ');
    let version = parts.next()?;
    let status = parts.next()?;
    // The space after the code is required even when the reason is empty.
    let reason = parts.next()?;
    if !matches!(version, b"HTTP/1.0" | b"HTTP/1.1")
        || status.len() != 3
        || !status.iter().all(u8::is_ascii_digit)
        || !reason.iter().copied().all(is_field_byte)
    {
        return None;
    }
    std::str::from_utf8(status).ok()?.parse().ok()
}

/// `name: value` with a token name. A continuation line (obsolete line
/// folding) and white space before the colon are not valid in a reply.
fn is_header_field(line: &[u8]) -> bool {
    let Some(colon) = line.iter().position(|byte| *byte == b':') else {
        return false;
    };
    let (name, colon_and_value) = line.split_at(colon);
    let value = colon_and_value
        .split_first()
        .map_or(&[][..], |(_, value)| value);
    !name.is_empty()
        && name.iter().copied().all(is_token_byte)
        && value.iter().copied().all(is_field_byte)
}

const fn is_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

/// Visible characters, space, tab and `obs-text`: no other control bytes.
const fn is_field_byte(byte: u8) -> bool {
    byte == b'\t' || (byte >= b' ' && byte != 0x7f)
}

#[cfg(test)]
mod tests;
