use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::io;
use std::mem::DropGuard;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Poll, ready};
use std::time::{Duration, Instant};

use crate::metrics::ReservedDnsUpstreamClosedOutcome as ClosedOutcome;
use crate::metrics::ReservedDnsUpstreamResponseOutcome as ResponseOutcome;
use futures_util::future::{BoxFuture, FutureExt, Shared};
use futures_util::stream::{self, BoxStream};
use futures_util::{StreamExt, TryStreamExt};
use hickory_resolver::config::{ConnectionConfig, ProtocolConfig};
use hickory_resolver::lookup::Lookup;
use hickory_resolver::net::runtime::{RuntimeProvider, Spawn};
use hickory_resolver::net::udp::UdpClientStream;
use hickory_resolver::net::xfer::{DnsExchange, DnsHandle, Protocol};
use hickory_resolver::net::{DnsError, NetError};
use hickory_resolver::proto::op::{DnsRequest, DnsResponse, Query, ResponseCode};
use hickory_resolver::proto::rr::RecordType;
use hickory_resolver::{ConnectionProvider, PoolContext, TlsConfig};
use parking_lot::Mutex;
use tokio::sync::{Semaphore, oneshot};

use super::{
    GatewayRuntimeProvider, MAX_CONCURRENT_LOOKUPS, PLAIN_DNS_RATE_LIMITED, ReservedResolver,
};

/// A plain-DNS server's SERVFAIL, carried as an I/O error so Hickory's server
/// pool asks the next server: the pool treats an answer with any other error
/// code as final. SERVFAIL says this server could not answer, which another
/// server may still do; REFUSED is the server's policy and stays final.
#[derive(Debug, thiserror::Error)]
#[error("plain-DNS upstream answered SERVFAIL")]
struct ServerFailure;

fn server_failure() -> NetError {
    NetError::from(io::Error::other(ServerFailure))
}

/// Log before Hickory's server pool can replace I/O or Busy with NoConnections,
/// and move sends off connections the upstream closed while they sat idle or
/// that failed in transport.
#[derive(Clone)]
pub(super) struct LoggingConnectionProvider {
    runtime: GatewayRuntimeProvider,
    resolver: ReservedResolver,
    /// The longest a lookup may spend on one server across all stages (UDP
    /// answer, TCP connect, and TCP answer): its part of Hickory's pool
    /// deadline (`ResolverOpts::timeout`). The pool checks its deadline only
    /// between rounds, so a server whose stages together reach that deadline
    /// would leave no time for the next.
    server_timeout: Duration,
    upstreams: Arc<Mutex<HashMap<UpstreamKey, Arc<Upstream>>>>,
}

// A plain-DNS server has a UDP and a TCP connection config on one port, and a
// reconnect must dial the protocol that failed, so both name the upstream.
type UpstreamKey = (SocketAddr, Protocol);

impl LoggingConnectionProvider {
    pub(super) fn new(
        runtime: GatewayRuntimeProvider,
        resolver: ReservedResolver,
        server_timeout: Duration,
    ) -> Self {
        Self {
            runtime,
            resolver,
            server_timeout,
            upstreams: Arc::default(),
        }
    }
}

impl ConnectionProvider for LoggingConnectionProvider {
    type Conn = LoggingDnsHandle;
    type FutureConn = BoxFuture<'static, Result<Self::Conn, NetError>>;
    type RuntimeProvider = GatewayRuntimeProvider;

    fn new_connection(
        &self,
        ip: IpAddr,
        config: &ConnectionConfig,
        cx: &PoolContext,
    ) -> Result<Self::FutureConn, NetError> {
        let upstream_addr = SocketAddr::new(ip, config.port);
        let upstream = self
            .upstreams
            .lock()
            .entry((upstream_addr, config.protocol.to_protocol()))
            .or_insert_with(|| {
                // Hickory lends its pool context only for this call. Opportunistic
                // encryption is off, so options and TLS are all a reconnect needs.
                let mut options = cx.options.clone();
                options.timeout = options.timeout.min(self.server_timeout);
                Arc::new(Upstream {
                    connector: Connector {
                        runtime: self.runtime.clone(),
                        upstream_addr,
                        config: config.clone(),
                        cx: PoolContext::new(
                            options,
                            TlsConfig {
                                config: cx.tls.clone(),
                            },
                        ),
                    },
                    resolver: self.resolver,
                    state: Mutex::default(),
                })
            })
            .clone();
        // A plain-DNS TCP connection holds one of a few permits, and Hickory
        // dials for each truncated lookup that finds no usable connection, so
        // a cold burst dials many at once. Share the usable connection, or one
        // dial, which prunes failed connections before it waits for a permit.
        // Hickory marks every connection from `new_connection` as Fresh, so if
        // a shared reused connection closes mid-flight on that handle's first
        // send, Hickory skips its one-time reconnect-and-retry.
        if upstream.connector.is_plain_dns_tcp() {
            let (deadline, mut deadline_guard) =
                upstream.plain_dns_deadline(active_plain_dns_query());
            if deadline.is_some_and(|deadline| deadline <= tokio::time::Instant::now()) {
                if let Some(mut guard) = deadline_guard {
                    guard.clear_server();
                }
                tracing::warn!(
                    %upstream_addr,
                    error = ?NetError::Timeout,
                    "reserved DNS upstream connection failed"
                );
                return Err(NetError::Timeout);
            }
            return Ok(Box::pin(async move {
                let result = match deadline {
                    Some(deadline) => tokio::time::timeout_at(deadline, upstream.usable_exchange())
                        .await
                        .map_err(|_| {
                            tracing::warn!(
                                %upstream_addr,
                                error = ?NetError::Timeout,
                                "reserved DNS upstream connection failed"
                            );
                            NetError::Timeout
                        })
                        .and_then(|(result, _)| result),
                    None => upstream.usable_exchange().await.0,
                };
                // Restore this task's active query before returning on both
                // success and error: if a different waiter polled this connect
                // and it failed, Hickory immediately fails over to the next
                // server's TCP connect on this task.
                if let Some(guard) = &mut deadline_guard {
                    set_active_plain_dns_query(Some(guard.query.clone()));
                    if result.is_ok() {
                        guard.keep();
                    }
                }
                let exchange = result.inspect_err(record_transport_failure)?;
                Ok(LoggingDnsHandle(Arc::new(PooledConnection {
                    upstream,
                    exchange: Mutex::new(exchange),
                })))
            }));
        }
        // Hickory asks only when no connection it holds is usable, as after a
        // request failed on each. Dial rather than alias a connection Hickory
        // has given up on. Plain-DNS UDP constructs an in-memory stream without
        // I/O, and DNS-over-TLS keeps separate connect and answer budgets.
        let connection = upstream.connector.connect()?;
        Ok(Box::pin(async move {
            let exchange = Arc::new(connection.await?);
            upstream.state.lock().add(exchange.clone());
            Ok(LoggingDnsHandle(Arc::new(PooledConnection {
                upstream,
                exchange: Mutex::new(exchange),
            })))
        }))
    }

    fn runtime_provider(&self) -> &Self::RuntimeProvider {
        &self.runtime
    }
}

struct Connector {
    runtime: GatewayRuntimeProvider,
    upstream_addr: SocketAddr,
    config: ConnectionConfig,
    cx: PoolContext,
}

impl Connector {
    fn is_plain_dns_tcp(&self) -> bool {
        self.runtime.plain_dns.is_some() && matches!(self.config.protocol, ProtocolConfig::Tcp)
    }

    fn connect(&self) -> Result<BoxFuture<'static, Result<Exchange, NetError>>, NetError> {
        let upstream_addr = self.upstream_addr;
        let log_error = move |error: &NetError| {
            tracing::warn!(%upstream_addr, ?error, "reserved DNS upstream connection failed");
        };
        let exited = Arc::new(AtomicBool::new(false));
        let runtime = TrackedRuntime {
            runtime: self.runtime.clone(),
            exited: exited.clone(),
        };
        let connection = match self.config.protocol {
            // As Hickory builds it, except one datagram for each query rather
            // than up to three, each on its own socket. The query rate and the
            // socket budget then count what reaches the upstream, and a
            // silent upstream holds one socket for each query.
            ProtocolConfig::Udp => {
                let options = &self.cx.options;
                let stream = UdpClientStream::builder(upstream_addr, runtime)
                    .with_timeout(Some(options.timeout))
                    .with_os_port_selection(options.os_port_selection)
                    .avoid_local_ports(options.avoid_local_udp_ports.clone())
                    .with_bind_addr(self.config.bind_addr)
                    .with_max_retries(1);
                async move { Ok(stream.exchange()) }.boxed()
            }
            _ => runtime
                .new_connection(upstream_addr.ip(), &self.config, &self.cx)
                .inspect_err(log_error)?,
        };
        Ok(Box::pin(async move {
            let exchange = connection.await.inspect_err(log_error)?;
            Ok(Exchange {
                exchange: Mutex::new(Some(exchange)),
                exited,
                failed: AtomicBool::new(false),
                answered: AtomicBool::new(false),
            })
        }))
    }
}

/// One upstream connection: whether Hickory's task serving it has exited,
/// whether a request on it failed in transport, and whether it has answered.
struct Exchange {
    // Dropped when the exchange is marked failed so unused pooled handles
    // cannot keep the socket and its TCP permit open until the server closes.
    exchange: Mutex<Option<DnsExchange<TrackedRuntime>>>,
    exited: Arc<AtomicBool>,
    failed: AtomicBool,
    answered: AtomicBool,
}

impl Exchange {
    fn is_usable(&self) -> bool {
        !self.exited.load(Ordering::Acquire) && !self.failed.load(Ordering::Acquire)
    }

    fn mark_failed(&self) {
        self.failed.store(true, Ordering::Release);
        self.exchange.lock().take();
    }

    fn try_send(
        self: &Arc<Self>,
        request: DnsRequest,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<BoxStream<'static, Result<DnsResponse, Failed>>, Box<DnsRequest>> {
        if !self.is_usable() {
            return Err(Box::new(request));
        }
        let guard = self.exchange.lock();
        let Some(exchange) = guard.as_ref() else {
            return Err(Box::new(request));
        };
        let mut responses = Some(exchange.send(request).boxed());
        drop(guard);
        let path = SendPath::Exchange {
            reused: self.answered.load(Ordering::Acquire),
        };
        let exchange = self.clone();
        let mut sleep = deadline.map(|deadline| Box::pin(tokio::time::sleep_until(deadline)));
        let mut answered = false;
        Ok(stream::poll_fn(move |cx| {
            let Some(stream) = responses.as_mut() else {
                return Poll::Ready(None);
            };
            match stream.poll_next_unpin(cx) {
                Poll::Ready(response) => {
                    match &response {
                        Some(Ok(_)) => {
                            answered = true;
                            exchange.answered.store(true, Ordering::Release);
                        }
                        // An open connection's request limit.
                        Some(Err(NetError::Busy)) => {}
                        // A reset or abandoned request, or a timeout, which Hickory
                        // 0.26 reports by ending the stream unanswered: the connection
                        // may be stalled without closing. The stall test in
                        // `recovery_tests` guards this on upgrade.
                        Some(Err(_)) => exchange.mark_failed(),
                        None if !answered => exchange.mark_failed(),
                        None => {}
                    }
                    if response.is_none() {
                        responses = None;
                    }
                    Poll::Ready(
                        response.map(|response| response.map_err(|error| Failed { error, path })),
                    )
                }
                Poll::Pending => {
                    if let Some(sleep) = sleep.as_mut()
                        && sleep.as_mut().poll(cx).is_ready()
                    {
                        responses = None;
                        exchange.mark_failed();
                        return Poll::Ready(Some(Err(Failed {
                            error: NetError::Timeout,
                            path,
                        })));
                    }
                    Poll::Pending
                }
            }
        })
        .boxed())
    }
}

/// A send's failure and where it arose, which decides how it is reported.
struct Failed {
    error: NetError,
    path: SendPath,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SendPath {
    /// On a connection; `reused` if it had answered an earlier request.
    Exchange { reused: bool },
    /// The reconnect this send shared with every other send on a closed or
    /// failed connection.
    SharedReconnect,
    /// A plain-DNS upstream returned SERVFAIL; Hickory will try the next server.
    ServerFailure,
}

/// The level a send's failure is logged at.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Report {
    Warn,
    Debug,
    /// Debug, and WARN once the lookup it belongs to has failed.
    UnlessLookupFails,
}

impl Report {
    /// "reserved DNS upstream connection failed" already reports a failed
    /// shared reconnect once for every send waiting on it. Public
    /// DNS-over-TLS upstreams close idle connections without `close_notify`,
    /// so a request on a reused connection can meet the close; Hickory
    /// retries that request on another connection.
    fn of(error: &NetError, path: SendPath) -> Self {
        match (path, error) {
            (SendPath::SharedReconnect | SendPath::ServerFailure, _) => Self::Debug,
            (SendPath::Exchange { reused: true }, NetError::Io(error))
                if error.kind() == io::ErrorKind::UnexpectedEof =>
            {
                Self::UnlessLookupFails
            }
            (SendPath::Exchange { .. }, _) => Self::Warn,
        }
    }
}

struct PlainDnsLookupScope {
    id: u64,
    deadlines: Arc<ServerDeadlines>,
    active_query: Option<Query>,
    /// A server answered SERVFAIL on the current wire query, which went to the
    /// next server.
    server_failed: bool,
    /// A server answered with a truncated TCP response on the current wire query.
    tcp_truncated: bool,
    /// A server failed with a transport error (not synthetic SERVFAIL) on the
    /// current wire query.
    transport_failed: bool,
}

tokio::task_local! {
    static REUSED_CLOSES: RefCell<Vec<ReusedClose>>;
    /// Marks a plain-DNS lookup that shares one deadline per server across
    /// stages, carries its resolver's deadline table and lookup ID, and
    /// remembers the wire query currently executing on this task so
    /// `ConnectionProvider::new_connection` (which receives no `Query`) can
    /// join that query's shared server deadline.
    static ACTIVE_PLAIN_DNS_LOOKUP: RefCell<PlainDnsLookupScope>;
}

/// Run one resolver lookup with one deadline per server across all stages
/// (UDP answer, TCP connect, and TCP answer).
///
/// When no server answered and one answered SERVFAIL, Hickory's pool reports
/// `NoConnections` (or `Truncated` after an earlier UDP truncation), which
/// would rebuild the resolver or classify the failure as transport. Report the
/// server's SERVFAIL instead, including for concurrent lookups sharing an
/// in-flight CNAME wire query.
pub(super) async fn with_server_deadlines<F>(
    deadlines: Arc<ServerDeadlines>,
    lookup: F,
) -> Result<Lookup, NetError>
where
    F: Future<Output = Result<Lookup, NetError>>,
{
    let id = deadlines.next_lookup_id();
    let baseline = deadlines.outcome_counts();
    // Declared before `lookup` so `lookup` (and any stage guard it owns) drops
    // before releasing this waiter from `deadlines`.
    let _release = DropGuard::new(deadlines.clone(), move |deadlines| {
        deadlines.release_lookup(id);
    });
    ACTIVE_PLAIN_DNS_LOOKUP
        .scope(
            RefCell::new(PlainDnsLookupScope {
                id,
                deadlines: deadlines.clone(),
                active_query: None,
                server_failed: false,
                tcp_truncated: false,
                transport_failed: false,
            }),
            async {
                let result = lookup.await;
                let (server_failed, tcp_truncated, transport_failed) = ACTIVE_PLAIN_DNS_LOOKUP
                    .with(|scope| {
                        let scope = scope.borrow();
                        (
                            scope.server_failed,
                            scope.tcp_truncated,
                            scope.transport_failed,
                        )
                    });
                let after = deadlines.outcome_counts();
                let shared_server_failed = !transport_failed
                    && after.server_failures > baseline.server_failures
                    && after.transport_failures == baseline.transport_failures;
                let rewrite_to_servfail = match &result {
                    Err(NetError::NoConnections) => server_failed || shared_server_failed,
                    Err(NetError::Truncated) => {
                        !tcp_truncated
                            && (server_failed
                                || (shared_server_failed
                                    && after.tcp_truncations == baseline.tcp_truncations))
                    }
                    _ => false,
                };
                if rewrite_to_servfail {
                    Err(NetError::Dns(DnsError::ResponseCode(
                        ResponseCode::ServFail,
                    )))
                } else {
                    result
                }
            },
        )
        .await
}

fn record_server_failure() {
    let _ = ACTIVE_PLAIN_DNS_LOOKUP.try_with(|scope| {
        let mut scope = scope.borrow_mut();
        scope.server_failed = true;
        scope.deadlines.record_server_failure();
    });
}

fn record_tcp_truncation() {
    let _ = ACTIVE_PLAIN_DNS_LOOKUP.try_with(|scope| {
        let mut scope = scope.borrow_mut();
        scope.tcp_truncated = true;
        scope.deadlines.record_tcp_truncation();
    });
}

fn record_transport_failure(error: &NetError) {
    if !matches!(error, NetError::Io(_) | NetError::NoConnections) {
        return;
    }
    let _ = ACTIVE_PLAIN_DNS_LOOKUP.try_with(|scope| {
        let mut scope = scope.borrow_mut();
        scope.transport_failed = true;
        scope.deadlines.record_transport_failure();
    });
}

fn reset_hop_outcome() {
    let _ = ACTIVE_PLAIN_DNS_LOOKUP.try_with(|scope| {
        let mut scope = scope.borrow_mut();
        scope.server_failed = false;
        scope.tcp_truncated = false;
        scope.transport_failed = false;
    });
}

fn current_plain_dns_lookup() -> Option<(u64, Arc<ServerDeadlines>)> {
    ACTIVE_PLAIN_DNS_LOOKUP
        .try_with(|scope| {
            let scope = scope.borrow();
            (scope.id, scope.deadlines.clone())
        })
        .ok()
}

fn current_plain_dns_lookup_id() -> Option<u64> {
    ACTIVE_PLAIN_DNS_LOOKUP
        .try_with(|scope| scope.borrow().id)
        .ok()
}

fn active_plain_dns_query() -> Option<Query> {
    ACTIVE_PLAIN_DNS_LOOKUP
        .try_with(|scope| scope.borrow().active_query.clone())
        .ok()
        .flatten()
}

fn set_active_plain_dns_query(query: Option<Query>) {
    let _ = ACTIVE_PLAIN_DNS_LOOKUP.try_with(|scope| {
        scope.borrow_mut().active_query = query;
    });
}

#[derive(Default)]
struct QueryDeadlines {
    servers: HashMap<SocketAddr, tokio::time::Instant>,
    /// Lookup scopes that have polled a stage of this wire query and have not
    /// exited yet.
    waiters: HashSet<u64>,
    /// Live `new_connection` / `send` stage guards for this wire query, keeping
    /// the entry alive if its creating lookup is cancelled while another waiter
    /// still holds Hickory's shared lookup.
    active_stages: usize,
}

#[derive(Clone, Copy)]
struct OutcomeCounts {
    server_failures: u64,
    transport_failures: u64,
    tcp_truncations: u64,
}

/// Per-server deadlines for in-flight plain-DNS wire queries on one resolver,
/// keyed by `(query, server)` because Hickory's `NameServerPool` shares one
/// in-flight wire query across concurrent waiters that may poll different
/// stages on different tasks.
#[derive(Default)]
pub(super) struct ServerDeadlines {
    next_id: AtomicU64,
    queries: Mutex<HashMap<Query, QueryDeadlines>>,
    server_failures: AtomicU64,
    transport_failures: AtomicU64,
    tcp_truncations: AtomicU64,
}

impl ServerDeadlines {
    fn next_lookup_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    fn outcome_counts(&self) -> OutcomeCounts {
        OutcomeCounts {
            server_failures: self.server_failures.load(Ordering::Acquire),
            transport_failures: self.transport_failures.load(Ordering::Acquire),
            tcp_truncations: self.tcp_truncations.load(Ordering::Acquire),
        }
    }

    fn record_server_failure(&self) {
        self.server_failures.fetch_add(1, Ordering::Release);
    }

    fn record_transport_failure(&self) {
        self.transport_failures.fetch_add(1, Ordering::Release);
    }

    fn record_tcp_truncation(&self) {
        self.tcp_truncations.fetch_add(1, Ordering::Release);
    }

    fn acquire_stage(
        &self,
        lookup_id: u64,
        query: &Query,
        server: SocketAddr,
        timeout: Duration,
    ) -> tokio::time::Instant {
        let now = tokio::time::Instant::now();
        let mut queries = self.queries.lock();
        // Keep recently expired entries long enough for an immediate follow-up
        // stage to observe the timeout, while pruning abandoned entries.
        queries.retain(|_, entry| {
            entry
                .servers
                .retain(|_, deadline| *deadline + timeout > now);
            !entry.servers.is_empty() || entry.active_stages > 0
        });
        let entry = queries.entry(query.clone()).or_default();
        entry.waiters.insert(lookup_id);
        entry.active_stages += 1;
        *entry.servers.entry(server).or_insert_with(|| now + timeout)
    }

    fn keep_stage(&self, query: &Query, lookup_id: Option<u64>) {
        let mut queries = self.queries.lock();
        if let Some(entry) = queries.get_mut(query) {
            entry.active_stages = entry.active_stages.saturating_sub(1);
            if let Some(id) = lookup_id {
                entry.waiters.insert(id);
            }
        }
    }

    fn clear_server(&self, query: &Query, server: SocketAddr) {
        let mut queries = self.queries.lock();
        if let Some(entry) = queries.get_mut(query) {
            entry.active_stages = entry.active_stages.saturating_sub(1);
            entry.servers.remove(&server);
            if entry.servers.is_empty() && entry.active_stages == 0 {
                queries.remove(query);
            }
        }
    }

    fn clear_query(&self, query: &Query) {
        self.queries.lock().remove(query);
    }

    fn release_lookup(&self, lookup_id: u64) {
        let mut queries = self.queries.lock();
        queries.retain(|_, entry| {
            entry.waiters.remove(&lookup_id);
            !entry.waiters.is_empty() || entry.active_stages > 0
        });
    }
}

/// Clears a server's deadline on error or cancellation unless handed off to a
/// follow-up stage (for example TCP after truncated UDP) or already cleared.
struct ServerDeadlineGuard {
    deadlines: Arc<ServerDeadlines>,
    query: Query,
    server: SocketAddr,
    armed: bool,
}

impl ServerDeadlineGuard {
    fn new(deadlines: Arc<ServerDeadlines>, query: Query, server: SocketAddr) -> Self {
        Self {
            deadlines,
            query,
            server,
            armed: true,
        }
    }

    fn keep(&mut self) {
        if std::mem::replace(&mut self.armed, false) {
            self.deadlines
                .keep_stage(&self.query, current_plain_dns_lookup_id());
        }
    }

    fn clear_server(&mut self) {
        if std::mem::replace(&mut self.armed, false) {
            self.deadlines.clear_server(&self.query, self.server);
        }
    }

    fn clear_query(&mut self) {
        if std::mem::replace(&mut self.armed, false) {
            self.deadlines.clear_query(&self.query);
        }
    }
}

impl Drop for ServerDeadlineGuard {
    fn drop(&mut self) {
        self.clear_server();
    }
}

/// A request that met an upstream's close of a reused connection.
pub(super) struct ReusedClose {
    upstream_addr: SocketAddr,
    query_type: Option<RecordType>,
    error: NetError,
}

impl ReusedClose {
    pub(super) fn report(&self) {
        tracing::warn!(
            upstream_addr = %self.upstream_addr,
            query_type = ?self.query_type,
            error = ?self.error,
            "reserved DNS upstream request failed"
        );
    }
}

/// Run one lookup, collecting the reused-connection closes its requests met
/// for the caller to report if the lookup fails.
pub(super) async fn collect_reused_closes<F: Future>(lookup: F) -> (F::Output, Vec<ReusedClose>) {
    REUSED_CLOSES
        .scope(RefCell::default(), async {
            let output = lookup.await;
            (output, REUSED_CLOSES.with(RefCell::take))
        })
        .await
}

/// Pooled connections whose connection closed or failed move to the newest
/// usable connection to the upstream, or share one reconnect, so the connection
/// count shrinks back after a burst.
struct Upstream {
    connector: Connector,
    resolver: ReservedResolver,
    state: Mutex<UpstreamState>,
}

type Reconnect = Shared<BoxFuture<'static, Result<Arc<Exchange>, NetError>>>;

#[derive(Default)]
struct UpstreamState {
    // Oldest first; dropped once found closed or failed.
    open: Vec<Arc<Exchange>>,
    // Only the result: the reconnect runs as its own task, so it completes and
    // clears this even when every send waiting on it is cancelled.
    reconnect: Option<Reconnect>,
}

impl UpstreamState {
    // Pruning here too releases connections Hickory has given up on, which no
    // send will find closed.
    fn add(&mut self, exchange: Arc<Exchange>) {
        self.open.retain(|exchange| exchange.is_usable());
        self.open.push(exchange);
    }

    fn usable(&mut self) -> Option<Arc<Exchange>> {
        self.open.retain(|exchange| exchange.is_usable());
        self.open.last().cloned()
    }
}

impl Upstream {
    fn plain_dns_deadline(
        &self,
        query: Option<Query>,
    ) -> (Option<tokio::time::Instant>, Option<ServerDeadlineGuard>) {
        let Some((lookup_id, deadlines)) = current_plain_dns_lookup() else {
            return (None, None);
        };
        let timeout = self.connector.cx.options.timeout;
        let server = self.connector.upstream_addr;
        match query {
            Some(query) => {
                let deadline = deadlines.acquire_stage(lookup_id, &query, server, timeout);
                let guard = ServerDeadlineGuard::new(deadlines, query, server);
                (Some(deadline), Some(guard))
            }
            None => (Some(tokio::time::Instant::now() + timeout), None),
        }
    }

    async fn usable_exchange(self: &Arc<Self>) -> (Result<Arc<Exchange>, NetError>, ClosedOutcome) {
        let reconnect = {
            let mut state = self.state.lock();
            if let Some(usable) = state.usable() {
                return (Ok(usable), ClosedOutcome::Reused);
            }
            state
                .reconnect
                .get_or_insert_with(|| self.spawn_reconnect())
                .clone()
        };
        match reconnect.await {
            Ok(exchange) => (Ok(exchange), ClosedOutcome::Reconnected),
            // Hickory may have dialed a connection meanwhile; a failed
            // reconnect must not fail a send that connection can carry.
            Err(error) => match self.state.lock().usable() {
                Some(usable) => (Ok(usable), ClosedOutcome::Reused),
                None => (Err(error), ClosedOutcome::Failed),
            },
        }
    }

    fn spawn_reconnect(self: &Arc<Self>) -> Reconnect {
        let (result_sender, result) = oneshot::channel();
        let upstream = self.clone();
        self.connector.runtime.create_handle().spawn_bg(async move {
            let result = match upstream.connector.connect() {
                Ok(connection) => connection.await.map(Arc::new),
                Err(error) => Err(error),
            };
            let mut state = upstream.state.lock();
            state.reconnect = None;
            if let Ok(exchange) = &result {
                state.add(exchange.clone());
            }
            drop(state);
            let _ = result_sender.send(result);
        });
        result
            .map(|result| {
                result.unwrap_or_else(|_| Err(NetError::from("reserved DNS reconnect stopped")))
            })
            .boxed()
            .shared()
    }
}

/// One pooled Hickory connection. Every clone Hickory holds sees the
/// replacement for a connection that closed or failed.
#[derive(Clone)]
pub(super) struct LoggingDnsHandle(Arc<PooledConnection>);

struct PooledConnection {
    upstream: Arc<Upstream>,
    exchange: Mutex<Arc<Exchange>>,
}

impl PooledConnection {
    async fn replace(&self, closed: &Arc<Exchange>) -> Result<Arc<Exchange>, NetError> {
        let (result, outcome) = self.upstream.usable_exchange().await;
        crate::metrics::reserved_dns_upstream_closed(self.upstream.resolver.as_str(), outcome);
        let exchange = result?;
        let mut current = self.exchange.lock();
        if Arc::ptr_eq(&current, closed) {
            *current = exchange.clone();
        }
        Ok(exchange)
    }
}

impl DnsHandle for LoggingDnsHandle {
    type Response = BoxStream<'static, Result<DnsResponse, NetError>>;
    type Runtime = GatewayRuntimeProvider;

    fn send(&self, request: DnsRequest) -> Self::Response {
        let connector = &self.0.upstream.connector;
        let upstream_addr = connector.upstream_addr;
        let protocol = connector.config.protocol.to_protocol();
        let query = request.queries.first().cloned();
        let query_type = query.as_ref().map(|query| query.query_type);
        if let Some(query) = &query {
            set_active_plain_dns_query(Some(query.clone()));
        }
        let (deadline, mut deadline_guard) = self.0.upstream.plain_dns_deadline(query);
        let mut timing = UpstreamTiming {
            resolver: self.0.upstream.resolver,
            started_at: Instant::now(),
            recorded: false,
        };
        if deadline.is_some_and(|deadline| deadline <= tokio::time::Instant::now()) {
            if let Some(mut guard) = deadline_guard {
                guard.clear_server();
            }
            timing.record(ResponseOutcome::Timeout);
            tracing::warn!(
                %upstream_addr,
                ?query_type,
                error = ?NetError::Timeout,
                "reserved DNS upstream request failed"
            );
            return stream::iter([Err(NetError::Timeout)]).boxed();
        }
        // Count TCP too: after a UDP connection fails, Hickory sends later
        // queries on a pooled TCP connection that it keeps for that server.
        if let Some(limits) = &connector.runtime.plain_dns
            && !limits.queries.try_acquire()
        {
            // Hickory gives up a connection after any error. Without this, the
            // replacement Hickory dials would not prune it. A TCP connection is
            // shared again instead (see `new_connection`), and stays usable.
            if !connector.is_plain_dns_tcp() {
                self.0.exchange.lock().mark_failed();
            }
            if let Some(mut guard) = deadline_guard {
                guard.clear_server();
            }
            timing.recorded = true;
            return stream::iter([Err(NetError::Message(PLAIN_DNS_RATE_LIMITED))]).boxed();
        }
        let lookup_slots = connector.runtime.lookup_slots.clone();
        let exchange = self.0.exchange.lock().clone();
        let mut responses = match exchange.try_send(request, deadline) {
            Ok(responses) => responses,
            Err(request) => {
                // Upstreams close idle DNS-over-TLS connections routinely. Hickory
                // would see Busy from the closed queue, treat it as backpressure,
                // and report NoConnections after a few closed pooled connections.
                // Hickory also keeps every other pooled connection on a failed
                // connection until each of them fails in turn.
                tracing::debug!(
                    %upstream_addr,
                    ?query_type,
                    "reserved DNS upstream connection closed or failed; replacing"
                );
                let connection = self.0.clone();
                stream::once(async move {
                    let replaced = match deadline {
                        Some(deadline) => {
                            tokio::time::timeout_at(deadline, connection.replace(&exchange))
                                .await
                                .unwrap_or(Err(NetError::Timeout))
                        }
                        None => connection.replace(&exchange).await,
                    };
                    match replaced {
                        Ok(exchange) => {
                            exchange.try_send(*request, deadline).unwrap_or_else(|_| {
                                stream::iter([Err(Failed {
                                    error: NetError::from(io::Error::new(
                                        io::ErrorKind::ConnectionAborted,
                                        "reserved DNS upstream connection failed before send",
                                    )),
                                    path: SendPath::SharedReconnect,
                                })])
                                .boxed()
                            })
                        }
                        Err(error) => stream::iter([Err(Failed {
                            error,
                            path: SendPath::SharedReconnect,
                        })])
                        .boxed(),
                    }
                })
                .flatten()
                .boxed()
            }
        };
        let plain_dns = connector.runtime.plain_dns.is_some();
        let connection = self.0.clone();
        stream::poll_fn(move |cx| {
            let mut response = ready!(responses.poll_next_unpin(cx));
            if plain_dns && protocol == Protocol::Udp {
                if let Some(Ok(reply)) = &mut response {
                    if reply.truncation && reply.response_code == ResponseCode::ServFail {
                        // Hickory's `DnsError::from_response` turns SERVFAIL into an
                        // error before `NameServerPool` checks `truncation`, so a
                        // truncated UDP SERVFAIL would skip TCP retry and failover.
                        // Clear the error code so the pool retries this server over TCP.
                        reply.metadata.response_code = ResponseCode::NoError;
                    }
                }
            }
            let server_failed = plain_dns
                && matches!(
                    &response,
                    Some(Ok(reply))
                        if reply.response_code == ResponseCode::ServFail
                            && (!reply.truncation || protocol != Protocol::Udp)
                );
            if server_failed {
                // As for a rate-limited query: Hickory gives up this
                // connection, and its replacement prunes only failed ones.
                if protocol == Protocol::Udp {
                    connection.exchange.lock().mark_failed();
                }
                record_server_failure();
                response = Some(Err(Failed {
                    error: server_failure(),
                    path: SendPath::ServerFailure,
                }));
            } else if plain_dns {
                match &response {
                    Some(Ok(reply)) if protocol == Protocol::Tcp && reply.truncation => {
                        record_tcp_truncation();
                    }
                    Some(Ok(reply)) if !reply.truncation => {
                        reset_hop_outcome();
                    }
                    Some(Err(Failed { error, .. })) => {
                        record_transport_failure(error);
                    }
                    _ => {}
                }
            }
            match &response {
                Some(Ok(response)) if response.truncation && protocol == Protocol::Udp => {
                    if let Some(guard) = &mut deadline_guard {
                        guard.keep();
                        set_active_plain_dns_query(Some(guard.query.clone()));
                    }
                }
                Some(Ok(_)) => {
                    if let Some(guard) = &mut deadline_guard {
                        guard.clear_query();
                    }
                    set_active_plain_dns_query(None);
                }
                Some(Err(Failed { error, .. }))
                    if matches!(error, NetError::Busy | NetError::QueryCaseMismatch)
                        || error.is_connection_closed() =>
                {
                    if let Some(guard) = &mut deadline_guard {
                        guard.keep();
                        set_active_plain_dns_query(Some(guard.query.clone()));
                    }
                }
                Some(Err(_)) | None => {
                    if let Some(guard) = &mut deadline_guard {
                        guard.clear_server();
                        set_active_plain_dns_query(Some(guard.query.clone()));
                    }
                }
            }
            timing.record(match &response {
                Some(Ok(_)) => ResponseOutcome::Answered,
                Some(Err(_)) if server_failed => ResponseOutcome::Answered,
                Some(Err(Failed {
                    error: NetError::Timeout,
                    ..
                })) => ResponseOutcome::Timeout,
                Some(Err(Failed {
                    error: NetError::Busy,
                    ..
                })) => ResponseOutcome::Busy,
                Some(Err(_)) => ResponseOutcome::Error,
                None => ResponseOutcome::NoResponse,
            });
            Poll::Ready(response)
        })
        .map_err(move |Failed { error, path }| {
            if matches!(error, NetError::Busy) {
                let space_lookups_in_flight = record_busy(&lookup_slots);
                tracing::warn!(
                    %upstream_addr,
                    ?query_type,
                    ?error,
                    space_lookups_in_flight,
                    "reserved DNS upstream request failed"
                );
                return error;
            }
            let report = match Report::of(&error, path) {
                // Outside a collecting lookup, nothing would report it later.
                Report::UnlessLookupFails => REUSED_CLOSES
                    .try_with(|closes| {
                        closes.borrow_mut().push(ReusedClose {
                            upstream_addr,
                            query_type,
                            error: error.clone(),
                        });
                    })
                    .map_or(Report::Warn, |()| Report::Debug),
                report => report,
            };
            if report == Report::Debug {
                tracing::debug!(
                    %upstream_addr,
                    ?query_type,
                    ?error,
                    "reserved DNS upstream request failed"
                );
            } else {
                tracing::warn!(
                    %upstream_addr,
                    ?query_type,
                    ?error,
                    "reserved DNS upstream request failed"
                );
            }
            error
        })
        .boxed()
    }
}

/// Records one upstream request/response time on the send's first response or
/// failure, or as cancelled if the send is dropped before either.
struct UpstreamTiming {
    resolver: ReservedResolver,
    started_at: Instant,
    recorded: bool,
}

impl UpstreamTiming {
    fn record(&mut self, outcome: ResponseOutcome) {
        if std::mem::replace(&mut self.recorded, true) {
            return;
        }
        crate::metrics::reserved_dns_upstream_request(
            self.resolver.as_str(),
            outcome,
            self.started_at.elapsed().as_secs_f64() * 1000.0,
        );
    }
}

impl Drop for UpstreamTiming {
    fn drop(&mut self) {
        self.record(ResponseOutcome::Cancelled);
    }
}

/// The gateway runtime for one connection, reporting when the task Hickory
/// spawns to serve it exits. That task owns the request queue, so a send after
/// the exit would fail with Busy, the error a saturated open connection also
/// returns.
///
/// This relies on Hickory 0.26's UDP, TCP and TLS exchanges spawning exactly
/// that one task through the provider's handle. The TCP and TLS idle-close
/// tests in `recovery_tests` guard it on upgrade. A send racing the exit can still meet
/// the closed queue; Hickory then backs off and drops that connection, as it
/// did for every idle close before.
#[derive(Clone)]
struct TrackedRuntime {
    runtime: GatewayRuntimeProvider,
    exited: Arc<AtomicBool>,
}

impl RuntimeProvider for TrackedRuntime {
    type Handle = TrackedHandle;
    type Timer = <GatewayRuntimeProvider as RuntimeProvider>::Timer;
    type Udp = <GatewayRuntimeProvider as RuntimeProvider>::Udp;
    type Tcp = <GatewayRuntimeProvider as RuntimeProvider>::Tcp;

    fn create_handle(&self) -> Self::Handle {
        TrackedHandle {
            handle: self.runtime.create_handle(),
            exited: self.exited.clone(),
        }
    }

    fn connect_tcp(
        &self,
        server_addr: SocketAddr,
        bind_addr: Option<SocketAddr>,
        timeout: Option<Duration>,
    ) -> Pin<Box<dyn Send + Future<Output = Result<Self::Tcp, io::Error>>>> {
        self.runtime.connect_tcp(server_addr, bind_addr, timeout)
    }

    fn bind_udp(
        &self,
        local_addr: SocketAddr,
        server_addr: SocketAddr,
    ) -> Pin<Box<dyn Send + Future<Output = Result<Self::Udp, io::Error>>>> {
        self.runtime.bind_udp(local_addr, server_addr)
    }
}

#[derive(Clone)]
struct TrackedHandle {
    handle: <GatewayRuntimeProvider as RuntimeProvider>::Handle,
    exited: Arc<AtomicBool>,
}

impl Spawn for TrackedHandle {
    fn spawn_bg(&mut self, future: impl Future<Output = ()> + Send + 'static) {
        let exited = DropGuard::new(self.exited.clone(), |exited| {
            exited.store(true, Ordering::Release);
        });
        self.handle.spawn_bg(async move {
            // Declared first, so it drops after the task and its queue.
            let _exited = exited;
            future.await;
        });
    }
}

fn record_busy(lookup_slots: &Semaphore) -> usize {
    let active = MAX_CONCURRENT_LOOKUPS - lookup_slots.available_permits();
    crate::metrics::reserved_dns_upstream_busy_lookup_in_flight(active);
    active
}

#[cfg(test)]
mod tests;
