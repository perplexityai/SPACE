//! The optional HTTP proxy that carries net-gateway's public TCP egress.
//!
//! The gateway takes its policy decision on the guest's real destination
//! first. Only an admitted flow to a public address then goes through the
//! proxy, as `CONNECT <ip>:<port>` for the admitted address. The proxy gets an
//! IP literal and never a name: a name that the guest controls (SNI, `Host`,
//! or a DNS answer that the proxy resolves again) could make the proxy reach a
//! target that the policy did not check.
//!
//! The configured value may be an IPv4 literal or a hostname with a non-zero
//! port. Hostnames are resolved through the node's own resolver (not the
//! guest's DNS path) at startup before the gateway accepts traffic, and are
//! re-resolved on a short fixed refresh interval (because the OS resolver API
//! does not expose DNS record TTLs) or when connecting to the proxy fails.
//! Platform guardrails are checked on every configured or resolved IPv4
//! address.

use std::fmt;
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::pin::Pin;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use arc_swap::ArcSwap;
use tokio::sync::Mutex;
use tokio::time::Instant;

pub use pplx_space_net_gateway_client::UPSTREAM_PROXY_ENV;

const DNS_PORT: u16 = 53;
/// OS `getaddrinfo` does not return DNS record TTLs, so hostname proxies
/// re-resolve on this fixed interval.
pub(crate) const HOSTNAME_REFRESH_INTERVAL: Duration = Duration::from_secs(30);
/// Backoff after a failed periodic refresh while keeping the last known good
/// addresses, so a brief DNS outage does not stall every flow.
const FAILED_REFRESH_RETRY_INTERVAL: Duration = Duration::from_secs(5);
/// Upper bound on one node-resolver lookup for the upstream proxy hostname.
const RESOLVE_TIMEOUT: Duration = Duration::from_secs(5);

type ResolveFuture = Pin<Box<dyn Future<Output = io::Result<Vec<IpAddr>>> + Send>>;
type ResolverFn = Arc<dyn Fn(&str, u16) -> ResolveFuture + Send + Sync>;

/// A validated `http://<IPv4>:<port>` or `http://<hostname>:<port>` upstream
/// proxy configuration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UpstreamProxy {
    host: ProxyHost,
    port: u16,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum ProxyHost {
    Ipv4(Ipv4Addr),
    Hostname(String),
}

impl fmt::Display for UpstreamProxy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.host {
            ProxyHost::Ipv4(ip) => write!(f, "{ip}:{}", self.port),
            ProxyHost::Hostname(host) => write!(f, "{host}:{}", self.port),
        }
    }
}

/// Why a configured upstream proxy value is invalid.
///
/// The messages never include the value: a rejected value can contain
/// credentials, and startup errors go to logs.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum UpstreamProxyError {
    #[error("the value is not valid Unicode")]
    NotUnicode,
    #[error("the value must start with http://")]
    Scheme,
    #[error("the value must not contain credentials")]
    Credentials,
    #[error("the value must not contain a path, a query or a fragment")]
    Path,
    #[error("the value must name an IPv4 address or hostname and a non-zero port")]
    Address,
    #[error("the address cannot be an upstream proxy address")]
    ReservedAddress,
}

/// Why resolving a configured upstream proxy hostname failed.
#[derive(Debug, thiserror::Error)]
pub enum UpstreamProxyResolveError {
    #[error("failed to resolve {UPSTREAM_PROXY_ENV}: {0}")]
    Lookup(#[source] io::Error),
    #[error("resolving {UPSTREAM_PROXY_ENV} timed out")]
    TimedOut,
    #[error("{UPSTREAM_PROXY_ENV} did not resolve to any IPv4 address")]
    NoIpv4Addresses,
    #[error("{UPSTREAM_PROXY_ENV} resolved to an address that cannot be an upstream proxy address")]
    ReservedAddress,
}

/// A resolved upstream proxy shared between the TCP and UDP proxies.
///
/// Cloning shares the same resolved address set and refresh state, so a
/// refresh driven by one flow immediately updates routing and bypass checks
/// for both TCP and UDP.
#[derive(Clone, Debug)]
pub struct ResolvedUpstreamProxy {
    kind: ResolvedKind,
}

#[derive(Clone, Debug)]
enum ResolvedKind {
    Static(SocketAddrV4),
    Dynamic(Arc<DynamicUpstreamProxy>),
}

struct DynamicUpstreamProxy {
    configured: UpstreamProxy,
    host: String,
    port: u16,
    snapshot: ArcSwap<ResolvedSnapshot>,
    next_index: AtomicUsize,
    stale: AtomicBool,
    refresh_lock: Mutex<()>,
    attempt_seq: AtomicU64,
    resolver: ResolverFn,
    refresh_interval: Duration,
    failed_refresh_retry: Duration,
    resolve_timeout: Duration,
    #[cfg(test)]
    allow_reserved_ips: bool,
}

impl fmt::Debug for DynamicUpstreamProxy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynamicUpstreamProxy")
            .field("configured", &self.configured)
            .field("addresses", &self.snapshot.load().addresses)
            .finish()
    }
}

struct ResolvedSnapshot {
    addresses: Vec<SocketAddrV4>,
    refresh_at: Instant,
}

/// How the gateway dials one admitted TCP destination.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Route {
    Direct,
    Proxy(ProxyDialPlan),
    /// The destination is one of the proxy's own addresses. The proxy is the
    /// gateway's own egress path and the guest must not use it directly.
    ProxyAddress,
}

/// Ordered candidate proxy endpoints for one TCP dial attempt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ProxyDialPlan {
    pub(crate) addresses: Vec<SocketAddrV4>,
    pub(crate) attempt_seq: u64,
    pub(crate) is_dynamic: bool,
}

impl UpstreamProxy {
    /// Returns the configured IPv4 socket address when configured as an IPv4
    /// literal, or `None` when configured as a hostname.
    #[must_use]
    pub const fn ipv4_address(&self) -> Option<SocketAddrV4> {
        match self.host {
            ProxyHost::Ipv4(ip) => Some(SocketAddrV4::new(ip, self.port)),
            ProxyHost::Hostname(_) => None,
        }
    }

    #[must_use]
    pub fn hostname(&self) -> Option<&str> {
        match &self.host {
            ProxyHost::Ipv4(_) => None,
            ProxyHost::Hostname(host) => Some(host.as_str()),
        }
    }

    #[must_use]
    pub const fn port(&self) -> u16 {
        self.port
    }

    /// Reads [`UPSTREAM_PROXY_ENV`]. Unset or blank means no proxy, the same
    /// as Sandbox Manager, which does not pass a blank value. Any other value
    /// must be valid, so that a wrong value stops the gateway and does not
    /// silently dial direct.
    pub fn from_environment(
        source: &dyn pplx_space_env_vars::Environment,
    ) -> Result<Option<Self>, UpstreamProxyError> {
        match source.var(UPSTREAM_PROXY_ENV) {
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(std::env::VarError::NotUnicode(_)) => Err(UpstreamProxyError::NotUnicode),
            Ok(value) if value.trim().is_empty() => Ok(None),
            Ok(value) => value.parse().map(Some),
        }
    }

    pub fn from_process_environment() -> Result<Option<Self>, UpstreamProxyError> {
        Self::from_environment(&pplx_space_env_vars::ProcessEnvironment)
    }

    /// Resolves this upstream proxy configuration through the node's own
    /// resolver. IPv4 literals resolve immediately without any DNS lookup.
    /// Hostnames must yield at least one IPv4 address, and every resolved IPv4
    /// address must pass the reserved-address guardrail.
    pub async fn resolve(self) -> Result<ResolvedUpstreamProxy, UpstreamProxyResolveError> {
        self.resolve_with(
            node_resolver(),
            HOSTNAME_REFRESH_INTERVAL,
            FAILED_REFRESH_RETRY_INTERVAL,
            RESOLVE_TIMEOUT,
            false,
        )
        .await
    }

    async fn resolve_with(
        self,
        resolver: ResolverFn,
        refresh_interval: Duration,
        failed_refresh_retry: Duration,
        resolve_timeout: Duration,
        allow_reserved_ips: bool,
    ) -> Result<ResolvedUpstreamProxy, UpstreamProxyResolveError> {
        match &self.host {
            ProxyHost::Ipv4(ip) => Ok(ResolvedUpstreamProxy {
                kind: ResolvedKind::Static(SocketAddrV4::new(*ip, self.port)),
            }),
            ProxyHost::Hostname(host) => {
                let host = host.clone();
                let port = self.port;
                let addresses = resolve_ipv4_addresses(
                    &resolver,
                    &host,
                    port,
                    resolve_timeout,
                    allow_reserved_ips,
                )
                .await?;
                let snapshot = ResolvedSnapshot {
                    addresses,
                    refresh_at: Instant::now() + refresh_interval,
                };
                Ok(ResolvedUpstreamProxy {
                    kind: ResolvedKind::Dynamic(Arc::new(DynamicUpstreamProxy {
                        configured: self,
                        host,
                        port,
                        snapshot: ArcSwap::from_pointee(snapshot),
                        next_index: AtomicUsize::new(0),
                        stale: AtomicBool::new(false),
                        refresh_lock: Mutex::new(()),
                        attempt_seq: AtomicU64::new(0),
                        resolver,
                        refresh_interval,
                        failed_refresh_retry,
                        resolve_timeout,
                        #[cfg(test)]
                        allow_reserved_ips,
                    })),
                })
            }
        }
    }
}

impl ResolvedUpstreamProxy {
    /// A static proxy at an address that [`FromStr`] refuses, such as loopback,
    /// so that tests can run a local proxy.
    #[cfg(test)]
    pub(crate) const fn for_test(address: SocketAddrV4) -> Self {
        Self {
            kind: ResolvedKind::Static(address),
        }
    }

    /// A hostname proxy backed by a test resolver that may return loopback
    /// addresses so tests can exercise failover, TTL refresh, and bypass rules
    /// against local listeners or fake connectors.
    #[cfg(test)]
    pub(crate) async fn for_test_hostname(
        value: &str,
        resolver: ResolverFn,
        refresh_interval: Duration,
        failed_refresh_retry: Duration,
        resolve_timeout: Duration,
        allow_reserved_ips: bool,
    ) -> Result<Self, UpstreamProxyResolveError> {
        let parsed: UpstreamProxy = value.parse().expect("valid test upstream proxy");
        parsed
            .resolve_with(
                resolver,
                refresh_interval,
                failed_refresh_retry,
                resolve_timeout,
                allow_reserved_ips,
            )
            .await
    }

    /// The configured target string (`<ip>:<port>` or `<hostname>:<port>`) for
    /// logging.
    #[must_use]
    pub fn configured_target(&self) -> String {
        match &self.kind {
            ResolvedKind::Static(addr) => addr.to_string(),
            ResolvedKind::Dynamic(dynamic) => dynamic.configured.to_string(),
        }
    }

    /// The currently active resolved IPv4 socket addresses.
    #[must_use]
    pub fn addresses(&self) -> Vec<SocketAddrV4> {
        match &self.kind {
            ResolvedKind::Static(addr) => vec![*addr],
            ResolvedKind::Dynamic(dynamic) => dynamic.snapshot.load().addresses.clone(),
        }
    }

    /// Re-resolves a hostname proxy when its refresh interval has elapsed or a
    /// prior dial marked it stale. Coalesces concurrent refreshes and keeps
    /// the last known good addresses if resolution fails.
    pub(crate) async fn refresh_if_stale(&self) {
        let ResolvedKind::Dynamic(dynamic) = &self.kind else {
            return;
        };
        if !dynamic.is_stale() {
            return;
        }
        let _guard = dynamic.refresh_lock.lock().await;
        if !dynamic.is_stale() {
            return;
        }
        dynamic.resolve_and_update(dynamic.resolve_timeout).await;
    }

    /// Re-resolves a hostname proxy immediately after connecting to all cached
    /// addresses failed. Concurrent failures against the same snapshot
    /// coalesce into a single lookup via `failed_seq`.
    pub(crate) async fn refresh_after_connect_failure(&self, failed_seq: u64, budget: Duration) {
        let ResolvedKind::Dynamic(dynamic) = &self.kind else {
            return;
        };
        if budget.is_zero() {
            dynamic.stale.store(true, Ordering::Release);
            return;
        }
        let _guard = dynamic.refresh_lock.lock().await;
        if dynamic.attempt_seq.load(Ordering::Acquire) != failed_seq {
            return;
        }
        dynamic
            .resolve_and_update(budget.min(dynamic.resolve_timeout))
            .await;
    }

    /// Marks the cached resolution stale so the next flow refreshes
    /// immediately.
    pub(crate) fn mark_stale(&self) {
        if let ResolvedKind::Dynamic(dynamic) = &self.kind {
            dynamic.stale.store(true, Ordering::Release);
        }
    }

    /// Only a globally routable IPv4 destination goes through the proxy. Every
    /// other destination stays direct, as without a proxy: private and shared
    /// address space, benchmarking, documentation and reserved ranges, and
    /// link-local (the guest's own address and the platform guardrails) are
    /// not on the internet, and a remote proxy cannot reach the node's own
    /// networks. The guest firewall and the policy already limit which of
    /// these destinations reach the gateway, and this routing does not change
    /// that. IPv6 also stays direct: the gateway listens and dials on IPv4
    /// only, so an IPv6 destination fails as it does without a proxy.
    ///
    /// Every currently resolved IPv4 address of the proxy is refused on every
    /// port so the guest cannot connect directly to the proxy and bypass
    /// policy.
    pub(crate) fn route(proxy: Option<&Self>, dst: SocketAddr) -> Route {
        let Some(proxy) = proxy else {
            return Route::Direct;
        };
        match &proxy.kind {
            ResolvedKind::Static(addr) => match dst.ip().to_canonical() {
                IpAddr::V4(ip) if ip == *addr.ip() => Route::ProxyAddress,
                IpAddr::V4(ip) if globally_routable(ip) => Route::Proxy(ProxyDialPlan {
                    addresses: vec![*addr],
                    attempt_seq: 0,
                    is_dynamic: false,
                }),
                IpAddr::V4(_) | IpAddr::V6(_) => Route::Direct,
            },
            ResolvedKind::Dynamic(dynamic) => {
                let snap = dynamic.snapshot.load();
                let attempt_seq = dynamic.attempt_seq.load(Ordering::Acquire);
                match dst.ip().to_canonical() {
                    IpAddr::V4(ip) if snap.addresses.iter().any(|addr| *addr.ip() == ip) => {
                        Route::ProxyAddress
                    }
                    IpAddr::V4(ip) if globally_routable(ip) => {
                        let len = snap.addresses.len();
                        let start = if len > 1 {
                            dynamic.next_index.fetch_add(1, Ordering::Relaxed) % len
                        } else {
                            0
                        };
                        let mut addresses = snap.addresses.clone();
                        addresses.rotate_left(start);
                        Route::Proxy(ProxyDialPlan {
                            addresses,
                            attempt_seq,
                            is_dynamic: true,
                        })
                    }
                    IpAddr::V4(_) | IpAddr::V6(_) => Route::Direct,
                }
            }
        }
    }

    /// Synchronous UDP refusal check against the current resolved address set.
    ///
    /// UDP cannot go through an HTTP `CONNECT` proxy, so with a proxy set the
    /// gateway refuses UDP to a globally routable address and does not send it
    /// direct. UDP DNS on port 53 stays direct, and so does UDP to any other
    /// address, as TCP does, except that every resolved proxy address is
    /// refused on every port including port 53. TCP to port 53 is not DNS for
    /// this rule: it goes through the proxy as other TCP does.
    pub(crate) fn refuses_udp(proxy: Option<&Self>, dst: SocketAddr) -> bool {
        match Self::route(proxy, dst) {
            Route::Direct => false,
            Route::ProxyAddress => true,
            Route::Proxy(_) => dst.port() != DNS_PORT,
        }
    }

    /// Like [`Self::refuses_udp`], refreshing a stale hostname proxy first
    /// when the decision could depend on the proxy's current IP set (non-global
    /// destinations and UDP port 53). Globally routable non-DNS UDP is refused
    /// immediately without waiting on DNS.
    pub(crate) async fn refuses_udp_async(&self, dst: SocketAddr) -> bool {
        let needs_ip_check = match dst.ip().to_canonical() {
            IpAddr::V4(ip) => !globally_routable(ip) || dst.port() == DNS_PORT,
            IpAddr::V6(_) => false,
        };
        if needs_ip_check {
            self.refresh_if_stale().await;
        }
        Self::refuses_udp(Some(self), dst)
    }
}

impl DynamicUpstreamProxy {
    fn is_stale(&self) -> bool {
        self.stale.load(Ordering::Acquire) || Instant::now() >= self.snapshot.load().refresh_at
    }

    async fn resolve_and_update(&self, timeout: Duration) {
        #[cfg(test)]
        let allow_reserved = self.allow_reserved_ips;
        #[cfg(not(test))]
        let allow_reserved = false;

        let result = resolve_ipv4_addresses(
            &self.resolver,
            &self.host,
            self.port,
            timeout,
            allow_reserved,
        )
        .await;
        self.attempt_seq.fetch_add(1, Ordering::Release);
        self.stale.store(false, Ordering::Release);
        let now = Instant::now();
        match result {
            Ok(addresses) => {
                let previous = self.snapshot.load();
                if previous.addresses != addresses {
                    tracing::info!(
                        upstream_proxy = %self.configured,
                        previous_addresses = ?previous.addresses,
                        resolved_addresses = ?addresses,
                        "updated resolved upstream proxy addresses"
                    );
                }
                self.snapshot.store(Arc::new(ResolvedSnapshot {
                    addresses,
                    refresh_at: now + self.refresh_interval,
                }));
            }
            Err(error) => {
                let previous = self.snapshot.load();
                tracing::warn!(
                    upstream_proxy = %self.configured,
                    %error,
                    kept_addresses = ?previous.addresses,
                    "failed to refresh upstream proxy addresses; keeping last known good addresses"
                );
                self.snapshot.store(Arc::new(ResolvedSnapshot {
                    addresses: previous.addresses.clone(),
                    refresh_at: now + self.failed_refresh_retry,
                }));
            }
        }
    }
}

fn node_resolver() -> ResolverFn {
    Arc::new(|host, port| {
        let host = host.to_owned();
        Box::pin(async move {
            let addrs = tokio::net::lookup_host((host.as_str(), port)).await?;
            Ok(addrs.map(|addr| addr.ip()).collect())
        })
    })
}

async fn resolve_ipv4_addresses(
    resolver: &ResolverFn,
    host: &str,
    port: u16,
    timeout: Duration,
    allow_reserved_ips: bool,
) -> Result<Vec<SocketAddrV4>, UpstreamProxyResolveError> {
    let resolved = tokio::time::timeout(timeout, resolver(host, port))
        .await
        .map_err(|_| UpstreamProxyResolveError::TimedOut)?
        .map_err(UpstreamProxyResolveError::Lookup)?;
    let mut addresses = Vec::new();
    for ip in resolved {
        let IpAddr::V4(v4) = ip.to_canonical() else {
            continue;
        };
        if !allow_reserved_ips && reserved_proxy_ip(v4) {
            return Err(UpstreamProxyResolveError::ReservedAddress);
        }
        let addr = SocketAddrV4::new(v4, port);
        if !addresses.contains(&addr) {
            addresses.push(addr);
        }
    }
    if addresses.is_empty() {
        return Err(UpstreamProxyResolveError::NoIpv4Addresses);
    }
    Ok(addresses)
}

impl FromStr for UpstreamProxy {
    type Err = UpstreamProxyError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        const SCHEME: &str = "http://";
        let rest = value
            .split_at_checked(SCHEME.len())
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case(SCHEME))
            .map(|(_, rest)| rest)
            .ok_or(UpstreamProxyError::Scheme)?;
        let (authority, suffix) = rest
            .find(['/', '?', '#'])
            .map_or((rest, ""), |end| rest.split_at(end));
        // Credentials come before the path check so that a value with both is
        // reported for the credentials, which is the more important problem.
        if authority.contains('@') {
            return Err(UpstreamProxyError::Credentials);
        }
        if !matches!(suffix, "" | "/") {
            return Err(UpstreamProxyError::Path);
        }
        let (host, port_str) = authority
            .rsplit_once(':')
            .ok_or(UpstreamProxyError::Address)?;
        if host.is_empty()
            || host.contains([':', '[', ']'])
            || port_str.is_empty()
            || !port_str.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err(UpstreamProxyError::Address);
        }
        let port = port_str
            .parse::<u16>()
            .ok()
            .filter(|&port| port != 0)
            .ok_or(UpstreamProxyError::Address)?;
        if let Ok(ip) = host.parse::<Ipv4Addr>() {
            if reserved_proxy_ip(ip) {
                return Err(UpstreamProxyError::ReservedAddress);
            }
            return Ok(Self {
                host: ProxyHost::Ipv4(ip),
                port,
            });
        }
        if !is_valid_hostname(host) {
            return Err(UpstreamProxyError::Address);
        }
        Ok(Self {
            host: ProxyHost::Hostname(host.to_ascii_lowercase()),
            port,
        })
    }
}

/// Validates an ASCII DNS hostname with an optional single trailing dot.
/// Rejects names whose final label is all ASCII digits so non-canonical numeric
/// IPv4 forms (such as `127.1`, `0177.0.0.1`, `2130706433` or `10.0.0.256`) are
/// rejected at parse time rather than interpreted by `getaddrinfo`.
fn is_valid_hostname(host: &str) -> bool {
    let trimmed = host.strip_suffix('.').unwrap_or(host);
    if trimmed.is_empty() || trimmed.len() > 253 {
        return false;
    }
    let mut last_label = "";
    for label in trimmed.split('.') {
        if label.is_empty() || label.len() > 63 {
            return false;
        }
        let bytes = label.as_bytes();
        if !bytes.first().is_some_and(u8::is_ascii_alphanumeric)
            || !bytes.last().is_some_and(u8::is_ascii_alphanumeric)
        {
            return false;
        }
        if !bytes
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'-')
        {
            return false;
        }
        last_label = label;
    }
    !last_label.bytes().all(|byte| byte.is_ascii_digit())
}

/// The addresses that are on the internet: the IANA special-purpose ranges
/// out, as in the unstable `Ipv4Addr::is_global`, and multicast out too,
/// because TCP cannot use it. The registry also marks the 6a44 relay
/// anycast address 192.88.99.2 as not globally reachable.
fn globally_routable(ip: Ipv4Addr) -> bool {
    let [a, b, c, d] = ip.octets();
    let relay_anycast = ip == Ipv4Addr::new(192, 88, 99, 2);
    let shared = a == 100 && (b & 0b1100_0000) == 64;
    let protocol_assignments = a == 192 && b == 0 && c == 0 && d != 9 && d != 10;
    let benchmarking = a == 198 && (b & 0xfe) == 18;
    let reserved = a >= 240;
    !(a == 0
        || ip.is_private()
        || shared
        || ip.is_loopback()
        || ip.is_link_local()
        || protocol_assignments
        || relay_anycast
        || ip.is_documentation()
        || benchmarking
        || ip.is_multicast()
        || reserved)
}

/// Addresses that the gateway cannot use as a proxy. The platform hard-deny
/// ranges are blocked for the gateway's egress on the host, and link-local
/// also holds the guest's own address.
fn reserved_proxy_ip(ip: Ipv4Addr) -> bool {
    ip.is_unspecified()
        || ip.is_broadcast()
        || ip.is_multicast()
        || ip.is_loopback()
        || ip.is_link_local()
        || pplx_space_net_common::is_platform_egress_hard_denied_ip(IpAddr::V4(ip))
}

#[cfg(test)]
mod tests;
