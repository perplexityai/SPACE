//! The optional HTTP proxy that carries net-gateway's public TCP egress.
//!
//! The gateway takes its policy decision on the guest's real destination
//! first. Only an admitted flow to a public address then goes through the
//! proxy, as `CONNECT <ip>:<port>` for the admitted address. The proxy gets an
//! IP literal and never a name: a name that the guest controls (SNI, `Host`,
//! or a DNS answer that the proxy resolves again) could make the proxy reach a
//! target that the policy did not check.
//!
//! The value is an IPv4 literal because the gateway runs inside the sandbox
//! network namespace (where it must not resolve a name through the guest's DNS
//! path and a host loopback stub resolver is unreachable), and because the
//! platform guardrails can then be checked on the configured address at
//! startup.

use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::str::FromStr;

pub use pplx_space_net_gateway_client::UPSTREAM_PROXY_ENV;

use crate::reserved_dns::ReservedResolver;

const DNS_PORT: u16 = 53;

/// A validated `http://<IPv4>:<port>` upstream proxy address.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UpstreamProxy {
    address: SocketAddrV4,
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
    #[error(
        "the value must name an IPv4 literal and a non-zero port (hostnames are not supported)"
    )]
    Address,
    #[error("the address cannot be an upstream proxy address")]
    ReservedAddress,
    #[error(
        "the address is a reserved DNS resolver address and cannot be an upstream proxy address"
    )]
    ReservedDnsResolver,
}

/// How the gateway dials one admitted TCP destination.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Route {
    Direct,
    Proxy(SocketAddrV4),
    /// The destination is the proxy itself. The proxy is the gateway's own
    /// egress path and the guest must not use it directly.
    ProxyAddress,
}

impl UpstreamProxy {
    /// A proxy at an address that [`FromStr`] refuses, such as loopback, so
    /// that tests can run a local proxy.
    #[cfg(test)]
    pub(crate) const fn for_test(address: SocketAddrV4) -> Self {
        Self { address }
    }

    #[must_use]
    pub const fn address(self) -> SocketAddrV4 {
        self.address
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

    /// Only a globally routable IPv4 destination goes through the proxy. Every
    /// other destination stays direct, as without a proxy: private and shared
    /// address space, benchmarking, documentation and reserved ranges, and
    /// link-local (the guest's own address and the platform guardrails) are
    /// not on the internet, and a remote proxy cannot reach the node's own
    /// networks. The guest firewall and the policy already limit which of
    /// these destinations reach the gateway, and this routing does not change
    /// that. IPv6 also stays direct: the gateway listens and dials on IPv4
    /// only, so an IPv6 destination fails as it does without a proxy.
    pub(crate) fn route(proxy: Option<Self>, dst: SocketAddr) -> Route {
        let Some(proxy) = proxy else {
            return Route::Direct;
        };
        match dst.ip().to_canonical() {
            IpAddr::V4(ip) if ip == *proxy.address.ip() => Route::ProxyAddress,
            IpAddr::V4(ip) if globally_routable(ip) => Route::Proxy(proxy.address),
            IpAddr::V4(_) | IpAddr::V6(_) => Route::Direct,
        }
    }

    /// UDP cannot go through an HTTP `CONNECT` proxy, so with a proxy set the
    /// gateway refuses UDP to a globally routable address and does not send it
    /// direct. UDP DNS on port 53 stays direct, and so does UDP to any other
    /// address, as TCP does. TCP to port 53 is not DNS for this rule: it goes
    /// through the proxy as other TCP does.
    pub(crate) fn refuses_udp(proxy: Option<Self>, dst: SocketAddr) -> bool {
        match Self::route(proxy, dst) {
            Route::Direct => false,
            Route::ProxyAddress => true,
            Route::Proxy(_) => dst.port() != DNS_PORT,
        }
    }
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
        let address = authority
            .parse::<SocketAddrV4>()
            .ok()
            .filter(|address| address.port() != 0)
            .ok_or(UpstreamProxyError::Address)?;
        if reserved_proxy_ip(*address.ip()) {
            return Err(UpstreamProxyError::ReservedAddress);
        }
        // Guest flows to a reserved resolver take the reserved DNS path, but
        // every guest flow to the proxy address is refused, so the two rules
        // would disagree on one address.
        if ReservedResolver::from_ip(IpAddr::V4(*address.ip())).is_some() {
            return Err(UpstreamProxyError::ReservedDnsResolver);
        }
        Ok(Self { address })
    }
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
