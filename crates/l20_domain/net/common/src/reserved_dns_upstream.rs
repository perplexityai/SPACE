//! Plain-DNS servers that net-gateway can ask, in place of the public
//! DNS-over-TLS resolvers, for the questions guests send to the reserved
//! resolver addresses.
//!
//! Sandbox Manager reads the list from its configuration and net-gateway
//! receives it as launch arguments. Both parse it here, so an address one of
//! them accepts is never refused by the other.

use std::collections::BTreeSet;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr};
use std::str::FromStr;

/// Guest-visible peers route to the policy-aware DNS service on every port.
/// Keep the stable ECW projection order separate from upstream selection.
pub const GOOGLE_DNS: Ipv4Addr = Ipv4Addr::new(8, 8, 8, 8);
pub const CLOUDFLARE_DNS: Ipv4Addr = Ipv4Addr::new(1, 1, 1, 1);
pub const RESERVED_DNS_PEERS: [Ipv4Addr; 2] = [GOOGLE_DNS, CLOUDFLARE_DNS];

/// The port net-gateway dials on each server, over UDP with TCP fallback.
pub const RESERVED_DNS_UPSTREAM_PORT: u16 = 53;
/// More servers only lengthen the time a failed lookup takes to fail.
pub const MAX_RESERVED_DNS_UPSTREAMS: usize = 4;

/// An IPv4 address that net-gateway can dial on port 53.
///
/// The host drops gateway traffic to the platform hard-deny ranges, so an
/// address in one of them cannot answer. Link-local, loopback and the other
/// special ranges never name a resolver reached through the sandbox uplink.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ReservedDnsUpstreamAddr(Ipv4Addr);

impl ReservedDnsUpstreamAddr {
    pub fn new(ip: Ipv4Addr) -> Result<Self, ReservedDnsUpstreamError> {
        if ip.is_unspecified()
            || ip.is_broadcast()
            || ip.is_multicast()
            || ip.is_loopback()
            || ip.is_link_local()
        {
            return Err(ReservedDnsUpstreamError::SpecialAddress(ip));
        }
        if let Some(guardrail) = crate::platform_egress_hard_deny_for_ip(IpAddr::V4(ip)) {
            return Err(ReservedDnsUpstreamError::HardDenied {
                ip,
                guardrail_id: guardrail.id,
            });
        }
        Ok(Self(ip))
    }

    pub const fn ip(self) -> Ipv4Addr {
        self.0
    }
}

impl FromStr for ReservedDnsUpstreamAddr {
    type Err = ReservedDnsUpstreamError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let ip = value
            .parse::<Ipv4Addr>()
            .map_err(|_| ReservedDnsUpstreamError::NotIpv4(value.to_owned()))?;
        Self::new(ip)
    }
}

impl fmt::Display for ReservedDnsUpstreamAddr {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// One to [`MAX_RESERVED_DNS_UPSTREAMS`] distinct servers, in the order the
/// operator gave them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReservedDnsUpstreams(Vec<ReservedDnsUpstreamAddr>);

impl ReservedDnsUpstreams {
    pub fn new(servers: Vec<ReservedDnsUpstreamAddr>) -> Result<Self, ReservedDnsUpstreamError> {
        if servers.is_empty() {
            return Err(ReservedDnsUpstreamError::Empty);
        }
        if servers.len() > MAX_RESERVED_DNS_UPSTREAMS {
            return Err(ReservedDnsUpstreamError::TooMany(servers.len()));
        }
        let mut seen = BTreeSet::new();
        if let Some(duplicate) = servers.iter().find(|server| !seen.insert(**server)) {
            return Err(ReservedDnsUpstreamError::Duplicate(*duplicate));
        }
        Ok(Self(servers))
    }

    pub fn servers(&self) -> &[ReservedDnsUpstreamAddr] {
        &self.0
    }
}

/// A comma-separated list, such as `10.0.0.2,10.0.1.2`.
impl FromStr for ReservedDnsUpstreams {
    type Err = ReservedDnsUpstreamError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let servers = value
            .split(',')
            .map(|server| server.trim().parse())
            .collect::<Result<Vec<_>, _>>()?;
        Self::new(servers)
    }
}

impl fmt::Display for ReservedDnsUpstreams {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, server) in self.0.iter().enumerate() {
            if index > 0 {
                formatter.write_str(",")?;
            }
            server.fmt(formatter)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ReservedDnsUpstreamError {
    #[error("reserved DNS upstream '{0}' is not an IPv4 address")]
    NotIpv4(String),
    #[error(
        "reserved DNS upstream {0} is unspecified, broadcast, multicast, loopback or link-local"
    )]
    SpecialAddress(Ipv4Addr),
    #[error("reserved DNS upstream {ip} is in the platform hard-deny range '{guardrail_id}'")]
    HardDenied {
        ip: Ipv4Addr,
        guardrail_id: &'static str,
    },
    #[error("reserved DNS upstream list is empty")]
    Empty,
    #[error(
        "reserved DNS upstream list has {0} servers; the maximum is {MAX_RESERVED_DNS_UPSTREAMS}"
    )]
    TooMany(usize),
    #[error("reserved DNS upstream {0} is listed more than once")]
    Duplicate(ReservedDnsUpstreamAddr),
}

#[cfg(test)]
mod tests;
