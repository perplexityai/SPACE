//! IPv4 and IPv6 networks in CIDR notation.
//!
//! `IpCidr` holds a network address with its host bits cleared and a prefix
//! length. IPv4-mapped IPv6 input normalizes to the IPv4 network. It answers
//! whether an address is inside the network and which networks remain after
//! removing another one.

#[cfg(feature = "serde")]
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::str::FromStr;

#[derive(Debug, thiserror::Error)]
pub enum IpCidrParseError {
    #[error("cidr '{0}' must be a valid IPv4 or IPv6 CIDR")]
    InvalidCidr(String),
    #[error("cidr '{cidr}' has invalid prefix length {prefix_len}")]
    InvalidPrefixLength { cidr: String, prefix_len: u8 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IpCidr {
    network: IpAddr,
    prefix_len: u8,
}

impl IpCidr {
    /// True for genuinely-IPv6 networks. IPv4-mapped IPv6 CIDRs normalize to
    /// IPv4 at parse time, so they never report as IPv6 here.
    pub const fn is_ipv6(self) -> bool {
        matches!(self.network, IpAddr::V6(_))
    }

    pub fn contains(self, ip: IpAddr) -> bool {
        match (normalize_ip(self.network), normalize_ip(ip)) {
            (IpAddr::V4(network), IpAddr::V4(ip)) if self.prefix_len <= 32 => {
                ipv4_cidr_contains(ip, network, self.prefix_len)
            }
            (IpAddr::V6(network), IpAddr::V6(ip)) if self.prefix_len <= 128 => {
                ipv6_cidr_contains(ip, network, self.prefix_len)
            }
            _ => false,
        }
    }

    /// The addresses of this network outside `excluded`, as CIDRs. An
    /// `excluded` that covers this network leaves nothing, and one that does
    /// not overlap it leaves it whole. IPv6 parts inside the IPv4-mapped range
    /// (`::ffff:0:0/96`) are left out: an IPv6 network matches no address
    /// there, but their text form parses as an IPv4 network, so they would
    /// change meaning when written as text and parsed back.
    pub fn without(self, excluded: Self) -> Vec<Self> {
        if excluded.prefix_len <= self.prefix_len && excluded.contains(self.network) {
            return Vec::new();
        }
        if !self.contains(excluded.network) {
            return vec![self];
        }
        let mut remaining = Vec::new();
        let mut current = self;
        while current.prefix_len < excluded.prefix_len {
            let (lower, upper) = current.halves();
            if lower.contains(excluded.network) {
                remaining.push(upper);
                current = lower;
            } else {
                remaining.push(lower);
                current = upper;
            }
        }
        remaining.retain(|cidr| {
            !matches!(cidr.network, IpAddr::V6(network) if network.to_ipv4_mapped().is_some())
        });
        remaining
    }

    fn halves(self) -> (Self, Self) {
        let prefix_len = self.prefix_len + 1;
        let upper = match self.network {
            IpAddr::V4(network) => IpAddr::V4(Ipv4Addr::from(
                u32::from(network) | (1 << (32 - prefix_len)),
            )),
            IpAddr::V6(network) => IpAddr::V6(Ipv6Addr::from(
                u128::from(network) | (1 << (128 - prefix_len)),
            )),
        };
        (
            Self {
                network: self.network,
                prefix_len,
            },
            Self {
                network: upper,
                prefix_len,
            },
        )
    }
}

impl FromStr for IpCidr {
    type Err = IpCidrParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let Some((ip, prefix)) = value.split_once('/') else {
            return Err(IpCidrParseError::InvalidCidr(value.to_string()));
        };
        let mut ip = ip
            .parse::<IpAddr>()
            .map_err(|_| IpCidrParseError::InvalidCidr(value.to_string()))?;
        let mut prefix_len = prefix
            .parse::<u8>()
            .map_err(|_| IpCidrParseError::InvalidCidr(value.to_string()))?;
        if let IpAddr::V6(ipv6) = ip
            && let Some(ipv4) = ipv6.to_ipv4_mapped()
        {
            if prefix_len < 96 {
                return Err(IpCidrParseError::InvalidPrefixLength {
                    cidr: value.to_string(),
                    prefix_len,
                });
            }
            ip = IpAddr::V4(ipv4);
            prefix_len -= 96;
        }
        let max = match ip {
            IpAddr::V4(_) => 32,
            IpAddr::V6(_) => 128,
        };
        if prefix_len > max {
            return Err(IpCidrParseError::InvalidPrefixLength {
                cidr: value.to_string(),
                prefix_len,
            });
        }
        let network = match ip {
            IpAddr::V4(ip) => {
                let mask = if prefix_len == 0 {
                    0
                } else {
                    u32::MAX << (32 - prefix_len)
                };
                IpAddr::V4(Ipv4Addr::from(u32::from(ip) & mask))
            }
            IpAddr::V6(ip) => {
                let mask = if prefix_len == 0 {
                    0
                } else {
                    u128::MAX << (128 - prefix_len)
                };
                IpAddr::V6(Ipv6Addr::from(u128::from(ip) & mask))
            }
        };
        Ok(Self {
            network,
            prefix_len,
        })
    }
}

impl fmt::Display for IpCidr {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}/{}", self.network, self.prefix_len)
    }
}

#[cfg(feature = "serde")]
impl Serialize for IpCidr {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

#[cfg(feature = "serde")]
impl<'de> Deserialize<'de> for IpCidr {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        String::deserialize(deserializer)?
            .parse()
            .map_err(de::Error::custom)
    }
}

/// Returns the IPv4 address inside an IPv4-mapped IPv6 address
/// (`::ffff:a.b.c.d`), and any other address unchanged, so an IPv4-compatible
/// address (`::a.b.c.d`) stays IPv6. This is [`IpAddr::to_canonical`] for
/// every input.
pub fn normalize_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(ip) => ip
            .to_ipv4_mapped()
            .map(IpAddr::V4)
            .unwrap_or(IpAddr::V6(ip)),
        IpAddr::V4(_) => ip,
    }
}

/// True when `ip` and `network` agree in their first `prefix_len` bits. Both
/// are masked, so `network` may have host bits set. `prefix_len` must be at
/// most 32: only a `debug_assert!` checks it, so where debug assertions are
/// off a larger value is not rejected and the result is meaningless.
pub fn ipv4_cidr_contains(ip: Ipv4Addr, network: Ipv4Addr, prefix_len: u8) -> bool {
    debug_assert!(prefix_len <= 32);
    let mask = if prefix_len == 0 {
        0
    } else {
        u32::MAX << (32 - prefix_len)
    };
    (u32::from(ip) & mask) == (u32::from(network) & mask)
}

fn ipv6_cidr_contains(ip: Ipv6Addr, network: Ipv6Addr, prefix_len: u8) -> bool {
    debug_assert!(prefix_len <= 128);
    let mask = if prefix_len == 0 {
        0
    } else {
        u128::MAX << (128 - prefix_len)
    };
    (u128::from(ip) & mask) == (u128::from(network) & mask)
}

#[cfg(test)]
mod tests;
