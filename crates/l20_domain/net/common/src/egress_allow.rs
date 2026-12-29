//! `egress.allow` entries: a destination, optionally limited to ports.
//!
//! An entry without ports admits every port, as allows always have. An entry
//! with ports admits only those, so a caller that asks for `host:443` gets
//! exactly that. A domain entry with ports still counts as a domain allow for
//! DNS: reserved DNS answers for it and attributes addresses to it, and TCP
//! admission checks the port against the TLS SNI or HTTP Host it binds.
//!
//! JSON writes ports as one string, like an EC2 security group:
//! `{"domain": "git.example.test", "ports": "443,8443,60000-65535"}`.

use std::fmt;
use std::str::FromStr;

#[cfg(feature = "serde")]
use serde::{Deserialize, Deserializer, Serialize, Serializer, de, ser::SerializeMap};

#[cfg(feature = "serde")]
use crate::{DomainName, IpCidr, WildcardDomainName};
use crate::{EgressDefaultAction, EgressDestinationV1, NetworkPolicyValidationError, proto};

/// The most ranges one allow entry lists after merging.
pub const MAX_PORT_RANGES_PER_ALLOW: usize = 64;

/// Inclusive; `1 <= lower <= upper`. A single port has `lower == upper`.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct PortRange {
    lower: u16,
    upper: u16,
}

impl PortRange {
    pub const fn new(lower: u16, upper: u16) -> Option<Self> {
        if lower == 0 || lower > upper {
            return None;
        }
        Some(Self { lower, upper })
    }

    pub const fn lower(self) -> u16 {
        self.lower
    }

    pub const fn upper(self) -> u16 {
        self.upper
    }

    fn from_wire(lower: u32, upper: u32) -> Option<Self> {
        Self::new(u16::try_from(lower).ok()?, u16::try_from(upper).ok()?)
    }
}

impl fmt::Display for PortRange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.lower == self.upper {
            write!(formatter, "{}", self.lower)
        } else {
            write!(formatter, "{}-{}", self.lower, self.upper)
        }
    }
}

impl FromStr for PortRange {
    type Err = ();

    fn from_str(value: &str) -> Result<Self, ()> {
        let (lower, upper) = value.split_once('-').unwrap_or((value, value));
        let parse = |port: &str| port.trim().parse::<u16>().map_err(|_| ());
        Self::new(parse(lower)?, parse(upper)?).ok_or(())
    }
}

/// One allow entry. `ports` is sorted with overlapping and adjacent ranges
/// merged, so equal entries have equal bytes and hash; empty means every port.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EgressAllowV1 {
    destination: EgressDestinationV1,
    ports: Vec<PortRange>,
}

impl EgressAllowV1 {
    /// An allow for `destination` on `ports`, which must name at least one.
    pub fn with_ports(
        destination: EgressDestinationV1,
        mut ports: Vec<PortRange>,
    ) -> Result<Self, NetworkPolicyValidationError> {
        ports.sort_unstable();
        let mut merged: Vec<PortRange> = Vec::with_capacity(ports.len());
        for range in ports {
            match merged.last_mut() {
                Some(last) if u32::from(range.lower) <= u32::from(last.upper) + 1 => {
                    last.upper = last.upper.max(range.upper);
                }
                _ => merged.push(range),
            }
        }
        if merged.is_empty() || merged.len() > MAX_PORT_RANGES_PER_ALLOW {
            return Err(NetworkPolicyValidationError::InvalidAllowPorts(
                destination.to_string(),
            ));
        }
        Ok(Self {
            destination,
            ports: merged,
        })
    }

    /// Parses ports written as `443,8443,60000-65535`.
    pub fn with_port_list(
        destination: EgressDestinationV1,
        ports: &str,
    ) -> Result<Self, NetworkPolicyValidationError> {
        match ports.split(',').map(str::parse).collect() {
            Ok(ranges) => Self::with_ports(destination, ranges),
            Err(()) => Err(NetworkPolicyValidationError::InvalidAllowPorts(
                destination.to_string(),
            )),
        }
    }

    pub const fn destination(&self) -> &EgressDestinationV1 {
        &self.destination
    }

    /// The ranges this entry admits; empty means every port.
    pub fn ports(&self) -> &[PortRange] {
        &self.ports
    }

    pub fn admits_port(&self, port: u16) -> bool {
        self.ports.is_empty()
            || self
                .ports
                .iter()
                .any(|range| range.lower <= port && port <= range.upper)
    }

    /// The ports as JSON writes them, like `443,60000-65535`.
    pub fn port_list(&self) -> String {
        let ranges: Vec<String> = self.ports.iter().map(ToString::to_string).collect();
        ranges.join(",")
    }

    /// The entry for a decoded protobuf destination and its wire ports.
    pub(crate) fn from_proto_ports(
        destination: EgressDestinationV1,
        ports: &[proto::Port],
    ) -> Result<Self, NetworkPolicyValidationError> {
        use proto::port::Value;

        if ports.is_empty() {
            return Ok(destination.into());
        }
        let ranges = ports
            .iter()
            .map(|port| match port.value {
                Some(Value::Port(port)) => PortRange::from_wire(port, port),
                Some(Value::Range(range)) => PortRange::from_wire(range.lower, range.upper),
                None => None,
            })
            .collect::<Option<Vec<_>>>();
        match ranges {
            Some(ranges) => Self::with_ports(destination, ranges),
            None => Err(NetworkPolicyValidationError::InvalidAllowPorts(
                destination.to_string(),
            )),
        }
    }
}

impl From<EgressDestinationV1> for EgressAllowV1 {
    fn from(destination: EgressDestinationV1) -> Self {
        Self {
            destination,
            ports: Vec::new(),
        }
    }
}

/// An entry equals a bare destination when it admits every port.
impl PartialEq<EgressDestinationV1> for EgressAllowV1 {
    fn eq(&self, other: &EgressDestinationV1) -> bool {
        self.ports.is_empty() && self.destination == *other
    }
}

/// Ports need default deny: under default allow every port is already
/// admitted, so a writer that lists ports expects a limit it would not get.
pub(crate) fn validate(
    default_action: EgressDefaultAction,
    allow: &[EgressAllowV1],
) -> Result<(), NetworkPolicyValidationError> {
    if default_action.allows_egress() && allow.iter().any(|entry| !entry.ports.is_empty()) {
        return Err(NetworkPolicyValidationError::AllowPortsRequireDefaultDeny);
    }
    Ok(())
}

/// Without ports an entry keeps the bare destination's bytes, so policies
/// that list none keep their hash.
#[cfg(feature = "serde")]
impl Serialize for EgressAllowV1 {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.ports.is_empty() {
            return self.destination.serialize(serializer);
        }
        let mut map = serializer.serialize_map(Some(2))?;
        match &self.destination {
            EgressDestinationV1::Ip(ip) => map.serialize_entry("ip", ip)?,
            EgressDestinationV1::Cidr(cidr) => map.serialize_entry("cidr", cidr)?,
            EgressDestinationV1::Domain(domain) => map.serialize_entry("domain", domain)?,
            EgressDestinationV1::WildcardDomain(domain) => {
                map.serialize_entry("wildcard_domain", domain)?;
            }
        }
        map.serialize_entry("ports", &self.port_list())?;
        map.end()
    }
}

#[cfg(feature = "serde")]
impl<'de> Deserialize<'de> for EgressAllowV1 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        /// `null` is not "absent": only a missing key means every port.
        fn present<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
            String::deserialize(deserializer).map(Some)
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Helper {
            ip: Option<std::net::IpAddr>,
            cidr: Option<IpCidr>,
            domain: Option<DomainName>,
            wildcard_domain: Option<WildcardDomainName>,
            #[serde(default, deserialize_with = "present")]
            ports: Option<String>,
        }

        let helper = Helper::deserialize(deserializer)?;
        let destination = match (
            helper.ip,
            helper.cidr,
            helper.domain,
            helper.wildcard_domain,
        ) {
            (Some(ip), None, None, None) => EgressDestinationV1::Ip(ip),
            (None, Some(cidr), None, None) => EgressDestinationV1::Cidr(cidr),
            (None, None, Some(domain), None) => EgressDestinationV1::Domain(domain),
            (None, None, None, Some(domain)) => EgressDestinationV1::WildcardDomain(domain),
            _ => {
                return Err(de::Error::custom(
                    "exactly one of ip, cidr, domain, wildcard_domain is required",
                ));
            }
        };
        match helper.ports {
            None => Ok(destination.into()),
            Some(ports) => Self::with_port_list(destination, &ports).map_err(de::Error::custom),
        }
    }
}

impl From<&EgressAllowV1> for proto::EgressDestinationV1 {
    fn from(value: &EgressAllowV1) -> Self {
        use proto::port::Value;

        let port = |range: &PortRange| proto::Port {
            value: Some(if range.lower == range.upper {
                Value::Port(range.lower.into())
            } else {
                Value::Range(proto::PortRange {
                    lower: range.lower.into(),
                    upper: range.upper.into(),
                })
            }),
        };
        Self {
            ports: value.ports.iter().map(port).collect(),
            ..Self::from(&value.destination)
        }
    }
}

#[cfg(test)]
mod tests;
