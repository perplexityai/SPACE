//! Shared network policy types.
//!
//! This crate is intentionally dependency-light. Service crates own storage,
//! transport, and async integration; this crate owns policy semantics that must
//! stay identical across API, sbx-manager, node-manager, and net-gateway.

#[cfg(feature = "serde")]
use serde::{Deserialize, Deserializer, Serialize, de};

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::str::FromStr;
use std::sync::OnceLock;

pub use pplx_space_domain_name::{DomainName, DomainNameParseError, WildcardDomainName};
pub use pplx_space_ip_cidr::{IpCidr, IpCidrParseError};
use pplx_space_ip_cidr::{ipv4_cidr_contains, normalize_ip};

const DEFAULT_NETWORK_CREDENTIAL_PORT: u16 = 443;
const MAX_NETWORK_CREDENTIAL_PATH_PREFIX_BYTES: usize = 2048;
/// Bounds the per-rule checks against the policy's other lists.
pub const MAX_EGRESS_FORWARD_RULES: usize = 64;
const MAX_FORWARD_RULE_ID_BYTES: usize = 128;

pub mod condition;
pub use condition::NetworkPolicyCondition;
pub mod egress_allow;
pub use egress_allow::{EgressAllowV1, PortRange};
pub mod tls_interception;
pub use tls_interception::{TlsInterception, TlsInterceptionParseError};
#[cfg(feature = "serde")]
pub mod tls_interception_exemptions;

/// Host/sidecar transparent-proxy contract.
pub mod proxy {
    /// TCP transparent proxy port.
    pub const TCP_PROXY_PORT: u16 = 15001;
    /// UDP transparent proxy port.
    pub const UDP_PROXY_PORT: u16 = 15002;
    /// Policy-routing mark for intercepted packets.
    pub const TPROXY_MARK: u32 = 1;
    /// Mark on proxy-originated sockets to bypass interception.
    pub const OUTBOUND_MARK: u32 = 2;
    /// Routing table for intercepted packets.
    pub const TPROXY_RT_TABLE: u32 = 100;
}

pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/space.net.policy.v1.rs"));
}

#[derive(Debug, thiserror::Error)]
pub enum NetworkPolicyProtoError {
    #[error("invalid exact endpoint or incompatible policy")]
    InvalidEndpoint,
    #[error("network_policy.tls_interception must be unspecified, off, or on")]
    InvalidTlsInterception,
    #[error("network_policy.version must be v1")]
    UnspecifiedVersion,
    #[error("network_policy.egress_default_action must be allow or deny")]
    UnspecifiedEgressDefaultAction,
    #[error("network_policy.{field}[{index}] is missing a destination")]
    MissingDestination { field: &'static str, index: usize },
    #[error("network_policy.{field}[{index}] is invalid: {message}")]
    InvalidDestination {
        field: &'static str,
        index: usize,
        message: String,
    },
    #[error("network_policy.network_credential_rules[{index}] is invalid: {message}")]
    InvalidNetworkCredentialRule { index: usize, message: String },
    #[error("network_policy.egress_forward_rules[{index}] is invalid: {message}")]
    InvalidEgressForwardRule { index: usize, message: String },
    #[error("network_policy.egress_forward_rules is invalid: {message}")]
    InvalidEgressForwardRules { message: String },
}

#[derive(Debug, thiserror::Error)]
pub enum NetworkPolicyValidationError {
    #[error("cidr '{0}' must be a valid IPv4 or IPv6 CIDR")]
    InvalidCidr(String),
    #[error("cidr '{cidr}' has invalid prefix length {prefix_len}")]
    InvalidPrefixLength { cidr: String, prefix_len: u8 },
    #[error("domain '{0}' must be a valid DNS name")]
    InvalidDomain(String),
    #[error("wildcard domain '{0}' must be in the form *.example.com")]
    InvalidWildcardDomain(String),
    #[error("network-credential rules require tls_interception=on")]
    NetworkCredentialsRequireTlsInterception,
    #[error("network-credential destination port is invalid")]
    InvalidNetworkCredentialPort,
    #[error("network-credential path_prefix is invalid")]
    InvalidNetworkCredentialPathPrefix,
    #[error("credential_reference_id is invalid")]
    InvalidCredentialReferenceId,
    #[error("network-credential rule must contain at least one header binding")]
    InvalidNetworkCredentialHeaderCount,
    #[error("network-credential header name is invalid")]
    InvalidNetworkCredentialHeaderName,
    #[error("network-credential header name '{0}' is reserved")]
    ReservedNetworkCredentialHeaderName(String),
    #[error("network-credential supported_http_methods must contain GET, POST or HEAD")]
    InvalidNetworkCredentialHttpMethods,
    #[error("forward-rule target host '{0}' must be a DNS name, not an address")]
    InvalidForwardTargetHost(String),
    #[error("forward-rule target port is invalid")]
    InvalidForwardTargetPort,
    #[error(
        "forward-rule target path_prefix must be an absolute path of at most 2048 visible ASCII bytes, without a backslash, query, fragment, percent sign, `//`, or dot segment"
    )]
    InvalidForwardTargetPathPrefix,
    #[error("forward rule is missing its target")]
    MissingForwardTarget,
    #[error("forward rules require tls_interception=on")]
    ForwardRulesRequireTlsInterception,
    #[error("forward-rule destination path_prefix is not supported")]
    ForwardRuleDestinationPathPrefixUnsupported,
    #[error("forward-rule destination '{0}' is not allowed by the policy")]
    ForwardRuleDestinationNotAllowed(String),
    #[error("forward-rule rule_id must be 1 to {MAX_FORWARD_RULE_ID_BYTES} visible ASCII bytes")]
    InvalidForwardRuleId,
    #[error("forward-rule rule_id '{0}' is not unique")]
    DuplicateForwardRuleId(String),
    #[error("more than one forward rule names destination '{0}'")]
    DuplicateForwardRuleDestination(String),
    #[error("forward-rule target '{0}' is also a forwarded destination")]
    ForwardRuleTargetIsDestination(String),
    #[error("forward-rule destination '{0}' also has a network-credential rule")]
    ForwardRuleDestinationHasCredentialRule(String),
    #[error("forward-rule destination '{0}' is exempt from TLS interception")]
    ForwardRuleDestinationExempt(String),
    #[error("forward rules cannot be combined with address or CIDR TLS interception exemptions")]
    ForwardRulesWithAddressExemption,
    #[error("a policy can carry at most {MAX_EGRESS_FORWARD_RULES} forward rules")]
    TooManyForwardRules,
    #[error(
        "allow entry '{0}' ports must be 1 to {max} ports or ranges like 443,60000-65535",
        max = egress_allow::MAX_PORT_RANGES_PER_ALLOW
    )]
    InvalidAllowPorts(String),
    #[error("allow entries with ports require egress default_action deny")]
    AllowPortsRequireDefaultDeny,
}

impl From<IpCidrParseError> for NetworkPolicyValidationError {
    fn from(error: IpCidrParseError) -> Self {
        match error {
            IpCidrParseError::InvalidCidr(cidr) => Self::InvalidCidr(cidr),
            IpCidrParseError::InvalidPrefixLength { cidr, prefix_len } => {
                Self::InvalidPrefixLength { cidr, prefix_len }
            }
        }
    }
}

impl From<DomainNameParseError> for NetworkPolicyValidationError {
    fn from(error: DomainNameParseError) -> Self {
        match error {
            DomainNameParseError::InvalidDomain(domain) => Self::InvalidDomain(domain),
            DomainNameParseError::InvalidWildcardDomain(domain) => {
                Self::InvalidWildcardDomain(domain)
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PlatformEgressHardDenyCidr {
    pub id: &'static str,
    pub cidr: &'static str,
    pub description: &'static str,
}

const EC2_IMDS: PlatformEgressHardDenyCidr = PlatformEgressHardDenyCidr {
    id: "ec2-imds",
    cidr: "169.254.169.254/32",
    description: "EC2 instance metadata service",
};
const LINK_LOCAL: PlatformEgressHardDenyCidr = PlatformEgressHardDenyCidr {
    id: "link-local",
    cidr: "169.254.0.0/16",
    description: "link-local infrastructure range",
};
const SPACE_SLOTS_A: PlatformEgressHardDenyCidr = PlatformEgressHardDenyCidr {
    id: "space-slots-a",
    cidr: "10.11.0.0/16",
    description: "SPACE sandbox slot range",
};
const SPACE_SLOTS_B: PlatformEgressHardDenyCidr = PlatformEgressHardDenyCidr {
    id: "space-slots-b",
    cidr: "10.12.0.0/16",
    description: "SPACE sandbox slot range",
};
const LOOPBACK: PlatformEgressHardDenyCidr = PlatformEgressHardDenyCidr {
    id: "loopback",
    cidr: "127.0.0.0/8",
    description: "guest loopback range",
};
const IPV6_LOOPBACK: PlatformEgressHardDenyCidr = PlatformEgressHardDenyCidr {
    id: "ipv6-loopback",
    cidr: "::1/128",
    description: "guest IPv6 loopback",
};
const IPV6_LINK_LOCAL: PlatformEgressHardDenyCidr = PlatformEgressHardDenyCidr {
    id: "ipv6-link-local",
    cidr: "fe80::/10",
    description: "IPv6 link-local infrastructure range",
};
/// Platform-owned egress guardrails that always take precedence over tenant policy.
///
/// These are not user-authored policy rules. They are SPACE isolation invariants
/// and should be shown as non-editable effective behavior wherever policy is
/// surfaced to operators.
pub const PLATFORM_EGRESS_HARD_DENY_CIDRS: &[PlatformEgressHardDenyCidr] = &[
    EC2_IMDS,
    LINK_LOCAL,
    SPACE_SLOTS_A,
    SPACE_SLOTS_B,
    LOOPBACK,
    IPV6_LOOPBACK,
    IPV6_LINK_LOCAL,
];

/// Only the guest's own address is exempt from the link-local guardrail.
const GUEST_LINK_LOCAL_CARVE_OUT: (Ipv4Addr, u8) = (Ipv4Addr::new(169, 254, 0, 21), 32);
static PARSED_PLATFORM_EGRESS_HARD_DENY_CIDRS: OnceLock<
    Vec<(&'static PlatformEgressHardDenyCidr, IpCidr)>,
> = OnceLock::new();

/// The outcome of one egress evaluation: allow, or deny with a reason.
///
/// This is deliberately just the *decision* — allow vs deny plus, for a deny,
/// why. Callers combine it with their own connection context for metrics and
/// logging.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EgressDecision {
    Allow,
    Deny { reason: DenyReason },
}

/// The highest-precedence platform or explicit policy match for one address.
///
/// Unlike [`EgressDecision`], this does not apply the policy's default action
/// or DNS-derived evidence. DNS answer filtering uses this distinction to
/// reject denied addresses without requiring a separate address allow.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EgressAddressMatch {
    PlatformGuardrail { guardrail_id: &'static str },
    ExplicitDeny,
    ExplicitAllow,
    NoMatch,
}

/// Why an egress flow was denied. Ordered by precedence: a platform guardrail
/// is the platform isolation invariant and always precedes tenant policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DenyReason {
    /// A platform isolation invariant (IMDS, RFC1918, …) — absolute, precedes
    /// all tenant policy.
    PlatformGuardrail { guardrail_id: &'static str },
    /// Matched an explicit deny entry in the policy.
    Rule,
    /// No allow matched and the configured default action is deny.
    Default,
}

impl DenyReason {
    pub const fn label(self) -> &'static str {
        match self {
            Self::PlatformGuardrail { .. } => "platform_guardrail",
            Self::Rule => "explicit_deny",
            Self::Default => "default_deny",
        }
    }
}

impl EgressDecision {
    /// Construct a platform-guardrail deny.
    pub const fn platform_guardrail(guardrail_id: &'static str) -> Self {
        Self::Deny {
            reason: DenyReason::PlatformGuardrail { guardrail_id },
        }
    }

    pub const fn is_allowed(self) -> bool {
        matches!(self, Self::Allow)
    }

    /// The reason for a deny, or `None` when allowed.
    pub const fn deny_reason(self) -> Option<DenyReason> {
        match self {
            Self::Allow => None,
            Self::Deny { reason } => Some(reason),
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Deny { reason } => reason.label(),
        }
    }
}

/// DNS attribution of one destination IP against the configured domain rules.
/// The gateway computes this from DNS responses it observed for the sandbox.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DnsDomainAttribution {
    pub allowed: bool,
}

pub fn platform_egress_hard_deny_for_ip(ip: IpAddr) -> Option<&'static PlatformEgressHardDenyCidr> {
    let ip = normalize_ip(ip);
    parsed_platform_egress_hard_deny_cidrs()
        .iter()
        .find_map(|(guardrail, cidr)| {
            guardrail_contains_ip(guardrail, *cidr, ip).then_some(*guardrail)
        })
}

pub fn is_platform_egress_hard_denied_ip(ip: IpAddr) -> bool {
    platform_egress_hard_deny_for_ip(ip).is_some()
}

fn parsed_platform_egress_hard_deny_cidrs()
-> &'static [(&'static PlatformEgressHardDenyCidr, IpCidr)] {
    PARSED_PLATFORM_EGRESS_HARD_DENY_CIDRS.get_or_init(|| {
        PLATFORM_EGRESS_HARD_DENY_CIDRS
            .iter()
            .map(|guardrail| {
                let cidr = guardrail
                    .cidr
                    .parse::<IpCidr>()
                    .expect("static platform guardrail CIDR must be valid");
                (guardrail, cidr)
            })
            .collect()
    })
}

fn guardrail_contains_ip(guardrail: &PlatformEgressHardDenyCidr, cidr: IpCidr, ip: IpAddr) -> bool {
    if !cidr.contains(ip) {
        return false;
    }
    if guardrail.id == "link-local"
        && let IpAddr::V4(ip) = ip
        && ipv4_cidr_contains(
            ip,
            GUEST_LINK_LOCAL_CARVE_OUT.0,
            GUEST_LINK_LOCAL_CARVE_OUT.1,
        )
    {
        return false;
    }
    true
}

#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum NetworkPolicyVersion {
    #[default]
    V1,
}

/// Top-level fields are additive: Rust readers ignore unknown fields, so a new
/// field must be safe for an older Rust reader to drop. Fields that restrict
/// traffic belong in a strict nested type such as [`EgressPolicyV1`].
///
/// The containerd shim decodes the pod's policy annotation strictly at every
/// level. A new field, top-level or nested, must be omitted when unused
/// (`skip_serializing_if`); every node's shim must accept it before any API sets
/// it; and the shim must keep accepting it while pods annotated with it exist.
/// `shim/testdata/network-policy-v1.json` pins this serialization for both sides.
///
/// A gateway installs a pulled policy only if it hashes to the digest in its
/// ref (`network_policy_hash`). A gateway that predates a field drops it while
/// decoding, hashes without it and refuses the policy. Sandbox Manager checks
/// a template default from Template Manager against its reference the same
/// way. So a field at any level must also be left unset for a sandbox until
/// its gateway reports that it understands the field, as forward rules wait for
/// `supports_egress_forward_rules`, and in a template default until every
/// node's Sandbox Manager understands it.
#[cfg_attr(feature = "serde", derive(Serialize))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NetworkPolicyV1 {
    #[cfg_attr(feature = "serde", serde(default))]
    pub version: NetworkPolicyVersion,
    pub egress: EgressPolicyV1,
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "TlsInterception::is_off")
    )]
    pub tls_interception: TlsInterception,
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Vec::is_empty")
    )]
    pub network_credential_rules: Vec<NetworkCredentialRuleV1>,
    /// Destinations relayed without TLS termination after normal egress admission.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Vec::is_empty")
    )]
    pub tls_interception_exemptions: Vec<EgressDestinationV1>,
}

#[cfg(feature = "serde")]
impl<'de> Deserialize<'de> for NetworkPolicyV1 {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct Helper {
            #[serde(default)]
            version: NetworkPolicyVersion,
            egress: EgressPolicyV1,
            #[serde(default)]
            tls_interception: TlsInterception,
            #[serde(default)]
            network_credential_rules: Vec<NetworkCredentialRuleV1>,
            #[serde(default)]
            tls_interception_exemptions: Vec<EgressDestinationV1>,
        }

        let mut value = Helper::deserialize(deserializer)?;
        validate_network_credential_policy(
            value.tls_interception,
            &mut value.network_credential_rules,
        )
        .map_err(de::Error::custom)?;
        let mut policy = Self {
            version: value.version,
            egress: value.egress,
            tls_interception: value.tls_interception,
            network_credential_rules: value.network_credential_rules,
            tls_interception_exemptions: value.tls_interception_exemptions,
        };
        validate_egress_forward_rules(&mut policy)
            .map_err(|failure| de::Error::custom(failure.error))?;
        policy.validate_endpoint().map_err(de::Error::custom)?;
        Ok(policy)
    }
}

/// The only network-policy document supported by SPACE.
pub type NetworkPolicy = NetworkPolicyV1;

/// Returned by every policy writer until the forwarding path exists: a
/// stored forward rule would otherwise be ignored by the gateway.
pub const EGRESS_FORWARD_RULES_NOT_SUPPORTED: &str = "egress.forward_rules is not supported yet";

/// Canonical identity digest shared by policy producers and credential
/// authority. Deserialization normalizes the closed policy value before this
/// serialization, so formatting differences in stored JSON do not change its
/// identity.
///
/// A gateway refuses a pulled policy whose hash differs from the digest in its
/// ref, and gateways of other releases run beside Sandbox Manager. The hash of
/// an existing policy shape must therefore not change;
/// `existing_policy_shapes_keep_their_bytes` pins it.
#[cfg(feature = "serde")]
pub fn network_policy_hash(policy: &NetworkPolicy) -> String {
    use sha2::Digest;

    let bytes = serde_json::to_vec(policy).expect("NetworkPolicy should serialize");
    hex::encode(sha2::Sha256::digest(bytes))
}

impl NetworkPolicyV1 {
    fn validate_endpoint(&self) -> Result<(), NetworkPolicyProtoError> {
        let endpoints = &self.egress.exact_endpoints;
        if endpoints.is_empty() {
            return Ok(());
        }
        if endpoints.len() > 64
            || self.tls_interception.is_off()
            || self.default_action().allows_egress()
            || !self.egress.allow.is_empty()
            || !self.egress.deny.is_empty()
            || self.has_egress_forward_rules()
            || !self.tls_interception_exemptions.is_empty()
            || !self.network_credential_rules.is_empty()
            || endpoints.iter().any(|ep| {
                let p = &ep.path;
                ep.port != 443
                    || ep.host.as_str().parse::<IpAddr>().is_ok()
                    || !matches!(ep.method.as_str(), "GET" | "POST")
                    || !p.starts_with('/')
                    || p.len() > 2048
                    || p.contains("//")
                    || p.split('/').any(|s| matches!(s, "." | ".."))
                    || !p
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"/._~-".contains(&b))
            })
        {
            return Err(NetworkPolicyProtoError::InvalidEndpoint);
        }
        Ok(())
    }

    pub fn allow_all() -> Self {
        Self {
            version: NetworkPolicyVersion::V1,
            egress: EgressPolicyV1::allow_all(),
            tls_interception: TlsInterception::Off,
            tls_interception_exemptions: Vec::new(),
            network_credential_rules: Vec::new(),
        }
    }

    pub fn deny_all() -> Self {
        Self {
            version: NetworkPolicyVersion::V1,
            egress: EgressPolicyV1::deny_all(),
            tls_interception: TlsInterception::Off,
            tls_interception_exemptions: Vec::new(),
            network_credential_rules: Vec::new(),
        }
    }

    /// Select transport only; an exemption grants no egress permission.
    /// The caller must verify the hostname is DNS-attributed to this IP.
    pub fn tls_interception_for(
        &self,
        ip: IpAddr,
        attributed_host: Option<&DomainName>,
    ) -> TlsInterception {
        if self.tls_interception_exemptions.iter().any(|destination| {
            destination.matches_ip(ip)
                || attributed_host.is_some_and(|host| destination.matches_domain_name(host))
        }) {
            TlsInterception::Off
        } else {
            self.tls_interception
        }
    }

    /// Whether the policy names any forward rule.
    pub fn has_egress_forward_rules(&self) -> bool {
        !self.egress.forward_rules.is_empty()
    }

    pub const fn default_action(&self) -> EgressDefaultAction {
        self.egress.default_action
    }

    pub fn egress_decision_for_ip(&self, ip: IpAddr) -> EgressDecision {
        self.egress_decision_for_ip_with_dns_allow(ip, false)
    }

    /// Evaluate V1 egress with explicit deny rules taking precedence over
    /// overlapping explicit allows.
    pub fn egress_decision_for_socket(
        &self,
        destination: SocketAddr,
        dns_allowed_ip: bool,
    ) -> EgressDecision {
        self.egress_decision_for_socket_parts(destination.ip(), destination.port(), dns_allowed_ip)
    }

    pub fn egress_decision_for_socket_parts(
        &self,
        ip: IpAddr,
        port: u16,
        dns_allowed_ip: bool,
    ) -> EgressDecision {
        if !self.egress.exact_endpoints.is_empty() && port != 443 {
            return EgressDecision::Deny {
                reason: DenyReason::Rule,
            };
        }
        self.egress_decision(ip, Some(port), dns_allowed_ip)
    }

    /// Port-agnostic: an allow that admits some port counts. Socket checks
    /// use [`Self::egress_decision_for_socket`], which checks the port.
    pub fn egress_decision_for_ip_with_dns_allow(
        &self,
        ip: IpAddr,
        dns_allowed_ip: bool,
    ) -> EgressDecision {
        self.egress_decision(ip, None, dns_allowed_ip)
    }

    fn egress_decision(
        &self,
        ip: IpAddr,
        port: Option<u16>,
        dns_allowed_ip: bool,
    ) -> EgressDecision {
        match self.egress_match(ip, port) {
            EgressAddressMatch::PlatformGuardrail { guardrail_id } => {
                return EgressDecision::platform_guardrail(guardrail_id);
            }
            EgressAddressMatch::ExplicitDeny => {
                return EgressDecision::Deny {
                    reason: DenyReason::Rule,
                };
            }
            EgressAddressMatch::ExplicitAllow => return EgressDecision::Allow,
            EgressAddressMatch::NoMatch => {}
        }

        if dns_allowed_ip {
            return EgressDecision::Allow;
        }

        if self.default_action().allows_egress() {
            EgressDecision::Allow
        } else {
            EgressDecision::Deny {
                reason: DenyReason::Default,
            }
        }
    }

    /// Return the highest-precedence explicit address match without applying
    /// DNS-derived evidence or the policy's default action.
    ///
    /// Port-agnostic: an allow that admits some port counts.
    pub fn egress_match_for_ip(&self, ip: IpAddr) -> EgressAddressMatch {
        self.egress_match(ip, None)
    }

    fn egress_match(&self, ip: IpAddr, port: Option<u16>) -> EgressAddressMatch {
        if let Some(guardrail) = platform_egress_hard_deny_for_ip(ip) {
            return EgressAddressMatch::PlatformGuardrail {
                guardrail_id: guardrail.id,
            };
        }
        if self.egress.deny.iter().any(|rule| rule.matches_ip(ip)) {
            return EgressAddressMatch::ExplicitDeny;
        }
        if self.egress.allow.iter().any(|rule| {
            rule.destination().matches_ip(ip) && port.is_none_or(|port| rule.admits_port(port))
        }) {
            return EgressAddressMatch::ExplicitAllow;
        }
        EgressAddressMatch::NoMatch
    }

    /// Whether an allow names `domain` on some port. DNS and attribution use
    /// this; TCP admission uses [`Self::explicitly_allows_domain_port`].
    pub fn matches_domain_allow_rule(&self, domain: &DomainName) -> bool {
        if !self.egress.exact_endpoints.is_empty() {
            return self
                .egress
                .exact_endpoints
                .iter()
                .any(|ep| ep.host == *domain);
        }
        self.egress
            .allow
            .iter()
            .any(|rule| rule.destination().matches_domain_name(domain))
    }

    pub fn denies_domain(&self, domain: &DomainName) -> bool {
        self.egress
            .deny
            .iter()
            .any(|rule| rule.matches_domain_name(domain))
    }

    /// Whether an explicit domain allow matches without an overlapping deny.
    ///
    /// This is a permission predicate, not a verdict. A domain deny only
    /// withdraws DNS-derived permission; it does not block a destination that
    /// the default action or an address rule already allows.
    pub fn explicitly_allows_domain_name(&self, domain: &DomainName) -> bool {
        !self.denies_domain(domain) && self.matches_domain_allow_rule(domain)
    }

    /// Whether an explicit allow admits TCP to `domain` on `port`, without an
    /// overlapping deny. Like [`Self::explicitly_allows_domain_name`], this is
    /// a permission predicate, not a verdict.
    pub fn explicitly_allows_domain_port(&self, domain: &DomainName, port: u16) -> bool {
        if !self.egress.exact_endpoints.is_empty() {
            return self
                .egress
                .exact_endpoints
                .iter()
                .any(|ep| ep.host == *domain && ep.port == port);
        }
        !self.denies_domain(domain)
            && self.egress.allow.iter().any(|rule| {
                rule.destination().matches_domain_name(domain) && rule.admits_port(port)
            })
    }

    pub fn allows_domain(&self, domain: &str) -> bool {
        domain
            .parse::<DomainName>()
            .is_ok_and(|domain| self.explicitly_allows_domain_name(&domain))
    }

    /// Resolve every header binding authorized for one request.
    ///
    /// Overlapping rules retain the existing first-rule-wins behavior for each
    /// header. Results are sorted by normalized header name after precedence
    /// has been resolved.
    pub fn matching_network_credential_bindings(
        &self,
        host: &DomainName,
        port: u16,
        path: &str,
        method: NetworkCredentialHttpMethodV1,
    ) -> Vec<&CredentialHeaderBindingV1> {
        let mut bindings = BTreeMap::new();
        for rule in &self.network_credential_rules {
            if rule.destination.exact_host != *host
                || rule.destination.port != port
                || !rule.destination.matches_path(path)
                || !rule.supported_http_methods.contains(&method)
            {
                continue;
            }
            for binding in &rule.credential_header_bindings {
                bindings
                    .entry(binding.header_name.as_str())
                    .or_insert(binding);
            }
        }
        bindings.into_values().collect()
    }
}

#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct CredentialHeaderBindingV1 {
    pub header_name: String,
    pub credential_reference_id: uuid::Uuid,
}

#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NetworkCredentialRuleV1 {
    pub rule_id: String,
    pub destination: NetworkCredentialDestinationV1,
    pub credential_header_bindings: Vec<CredentialHeaderBindingV1>,
    pub supported_http_methods: Vec<NetworkCredentialHttpMethodV1>,
}

/// Sends every request for one admitted destination to one HTTPS target
/// instead of the origin. A rule grants no network access.
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EgressForwardRuleV1 {
    pub rule_id: String,
    pub destination: NetworkCredentialDestinationV1,
    pub target: EgressForwardTargetV1,
    /// Headers injected toward the target only, by credential reference.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Vec::is_empty")
    )]
    pub credential_header_bindings: Vec<CredentialHeaderBindingV1>,
}

/// Where a forward rule sends its destination's requests. Validation here is
/// syntactic: the host is a DNS name rather than an address, but a name can
/// still resolve to an internal address. The forwarding path must check every
/// address it resolves against the platform's egress address policy before it
/// dials.
#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EgressForwardTargetV1 {
    pub host: DomainName,
    #[cfg_attr(
        feature = "serde",
        serde(skip_serializing_if = "network_credential_port_is_default")
    )]
    pub port: u16,
    /// Prepended to the original request path.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub path_prefix: Option<String>,
}

#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NetworkCredentialDestinationV1 {
    pub exact_host: DomainName,
    #[cfg_attr(
        feature = "serde",
        serde(skip_serializing_if = "network_credential_port_is_default")
    )]
    pub port: u16,
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub path_prefix: Option<String>,
}

#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "UPPERCASE"))]
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum NetworkCredentialHttpMethodV1 {
    Get,
    Post,
    Head,
}

impl NetworkCredentialHttpMethodV1 {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
            Self::Head => "HEAD",
        }
    }

    pub fn from_http(method: &http::Method) -> Option<Self> {
        if method == http::Method::GET {
            Some(Self::Get)
        } else if method == http::Method::POST {
            Some(Self::Post)
        } else if method == http::Method::HEAD {
            Some(Self::Head)
        } else {
            None
        }
    }
}

impl fmt::Display for NetworkCredentialHttpMethodV1 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for NetworkCredentialHttpMethodV1 {
    type Err = NetworkPolicyValidationError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "GET" => Ok(Self::Get),
            "POST" => Ok(Self::Post),
            "HEAD" => Ok(Self::Head),
            _ => Err(NetworkPolicyValidationError::InvalidNetworkCredentialHttpMethods),
        }
    }
}

const fn network_credential_port_is_default(port: &u16) -> bool {
    *port == DEFAULT_NETWORK_CREDENTIAL_PORT
}

impl NetworkCredentialDestinationV1 {
    pub fn new(
        exact_host: DomainName,
        port: Option<u32>,
        path_prefix: Option<String>,
    ) -> Result<Self, NetworkPolicyValidationError> {
        let port = port.unwrap_or(u32::from(DEFAULT_NETWORK_CREDENTIAL_PORT));
        let port = u16::try_from(port)
            .ok()
            .filter(|port| *port != 0)
            .ok_or(NetworkPolicyValidationError::InvalidNetworkCredentialPort)?;
        if path_prefix
            .as_deref()
            .is_some_and(|path| !safe_network_credential_path(path))
        {
            return Err(NetworkPolicyValidationError::InvalidNetworkCredentialPathPrefix);
        }
        Ok(Self {
            exact_host,
            port,
            path_prefix,
        })
    }

    pub fn matches_path(&self, path: &str) -> bool {
        if !safe_network_credential_path(path) {
            return false;
        }
        self.path_prefix.as_deref().is_none_or(|prefix| {
            path == prefix
                || (path.starts_with(prefix)
                    && (prefix.ends_with('/') || path.as_bytes().get(prefix.len()) == Some(&b'/')))
        })
    }
}

#[cfg(feature = "serde")]
impl<'de> Deserialize<'de> for NetworkCredentialDestinationV1 {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Helper {
            exact_host: DomainName,
            port: Option<u32>,
            path_prefix: Option<String>,
        }
        let value = Helper::deserialize(deserializer)?;
        Self::new(value.exact_host, value.port, value.path_prefix).map_err(de::Error::custom)
    }
}

impl EgressForwardTargetV1 {
    /// `None` or `Some(0)` selects HTTPS port 443.
    pub fn new(
        host: DomainName,
        port: Option<u32>,
        path_prefix: Option<String>,
    ) -> Result<Self, NetworkPolicyValidationError> {
        if names_an_address(&host) {
            return Err(NetworkPolicyValidationError::InvalidForwardTargetHost(
                host.to_string(),
            ));
        }
        let port = match port.unwrap_or(0) {
            0 => DEFAULT_NETWORK_CREDENTIAL_PORT,
            port => u16::try_from(port)
                .map_err(|_| NetworkPolicyValidationError::InvalidForwardTargetPort)?,
        };
        // The gateway will prepend the prefix to the request target, so it
        // holds only visible ASCII.
        if path_prefix.as_deref().is_some_and(|path| {
            !safe_network_credential_path(path) || !path.bytes().all(|byte| byte.is_ascii_graphic())
        }) {
            return Err(NetworkPolicyValidationError::InvalidForwardTargetPathPrefix);
        }
        Ok(Self {
            host,
            port,
            path_prefix,
        })
    }
}

/// No top-level domain is a number, so a last label in decimal, octal or
/// `0x` hexadecimal form means the name spells an IPv4 address, as
/// `192.0.2.7`, `127.1` and `127.0x1` do for address parsers that accept
/// those legacy forms.
fn names_an_address(host: &DomainName) -> bool {
    host.as_str().rsplit('.').next().is_some_and(|label| {
        label.bytes().all(|byte| byte.is_ascii_digit())
            || label
                .strip_prefix("0x")
                .or_else(|| label.strip_prefix("0X"))
                .is_some_and(|digits| digits.bytes().all(|byte| byte.is_ascii_hexdigit()))
    })
}

#[cfg(feature = "serde")]
impl<'de> Deserialize<'de> for EgressForwardTargetV1 {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Helper {
            host: DomainName,
            port: Option<u32>,
            path_prefix: Option<String>,
        }
        let value = Helper::deserialize(deserializer)?;
        Self::new(value.host, value.port, value.path_prefix).map_err(de::Error::custom)
    }
}

fn safe_network_credential_path(path: &str) -> bool {
    path.starts_with('/')
        && path.len() <= MAX_NETWORK_CREDENTIAL_PATH_PREFIX_BYTES
        && !path
            .chars()
            .any(|character| matches!(character, '\\' | '?' | '#' | '%' | '\0'))
        && !path.contains("//")
        && !path.split('/').any(|segment| matches!(segment, "." | ".."))
}

fn is_reserved_network_credential_header(name: &str) -> bool {
    name.starts_with("x-space-")
        || matches!(
            name,
            "connection"
                | "content-length"
                | "host"
                | "http2-settings"
                | "keep-alive"
                | "proxy-authenticate"
                | "proxy-authorization"
                | "proxy-connection"
                | "space-credential"
                | "te"
                | "trailer"
                | "transfer-encoding"
                | "upgrade"
        )
}

fn validate_network_credential_policy(
    tls_interception: TlsInterception,
    rules: &mut [NetworkCredentialRuleV1],
) -> Result<(), NetworkPolicyValidationError> {
    if !rules.is_empty() && tls_interception != TlsInterception::On {
        return Err(NetworkPolicyValidationError::NetworkCredentialsRequireTlsInterception);
    }

    for rule in rules.iter_mut() {
        if rule.supported_http_methods.is_empty() {
            return Err(NetworkPolicyValidationError::InvalidNetworkCredentialHttpMethods);
        }
        rule.supported_http_methods.sort_unstable();
        rule.supported_http_methods.dedup();

        if rule.credential_header_bindings.is_empty() {
            return Err(NetworkPolicyValidationError::InvalidNetworkCredentialHeaderCount);
        }
        normalize_credential_header_bindings(&mut rule.credential_header_bindings)?;
    }
    Ok(())
}

/// Lowercases and sorts header names, refusing reserved and repeated names.
fn normalize_credential_header_bindings(
    bindings: &mut [CredentialHeaderBindingV1],
) -> Result<(), NetworkPolicyValidationError> {
    for binding in bindings.iter_mut() {
        let name = http::HeaderName::from_bytes(binding.header_name.as_bytes())
            .map_err(|_| NetworkPolicyValidationError::InvalidNetworkCredentialHeaderName)?;
        let name = name.as_str().to_owned();
        if is_reserved_network_credential_header(&name) {
            return Err(NetworkPolicyValidationError::ReservedNetworkCredentialHeaderName(name));
        }
        binding.header_name = name;
    }
    bindings.sort_unstable();
    if bindings.windows(2).any(|pair| match pair {
        [first, second] => first.header_name == second.header_name,
        _ => false,
    }) {
        return Err(NetworkPolicyValidationError::InvalidNetworkCredentialHeaderName);
    }
    Ok(())
}

/// A failed forward-rule check, with the index of the rule it concerns, or
/// none when it concerns the whole list.
#[derive(Debug)]
struct ForwardRulesError {
    index: Option<usize>,
    error: NetworkPolicyValidationError,
}

impl ForwardRulesError {
    fn of_list(error: NetworkPolicyValidationError) -> Self {
        Self { index: None, error }
    }

    fn at(index: usize) -> impl FnOnce(NetworkPolicyValidationError) -> Self {
        move |error| Self {
            index: Some(index),
            error,
        }
    }
}

/// Checks forward rules against the rest of the policy. A policy without
/// rules returns at once, so existing policies decode exactly as before.
fn validate_egress_forward_rules(policy: &mut NetworkPolicyV1) -> Result<(), ForwardRulesError> {
    if policy.egress.forward_rules.is_empty() {
        return Ok(());
    }
    if policy.egress.forward_rules.len() > MAX_EGRESS_FORWARD_RULES {
        return Err(ForwardRulesError::of_list(
            NetworkPolicyValidationError::TooManyForwardRules,
        ));
    }
    if policy.tls_interception != TlsInterception::On {
        return Err(ForwardRulesError::of_list(
            NetworkPolicyValidationError::ForwardRulesRequireTlsInterception,
        ));
    }
    // Address exemptions select the relay path at TCP admission, before the
    // gateway could see which host a request names.
    if policy.tls_interception_exemptions.iter().any(|exemption| {
        matches!(
            exemption,
            EgressDestinationV1::Ip(_) | EgressDestinationV1::Cidr(_)
        )
    }) {
        return Err(ForwardRulesError::of_list(
            NetworkPolicyValidationError::ForwardRulesWithAddressExemption,
        ));
    }
    let mut rule_ids = BTreeSet::new();
    let mut destinations = BTreeSet::new();
    for (index, rule) in policy.egress.forward_rules.iter().enumerate() {
        check_forward_rule(policy, rule, &mut rule_ids, &mut destinations)
            .map_err(ForwardRulesError::at(index))?;
    }
    if let Some((index, rule)) = policy
        .egress
        .forward_rules
        .iter()
        .enumerate()
        .find(|(_, rule)| {
            destinations
                .iter()
                .any(|(host, _)| *host == rule.target.host.as_str())
        })
    {
        return Err(ForwardRulesError::at(index)(
            NetworkPolicyValidationError::ForwardRuleTargetIsDestination(
                rule.target.host.to_string(),
            ),
        ));
    }
    for (index, rule) in policy.egress.forward_rules.iter_mut().enumerate() {
        normalize_credential_header_bindings(&mut rule.credential_header_bindings)
            .map_err(ForwardRulesError::at(index))?;
    }
    Ok(())
}

/// One rule's checks against the policy and the rules before it.
fn check_forward_rule<'a>(
    policy: &NetworkPolicyV1,
    rule: &'a EgressForwardRuleV1,
    rule_ids: &mut BTreeSet<&'a str>,
    destinations: &mut BTreeSet<(&'a str, u16)>,
) -> Result<(), NetworkPolicyValidationError> {
    if rule.rule_id.is_empty()
        || rule.rule_id.len() > MAX_FORWARD_RULE_ID_BYTES
        || !rule.rule_id.bytes().all(|byte| byte.is_ascii_graphic())
    {
        return Err(NetworkPolicyValidationError::InvalidForwardRuleId);
    }
    if !rule_ids.insert(rule.rule_id.as_str()) {
        return Err(NetworkPolicyValidationError::DuplicateForwardRuleId(
            rule.rule_id.clone(),
        ));
    }
    let host = &rule.destination.exact_host;
    if rule.destination.path_prefix.is_some() {
        return Err(NetworkPolicyValidationError::ForwardRuleDestinationPathPrefixUnsupported);
    }
    if !policy_resolves_domain(policy, host) {
        return Err(
            NetworkPolicyValidationError::ForwardRuleDestinationNotAllowed(host.to_string()),
        );
    }
    if !destinations.insert((host.as_str(), rule.destination.port)) {
        return Err(
            NetworkPolicyValidationError::DuplicateForwardRuleDestination(format!(
                "{host}:{}",
                rule.destination.port
            )),
        );
    }
    if policy
        .network_credential_rules
        .iter()
        .any(|credential| credential.destination.exact_host == *host)
    {
        return Err(
            NetworkPolicyValidationError::ForwardRuleDestinationHasCredentialRule(host.to_string()),
        );
    }
    if policy
        .tls_interception_exemptions
        .iter()
        .any(|exemption| exemption.matches_domain_name(host))
    {
        return Err(NetworkPolicyValidationError::ForwardRuleDestinationExempt(
            host.to_string(),
        ));
    }
    Ok(())
}

/// Whether reserved DNS would answer for `domain`: any name not denied under
/// default allow, and only an explicitly allowed one under default deny.
fn policy_resolves_domain(policy: &NetworkPolicyV1, domain: &DomainName) -> bool {
    match policy.default_action() {
        EgressDefaultAction::Allow => !policy.denies_domain(domain),
        EgressDefaultAction::Deny => policy.explicitly_allows_domain_name(domain),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EffectiveNetworkPolicyRefScope {
    Template,
    Sandbox,
}

impl EffectiveNetworkPolicyRefScope {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Template => "template",
            Self::Sandbox => "sandbox",
        }
    }
}

impl fmt::Display for EffectiveNetworkPolicyRefScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for EffectiveNetworkPolicyRefScope {
    type Err = EffectiveNetworkPolicyRefParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "template" => Ok(Self::Template),
            "sandbox" => Ok(Self::Sandbox),
            _ => Err(EffectiveNetworkPolicyRefParseError::InvalidScope),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EffectiveNetworkPolicyRef {
    kind: EffectiveNetworkPolicyRefKind,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum EffectiveNetworkPolicyRefKind {
    Cluster {
        scope: EffectiveNetworkPolicyRefScope,
        owner: String,
        generation: u64,
        sha256: String,
    },
    Local {
        scope: EffectiveNetworkPolicyRefScope,
        owner: String,
        sha256: String,
    },
    NoIdentity,
}

impl EffectiveNetworkPolicyRef {
    pub fn cluster(
        scope: EffectiveNetworkPolicyRefScope,
        owner: impl Into<String>,
        generation: u64,
        sha256: impl Into<String>,
    ) -> Result<Self, EffectiveNetworkPolicyRefParseError> {
        let owner = owner.into();
        validate_policy_ref_owner(&owner)?;
        let sha256 = policy_ref_sha256(sha256.into())?;
        Ok(Self {
            kind: EffectiveNetworkPolicyRefKind::Cluster {
                scope,
                owner,
                generation,
                sha256,
            },
        })
    }

    pub fn local(
        scope: EffectiveNetworkPolicyRefScope,
        owner: impl Into<String>,
        sha256: impl Into<String>,
    ) -> Result<Self, EffectiveNetworkPolicyRefParseError> {
        let owner = owner.into();
        validate_policy_ref_owner(&owner)?;
        let sha256 = policy_ref_sha256(sha256.into())?;
        Ok(Self {
            kind: EffectiveNetworkPolicyRefKind::Local {
                scope,
                owner,
                sha256,
            },
        })
    }

    pub fn no_identity() -> Self {
        Self {
            kind: EffectiveNetworkPolicyRefKind::NoIdentity,
        }
    }

    pub fn authority_label(&self) -> &'static str {
        match &self.kind {
            EffectiveNetworkPolicyRefKind::Cluster { .. } => "cluster",
            EffectiveNetworkPolicyRefKind::Local { .. } => "local",
            EffectiveNetworkPolicyRefKind::NoIdentity => "no_identity",
        }
    }

    /// Whose policy this names, unless it names none.
    pub fn scope(&self) -> Option<EffectiveNetworkPolicyRefScope> {
        match &self.kind {
            EffectiveNetworkPolicyRefKind::Cluster { scope, .. }
            | EffectiveNetworkPolicyRefKind::Local { scope, .. } => Some(*scope),
            EffectiveNetworkPolicyRefKind::NoIdentity => None,
        }
    }

    /// The cluster-authority generation embedded in the ref, if any. Local and
    /// no-identity refs carry no generation.
    pub fn generation(&self) -> Option<u64> {
        match &self.kind {
            EffectiveNetworkPolicyRefKind::Cluster { generation, .. } => Some(*generation),
            EffectiveNetworkPolicyRefKind::Local { .. }
            | EffectiveNetworkPolicyRefKind::NoIdentity => None,
        }
    }

    /// The policy digest embedded in the ref, in lowercase hex. A no-identity
    /// ref names no policy and carries no digest.
    pub fn sha256(&self) -> Option<&str> {
        match &self.kind {
            EffectiveNetworkPolicyRefKind::Cluster { sha256, .. }
            | EffectiveNetworkPolicyRefKind::Local { sha256, .. } => Some(sha256),
            EffectiveNetworkPolicyRefKind::NoIdentity => None,
        }
    }

    /// Whether this ref is the placeholder `no-identity`, i.e. it names no
    /// concrete installed policy revision.
    pub fn is_no_identity(&self) -> bool {
        matches!(self.kind, EffectiveNetworkPolicyRefKind::NoIdentity)
    }
}

impl fmt::Display for EffectiveNetworkPolicyRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.kind {
            EffectiveNetworkPolicyRefKind::Cluster {
                scope,
                owner,
                generation,
                sha256,
            } => write!(
                f,
                "cluster:{scope}:{owner}:generation:{generation}:sha256:{sha256}"
            ),
            EffectiveNetworkPolicyRefKind::Local {
                scope,
                owner,
                sha256,
            } => write!(f, "local:{scope}:{owner}:sha256:{sha256}"),
            EffectiveNetworkPolicyRefKind::NoIdentity => f.write_str("no-identity"),
        }
    }
}

impl FromStr for EffectiveNetworkPolicyRef {
    type Err = EffectiveNetworkPolicyRefParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value.is_empty() {
            return Err(EffectiveNetworkPolicyRefParseError::Empty);
        }
        if value == "no-identity" {
            return Ok(Self::no_identity());
        }

        let parts = value.split(':').collect::<Vec<_>>();
        match parts.as_slice() {
            [
                "cluster",
                scope,
                owner,
                "generation",
                generation,
                "sha256",
                sha256,
            ] => {
                let scope = scope.parse()?;
                validate_policy_ref_owner(owner)?;
                let generation = generation
                    .parse::<u64>()
                    .map_err(|_| EffectiveNetworkPolicyRefParseError::InvalidGeneration)?;
                Ok(Self {
                    kind: EffectiveNetworkPolicyRefKind::Cluster {
                        scope,
                        owner: (*owner).to_string(),
                        generation,
                        sha256: policy_ref_sha256((*sha256).to_string())?,
                    },
                })
            }
            ["local", scope, owner, "sha256", sha256] => {
                let scope = scope.parse()?;
                validate_policy_ref_owner(owner)?;
                Ok(Self {
                    kind: EffectiveNetworkPolicyRefKind::Local {
                        scope,
                        owner: (*owner).to_string(),
                        sha256: policy_ref_sha256((*sha256).to_string())?,
                    },
                })
            }
            _ => Err(EffectiveNetworkPolicyRefParseError::InvalidFormat),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum EffectiveNetworkPolicyRefParseError {
    #[error("effective network policy ref is empty")]
    Empty,
    #[error("effective network policy ref has invalid format")]
    InvalidFormat,
    #[error("effective network policy ref has invalid scope")]
    InvalidScope,
    #[error("effective network policy ref owner is empty")]
    EmptyOwner,
    #[error("effective network policy ref generation is invalid")]
    InvalidGeneration,
    #[error("effective network policy ref sha256 digest is invalid")]
    InvalidSha256,
}

pub fn effective_network_policy_refs_match(installed: &str, expected: &str) -> bool {
    if expected.is_empty() {
        return true;
    }
    match (
        installed.parse::<EffectiveNetworkPolicyRef>(),
        expected.parse::<EffectiveNetworkPolicyRef>(),
    ) {
        (Ok(installed), Ok(expected)) => installed == expected,
        _ => false,
    }
}

pub fn effective_network_policy_ref_authority_label(policy_ref: &str) -> &'static str {
    if policy_ref.is_empty() {
        return "unknown";
    }
    policy_ref
        .parse::<EffectiveNetworkPolicyRef>()
        .map(|policy_ref| policy_ref.authority_label())
        .unwrap_or("unknown")
}

fn validate_policy_ref_owner(owner: &str) -> Result<(), EffectiveNetworkPolicyRefParseError> {
    if owner.is_empty() {
        Err(EffectiveNetworkPolicyRefParseError::EmptyOwner)
    } else if owner.contains(':') {
        Err(EffectiveNetworkPolicyRefParseError::InvalidFormat)
    } else {
        Ok(())
    }
}

/// `sha256` as a ref keeps it: 64 hex digits, in lowercase so that either
/// spelling of a digest names the same policy.
fn policy_ref_sha256(mut sha256: String) -> Result<String, EffectiveNetworkPolicyRefParseError> {
    if sha256.len() == 64 && sha256.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        sha256.make_ascii_lowercase();
        Ok(sha256)
    } else {
        Err(EffectiveNetworkPolicyRefParseError::InvalidSha256)
    }
}

impl TryFrom<&proto::NetworkPolicyV1> for NetworkPolicyV1 {
    type Error = NetworkPolicyProtoError;

    fn try_from(policy: &proto::NetworkPolicyV1) -> Result<Self, Self::Error> {
        let version = proto::NetworkPolicyVersion::try_from(policy.version)
            .unwrap_or(proto::NetworkPolicyVersion::Unspecified);
        match version {
            proto::NetworkPolicyVersion::V1 => {}
            proto::NetworkPolicyVersion::Unspecified => {
                return Err(NetworkPolicyProtoError::UnspecifiedVersion);
            }
        }
        let action = proto::EgressDefaultAction::try_from(policy.egress_default_action)
            .unwrap_or(proto::EgressDefaultAction::Unspecified);
        let default_action = match action {
            proto::EgressDefaultAction::Allow => EgressDefaultAction::Allow,
            proto::EgressDefaultAction::Deny => EgressDefaultAction::Deny,
            proto::EgressDefaultAction::Unspecified => {
                return Err(NetworkPolicyProtoError::UnspecifiedEgressDefaultAction);
            }
        };
        let allow = proto_destinations_to_common("allow", &policy.allow)?
            .into_iter()
            .zip(&policy.allow)
            .map(|(destination, value)| EgressAllowV1::from_proto_ports(destination, &value.ports))
            .collect::<Result<Vec<_>, _>>()
            .map_err(NetworkPolicyProtoError::from_validation_error)?;
        let deny = proto_destinations_to_common("deny", &policy.deny)?;
        let tls_interception_exemptions = proto_destinations_to_common(
            "tls_interception_exemptions",
            &policy.tls_interception_exemptions,
        )?;
        let tls_interception = match proto::TlsInterception::try_from(policy.tls_interception) {
            Ok(proto::TlsInterception::Unspecified | proto::TlsInterception::Off) => {
                TlsInterception::Off
            }
            Ok(proto::TlsInterception::On) => TlsInterception::On,
            Err(_) => return Err(NetworkPolicyProtoError::InvalidTlsInterception),
        };
        let mut network_credential_rules = policy
            .network_credential_rules
            .iter()
            .enumerate()
            .map(|(index, rule)| {
                NetworkCredentialRuleV1::try_from(rule).map_err(|error| {
                    NetworkPolicyProtoError::InvalidNetworkCredentialRule {
                        index,
                        message: error.to_string(),
                    }
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        validate_network_credential_policy(tls_interception, &mut network_credential_rules)
            .map_err(
                |error| NetworkPolicyProtoError::InvalidNetworkCredentialRule {
                    index: 0,
                    message: error.to_string(),
                },
            )?;
        let forward_rules = policy
            .egress_forward_rules
            .iter()
            .enumerate()
            .map(|(index, rule)| {
                EgressForwardRuleV1::try_from(rule).map_err(|error| {
                    NetworkPolicyProtoError::InvalidEgressForwardRule {
                        index,
                        message: error.to_string(),
                    }
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let endpoints = policy
            .exact_endpoints
            .iter()
            .map(|ep| {
                Ok::<_, NetworkPolicyProtoError>(ExactEndpointV1 {
                    host: ep
                        .host
                        .parse()
                        .map_err(|_| NetworkPolicyProtoError::InvalidEndpoint)?,
                    port: ep
                        .port
                        .try_into()
                        .map_err(|_| NetworkPolicyProtoError::InvalidEndpoint)?,
                    method: ep.method.clone(),
                    path: ep.path.clone(),
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut policy = EgressPolicyV1::new_with_allow(default_action, allow, deny)
            .map(|mut egress| {
                egress.exact_endpoints = endpoints;
                egress.forward_rules = forward_rules;
                Self {
                    version: NetworkPolicyVersion::V1,
                    egress,
                    tls_interception,
                    network_credential_rules,
                    tls_interception_exemptions,
                }
            })
            .map_err(NetworkPolicyProtoError::from_validation_error)?;
        validate_egress_forward_rules(&mut policy).map_err(|failure| {
            let message = failure.error.to_string();
            match failure.index {
                Some(index) => NetworkPolicyProtoError::InvalidEgressForwardRule { index, message },
                None => NetworkPolicyProtoError::InvalidEgressForwardRules { message },
            }
        })?;
        policy.validate_endpoint()?;
        Ok(policy)
    }
}

impl From<&NetworkPolicyV1> for proto::NetworkPolicyV1 {
    fn from(policy: &NetworkPolicyV1) -> Self {
        let egress_default_action = match policy.default_action() {
            EgressDefaultAction::Allow => proto::EgressDefaultAction::Allow,
            EgressDefaultAction::Deny => proto::EgressDefaultAction::Deny,
        };
        Self {
            version: proto::NetworkPolicyVersion::V1.into(),
            egress_default_action: egress_default_action.into(),
            allow: policy.egress.allow.iter().map(Into::into).collect(),
            deny: policy.egress.deny.iter().map(Into::into).collect(),
            tls_interception: match policy.tls_interception {
                // Keep the pre-field protobuf encoding for legacy policies.
                // Unspecified is defined to mean Off at this boundary.
                TlsInterception::Off => proto::TlsInterception::Unspecified,
                TlsInterception::On => proto::TlsInterception::On,
            }
            .into(),
            tls_interception_exemptions: policy
                .tls_interception_exemptions
                .iter()
                .map(Into::into)
                .collect(),
            network_credential_rules: policy
                .network_credential_rules
                .iter()
                .map(Into::into)
                .collect(),
            egress_forward_rules: policy.egress.forward_rules.iter().map(Into::into).collect(),
            exact_endpoints: policy
                .egress
                .exact_endpoints
                .iter()
                .map(|ep| proto::ExactEndpointV1 {
                    host: ep.host.to_string(),
                    port: ep.port.into(),
                    method: ep.method.clone(),
                    path: ep.path.clone(),
                })
                .collect(),
        }
    }
}

impl TryFrom<&proto::NetworkCredentialRuleV1> for NetworkCredentialRuleV1 {
    type Error = NetworkPolicyValidationError;

    fn try_from(rule: &proto::NetworkCredentialRuleV1) -> Result<Self, Self::Error> {
        let destination = credential_destination_from_proto(rule.destination.as_ref())?;
        let credential_header_bindings =
            credential_header_bindings_from_proto(&rule.credential_header_bindings)?;
        let supported_http_methods = rule
            .supported_http_methods
            .iter()
            .map(
                |method| match proto::NetworkCredentialHttpMethodV1::try_from(*method) {
                    Ok(proto::NetworkCredentialHttpMethodV1::Get) => {
                        Ok(NetworkCredentialHttpMethodV1::Get)
                    }
                    Ok(proto::NetworkCredentialHttpMethodV1::Post) => {
                        Ok(NetworkCredentialHttpMethodV1::Post)
                    }
                    Ok(proto::NetworkCredentialHttpMethodV1::Head) => {
                        Ok(NetworkCredentialHttpMethodV1::Head)
                    }
                    Ok(proto::NetworkCredentialHttpMethodV1::Unspecified) | Err(_) => {
                        Err(NetworkPolicyValidationError::InvalidNetworkCredentialHttpMethods)
                    }
                },
            )
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            rule_id: rule.rule_id.clone(),
            destination,
            credential_header_bindings,
            supported_http_methods,
        })
    }
}

impl From<&NetworkCredentialRuleV1> for proto::NetworkCredentialRuleV1 {
    fn from(rule: &NetworkCredentialRuleV1) -> Self {
        Self {
            rule_id: rule.rule_id.clone(),
            destination: Some(credential_destination_to_proto(&rule.destination)),
            credential_header_bindings: credential_header_bindings_to_proto(
                &rule.credential_header_bindings,
            ),
            supported_http_methods: rule
                .supported_http_methods
                .iter()
                .map(|method| {
                    (match method {
                        NetworkCredentialHttpMethodV1::Get => {
                            proto::NetworkCredentialHttpMethodV1::Get
                        }
                        NetworkCredentialHttpMethodV1::Post => {
                            proto::NetworkCredentialHttpMethodV1::Post
                        }
                        NetworkCredentialHttpMethodV1::Head => {
                            proto::NetworkCredentialHttpMethodV1::Head
                        }
                    }) as i32
                })
                .collect(),
        }
    }
}

fn credential_destination_from_proto(
    destination: Option<&proto::NetworkCredentialDestinationV1>,
) -> Result<NetworkCredentialDestinationV1, NetworkPolicyValidationError> {
    let destination =
        destination.ok_or(NetworkPolicyValidationError::InvalidNetworkCredentialPathPrefix)?;
    NetworkCredentialDestinationV1::new(
        destination.exact_host.parse()?,
        destination.port,
        destination.path_prefix.clone(),
    )
}

fn credential_destination_to_proto(
    destination: &NetworkCredentialDestinationV1,
) -> proto::NetworkCredentialDestinationV1 {
    proto::NetworkCredentialDestinationV1 {
        exact_host: destination.exact_host.to_string(),
        port: (!network_credential_port_is_default(&destination.port))
            .then_some(u32::from(destination.port)),
        path_prefix: destination.path_prefix.clone(),
    }
}

fn credential_header_bindings_from_proto(
    bindings: &[proto::CredentialHeaderBindingV1],
) -> Result<Vec<CredentialHeaderBindingV1>, NetworkPolicyValidationError> {
    bindings
        .iter()
        .map(|binding| {
            let reference_id = uuid::Uuid::parse_str(&binding.credential_reference_id)
                .map_err(|_| NetworkPolicyValidationError::InvalidCredentialReferenceId)?;
            Ok(CredentialHeaderBindingV1 {
                header_name: binding.header_name.clone(),
                credential_reference_id: reference_id,
            })
        })
        .collect()
}

fn credential_header_bindings_to_proto(
    bindings: &[CredentialHeaderBindingV1],
) -> Vec<proto::CredentialHeaderBindingV1> {
    bindings
        .iter()
        .map(|binding| proto::CredentialHeaderBindingV1 {
            header_name: binding.header_name.clone(),
            credential_reference_id: binding.credential_reference_id.to_string(),
        })
        .collect()
}

impl TryFrom<&proto::EgressForwardRuleV1> for EgressForwardRuleV1 {
    type Error = NetworkPolicyValidationError;

    fn try_from(rule: &proto::EgressForwardRuleV1) -> Result<Self, Self::Error> {
        let target = rule
            .target
            .as_ref()
            .ok_or(NetworkPolicyValidationError::MissingForwardTarget)?;
        Ok(Self {
            rule_id: rule.rule_id.clone(),
            destination: credential_destination_from_proto(rule.destination.as_ref())?,
            target: EgressForwardTargetV1::new(
                target.host.parse()?,
                Some(target.port),
                (!target.path_prefix.is_empty()).then(|| target.path_prefix.clone()),
            )?,
            credential_header_bindings: credential_header_bindings_from_proto(
                &rule.credential_header_bindings,
            )?,
        })
    }
}

impl From<&EgressForwardRuleV1> for proto::EgressForwardRuleV1 {
    fn from(rule: &EgressForwardRuleV1) -> Self {
        Self {
            rule_id: rule.rule_id.clone(),
            destination: Some(credential_destination_to_proto(&rule.destination)),
            target: Some(proto::EgressForwardTargetV1 {
                host: rule.target.host.to_string(),
                // Zero means 443, so the default is left out as it is in JSON.
                port: if rule.target.port == DEFAULT_NETWORK_CREDENTIAL_PORT {
                    0
                } else {
                    u32::from(rule.target.port)
                },
                path_prefix: rule.target.path_prefix.clone().unwrap_or_default(),
            }),
            credential_header_bindings: credential_header_bindings_to_proto(
                &rule.credential_header_bindings,
            ),
        }
    }
}

impl NetworkPolicyProtoError {
    fn from_validation_error(error: NetworkPolicyValidationError) -> Self {
        Self::InvalidDestination {
            field: "policy",
            index: 0,
            message: error.to_string(),
        }
    }
}

fn proto_destinations_to_common(
    field: &'static str,
    values: &[proto::EgressDestinationV1],
) -> Result<Vec<EgressDestinationV1>, NetworkPolicyProtoError> {
    values
        .iter()
        .enumerate()
        .map(|(index, value)| {
            if field != "allow" && !value.ports.is_empty() {
                return Err(NetworkPolicyProtoError::InvalidDestination {
                    field,
                    index,
                    message: "ports are only supported on allow entries".to_owned(),
                });
            }
            EgressDestinationV1::try_from(value).map_err(|error| match error {
                ProtoDestinationError::MissingDestination => {
                    NetworkPolicyProtoError::MissingDestination { field, index }
                }
                ProtoDestinationError::Invalid(message) => {
                    NetworkPolicyProtoError::InvalidDestination {
                        field,
                        index,
                        message,
                    }
                }
            })
        })
        .collect()
}

impl Default for NetworkPolicyV1 {
    fn default() -> Self {
        Self::deny_all()
    }
}

#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EgressPolicyV1 {
    pub default_action: EgressDefaultAction,
    #[cfg_attr(feature = "serde", serde(default))]
    pub allow: Vec<EgressAllowV1>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub deny: Vec<EgressDestinationV1>,
    /// Omitted when empty so policies without rules keep their bytes and hash.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Vec::is_empty")
    )]
    pub forward_rules: Vec<EgressForwardRuleV1>,
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Vec::is_empty")
    )]
    pub exact_endpoints: Vec<ExactEndpointV1>,
}

#[cfg_attr(
    feature = "serde",
    derive(Serialize, Deserialize),
    serde(deny_unknown_fields)
)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExactEndpointV1 {
    pub host: DomainName,
    pub port: u16,
    pub method: String,
    pub path: String,
}

impl EgressPolicyV1 {
    pub fn new(
        default_action: EgressDefaultAction,
        allow: Vec<EgressDestinationV1>,
        deny: Vec<EgressDestinationV1>,
    ) -> Result<Self, NetworkPolicyValidationError> {
        Self::new_with_allow(
            default_action,
            allow.into_iter().map(Into::into).collect(),
            deny,
        )
    }

    pub fn new_with_allow(
        default_action: EgressDefaultAction,
        allow: Vec<EgressAllowV1>,
        deny: Vec<EgressDestinationV1>,
    ) -> Result<Self, NetworkPolicyValidationError> {
        egress_allow::validate(default_action, &allow)?;
        Ok(Self {
            default_action,
            allow,
            deny,
            forward_rules: Vec::new(),
            exact_endpoints: Vec::new(),
        })
    }

    pub fn allow_all() -> Self {
        Self {
            default_action: EgressDefaultAction::Allow,
            allow: Vec::new(),
            deny: Vec::new(),
            forward_rules: Vec::new(),
            exact_endpoints: Vec::new(),
        }
    }

    pub fn deny_all() -> Self {
        Self {
            default_action: EgressDefaultAction::Deny,
            allow: Vec::new(),
            deny: Vec::new(),
            forward_rules: Vec::new(),
            exact_endpoints: Vec::new(),
        }
    }

    pub fn allow_counts(&self) -> EgressDestinationCounts {
        EgressDestinationCounts::of(self.allow.iter().map(EgressAllowV1::destination))
    }

    pub fn deny_counts(&self) -> EgressDestinationCounts {
        EgressDestinationCounts::of(&self.deny)
    }
}

/// Per-class rule counts for one direction (allow or deny) of an egress
/// policy. Bounded and low-cardinality by construction, so it is safe to
/// attach to policy update/hydration logs where the full destination lists
/// would not be.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct EgressDestinationCounts {
    pub total: usize,
    pub ips: usize,
    pub cidrs: usize,
    pub domains: usize,
    pub wildcard_domains: usize,
}

impl EgressDestinationCounts {
    pub fn of<'a>(rules: impl IntoIterator<Item = &'a EgressDestinationV1>) -> Self {
        let mut counts = Self::default();
        for rule in rules {
            counts.total += 1;
            match rule {
                EgressDestinationV1::Ip(_) => counts.ips += 1,
                EgressDestinationV1::Cidr(_) => counts.cidrs += 1,
                EgressDestinationV1::Domain(_) => counts.domains += 1,
                EgressDestinationV1::WildcardDomain(_) => counts.wildcard_domains += 1,
            }
        }
        counts
    }
}

#[cfg(feature = "serde")]
impl<'de> Deserialize<'de> for EgressPolicyV1 {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Helper {
            default_action: EgressDefaultAction,
            #[serde(default)]
            allow: Vec<EgressAllowV1>,
            #[serde(default)]
            deny: Vec<EgressDestinationV1>,
            #[serde(default)]
            forward_rules: Vec<EgressForwardRuleV1>,
            #[serde(default)]
            exact_endpoints: Vec<ExactEndpointV1>,
        }

        let helper = Helper::deserialize(deserializer)?;
        let mut egress =
            EgressPolicyV1::new_with_allow(helper.default_action, helper.allow, helper.deny)
                .map_err(de::Error::custom)?;
        egress.forward_rules = helper.forward_rules;
        egress.exact_endpoints = helper.exact_endpoints;
        Ok(egress)
    }
}

#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum EgressDefaultAction {
    Allow,
    #[default]
    Deny,
}

impl EgressDefaultAction {
    pub const fn allows_egress(self) -> bool {
        matches!(self, Self::Allow)
    }
}

#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EgressDestinationV1 {
    Ip(IpAddr),
    Cidr(IpCidr),
    Domain(DomainName),
    WildcardDomain(WildcardDomainName),
}

impl EgressDestinationV1 {
    pub fn matches_ip(&self, ip: IpAddr) -> bool {
        let ip = normalize_ip(ip);
        match self {
            Self::Ip(rule_ip) => normalize_ip(*rule_ip) == ip,
            Self::Cidr(cidr) => cidr.contains(ip),
            Self::Domain(_) | Self::WildcardDomain(_) => false,
        }
    }

    pub fn matches_domain(&self, domain: &str) -> bool {
        domain
            .parse::<DomainName>()
            .is_ok_and(|domain| self.matches_domain_name(&domain))
    }

    pub fn matches_domain_name(&self, domain: &DomainName) -> bool {
        match self {
            Self::Domain(rule) => rule == domain,
            Self::WildcardDomain(rule) => rule.matches_domain_name(domain),
            Self::Ip(_) | Self::Cidr(_) => false,
        }
    }
}

impl fmt::Display for EgressDestinationV1 {
    /// Canonical textual form of the destination (the inner value's `Display`).
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ip(ip) => write!(formatter, "{ip}"),
            Self::Cidr(cidr) => write!(formatter, "{cidr}"),
            Self::Domain(domain) => write!(formatter, "{domain}"),
            Self::WildcardDomain(domain) => write!(formatter, "{domain}"),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ProtoDestinationError {
    #[error("destination oneof has no variant set")]
    MissingDestination,
    #[error("invalid destination: {0}")]
    Invalid(String),
}

impl TryFrom<&proto::EgressDestinationV1> for EgressDestinationV1 {
    type Error = ProtoDestinationError;

    fn try_from(value: &proto::EgressDestinationV1) -> Result<Self, Self::Error> {
        use proto::egress_destination_v1::Destination;

        match value.destination.as_ref() {
            Some(Destination::Ip(value)) => value
                .parse::<IpAddr>()
                .map(Self::Ip)
                .map_err(|error| ProtoDestinationError::Invalid(error.to_string())),
            Some(Destination::Cidr(value)) => value
                .parse::<IpCidr>()
                .map(Self::Cidr)
                .map_err(|error| ProtoDestinationError::Invalid(error.to_string())),
            Some(Destination::Domain(value)) => value
                .parse::<DomainName>()
                .map(Self::Domain)
                .map_err(|error| ProtoDestinationError::Invalid(error.to_string())),
            Some(Destination::WildcardDomain(value)) => value
                .parse::<WildcardDomainName>()
                .map(Self::WildcardDomain)
                .map_err(|error| ProtoDestinationError::Invalid(error.to_string())),
            None => Err(ProtoDestinationError::MissingDestination),
        }
    }
}

impl From<&EgressDestinationV1> for proto::EgressDestinationV1 {
    fn from(value: &EgressDestinationV1) -> Self {
        use proto::egress_destination_v1::Destination;

        let destination = match value {
            EgressDestinationV1::Ip(ip) => Destination::Ip(ip.to_string()),
            EgressDestinationV1::Cidr(cidr) => Destination::Cidr(cidr.to_string()),
            EgressDestinationV1::Domain(domain) => Destination::Domain(domain.to_string()),
            EgressDestinationV1::WildcardDomain(domain) => {
                Destination::WildcardDomain(domain.to_string())
            }
        };
        Self {
            destination: Some(destination),
            ports: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests;

pub mod slot_dhcp;

pub mod guest_link;
