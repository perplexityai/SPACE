//! Translates an OpenShell `SandboxPolicy` into the
//! SPACE network policy that enforces it.
//!
//! SPACE enforces egress per sandbox: default deny plus an allow list of
//! exact domains and IPs on the requested ports. Two additions are possible:
//! - A domain allow also allows the guest's static DNS resolvers on port 53. The
//!   SPACE gateway learns which IPs belong to an allowed domain from the DNS
//!   answers the guest receives, and the guest image resolves through
//!   [`GUEST_DNS_RESOLVERS`].
//! - The operator's baseline, if any, is allowed in every policy without HTTP
//!   rules, including an empty one, along with the resolvers. Each entry is
//!   an exact domain or a `*.` wildcard on one port, 443 unless it names one.
//!   Sandbox tools that download their binaries on first use otherwise hang
//!   on dropped DNS and TCP under deny-all.
//!
//! HTTP rules: a `protocol: rest`, enforce-mode endpoint on port
//! 443 with `rules: [{allow: {method, path}}]` becomes one SPACE exact
//! endpoint per rule (GET or POST, literal path), with TLS interception on.
//! SPACE resolves exact-endpoint hosts itself, so no resolver is opened. A
//! SPACE policy with exact endpoints admits no other grants, so the baseline
//! is left out with a note, and:
//! - an L4 allow for a host that also has HTTP rules is dropped with a note;
//!   the HTTP rules win and the host is not opened wholesale;
//! - an L4 allow for any other host alongside HTTP rules rejects the policy.
//!
//! Only sandbox-wide rules (no binary selectors or the unrestricted `/**`)
//! are supported. Unsupported policy sections reject the entire policy.

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};
use std::str::FromStr;

use pplx_space_net_common::{
    DomainName, EgressAllowV1, EgressDefaultAction, EgressDestinationV1, EgressPolicyV1,
    ExactEndpointV1, NetworkPolicyV1, PortRange, TlsInterception, WildcardDomainName,
};
use pplx_space_openshell_protocol::openshell::sandbox::v1::{
    L7Allow, L7Rule, NetworkEndpoint, NetworkEnforcementMode, NetworkPolicyRule, NetworkTlsMode,
    SandboxPolicy,
};

/// The most exact endpoints one SPACE policy admits.
pub const MAX_EXACT_ENDPOINTS: usize = 64;
/// The only port SPACE exact endpoints match.
const HTTPS_PORT: u32 = 443;
/// Longest path SPACE admits in an exact endpoint.
const MAX_PATH_LEN: usize = 2048;

/// The static resolvers in the SPACE guest images' `/etc/resolv.conf`.
pub const GUEST_DNS_RESOLVERS: [IpAddr; 2] = [
    IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8)),
    IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1)),
];

/// The SPACE network policy for one OpenShell policy, and what the
/// translation had to approximate or leave out.
#[derive(Debug, Clone, PartialEq)]
pub struct Translation {
    pub policy: NetworkPolicyV1,
    pub notes: Vec<String>,
}

/// The OpenShell policy asks for something SPACE cannot enforce.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("OpenShell policy cannot be enforced by SPACE: {0}")]
pub struct Untranslatable(pub String);

/// One operator baseline entry: `host` opens port 443 and `host:port` opens
/// that port. The host is an exact domain or a `*.example.com` wildcard,
/// which in SPACE covers every subdomain at any depth but not the apex.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BaselineAllow {
    pub destination: EgressDestinationV1,
    pub port: u16,
}

impl FromStr for BaselineAllow {
    type Err = String;

    fn from_str(entry: &str) -> Result<Self, Self::Err> {
        let (host, port) = match entry.rsplit_once(':') {
            None => (entry, 443),
            Some((host, port)) => match port.parse::<u16>() {
                Ok(port) if port != 0 => (host, port),
                _ => return Err(format!("{entry}: port must be 1 to 65535")),
            },
        };
        let destination = if host.starts_with("*.") {
            host.parse::<WildcardDomainName>()
                .map(EgressDestinationV1::WildcardDomain)
        } else {
            host.parse::<DomainName>().map(EgressDestinationV1::Domain)
        }
        .map_err(|error| format!("{entry}: {error}"))?;
        Ok(Self { destination, port })
    }
}

/// Translates `policy`; no policy, or one without network rules, denies all
/// egress except `baseline`.
pub fn translate(
    policy: Option<&SandboxPolicy>,
    baseline: &[BaselineAllow],
) -> Result<Translation, Untranslatable> {
    let mut notes = Vec::new();
    let mut grants = Grants::default();
    if let Some(policy) = policy {
        reject_unsupported_sections(policy)?;
        let rules: BTreeMap<_, _> = policy.network_policies.iter().collect();
        for (key, rule) in rules {
            translate_rule(key, rule, &mut grants)?;
        }
    }
    let mut network = NetworkPolicyV1::deny_all();
    if grants.exact.is_empty() {
        network.egress = EgressPolicyV1::new_with_allow(
            EgressDefaultAction::Deny,
            host_allows(grants.hosts, baseline, &mut notes)?,
            Vec::new(),
        )
        .map_err(|error| Untranslatable(error.to_string()))?;
    } else {
        for (key, host, _) in grants.hosts {
            match host {
                EgressDestinationV1::Domain(domain)
                    if grants.exact.iter().any(|endpoint| endpoint.host == domain) =>
                {
                    notes.push(format!(
                        "network_policies.{key}: {domain} host allow dropped; its HTTP rules \
                         decide what is allowed"
                    ));
                }
                other => {
                    return Err(Untranslatable(format!(
                        "network_policies.{key}: SPACE cannot combine a host allow ({}) with \
                         HTTP rules in one policy",
                        destination_label(&other)
                    )));
                }
            }
        }
        if grants.exact.len() > MAX_EXACT_ENDPOINTS {
            return Err(Untranslatable(format!(
                "{} HTTP rules exceed the SPACE limit of {MAX_EXACT_ENDPOINTS}",
                grants.exact.len()
            )));
        }
        if !baseline.is_empty() {
            let hosts: Vec<_> = baseline
                .iter()
                .map(|entry| format!("{}:{}", entry.destination, entry.port))
                .collect();
            notes.push(format!(
                "baseline {hosts:?} not allowed: SPACE cannot combine host allows \
                 with HTTP rules"
            ));
        }
        network.egress.exact_endpoints = grants.exact;
        network.tls_interception = TlsInterception::On;
    }
    Ok(Translation {
        policy: network,
        notes,
    })
}

/// What the network rules grant, before they are combined.
#[derive(Default)]
struct Grants {
    /// L4 allows with the rule key that asked for each.
    hosts: Vec<(String, EgressDestinationV1, Vec<PortRange>)>,
    /// HTTP rules, without duplicates.
    exact: Vec<ExactEndpointV1>,
}

/// The allow list for a policy with only host allows: the guest resolvers
/// when a domain must resolve, the baseline, then the hosts.
fn host_allows(
    hosts: Vec<(String, EgressDestinationV1, Vec<PortRange>)>,
    baseline: &[BaselineAllow],
    notes: &mut Vec<String>,
) -> Result<Vec<EgressAllowV1>, Untranslatable> {
    let mut entries: Vec<(EgressDestinationV1, Vec<PortRange>)> = Vec::new();
    let mut add = |destination, ports: Vec<PortRange>| {
        if let Some((_, current)) = entries.iter_mut().find(|(host, _)| *host == destination) {
            current.extend(ports);
        } else {
            entries.push((destination, ports));
        }
    };
    if !baseline.is_empty()
        || hosts
            .iter()
            .any(|(_, host, _)| matches!(host, EgressDestinationV1::Domain(_)))
    {
        notes.push(format!(
            "allowing the guest DNS resolvers {GUEST_DNS_RESOLVERS:?} on port 53 so allowed domains resolve"
        ));
        for ip in GUEST_DNS_RESOLVERS {
            add(
                EgressDestinationV1::Ip(ip),
                vec![PortRange::new(53, 53).expect("valid DNS port")],
            );
        }
    }
    for entry in baseline {
        add(
            entry.destination.clone(),
            vec![PortRange::new(entry.port, entry.port).expect("nonzero baseline port")],
        );
    }
    for (_, host, ports) in hosts {
        add(host, ports);
    }
    entries
        .into_iter()
        .map(|(host, ports)| {
            EgressAllowV1::with_ports(host, ports)
                .map_err(|error| Untranslatable(error.to_string()))
        })
        .collect()
}

fn destination_label(destination: &EgressDestinationV1) -> String {
    serde_json::to_string(destination).unwrap_or_else(|_| format!("{destination:?}"))
}

fn reject_unsupported_sections(policy: &SandboxPolicy) -> Result<(), Untranslatable> {
    let unsupported = [
        (
            "network_middlewares",
            !policy.network_middlewares.is_empty(),
        ),
        ("cedar_policy", policy.cedar_policy.is_some()),
        ("filesystem", policy.filesystem.is_some()),
        ("landlock", policy.landlock.is_some()),
        ("process", policy.process.is_some()),
        (
            "provider_credential_rules",
            !policy.provider_credential_rules.is_empty(),
        ),
        ("endpoint_settings", !policy.endpoint_settings.is_empty()),
    ];
    match unsupported.iter().find(|(_, present)| *present) {
        Some((section, _)) => Err(Untranslatable(format!("{section} is not supported"))),
        None => Ok(()),
    }
}

fn translate_rule(
    key: &str,
    rule: &NetworkPolicyRule,
    grants: &mut Grants,
) -> Result<(), Untranslatable> {
    let refuse = |reason: String| Untranslatable(format!("network_policies.{key}: {reason}"));
    if rule.binaries.iter().any(|binary| binary.path != "/**") {
        return Err(refuse(
            "specific binaries are not supported; grants apply to the whole sandbox".into(),
        ));
    }
    for endpoint in &rule.endpoints {
        if endpoint.protocol == "rest" {
            for exact in exact_endpoints(endpoint).map_err(refuse)? {
                if !grants.exact.contains(&exact) {
                    grants.exact.push(exact);
                }
            }
            continue;
        }
        let destination = destination(endpoint).map_err(refuse)?;
        let ports = l4_ports(endpoint).map_err(refuse)?;
        grants.hosts.push((key.to_owned(), destination, ports));
    }
    Ok(())
}

/// The SPACE exact endpoints for a `protocol: rest` endpoint: one per allow
/// rule. Anything beyond enforce mode, port 443, inspected TLS and literal
/// GET/POST paths is refused.
fn exact_endpoints(endpoint: &NetworkEndpoint) -> Result<Vec<ExactEndpointV1>, String> {
    let host = endpoint.host.trim();
    if endpoint.enforcement() != NetworkEnforcementMode::Enforce {
        return Err(format!("{host}: HTTP rules need enforcement: enforce"));
    }
    if endpoint.tls() != NetworkTlsMode::Unspecified {
        return Err(format!(
            "{host}: HTTP rules need TLS inspection; tls must be unset"
        ));
    }
    if endpoint.port != HTTPS_PORT || !endpoint.ports.iter().all(|port| *port == HTTPS_PORT) {
        return Err(format!("{host}: HTTP rules are supported on port 443 only"));
    }
    let rules_only = NetworkEndpoint {
        host: endpoint.host.clone(),
        port: endpoint.port,
        ports: endpoint.ports.clone(),
        protocol: endpoint.protocol.clone(),
        tls: endpoint.tls,
        enforcement: endpoint.enforcement,
        rules: endpoint.rules.clone(),
        advisor_proposed: endpoint.advisor_proposed,
        ..Default::default()
    };
    if *endpoint != rules_only {
        return Err(format!(
            "{host}: only host, port 443 and allow rules are supported for HTTP (no deny \
             rules, access presets, allowed_ips, paths or credentials)"
        ));
    }
    if endpoint.rules.is_empty() {
        return Err(format!(
            "{host}: an HTTP endpoint needs at least one allow rule"
        ));
    }
    if host.parse::<IpAddr>().is_ok() || host.starts_with("*.") {
        return Err(format!("{host}: HTTP rules need an exact domain name"));
    }
    let domain = host
        .parse::<DomainName>()
        .map_err(|error| format!("{host}: {error}"))?;
    endpoint
        .rules
        .iter()
        .map(|rule| {
            let (method, path) = allow_rule(rule).map_err(|reason| format!("{host}: {reason}"))?;
            Ok(ExactEndpointV1 {
                host: domain.clone(),
                port: 443,
                method,
                path,
            })
        })
        .collect()
}

/// The method and path of one literal allow rule.
fn allow_rule(rule: &L7Rule) -> Result<(String, String), String> {
    let allow = rule.allow.as_ref().ok_or("a rule without allow")?;
    let literal = L7Allow {
        method: allow.method.clone(),
        path: allow.path.clone(),
        ..Default::default()
    };
    if *allow != literal {
        return Err(
            "only method and path are supported in an allow rule (no query, command or \
             GraphQL matchers)"
                .to_owned(),
        );
    }
    let method = allow.method.trim();
    if !matches!(method, "GET" | "POST") {
        return Err(format!(
            "method {method:?} is not supported; use GET or POST"
        ));
    }
    let path = allow.path.as_str();
    if !path.starts_with('/')
        || path.len() > MAX_PATH_LEN
        || path.contains("//")
        || path.split('/').any(|segment| matches!(segment, "." | ".."))
        || !path
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"/._~-".contains(&byte))
    {
        return Err(format!(
            "path {path:?} must be a literal absolute path of letters, digits and /._~- \
             (no globs, query, empty or dot segments)"
        ));
    }
    Ok((method.to_owned(), path.to_owned()))
}

/// A nonempty repeated selector takes precedence over the legacy scalar.
fn l4_ports(endpoint: &NetworkEndpoint) -> Result<Vec<PortRange>, String> {
    let ports = if endpoint.ports.is_empty() {
        std::slice::from_ref(&endpoint.port)
    } else {
        &endpoint.ports
    };
    ports
        .iter()
        .map(|&port| {
            u16::try_from(port)
                .ok()
                .and_then(|p| PortRange::new(p, p))
                .ok_or_else(|| format!("{}: port must be in 1..=65535, got {port}", endpoint.host))
        })
        .collect()
}

/// The SPACE destination for an L4 endpoint.
fn destination(endpoint: &NetworkEndpoint) -> Result<EgressDestinationV1, String> {
    let host = endpoint.host.trim();
    if !matches!(endpoint.protocol.as_str(), "" | "tcp") {
        return Err(format!(
            "{host}: protocol {:?} is not supported; use tcp or rest",
            endpoint.protocol
        ));
    }
    if !matches!(
        endpoint.enforcement(),
        NetworkEnforcementMode::Unspecified | NetworkEnforcementMode::Enforce
    ) {
        return Err(format!("{host}: only enforce mode is supported"));
    }
    if !matches!(
        endpoint.tls(),
        NetworkTlsMode::Unspecified | NetworkTlsMode::Skip
    ) {
        return Err(format!("{host}: TLS termination is not supported"));
    }
    let l4_only = NetworkEndpoint {
        host: endpoint.host.clone(),
        port: endpoint.port,
        ports: endpoint.ports.clone(),
        protocol: endpoint.protocol.clone(),
        tls: endpoint.tls,
        enforcement: endpoint.enforcement,
        advisor_proposed: endpoint.advisor_proposed,
        ..Default::default()
    };
    if *endpoint != l4_only {
        return Err(format!(
            "{host}: only host, port(s) and protocol tcp are supported (no L7 rules, \
             access presets, allowed_ips, paths or credentials)"
        ));
    }
    if host.is_empty() {
        return Err("endpoint has no host".to_owned());
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(EgressDestinationV1::Ip(ip));
    }
    // OpenShell's * matches one label; SPACE wildcards span multiple labels.
    if host.contains('*') {
        return Err(format!("{host}: wildcard hosts are not supported"));
    }
    host.parse::<DomainName>()
        .map(EgressDestinationV1::Domain)
        .map_err(|error| format!("{host}: {error}"))
}

#[cfg(test)]
mod tests;
