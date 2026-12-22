//! Translates an OpenShell `SandboxPolicy` into the
//! SPACE network policy that enforces it.
//!
//! SPACE enforces egress per sandbox: default deny plus an allow list of
//! domains, wildcard domains and IPs. A translation never grants more than
//! the OpenShell policy asks for, with two exceptions it states in its
//! notes:
//! - SPACE egress has no port selector, so an allowed `host:port` is allowed
//!   on every port.
//! - A domain allow also allows the guest's static DNS resolvers by IP. The
//!   SPACE gateway learns which IPs belong to an allowed domain from the DNS
//!   answers the guest receives, and the guest image resolves through
//!   [`GUEST_DNS_RESOLVERS`].
//! - The operator's baseline domains, if any, are allowed in every policy
//!   without HTTP rules, including an empty one, along with the resolvers.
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
//! Per-binary rules (`binaries`) cannot be expressed per sandbox and are
//! ignored with a note; they are deferred. Everything else the SPACE policy
//! cannot express (other L7 protocols, globs, deny rules, access presets,
//! audit mode, TLS skip on HTTP rules, credential injection, middlewares,
//! Cedar) rejects the whole policy, so a policy is never silently widened.
//!
//! Filesystem, Landlock and process settings are not network policy; they
//! are reported in the notes and not applied.

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};

use pplx_space_net_common::{
    DomainName, EgressDefaultAction, EgressDestinationV1, EgressPolicyV1, ExactEndpointV1,
    NetworkPolicyV1, TlsInterception, WildcardDomainName,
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

/// Translates `policy`; no policy, or one without network rules, denies all
/// egress except `baseline`.
pub fn translate(
    policy: Option<&SandboxPolicy>,
    baseline: &[DomainName],
) -> Result<Translation, Untranslatable> {
    let mut notes = Vec::new();
    let mut grants = Grants::default();
    if let Some(policy) = policy {
        reject_unsupported_sections(policy)?;
        note_unapplied_sections(policy, &mut notes);
        let rules: BTreeMap<_, _> = policy.network_policies.iter().collect();
        for (key, rule) in rules {
            translate_rule(key, rule, &mut grants, &mut notes)?;
        }
    }
    let mut network = NetworkPolicyV1::deny_all();
    if grants.exact.is_empty() {
        network.egress = EgressPolicyV1::new(
            EgressDefaultAction::Deny,
            host_allows(grants.hosts, baseline, &mut notes),
            Vec::new(),
        )
        .map_err(|error| Untranslatable(error.to_string()))?;
    } else {
        for (key, host) in grants.hosts {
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
            notes.push(format!(
                "baseline domains {baseline:?} not allowed: SPACE cannot combine host allows \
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
    hosts: Vec<(String, EgressDestinationV1)>,
    /// HTTP rules, without duplicates.
    exact: Vec<ExactEndpointV1>,
}

/// The allow list for a policy with only host allows: the guest resolvers
/// when a domain must resolve, the baseline, then the hosts.
fn host_allows(
    hosts: Vec<(String, EgressDestinationV1)>,
    baseline: &[DomainName],
    notes: &mut Vec<String>,
) -> Vec<EgressDestinationV1> {
    let mut allow: Vec<EgressDestinationV1> = Vec::new();
    if !baseline.is_empty() || hosts.iter().any(|(_, host)| is_domain(host)) {
        notes.push(format!(
            "allowing the guest DNS resolvers {GUEST_DNS_RESOLVERS:?} so allowed domains resolve"
        ));
        allow.extend(GUEST_DNS_RESOLVERS.map(EgressDestinationV1::Ip));
    }
    allow.extend(baseline.iter().cloned().map(EgressDestinationV1::Domain));
    for (_, host) in hosts {
        if !allow.contains(&host) {
            allow.push(host);
        }
    }
    allow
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
        (
            "cedar_policy",
            policy
                .cedar_policy
                .as_ref()
                .is_some_and(|cedar| !cedar.source.trim().is_empty()),
        ),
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

fn note_unapplied_sections(policy: &SandboxPolicy, notes: &mut Vec<String>) {
    for (section, present) in [
        ("filesystem", policy.filesystem.is_some()),
        ("landlock", policy.landlock.is_some()),
        ("process", policy.process.is_some()),
    ] {
        if present {
            notes.push(format!(
                "{section} settings are not network policy; not applied"
            ));
        }
    }
}

fn translate_rule(
    key: &str,
    rule: &NetworkPolicyRule,
    grants: &mut Grants,
    notes: &mut Vec<String>,
) -> Result<(), Untranslatable> {
    if !rule.binaries.is_empty() {
        notes.push(format!(
            "network_policies.{key}: binaries ignored; SPACE applies the rule to the whole sandbox"
        ));
    }
    let refuse = |reason: String| Untranslatable(format!("network_policies.{key}: {reason}"));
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
        notes.push(format!(
            "network_policies.{key}: {} allowed on all ports; SPACE egress has no port selector",
            endpoint.host
        ));
        grants.hosts.push((key.to_owned(), destination));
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

/// The SPACE destination for an L4 endpoint. Anything beyond host, ports,
/// protocol `tcp` and enforce mode is refused.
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
    if host.starts_with("*.") {
        return host
            .parse::<WildcardDomainName>()
            .map(EgressDestinationV1::WildcardDomain)
            .map_err(|error| format!("{host}: {error}"));
    }
    host.parse::<DomainName>()
        .map(EgressDestinationV1::Domain)
        .map_err(|error| format!("{host}: {error}"))
}

fn is_domain(destination: &EgressDestinationV1) -> bool {
    matches!(
        destination,
        EgressDestinationV1::Domain(_) | EgressDestinationV1::WildcardDomain(_)
    )
}

#[cfg(test)]
mod tests;
