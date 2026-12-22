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
//!
//! Per-binary rules (`binaries`) cannot be expressed per sandbox and are
//! ignored with a note; they are deferred. Everything else the SPACE policy
//! cannot express (L7 protocols and rules, access presets, audit mode,
//! credential injection, middlewares, Cedar) rejects the whole policy, so a
//! policy is never silently widened.
//!
//! Filesystem, Landlock and process settings are not network policy; they
//! are reported in the notes and not applied.

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};

use pplx_space_net_common::{
    DomainName, EgressDefaultAction, EgressDestinationV1, EgressPolicyV1, NetworkPolicyV1,
    WildcardDomainName,
};
use pplx_space_openshell_protocol::openshell::sandbox::v1::{
    NetworkEndpoint, NetworkEnforcementMode, NetworkPolicyRule, NetworkTlsMode, SandboxPolicy,
};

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
/// egress.
pub fn translate(policy: Option<&SandboxPolicy>) -> Result<Translation, Untranslatable> {
    let mut notes = Vec::new();
    let mut allow = Vec::new();
    if let Some(policy) = policy {
        reject_unsupported_sections(policy)?;
        note_unapplied_sections(policy, &mut notes);
        let rules: BTreeMap<_, _> = policy.network_policies.iter().collect();
        for (key, rule) in rules {
            translate_rule(key, rule, &mut allow, &mut notes)?;
        }
    }
    if allow.iter().any(is_domain) {
        notes.push(format!(
            "allowing the guest DNS resolvers {GUEST_DNS_RESOLVERS:?} so allowed domains resolve"
        ));
        for resolver in GUEST_DNS_RESOLVERS.into_iter().rev() {
            allow.insert(0, EgressDestinationV1::Ip(resolver));
        }
    }
    let mut unique = Vec::with_capacity(allow.len());
    for destination in allow {
        if !unique.contains(&destination) {
            unique.push(destination);
        }
    }
    let mut network = NetworkPolicyV1::deny_all();
    network.egress = EgressPolicyV1::new(EgressDefaultAction::Deny, unique, Vec::new())
        .map_err(|error| Untranslatable(error.to_string()))?;
    Ok(Translation {
        policy: network,
        notes,
    })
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
    allow: &mut Vec<EgressDestinationV1>,
    notes: &mut Vec<String>,
) -> Result<(), Untranslatable> {
    if !rule.binaries.is_empty() {
        notes.push(format!(
            "network_policies.{key}: binaries ignored; SPACE applies the rule to the whole sandbox"
        ));
    }
    for endpoint in &rule.endpoints {
        let destination = destination(endpoint)
            .map_err(|reason| Untranslatable(format!("network_policies.{key}: {reason}")))?;
        notes.push(format!(
            "network_policies.{key}: {} allowed on all ports; SPACE egress has no port selector",
            endpoint.host
        ));
        allow.push(destination);
    }
    Ok(())
}

/// The SPACE destination for an L4 endpoint. Anything beyond host, ports,
/// protocol `tcp` and enforce mode is refused.
fn destination(endpoint: &NetworkEndpoint) -> Result<EgressDestinationV1, String> {
    let host = endpoint.host.trim();
    if !matches!(endpoint.protocol.as_str(), "" | "tcp") {
        return Err(format!(
            "{host}: protocol {:?} needs L7 inspection, which SPACE does not do",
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
