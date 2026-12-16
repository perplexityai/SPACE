use std::sync::OnceLock;

use pplx_space_net_common::{DomainName, NetworkPolicyValidationError};

/// Comma-separated exact domains every default-deny gateway allows on top of
/// the sandbox's stored policy. Stored policies are fixed at create, so this
/// is how a platform service reaches sandboxes created before it was added.
const PLATFORM_ALLOW_DOMAINS_ENV: &str = "SPACE_NET_GATEWAY_PLATFORM_ALLOW_DOMAINS";
const MAX_PLATFORM_ALLOW_DOMAINS: usize = 16;

#[derive(Debug, thiserror::Error)]
enum PlatformAllowError {
    #[error("{PLATFORM_ALLOW_DOMAINS_ENV} entry {entry:?} is not a domain name: {source}")]
    InvalidDomain {
        entry: String,
        #[source]
        source: NetworkPolicyValidationError,
    },
    #[error(
        "{PLATFORM_ALLOW_DOMAINS_ENV} lists {0} domains, more than {MAX_PLATFORM_ALLOW_DOMAINS}"
    )]
    TooManyDomains(usize),
}

fn parse_platform_allow_domains(raw: Option<&str>) -> Result<Vec<DomainName>, PlatformAllowError> {
    let domains = raw
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(|entry| {
            entry
                .parse::<DomainName>()
                .map_err(|source| PlatformAllowError::InvalidDomain {
                    entry: entry.to_string(),
                    source: source.into(),
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    if domains.len() > MAX_PLATFORM_ALLOW_DOMAINS {
        return Err(PlatformAllowError::TooManyDomains(domains.len()));
    }
    Ok(domains)
}

/// Read once per process: like the other launch arguments, a change reaches a
/// gateway only when it is next launched.
pub(super) fn platform_allow_domains() -> &'static [DomainName] {
    static DOMAINS: OnceLock<Vec<DomainName>> = OnceLock::new();
    DOMAINS.get_or_init(|| {
        // All or nothing: a partly applied list is a list nobody configured.
        // Rejecting it keeps every gateway on its stored policy alone.
        parse_platform_allow_domains(std::env::var(PLATFORM_ALLOW_DOMAINS_ENV).ok().as_deref())
            .unwrap_or_else(|error| {
                tracing::error!(%error, "invalid platform allow domain list; ignoring all of it");
                Vec::new()
            })
    })
}

/// Parse at startup so a rejected list is an error in the startup log, not on
/// the first gateway launch.
pub(crate) fn log_platform_allow_configuration() {
    let domains = platform_allow_domains();
    tracing::info!(
        env = PLATFORM_ALLOW_DOMAINS_ENV,
        domains = %domains.iter().map(DomainName::as_str).collect::<Vec<_>>().join(","),
        "resolved net-gateway platform allow domains"
    );
}

#[cfg(test)]
mod tests;
