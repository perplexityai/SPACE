use std::sync::OnceLock;

use pplx_space_net_common::{ReservedDnsUpstreamError, ReservedDnsUpstreams};

/// Comma-separated IPv4 resolvers that every gateway asks over plain DNS on
/// port 53, in place of public DNS-over-TLS, for the guest questions to the
/// reserved resolver addresses. For a deployment whose sandbox uplink reaches
/// a private resolver but not the public internet.
const RESERVED_DNS_UPSTREAMS_ENV: &str = "SPACE_NET_GATEWAY_RESERVED_DNS_UPSTREAMS";

/// Why no gateway can be launched with the configured upstreams.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub(crate) enum ReservedDnsUpstreamConfigError {
    #[error("{RESERVED_DNS_UPSTREAMS_ENV} is not valid Unicode")]
    NotUnicode,
    #[error("invalid {RESERVED_DNS_UPSTREAMS_ENV}: {0}")]
    Invalid(#[from] ReservedDnsUpstreamError),
}

/// An unset or empty value keeps public DNS-over-TLS.
fn parse_reserved_dns_upstreams(
    raw: Option<&str>,
) -> Result<Option<ReservedDnsUpstreams>, ReservedDnsUpstreamError> {
    match raw.map(str::trim) {
        None | Some("") => Ok(None),
        Some(raw) => raw.parse().map(Some),
    }
}

/// All or nothing, and never a fallback: a list that is set but rejected
/// names resolvers the operator needs, often because public DNS-over-TLS is
/// unreachable, so a gateway launched without them would only time out.
fn read_reserved_dns_upstreams(
    value: Result<String, std::env::VarError>,
) -> Result<Option<ReservedDnsUpstreams>, ReservedDnsUpstreamConfigError> {
    let raw = match value {
        Ok(raw) => Some(raw),
        Err(std::env::VarError::NotPresent) => None,
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err(ReservedDnsUpstreamConfigError::NotUnicode);
        }
    };
    Ok(parse_reserved_dns_upstreams(raw.as_deref())?)
}

/// Read once per process: like the other launch arguments, a change reaches a
/// gateway only when it is next launched. A rejected list fails every gateway
/// launch until Sandbox Manager restarts with a valid one.
pub(crate) fn reserved_dns_upstreams()
-> Result<Option<&'static ReservedDnsUpstreams>, ReservedDnsUpstreamConfigError> {
    static UPSTREAMS: OnceLock<
        Result<Option<ReservedDnsUpstreams>, ReservedDnsUpstreamConfigError>,
    > = OnceLock::new();
    UPSTREAMS
        .get_or_init(|| read_reserved_dns_upstreams(std::env::var(RESERVED_DNS_UPSTREAMS_ENV)))
        .as_ref()
        .map(Option::as_ref)
        .map_err(Clone::clone)
}

/// Parse at startup so a rejected list is an error in the startup log, not
/// only on the first gateway launch.
pub(crate) fn log_reserved_dns_upstream_configuration() {
    match reserved_dns_upstreams() {
        Ok(upstreams) => tracing::info!(
            env = RESERVED_DNS_UPSTREAMS_ENV,
            upstreams = %upstreams.map_or_else(|| "public-dns-over-tls".to_owned(), ToString::to_string),
            "resolved net-gateway reserved DNS upstreams"
        ),
        Err(error) => tracing::error!(
            %error,
            "invalid reserved DNS upstream list; every net-gateway launch fails until it is fixed"
        ),
    }
}

#[cfg(test)]
mod tests;
