use std::sync::OnceLock;

use pplx_space_net_common::{ReservedDnsUpstreamError, ReservedDnsUpstreams};

/// Comma-separated IPv4 resolvers that every gateway asks over plain DNS on
/// port 53, in place of public DNS-over-TLS, for the guest questions to the
/// reserved resolver addresses. For a deployment whose sandbox uplink reaches
/// a private resolver but not the public internet.
const RESERVED_DNS_UPSTREAMS_ENV: &str = "SPACE_NET_GATEWAY_RESERVED_DNS_UPSTREAMS";

/// An unset or empty value keeps public DNS-over-TLS.
fn parse_reserved_dns_upstreams(
    raw: Option<&str>,
) -> Result<Option<ReservedDnsUpstreams>, ReservedDnsUpstreamError> {
    match raw.map(str::trim) {
        None | Some("") => Ok(None),
        Some(raw) => raw.parse().map(Some),
    }
}

/// Read once per process: like the other launch arguments, a change reaches a
/// gateway only when it is next launched.
pub(super) fn reserved_dns_upstreams() -> Option<&'static ReservedDnsUpstreams> {
    static UPSTREAMS: OnceLock<Option<ReservedDnsUpstreams>> = OnceLock::new();
    UPSTREAMS
        .get_or_init(|| {
            // All or nothing: a partly applied list is a list nobody
            // configured. Rejecting it keeps every gateway on public
            // DNS-over-TLS, as before the list was set.
            parse_reserved_dns_upstreams(std::env::var(RESERVED_DNS_UPSTREAMS_ENV).ok().as_deref())
                .unwrap_or_else(|error| {
                    tracing::error!(
                        %error,
                        env = RESERVED_DNS_UPSTREAMS_ENV,
                        "invalid reserved DNS upstream list; ignoring all of it"
                    );
                    None
                })
        })
        .as_ref()
}

/// Parse at startup so a rejected list is an error in the startup log, not on
/// the first gateway launch.
pub(crate) fn log_reserved_dns_upstream_configuration() {
    let upstreams = reserved_dns_upstreams();
    tracing::info!(
        env = RESERVED_DNS_UPSTREAMS_ENV,
        upstreams = %upstreams.map_or_else(|| "public-dns-over-tls".to_owned(), ToString::to_string),
        "resolved net-gateway reserved DNS upstreams"
    );
}

#[cfg(test)]
mod tests;
