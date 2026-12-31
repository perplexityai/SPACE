use pplx_space_net_common::{DomainName, NetworkPolicyValidationError, ReservedDnsUpstreams};

const MAX_KNOWN_EGRESS_DOMAINS: usize = 64;

/// Comma-separated domain names, used when no assignment resolves. Without it a deployment that configures no flag provider cannot
/// populate the list by any means.
const KNOWN_EGRESS_DOMAINS_ENV: &str = "SPACE_NET_GATEWAY_KNOWN_EGRESS_DOMAINS";

/// The cap both sources share. A provider assignment and the local list differ
/// only in how they are decoded — by the time either has a `Vec<DomainName>`
/// the limit is one rule, so it is written once and wrapped by both errors.
#[derive(Debug, thiserror::Error)]
#[error("domain count {count} exceeds {MAX_KNOWN_EGRESS_DOMAINS}")]
struct TooManyDomains {
    count: usize,
}

#[derive(Debug, thiserror::Error)]
enum KnownEgressAssignmentError {
    #[error(
        "expected exact domain names as an array, as {{\"domains\": [...]}}, or as that array's JSON text: {0}"
    )]
    InvalidDomains(#[source] serde_json::Error),
    #[error(transparent)]
    TooManyDomains(#[from] TooManyDomains),
}

#[derive(Debug, thiserror::Error)]
enum KnownEgressLocalError {
    #[error("{KNOWN_EGRESS_DOMAINS_ENV} entry {entry:?} is not a domain name: {source}")]
    InvalidDomain {
        entry: String,
        #[source]
        source: NetworkPolicyValidationError,
    },
    #[error(transparent)]
    TooManyDomains(#[from] TooManyDomains),
}

fn within_known_egress_cap(domains: Vec<DomainName>) -> Result<Vec<DomainName>, TooManyDomains> {
    let count = domains.len();
    if count > MAX_KNOWN_EGRESS_DOMAINS {
        return Err(TooManyDomains { count });
    }
    Ok(domains)
}

/// The deploy-time half of the known-egress configuration: the list that
/// applies when no assignment resolves.
///
/// Read once per process. These are launch arguments rather than live
/// configuration — an existing gateway only picks a change up when it is
/// cycled — so re-reading the environment per launch would buy nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct KnownEgressConfig {
    domains: Vec<DomainName>,
    /// Set when the local list was configured but rejected.
    ///
    /// Both a rejected list and an unset one leave `domains` empty, and only
    /// the first is a misconfiguration to go and fix. Without this the two are
    /// indistinguishable from outside the process, so a typo reads as "no
    /// domains configured" — which is also the default, and therefore looks
    /// deliberate.
    local_list_rejected: bool,
}

impl KnownEgressConfig {
    /// Parse from the value the caller already read.
    ///
    /// Split from [`Self::from_env`] so the list parsing is testable without
    /// mutating the process environment, which every test in this binary
    /// shares.
    fn from_values(domains: Option<&str>) -> Self {
        let (domains, local_list_rejected) = match local_known_egress_domains(domains) {
            Ok(domains) => (domains, false),
            Err(error) => {
                // Same all-or-nothing answer the assignment path gives, and for
                // the same reason: a partially applied domain list is a list
                // nobody configured, and silently dropping one entry hides a
                // deploy-time typo behind diagnostics that look healthy.
                tracing::error!(
                    %error,
                    env = KNOWN_EGRESS_DOMAINS_ENV,
                    "invalid local known-egress domain list; ignoring all of it"
                );
                (Vec::new(), true)
            }
        };
        Self {
            domains,
            local_list_rejected,
        }
    }

    fn from_env() -> Self {
        Self::from_values(std::env::var(KNOWN_EGRESS_DOMAINS_ENV).ok().as_deref())
    }

    /// The process-wide configuration, parsed on first use.
    ///
    /// Process-global on purpose, and that makes it useless to a test: service
    /// construction forces it, many unit tests construct a service, and the
    /// first one to arrive wins for the whole binary. A test that needs a
    /// particular configuration passes a [`KnownEgressConfig`] to
    /// [`net_gateway_launch_config_with`] instead of setting the environment.
    fn current() -> &'static Self {
        static CONFIG: std::sync::OnceLock<KnownEgressConfig> = std::sync::OnceLock::new();
        CONFIG.get_or_init(Self::from_env)
    }
}

/// Resolve the known-egress configuration during startup and state what it
/// resolved to.
///
/// [`KnownEgressConfig::current`] is lazy, and its only other caller is a
/// gateway launch — so without this the env parse, and the error a rejected
/// list logs, would first happen on whichever sandbox create came first. An
/// operator who mistyped the list would see a clean rollout, then one error
/// line buried in the traffic of an unrelated request, and silence afterwards.
///
/// The log is what makes the states tellable apart from outside the process:
/// nothing configured, a list in use, and a list that was thrown away.
pub(crate) fn log_known_egress_configuration() {
    let config = KnownEgressConfig::current();
    tracing::info!(
        env_domains = KNOWN_EGRESS_DOMAINS_ENV,
        local_domains = config.domains.len(),
        local_list_rejected = config.local_list_rejected,
        "resolved net-gateway known-egress diagnostics configuration"
    );
}

/// Parse the local list through the same `DomainName` validation an assignment
/// goes through: `DomainName`'s `Deserialize` delegates to its `FromStr`, so a
/// *name* a provider assignment would reject is rejected here too.
///
/// The *framing* is this caller's, and only the framing: splitting on commas
/// and dropping empty members is what lets `"a.test, b.test"` and a trailing
/// comma through, where `[""]` would fail as an assignment. Trimming is not
/// the difference — `normalize_domain` trims either way
/// (`pplx-space-domain-name`), so `[" a.test "]` is accepted as an assignment
/// too.
fn local_known_egress_domains(raw: Option<&str>) -> Result<Vec<DomainName>, KnownEgressLocalError> {
    let domains = raw
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(|entry| {
            entry
                .parse::<DomainName>()
                .map_err(|source| KnownEgressLocalError::InvalidDomain {
                    entry: entry.to_string(),
                    source: source.into(),
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(within_known_egress_cap(domains)?)
}

/// Resolve the domains one gateway launch should carry.
///
/// The provider assignment wins when it resolves; with nothing resolved the
/// deployment's own list stands.
fn known_egress_domains(
    feature_flags: &pplx_space_feature_flags::FeatureFlagClient,
    sandbox_id: &str,
    config: &KnownEgressConfig,
) -> Vec<DomainName> {
    use pplx_space_feature_flags::policy::Override;

    let flag = pplx_space_feature_flags::SPACE_NET_GATEWAY_KNOWN_EGRESS_DOMAINS_FLAG;
    match feature_flags.json_override(true, flag, sandbox_id) {
        // A rejected assignment falls back to the local list, not to nothing.
        // `JsonFlag` declares that contract — "a read that resolves nothing and
        // a read that resolves something the caller rejects both land on that
        // caller's own local configuration" — and the sibling quota-override
        // caller already honours it. Discarding the local list here would let a
        // malformed document in a console this deployment may not own silently
        // kill diagnostics the deployment configured for itself.
        //
        // That is not in tension with a rejected *local* list yielding nothing:
        // each source is all-or-nothing, and the local list is simply the last
        // one there is.
        Override::Resolved(assignment) => known_egress_domains_from_assignment(assignment)
            .unwrap_or_else(|error| {
                tracing::warn!(
                    sandbox_id,
                    %error,
                    flag = flag.key(),
                    local_domains = config.domains.len(),
                    "invalid known-egress domain assignment; falling back to the local list"
                );
                config.domains.clone()
            }),
        Override::Local => config.domains.clone(),
        Override::Disabled => Vec::new(),
    }
}

/// Accept the assignment as a bare array, or as an object carrying one under
/// `domains`.
///
/// The bare array preserves compatibility with direct JSON assignments.
/// OpenFeature's JSON resolution returns a structure, so providers behind that
/// adapter need the object form to carry a list.
///
/// The object is necessary for an OpenFeature backend but not sufficient for
/// flagd specifically: flagd 0.2.2's in-process resolvers stringify any nested
/// array on the way out, so a populated list arrives as the *text*
/// `["a.com"]` rather than as an array. `domains` is therefore also accepted
/// as a JSON-encoded string.
///
/// That last shape is a workaround for an upstream defect, and it is confined
/// here on purpose: this is the one place that knows `domains` must be a list
/// of domain names, so decoding a string found there is a typed decision
/// rather than a guess. The adapter could not do the same — to it every
/// stringified member is indistinguishable from a flag whose author meant a
/// string. Pinned upstream by
/// `pplx-space-feature-flags`'s `tests/flagd_end_to_end.rs`; when flagd stops
/// stringifying, that test fails and this arm can go.
fn known_egress_domains_from_assignment(
    assignment: serde_json::Value,
) -> Result<Vec<DomainName>, KnownEgressAssignmentError> {
    let assignment = match assignment {
        serde_json::Value::Object(mut fields) => match fields.remove("domains") {
            // A string here is only ever flagd's stringified array. If it does
            // not parse, hand the original back so the error below reports the
            // value the operator actually wrote.
            // An empty string is the operator clearing the value, not a
            // stringified array that failed to parse.
            Some(serde_json::Value::String(encoded)) if encoded.trim().is_empty() => {
                serde_json::Value::Array(Vec::new())
            }
            Some(serde_json::Value::String(encoded)) => {
                serde_json::from_str(&encoded).unwrap_or(serde_json::Value::String(encoded))
            }
            // An explicit null under the key is an operator clearing the list.
            Some(serde_json::Value::Null) => serde_json::Value::Array(Vec::new()),
            Some(domains) => domains,
            // An object with no keys at all is how an OpenFeature backend
            // spells "nothing configured": it resolves a *structure*, so there
            // is no absent value for it to hand back. Reading that as an error
            // would make clearing the list in flagd reinstate the deployment's
            // local one, which is the opposite of what the operator asked for.
            //
            // An object with *other* keys is a different thing — a misspelled
            // envelope, or another flag's document pointed here by mistake —
            // and still has to fail rather than read as "no domains".
            None if fields.is_empty() => serde_json::Value::Array(Vec::new()),
            None => serde_json::Value::Object(fields),
        },
        // A top-level null is the fourth spelling of "cleared". A flag provider's
        // JSON assignment can return null. Without this arm it fails the
        // array parse and reinstates the local list, which is the opposite of
        // what clearing the flag asks for.
        serde_json::Value::Null => serde_json::Value::Array(Vec::new()),
        assignment => assignment,
    };
    let domains = serde_json::from_value::<Vec<DomainName>>(assignment)
        .map_err(KnownEgressAssignmentError::InvalidDomains)?;
    Ok(within_known_egress_cap(domains)?)
}

/// Resolved for one process launch, never persisted or applied to a live gateway.
#[derive(Debug, Default)]
pub(crate) struct NetGatewayLaunchConfig {
    pub(super) known_egress_domains: Vec<DomainName>,
    /// `None` keeps the gateway on public DNS-over-TLS.
    pub(super) reserved_dns_upstreams: Option<ReservedDnsUpstreams>,
}

/// Fails when the reserved DNS upstream list is set but invalid: the launch
/// fails rather than start a gateway without the resolvers it was given.
pub(crate) fn net_gateway_launch_config(
    feature_flags: &pplx_space_feature_flags::FeatureFlagClient,
    sandbox_id: &str,
) -> Result<NetGatewayLaunchConfig, super::reserved_dns_upstream::ReservedDnsUpstreamConfigError> {
    net_gateway_launch_config_with(
        feature_flags,
        sandbox_id,
        KnownEgressConfig::current(),
        super::reserved_dns_upstream::reserved_dns_upstreams(),
    )
}

/// [`net_gateway_launch_config`] against supplied deploy-time configurations.
///
/// The public entry point differs only in reading those configurations from the
/// process environment, which a test cannot vary. Every launch path composes
/// the launch config exactly this way, so a test here covers what create,
/// start, and watchdog relaunch each hand to the gateway.
fn net_gateway_launch_config_with(
    feature_flags: &pplx_space_feature_flags::FeatureFlagClient,
    sandbox_id: &str,
    known_egress: &KnownEgressConfig,
    reserved_dns: Result<
        Option<&ReservedDnsUpstreams>,
        super::reserved_dns_upstream::ReservedDnsUpstreamConfigError,
    >,
) -> Result<NetGatewayLaunchConfig, super::reserved_dns_upstream::ReservedDnsUpstreamConfigError> {
    Ok(NetGatewayLaunchConfig {
        known_egress_domains: known_egress_domains(feature_flags, sandbox_id, known_egress),
        reserved_dns_upstreams: reserved_dns?.cloned(),
    })
}

#[cfg(test)]
mod tests;
