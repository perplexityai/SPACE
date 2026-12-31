//! Reserved-DNS outcome metrics and failure diagnostics.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use hickory_resolver::proto::op::ResponseCode;
use hickory_resolver::proto::rr::RecordType;
use pplx_space_metrics_emit::{counter, distribution, metric_vocabulary, tag, timing_ms};

use super::ResolutionFailure::{InvalidRequest, Lookup, Refused, UdpCapacity};
use super::ResolverFailure::{
    Busy, Cancelled, Capacity, LookupDeadline, Malformed, RateLimited, Sanitization, Timeout,
    Transport, Upstream,
};
use super::{
    ATTEMPT_TIMEOUT, GuestRequest, RequestFailure, ReservedResolver, ResolutionAnswer,
    ResolutionFailure, SanitizationFailure, TOTAL_LOOKUP_TIMEOUT,
};

pub(super) fn record_request_outcome(
    sandbox_id: &str,
    resolver: ReservedResolver,
    request: &Result<GuestRequest, RequestFailure>,
    result: &Result<ResolutionAnswer, ResolutionFailure>,
    duration: Duration,
) {
    let qtype = match request {
        Ok(request) => Some(request.question.query_type),
        Err(failure) => failure.qtype,
    };
    let (outcome, reason, upstream_rcode) = match result {
        Ok(ResolutionAnswer::LocalNoData) => ("nodata", "local_nodata", "none"),
        Ok(ResolutionAnswer::Upstream(answer)) if answer.code == ResponseCode::NoError => (
            if answer
                .answers
                .iter()
                .any(|record| Some(record.record_type()) == qtype)
            {
                "positive"
            } else {
                "nodata"
            },
            "upstream",
            "noerror",
        ),
        Ok(ResolutionAnswer::Upstream(answer)) => (
            rcode_label(answer.code),
            "upstream",
            rcode_label(answer.code),
        ),
        Err(error) => (
            if matches!(error, Lookup(Cancelled)) {
                "cancelled"
            } else {
                rcode_label(error.response_code())
            },
            error.as_str(),
            match error {
                Lookup(Upstream(code) | Sanitization(SanitizationFailure::ResponseCode(code))) => {
                    rcode_label(*code)
                }
                _ => "none",
            },
        ),
    };
    let resolver = resolver.as_str();
    let qtype = match qtype {
        Some(RecordType::A) => "a",
        Some(RecordType::AAAA) => "aaaa",
        Some(_) => "other",
        None => "unknown",
    };
    crate::metrics::reserved_dns_request_outcome(
        resolver,
        qtype,
        outcome,
        reason,
        upstream_rcode,
        duration.as_secs_f64() * 1000.0,
    );

    let expected_failure = match result {
        Ok(ResolutionAnswer::LocalNoData) => return,
        Ok(ResolutionAnswer::Upstream(answer)) if answer.code == ResponseCode::NoError => return,
        Ok(ResolutionAnswer::Upstream(answer)) => answer.code == ResponseCode::NXDomain,
        // A guest over the plain-DNS query rate would otherwise warn per query.
        Err(InvalidRequest(_) | Refused | Lookup(Cancelled | RateLimited)) => true,
        Err(_) => false,
    };
    let (query_id, query_name) = match request {
        Ok(request) => (request.id, Some(request.domain.as_str())),
        Err(failure) => (failure.id, None),
    };
    let timeout_source = match result {
        Err(Lookup(LookupDeadline)) => Some("total_lookup"),
        Err(Lookup(Timeout)) => Some("hickory"),
        _ => None,
    };

    // These outcomes precede reply delivery. A generated SERVFAIL does not
    // establish guest receipt, and Hickory's Timeout has erased the I/O phase.
    macro_rules! log_failure {
        ($level:expr) => {
            tracing::event!(
                $level,
                sandbox_id,
                gateway_pid = std::process::id(),
                git_sha = pplx_space_observability::git_sha(),
                query_id,
                query_name,
                qtype,
                resolver,
                outcome,
                reason,
                upstream_rcode,
                timeout_source,
                elapsed_ms = duration.as_secs_f64() * 1000.0,
                attempt_timeout_ms = ATTEMPT_TIMEOUT.as_secs_f64() * 1000.0,
                total_lookup_timeout_ms = TOTAL_LOOKUP_TIMEOUT.as_secs_f64() * 1000.0,
                stage = "resolution",
                error = result.as_ref().err().map(tracing::field::display),
                error_detail = result.as_ref().err().map(tracing::field::debug),
                "reserved DNS request failed"
            );
        };
    }
    if expected_failure {
        log_failure!(tracing::Level::DEBUG);
    } else {
        log_failure!(tracing::Level::WARN);
    }
}

impl ResolutionFailure {
    fn as_str(&self) -> &'static str {
        match self {
            InvalidRequest(_) => "invalid_request",
            Refused => "policy_denied",
            UdpCapacity => "udp_capacity",
            Lookup(Capacity) => "lookup_capacity",
            Lookup(Busy) => "resolver_busy",
            Lookup(RateLimited) => "upstream_rate_limited",
            Lookup(Timeout | LookupDeadline) => "timeout",
            Lookup(Transport(_)) => "transport",
            Lookup(Malformed) => "malformed_answer",
            Lookup(Sanitization(error)) => error.as_str(),
            Lookup(Cancelled) => "cancelled",
            Lookup(Upstream(ResponseCode::ServFail)) => "upstream",
            Lookup(Upstream(_)) => "upstream_rcode_translation",
        }
    }
}

impl SanitizationFailure {
    fn as_str(self) -> &'static str {
        match self {
            Self::QuestionMismatch => "sanitization_question_mismatch",
            Self::ResponseCode(_) => "sanitization_response_code",
            Self::ConflictingCname => "sanitization_cname_conflict",
            Self::CnameCycle => "sanitization_cname_cycle",
            Self::CnameHopLimit => "sanitization_cname_hop_limit",
            Self::AddressDenied => "sanitization_address_denied",
        }
    }
}

fn rcode_label(code: ResponseCode) -> &'static str {
    match code {
        ResponseCode::NoError => "noerror",
        ResponseCode::NXDomain => "nxdomain",
        ResponseCode::ServFail => "servfail",
        ResponseCode::Refused => "refused",
        ResponseCode::NotImp => "notimp",
        ResponseCode::FormErr => "formerr",
        _ => "other",
    }
}

/// One reserved-DNS A lookup admitted past policy, tagged by whether it
/// started an upstream lookup (`leader`, emitted only once the lookup holds
/// its slot, so it counts upstream lookups actually started) or joined one
/// already in flight for the same resolver and question (`follower`).
pub fn reserved_dns_lookup_coalesce(resolver: &str, role: &str) {
    counter(
        "gateway.reserved_dns.lookup.coalesce",
        1,
        &[
            tag("resolver", resolver),
            tag("role", role),
            tag("git_sha", pplx_space_observability::git_sha()),
        ],
    );
}

/// SPACE lookup occupancy sampled when Hickory reports Busy. A send that finds
/// its pooled connection closed by the upstream, or failed, does not reach
/// Hickory as Busy and is counted by [`reserved_dns_upstream_closed`] instead.
pub fn reserved_dns_upstream_busy_lookup_in_flight(active: usize) {
    distribution(
        "gateway.reserved_dns.upstream_busy.lookup_in_flight",
        active as f64,
        &[tag("git_sha", pplx_space_observability::git_sha())],
    );
}

metric_vocabulary!(
    /// How a reserved-DNS send continued after finding its pooled upstream
    /// connection closed or failed.
    ReservedDnsUpstreamClosedOutcome {
        /// It moved to the newest usable connection to the same upstream.
        Reused => "reused",
        /// It used the connection opened by the reconnect that every send
        /// finding no usable connection shares.
        Reconnected => "reconnected",
        /// The reconnect failed and no connection was usable; Hickory sees the
        /// connection error.
        Failed => "failed",
    }
);

/// `gateway.reserved_dns.upstream_closed`: one reserved-DNS send that found
/// its pooled upstream connection closed, usually by the upstream's idle
/// timeout, or failed by an earlier request's timeout or reset, tagged by
/// `resolver` (`cloudflare` or `google`) and `outcome`.
/// Routine idle closes count `reused` or `reconnected`; `failed` accompanies
/// the connection-failed warning.
pub fn reserved_dns_upstream_closed(resolver: &str, outcome: ReservedDnsUpstreamClosedOutcome) {
    counter(
        "gateway.reserved_dns.upstream_closed",
        1,
        &[tag("resolver", resolver), tag("outcome", outcome.as_str())],
    );
}

metric_vocabulary!(
    /// How one reserved-DNS query sent on an upstream connection ended.
    ReservedDnsUpstreamResponseOutcome {
        /// The upstream answered.
        Answered => "answered",
        /// Hickory reported a timeout.
        Timeout => "timeout",
        /// The stream ended unanswered, as Hickory 0.26 reports a timeout.
        NoResponse => "no_response",
        /// The open connection was at its request limit.
        Busy => "busy",
        /// Any other transport or connection error.
        Error => "error",
        /// The caller dropped the send before any response.
        Cancelled => "cancelled",
    }
);

/// `gateway.reserved_dns.upstream.request.duration_ms`: time from handing one
/// query to an upstream connection to its first response or failure, tagged
/// `resolver` and `outcome`. Unlike `request.duration_ms` it excludes cache
/// hits, local answers and capacity rejections, so it is the upstream
/// request/response time.
pub fn reserved_dns_upstream_request(
    resolver: &str,
    outcome: ReservedDnsUpstreamResponseOutcome,
    latency_ms: f64,
) {
    timing_ms(
        "gateway.reserved_dns.upstream.request.duration_ms",
        latency_ms,
        &[
            tag("resolver", resolver),
            tag("outcome", outcome.as_str()),
            tag("git_sha", pplx_space_observability::git_sha()),
        ],
    );
}

/// One reserved-DNS duration sample; its count gives request outcomes.
pub fn reserved_dns_request_outcome(
    resolver: &str,
    qtype: &str,
    outcome: &str,
    reason: &str,
    upstream_rcode: &str,
    latency_ms: f64,
) {
    let tags = &[
        tag("resolver", resolver),
        tag("qtype", qtype),
        tag("outcome", outcome),
        tag("reason", reason),
        tag("upstream_rcode", upstream_rcode),
        tag("git_sha", pplx_space_observability::git_sha()),
    ];
    timing_ms("gateway.reserved_dns.request.duration_ms", latency_ms, tags);
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReservedDnsCacheOutcome {
    Hit,
    Miss,
}

impl ReservedDnsCacheOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Hit => "hit",
            Self::Miss => "miss",
        }
    }
}

/// Build the reserved-resolver Hickory clients with their native cache and
/// upstream-query counters routed to the reserved-DNS metric namespace.
pub fn with_reserved_dns_hickory_metrics<T>(build: impl FnOnce() -> T) -> T {
    ::metrics::with_local_recorder(&HickoryDnsMetricsRecorder, build)
}

struct HickoryDnsMetricsRecorder;

impl ::metrics::Recorder for HickoryDnsMetricsRecorder {
    fn describe_counter(
        &self,
        _key: ::metrics::KeyName,
        _unit: Option<::metrics::Unit>,
        _description: ::metrics::SharedString,
    ) {
    }

    fn describe_gauge(
        &self,
        _key: ::metrics::KeyName,
        _unit: Option<::metrics::Unit>,
        _description: ::metrics::SharedString,
    ) {
    }

    fn describe_histogram(
        &self,
        _key: ::metrics::KeyName,
        _unit: Option<::metrics::Unit>,
        _description: ::metrics::SharedString,
    ) {
    }

    fn register_counter(
        &self,
        key: &::metrics::Key,
        _metadata: &::metrics::Metadata<'_>,
    ) -> ::metrics::Counter {
        let kind = match key.name() {
            "hickory_resolver_cache_hit_total" => HickoryDnsCounterKind::Cache {
                outcome: ReservedDnsCacheOutcome::Hit,
            },
            "hickory_resolver_cache_miss_total" => HickoryDnsCounterKind::Cache {
                outcome: ReservedDnsCacheOutcome::Miss,
            },
            "hickory_resolver_outgoing_queries_total" => {
                let Some(protocol) = HickoryDnsProtocol::from_key(key) else {
                    return ::metrics::Counter::noop();
                };
                HickoryDnsCounterKind::UpstreamQuery { protocol }
            }
            _ => return ::metrics::Counter::noop(),
        };
        ::metrics::Counter::from_arc(Arc::new(HickoryDnsCounter {
            kind,
            value: AtomicU64::new(0),
        }))
    }

    fn register_gauge(
        &self,
        _key: &::metrics::Key,
        _metadata: &::metrics::Metadata<'_>,
    ) -> ::metrics::Gauge {
        ::metrics::Gauge::noop()
    }

    fn register_histogram(
        &self,
        _key: &::metrics::Key,
        _metadata: &::metrics::Metadata<'_>,
    ) -> ::metrics::Histogram {
        ::metrics::Histogram::noop()
    }
}

#[derive(Clone, Copy)]
enum HickoryDnsCounterKind {
    Cache { outcome: ReservedDnsCacheOutcome },
    UpstreamQuery { protocol: HickoryDnsProtocol },
}

impl HickoryDnsCounterKind {
    fn emit(self, occurrences: u64) {
        match self {
            Self::Cache { outcome } => counter(
                "gateway.reserved_dns.dns_cache",
                occurrences,
                &[tag("outcome", outcome.as_str())],
            ),
            Self::UpstreamQuery { protocol } => counter(
                "gateway.reserved_dns.dns_upstream_query",
                occurrences,
                &[tag("protocol", protocol.as_str())],
            ),
        }
    }
}

#[derive(Clone, Copy)]
enum HickoryDnsProtocol {
    Udp,
    Tcp,
    Tls,
    Https,
    Quic,
    Http3,
}

impl HickoryDnsProtocol {
    fn from_key(key: &::metrics::Key) -> Option<Self> {
        let protocol = key
            .labels()
            .find(|label| label.key() == "protocol")?
            .value();
        match protocol {
            "udp" => Some(Self::Udp),
            "tcp" => Some(Self::Tcp),
            "tls" => Some(Self::Tls),
            "https" => Some(Self::Https),
            "quic" => Some(Self::Quic),
            "http3" => Some(Self::Http3),
            _ => None,
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::Udp => "udp",
            Self::Tcp => "tcp",
            Self::Tls => "tls",
            Self::Https => "https",
            Self::Quic => "quic",
            Self::Http3 => "http3",
        }
    }
}

struct HickoryDnsCounter {
    kind: HickoryDnsCounterKind,
    value: AtomicU64,
}

impl ::metrics::CounterFn for HickoryDnsCounter {
    fn increment(&self, value: u64) {
        self.value.fetch_add(value, Ordering::Relaxed);
        self.kind.emit(value);
    }

    fn absolute(&self, value: u64) {
        let previous = self.value.fetch_max(value, Ordering::Relaxed);
        if value > previous {
            self.kind.emit(value - previous);
        }
    }
}

#[cfg(test)]
mod tests;
