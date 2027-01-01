//! Shared OTel instrumentation for Redis clients.
//!
//! Every Redis-backed client — the token bucket ([`crate::token_bucket`]), the
//! concurrency slots ([`crate::concurrency`]) and any other caller — wraps every
//! round trip in an identically shaped `redis.client` span so command latency
//! and fail-open errors surface in Datadog consistently. Keeping the
//! span/endpoint helpers here is the single source of truth: a field change
//! can't silently drift between clients.
//!
//! The span names the exact command it sent: `resource.name` is a
//! low-cardinality label (`EVALSHA token_bucket.consume`, `ZREM`) for grouping
//! in APM, and `db.query.text` is the wire command with its keys and
//! arguments, bounded by [`MAX_QUERY_TEXT_BYTES`], so a slow or failed call
//! can be traced back to the key and inputs that produced it.

use redis::{ConnectionAddr, IntoConnectionInfo as _};

#[cfg(test)]
mod tests;

/// A Redis server endpoint parsed from a connection URL, for the span's
/// `server.*` / `network.transport` attributes. Never carries credentials.
#[derive(Debug, Clone)]
pub struct RedisEndpoint {
    transport: &'static str,
    address: String,
    port: Option<u16>,
}

impl RedisEndpoint {
    pub fn from_url(url: &str) -> Result<Self, redis::RedisError> {
        let info = url.into_connection_info()?;
        Ok(match info.addr() {
            ConnectionAddr::Tcp(host, port) => Self {
                transport: "tcp",
                address: host.clone(),
                port: Some(*port),
            },
            ConnectionAddr::TcpTls { host, port, .. } => Self {
                transport: "tls",
                address: host.clone(),
                port: Some(*port),
            },
            ConnectionAddr::Unix(path) => Self {
                transport: "unix",
                address: path.display().to_string(),
                port: None,
            },
            _ => Self {
                transport: "unknown",
                address: "unknown".to_string(),
                port: None,
            },
        })
    }
}

/// Longest `db.query.text` a span carries. Longer commands keep their first
/// bytes, cut on a character boundary, and end in [`TRUNCATED_MARKER`].
pub const MAX_QUERY_TEXT_BYTES: usize = 2048;

/// Suffix of a `db.query.text` cut at [`MAX_QUERY_TEXT_BYTES`].
pub const TRUNCATED_MARKER: &str = " ...";

/// The space-separated wire form of one Redis command, for `db.query.text`:
/// `["ZREM", key, member]` or `["EVALSHA", sha, 1, key, args...]`. Bounded by
/// [`MAX_QUERY_TEXT_BYTES`].
pub fn redis_query_text(words: &[&dyn std::fmt::Display]) -> String {
    use std::fmt::Write as _;
    let mut text = String::new();
    for (index, word) in words.iter().enumerate() {
        if index > 0 {
            text.push(' ');
        }
        let _ = write!(text, "{word}");
        if text.len() > MAX_QUERY_TEXT_BYTES {
            break;
        }
    }
    truncate_query_text(text)
}

/// The `EVALSHA` wire form of running `script` with one key and `args`.
pub fn evalsha_query_text(
    script: &redis::Script,
    key: &str,
    args: &[&dyn std::fmt::Display],
) -> String {
    let hash = script.get_hash();
    let mut words: Vec<&dyn std::fmt::Display> = vec![&"EVALSHA", &hash, &1, &key];
    words.extend_from_slice(args);
    redis_query_text(&words)
}

fn truncate_query_text(mut text: String) -> String {
    if text.len() <= MAX_QUERY_TEXT_BYTES {
        return text;
    }
    let mut cut = MAX_QUERY_TEXT_BYTES - TRUNCATED_MARKER.len();
    while !text.is_char_boundary(cut) {
        cut -= 1;
    }
    text.truncate(cut);
    text.push_str(TRUNCATED_MARKER);
    text
}

/// Build the `redis.client` client span for one command against `endpoint`.
///
/// `command` is the Redis verb (`EVALSHA`, `ZREM`); `resource` is the
/// low-cardinality APM resource (`EVALSHA concurrency.acquire`); `query_text`
/// is the command as sent, from [`redis_query_text`] or
/// [`evalsha_query_text`]. `otel.status_code` / `otel.status_description`
/// start `Empty` and are filled by [`record_redis_result`] on every exit path.
pub fn redis_client_span(
    command: &'static str,
    resource: &str,
    query_text: &str,
    endpoint: &RedisEndpoint,
) -> tracing::Span {
    let otel_name = format!("redis {command}");
    tracing::info_span!(
        "redis.client",
        otel.kind = "client",
        otel.name = %otel_name,
        "resource.name" = resource,
        otel.status_code = tracing::field::Empty,
        otel.status_description = tracing::field::Empty,
        "operation.name" = "redis.client",
        db.system = "redis",
        db.operation = command,
        db.operation.name = command,
        db.query.text = query_text,
        server.address = %endpoint.address,
        server.port = endpoint.port.map(i64::from).unwrap_or_default(),
        network.transport = endpoint.transport,
    )
}

/// Record the terminal status on `span` for a completed Redis op. Call on every
/// exit path, including timeouts and fail-open errors. Callers with a non-`()`
/// success payload pass `result.as_ref().map(|_| ())`.
pub fn record_redis_result<E: std::fmt::Display>(span: &tracing::Span, result: Result<(), &E>) {
    match result {
        Ok(()) => {
            span.record("otel.status_code", "OK");
        }
        Err(error) => {
            span.record("otel.status_code", "ERROR");
            span.record("otel.status_description", error.to_string().as_str());
        }
    }
}
