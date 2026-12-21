use std::fmt;
use std::future::Future;
use std::time::Duration;

use crate::OciBuildError;

/// Bounded, redacted classification of a `ctr images pull` failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PullFailureKind {
    RateLimited,
    ServerError,
    Timeout,
    Network,
    NotFound,
    Unauthorized,
    BadDigest,
    Other,
}

impl PullFailureKind {
    pub const fn is_retryable(self) -> bool {
        matches!(
            self,
            Self::RateLimited | Self::ServerError | Self::Timeout | Self::Network
        )
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RateLimited => "rate_limited",
            Self::ServerError => "server_error",
            Self::Timeout => "timeout",
            Self::Network => "network",
            Self::NotFound => "not_found",
            Self::Unauthorized => "unauthorized",
            Self::BadDigest => "bad_digest",
            Self::Other => "other",
        }
    }

    /// Classify `ctr images pull` stderr without retaining caller-controlled
    /// references or tokens. URLs and image-reference tokens are scrubbed
    /// before matching so repository names cannot influence classification.
    /// Permanent classes are checked first; unrecognized failures fail closed
    /// as [`Self::Other`].
    pub fn classify_stderr(stderr: &str) -> Self {
        let lower = scrub_urls_and_references(&stderr.to_ascii_lowercase());
        if contains_any(
            &lower,
            &[
                "digest mismatch",
                "invalid digest",
                "unexpected digest",
                "digest_invalid",
                "failed to verify",
            ],
        ) {
            return Self::BadDigest;
        }
        if contains_any(
            &lower,
            &[
                "unauthorized",
                "forbidden",
                "authentication required",
                "insufficient_scope",
                "pull access denied",
                "access denied",
            ],
        ) || contains_http_status(&lower, "401")
            || contains_http_status(&lower, "403")
        {
            return Self::Unauthorized;
        }
        if contains_any(
            &lower,
            &[
                "not found",
                "manifest unknown",
                "manifest_unknown",
                "name_unknown",
                "name unknown",
            ],
        ) || contains_http_status(&lower, "404")
        {
            return Self::NotFound;
        }
        if contains_any(
            &lower,
            &[
                "too many requests",
                "toomanyrequests",
                "rate limit",
                "ratelimit",
            ],
        ) || contains_http_status(&lower, "429")
        {
            return Self::RateLimited;
        }
        if contains_any(
            &lower,
            &[
                "internal server error",
                "bad gateway",
                "service unavailable",
                "gateway timeout",
            ],
        ) || contains_http_status(&lower, "500")
            || contains_http_status(&lower, "502")
            || contains_http_status(&lower, "503")
            || contains_http_status(&lower, "504")
        {
            return Self::ServerError;
        }
        if contains_any(
            &lower,
            &[
                "timed out",
                "i/o timeout",
                "tls handshake timeout",
                "context deadline exceeded",
                "deadline exceeded",
                "timeout",
            ],
        ) {
            return Self::Timeout;
        }
        if contains_any(
            &lower,
            &[
                "connection reset",
                "connection refused",
                "broken pipe",
                "unexpected eof",
                "no such host",
                "temporary failure in name resolution",
                "server misbehaving",
                "network is unreachable",
                "host is unreachable",
                "dial tcp",
                "http2: client connection lost",
                "stream error:",
                "tls:",
            ],
        ) || contains_word(&lower, "eof")
        {
            return Self::Network;
        }
        Self::Other
    }
}

impl fmt::Display for PullFailureKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Bounded retry schedule and total retry deadline for transient OCI pulls.
///
/// Defaults: 4 attempts (1 initial + 3 retries) with `[2s, 6s, 15s]` backoff
/// (23s total sleep) and a 90s retry deadline. Bounds retry scheduling without
/// aborting a single legitimate large-image transfer in flight.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PullRetryPolicy {
    backoff: Vec<Duration>,
    total_deadline: Duration,
}

impl PullRetryPolicy {
    pub const DEFAULT_BACKOFF: [Duration; 3] = [
        Duration::from_secs(2),
        Duration::from_secs(6),
        Duration::from_secs(15),
    ];
    pub const DEFAULT_TOTAL_DEADLINE: Duration = Duration::from_secs(90);

    pub fn new(backoff: impl Into<Vec<Duration>>, total_deadline: Duration) -> Self {
        Self {
            backoff: backoff.into(),
            total_deadline,
        }
    }

    pub fn max_attempts(&self) -> usize {
        self.backoff.len().saturating_add(1)
    }

    pub fn backoff(&self) -> &[Duration] {
        &self.backoff
    }

    pub fn total_deadline(&self) -> Duration {
        self.total_deadline
    }

    /// Execute an OCI image pull with bounded retries for transient pull
    /// failures only, emitting a structured `tracing` event per attempt.
    pub async fn execute<T, F, Fut>(&self, mut attempt_fn: F) -> Result<T, OciBuildError>
    where
        F: FnMut(usize) -> Fut,
        Fut: Future<Output = Result<T, OciBuildError>>,
    {
        let started_at = tokio::time::Instant::now();
        let deadline = started_at + self.total_deadline;
        let max_attempts = self.max_attempts();
        let deadline_ms = duration_ms(self.total_deadline);
        let mut attempt = 1usize;

        loop {
            match attempt_fn(attempt).await {
                Ok(value) => {
                    let elapsed_ms = duration_ms(started_at.elapsed());
                    if attempt > 1 {
                        tracing::info!(
                            attempt,
                            max_attempts,
                            elapsed_ms,
                            "OCI image pull succeeded after retry"
                        );
                    } else {
                        tracing::debug!(
                            attempt,
                            max_attempts,
                            elapsed_ms,
                            "OCI image pull attempt succeeded"
                        );
                    }
                    return Ok(value);
                }
                Err(error) => {
                    let failure_kind = error.pull_failure_kind();
                    let retryable = failure_kind.is_some_and(PullFailureKind::is_retryable);
                    let next_delay = retryable
                        .then(|| {
                            attempt
                                .checked_sub(1)
                                .and_then(|i| self.backoff.get(i))
                                .copied()
                        })
                        .flatten();
                    let remaining = deadline
                        .checked_duration_since(tokio::time::Instant::now())
                        .unwrap_or(Duration::ZERO);
                    let elapsed_ms = duration_ms(started_at.elapsed());
                    let failure_label = failure_kind.map_or("other", PullFailureKind::as_str);

                    if let Some(delay) = next_delay
                        && delay < remaining
                    {
                        tracing::warn!(
                            attempt,
                            max_attempts,
                            failure_kind = failure_label,
                            retry_delay_ms = duration_ms(delay),
                            elapsed_ms,
                            deadline_ms,
                            "OCI image pull failed with transient error; retrying"
                        );
                        tokio::time::sleep(delay).await;
                        if tokio::time::Instant::now() >= deadline {
                            tracing::warn!(
                                attempt,
                                max_attempts,
                                failure_kind = failure_label,
                                retryable,
                                stop_reason = "deadline_exceeded",
                                elapsed_ms = duration_ms(started_at.elapsed()),
                                deadline_ms,
                                "OCI image pull retry deadline elapsed during backoff; not retrying"
                            );
                            return Err(error);
                        }
                        attempt = attempt.saturating_add(1);
                        continue;
                    }

                    let stop_reason = if !retryable {
                        "non_retryable"
                    } else if next_delay.is_none() {
                        "attempts_exhausted"
                    } else {
                        "deadline_exceeded"
                    };
                    tracing::warn!(
                        attempt,
                        max_attempts,
                        failure_kind = failure_label,
                        retryable,
                        stop_reason,
                        elapsed_ms,
                        deadline_ms,
                        "OCI image pull failed; not retrying"
                    );
                    return Err(error);
                }
            }
        }
    }
}

impl Default for PullRetryPolicy {
    fn default() -> Self {
        Self::new(Self::DEFAULT_BACKOFF, Self::DEFAULT_TOTAL_DEADLINE)
    }
}

fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn contains_any(haystack: &str, needles: &[&str]) -> bool {
    needles.iter().any(|needle| haystack.contains(needle))
}

/// Remove URLs and OCI image-reference tokens from lowercased stderr so
/// repository or path segments (e.g. `acme/unauthorized-agent`) cannot spoof
/// failure classification.
fn scrub_urls_and_references(lower: &str) -> String {
    let mut cleaned = String::with_capacity(lower.len());
    for token in lower.split_whitespace() {
        let trimmed = token.trim_matches(|c: char| {
            matches!(c, '"' | '\'' | '(' | ')' | '[' | ']' | ',' | ';' | ':')
        });
        let is_url = trimmed.starts_with("http://") || trimmed.starts_with("https://");
        let is_digest_ref = trimmed.contains("@sha256:") || trimmed.contains("@sha512:");
        let is_path_ref = trimmed.contains('/')
            && trimmed != "i/o"
            && !trimmed.starts_with("net/http")
            && !trimmed.starts_with("http/");
        if is_url || is_digest_ref || is_path_ref {
            continue;
        }
        if !cleaned.is_empty() {
            cleaned.push(' ');
        }
        cleaned.push_str(token);
    }
    cleaned
}

fn contains_http_status(lower: &str, code: &str) -> bool {
    contains_delimited(
        lower,
        code,
        |b| matches!(b, b' ' | b'\t' | b'\n' | b'\r' | b':' | b'=' | b'(' | b'['),
        |b| {
            matches!(
                b,
                b' ' | b'\t' | b'\n' | b'\r' | b',' | b';' | b')' | b']' | b':' | b'.'
            )
        },
    )
}

fn contains_word(lower: &str, word: &str) -> bool {
    contains_delimited(
        lower,
        word,
        |b| !b.is_ascii_alphanumeric(),
        |b| !b.is_ascii_alphanumeric(),
    )
}

fn contains_delimited(
    lower: &str,
    needle: &str,
    before_pred: fn(u8) -> bool,
    after_pred: fn(u8) -> bool,
) -> bool {
    let bytes = lower.as_bytes();
    let len = needle.len();
    if len == 0 || bytes.len() < len {
        return false;
    }
    let mut start = 0usize;
    while let Some(rest) = lower.get(start..) {
        let Some(offset) = rest.find(needle) else {
            break;
        };
        let pos = start + offset;
        let before_ok = pos
            .checked_sub(1)
            .and_then(|i| bytes.get(i))
            .is_none_or(|&b| before_pred(b));
        let after_ok = bytes.get(pos + len).is_none_or(|&b| after_pred(b));
        if before_ok && after_ok {
            return true;
        }
        start = pos + 1;
    }
    false
}
