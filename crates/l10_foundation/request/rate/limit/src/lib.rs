//! Per-route request-rate limits over a shared token bucket.
//!
//! A limit is keyed by route, such as `POST /v2/sandboxes/{sandboxID}/connect`.
//! A route can have a bucket per caller (a hash of the credential it
//! presented), one bucket for the whole cluster, or both. Routes not listed
//! get `default`. The caller bucket is taken first, and a refusal there leaves
//! the cluster bucket alone.
//!
//! The bucket is the caller's, behind [`TokenBucket`], and so is the key
//! prefix. The limiter fails open: a bucket error admits. It emits nothing;
//! the caller records the [`Decision`].

use std::{collections::HashMap, future::Future, time::Duration};

/// The per-caller limit of every route not listed.
pub const DEFAULT_RPS: f64 = 1000.0;

/// A shared token bucket, one per key.
pub trait TokenBucket: Send + Sync {
    type Error: std::fmt::Display + Send;

    /// Refill the bucket at `key` at `rps` up to `burst`, then take one token
    /// if it holds one.
    fn take(
        &self,
        key: &str,
        rps: f64,
        burst: f64,
    ) -> impl Future<Output = Result<Taken, Self::Error>> + Send;
}

/// What a take found.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Taken {
    Admitted,
    /// Empty; `remaining` is the fraction of a token it holds.
    Refused {
        remaining: f64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLimitMode {
    /// No limiting.
    Off,
    /// Charge the buckets and report refusals, but admit everything.
    Observe,
    /// Refuse a request whose bucket is empty.
    Enforce,
}

impl RateLimitMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Observe => "observe",
            Self::Enforce => "enforce",
        }
    }
}

/// A route's limits in requests per second. `None` means no bucket.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct RouteLimit {
    pub caller: Option<f64>,
    pub cluster: Option<f64>,
}

impl RouteLimit {
    pub const fn per_caller(rps: f64) -> Self {
        Self {
            caller: Some(rps),
            cluster: None,
        }
    }
}

/// Limits by route key, and the limit of every route not listed.
#[derive(Debug, Clone, PartialEq)]
pub struct RateLimits {
    pub default: RouteLimit,
    pub routes: HashMap<String, RouteLimit>,
}

impl Default for RateLimits {
    fn default() -> Self {
        Self {
            default: RouteLimit::per_caller(DEFAULT_RPS),
            routes: HashMap::new(),
        }
    }
}

/// The outcome of one [`RequestRateLimiter::check`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// The limiter is off; nothing was charged.
    Off,
    Admitted,
    /// A bucket was empty, but the mode is observe.
    WouldRefuse,
    /// A bucket was empty: refuse, and retry after this long.
    Refused {
        retry_after: Duration,
    },
    /// The bucket failed with this error; admitted.
    BucketError(String),
}

impl Decision {
    /// A metric tag value, or `None` for [`Decision::Off`].
    pub const fn tag(&self) -> Option<&'static str> {
        match self {
            Self::Off => None,
            Self::Admitted => Some("admitted"),
            Self::WouldRefuse | Self::Refused { .. } => Some("rejected"),
            Self::BucketError(_) => Some("store_unavailable"),
        }
    }
}

pub struct RequestRateLimiter<B> {
    mode: RateLimitMode,
    key_prefix: String,
    bucket: B,
}

impl<B: TokenBucket> RequestRateLimiter<B> {
    /// Bucket keys are `<key_prefix>:<scope>:<route>`.
    pub fn new(mode: RateLimitMode, key_prefix: impl Into<String>, bucket: B) -> Self {
        Self {
            mode,
            key_prefix: key_prefix.into(),
            bucket,
        }
    }

    pub fn mode(&self) -> RateLimitMode {
        self.mode
    }

    /// Charge `route`'s buckets under `limits` for one request. `credential`
    /// is the caller's raw credential; without one the request skips the
    /// caller bucket.
    pub async fn check(
        &self,
        limits: &RateLimits,
        route: &str,
        credential: Option<&str>,
    ) -> Decision {
        if self.mode == RateLimitMode::Off {
            return Decision::Off;
        }
        let limit = limits.routes.get(route).unwrap_or(&limits.default);
        let caller = credential
            .filter(|credential| !credential.is_empty())
            .map(|credential| format!("caller:{}", blake3::hash(credential.as_bytes()).to_hex()));
        let buckets = [
            (limit.caller, caller),
            (limit.cluster, Some("cluster".to_string())),
        ];
        for (rps, scope) in buckets {
            let (Some(rps), Some(scope)) = (rps, scope) else {
                continue;
            };
            // The bucket holds one second of the limit, and at least one token
            // so a limit under 1 rps can ever admit.
            match self
                .bucket
                .take(&self.bucket_key(&scope, route), rps, rps.max(1.0))
                .await
            {
                Ok(Taken::Admitted) => {}
                Ok(Taken::Refused { remaining }) => {
                    return match self.mode {
                        RateLimitMode::Enforce => Decision::Refused {
                            retry_after: retry_after(remaining, rps),
                        },
                        _ => Decision::WouldRefuse,
                    };
                }
                Err(error) => return Decision::BucketError(error.to_string()),
            }
        }
        Decision::Admitted
    }

    /// Redis Cluster hashes only a key's first `{...}`, so the route
    /// template's braces are written `<`/`>` to keep routes from all landing
    /// on one slot.
    fn bucket_key(&self, scope: &str, route: &str) -> String {
        format!(
            "{}:{scope}:{}",
            self.key_prefix,
            route.replace('{', "<").replace('}', ">")
        )
    }
}

/// Seconds until the missing token refills, at least one.
fn retry_after(remaining: f64, rps: f64) -> Duration {
    Duration::from_secs_f64(((1.0 - remaining) / rps).ceil().clamp(1.0, 3600.0))
}

#[cfg(test)]
mod tests;
