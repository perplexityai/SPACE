use std::sync::Mutex;

use super::*;

/// Buckets that hold `tokens` each and never refill, or always fail.
#[derive(Default)]
struct FakeBucket {
    tokens: u32,
    fail: bool,
    taken: Mutex<HashMap<String, u32>>,
}

impl FakeBucket {
    fn holding(tokens: u32) -> Self {
        Self {
            tokens,
            ..Self::default()
        }
    }

    fn keys(&self) -> Vec<String> {
        let mut keys: Vec<_> = self.taken.lock().unwrap().keys().cloned().collect();
        keys.sort();
        keys
    }
}

impl TokenBucket for FakeBucket {
    type Error = &'static str;

    async fn take(&self, key: &str, _rps: f64, _burst: f64) -> Result<Taken, Self::Error> {
        if self.fail {
            return Err("down");
        }
        let mut taken = self.taken.lock().unwrap();
        let count = taken.entry(key.to_string()).or_default();
        if *count < self.tokens {
            *count += 1;
            Ok(Taken::Admitted)
        } else {
            Ok(Taken::Refused { remaining: 0.0 })
        }
    }
}

const ROUTE: &str = "POST /v2/sandboxes/{sandboxID}/connect";

fn limits(limit: RouteLimit) -> RateLimits {
    RateLimits {
        default: RouteLimit::per_caller(1.0),
        routes: HashMap::from([(ROUTE.to_string(), limit)]),
    }
}

fn limiter(mode: RateLimitMode, bucket: FakeBucket) -> RequestRateLimiter<FakeBucket> {
    RequestRateLimiter::new(mode, "test", bucket)
}

#[tokio::test]
async fn a_caller_limit_is_per_route_and_per_caller() {
    let limiter = limiter(RateLimitMode::Enforce, FakeBucket::holding(1));
    let limits = limits(RouteLimit::per_caller(0.5));
    assert_eq!(
        limiter.check(&limits, ROUTE, Some("key-1")).await,
        Decision::Admitted
    );
    // One token short at 0.5 rps is two seconds.
    assert_eq!(
        limiter.check(&limits, ROUTE, Some("key-1")).await,
        Decision::Refused {
            retry_after: Duration::from_secs(2)
        }
    );
    assert_eq!(
        limiter.check(&limits, ROUTE, Some("key-2")).await,
        Decision::Admitted
    );
    assert_eq!(
        limiter.check(&limits, "GET /other", Some("key-1")).await,
        Decision::Admitted
    );
    // No credential, no caller bucket.
    for _ in 0..3 {
        assert_eq!(
            limiter.check(&limits, ROUTE, None).await,
            Decision::Admitted
        );
    }
}

#[tokio::test]
async fn a_cluster_limit_caps_the_total_across_callers() {
    let limiter = limiter(RateLimitMode::Enforce, FakeBucket::holding(1));
    let limits = limits(RouteLimit {
        caller: None,
        cluster: Some(1.0),
    });
    assert_eq!(
        limiter.check(&limits, ROUTE, Some("key-1")).await,
        Decision::Admitted
    );
    for credential in [Some("key-2"), None] {
        assert!(matches!(
            limiter.check(&limits, ROUTE, credential).await,
            Decision::Refused { .. }
        ));
    }
}

#[tokio::test]
async fn a_caller_refusal_does_not_charge_the_cluster() {
    let limiter = limiter(RateLimitMode::Enforce, FakeBucket::holding(1));
    // Spend key-1's caller token only, leaving the cluster token.
    assert_eq!(
        limiter
            .check(&limits(RouteLimit::per_caller(1.0)), ROUTE, Some("key-1"))
            .await,
        Decision::Admitted
    );
    let limits = limits(RouteLimit {
        caller: Some(1.0),
        cluster: Some(1.0),
    });
    assert!(matches!(
        limiter.check(&limits, ROUTE, Some("key-1")).await,
        Decision::Refused { .. }
    ));
    // The cluster token is still there for another caller.
    assert_eq!(
        limiter.check(&limits, ROUTE, Some("key-2")).await,
        Decision::Admitted
    );
}

#[tokio::test]
async fn observe_charges_but_admits_and_off_charges_nothing() {
    let observe = limiter(RateLimitMode::Observe, FakeBucket::holding(0));
    assert_eq!(
        observe
            .check(&RateLimits::default(), ROUTE, Some("key-1"))
            .await,
        Decision::WouldRefuse
    );
    let off = limiter(RateLimitMode::Off, FakeBucket::holding(0));
    assert_eq!(
        off.check(&RateLimits::default(), ROUTE, Some("key-1"))
            .await,
        Decision::Off
    );
    assert!(off.bucket.keys().is_empty());
}

#[tokio::test]
async fn a_bucket_error_admits() {
    let limiter = limiter(
        RateLimitMode::Enforce,
        FakeBucket {
            fail: true,
            ..FakeBucket::default()
        },
    );
    assert_eq!(
        limiter
            .check(&RateLimits::default(), ROUTE, Some("key-1"))
            .await,
        Decision::BucketError("down".to_string())
    );
}

#[tokio::test]
async fn keys_carry_the_prefix_a_hashed_caller_and_no_hash_tag() {
    let limiter = limiter(RateLimitMode::Enforce, FakeBucket::holding(1));
    let limits = limits(RouteLimit {
        caller: Some(1.0),
        cluster: Some(1.0),
    });
    limiter.check(&limits, ROUTE, Some("key-1")).await;
    let caller = blake3::hash(b"key-1").to_hex();
    assert_eq!(
        limiter.bucket.keys(),
        [
            format!("test:caller:{caller}:POST /v2/sandboxes/<sandboxID>/connect"),
            "test:cluster:POST /v2/sandboxes/<sandboxID>/connect".to_string(),
        ]
    );
}
