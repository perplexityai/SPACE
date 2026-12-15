use std::time::Duration;

use pplx_space_rate_limit::{Quota, Taken, TokenBucket};

use super::{RequestRateBucket, redis_key};

#[test]
fn redis_keys_have_no_braces_and_stay_distinct() {
    assert_eq!(redis_key("GET /v1/{id}"), "GET /v1/%7Bid%7D");
    assert_ne!(redis_key("route:{id}"), redis_key("route:%7Bid%7D"));
    assert_ne!(redis_key("route:{id}"), redis_key("route:<id>"));
}

fn unreachable_bucket() -> RequestRateBucket {
    // Port 1 refuses connections, so a take that reached Redis would fail
    // with a connection error rather than the result asserted.
    RequestRateBucket::from_url("redis://127.0.0.1:1")
        .expect("a lazy pool builds without connecting")
        .with_timeout(Duration::from_millis(50))
}

#[tokio::test]
async fn invalid_quotas_and_costs_fail_before_redis() {
    let bucket = unreachable_bucket();
    for (rate, burst, cost) in [
        (0.0, 1.0, 1.0),
        (f64::NAN, 1.0, 1.0),
        (1.0, 0.0, 1.0),
        (1.0, f64::INFINITY, 1.0),
        (1.0, 1.0, -1.0),
    ] {
        let error = bucket
            .take("k", Quota { rate, burst }, cost)
            .await
            .expect_err("an invalid take is refused");
        assert!(
            error.to_string().starts_with("invalid request-rate take"),
            "{rate} {burst} {cost}: {error}"
        );
    }
}

#[tokio::test]
async fn a_cost_above_burst_never_fits() -> Result<(), Box<dyn std::error::Error>> {
    let taken = unreachable_bucket()
        .take(
            "k",
            Quota {
                rate: 1.0,
                burst: 0.5,
            },
            1.0,
        )
        .await?;
    assert_eq!(
        taken,
        Taken::Refused {
            wait: Duration::MAX
        }
    );
    Ok(())
}
