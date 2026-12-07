use pplx_space_db_test_fixtures::try_redis_url;
use pplx_space_substrate::retry_after::{RETRY_AFTER_FLOOR, RETRY_AFTER_JITTER};
use pplx_space_test_env::TestResult;

use super::*;

#[tokio::test]
async fn an_unset_rate_admits_everything() {
    let cap = RestoreRouteRateCap::with_config(RestoreRouteRateCapConfig {
        rps: None,
        burst: 1.0,
        redis_url: Some("redis://127.0.0.1:1".to_string()),
    });
    for _ in 0..100 {
        assert_eq!(cap.check().await, Ok(()));
    }
}

#[tokio::test]
async fn a_rate_without_redis_fails_open() {
    let cap = RestoreRouteRateCap::with_config(RestoreRouteRateCapConfig {
        rps: Some(0.001),
        burst: 1.0,
        redis_url: None,
    });
    for _ in 0..3 {
        assert_eq!(cap.check().await, Ok(()));
    }
}

#[tokio::test]
async fn an_unreachable_redis_fails_open() -> TestResult {
    // Nothing listens on port 1, so every take errors.
    let bucket = RequestRateBucket::from_url("redis://127.0.0.1:1")?;
    let cap = RestoreRouteRateCap::with_bucket(0.001, 1.0, bucket);
    for _ in 0..3 {
        assert_eq!(cap.check().await, Ok(()));
    }
    Ok(())
}

#[tokio::test]
async fn an_empty_bucket_refuses_with_a_jittered_hint() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    // The bucket key is fixed, so this test takes its own logical DB of a
    // shared test Redis.
    let bucket = RequestRateBucket::from_url(&format!("{}/8", url.trim_end_matches('/')))?;
    bucket.clear().await?;
    // A burst of two that refills too slowly to grant a third during the test.
    let cap = RestoreRouteRateCap::with_bucket(0.001, 2.0, bucket);

    assert_eq!(cap.check().await, Ok(()));
    assert_eq!(cap.check().await, Ok(()));
    for _ in 0..5 {
        let refused = cap.check().await.expect_err("an empty bucket refuses");
        assert!(refused.retry_after >= RETRY_AFTER_FLOOR, "{refused:?}");
        // At 0.001/s the next token is about 1000 s away.
        assert!(
            refused.retry_after <= Duration::from_secs(1000) + RETRY_AFTER_JITTER,
            "{refused:?}"
        );
    }
    Ok(())
}
