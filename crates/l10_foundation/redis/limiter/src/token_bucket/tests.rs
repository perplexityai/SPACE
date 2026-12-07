use std::sync::{Arc, Mutex};

use testcontainers::ContainerAsync;
use testcontainers_modules::redis::Redis;
use tracing::Subscriber;
use tracing_subscriber::{Layer, layer::Context, prelude::*, registry::LookupSpan};
use uuid::Uuid;

use super::*;
use pplx_space_db_test_fixtures::try_redis_url;

use pplx_space_test_env::TestResult;

async fn try_redis_bucket() -> TestResult<Option<(Option<ContainerAsync<Redis>>, RedisTokenBucket)>>
{
    match try_redis_url().await? {
        Some((node, url)) => Ok(Some((node, RedisTokenBucket::from_url(&url)?))),
        None => Ok(None),
    }
}

#[tokio::test]
async fn unreachable_redis_consume_errors() {
    // A bucket pointed at a dead endpoint surfaces an error from `consume`,
    // which the caller turns into a fail-open admit.
    let bucket = RedisTokenBucket::from_url("redis://127.0.0.1:1").expect("pool builds lazily");
    let result = bucket.consume("test:unreachable", 6.0, 60.0, 1.0).await;
    assert!(
        result.is_err(),
        "consume against an unreachable Redis must error so the caller fails open"
    );
}

#[tokio::test]
async fn redis_consume_records_client_span_on_error() {
    let bucket = RedisTokenBucket::from_url("redis://127.0.0.1:1").expect("pool builds lazily");
    let capture = RedisSpanCapture::default();
    let subscriber = tracing_subscriber::registry().with(capture.clone());

    let guard = tracing::subscriber::set_default(subscriber);
    let result = bucket.consume("test:trace", 6.0, 60.0, 1.0).await;
    drop(guard);

    assert!(result.is_err(), "dead Redis endpoint should fail consume");
    let spans = capture.spans.lock().unwrap().clone();
    let span = spans
        .iter()
        .find(|span| span.name == "redis.client")
        .expect("consume should emit a redis.client span");

    for (field, want) in [
        ("otel.kind", "client"),
        ("otel.name", "redis EVALSHA"),
        ("operation.name", "redis.client"),
        ("db.system", "redis"),
        ("db.operation", "EVALSHA"),
        ("db.operation.name", "EVALSHA"),
        ("server.address", "127.0.0.1"),
        ("server.port", "1"),
        ("network.transport", "tcp"),
        ("otel.status_code", "ERROR"),
    ] {
        assert_eq!(
            field_value(&span.fields, field).as_deref(),
            Some(want),
            "field {field}; fields={:?}",
            span.fields,
        );
    }
    assert!(
        field_value(&span.fields, "otel.status_description").is_some(),
        "error span should record a status description: {:?}",
        span.fields,
    );
}

#[tokio::test]
async fn shared_bucket_allows_burst_then_rejects() -> TestResult {
    let Some((_node, bucket)) = try_redis_bucket().await? else {
        return Ok(());
    };
    let key = format!("test:{}", Uuid::now_v7());

    // Tiny refill + single-token burst: the first consume drains it, the
    // second is rejected because refill over the round-trip is negligible.
    let first = bucket.consume(&key, 0.001, 1.0, 1.0).await?;
    assert!(
        matches!(first, ConsumeOutcome::Admitted { .. }),
        "{first:?}"
    );

    let second = bucket.consume(&key, 0.001, 1.0, 1.0).await?;
    assert!(
        matches!(second, ConsumeOutcome::RateLimited { .. }),
        "{second:?}"
    );
    Ok(())
}

#[derive(Clone, Debug, Default)]
struct RedisSpanCapture {
    spans: Arc<Mutex<Vec<CapturedSpan>>>,
}

#[derive(Clone, Debug)]
struct CapturedSpan {
    name: &'static str,
    fields: Vec<(String, String)>,
}

impl<S> Layer<S> for RedisSpanCapture
where
    S: Subscriber + for<'span> LookupSpan<'span>,
{
    fn on_new_span(
        &self,
        attrs: &tracing::span::Attributes<'_>,
        _id: &tracing::span::Id,
        _ctx: Context<'_, S>,
    ) {
        if attrs.metadata().name() != "redis.client" {
            return;
        }

        let mut visitor = pplx_space_observability::test_capture::RecordingVisitor::default();
        attrs.record(&mut visitor);
        self.spans.lock().unwrap().push(CapturedSpan {
            name: attrs.metadata().name(),
            fields: visitor.into_fields(),
        });
    }

    fn on_record(
        &self,
        id: &tracing::span::Id,
        values: &tracing::span::Record<'_>,
        ctx: Context<'_, S>,
    ) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        if span.metadata().name() != "redis.client" {
            return;
        }

        let mut visitor = pplx_space_observability::test_capture::RecordingVisitor::default();
        values.record(&mut visitor);
        if let Some(captured) = self.spans.lock().unwrap().last_mut() {
            captured.fields.extend(visitor.into_fields());
        }
    }
}

fn field_value(fields: &[(String, String)], name: &str) -> Option<String> {
    fields
        .iter()
        .rev()
        .find(|(field_name, _)| field_name == name)
        .map(|(_, value)| value.clone())
}

#[tokio::test]
async fn concurrent_consumers_cannot_overspend_shared_bucket() -> TestResult {
    let Some((_node, bucket)) = try_redis_bucket().await? else {
        return Ok(());
    };
    let key = format!("test:{}", Uuid::now_v7());

    let first = bucket.consume(&key, 0.001, 1.0, 1.0);
    let second = bucket.consume(&key, 0.001, 1.0, 1.0);
    let (first, second) = tokio::join!(first, second);

    let outcomes = [first?, second?];
    let admitted = outcomes
        .iter()
        .filter(|outcome| matches!(outcome, ConsumeOutcome::Admitted { .. }))
        .count();
    let rejected = outcomes
        .iter()
        .filter(|outcome| matches!(outcome, ConsumeOutcome::RateLimited { .. }))
        .count();
    assert_eq!(
        admitted, 1,
        "exactly one consumer spends the token: {outcomes:?}"
    );
    assert_eq!(
        rejected, 1,
        "the other consumer is rate limited: {outcomes:?}"
    );
    Ok(())
}

/// A bucket on the cluster named by `SPACE_TEST_REDIS_CLUSTER_URL`, or `None`
/// to skip: no cluster-mode container is started on demand.
fn try_cluster_bucket() -> TestResult<Option<RedisTokenBucket>> {
    match std::env::var("SPACE_TEST_REDIS_CLUSTER_URL") {
        Ok(url) if !url.trim().is_empty() => Ok(Some(RedisTokenBucket::from_cluster_url(&url)?)),
        _ => Ok(None),
    }
}

#[tokio::test]
async fn a_cluster_bucket_limits_keys_on_every_shard() -> TestResult {
    let Some(bucket) = try_cluster_bucket()? else {
        return Ok(());
    };
    // Enough keys that their slots cover every shard of a small cluster.
    let run = Uuid::now_v7();
    for index in 0..32 {
        let key = format!("test:cluster:{run}:{index}");
        bucket.clear(&key).await?;
        assert!(matches!(
            bucket.consume(&key, 0.001, 1.0, 1.0).await?,
            ConsumeOutcome::Admitted { .. }
        ));
        assert!(matches!(
            bucket.consume(&key, 0.001, 1.0, 1.0).await?,
            ConsumeOutcome::RateLimited { .. }
        ));
        bucket.clear(&key).await?;
    }
    Ok(())
}

#[tokio::test]
async fn an_unreachable_cluster_errors_within_the_timeout() {
    // A non-routable address never answers, so only the timeout ends the take.
    let bucket = RedisTokenBucket::from_cluster_url("redis://10.255.255.1:6379")
        .expect("the client builds lazily")
        .with_timeout(Duration::from_millis(50));
    let started = std::time::Instant::now();
    let result = bucket.consume("test:unreachable", 6.0, 60.0, 1.0).await;
    assert!(result.is_err(), "{result:?}");
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "{:?}",
        started.elapsed()
    );
}
