use std::sync::{Arc, Mutex};

use testcontainers::ContainerAsync;
use testcontainers_modules::redis::Redis;
use tracing::Subscriber;
use tracing_subscriber::{Layer, layer::Context, prelude::*, registry::LookupSpan};
use uuid::Uuid;

use super::*;
use pplx_space_db_test_fixtures::{try_redis_cluster_url, try_redis_url};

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

#[tokio::test]
async fn a_key_lives_until_its_bucket_is_full_again() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let bucket = RedisTokenBucket::from_url(&url)?;
    let mut conn = redis::Client::open(url.as_str())?
        .get_multiplexed_async_connection()
        .await?;
    let key = format!("test:{}", Uuid::now_v7());

    // One token of a 1000-rps bucket refills in a millisecond: the key goes
    // within about a second, not the bucket's whole refill time.
    bucket.consume(&key, 1000.0, 1000.0, 1.0).await?;
    let ttl: i64 = redis::cmd("TTL").arg(&key).query_async(&mut conn).await?;
    assert!((1..=2).contains(&ttl), "{ttl}");

    // An empty single-token bucket at 0.01 rps refills in 100 s.
    let slow = format!("test:{}", Uuid::now_v7());
    bucket.consume(&slow, 0.01, 1.0, 1.0).await?;
    let ttl: i64 = redis::cmd("TTL").arg(&slow).query_async(&mut conn).await?;
    assert!((100..=101).contains(&ttl), "{ttl}");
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

/// A bucket on the cluster from [`try_redis_cluster_url`]: the one CI
/// publishes, or a one-node cluster container that owns every slot.
async fn try_cluster_bucket()
-> TestResult<Option<(Option<ContainerAsync<Redis>>, String, RedisTokenBucket)>> {
    match try_redis_cluster_url().await? {
        Some((node, url)) => {
            let bucket = RedisTokenBucket::from_cluster_url(&url)?;
            Ok(Some((node, url, bucket)))
        }
        None => Ok(None),
    }
}

#[tokio::test]
async fn a_cluster_bucket_limits_keys_on_every_shard() -> TestResult {
    let Some((_node, _url, bucket)) = try_cluster_bucket().await? else {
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

/// A peer that accepts connections and never answers, so only a timeout can
/// end a command sent to it. The listener and every accepted socket live as
/// long as the returned task.
async fn stalled_peer() -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a local port");
    let address = listener.local_addr().expect("listener address");
    let task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });
    (format!("redis://{address}"), task)
}

const SHORT_TIMEOUT: Duration = Duration::from_millis(50);

fn assert_timed_out(result: Result<ConsumeOutcome, BucketError>, started: std::time::Instant) {
    assert!(
        matches!(result, Err(BucketError::Timeout(bound)) if bound == SHORT_TIMEOUT),
        "a stalled peer ends the take by its timeout: {result:?}"
    );
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn a_stalled_cluster_times_out_within_the_take_bound() {
    let (url, _peer) = stalled_peer().await;
    let bucket = RedisTokenBucket::from_cluster_url(&url)
        .expect("the client builds lazily")
        .with_timeout(SHORT_TIMEOUT);
    let started = std::time::Instant::now();
    let result = bucket.consume("test:stalled", 6.0, 60.0, 1.0).await;
    assert_timed_out(result, started);
}

#[tokio::test]
async fn a_stalled_redis_times_out_within_the_take_bound() {
    let (url, _peer) = stalled_peer().await;
    let bucket = RedisTokenBucket::from_url(&url)
        .expect("the pool builds lazily")
        .with_timeout(SHORT_TIMEOUT);
    let started = std::time::Instant::now();
    let result = bucket.consume("test:stalled", 6.0, 60.0, 1.0).await;
    assert_timed_out(result, started);
}

/// A proxy to `target` that holds each new connection for `delay` before
/// relaying it, so opening a connection through it outlasts a short take.
async fn slow_to_connect_proxy(
    target: String,
    delay: Duration,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a local port");
    let address = listener.local_addr().expect("listener address");
    let task = tokio::spawn(async move {
        while let Ok((mut inbound, _)) = listener.accept().await {
            let target = target.clone();
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                if let Ok(mut outbound) = tokio::net::TcpStream::connect(&target).await {
                    let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
        }
    });
    (format!("redis://{address}"), task)
}

#[tokio::test]
async fn a_cluster_setup_slower_than_a_take_still_connects() -> TestResult {
    let Some((_node, url, _)) = try_cluster_bucket().await? else {
        return Ok(());
    };
    let target = url
        .trim_start_matches("redis://")
        .trim_end_matches('/')
        .to_string();
    // Reaching the seed node takes three take bounds; the slot map then
    // points the client straight at the node.
    let (proxied, _proxy) = slow_to_connect_proxy(target, SHORT_TIMEOUT * 3).await;
    let bucket = RedisTokenBucket::from_cluster_url(&proxied)?.with_timeout(SHORT_TIMEOUT);
    let key = format!("test:slow-setup:{}", Uuid::now_v7());

    let started = std::time::Instant::now();
    let first = bucket.consume(&key, 100.0, 100.0, 1.0).await;
    assert_timed_out(first, started);

    // The setup outlives the take that started it. A setup restarted by each
    // take would time out again here, every time.
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    let outcome = loop {
        tokio::time::sleep(SHORT_TIMEOUT).await;
        match bucket.consume(&key, 100.0, 100.0, 1.0).await {
            Ok(outcome) => break outcome,
            Err(_) if std::time::Instant::now() < deadline => {}
            Err(error) => return Err(error.into()),
        }
    };
    assert!(
        matches!(outcome, ConsumeOutcome::Admitted { .. }),
        "{outcome:?}"
    );
    bucket.clear(&key).await?;
    Ok(())
}

fn unconnected_pool(size: usize) -> ClusterPool {
    let client = ClusterClient::new(["redis://127.0.0.1:1"]).expect("the client builds lazily");
    ClusterPool::new(&client, size)
}

#[test]
fn takes_avoid_a_connection_holding_stalled_takes() {
    let pool = unconnected_pool(3);
    // Two takes stuck on one connection, as behind a lost packet.
    let stalled = pool.least_loaded();
    let stalled_state = Arc::clone(stalled.state);
    stalled_state.in_flight.fetch_add(1, Ordering::Relaxed);
    let also_stalled = InFlight {
        state: stalled.state,
    };
    for _ in 0..10 {
        let taken = pool.least_loaded();
        assert!(
            !Arc::ptr_eq(taken.state, &stalled_state),
            "a new take went to the stalled connection"
        );
    }
    drop(also_stalled);
    drop(stalled);
    assert_eq!(stalled_state.in_flight.load(Ordering::Relaxed), 0);
}

#[test]
fn idle_takes_rotate_over_every_connection() {
    let pool = unconnected_pool(4);
    let mut used: Vec<_> = (0..4)
        .map(|_| Arc::as_ptr(pool.least_loaded().state))
        .collect();
    used.sort();
    used.dedup();
    assert_eq!(used.len(), 4, "sequential takes reuse one connection");
}

#[test]
fn a_pool_has_at_least_one_connection() {
    let pool = unconnected_pool(0);
    assert_eq!(pool.connections.len(), 1);
    drop(pool.least_loaded());
}

#[tokio::test]
async fn cluster_takes_spread_over_every_connection() -> TestResult {
    let Some((_node, _url, bucket)) = try_cluster_bucket().await? else {
        return Ok(());
    };
    let key = format!("test:cluster-spread:{}", Uuid::now_v7());
    for _ in 0..DEFAULT_CLUSTER_CONNECTIONS * 2 {
        assert!(matches!(
            bucket.consume(&key, 1000.0, 1000.0, 1.0).await?,
            ConsumeOutcome::Admitted { .. }
        ));
    }
    let Backend::Cluster(pool) = &bucket.backend else {
        panic!("a cluster bucket");
    };
    for state in &pool.connections {
        assert!(
            state.connection.get().is_some(),
            "a connection never opened"
        );
        assert_eq!(state.in_flight.load(Ordering::Relaxed), 0);
    }
    bucket.clear(&key).await?;
    Ok(())
}
