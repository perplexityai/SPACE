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
async fn a_cluster_bucket_discovers_shards_before_its_first_charge() -> TestResult {
    let Some((_node, url)) = try_redis_cluster_url().await? else {
        return Ok(());
    };
    let target = url.trim_start_matches("redis://").trim_end_matches('/');
    let (proxied, _proxy) = slow_to_connect_proxy(target.to_owned(), SHORT_TIMEOUT * 3).await;
    let bucket = RedisTokenBucket::from_cluster_url(&proxied)?.with_timeout(SHORT_TIMEOUT);
    let Backend::Cluster(pool) = &bucket.backend else {
        panic!("a cluster bucket");
    };
    tokio::time::timeout(CLUSTER_SETUP_TIMEOUT, async {
        while pool.status().available == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("no connection before the first request");
    let key = format!("test:warmup:{}", Uuid::now_v7());
    assert!(matches!(
        bucket.consume(&key, 0.001, 1.0, 1.0).await?,
        ConsumeOutcome::Admitted { .. }
    ));
    bucket.clear(&key).await?;
    Ok(())
}

#[tokio::test]
async fn a_cluster_setup_slower_than_a_take_still_connects() -> TestResult {
    let Some((_node, url)) = try_redis_cluster_url().await? else {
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
    let Backend::Cluster(pool) = &bucket.backend else {
        panic!("a cluster bucket");
    };
    // Cover both first use and growth while the only warm connection is busy.
    for size in 1..=2 {
        let _busy = if size == 2 {
            Some(pool.get().await?)
        } else {
            None
        };
        let key = format!("test:slow-setup:{}", Uuid::now_v7());
        let started = Instant::now();
        let take = bucket.consume(&key, 0.001, 1.0, 1.0);
        if size == 1 {
            assert_timed_out(take.await, started);
        } else {
            let other = bucket.clone();
            let (first, second) = tokio::join!(take, other.consume(&key, 0.001, 1.0, 1.0));
            assert_timed_out(first, started);
            assert_timed_out(second, started);
        }

        // One setup survives across clones, without a retry. Neither
        // abandoned take may spend the only token when setup completes.
        tokio::time::timeout(CLUSTER_SETUP_TIMEOUT, async {
            while pool.status().available == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("pool failed to grow to {size}"));
        assert_eq!(pool.status().size, size);
        assert!(matches!(
            bucket.consume(&key, 0.001, 1.0, 1.0).await?,
            ConsumeOutcome::Admitted { .. }
        ));
        bucket.clear(&key).await?;
    }
    Ok(())
}

#[tokio::test]
async fn warm_bucket_does_not_wait_for_an_unrelated_primary() -> TestResult {
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    // Two local primaries. Both answer discovery, then the second stops
    // answering. The first continues serving the same cached script.
    let first = TcpListener::bind("127.0.0.1:0").await?;
    let second = TcpListener::bind("127.0.0.1:0").await?;
    let seed = first.local_addr()?;
    let slots = format!(
        "*2\r\n*3\r\n:0\r\n:8191\r\n*2\r\n$9\r\n127.0.0.1\r\n:{}\r\n\
         *3\r\n:8192\r\n:16383\r\n*2\r\n$9\r\n127.0.0.1\r\n:{}\r\n",
        seed.port(),
        second.local_addr()?.port()
    );
    let stalled = Arc::new(AtomicBool::new(false));
    let stall_next_command = Arc::new(AtomicBool::new(false));
    for (listener, unrelated) in [(first, false), (second, true)] {
        let slots = slots.clone();
        let stalled = Arc::clone(&stalled);
        let stall_next_command = Arc::clone(&stall_next_command);
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let slots = slots.clone();
                let stalled = Arc::clone(&stalled);
                let stall_next_command = Arc::clone(&stall_next_command);
                tokio::spawn(async move {
                    let mut decoder = Default::default();
                    while let Ok(value) =
                        redis::parse_redis_value_async(&mut decoder, &mut socket).await
                    {
                        if unrelated && stalled.load(Ordering::Acquire) {
                            std::future::pending::<()>().await;
                        }
                        let args: Vec<String> =
                            redis::from_redis_value(value).expect("Redis command");
                        let reply = match args[0].as_str() {
                            "CLIENT" | "READONLY" => "+OK\r\n".to_owned(),
                            "PING" => {
                                format!("+{}\r\n", args.get(1).map_or("PONG", String::as_str))
                            }
                            "CLUSTER" => slots.clone(),
                            "EVALSHA" if stall_next_command.swap(false, Ordering::AcqRel) => {
                                std::future::pending::<String>().await
                            }
                            "EVALSHA" if !unrelated => "*2\r\n:0\r\n$1\r\n0\r\n".to_owned(),
                            "DEL" if !unrelated => ":1\r\n".to_owned(),
                            _ => panic!("unexpected command: {args:?}"),
                        };
                        if socket.write_all(reply.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
    }
    let bucket = RedisTokenBucket::from_cluster_url(&format!("redis://{seed}"))?;
    let key = "test:{bar}"; // slot 5061 on the first primary
    for stall in [false, true] {
        stalled.store(stall, Ordering::Release);
        assert!(matches!(
            bucket.consume(key, 1.0, 1.0, 1.0).await?,
            ConsumeOutcome::RateLimited { .. }
        ));
    }
    tokio::time::timeout(CONSUME_TIMEOUT, bucket.clear(key)).await??;
    // Only this socket loses its reply. A subsequent take must not queue
    // behind the abandoned command when a replacement can serve it.
    stalled.store(false, Ordering::Release);
    stall_next_command.store(true, Ordering::Release);
    let short = bucket.with_timeout(SHORT_TIMEOUT);
    let start = Instant::now();
    assert_timed_out(short.consume(key, 1.0, 1.0, 1.0).await, start);
    assert!(matches!(
        short.consume(key, 1.0, 1.0, 1.0).await?,
        ConsumeOutcome::RateLimited { .. }
    ));
    Ok(())
}

#[tokio::test]
async fn queued_cluster_checkouts_can_grow_without_another_arrival() -> TestResult {
    let Some((_node, url)) = try_redis_cluster_url().await? else {
        return Ok(());
    };
    let bucket = RedisTokenBucket::from_cluster_config(&url, PoolConfig::new(2))?;
    let Backend::Cluster(pool) = &bucket.backend else {
        panic!("a cluster bucket");
    };
    // Both borrowers arrive cold and neither can return its lease until
    // the other is ready. Finishing one dial must unblock the next.
    let (_first, _second) = tokio::time::timeout(CLUSTER_SETUP_TIMEOUT, async {
        tokio::try_join!(pool.get(), pool.get())
    })
    .await
    .expect("second borrower waited for a third arrival")?;
    Ok(())
}

#[tokio::test]
async fn a_waiter_retries_growth_when_the_cooldown_ends() -> TestResult {
    let Some((_node, url)) = try_redis_cluster_url().await? else {
        return Ok(());
    };
    let bucket = RedisTokenBucket::from_cluster_config(&url, PoolConfig::new(2))?;
    let Backend::Cluster(pool) = &bucket.backend else {
        panic!("a cluster bucket");
    };
    let _busy = pool.get().await?;
    // Start just before a failed dial's cooldown ends. The only borrower
    // keeps its lease, so no return or new caller will wake this waiter.
    pool.lock_state().growth_retry_after = Some(tokio::time::Instant::now() + SHORT_TIMEOUT);
    let _second = tokio::time::timeout(CLUSTER_SETUP_TIMEOUT, pool.get())
        .await
        .expect("checkout did not retry after cooldown")?;
    Ok(())
}

#[tokio::test]
async fn cluster_takes_share_a_bounded_pool_and_skip_busy_connections() -> TestResult {
    let Some((_node, url)) = try_redis_cluster_url().await? else {
        return Ok(());
    };
    // Simulate a stalled take without opening 64 cluster connections in CI.
    let bucket = RedisTokenBucket::from_cluster_config(&url, PoolConfig::new(2))?;
    let Backend::Cluster(pool) = &bucket.backend else {
        panic!("a cluster bucket");
    };
    assert_eq!(pool.status().size, 0);
    let busy = pool.get().await?;
    let key = format!("test:cluster-pool:{}", Uuid::now_v7());
    let other = bucket.clone().with_timeout(SHORT_TIMEOUT);
    assert!(matches!(
        bucket.consume(&key, 0.001, 2.0, 1.0).await?,
        ConsumeOutcome::Admitted { .. }
    ));
    assert_eq!(pool.status().size, 2);

    // Clones share the same cap. Timing out in the queue must not spend
    // the second token or prevent a later checkout.
    let second = pool.get().await?;
    let result = other.consume(&key, 0.001, 2.0, 1.0).await;
    assert!(matches!(result, Err(BucketError::Timeout(SHORT_TIMEOUT))));
    drop(second);
    assert!(matches!(
        bucket.consume(&key, 0.001, 2.0, 1.0).await?,
        ConsumeOutcome::Admitted { .. }
    ));
    drop(busy);
    assert!(matches!(
        bucket.consume(&key, 0.001, 2.0, 1.0).await?,
        ConsumeOutcome::RateLimited { .. }
    ));
    bucket.clear(&key).await?;
    Ok(())
}

#[tokio::test]
async fn concurrent_takes_reuse_warm_connection_without_storming_stalled_shard() -> TestResult {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    // 3 Redis shards: Shard A (slots 0..=5460, healthy, 1ms EVALSHA),
    // Shard B (slots 5461..=10922, healthy), Shard C (slots 10923..=16383, blips >50ms).
    let shard_a = TcpListener::bind("127.0.0.1:0").await?;
    let shard_b = TcpListener::bind("127.0.0.1:0").await?;
    let shard_c = TcpListener::bind("127.0.0.1:0").await?;
    let seed = shard_a.local_addr()?;
    let slots = format!(
        "*3\r\n\
         *3\r\n:0\r\n:5460\r\n*2\r\n$9\r\n127.0.0.1\r\n:{}\r\n\
         *3\r\n:5461\r\n:10922\r\n*2\r\n$9\r\n127.0.0.1\r\n:{}\r\n\
         *3\r\n:10923\r\n:16383\r\n*2\r\n$9\r\n127.0.0.1\r\n:{}\r\n",
        seed.port(),
        shard_b.local_addr()?.port(),
        shard_c.local_addr()?.port(),
    );

    let shard_c_slow = Arc::new(AtomicBool::new(false));
    let accepts_a = Arc::new(AtomicUsize::new(0));
    let accepts_b = Arc::new(AtomicUsize::new(0));
    let accepts_c = Arc::new(AtomicUsize::new(0));

    for (listener, is_a, is_c, accepts) in [
        (shard_a, true, false, Arc::clone(&accepts_a)),
        (shard_b, false, false, Arc::clone(&accepts_b)),
        (shard_c, false, true, Arc::clone(&accepts_c)),
    ] {
        let slots = slots.clone();
        let shard_c_slow = Arc::clone(&shard_c_slow);
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                accepts.fetch_add(1, Ordering::Relaxed);
                let slots = slots.clone();
                let shard_c_slow = Arc::clone(&shard_c_slow);
                tokio::spawn(async move {
                    let mut decoder = Default::default();
                    while let Ok(value) =
                        redis::parse_redis_value_async(&mut decoder, &mut socket).await
                    {
                        if is_c && shard_c_slow.load(Ordering::Acquire) {
                            tokio::time::sleep(Duration::from_millis(500)).await;
                        }
                        let args: Vec<String> =
                            redis::from_redis_value(value).expect("Redis command");
                        let cmd = args.first().map(String::as_str).unwrap_or_default();
                        if is_a && cmd == "EVALSHA" {
                            tokio::time::sleep(Duration::from_millis(1)).await;
                        }
                        let reply = match cmd {
                            "CLIENT" | "READONLY" => "+OK\r\n".to_owned(),
                            "PING" => {
                                format!("+{}\r\n", args.get(1).map_or("PONG", String::as_str))
                            }
                            "CLUSTER" => slots.clone(),
                            "EVALSHA" if is_a => "*2\r\n:0\r\n$1\r\n0\r\n".to_owned(),
                            _ => panic!("unexpected command: {args:?}"),
                        };
                        if socket.write_all(reply.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
    }

    let bucket =
        RedisTokenBucket::from_cluster_url(&format!("redis://{seed}"))?.with_timeout(SHORT_TIMEOUT);
    let key = "test:{bar}"; // CRC16("bar") = 5061 -> Shard A (0..=5460)

    // Warm 1 reusable connection across all 3 shards while Shard C is healthy.
    assert!(matches!(
        bucket.consume(key, 1.0, 1.0, 1.0).await?,
        ConsumeOutcome::RateLimited { .. }
    ));

    // Shard C slows past SHORT_TIMEOUT (50ms); reset per-shard accept counters.
    shard_c_slow.store(true, Ordering::Release);
    accepts_a.store(0, Ordering::Relaxed);
    accepts_b.store(0, Ordering::Relaxed);
    accepts_c.store(0, Ordering::Relaxed);

    // Run two back-to-back waves of 10 concurrent takes to healthy Shard A while
    // the single background growth dial is still blocked on slow Shard C.
    for wave in 1..=2 {
        let mut set = tokio::task::JoinSet::new();
        for _ in 0..10 {
            let bucket = bucket.clone();
            set.spawn(async move { bucket.consume(key, 1.0, 1.0, 1.0).await });
        }
        let mut completed = 0usize;
        let mut timed_out = 0usize;
        while let Some(res) = set.join_next().await {
            match res? {
                Ok(ConsumeOutcome::RateLimited { .. } | ConsumeOutcome::Admitted { .. }) => {
                    completed += 1;
                }
                Err(BucketError::Timeout(_)) => timed_out += 1,
                Err(other) => panic!("wave {wave}: unexpected error: {other:?}"),
            }
        }
        assert_eq!(
            completed, 10,
            "wave {wave}: all 10 requests should reuse the warm connection within 50ms"
        );
        assert_eq!(
            timed_out, 0,
            "wave {wave}: no request to healthy Shard A should time out and fail open"
        );
    }

    let new_a = accepts_a.load(Ordering::Relaxed);
    let new_b = accepts_b.load(Ordering::Relaxed);
    let new_c = accepts_c.load(Ordering::Relaxed);
    assert!(
        new_a <= 1 && new_b <= 1 && new_c <= 1,
        "at most 1 bounded single-flight growth dial may hit each shard across both waves, \
         saw shard_a={new_a}, shard_b={new_b}, shard_c={new_c}"
    );
    Ok(())
}
