use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use deadpool::managed;
use deadpool_redis::{Config as RedisPoolConfig, Pool, PoolConfig, Runtime};
use redis::Script;
use redis::cluster::ClusterClient;
use redis::cluster_async::ClusterConnection;
use tracing::Instrument as _;

use crate::span::{RedisEndpoint, record_redis_result, redis_client_span};

mod metrics;
#[cfg(test)]
mod tests;

/// Hard wall-clock bound on a single consume (pool checkout + `EVALSHA`). A
/// Redis that accepts connections but stalls — or an exhausted pool behind
/// stalled commands — would otherwise hang the caller indefinitely instead of
/// returning an error it can fail open on. Redis token-bucket ops are
/// sub-millisecond in-region, so this is generous.
const CONSUME_TIMEOUT: Duration = Duration::from_millis(500);

/// Each checkout holds one cluster connection for the entire script. The
/// pool grows on demand; one cluster connection can open sockets to many nodes.
const CLUSTER_POOL_MAX_SIZE: usize = 64;
const CLUSTER_SETUP_TIMEOUT: Duration = Duration::from_secs(2);

/// Outcome of a single atomic token-bucket consume against Redis.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ConsumeOutcome {
    Admitted { remaining: f64 },
    RateLimited { remaining: f64 },
}

#[derive(Debug, thiserror::Error)]
pub enum BucketError {
    #[error("redis pool build failed: {0}")]
    Build(#[from] deadpool_redis::CreatePoolError),
    #[error("redis cluster pool build failed: {0}")]
    ClusterBuild(#[from] managed::BuildError),
    #[error("redis pool checkout failed: {0}")]
    Pool(#[from] deadpool_redis::PoolError),
    #[error("redis endpoint parse failed: {0}")]
    Endpoint(#[source] redis::RedisError),
    #[error("redis command failed: {0}")]
    Redis(#[from] redis::RedisError),
    #[error("redis returned an unparseable token count: {0:?}")]
    Parse(String),
    #[error("redis consume timed out after {0:?}")]
    Timeout(Duration),
    #[error("redis cluster setup task failed: {0}")]
    ClusterSetup(#[from] tokio::task::JoinError),
}

/// A shared, cluster-wide token bucket backed by a single Redis key.
///
/// One atomic `EVALSHA` per admission performs refill + consume + TTL using the
/// Redis server clock, so every client replica shares one rate with no
/// client-clock skew, no `SELECT … FOR UPDATE`, and no transaction. The connection pool is lazy, so constructing this never blocks
/// on Redis reachability; connection failures surface at consume time and the
/// caller fails open.
#[derive(Clone)]
pub struct RedisTokenBucket {
    backend: Backend,
    endpoint: RedisEndpoint,
    timeout: Duration,
}

#[derive(Clone)]
enum Backend {
    /// A standalone or replication-group primary, through a pool.
    Standalone(Pool),
    /// Redis Cluster routes each key to its shard. Deadpool shares the pool
    /// across clones, but never lends a checked-out connection to another take.
    Cluster(managed::Pool<ClusterManager>),
}

struct ClusterManager {
    client: ClusterClient,
    background_setup: Arc<tokio::sync::Mutex<()>>,
}

// Cancelling the future doesn't drain the multiplexed reply. Detach the
// lease on cancellation so the next charge can't queue behind that reply.
struct InFlight(Option<managed::Object<ClusterManager>>);

impl Drop for InFlight {
    fn drop(&mut self) {
        if let Some(lease) = self.0.take() {
            drop(managed::Object::take(lease));
        }
    }
}

impl managed::Manager for ClusterManager {
    type Type = ClusterConnection;
    type Error = redis::RedisError;

    async fn create(&self) -> redis::RedisResult<ClusterConnection> {
        self.client.get_async_connection().await
    }

    // A cluster PING would wait for every primary, not just the key's shard.
    async fn recycle(
        &self,
        _: &mut ClusterConnection,
        _: &managed::Metrics,
    ) -> managed::RecycleResult<Self::Error> {
        Ok(())
    }
}

/// Every new connection needs shard discovery, not just the first one.
/// Let one checkout per pool outlive its caller so repeated short deadlines
/// cannot keep cancelling growth. Never detach a token charge.
async fn cluster_checkout(
    pool: &managed::Pool<ClusterManager>,
) -> Result<managed::Object<ClusterManager>, BucketError> {
    let status = pool.status();
    if status.available != 0 || status.size >= status.max_size {
        return Ok(pool.get().await?);
    }
    // Status is only a hint. Bound detached work across clones even if many
    // callers see the same snapshot. Don't serialize normal pool checkouts.
    let Ok(guard) = pool.manager().background_setup.clone().try_lock_owned() else {
        return Ok(pool.get().await?);
    };
    let pool = pool.clone();
    let setup = tokio::spawn(async move {
        let _guard = guard;
        tokio::time::timeout(CLUSTER_SETUP_TIMEOUT, pool.get()).await
    });
    let checkout = setup
        .await?
        .map_err(|_| BucketError::Timeout(CLUSTER_SETUP_TIMEOUT))?;
    Ok(checkout?)
}

// The Lua source lives in a sibling `token_bucket.lua` (KEYS/ARGV contract
// documented there) and is embedded at compile time — no runtime file
// dependency, but the script keeps Lua syntax highlighting and reviews as Lua
// in the GitHub UI.
const TOKEN_BUCKET_LUA: &str = include_str!("token_bucket.lua");

/// Built once so `invoke_async` reuses the precomputed SHA1 for `EVALSHA`
/// instead of re-hashing the script on every call.
static TOKEN_BUCKET_SCRIPT: LazyLock<Script> = LazyLock::new(|| Script::new(TOKEN_BUCKET_LUA));

impl RedisTokenBucket {
    /// Build a lazy connection pool from a `redis://` / `rediss://` URL. TLS is
    /// selected by the URL scheme; the compiled-in rustls provider trusts the
    /// webpki root store, which covers the Amazon CA chain ElastiCache/Valkey
    /// present. Connections are created on first use, so this does not fail
    /// when Redis is unreachable.
    pub fn from_url(url: &str) -> Result<Self, BucketError> {
        let endpoint = RedisEndpoint::from_url(url).map_err(BucketError::Endpoint)?;
        let pool = RedisPoolConfig::from_url(url).create_pool(Some(Runtime::Tokio1))?;
        Ok(Self {
            backend: Backend::Standalone(pool),
            endpoint,
            timeout: CONSUME_TIMEOUT,
        })
    }

    /// Like [`Self::from_url`], for a cluster-mode-enabled cluster reached
    /// through its configuration endpoint (or any one node). The pool opens
    /// up to 64 independent cluster connections as concurrent demand grows.
    pub fn from_cluster_url(url: &str) -> Result<Self, BucketError> {
        Self::from_cluster_config(url, PoolConfig::new(CLUSTER_POOL_MAX_SIZE))
    }

    fn from_cluster_config(url: &str, pool_config: PoolConfig) -> Result<Self, BucketError> {
        let endpoint = RedisEndpoint::from_url(url).map_err(BucketError::Endpoint)?;
        let client = ClusterClient::new([url]).map_err(BucketError::Endpoint)?;
        let pool = managed::Pool::builder(ClusterManager {
            client,
            background_setup: Arc::default(),
        })
        .config(pool_config)
        .runtime(Runtime::Tokio1)
        .build()?;
        Ok(Self {
            backend: Backend::Cluster(pool),
            endpoint,
            timeout: CONSUME_TIMEOUT,
        })
    }

    /// The same bucket with each consume bounded by `timeout` instead of
    /// 500 ms. A caller on a latency-sensitive path picks a short bound so a
    /// stalled Redis costs it little before it fails open.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Delete `key` so a test starts from an unconsumed bucket. The
    /// production bucket key is fixed (not test-namespaced), so on a shared
    /// test Redis a nextest retry of the same test would otherwise observe
    /// the previous attempt's consumed tokens.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn clear(&self, key: &str) -> Result<(), BucketError> {
        let mut command = redis::cmd("DEL");
        command.arg(key);
        match &self.backend {
            Backend::Standalone(pool) => {
                let mut conn = pool.get().await?;
                command.query_async::<()>(&mut conn).await?;
            }
            Backend::Cluster(pool) => {
                let mut conn = pool.get().await?;
                command.query_async::<()>(&mut *conn).await?;
            }
        }
        Ok(())
    }

    /// Atomically refill and consume `requested` tokens from `key`. Returns the
    /// admit/reject outcome and the remaining token count after the operation.
    ///
    /// `refill_rps` and `burst` must be positive: the script sets the key's
    /// TTL to `ceil(burst / refill_rps) + 10` seconds. The whole call, pool
    /// checkout included, is bounded by 500 ms (or [`Self::with_timeout`])
    /// and returns [`BucketError::Timeout`] past it.
    pub async fn consume(
        &self,
        key: &str,
        refill_rps: f64,
        burst: f64,
        requested: f64,
    ) -> Result<ConsumeOutcome, BucketError> {
        let span = redis_client_span("EVALSHA", &self.endpoint);
        async move {
            // Bound the whole operation so a stalled Redis / exhausted pool
            // surfaces as an error the caller fails open on, rather than
            // hanging the caller.
            let started = Instant::now();
            let mut checkout = None;
            let result = tokio::time::timeout(
                self.timeout,
                self.consume_inner(key, refill_rps, burst, requested, &mut checkout),
            )
            .await
            .unwrap_or(Err(BucketError::Timeout(self.timeout)));
            metrics::record(&self.backend, started, checkout, result.as_ref().err());
            record_redis_result(&tracing::Span::current(), result.as_ref().map(|_| ()));
            result
        }
        .instrument(span)
        .await
    }

    async fn consume_inner(
        &self,
        key: &str,
        refill_rps: f64,
        burst: f64,
        requested: f64,
        checkout: &mut Option<(Instant, managed::Status)>,
    ) -> Result<ConsumeOutcome, BucketError> {
        let mut invocation = TOKEN_BUCKET_SCRIPT.key(key);
        invocation.arg(refill_rps).arg(burst).arg(requested);
        let (allowed, remaining): (i64, String) = match &self.backend {
            Backend::Standalone(pool) => {
                let mut conn = pool.get().await?;
                *checkout = Some((Instant::now(), pool.status()));
                invocation.invoke_async(&mut conn).await?
            }
            Backend::Cluster(pool) => {
                let mut in_flight = InFlight(Some(cluster_checkout(pool).await?));
                *checkout = Some((Instant::now(), pool.status()));
                let conn = in_flight.0.as_deref_mut().expect("active lease");
                let result = invocation.invoke_async(conn).await;
                if !matches!(&result, Err(e) if e.is_timeout() || e.is_unrecoverable_error()) {
                    // Normal drop returns the lease to Deadpool.
                    drop(in_flight.0.take());
                }
                result?
            }
        };
        let remaining = remaining
            .parse::<f64>()
            .map_err(|_| BucketError::Parse(remaining))?;
        Ok(if allowed == 1 {
            ConsumeOutcome::Admitted { remaining }
        } else {
            ConsumeOutcome::RateLimited { remaining }
        })
    }
}
