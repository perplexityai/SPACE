use std::sync::LazyLock;
use std::time::Duration;

use deadpool_redis::{Config as RedisPoolConfig, Pool, Runtime};
use redis::Script;
use redis::cluster::ClusterClient;
use redis::cluster_async::ClusterConnection;
use tokio::sync::OnceCell;
use tracing::Instrument as _;

use crate::span::{RedisEndpoint, record_redis_result, redis_client_span};

#[cfg(test)]
mod tests;

/// Hard wall-clock bound on a single consume (pool checkout + `EVALSHA`). A
/// Redis that accepts connections but stalls — or an exhausted pool behind
/// stalled commands — would otherwise hang the caller indefinitely instead of
/// returning an error it can fail open on. Redis token-bucket ops are
/// sub-millisecond in-region, so this is generous.
const CONSUME_TIMEOUT: Duration = Duration::from_millis(500);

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
    /// A cluster-mode-enabled cluster. Each key's slot picks its shard; the
    /// one multiplexed connection is opened on first use and shared.
    Cluster {
        client: std::sync::Arc<ClusterClient>,
        connection: std::sync::Arc<OnceCell<ClusterConnection>>,
    },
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
    /// through its configuration endpoint (or any one node). The client
    /// discovers the shards and follows `MOVED`/`ASK` redirections, so each
    /// bucket key is served by the shard owning its slot. The connection is
    /// opened on first use.
    pub fn from_cluster_url(url: &str) -> Result<Self, BucketError> {
        let endpoint = RedisEndpoint::from_url(url).map_err(BucketError::Endpoint)?;
        let client = ClusterClient::new([url]).map_err(BucketError::Endpoint)?;
        Ok(Self {
            backend: Backend::Cluster {
                client: std::sync::Arc::new(client),
                connection: std::sync::Arc::new(OnceCell::new()),
            },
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

    async fn cluster_connection(
        client: &ClusterClient,
        connection: &OnceCell<ClusterConnection>,
    ) -> Result<ClusterConnection, BucketError> {
        Ok(connection
            .get_or_try_init(|| client.get_async_connection())
            .await?
            .clone())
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
            Backend::Cluster { client, connection } => {
                let mut conn = Self::cluster_connection(client, connection).await?;
                command.query_async::<()>(&mut conn).await?;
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
            let result = tokio::time::timeout(
                self.timeout,
                self.consume_inner(key, refill_rps, burst, requested),
            )
            .await
            .unwrap_or(Err(BucketError::Timeout(self.timeout)));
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
    ) -> Result<ConsumeOutcome, BucketError> {
        let mut invocation = TOKEN_BUCKET_SCRIPT.key(key);
        invocation.arg(refill_rps).arg(burst).arg(requested);
        let (allowed, remaining): (i64, String) = match &self.backend {
            Backend::Standalone(pool) => {
                let mut conn = pool.get().await?;
                invocation.invoke_async(&mut conn).await?
            }
            Backend::Cluster { client, connection } => {
                let mut conn = Self::cluster_connection(client, connection).await?;
                invocation.invoke_async(&mut conn).await?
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
