use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use deadpool_redis::{Config as RedisPoolConfig, Pool, Runtime};
use redis::Script;
use redis::cluster::ClusterClient;
use redis::cluster_async::ClusterConnection;
use tokio::sync::{Notify, OnceCell};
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

/// Bound on opening the cluster connection: discovering the shards and
/// connecting to each takes several round trips, which a short per-take
/// timeout must not cut off. The setup runs in its own task under this bound,
/// so a take that gives up waiting leaves it running for the next take.
const CLUSTER_SETUP_TIMEOUT: Duration = Duration::from_secs(2);

/// Independent cluster connections a cluster bucket spreads its takes over.
///
/// Each one is its own set of TCP connections. One lost packet on a
/// request/response connection carrying little data cannot trigger a fast
/// retransmit, so the kernel waits out the retransmission timeout (at least
/// 200 ms on Linux) and every command multiplexed on that connection waits
/// with it. Several connections, with each take sent to the one with the
/// fewest takes in flight, confine a stall to the takes already on the
/// stalled connection: new takes go to the others, whose counts stay low.
const DEFAULT_CLUSTER_CONNECTIONS: usize = 8;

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
    #[error("redis cluster connection setup failed: {0}")]
    ClusterSetup(String),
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
    /// A cluster-mode-enabled cluster. Each key's slot picks its shard. The
    /// takes spread over a few independent multiplexed connections, each
    /// opened on first use.
    Cluster(Arc<ClusterPool>),
}

/// The cluster connections a bucket's takes spread over.
struct ClusterPool {
    client: ClusterClient,
    connections: Box<[Arc<ClusterState>]>,
    /// Where the least-loaded scan starts, so ties rotate.
    next: AtomicUsize,
}

impl ClusterPool {
    fn new(client: &ClusterClient, size: usize) -> Self {
        Self {
            client: client.clone(),
            connections: (0..size.max(1))
                .map(|_| Arc::new(ClusterState::new(client.clone())))
                .collect(),
            next: AtomicUsize::new(0),
        }
    }

    /// The connection with the fewest takes in flight, counted as in flight
    /// until the returned guard drops. A stalled connection keeps its takes
    /// until they finish or time out, so its count stays high and new takes
    /// pick another connection.
    fn least_loaded(&self) -> InFlight<'_> {
        let start = self.next.fetch_add(1, Ordering::Relaxed);
        let size = self.connections.len();
        let state = self
            .connections
            .iter()
            .cycle()
            .skip(start % size)
            .take(size)
            .min_by_key(|state| state.in_flight.load(Ordering::Relaxed))
            .expect("a cluster pool has at least one connection");
        state.in_flight.fetch_add(1, Ordering::Relaxed);
        InFlight { state }
    }
}

/// One take in flight on a cluster connection; dropping it, including when
/// the take times out, ends the count.
struct InFlight<'a> {
    state: &'a Arc<ClusterState>,
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.state.in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

/// A cluster client and one multiplexed connection from it, opened by a
/// setup task that a take's timeout cannot cancel.
struct ClusterState {
    client: ClusterClient,
    connection: OnceCell<ClusterConnection>,
    /// A setup task is running; takes wait for it rather than start another.
    connecting: AtomicBool,
    /// Signalled when a setup task ends, connected or not.
    setup_done: Notify,
    /// Why the last setup failed, for the takes that waited on it.
    last_setup_error: std::sync::Mutex<Option<String>>,
    setup_timeout: Duration,
    /// Takes using this connection now.
    in_flight: AtomicUsize,
}

impl ClusterState {
    fn new(client: ClusterClient) -> Self {
        Self {
            client,
            connection: OnceCell::new(),
            connecting: AtomicBool::new(false),
            setup_done: Notify::new(),
            last_setup_error: std::sync::Mutex::new(None),
            setup_timeout: CLUSTER_SETUP_TIMEOUT,
            in_flight: AtomicUsize::new(0),
        }
    }

    /// The connection, opening it first if needed. The opening runs in a
    /// spawned task bounded by `setup_timeout`, so a caller that times out
    /// while waiting does not cancel it: the next take finds it connected
    /// instead of starting again under the same short bound.
    async fn connection(self: &Arc<Self>) -> Result<ClusterConnection, BucketError> {
        if let Some(connection) = self.connection.get() {
            return Ok(connection.clone());
        }
        let mut done = std::pin::pin!(self.setup_done.notified());
        done.as_mut().enable();
        if !self.connecting.swap(true, Ordering::AcqRel) {
            let state = Arc::clone(self);
            tokio::spawn(async move {
                let outcome =
                    tokio::time::timeout(state.setup_timeout, state.client.get_async_connection())
                        .await;
                let error = match outcome {
                    Ok(Ok(connection)) => {
                        let _ = state.connection.set(connection);
                        None
                    }
                    Ok(Err(error)) => Some(error.to_string()),
                    Err(_) => Some(format!("timed out after {:?}", state.setup_timeout)),
                };
                if let Some(error) = &error {
                    tracing::warn!(%error, "redis cluster connection setup failed");
                }
                *state
                    .last_setup_error
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = error;
                state.connecting.store(false, Ordering::Release);
                state.setup_done.notify_waiters();
            });
        }
        // A setup that finished between the first check and `enable` has
        // already notified; look again before waiting.
        if self.connection.get().is_none() && self.connecting.load(Ordering::Acquire) {
            done.await;
        }
        match self.connection.get() {
            Some(connection) => Ok(connection.clone()),
            None => Err(BucketError::ClusterSetup(
                self.last_setup_error
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone()
                    .unwrap_or_else(|| "not connected".to_string()),
            )),
        }
    }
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
    /// bucket key is served by the shard owning its slot. Takes spread over
    /// a few independent connections (see [`Self::with_cluster_connections`]),
    /// each opened on first use.
    pub fn from_cluster_url(url: &str) -> Result<Self, BucketError> {
        let endpoint = RedisEndpoint::from_url(url).map_err(BucketError::Endpoint)?;
        let client = ClusterClient::new([url]).map_err(BucketError::Endpoint)?;
        Ok(Self {
            backend: Backend::Cluster(Arc::new(ClusterPool::new(
                &client,
                DEFAULT_CLUSTER_CONNECTIONS,
            ))),
            endpoint,
            timeout: CONSUME_TIMEOUT,
        })
    }

    /// The same cluster bucket spreading its takes over `count` independent
    /// connections (at least one) instead of eight. A standalone bucket is
    /// unchanged: its pool already holds a connection per concurrent take.
    pub fn with_cluster_connections(mut self, count: usize) -> Self {
        if let Backend::Cluster(pool) = &self.backend {
            self.backend = Backend::Cluster(Arc::new(ClusterPool::new(&pool.client, count)));
        }
        self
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
                let taken = pool.least_loaded();
                let mut conn = taken.state.connection().await?;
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
            Backend::Cluster(pool) => {
                let taken = pool.least_loaded();
                let mut conn = taken.state.connection().await?;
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
