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
/// Cooldown before retrying background cluster-pool growth after a failed dial
/// when at least one warm connection already exists. Prevents tight re-dial
/// loops against an immediately-refusing shard while healthy-shard traffic
/// continues on warm connections.
const CLUSTER_GROWTH_BACKOFF: Duration = CLUSTER_SETUP_TIMEOUT;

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
/// client-clock skew, no `SELECT … FOR UPDATE`, and no transaction. Construction
/// never blocks on Redis reachability; a failed check lets the caller fail open.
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
    /// Redis Cluster routes each key to its shard. Clones share one warm-first
    /// pool so concurrent takes wait on returning warm connections while at
    /// most one detached background dial grows capacity up to `max_size`.
    Cluster(ClusterPool),
}

#[derive(Clone)]
struct ClusterPool {
    inner: Arc<ClusterPoolInner>,
}

struct ClusterPoolInner {
    client: ClusterClient,
    max_size: usize,
    state: std::sync::Mutex<ClusterPoolState>,
    available: tokio::sync::Notify,
}

enum ColdSetupFailure {
    Redis(redis::RedisError),
    Timeout(Duration),
}

struct ClusterPoolState {
    idle: Vec<ClusterConnection>,
    size: usize,
    waiting: usize,
    growing: bool,
    growth_retry_after: Option<tokio::time::Instant>,
    cold_setup_generation: u64,
    last_cold_failure: Option<(u64, ColdSetupFailure)>,
}

struct ClusterLease {
    pool: ClusterPool,
    conn: Option<ClusterConnection>,
    reusable: bool,
}

impl std::ops::Deref for ClusterLease {
    type Target = ClusterConnection;

    fn deref(&self) -> &Self::Target {
        self.conn
            .as_ref()
            .expect("cluster lease holds an active connection until drop")
    }
}

impl std::ops::DerefMut for ClusterLease {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.conn
            .as_mut()
            .expect("cluster lease holds an active connection until drop")
    }
}

impl Drop for ClusterLease {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            let mut state = self.pool.lock_state();
            if self.reusable {
                state.idle.push(conn);
            } else {
                state.size -= 1;
            }
            drop(state);
            self.pool.inner.available.notify_one();
        }
    }
}

struct WaiterGuard<'a> {
    inner: &'a ClusterPoolInner,
}

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.waiting = state.waiting.saturating_sub(1);
    }
}

struct GrowthGuard {
    inner: Arc<ClusterPoolInner>,
    finished: bool,
}

impl Drop for GrowthGuard {
    fn drop(&mut self) {
        if !self.finished {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.growing = false;
            drop(state);
            self.inner.available.notify_waiters();
        }
    }
}

impl ClusterPool {
    fn new(client: ClusterClient, max_size: usize) -> Self {
        Self {
            inner: Arc::new(ClusterPoolInner {
                client,
                max_size: max_size.max(1),
                state: std::sync::Mutex::new(ClusterPoolState {
                    idle: Vec::new(),
                    size: 0,
                    waiting: 0,
                    growing: false,
                    growth_retry_after: None,
                    cold_setup_generation: 0,
                    last_cold_failure: None,
                }),
                available: tokio::sync::Notify::new(),
            }),
        }
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, ClusterPoolState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(super) fn status(&self) -> managed::Status {
        let state = self.lock_state();
        managed::Status {
            max_size: self.inner.max_size,
            size: state.size,
            available: state.idle.len(),
            waiting: state.waiting,
        }
    }

    /// Borrow a warm cluster connection, waiting for an in-flight connection
    /// to return rather than opening parallel connections. When no idle
    /// connection is available and capacity remains, triggers at most one
    /// detached background dial (bounded by `CLUSTER_SETUP_TIMEOUT`) so short
    /// caller deadlines cannot cancel growth and concurrent callers cannot
    /// storm the cluster.
    async fn get(&self) -> Result<ClusterLease, BucketError> {
        let seen_cold_generation = {
            let mut state = self.lock_state();
            if let Some(conn) = state.idle.pop() {
                return Ok(ClusterLease {
                    pool: self.clone(),
                    conn: Some(conn),
                    reusable: true,
                });
            }
            state.waiting += 1;
            state.cold_setup_generation
        };
        let _waiter = WaiterGuard { inner: &self.inner };

        loop {
            let notified = self.inner.available.notified();
            tokio::pin!(notified);
            // Register before inspecting state so a connection returned or
            // established concurrently cannot miss this waiter.
            notified.as_mut().enable();

            let (should_grow, retry_at) = {
                let mut state = self.lock_state();
                if let Some(conn) = state.idle.pop() {
                    return Ok(ClusterLease {
                        pool: self.clone(),
                        conn: Some(conn),
                        reusable: true,
                    });
                }
                if state.size == 0
                    && let Some((generation, failure)) = &state.last_cold_failure
                    && *generation != seen_cold_generation
                {
                    return Err(match failure {
                        ColdSetupFailure::Redis(err) => BucketError::Redis(err.clone()),
                        ColdSetupFailure::Timeout(timeout) => BucketError::Timeout(*timeout),
                    });
                }
                let backoff_elapsed = state.size == 0
                    || state
                        .growth_retry_after
                        .is_none_or(|retry_at| tokio::time::Instant::now() >= retry_at);
                if !state.growing && state.size < self.inner.max_size && backoff_elapsed {
                    state.growing = true;
                    state.growth_retry_after = None;
                    (true, None)
                } else {
                    (false, state.growth_retry_after)
                }
            };

            if should_grow {
                self.spawn_growth();
            }

            // A failed dial may be the last event while every warm lease is
            // busy. Don't depend on another request to restart growth.
            if let Some(at) = retry_at {
                let _wake = tokio::time::timeout_at(at, notified).await;
            } else {
                notified.await;
            }
        }
    }

    fn spawn_growth(&self) {
        let inner = Arc::clone(&self.inner);
        let guard = GrowthGuard {
            inner: Arc::clone(&inner),
            finished: false,
        };
        tokio::spawn(async move {
            let mut guard = guard;
            let outcome =
                tokio::time::timeout(CLUSTER_SETUP_TIMEOUT, inner.client.get_async_connection())
                    .await;
            let mut state = inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.growing = false;
            guard.finished = true;
            match outcome {
                Ok(Ok(conn)) => {
                    state.size += 1;
                    state.idle.push(conn);
                    state.growth_retry_after = None;
                    state.last_cold_failure = None;
                }
                Ok(Err(err)) => {
                    if state.size == 0 {
                        state.cold_setup_generation = state.cold_setup_generation.wrapping_add(1);
                        let generation = state.cold_setup_generation;
                        state.last_cold_failure = Some((generation, ColdSetupFailure::Redis(err)));
                    } else {
                        state.growth_retry_after =
                            Some(tokio::time::Instant::now() + CLUSTER_GROWTH_BACKOFF);
                    }
                }
                Err(_) => {
                    if state.size == 0 {
                        state.cold_setup_generation = state.cold_setup_generation.wrapping_add(1);
                        let generation = state.cold_setup_generation;
                        state.last_cold_failure =
                            Some((generation, ColdSetupFailure::Timeout(CLUSTER_SETUP_TIMEOUT)));
                    } else {
                        state.growth_retry_after =
                            Some(tokio::time::Instant::now() + CLUSTER_GROWTH_BACKOFF);
                    }
                }
            }
            // One waiter takes the new connection; another can start the
            // next dial. On failure all waiters must also learn the retry time.
            drop(state);
            inner.available.notify_waiters();
        });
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
    /// through its configuration endpoint (or any one node). The pool opens
    /// up to 64 independent cluster connections as concurrent demand grows.
    /// Start one bounded discovery in a Tokio runtime. Outside a runtime the
    /// first checkout starts it instead. Neither path spends a token.
    pub fn from_cluster_url(url: &str) -> Result<Self, BucketError> {
        let bucket = Self::from_cluster_config(url, PoolConfig::new(CLUSTER_POOL_MAX_SIZE))?;
        if let Backend::Cluster(pool) = &bucket.backend
            && tokio::runtime::Handle::try_current().is_ok()
        {
            pool.lock_state().growing = true;
            pool.spawn_growth();
        }
        Ok(bucket)
    }

    fn from_cluster_config(url: &str, pool_config: PoolConfig) -> Result<Self, BucketError> {
        let endpoint = RedisEndpoint::from_url(url).map_err(BucketError::Endpoint)?;
        let client = ClusterClient::new([url]).map_err(BucketError::Endpoint)?;
        let pool = ClusterPool::new(client, pool_config.max_size);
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
                conn.reusable = false;
                command.query_async::<()>(&mut *conn).await?;
                conn.reusable = true;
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
                let mut conn = pool.get().await?;
                *checkout = Some((Instant::now(), pool.status()));
                // Dropping a multiplexed request does not drain its reply.
                // Until a response arrives, cancellation must retire this
                // lease, not queue the next charge behind a stalled socket.
                conn.reusable = false;
                let result = invocation.invoke_async(&mut *conn).await;
                conn.reusable =
                    !matches!(&result, Err(e) if e.is_timeout() || e.is_unrecoverable_error());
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
