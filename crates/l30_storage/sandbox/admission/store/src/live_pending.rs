//! The live cap's pending set. The script and its key layout are in the
//! sibling `live_pending.lua`; every call is one `EVALSHA`.

use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;
use std::time::Duration;

use deadpool_redis::{Config as RedisPoolConfig, Pool, Runtime};
use pplx_space_accounts::ClientId;
use pplx_space_redis_limiter::span::{RedisEndpoint, record_redis_result, redis_client_span};
use pplx_space_sandbox_admission_model::CountedIds;
use pplx_space_sandbox_admission_model::pending::{
    Member, PendingFuture, PendingMembers, PendingTiming,
};
use pplx_space_sandbox_model::SandboxId;
use redis::Script;
use tracing::Instrument as _;

use crate::AdmissionStoreError;

#[cfg(test)]
mod tests;

/// Every key's prefix. The braces are a Redis Cluster hash tag, so every key
/// lands in one slot and a script may read any client's set.
const KEY_PREFIX: &str = "{space:live_pending}";

/// Hard bound on one round trip (pool checkout and `EVALSHA`), so a stalled
/// Redis surfaces as an error the cap fails open on.
const OP_TIMEOUT: Duration = Duration::from_millis(500);

const LIVE_PENDING_LUA: &str = include_str!("live_pending.lua");
static LIVE_PENDING_SCRIPT: LazyLock<Script> = LazyLock::new(|| Script::new(LIVE_PENDING_LUA));

#[derive(Debug, thiserror::Error)]
pub(crate) enum PendingSetError {
    #[error("redis pool build failed: {0}")]
    Build(#[from] deadpool_redis::CreatePoolError),
    #[error("redis pool checkout failed: {0}")]
    Pool(#[from] deadpool_redis::PoolError),
    #[error("redis endpoint parse failed: {0}")]
    Endpoint(#[source] redis::RedisError),
    #[error("redis command failed: {0}")]
    Redis(#[from] redis::RedisError),
    #[error("redis op timed out after {0:?}")]
    Timeout(Duration),
    #[error("unexpected pending-set reply: {0}")]
    Reply(String),
}

/// What one read returned: the members live at its cutoff, as the Redis
/// server clock reads it. Only [`LivePendingSet::reserve`] reads the cutoff.
#[derive(Debug, Clone)]
pub struct PendingRead {
    cutoff: String,
    members: HashSet<SandboxId>,
    memory_mib: HashMap<SandboxId, u64>,
}

impl PendingRead {
    /// The distinct sandboxes with an entry live at the read's cutoff.
    pub fn members(&self) -> &HashSet<SandboxId> {
        &self.members
    }

    /// Declared memory recorded for a pending sandbox when read with
    /// [`LivePendingSet::read_with_memory`].
    pub fn memory_mib(&self, sandbox: &SandboxId) -> Option<u64> {
        self.memory_mib.get(sandbox).copied()
    }
}

/// Separate client scope and read snapshot for the memory cap when it counts a
/// different client bucket than the count cap (for example, `unknown` count cap
/// combined with a per-client memory cap).
#[derive(Debug, Clone, Copy)]
pub struct MemoryCapScope<'a> {
    pub ids: &'a CountedIds,
    pub read: &'a PendingRead,
}

/// Optional memory-cap inputs checked alongside the count cap in
/// [`LivePendingSet::reserve_with_memory`].
#[derive(Debug, Clone, Copy)]
pub struct MemoryCapCheck<'a> {
    pub cap_mib: u64,
    pub visible_mib: u64,
    pub incoming_mib: u64,
    pub fallback_mib: u64,
    pub scope: Option<MemoryCapScope<'a>>,
}

/// The script's verdict on one reservation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReserveVerdict {
    /// Under the cap: the member was added.
    Admitted,
    /// The activation's own sandbox was already pending: renewed.
    Renewed,
    /// At the count cap.
    Refused,
    /// Over the declared memory cap.
    RefusedMemory,
    /// A refusal that counted members the read missed: redo the check.
    Retry,
    /// The read's cutoff is older than the grace: redo the check.
    Stale,
}

/// One sandbox's entries, as [`LivePendingSet::owners`] returned them: what
/// a teardown may [`LivePendingSet::forget`] once its substrate call
/// confirms.
#[derive(Debug, Clone)]
pub struct PendingOwners {
    sandbox: SandboxId,
    /// `client|owner` pairs.
    owners: Vec<String>,
}

/// The per-client live cap's pending set: sandboxes a client is starting,
/// which the cap counts before the substrate shows them. Shared by every
/// replica that points at the same Redis.
#[derive(Clone)]
pub struct LivePendingSet {
    pool: Pool,
    endpoint: RedisEndpoint,
    /// [`KEY_PREFIX`], or a per-test prefix so tests sharing one Redis
    /// can't see each other's sets.
    prefix: String,
}

fn mode_and_ids(ids: &CountedIds) -> (&'static str, String) {
    let (mode, listed) = match ids {
        CountedIds::Exactly(ids) => ("exactly", ids),
        CountedIds::AllExcept(ids) => ("all_except", ids),
    };
    let listed = listed
        .iter()
        .map(ClientId::as_str)
        .collect::<Vec<_>>()
        .join(",");
    (mode, listed)
}

fn secs(duration: Duration) -> String {
    format!("{:.3}", duration.as_secs_f64())
}

impl LivePendingSet {
    /// Build a lazy connection pool from a `redis://` / `rediss://` URL, the
    /// pending set's own. Connections are created on first use, so this does
    /// not fail when Redis is unreachable.
    pub fn from_url(url: &str) -> Result<Self, AdmissionStoreError> {
        let endpoint = RedisEndpoint::from_url(url)
            .map_err(|error| AdmissionStoreError::from_inner(PendingSetError::Endpoint(error)))?;
        let pool = RedisPoolConfig::from_url(url)
            .create_pool(Some(Runtime::Tokio1))
            .map_err(|error| AdmissionStoreError::from_inner(PendingSetError::from(error)))?;
        Ok(Self {
            pool,
            endpoint,
            prefix: KEY_PREFIX.to_string(),
        })
    }

    /// The same store under its own hash-tagged prefix, so tests sharing one
    /// Redis can't see each other's sets.
    #[cfg(any(test, feature = "test-support"))]
    pub fn isolated(mut self, name: &str) -> Self {
        self.prefix = format!("{{space:live_pending:{name}}}");
        self
    }

    async fn invoke<T>(&self, args: Vec<String>) -> Result<T, AdmissionStoreError>
    where
        T: redis::FromRedisValue + Send,
    {
        let span = redis_client_span("EVALSHA", &self.endpoint);
        async move {
            let result = tokio::time::timeout(OP_TIMEOUT, async {
                let mut conn = self.pool.get().await?;
                let mut invocation = LIVE_PENDING_SCRIPT.key(&self.prefix);
                for arg in &args {
                    invocation.arg(arg);
                }
                Ok::<T, PendingSetError>(invocation.invoke_async(&mut conn).await?)
            })
            .await
            .unwrap_or(Err(PendingSetError::Timeout(OP_TIMEOUT)));
            record_redis_result(&tracing::Span::current(), result.as_ref().map(|_| ()));
            result.map_err(AdmissionStoreError::from_inner)
        }
        .instrument(span)
        .await
    }

    /// The members live now for the ids `ids` selects, and the cutoff the
    /// matching [`Self::reserve`] counts at.
    pub async fn read(&self, ids: &CountedIds) -> Result<PendingRead, AdmissionStoreError> {
        let (mode, listed) = mode_and_ids(ids);
        let reply: Vec<String> = self
            .invoke(vec!["read".into(), mode.into(), listed])
            .await?;
        let mut reply = reply.into_iter();
        let cutoff = reply.next().ok_or_else(|| {
            AdmissionStoreError::from_inner(PendingSetError::Reply(
                "read returned no cutoff".into(),
            ))
        })?;
        let members = reply
            .filter_map(|member| member.parse::<SandboxId>().ok())
            .collect();
        Ok(PendingRead {
            cutoff,
            members,
            memory_mib: HashMap::new(),
        })
    }

    /// Same as [`Self::read`], also returning each pending sandbox's recorded
    /// declared memory in MiB when present.
    pub async fn read_with_memory(
        &self,
        ids: &CountedIds,
    ) -> Result<PendingRead, AdmissionStoreError> {
        let (mode, listed) = mode_and_ids(ids);
        let reply: Vec<String> = self
            .invoke(vec!["read".into(), mode.into(), listed, "memory".into()])
            .await?;
        let mut reply = reply.into_iter();
        let cutoff = reply.next().ok_or_else(|| {
            AdmissionStoreError::from_inner(PendingSetError::Reply(
                "read returned no cutoff".into(),
            ))
        })?;
        let mut members = HashSet::new();
        let mut memory_mib = HashMap::new();
        while let Some(member) = reply.next() {
            let mem = reply.next().unwrap_or_default();
            if let Ok(sandbox_id) = member.parse::<SandboxId>() {
                members.insert(sandbox_id);
                if let Ok(mib) = mem.parse::<u64>()
                    && mib > 0
                {
                    memory_mib.insert(sandbox_id, mib);
                }
            }
        }
        Ok(PendingRead {
            cutoff,
            members,
            memory_mib,
        })
    }

    /// Add `member` if `visible` plus the pending members at the read's cutoff
    /// is below `cap`.
    pub async fn reserve(
        &self,
        ids: &CountedIds,
        read: &PendingRead,
        member: &Member<'_>,
        cap: u64,
        visible: u64,
        timing: PendingTiming,
    ) -> Result<ReserveVerdict, AdmissionStoreError> {
        self.reserve_with_memory(ids, read, member, Some(cap), visible, None, timing)
            .await
    }

    /// Add `member` if neither `cap` (when `Some`) nor `memory` (when `Some`)
    /// is exceeded at the read's cutoff.
    #[expect(
        clippy::too_many_arguments,
        reason = "each parameter maps directly to a Lua reserve argument"
    )]
    pub async fn reserve_with_memory(
        &self,
        ids: &CountedIds,
        read: &PendingRead,
        member: &Member<'_>,
        cap: Option<u64>,
        visible: u64,
        memory: Option<MemoryCapCheck<'_>>,
        timing: PendingTiming,
    ) -> Result<ReserveVerdict, AdmissionStoreError> {
        let (mode, listed) = mode_and_ids(ids);
        let read_members = read
            .members
            .iter()
            .map(SandboxId::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let cutoff = memory
            .and_then(|check| check.scope)
            .map(|scope| earlier_cutoff(&read.cutoff, &scope.read.cutoff))
            .unwrap_or(read.cutoff.as_str());
        let mut args = vec![
            "reserve".into(),
            mode.into(),
            listed,
            cutoff.into(),
            member.client.as_str().into(),
            member.sandbox.to_string(),
            member.owner.into(),
            cap.unwrap_or(0).to_string(),
            visible.to_string(),
            secs(timing.ttl),
            secs(timing.grace),
            read_members,
        ];
        if let Some(memory) = memory {
            args.push(memory.cap_mib.to_string());
            args.push(memory.visible_mib.to_string());
            args.push(memory.incoming_mib.to_string());
            args.push(memory.fallback_mib.to_string());
            if let Some(scope) = memory.scope {
                let (mem_mode, mem_listed) = mode_and_ids(scope.ids);
                let mem_read_members = scope
                    .read
                    .members
                    .iter()
                    .map(SandboxId::to_string)
                    .collect::<Vec<_>>()
                    .join(",");
                args.push(mem_mode.into());
                args.push(mem_listed);
                args.push(mem_read_members);
            }
        }
        let (verdict, _total): (String, i64) = self.invoke(args).await?;
        match verdict.as_str() {
            "admitted" => Ok(ReserveVerdict::Admitted),
            "renewed" => Ok(ReserveVerdict::Renewed),
            "refused" => Ok(ReserveVerdict::Refused),
            "refused_memory" => Ok(ReserveVerdict::RefusedMemory),
            "retry" => Ok(ReserveVerdict::Retry),
            "stale" => Ok(ReserveVerdict::Stale),
            other => Err(AdmissionStoreError::from_inner(PendingSetError::Reply(
                format!("reserve verdict {other}"),
            ))),
        }
    }

    /// Push `member`'s expiry out by the TTL. `false` once the owner no longer
    /// holds a live member: released, forgotten by a teardown, or lapsed.
    /// [`PendingMembers::renew`] is its public route.
    async fn renew_in_redis(
        &self,
        member: &Member<'_>,
        timing: PendingTiming,
    ) -> Result<bool, AdmissionStoreError> {
        let renewed: i64 = self
            .invoke(vec![
                "renew".into(),
                member.client.as_str().into(),
                member.sandbox.to_string(),
                member.owner.into(),
                secs(timing.ttl),
                secs(timing.grace),
            ])
            .await?;
        Ok(renewed == 1)
    }

    /// Remove `member`'s owner. The member goes with its last owner.
    /// [`PendingMembers::release`] is its public route.
    async fn release_in_redis(&self, member: &Member<'_>) -> Result<(), AdmissionStoreError> {
        let _: i64 = self
            .invoke(vec![
                "release".into(),
                member.client.as_str().into(),
                member.sandbox.to_string(),
                member.owner.into(),
            ])
            .await?;
        Ok(())
    }

    /// Move `member`'s owner to sandbox `to`, without a cap check.
    /// [`PendingMembers::swap`] is its public route.
    async fn swap_in_redis(
        &self,
        member: &Member<'_>,
        to: SandboxId,
        timing: PendingTiming,
    ) -> Result<bool, AdmissionStoreError> {
        let moved: i64 = self
            .invoke(vec![
                "swap".into(),
                member.client.as_str().into(),
                member.sandbox.to_string(),
                to.to_string(),
                member.owner.into(),
                secs(timing.ttl),
                secs(timing.grace),
            ])
            .await?;
        Ok(moved == 1)
    }

    /// `sandbox`'s entries: what a teardown may forget once its substrate
    /// call confirms.
    pub async fn owners(&self, sandbox: SandboxId) -> Result<PendingOwners, AdmissionStoreError> {
        let owners = self
            .invoke(vec!["owners".into(), sandbox.to_string()])
            .await?;
        Ok(PendingOwners { sandbox, owners })
    }

    /// Remove exactly the entries `owners` names, as [`Self::owners`]
    /// returned them; entries added since stay.
    pub async fn forget(&self, owners: PendingOwners) -> Result<(), AdmissionStoreError> {
        if owners.owners.is_empty() {
            return Ok(());
        }
        let _: i64 = self
            .invoke(vec![
                "forget".into(),
                owners.sandbox.to_string(),
                owners.owners.join(","),
            ])
            .await?;
        Ok(())
    }
}

impl PendingMembers for LivePendingSet {
    fn renew<'a>(
        &'a self,
        member: &'a Member<'a>,
        timing: PendingTiming,
    ) -> PendingFuture<'a, bool> {
        Box::pin(async move { Ok(self.renew_in_redis(member, timing).await?) })
    }

    fn release<'a>(&'a self, member: &'a Member<'a>) -> PendingFuture<'a, ()> {
        Box::pin(async move { Ok(self.release_in_redis(member).await?) })
    }

    fn swap<'a>(
        &'a self,
        member: &'a Member<'a>,
        to: SandboxId,
        timing: PendingTiming,
    ) -> PendingFuture<'a, bool> {
        Box::pin(async move { Ok(self.swap_in_redis(member, to, timing).await?) })
    }
}

fn earlier_cutoff<'a>(a: &'a str, b: &'a str) -> &'a str {
    match (a.parse::<f64>(), b.parse::<f64>()) {
        (Ok(ta), Ok(tb)) if tb < ta => b,
        _ => a,
    }
}
