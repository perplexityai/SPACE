//! Shared runtime-upgrade dispatch orchestration: single-worker placement,
//! cold-reflector takeover, and worker observation (`sandbox_runtime_upgrade_dispatches`).

use std::{
    collections::hash_map::DefaultHasher,
    fmt,
    future::Future,
    hash::{Hash, Hasher},
};

use pplx_space_accounts::NodeId;
use pplx_space_execution_spec::EnvironmentReference as EnvRef;
use pplx_space_node_model::NodeDrain;
use pplx_space_postgres_pool::Executor;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle as Life};
use pplx_space_sandbox_store::runtime_upgrade_dispatches::{
    self as store, RuntimeUpgradeAttemptId as AttemptId, RuntimeUpgradeDispatchRow as Row,
    RuntimeUpgradeDispatchStoreError as StoreErr, RuntimeUpgradeDispatchTargetState as TargetState,
    SettlementFence as Fence,
};
use pplx_space_snapshot_model::SnapshotId;
use time::OffsetDateTime as Dt;
use uuid::Uuid;

use crate::{SubstrateAdapter, SubstrateError as SubErr, substrate_db_error};

type SubRes<T> = Result<T, SubErr>;

/// Map a [`StoreErr`] into a [`SubErr`] carrying `ctx` when a row is corrupt.
pub fn dispatch_store_error(ctx: &str, err: &StoreErr) -> SubErr {
    match err {
        StoreErr::Db(db) => substrate_db_error(ctx, db),
        other => SubErr::Failed {
            message: format!("{ctx}: {other}"),
        },
    }
}

/// Candidate worker inventory available for a portable runtime upgrade.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UpgradeWorkerInventory<W> {
    Unready,
    SourceOnly,
    Eligible(Vec<W>),
}

/// Live registration and v2 drain status returned when probing a candidate worker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpgradeWorkerStatus {
    pub live_node_id: Option<NodeId>,
    pub drain: Option<NodeDrain>,
}

/// Inputs for pinning a runtime upgrade to a single worker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpgradeWorkerPlacement<W> {
    pub sandbox_id: SandboxId,
    pub operation_id: Uuid,
    pub expected_fence_epoch: u64,
    pub source_worker: Option<W>,
    pub portable: bool,
    pub environment_constrained: bool,
}

/// Worker selected to own a runtime-upgrade dispatch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectedUpgradeWorker<W> {
    pub node_id: NodeId,
    pub worker: W,
    pub existing_attempt_id: Option<AttemptId>,
}

fn order_candidates<W: Eq + Hash>(sbx: SandboxId, pref: Option<&W>, cs: Vec<W>) -> Vec<W> {
    let (mut src, mut rest) = (None, Vec::with_capacity(cs.len()));
    for c in cs {
        if src.is_none() && pref == Some(&c) {
            src = Some(c);
        } else {
            rest.push(c);
        }
    }
    rest.sort_by_cached_key(|w| {
        let mut h = DefaultHasher::new();
        (sbx, w).hash(&mut h);
        h.finish()
    });
    src.into_iter().chain(rest).collect()
}

/// Pin a runtime upgrade to an existing unsettled dispatch's worker or choose one live worker.
pub async fn select_runtime_upgrade_worker<W, RFut, PFut>(
    pool: impl Executor<'_>,
    q: UpgradeWorkerPlacement<W>,
    inv: impl FnOnce() -> UpgradeWorkerInventory<W>,
    resolve: impl FnOnce(NodeId) -> RFut,
    mut probe: impl FnMut(W) -> PFut,
) -> SubRes<SelectedUpgradeWorker<W>>
where
    W: Clone + Eq + Hash + fmt::Display,
    RFut: Future<Output = SubRes<Option<W>>>,
    PFut: Future<Output = SubRes<UpgradeWorkerStatus>>,
{
    use UpgradeWorkerInventory as Inv;
    let (sbx, op, src_w) = (q.sandbox_id, q.operation_id, q.source_worker);
    let (portable, cons) = (q.portable, q.environment_constrained);
    let unavail = |message| SubErr::Unavailable { message };
    let cur = store::get(pool, sbx).await;
    let cur = cur.map_err(|e| dispatch_store_error("read", &e))?;
    let cur_ep = cur.as_ref().map_or(0, |r| r.fence_epoch);
    if cur_ep != q.expected_fence_epoch {
        return Err(unavail(format!(
            "sandbox {sbx}'s upgrade fence_epoch moved from {} to {cur_ep}",
            q.expected_fence_epoch
        )));
    }
    if let Some(r) = cur {
        if !r.is_settled() && r.operation_id == op {
            let id = r.node_id;
            let worker = resolve(id)
                .await?
                .ok_or_else(|| unavail(format!("worker {id} unmapped")))?;
            return Ok(SelectedUpgradeWorker {
                node_id: id,
                worker,
                existing_attempt_id: Some(r.attempt_id),
            });
        }
        if !r.is_settled() {
            return Err(unavail(format!(
                "sandbox {sbx}'s upgrade {} on {} is unsettled",
                r.operation_id, r.node_id
            )));
        }
        if r.disk_backup_owed {
            return Err(unavail(format!(
                "sandbox {sbx}'s upgrade {} on {} still owes disk backup",
                r.operation_id, r.node_id
            )));
        }
    }
    if !portable {
        let message = format!("sandbox {sbx}'s local upgrade has no source worker");
        let src = src_w.ok_or(SubErr::FailedPrecondition { message })?;
        let st = probe(src.clone()).await?;
        if let Some(d) = st.drain {
            let message = format!("sandbox {sbx} source {src} is {d} in v2 drain");
            return Err(SubErr::NodeSealed {
                orphaned: false,
                message,
            });
        }
        let id = st
            .live_node_id
            .ok_or_else(|| unavail(format!("worker {src} for {sbx} isn't live")))?;
        return Ok(SelectedUpgradeWorker {
            node_id: id,
            worker: src,
            existing_attempt_id: None,
        });
    }
    let candidates = match inv() {
        Inv::Unready if cons => return Err(unavail(format!("inventory unready for {sbx}"))),
        Inv::SourceOnly if cons => Vec::new(),
        Inv::Unready | Inv::SourceOnly => src_w.into_iter().collect(),
        Inv::Eligible(el) => order_candidates(sbx, src_w.as_ref(), el),
    };
    for worker in candidates {
        let st = probe(worker.clone()).await?;
        if let (Some(node_id), None) = (st.live_node_id, st.drain) {
            return Ok(SelectedUpgradeWorker {
                node_id,
                worker,
                existing_attempt_id: None,
            });
        }
    }
    Err(unavail(format!("no live worker for {sbx} upgrade")))
}

/// Worker-observation request issued when a dispatched upgrade's pod is gone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObserveRuntimeUpgradeRequest {
    pub sandbox_id: SandboxId,
    pub operation_id: Uuid,
    pub attempt_id: AttemptId,
    pub node_id: NodeId,
    pub target: EnvRef,
    pub target_state: TargetState,
}

/// Outcome observed or fenced on the worker that owned an unsettled upgrade dispatch.
#[derive(Debug)]
pub enum WorkerRuntimeUpgradeObservation {
    ReachedTarget,
    Fenced,
    SettledFailure(SubErr, bool),
    Unknown(String),
}

/// Gone-pod dispatch and sandbox snapshot observed by the caller before takeover.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GonePodDispatchContext {
    pub sandbox_id: SandboxId,
    pub operation_id: Uuid,
    pub attempt_id: AttemptId,
    pub lifecycle: Life,
    pub sandbox_updated_at: Dt,
    pub active_checkpoint_id: Option<SnapshotId>,
    pub published_environment: Option<EnvRef>,
}

/// Cold-reflector takeover decision for a gone-pod runtime-upgrade dispatch.
#[derive(Debug)]
pub enum GonePodDispatchTakeover {
    Proceed(u64),
    Unknown(SubErr),
    LeftOnTarget(SubErr),
    SettledFailure(SubErr),
}

fn is_active(r: &Row, c: &GonePodDispatchContext) -> bool {
    match r.checkpoint_id {
        Some(cp) => match c.lifecycle {
            Life::Restoring | Life::Suspended => c.active_checkpoint_id.is_none_or(|a| a == cp),
            Life::Starting | Life::Stopping | Life::Stopped => {
                c.published_environment.as_ref() != Some(&r.target_environment_ref)
            }
            Life::Deleting | Life::Quarantined | Life::Failed => true,
            Life::Created
            | Life::Creating
            | Life::Started
            | Life::Pausing
            | Life::Paused
            | Life::Resuming
            | Life::Checkpointing
            | Life::Suspending => false,
        },
        None => match c.lifecycle {
            Life::Deleting | Life::Quarantined | Life::Failed => true,
            Life::Created
            | Life::Creating
            | Life::Starting
            | Life::Started
            | Life::Restoring
            | Life::Pausing
            | Life::Paused
            | Life::Resuming
            | Life::Suspended
            | Life::Stopped
            | Life::Checkpointing
            | Life::Suspending
            | Life::Stopping => c.published_environment.as_ref() != Some(&r.target_environment_ref),
        },
    }
}

fn transient_err(has_cp: bool, message: String) -> SubErr {
    if has_cp {
        SubErr::restore_in_flight(message)
    } else {
        SubErr::Unavailable { message }
    }
}

async fn settle_with_fence(
    pool: impl Executor<'_> + Copy,
    r: &Row,
    f: Fence<'_>,
    bump: bool,
) -> SubRes<Option<u64>> {
    let s = store::settle(pool, r.sandbox_id, r.operation_id, f).await;
    if let Some(ep) = s.map_err(|e| dispatch_store_error("settle", &e))? {
        return Ok(Some(ep));
    }
    let cur = store::get(pool, r.sandbox_id).await;
    let cur = cur.map_err(|e| dispatch_store_error("recheck", &e))?;
    Ok(match cur {
        Some(c)
            if c.operation_id == r.operation_id
                && c.node_id == r.node_id
                && c.dispatched_at == r.dispatched_at
                && c.is_settled()
                && (!bump || c.fence_epoch > r.fence_epoch) =>
        {
            Some(c.fence_epoch)
        }
        _ => None,
    })
}

async fn settle_epoch(pool: impl Executor<'_> + Copy, r: &Row, bump: bool) -> SubRes<Option<u64>> {
    let f = if bump {
        Fence::bump_for(r)
    } else {
        Fence::KeepEpoch(&r.attempt_id)
    };
    settle_with_fence(pool, r, f, bump).await
}

/// Observe or fence a gone-pod runtime-upgrade dispatch on its recorded worker and settle it.
pub async fn settle_gone_pod_runtime_upgrade_dispatch<A: SubstrateAdapter + ?Sized>(
    a: &A,
    pool: impl Executor<'_> + Copy,
    ctx: GonePodDispatchContext,
) -> SubRes<GonePodDispatchTakeover> {
    settle_gone_pod_dispatch_with(pool, ctx, |r| a.observe_or_fence_runtime_upgrade(r)).await
}

type ObsFutRes = SubRes<WorkerRuntimeUpgradeObservation>;

async fn settle_gone_pod_dispatch_with<Fut: Future<Output = ObsFutRes>>(
    pool: impl Executor<'_> + Copy,
    ctx: GonePodDispatchContext,
    obs: impl FnOnce(ObserveRuntimeUpgradeRequest) -> Fut,
) -> SubRes<GonePodDispatchTakeover> {
    use {GonePodDispatchTakeover as Out, WorkerRuntimeUpgradeObservation as Obs};
    let cur = store::get(pool, ctx.sandbox_id).await;
    let Some(r) = cur.map_err(|e| dispatch_store_error("read", &e))? else {
        let message = format!(
            "sandbox {}'s upgrade {} disappeared",
            ctx.sandbox_id, ctx.operation_id
        );
        return Ok(Out::Unknown(SubErr::Unavailable { message }));
    };
    if r.operation_id == ctx.operation_id && r.is_settled() {
        return Ok(Out::Proceed(r.fence_epoch));
    }
    let (sbx, op, node) = (r.sandbox_id, r.operation_id, r.node_id);
    let (target, has_cp) = (r.target_environment_ref, r.checkpoint_id.is_some());
    let chg = || {
        Out::Unknown(transient_err(
            has_cp,
            format!("sandbox {sbx}'s upgrade changed"),
        ))
    };
    if r.operation_id != ctx.operation_id || r.attempt_id != ctx.attempt_id {
        return Ok(chg());
    }
    if !is_active(&r, &ctx) {
        let f = Fence::KeepEpochIfSandboxUnchanged {
            attempt_id: &r.attempt_id,
            lifecycle: ctx.lifecycle,
            sandbox_updated_at: ctx.sandbox_updated_at,
        };
        return Ok(settle_with_fence(pool, &r, f, false)
            .await?
            .map_or_else(chg, Out::Proceed));
    }
    let req = ObserveRuntimeUpgradeRequest {
        sandbox_id: sbx,
        operation_id: op,
        attempt_id: r.attempt_id.clone(),
        node_id: node,
        target,
        target_state: r.target_state,
    };
    match obs(req).await? {
        Obs::Unknown(why) => {
            let m = format!("sandbox {sbx}'s upgrade {op} on {node} unsettled ({why})");
            Ok(Out::Unknown(transient_err(has_cp, m)))
        }
        Obs::ReachedTarget => {
            let m = format!("sandbox {sbx}'s upgrade {op} on {node} awaits {target} publish");
            Ok(Out::LeftOnTarget(transient_err(has_cp, m)))
        }
        Obs::Fenced => Ok(settle_epoch(pool, &r, true)
            .await?
            .map_or_else(chg, Out::Proceed)),
        Obs::SettledFailure(err, fenced) => Ok(settle_epoch(pool, &r, fenced)
            .await?
            .map_or_else(chg, |_| Out::SettledFailure(err))),
    }
}

#[cfg(test)]
mod tests;
