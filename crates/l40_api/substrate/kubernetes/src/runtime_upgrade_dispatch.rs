//! Durable dispatch persistence, Kubernetes worker eligibility reporting and pin
//! application, cold-reflector worker observation/fencing, and delete fencing.

use std::future::Future;

use pplx_space_accounts::NodeId;
use pplx_space_node_registration_store::lookup as node_lookup;
use pplx_space_sandbox_model::{ExecutionGeneration as ExecGen, SandboxLifecycle as Life};
use pplx_space_sandbox_pod::{PodEnvironment, PodRuntimeUpgradeTargetState as PodTarget};
use pplx_space_sandbox_store::{
    SandboxStoreError::Database as StoreDbErr,
    k8s_executions::newest_first,
    runtime_upgrade_dispatches::{
        self as store, NewRuntimeUpgradeDispatch as NewRow, RuntimeUpgradeAttemptId as AttemptId,
        RuntimeUpgradeDispatchRow as Row, RuntimeUpgradeDispatchTargetState as StoreTarget,
        SettlementFence as Fence,
    },
};
use pplx_space_sbx_mgr_client::proto::{
    AbandonRuntimeUpgradeRequest as AbandonReq, DeleteRequest, GetRuntimeUpgradeRequest as GetReq,
};
pub(crate) use pplx_space_substrate::runtime_upgrade_dispatch::dispatch_store_error;
use pplx_space_substrate::{
    SubstrateError as SubErr,
    runtime_upgrade::UpgradeActivation as Act,
    runtime_upgrade_dispatch::{
        GonePodDispatchContext as GoneCtx, GonePodDispatchTakeover as Takeover,
        ObserveRuntimeUpgradeRequest as ObsReq, SelectedUpgradeWorker,
        UpgradeWorkerInventory as Inv, UpgradeWorkerPlacement as Place, UpgradeWorkerStatus,
        WorkerRuntimeUpgradeObservation as Obs, select_runtime_upgrade_worker as pick_worker,
        settle_gone_pod_runtime_upgrade_dispatch as settle_gone,
    },
    substrate_db_error,
};

use super::{
    adapter::node_delete_admitted,
    pod_ops::{ActivationAttemptAssignment as Assign, UpgradePod, kube_error_for_substrate},
    pod_runtime_upgrade::{
        CarriedPodUpgrade, NODE_READ_FLOOR, ObservedUpgradeCarrier, PodUpgrade, PodUpgradeOutcome,
        observe_gone_pod_runtime_upgrade,
    },
    store::SandboxExecutionClaim as Claim,
    support::{
        SandboxDeleteRpcErrorDisposition as DelDisp, classify_sandbox_delete_rpc_error,
        execution_pod_create_in_flight,
    },
    *,
};

type Id = SandboxId;
type Pod = SandboxPodView;
type SubRes<T> = Result<T, SubErr>;
type OptStr<'a> = Option<&'a str>;
type OptPodUp = Option<PodUpgrade>;
type Pinned = (NodeId, Option<AttemptId>);
type DispRes = SubRes<(Option<AttemptId>, Option<(Uuid, AttemptId)>)>;
type ClaimUpRes = Result<OptPodUp, (SubErr, UpgradePod)>;
type OptNg<'a> = Option<&'a NodeGroupPlacement>;
type OptEnv<'a> = Option<&'a PodEnvironment>;
type RestoreSrc<'a> = (OptStr<'a>, OptStr<'a>);
type PreIn<'a> = (Act, RestoreSrc<'a>, Instant);
type RestIn<'a> = (RestoreSrc<'a>, Option<CarriedPodUpgrade>, bool, Instant);
type RestOut = (Pre, bool, Option<ObservedUpgradeCarrier>);
pub(super) enum RestorePrecheck {
    Pod(RestOut),
    DropMemoryAndColdBoot(pplx_space_substrate::runtime_upgrade::EnvironmentMove),
}
type ResIn<'a> = (
    (Act, Life, RestoreSrc<'a>, Instant),
    &'a Claim,
    Option<&'a Assign>,
);
type PinPlace<'a> = (OptNg<'a>, OptEnv<'a>);
type PinIn<'a> = (&'a mut PodUpgrade, RestoreSrc<'a>, PinPlace<'a>);
type DispIn<'a> = (Option<&'a PodUpgrade>, Option<Pinned>, bool);
type NoteIn<'a> = (Option<&'a PodUpgrade>, Option<&'a AttemptId>);
type HydIn<'a> = (Option<&'a PodUpgrade>, &'a Pod);
type OptUnsent<'a> = Option<&'a (Uuid, AttemptId)>;

pub(super) trait SubFut<T>: Future<Output = SubRes<T>> {}
impl<T, F: Future<Output = SubRes<T>>> SubFut<T> for F {}
trait ResFut<T, E>: Future<Output = Result<T, E>> {}
impl<T, E, F: Future<Output = Result<T, E>>> ResFut<T, E> for F {}

#[derive(Clone)]
pub(super) struct PrecheckedUpgrade(pub OptPodUp, pub bool);
impl PrecheckedUpgrade {
    pub(super) fn non_dispatch_fallback(&self) -> OptPodUp {
        (!self.1).then_some(self.0.clone()).flatten()
    }
}
type Pre = PrecheckedUpgrade;
pub(super) const PRECHECK_NONE: Pre = PrecheckedUpgrade(None, false);

fn unavail(m: impl fmt::Display) -> SubErr {
    SubErr::Unavailable {
        message: m.to_string(),
    }
}
fn not_admitted(m: impl fmt::Display) -> SubErr {
    SubErr::NodeDeleteNotAdmitted {
        message: m.to_string(),
    }
}
fn abandon_req(sbx: Id, op: Uuid) -> AbandonReq {
    AbandonReq {
        sandbox_id: sbx.to_string(),
        operation_id: op.to_string(),
    }
}
fn pod_target(t: StoreTarget) -> PodTarget {
    match t {
        StoreTarget::Started => PodTarget::Started,
        StoreTarget::Stopped => PodTarget::Stopped,
    }
}

async fn timed<T, E: fmt::Display>(
    d: Duration,
    c: &str,
    f: impl ResFut<T, E>,
) -> Result<T, String> {
    match timeout(d, f).await {
        Ok(Ok(v)) => Ok(v),
        Ok(Err(e)) => Err(format!("{c}: {e}")),
        Err(_) => Err(format!("{c}: timed out")),
    }
}

pub(super) async fn until_upgrade_deadline<T>(dl: Instant, f: impl SubFut<T>) -> SubRes<T> {
    if let Ok(v) = timeout_at(dl.max(Instant::now() + NODE_READ_FLOOR), f).await {
        return v;
    }
    let message = "runtime upgrade pod check timed out".into();
    Err(SubErr::Timeout {
        message,
        phase: None,
    })
}

pub(super) fn pod_upgrade_from_dispatch(r: &Row) -> PodUpgrade {
    let s = String::new();
    PodUpgrade {
        operation_id: r.operation_id,
        target: r.target_environment_ref,
        authorization_id: s.clone(),
        authorization_reason: s,
        memory_loss: r.checkpoint_id.is_some(),
        target_state: pod_target(r.target_state),
        checkpoint_local_artifact_id: None,
        checkpoint_id: r.checkpoint_id,
        pinned_worker_node_name: None,
        fence_epoch: r.fence_epoch,
    }
}

impl KubernetesSubstrate {
    pub(super) fn pool(&self) -> &Db {
        self.store.pool()
    }

    pub(super) async fn dispatch_row(&self, sbx: Id) -> SubRes<Option<Row>> {
        let r = store::get(self.pool(), sbx).await;
        r.map_err(|e| dispatch_store_error("dispatch", &e))
    }

    pub(super) async fn settle_dispatch(&self, sbx: Id, op: Uuid, f: Fence<'_>) -> SubRes<bool> {
        let r = store::settle(self.pool(), sbx, op, f).await;
        Ok(r.map_err(|e| dispatch_store_error("settle", &e))?.is_some())
    }

    async fn worker_k8s_name(&self, id: NodeId) -> SubRes<Option<String>> {
        let r = node_lookup::k8s_node_name(self.pool(), id).await;
        r.map_err(|e| substrate_db_error("worker lookup", &e))
    }

    fn worker_inv(&self, sbx: Id, ng: OptNg<'_>, env: OptEnv<'_>) -> Inv<String> {
        if !self.k8s.caches.nodes_ready() {
            return Inv::Unready;
        }
        let req_env = env.filter(|e| e.required);
        if self.k8s.caches.nodes.state().is_empty() && ng.is_none() && req_env.is_none() {
            return Inv::SourceOnly;
        }
        Inv::Eligible(self.eligible_restore_candidate_names(sbx, ng, req_env))
    }

    async fn probe_worker(&self, name: String) -> SubRes<UpgradeWorkerStatus> {
        let drain = self.store.restore_pin_v2_drain(&name).await?;
        let live = if drain.is_some() {
            None
        } else {
            let role = SpaceNodeRole::Worker;
            let r = node_lookup::live_k8s_node_by_name(self.pool(), &name, role).await;
            r.map_err(|e| substrate_db_error("worker lookup", &e))?
                .map(|n| n.id)
        };
        Ok(UpgradeWorkerStatus {
            live_node_id: live,
            drain,
        })
    }

    async fn retire_fresh<T>(&self, sbx: Id, c: &Claim, r: SubRes<T>) -> SubRes<T> {
        if r.is_err() && c.created && execution_pod_create_in_flight(c.row.state) {
            let s = &self.store;
            s.abandon_created_unmaterialized_create_claim(sbx, c)
                .await?;
        }
        r
    }

    async fn rpc_observe(&self, name: &str, req: &ObsReq) -> Result<Obs, String> {
        let (addr, client) = timed(NODE_READ_FLOOR, name, self.node_worker_client(name)).await?;
        let (mut rpc, ts) = (client.internal_client(), pod_target(req.target_state));
        let (sbx, op) = (req.sandbox_id, req.operation_id);
        let uid = req.attempt_id.known_attempt_uid();
        let get = |a: OptStr<'_>| GetReq {
            sandbox_id: sbx.to_string(),
            operation_id: op.to_string(),
            attempt_id: a.map(Into::into),
        };
        let map = |out: PodUpgradeOutcome, fenced| match out {
            PodUpgradeOutcome::Reached { .. } | PodUpgradeOutcome::PodRefused { .. } => {
                Obs::ReachedTarget
            }
            PodUpgradeOutcome::NotStarted => Obs::Fenced,
            PodUpgradeOutcome::RolledBack { .. } if fenced => Obs::Fenced,
            _ => match out.refusal_for(sbx, op, req.target) {
                Some(e) => Obs::SettledFailure(e, fenced),
                None => Obs::Fenced,
            },
        };
        if let Some(u) = uid {
            let f = rpc.get_runtime_upgrade(get(Some(u)));
            let r = timed(NODE_READ_FLOOR, &addr, f).await?.into_inner();
            let was_abandoned = r.abandoned;
            if let Ok(out) = observe_gone_pod_runtime_upgrade(r, ts, Some(u)) {
                return Ok(map(out, was_abandoned));
            }
        }
        let ab = rpc.abandon_runtime_upgrade(abandon_req(sbx, op));
        timed(NODE_READ_FLOOR, &addr, ab).await?;
        let f = rpc.get_runtime_upgrade(get(uid));
        let r = timed(NODE_READ_FLOOR, &addr, f).await?;
        let out = observe_gone_pod_runtime_upgrade(r.into_inner(), ts, uid)?;
        Ok(map(out, true))
    }

    pub(super) async fn observe_or_fence_runtime_upgrade_inner(&self, req: ObsReq) -> SubRes<Obs> {
        let Some(name) = self.worker_k8s_name(req.node_id).await? else {
            return Ok(Obs::Unknown(format!("worker {} unmapped", req.node_id)));
        };
        let obs = self.rpc_observe(&name, &req).await;
        Ok(obs.unwrap_or_else(Obs::Unknown))
    }

    pub(super) async fn fence_dispatched_runtime_upgrade_for_delete(
        &self,
        sbx: Id,
        fenced_generation: Option<i64>,
        claim_slot: Option<&pplx_space_sandbox_store::create::CreateRollbackClaimSlot>,
    ) -> SubRes<bool> {
        let Some(row) = self.dispatch_row(sbx).await?.filter(|r| !r.is_settled()) else {
            return Ok(false);
        };
        if let Some(expected) = fenced_generation
            && row.execution_generation.map(i64::from) != Some(expected)
        {
            return Err(not_admitted(format!(
                "sandbox {sbx} upgrade dispatch belongs to another generation"
            )));
        }
        let op_id = row.operation_id;
        let mut deleted_on_worker = false;
        if let Some(name) = self.worker_k8s_name(row.node_id).await? {
            let b = &self.budgets;
            let (tc, wait) = (b.teardown_worker_connect, b.teardown_node_delete_wait);
            let conn = timed(tc, &name, self.node_worker_client(&name)).await;
            let (addr, mut c) = conn.map_err(not_admitted)?;
            Self::admit_rollback_dispatch(claim_slot)?;
            let mut ic = c.internal_client();
            let ab = ic.abandon_runtime_upgrade(abandon_req(sbx, op_id));
            timed(wait, &addr, ab).await.map_err(not_admitted)?;
            let del = DeleteRequest {
                sandbox_id: sbx.to_string(),
                ..Default::default()
            };
            let r_del = timeout(wait, c.delete_sandbox(del)).await;
            let fail = match r_del {
                Ok(Ok(_)) => None,
                Ok(Err(e)) => Some(e),
                Err(_) => Some(tonic::Status::deadline_exceeded("delete timed out")),
            };
            if let Some(err) = fail {
                let message = format!("sandbox {sbx} delete failed: {err}");
                match classify_sandbox_delete_rpc_error(&err) {
                    DelDisp::DeferTeardown => return Err(SubErr::SuspendInFlight { message }),
                    DelDisp::RetainedFilesystemOnlyCopy => {
                        return Err(SubErr::RetainedFilesystemOnlyCopy { message });
                    }
                    DelDisp::ProbeAdmission if node_delete_admitted(&mut c, sbx).await => {}
                    DelDisp::ProbeAdmission => return Err(not_admitted(message)),
                }
            }
            deleted_on_worker = true;
        }
        let bump = Fence::bump_for(&row);
        let ok = self.settle_dispatch(sbx, op_id, bump).await?;
        if !ok
            && self
                .dispatch_row(sbx)
                .await?
                .is_some_and(|c| !c.is_settled())
        {
            return Err(not_admitted(format!("sandbox {sbx} upgrade changed")));
        }
        Ok(deleted_on_worker)
    }

    async fn read_pod_until(&self, name: &str, dl: Instant) -> SubRes<Option<Arc<Pod>>> {
        let f = async {
            let r = self.read_sandbox_pod_uncached(name).await;
            r.map_err(|e| kube_error_for_substrate("read pod", e))
        };
        until_upgrade_deadline(dl, f).await
    }

    async fn dispatch_pod_gone(&self, sbx: Id, r: &Row, dl: Instant) -> SubRes<bool> {
        let refs = newest_first(self.pool(), sbx).await;
        let mut refs = refs
            .map_err(|StoreDbErr(db)| substrate_db_error("pods", &db))?
            .into_iter();
        let found = match r.execution_generation {
            Some(g) => refs.find(|p| p.generation == g),
            None => refs.next(),
        };
        match found {
            Some(p) => Ok(self.read_pod_until(&p.pod_name, dl).await?.is_none()),
            None => Ok(true),
        }
    }

    pub(super) async fn precheck_upgrade(&self, sbx: Id, q: PreIn<'_>) -> SubRes<Pre> {
        let (act, (uri, src_node), dl) = q;
        let row = self.dispatch_row(sbx).await?;
        let ep = row.as_ref().map_or(0, |r| r.fence_epoch);
        if let Some(r) = row.as_ref().filter(|r| !r.is_settled())
            && self.dispatch_pod_gone(sbx, r, dl).await?
        {
            return Ok(PrecheckedUpgrade(Some(pod_upgrade_from_dispatch(r)), true));
        }
        let dec = self
            .activation_runtime_upgrade(sbx, act, uri, src_node, ep)
            .await?;
        Ok(PrecheckedUpgrade(dec, false))
    }

    pub(super) async fn precheck_restore(&self, sbx: Id, q: RestIn<'_>) -> SubRes<RestorePrecheck> {
        let (src, mut kept, allow_runtime_upgrade, dl) = q;
        let (uri, src_node) = src;
        let Some(mut kept) = kept.take() else {
            let row = if allow_runtime_upgrade {
                self.dispatch_row(sbx).await?
            } else {
                None
            };
            let ep = row.as_ref().map_or(0, |r| r.fence_epoch);
            if let Some(r) = row.as_ref().filter(|r| !r.is_settled())
                && self.dispatch_pod_gone(sbx, r, dl).await?
            {
                return Ok(RestorePrecheck::Pod((
                    PrecheckedUpgrade(Some(pod_upgrade_from_dispatch(r)), true),
                    false,
                    None,
                )));
            }
            return match self
                .decide_activation_runtime_at_epoch(
                    sbx,
                    Act::Restore,
                    uri,
                    src_node,
                    allow_runtime_upgrade,
                    ep,
                )
                .await?
            {
                crate::runtime_upgrade::ActivationRuntimePlan::NoWakeUpgrade => {
                    Ok(RestorePrecheck::Pod((PRECHECK_NONE, false, None)))
                }
                crate::runtime_upgrade::ActivationRuntimePlan::PodUpgrade(d) => Ok(
                    RestorePrecheck::Pod((PrecheckedUpgrade(Some(d), false), false, None)),
                ),
                crate::runtime_upgrade::ActivationRuntimePlan::DropMemoryAndColdBoot(
                    to_default,
                ) => Ok(RestorePrecheck::DropMemoryAndColdBoot(to_default)),
            };
        };
        let ep = store::fence_epoch(self.pool(), sbx).await;
        let ep = ep.map_err(|e| dispatch_store_error("epoch", &e))?;
        let dec = self
            .decide_activation_runtime_at_epoch(
                sbx,
                Act::Restore,
                uri,
                src_node,
                allow_runtime_upgrade,
                ep,
            )
            .await;
        match dec {
            Ok(crate::runtime_upgrade::ActivationRuntimePlan::PodUpgrade(d))
                if d.operation_id == kept.upgrade.operation_id =>
            {
                Ok(RestorePrecheck::Pod((
                    PrecheckedUpgrade(Some(d), false),
                    false,
                    Some(kept.carrier),
                )))
            }
            _ => {
                kept.upgrade.fence_epoch = ep;
                Ok(RestorePrecheck::Pod((
                    PrecheckedUpgrade(Some(kept.upgrade), false),
                    true,
                    Some(kept.carrier),
                )))
            }
        }
    }

    pub(super) async fn resolve_claim_upgrade(&self, sbx: Id, q: ResIn<'_>) -> ClaimUpRes {
        let ((act, lc, (uri, src_node), dl), claim, assign) = q;
        let end = async |r: SubRes<OptPodUp>, st| {
            let res = self.retire_fresh(sbx, claim, r).await;
            let res = res.map_err(|e| (e, st))?;
            if let Some(a) = assign {
                a.record_resolved_upgrade(res.clone());
            }
            Ok(res)
        };
        let fallback_state = if claim.created {
            UpgradePod::Absent
        } else {
            UpgradePod::MayRun
        };
        let row = match self.dispatch_row(sbx).await {
            Ok(r) => r,
            Err(e) => return end(Err(e), fallback_state).await,
        };
        let ep = row.as_ref().map_or(0, |r| r.fence_epoch);
        let decide = |ep| self.activation_runtime_upgrade(sbx, act, uri, src_node, ep);
        let Some(row) = row.filter(|r| !r.is_settled()) else {
            return end(decide(ep).await, fallback_state).await;
        };
        match self.dispatch_pod_gone(sbx, &row, dl).await {
            Ok(false) => return end(decide(ep).await, UpgradePod::MayRun).await,
            Ok(true) => {}
            Err(e) => return end(Err(e), UpgradePod::MayRun).await,
        }
        let cur_sbx = match self.store.require_sandbox(sbx).await {
            Ok(s) => s,
            Err(e) => return end(Err(e), UpgradePod::MayRun).await,
        };
        let cur_lc = normalize_lifecycle(&cur_sbx.lifecycle)
            .parse::<Life>()
            .unwrap_or(lc);
        let cp_id = if act == Act::Restore {
            match self.store.restore_checkpoint_execution(sbx, uri).await {
                Ok(c) => c.and_then(|r| r.checkpoint_id),
                Err(e) => return end(Err(e), UpgradePod::MayRun).await,
            }
        } else {
            None
        };
        let pub_env = if act == Act::Start
            || row.checkpoint_id.is_none()
            || matches!(cur_lc, Life::Starting | Life::Stopping | Life::Stopped)
        {
            match self.store.last_published_execution(sbx).await {
                Ok(p) => p.and_then(|r| r.execution.environment?.parse().ok()),
                Err(e) => return end(Err(e), UpgradePod::MayRun).await,
            }
        } else {
            None
        };
        let ctx = GoneCtx {
            sandbox_id: sbx,
            operation_id: row.operation_id,
            attempt_id: row.attempt_id,
            lifecycle: cur_lc,
            sandbox_updated_at: cur_sbx.updated_at,
            active_checkpoint_id: cp_id,
            published_environment: pub_env,
        };
        match settle_gone(self, self.pool(), ctx).await {
            Ok(Takeover::Proceed(ep)) => end(decide(ep).await, UpgradePod::Absent).await,
            Ok(Takeover::LeftOnTarget(err)) => {
                let res = end(Err(err), UpgradePod::MayRun).await;
                if let Some(id) = claim.row.activation_attempt_id {
                    let s = &self.store;
                    s.give_up_activation_attempt_best_effort(sbx, claim.row.generation, id)
                        .await;
                }
                res
            }
            Ok(Takeover::Unknown(err)) | Err(err) => end(Err(err), UpgradePod::MayRun).await,
            Ok(Takeover::SettledFailure(err)) => end(Err(err), UpgradePod::Absent).await,
        }
    }

    pub(super) async fn pin_worker(&self, sbx: Id, c: &Claim, q: PinIn<'_>) -> SubRes<Pinned> {
        let (u, (src, uri), (ng, env)) = q;
        let req_env = env.filter(|e| e.required);
        let (s_own, cons) = (src.map(Into::into), ng.is_some() || req_env.is_some());
        let req = Place {
            sandbox_id: sbx,
            operation_id: u.operation_id,
            expected_fence_epoch: u.fence_epoch,
            source_worker: s_own,
            portable: uri.is_some(),
            environment_constrained: cons,
        };
        let inv = || self.worker_inv(sbx, ng, env);
        let (lk, pr) = (|id| self.worker_k8s_name(id), |w| self.probe_worker(w));
        let sel = pick_worker(self.pool(), req, inv, lk, pr).await;
        let sel = sel.map(
            |SelectedUpgradeWorker {
                 node_id,
                 worker,
                 existing_attempt_id,
             }| {
                u.pinned_worker_node_name = Some(worker);
                (node_id, existing_attempt_id)
            },
        );
        self.retire_fresh(sbx, c, sel).await
    }

    pub(super) async fn record_dispatch(&self, sbx: Id, c: &Claim, q: DispIn<'_>) -> DispRes {
        let (upgrade, pinned, kept) = q;
        let Some((u, (node_id, existing))) = upgrade.zip(pinned) else {
            return Ok((None, None));
        };
        let g = c.row.generation;
        let eg = ExecGen::try_from(g).map_err(|e| SubErr::Failed {
            message: format!("bad gen {g}: {e}"),
        });
        let eg = self.retire_fresh(sbx, c, eg).await?;
        if let Some(id) = existing {
            let gen_matches = self.dispatch_row(sbx).await?.is_some_and(|r| {
                !r.is_settled()
                    && r.operation_id == u.operation_id
                    && r.execution_generation == Some(eg)
            });
            if !gen_matches {
                let err = Err(unavail(format!(
                    "sandbox {sbx}'s active upgrade dispatch is bound to another generation"
                )));
                return self.retire_fresh(sbx, c, err).await;
            }
            return Ok((Some(id), None));
        }
        let ts = match u.target_state {
            PodTarget::Started => StoreTarget::Started,
            PodTarget::Stopped => StoreTarget::Stopped,
        };
        let ids = (sbx, u.operation_id, AttemptId::pre_create(Uuid::now_v7()));
        let new_row = NewRow::pod(
            ids,
            (node_id, Some(eg)),
            (ts, u.target, u.checkpoint_id),
            u.fence_epoch,
        );
        let res = match store::record_dispatch(self.pool(), &new_row).await {
            Ok(Some(r)) => Ok(r.attempt_id),
            Ok(None) => Err(unavail(format!("sandbox {sbx} has active upgrade"))),
            Err(e) => Err(dispatch_store_error("persist dispatch", &e)),
        };
        let id = self.retire_fresh(sbx, c, res).await?;
        Ok((Some(id.clone()), (!kept).then_some((u.operation_id, id))))
    }

    pub(super) async fn note_upgrade_uid(&self, sbx: Id, q: NoteIn<'_>, pod: &Pod) -> SubRes<()> {
        if let ((Some(u), Some(exp)), Some(uid)) = (q, pod.uid())
            && pod.carries_runtime_upgrade(u.operation_id)
            && let Ok(id) = AttemptId::new(uid)
        {
            let r = store::record_attempt_id(self.pool(), sbx, u.operation_id, exp, &id).await;
            r.map_err(|e| {
                let db = substrate_db_error("record upgrade pod UID", &e);
                SubErr::restore_in_flight(format!("{db}; pod {uid} may be live"))
            })?;
        }
        Ok(())
    }

    pub(super) async fn hydrate_upgrade_uid(&self, id: Id, c: &Claim, q: HydIn<'_>) -> SubRes<()> {
        let Some(u) = q.0.filter(|u| q.1.carries_runtime_upgrade(u.operation_id)) else {
            return Ok(());
        };
        let Some((uid, aid)) = q.1.uid().and_then(|u| Some((u, AttemptId::new(u).ok()?))) else {
            return Ok(());
        };
        let gen_ok = |r: &Row| r.execution_generation.map(i64::from) == Some(c.row.generation);
        let ok = |r: &Row| !r.is_settled() && r.operation_id == u.operation_id && gen_ok(r);
        let row = self.dispatch_row(id).await?;
        let Some(row) = row.filter(|r| ok(r) && r.attempt_id.known_attempt_uid().is_none()) else {
            return Ok(());
        };
        let live = self.read_pod_until(&c.row.pod_name, Instant::now()).await?;
        if live.as_deref().and_then(Pod::uid) == Some(uid) {
            let exp = &row.attempt_id;
            let r = store::record_attempt_id(self.pool(), id, u.operation_id, exp, &aid).await;
            r.map_err(|e| substrate_db_error("hydrate upgrade pod UID", &e))?;
        }
        Ok(())
    }

    pub(super) async fn settle_unsent_dispatch(&self, id: Id, u: OptUnsent<'_>) {
        if let Some((op, aid)) = u
            && let Err(e) = self.settle_dispatch(id, *op, Fence::KeepEpoch(aid)).await
        {
            tracing::warn!(sandbox_id = %id, %e, "failed to settle unsent pre-create dispatch");
        }
    }
}
