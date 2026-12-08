//! Custom manual `disk_io` seeding, replacement warm-pool staging, and
//! readiness polling.
use super::{
    Ctx, POOL_POLL, PolRows, PoolRows, RebuildTemplatesModeArg, RebuiltTemplateRelease, RelRows,
    Res, SEED_BARRIER_WAIT,
    build::{fmt_dur, has_sibling_fc_digest},
    guards::{
        WireWarmPoolPolicy, default_disk_io, policy_shape_key, pool_matches_unencrypted,
        retention_floor,
    },
    prior_latest_for,
};
use crate::{
    admin_client::{CliError, WarmPoolConfigOwner, WarmPoolConfigResponse},
    runtime::upgrade::{guards::SavedWarmPoolPolicy, state::UpgradeState},
};
use jiff::Timestamp;
use pplx_space_content_digest::ContentHash;
use pplx_space_template_model::TemplateName;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    str::FromStr,
    time::Duration,
};
use tokio::time::Instant;
use uuid::Uuid;
type RebuiltMap = BTreeMap<String, RebuiltTemplateRelease>;
type Shape = (String, u32, u32);
type PoolRef<'a> = &'a WarmPoolConfigResponse;
type ManualsMap<'a> = BTreeMap<Shape, Vec<PoolRef<'a>>>;
type SibCheck = ((u32, u32), Option<Timestamp>, bool);
type StrVec = Vec<String>;
type StageOut = (Vec<Value>, Vec<WaitTarget>);
type StgRes = Res<StageOut>;
type LivePP<'a> = (PoolRows<'a>, PolRows<'a>);
type LiveRP<'a> = (RelRows<'a>, PoolRows<'a>);
type WaitDl = (Duration, Instant);
type SeedPair<'a> = (&'a SeedEnv<'a>, &'a RebuiltMap);
type StagePair<'a> = (LivePP<'a>, &'a RebuiltMap);
type Waits<'a> = &'a [WaitTarget];
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum PoolStageAction {
    CloneManual,
    PinAutoscaleManual,
    UnfenceAutoscaleManual,
    KeepZeroMinFencedDisabled,
    AwaitAutoscaler,
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::runtime::upgrade) struct SeedBarrier {
    pub(super) shape: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) min_updated_at: Option<String>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::runtime::upgrade) struct SeededDiskIo {
    pub(super) release_id: Uuid,
    pub(super) max_iops: u64,
    pub(super) max_bw_mib_per_sec: u64,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CustomManualDiskIoEntry {
    pub(super) template_name: String,
    pub(super) vcpu: u32,
    pub(super) memory_mib: u32,
    pub(super) pool_id: Option<Uuid>,
    pub(super) template_release_id: Option<Uuid>,
    pub(super) content_hash: Option<ContentHash>,
    #[serde(rename = "disk_io_max_operations_per_sec")]
    pub(super) ops: u64,
    #[serde(rename = "disk_io_max_bandwidth_mib_per_sec")]
    pub(super) bw: u64,
}
impl CustomManualDiskIoEntry {
    fn match_limits(&self, src: &WarmPoolConfigResponse, multi: bool) -> Res<Option<(u64, u64)>> {
        let (pid, rid, ch) = (self.pool_id, self.template_release_id, self.content_hash);
        if pid.is_none() && rid.is_none() && ch.is_none() {
            let (t, v, mb) = (&self.template_name, self.vcpu, self.memory_mib);
            if multi {
                let m = format!("disk_io {t}@{v}x{mb} omits selector");
                return Err(CliError::Argument(m));
            }
            return Ok(Some((self.ops, self.bw)));
        }
        let sh = ContentHash::from_str(&src.content_hash).ok();
        let ok =
            pid.is_none_or(|i| i == src.id) && rid.is_none_or(|i| i == src.template_release_id);
        Ok((ok && ch.is_none_or(|h| sh == Some(h))).then_some((self.ops, self.bw)))
    }
}
pub(super) struct SeedEnv<'a> {
    pub(super) releases: RelRows<'a>,
    pub(super) pools: PoolRows<'a>,
    pub(super) policies: PolRows<'a>,
    pub(super) init_policies: PolRows<'a>,
    pub(super) custom_io: &'a [CustomManualDiskIoEntry],
    pub(super) caps: (u64, u64),
    pub(super) floors: &'a BTreeMap<String, u32>,
    pub(super) deadline: Instant,
}
type UpShape = ((u32, u32, Option<u32>), (u32, u32, u32));
fn pool_upsert_json(r: &RebuiltTemplateRelease, (sh, sl): UpShape) -> Value {
    let rf = sl.1.max(1);
    let mut val = json!({ "template_name": r.template_name, "template_release_id": r.release_id, "vcpu": sh.0, "memory_mib": sh.1, "reset_disk_to_template_default": sh.2.is_none(), "target_ready_slots": sl.0, "refill_per_tick": rf, "max_warming_slots": sl.2.max(rf), "enabled": true, "encryptable": false });
    if let (Some(d), Some(m)) = (sh.2, val.as_object_mut()) {
        m.insert("disk_mib".into(), d.into());
    }
    val
}
#[derive(Clone, Debug)]
pub(super) enum WaitTarget {
    Pool(String, u32, Uuid),
    Autoscale(String, u32, RebuiltTemplateRelease, u32, u32),
}
enum StageExec {
    Upsert(Value),
    Retire(Uuid),
    WaitAutoscale(RebuiltTemplateRelease),
    Noop,
}
pub(super) fn load_custom_disk_io_file(p: &Path) -> Res<Vec<CustomManualDiskIoEntry>> {
    let d = p.display();
    let raw =
        std::fs::read_to_string(p).map_err(|e| CliError::Argument(format!("read {d}: {e}")))?;
    serde_json::from_str(&raw).map_err(|e| CliError::Argument(format!("invalid {d}: {e}")))
}
struct SibTracker(BTreeMap<(Uuid, u32, u32), (String, u8)>);
impl SibTracker {
    fn new(base: PoolRows<'_>) -> Self {
        let mut m = BTreeMap::new();
        for p in base {
            if p.managed_by == WarmPoolConfigOwner::Autoscaler && !p.encryptable {
                m.insert((p.id, p.vcpu, p.memory_mib), (p.updated_at.clone(), 0));
            }
        }
        Self(m)
    }
    fn check(&mut self, pools: PoolRows<'_>, r: &RebuiltTemplateRelease, a: SibCheck) -> Res<()> {
        let (sh, min_ts, fresh) = a;
        for p in pools {
            let is_auto =
                p.enabled && p.managed_by == WarmPoolConfigOwner::Autoscaler && !p.encryptable;
            let same_tpl = p.template_name == r.template_name && (p.vcpu, p.memory_mib) == sh;
            let sib = p.template_release_id != r.release_id
                && p.content_hash.parse().ok() == Some(r.content_hash);
            if !(is_auto && same_tpl && sib) {
                continue;
            }
            let k = (p.id, sh.0, sh.1);
            let count = match self.0.get_mut(&k) {
                Some((l, n)) => {
                    if *l != p.updated_at {
                        (*l, *n) = (p.updated_at.clone(), n.saturating_add(1));
                    }
                    *n
                }
                None => {
                    let n = u8::from(fresh) + 1;
                    self.0.insert(k, (p.updated_at.clone(), n));
                    n
                }
            };
            let ok = min_ts.is_none_or(|t| p.updated_at.parse::<Timestamp>().is_ok_and(|u| u >= t));
            if ok && count >= 2 {
                let (tpl, h) = (&r.template_name, r.content_hash);
                let (sid, id) = (p.template_release_id, r.release_id);
                let m = format!("{tpl}@{h} digest twin resolved to {sid}; cannot target {id}");
                return Err(CliError::Unsupported(m));
            }
        }
        Ok(())
    }
}
fn parse_shape(raw: &str) -> Option<(&str, u32, u32)> {
    let (tpl, rest) = raw.split_once(':')?;
    let (v, m) = rest.split_once(':')?;
    Some((tpl, v.parse().ok()?, m.parse().ok()?))
}
fn disk_io_ts(pol: &WireWarmPoolPolicy, init: PolRows<'_>) -> String {
    let io = |s: &SavedWarmPoolPolicy| {
        let o = s.disk_io_max_operations_per_sec;
        (s.enabled, o, s.disk_io_max_bandwidth_mib_per_sec)
    };
    let s = &pol.spec;
    let name = s.template_name.as_str();
    let m = init
        .iter()
        .find(|p| p.matches_fc(name, s.vcpu, s.memory_mib) && io(&p.spec) == io(s));
    m.unwrap_or(pol).updated_at.clone()
}

pub(super) async fn apply_seeds(c: Ctx<'_>, s: &mut UpgradeState, sp: SeedPair<'_>) -> Res<StrVec> {
    let (ctx, st, (env, rmap)) = (c, s, sp);
    let (planned, mut existing_barriers, pending_seeded) = plan_seeds(st, env, rmap)?;
    if ctx.mode == RebuildTemplatesModeArg::GuestKernel {
        let manuals = manuals_by_shape(env.pools, st, rmap);
        for pol in env.policies {
            let s = &pol.spec;
            let sh = (s.template_name.to_string(), s.vcpu, s.memory_mib);
            let want = s.enabled && pol.runtime == "fc" && policy_has_custom_disk_io(s);
            if want && rmap.contains_key(&sh.0) && !manuals.contains_key(&sh) {
                existing_barriers.insert(sh, Some(disk_io_ts(pol, env.init_policies)));
            }
        }
    }
    let patched = &st.rebuild.patched_pool_ids;
    existing_barriers.retain(|(tpl, v, m), _| {
        let Some(r) = rmap.get(tpl) else { return true };
        !env.pools.iter().any(|p| {
            let man = p.managed_by == WarmPoolConfigOwner::Manual && patched.contains(&p.id);
            man && pool_matches_unencrypted(p, (r.release_id, *v, *m))
        })
    });
    if ctx.dry_run {
        return Ok(planned.into_iter().map(|(k, _, _)| k).collect());
    }
    let mut seeded_keys = Vec::new();
    for (key, enable_put, restore) in planned {
        ctx.check_interrupted()?;
        ctx.stash_policy(st, key.clone(), restore)?;
        let up: WireWarmPoolPolicy = ctx.put("/warm-pool-policies", &enable_put).await?;
        let ts = up.updated_at.parse().unwrap_or_else(|_| Timestamp::now());
        set_bar(st, (key.clone(), Some(ts.to_string())), true);
        ctx.save_state(st)?;
        seeded_keys.push(key);
    }
    for ((tpl, vcpu, mem), min_ts) in existing_barriers {
        if set_bar(st, (policy_shape_key(&tpl, vcpu, mem), min_ts), false) {
            ctx.save_state(st)?;
        }
    }
    if !st.rebuild.seed_barriers.is_empty() {
        ctx.check_interrupted()?;
        let mut sibs = SibTracker::new(env.pools);
        if !seeded_keys.is_empty() {
            ctx.sleep(SEED_BARRIER_WAIT).await?;
        }
        loop {
            ctx.check_interrupted()?;
            let live_pools: Vec<WarmPoolConfigResponse> = ctx.admin_get("/warm-pools").await?;
            let ready = |b: &SeedBarrier| barrier_ready(b, &live_pools, rmap);
            if st.rebuild.seed_barriers.iter().all(ready) {
                st.rebuild.seeded_disk_io_shapes.extend(pending_seeded);
                st.rebuild.seed_barriers.clear();
                ctx.save_state(st)?;
                break;
            }
            for b in &st.rebuild.seed_barriers {
                if !ready(b)
                    && let Some((tpl, v, m)) = parse_shape(&b.shape)
                    && let Some(r) = rmap.get(tpl)
                {
                    let min_ts = b.min_updated_at.as_deref().and_then(|s| s.parse().ok());
                    let a = ((v, m), min_ts, seeded_keys.contains(&b.shape));
                    sibs.check(&live_pools, r, a)?;
                }
            }
            if Instant::now() >= env.deadline {
                let is_twin = |b: &SeedBarrier| {
                    let r = parse_shape(&b.shape).and_then(|(t, _, _)| rmap.get(t));
                    !ready(b) && r.is_some_and(|r| has_sibling_fc_digest(env.releases, r))
                };
                let has_t = st.rebuild.seed_barriers.iter().any(is_twin);
                let sfx = if has_t {
                    " (digest twin sibling exists)"
                } else {
                    ""
                };
                let m = format!("timed out waiting for autoscaler disk_io seed{sfx}");
                return Err(CliError::Unsupported(m));
            }
            ctx.sleep(POOL_POLL.min(SEED_BARRIER_WAIT)).await?;
        }
    }
    Ok(seeded_keys)
}
fn set_bar(st: &mut UpgradeState, b: (String, Option<String>), r: bool) -> bool {
    if !r && st.rebuild.seed_barriers.iter().any(|x| x.shape == b.0) {
        return false;
    }
    st.rebuild.seed_barriers.retain(|x| x.shape != b.0);
    st.rebuild.seed_barriers.push(SeedBarrier {
        shape: b.0,
        min_updated_at: b.1,
    });
    true
}
fn policy_has_custom_disk_io(s: &SavedWarmPoolPolicy) -> bool {
    s.disk_io_max_operations_per_sec.is_some() || s.disk_io_max_bandwidth_mib_per_sec.is_some()
}
fn barrier_ready(b: &SeedBarrier, live: PoolRows<'_>, rmap: &RebuiltMap) -> bool {
    let r = parse_shape(&b.shape).and_then(|(t, v, m)| Some((rmap.get(t)?, v, m)));
    let Some((rebuilt, v, m)) = r else {
        return true;
    };
    let min_ts = b.min_updated_at.as_deref().and_then(|s| s.parse().ok());
    live.iter().any(|p| {
        p.enabled
            && p.managed_by == WarmPoolConfigOwner::Autoscaler
            && pool_matches_unencrypted(p, (rebuilt.release_id, v, m))
            && min_ts.is_none_or(|ts| p.updated_at.parse::<Timestamp>().is_ok_and(|t| t >= ts))
    })
}
type PlanEntry = (String, Value, SavedWarmPoolPolicy);
type BarMap = BTreeMap<Shape, Option<String>>;
type SeedMap = BTreeMap<String, SeededDiskIo>;
type PlanOut = (Vec<PlanEntry>, BarMap, SeedMap);
fn plan_seeds(st: &UpgradeState, env: &SeedEnv<'_>, rmap: &RebuiltMap) -> Res<PlanOut> {
    if env.custom_io.is_empty() {
        return Ok((Vec::new(), BTreeMap::new(), BTreeMap::new()));
    }
    let ((max_iops, max_bw), (def_iops, def_bw)) = (env.caps, default_disk_io());
    let manuals_map = manuals_by_shape(env.pools, st, rmap);
    let mut grouped: BTreeMap<Shape, Vec<&CustomManualDiskIoEntry>> = BTreeMap::new();
    for row in env.custom_io {
        let k = (row.template_name.clone(), row.vcpu, row.memory_mib);
        grouped.entry(k).or_default().push(row);
    }
    let (mut planned, mut existing_barriers, mut pending_seeded) =
        (Vec::new(), BTreeMap::new(), BTreeMap::new());
    for ((tpl, vcpu, mem), rows) in grouped {
        let Some(rebuilt) = rmap.get(&tpl) else {
            continue;
        };
        let tpl_name = TemplateName::parse(&tpl).map_err(|e| CliError::Argument(e.to_string()))?;
        for r in &rows {
            if r.ops == 0 || r.bw == 0 || r.ops > max_iops || r.bw > max_bw {
                let (o, b) = (r.ops, r.bw);
                let m =
                    format!("custom manual disk_io for {tpl}@{vcpu}x{mem} ({o}/{b}) out of range");
                return Err(CliError::Argument(m));
            }
        }
        let prior_hash = prior_latest_for(st, &tpl).map(|s| s.content_hash);
        let picked = manuals_map
            .get(&(tpl.clone(), vcpu, mem))
            .and_then(|m| Some((pick_manual(m, prior_hash)?, m.len() > 1)));
        let Some((src, multi)) = picked else { continue };
        let mut matched = BTreeSet::new();
        for r in &rows {
            matched.extend(r.match_limits(src, multi)?);
        }
        let Some(&(ops, bw)) = matched.iter().next() else {
            continue;
        };
        if matched.len() > 1 {
            let m = format!("conflicting custom manual disk_io limits for {tpl}@{vcpu}x{mem}");
            return Err(CliError::Argument(m));
        }
        let key = policy_shape_key(&tpl, vcpu, mem);
        let desired = SeededDiskIo {
            release_id: rebuilt.release_id,
            max_iops: ops,
            max_bw_mib_per_sec: bw,
        };
        let is_man_repl = |p: &&WarmPoolConfigResponse| {
            pool_matches_unencrypted(p, (rebuilt.release_id, vcpu, mem))
                && p.managed_by == WarmPoolConfigOwner::Manual
        };
        if let Some(repl) = env.pools.iter().find(is_man_repl) {
            if st.rebuild.seeded_disk_io_shapes.get(&key) == Some(&desired) {
                continue;
            }
            let id = repl.id;
            let m = format!("pool {id} ({key}) already manual without disk_io ({ops}/{bw})");
            return Err(CliError::Unsupported(m));
        }
        pending_seeded.insert(key.clone(), desired);
        let existing = env.policies.iter().find(|p| p.matches_fc(&tpl, vcpu, mem));
        if let Some(ex) = existing.filter(|ex| {
            let cur_ops = ex.spec.disk_io_max_operations_per_sec.unwrap_or(def_iops);
            let cur_bw = ex.spec.disk_io_max_bandwidth_mib_per_sec.unwrap_or(def_bw);
            ex.spec.enabled && (cur_ops, cur_bw) == (ops, bw)
        }) {
            existing_barriers.insert((tpl, vcpu, mem), Some(disk_io_ts(ex, env.init_policies)));
            continue;
        }
        let ex_en = existing.filter(|p| p.spec.enabled);
        let pol_min = ex_en.map_or(0, |p| p.spec.min_ready_slots);
        let seed_min = src.target_ready_slots.max(pol_min);
        let seed_max = seed_min.max(ex_en.map_or(0, |p| p.spec.max_ready_slots));
        let (refill, c_hash) = (src.refill_per_tick.max(1), Some(rebuilt.content_hash));
        let req_ret = retention_floor(env.releases, &tpl, (prior_hash, c_hash));
        let pol_ret = ex_en.map_or(0, |p| p.spec.retain_releases.saturating_add(1).max(2));
        let fl_ret = env.floors.get(&key).copied().unwrap_or(0);
        let retain = req_ret.max(pol_ret).max(fl_ret);
        let seed = SavedWarmPoolPolicy {
            template_name: tpl_name,
            vcpu,
            memory_mib: mem,
            disk_mib: src.disk_mib,
            min_ready_slots: seed_min,
            max_ready_slots: seed_max,
            refill_per_tick: refill,
            max_warming_slots: src.max_warming_slots.max(refill),
            retain_releases: retain,
            disk_io_max_operations_per_sec: Some(ops),
            disk_io_max_bandwidth_mib_per_sec: Some(bw),
            enabled: true,
        };
        let saved = st.rebuild.temp_policy_restores.get(&key);
        let saved_res = saved.or_else(|| existing.map(|p| &p.spec));
        let restore = saved_res.cloned().unwrap_or_else(|| {
            let mut o = seed.clone();
            (o.disk_mib, o.min_ready_slots, o.max_ready_slots, o.enabled) = (None, 0, 0, false);
            (o.refill_per_tick, o.max_warming_slots, o.retain_releases) = (1, 1, 1);
            o.disk_io_max_operations_per_sec = None;
            o.disk_io_max_bandwidth_mib_per_sec = None;
            o
        });
        planned.push((key, seed.to_restore_request(), restore));
    }
    Ok((planned, existing_barriers, pending_seeded))
}
fn excluded_pool_ids(st: &UpgradeState) -> BTreeSet<Uuid> {
    let (a, b) = (
        &st.rebuild.pinned_autoscale_manual_pool_ids,
        &st.rebuild.fenced_autoscale_pool_ids,
    );
    a.iter().chain(b).copied().collect()
}
fn manuals_by_shape<'a>(p: PoolRows<'a>, st: &UpgradeState, r: &RebuiltMap) -> ManualsMap<'a> {
    let excluded = excluded_pool_ids(st);
    let mut map: ManualsMap<'a> = BTreeMap::new();
    for x in p {
        let ok = x.managed_by == WarmPoolConfigOwner::Manual && x.enabled && !x.encryptable;
        if ok && !excluded.contains(&x.id) && r.contains_key(&x.template_name) {
            let k = (x.template_name.clone(), x.vcpu, x.memory_mib);
            map.entry(k).or_default().push(x);
        }
    }
    for ((tpl, _, _), vec) in &mut map {
        if let Some(rel) = r.get(tpl) {
            let is_p = |x: &&WarmPoolConfigResponse| {
                x.template_release_id == rel.release_id
                    && st.rebuild.patched_pool_ids.contains(&x.id)
            };
            if vec.iter().any(|x| !is_p(x)) {
                vec.retain(|x| !is_p(x));
            }
        }
    }
    map
}
fn pick_manual<'a>(cands: &[PoolRef<'a>], prior: Option<ContentHash>) -> Option<PoolRef<'a>> {
    cands.iter().copied().max_by_key(|p| {
        let m = prior.is_some() && p.content_hash.parse().ok() == prior;
        let ts = p.created_at.parse::<Timestamp>().unwrap_or(Timestamp::MIN);
        (m, ts, p.id)
    })
}
pub(super) async fn stage_pools(ctx: Ctx<'_>, s: &mut UpgradeState, sp: StagePair<'_>) -> StgRes {
    let ((pools, pols), rmap) = sp;
    if !ctx.dry_run {
        for p in pools {
            if p.managed_by == WarmPoolConfigOwner::Autoscaler {
                s.rebuild.pinned_autoscale_manual_pool_ids.remove(&p.id);
                s.rebuild.fenced_autoscale_pool_ids.remove(&p.id);
            }
        }
    }
    let excluded = excluded_pool_ids(s);
    let manuals_map = manuals_by_shape(pools, s, rmap);
    let mut stages = Vec::new();
    for ((tpl, vcpu, mem), candidates) in &manuals_map {
        let prior = prior_latest_for(s, tpl).map(|x| x.content_hash);
        let src = pick_manual(candidates, prior);
        if let (Some(rebuilt), Some(src)) = (rmap.get(tpl), src) {
            let co = pols
                .iter()
                .find(|p| p.spec.enabled && p.matches_fc(tpl, *vcpu, *mem));
            let pol_min = co.map_or(0, |p| p.spec.min_ready_slots);
            let target = src.target_ready_slots.max(pol_min);
            let sl = (target, src.refill_per_tick, src.max_warming_slots);
            let up = pool_upsert_json(rebuilt, ((*vcpu, *mem, src.disk_mib), sl));
            let sh = (tpl.as_str(), *vcpu, *mem, target);
            stages.push((PoolStageAction::CloneManual, sh, StageExec::Upsert(up)));
        }
    }
    for pol in pols {
        let sp = &pol.spec;
        let name = sp.template_name.as_str();
        if sp.enabled
            && pol.runtime == "fc"
            && !manuals_map.contains_key(&(name.to_string(), sp.vcpu, sp.memory_mib))
            && let Some(r) = rmap.get(name)
            && let Some((act, target, exec)) = stage_auto((sp, r), ctx.mode, (pools, &excluded))
        {
            stages.push((act, (name, sp.vcpu, sp.memory_mib, target), exec));
        }
    }
    let (mut actions, mut wait_targets) = (Vec::new(), Vec::new());
    for (action, (tpl, vcpu, mem, target), exec) in stages {
        let (label, mut pool_id) = (format!("{tpl}@{vcpu}x{mem}"), None);
        if !ctx.dry_run {
            ctx.check_interrupted()?;
            let mark_auto = |rb: &mut super::RebuildState, id: Uuid| {
                rb.fenced_autoscale_pool_ids.remove(&id);
                rb.pinned_autoscale_manual_pool_ids.insert(id);
            };
            match &exec {
                StageExec::Upsert(req) => {
                    let c: WarmPoolConfigResponse = ctx.put("/warm-pools", req).await?;
                    pool_id = Some(c.id);
                    s.rebuild.patched_pool_ids.insert(c.id);
                    if action != PoolStageAction::CloneManual {
                        mark_auto(&mut s.rebuild, c.id);
                    }
                    ctx.save_state(s)?;
                    if target > 0 {
                        wait_targets.push(WaitTarget::Pool(label, target, c.id));
                    }
                }
                StageExec::Retire(id) => {
                    ctx.admin_retire_pool(*id).await?;
                    pool_id = Some(*id);
                    mark_auto(&mut s.rebuild, *id);
                    ctx.save_state(s)?;
                }
                StageExec::WaitAutoscale(r) if target > 0 => {
                    wait_targets.push(WaitTarget::Autoscale(label, target, r.clone(), vcpu, mem));
                }
                StageExec::WaitAutoscale(_) | StageExec::Noop => {}
            }
        }
        let mut item = json!({ "action": action, "template_name": tpl, "vcpu": vcpu, "memory_mib": mem, "target_ready_slots": target });
        if let (Some(id), Some(m)) = (pool_id, item.as_object_mut()) {
            m.insert("pool_id".into(), json!(id));
        }
        actions.push(item);
    }
    Ok((actions, wait_targets))
}
type AutoPol<'a> = (&'a SavedWarmPoolPolicy, &'a RebuiltTemplateRelease);
type ExclPools<'a> = (PoolRows<'a>, &'a BTreeSet<Uuid>);
type AutoOut = Option<(PoolStageAction, u32, StageExec)>;
fn stage_auto((s, r): AutoPol<'_>, mode: RebuildTemplatesModeArg, ep: ExclPools<'_>) -> AutoOut {
    use PoolStageAction::{
        AwaitAutoscaler, KeepZeroMinFencedDisabled, PinAutoscaleManual, UnfenceAutoscaleManual,
    };
    let (pools, excl) = ep;
    let k = (r.release_id, s.vcpu, s.memory_mib);
    let ex = pools.iter().find(|p| pool_matches_unencrypted(p, k));
    let mk = |act, tgt| {
        let sl = (tgt, s.refill_per_tick, s.max_warming_slots);
        let up = pool_upsert_json(r, ((s.vcpu, s.memory_mib, s.disk_mib), sl));
        Some((act, tgt, StageExec::Upsert(up)))
    };
    match mode {
        RebuildTemplatesModeArg::GuestKernel => {
            let tgt = ex
                .map_or(0, |p| p.target_ready_slots)
                .max(s.min_ready_slots);
            (tgt > 0).then(|| mk(PinAutoscaleManual, tgt)).flatten()
        }
        RebuildTemplatesModeArg::LatestRefresh => {
            if let Some(row) = ex.filter(|p| {
                p.managed_by == WarmPoolConfigOwner::Manual && (excl.contains(&p.id) || !p.enabled)
            }) {
                return if s.min_ready_slots > 0 {
                    mk(UnfenceAutoscaleManual, s.min_ready_slots)
                } else {
                    let op = row.enabled.then_some(StageExec::Retire(row.id));
                    Some((KeepZeroMinFencedDisabled, 0, op.unwrap_or(StageExec::Noop)))
                };
            }
            let wait = StageExec::WaitAutoscale(r.clone());
            (s.min_ready_slots > 0).then_some((AwaitAutoscaler, s.min_ready_slots, wait))
        }
    }
}

pub(super) async fn wait_pools(
    c: Ctx<'_>,
    l: LiveRP<'_>,
    targets: Waits<'_>,
    wd: WaitDl,
) -> Res<()> {
    if targets.is_empty() {
        return Ok(());
    }
    let (mut sibs, (tmo, dl)) = (SibTracker::new(l.1), wd);
    loop {
        c.check_interrupted()?;
        let pools: Vec<WarmPoolConfigResponse> = c.admin_get("/warm-pools").await?;
        let mut pending = Vec::new();
        for t in targets {
            pending.extend(check_target(t, c.mode, &pools));
        }
        if pending.is_empty() {
            return Ok(());
        }
        let has_p = |id, v, m| {
            pools
                .iter()
                .any(|p| p.enabled && pool_matches_unencrypted(p, (id, v, m)))
        };
        if c.mode == RebuildTemplatesModeArg::LatestRefresh {
            for t in targets {
                if let WaitTarget::Autoscale(_, _, r, v, m) = t
                    && !has_p(r.release_id, *v, *m)
                {
                    sibs.check(&pools, r, ((*v, *m), None, false))?;
                }
            }
        }
        if Instant::now() >= dl {
            let twin = targets.iter().any(|t| {
                matches!(t, WaitTarget::Autoscale(_, _, r, v, m)
                    if !has_p(r.release_id, *v, *m) && has_sibling_fc_digest(l.0, r))
            });
            let sfx = if twin {
                " (digest twin sibling exists)"
            } else {
                ""
            };
            let (dur, list) = (fmt_dur(tmo), pending.join(", "));
            let m =
                format!("timed out after {dur} waiting for replacement warm pools{sfx}: {list}");
            return Err(CliError::Unsupported(m));
        }
        c.sleep(POOL_POLL).await?;
    }
}
fn check_target(t: &WaitTarget, m: RebuildTemplatesModeArg, p: PoolRows<'_>) -> Option<String> {
    let slots = |f: &dyn Fn(&WarmPoolConfigResponse) -> bool| {
        p.iter()
            .find(|x| x.enabled && f(x))
            .map_or(0, |x| x.ready_slots)
    };
    let (label, min, ready, detail) = match t {
        WaitTarget::Pool(l, min, id) => (l, *min, slots(&|x| x.id == *id), id.to_string()),
        WaitTarget::Autoscale(l, min, rel, v, mb)
            if m == RebuildTemplatesModeArg::LatestRefresh =>
        {
            let r = slots(&|x| pool_matches_unencrypted(x, (rel.release_id, *v, *mb)));
            (l, *min, r, format!("autoscaler {}", rel.release_id))
        }
        WaitTarget::Autoscale(..) => return None,
    };
    (ready < min).then(|| format!("{label} ({detail}: {ready}/{min})"))
}
