//! Custom manual `disk_io` seeding, warm-pool staging, and readiness polling.
use super::*;
use crate::admin_client::WarmPoolConfigOwner::*;
use jiff::Timestamp;
type RebuiltMap = BTreeMap<String, RebuiltTemplateRelease>;
type Shape = (String, u32, u32);
type PoolRef<'a> = &'a WarmPoolConfigResponse;
type ManualsMap<'a> = BTreeMap<Shape, Vec<PoolRef<'a>>>;
type SibCheck = ((u32, u32), Option<Timestamp>, bool);
type LiveRPP<'a> = (RelRows<'a>, PoolRows<'a>, PolRows<'a>);
type LiveRP<'a> = (RelRows<'a>, PoolRows<'a>);
type BarMap = BTreeMap<Shape, Option<String>>;
type PlanOut = (
    Vec<(String, Value, SavedWarmPoolPolicy)>,
    BarMap,
    BTreeMap<String, SeededDiskIo>,
);
const TWIN_SFX: &str = " (digest twin sibling exists)";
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) seeded: Option<SeededDiskIo>,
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
            chk!(!multi, bad_arg!("disk_io {t}@{v}x{mb} omits selector"));
            return Ok(Some((self.ops, self.bw)));
        }
        let sh = ContentHash::from_str(&src.content_hash).ok();
        let m_id =
            pid.is_none_or(|i| i == src.id) && rid.is_none_or(|i| i == src.template_release_id);
        Ok((m_id && ch.is_none_or(|h| sh == Some(h))).then_some((self.ops, self.bw)))
    }
}
type PolIo<'a> = (PolRows<'a>, &'a [CustomManualDiskIoEntry]);
type SeedCaps<'a> = ((u64, u64), &'a BTreeMap<String, u32>, Instant);
pub(super) type SeedEnv<'a> = (LiveRPP<'a>, PolIo<'a>, SeedCaps<'a>);
type UpShape<'a> = ((u32, u32, Option<u32>), (u32, u32, u32), &'a str);
fn pool_upsert_json(r: &RebuiltTemplateRelease, (sh, sl, ns): UpShape<'_>) -> Value {
    let (rf, ns_v) = (sl.1.max(1), (!ns.is_empty()).then_some(ns));
    let j = json!({ "template_name": r.template_name, "template_release_id": r.release_id, "vcpu": sh.0, "memory_mib": sh.1, "reset_disk_to_template_default": sh.2.is_none(), "target_ready_slots": sl.0, "refill_per_tick": rf, "max_warming_slots": sl.2.max(rf), "namespace": ns_v, "enabled": true, "encryptable": false, "disk_mib": sh.2 });
    prune_null(j)
}
pub(super) fn check_no_encryptable_manual(pools: PoolRows<'_>, tpls: &BTreeSet<String>) -> Res<()> {
    let bad = |p: &&WarmPoolConfigResponse| {
        p.enabled && p.managed_by == Manual && p.encryptable && tpls.contains(&p.template_name)
    };
    pools.iter().find(bad).map_or(Ok(()), |p| {
        unsup!("encryptable manual warm pool {} cannot be staged", p.id)
    })
}
fn pool_rel_key(rel_id: Uuid, v: u32, m: u32) -> String {
    format!("{rel_id}:{v}:{m}")
}
fn is_pinned_auto(st: &UpgradeState, p: &WarmPoolConfigResponse) -> bool {
    let k = pool_rel_key(p.template_release_id, p.vcpu, p.memory_mib);
    let rb = &st.rebuild;
    rb.pinned_autoscale_manual_pool_ids.contains(&p.id) || rb.pinned_autoscale_shapes.contains(&k)
}
#[derive(Clone, Debug)]
pub(super) enum WaitTarget {
    Pool(String, u32, Uuid, Option<u32>),
    Autoscale(String, u32, RebuiltTemplateRelease, u32, u32),
}
#[derive(Clone)]
enum StageExec {
    Upsert(Value, Option<u32>, Option<(Uuid, Option<Uuid>)>),
    Retire(Uuid),
    WaitAutoscale(RebuiltTemplateRelease),
    Noop,
}
pub(super) fn load_custom_disk_io_file(p: &Path) -> Res<Vec<CustomManualDiskIoEntry>> {
    let d = p.display();
    let s = std::fs::read_to_string(p).map_err(|e| CliError::Argument(format!("read {d}: {e}")))?;
    serde_json::from_str(&s).map_err(|e| CliError::Argument(format!("invalid {d}: {e}")))
}
struct SibTracker(BTreeMap<(Uuid, u32, u32), (Option<String>, u8)>);
impl SibTracker {
    fn new(base: PoolRows<'_>) -> Self {
        let mut m = BTreeMap::new();
        for p in base {
            if p.managed_by == Autoscaler && !p.encryptable {
                let v = (Some(p.updated_at.clone()), 0);
                m.insert((p.id, p.vcpu, p.memory_mib), v);
            }
        }
        Self(m)
    }
    fn check(&mut self, pools: PoolRows<'_>, r: &RebuiltTemplateRelease, a: SibCheck) -> Res<()> {
        let (sh, min_ts, fresh) = a;
        for p in pools {
            let auto = p.enabled && p.managed_by == Autoscaler && !p.encryptable;
            let same = p.template_name == r.template_name && (p.vcpu, p.memory_mib) == sh;
            let ch_ok = p.content_hash.parse().ok() == Some(r.content_hash);
            if !(auto && same && p.template_release_id != r.release_id && ch_ok) {
                continue;
            }
            let (k, d) = ((p.id, sh.0, sh.1), (None, u8::from(fresh)));
            let e = self.0.entry(k).or_insert(d);
            if e.0.as_deref() != Some(p.updated_at.as_str()) {
                *e = (Some(p.updated_at.clone()), e.1.saturating_add(1));
            }
            let ok = min_ts.is_none_or(|t| p.updated_at.parse::<Timestamp>().is_ok_and(|u| u >= t));
            if ok && e.1 >= 2 {
                let (tpl, h) = (&r.template_name, r.content_hash);
                let (sid, id) = (p.template_release_id, r.release_id);
                return unsup!("{tpl}@{h} digest twin resolved to {sid}; cannot target {id}");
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
        let op = s.disk_io_max_operations_per_sec;
        (s.enabled, op, s.disk_io_max_bandwidth_mib_per_sec)
    };
    let s = &pol.spec;
    let is_m = |p: &&WireWarmPoolPolicy| {
        p.matches_fc(s.template_name.as_str(), s.vcpu, s.memory_mib) && io(&p.spec) == io(s)
    };
    init.iter().find(is_m).unwrap_or(pol).updated_at.clone()
}
type SeedIn<'a> = (&'a SeedEnv<'a>, &'a RebuiltMap);
type SeedOut = Res<Vec<String>>;
pub(super) async fn apply_seeds(c: Ctx<'_>, s: &mut UpgradeState, a: SeedIn<'_>) -> SeedOut {
    let (ctx, st, (env, rmap)) = (c, s, a);
    let ((rels, pools, pols), (init_pols, _), (_, _, dl)) = *env;
    let (planned, mut existing_barriers, pending_seeded) = plan_seeds(st, env, rmap)?;
    if ctx.args.mode == RebuildTemplatesModeArg::GuestKernel {
        let manuals = manuals_by_shape(pools, st, rmap);
        for pol in pols.iter().filter(|p| p.spec.enabled && p.runtime == "fc") {
            let s = &pol.spec;
            let sh = (s.template_name.to_string(), s.vcpu, s.memory_mib);
            let io = s
                .disk_io_max_operations_per_sec
                .or(s.disk_io_max_bandwidth_mib_per_sec);
            if io.is_some()
                && !manuals.contains_key(&sh)
                && let Some(r) = rmap.get(&sh.0)
            {
                let hit = pools
                    .iter()
                    .find(|p| pool_matches_unencrypted(p, (r.release_id, sh.1, sh.2)));
                if hit.map_or(0, |p| p.target_ready_slots) > 0 || s.min_ready_slots > 0 {
                    existing_barriers.insert(sh, Some(disk_io_ts(pol, init_pols)));
                }
            }
        }
    }
    let is_owned_man = |st: &UpgradeState, k| {
        pools.iter().any(|p| {
            let own = st.rebuild.patched_pool_ids.contains(&p.id) || is_pinned_auto(st, p);
            p.managed_by == Manual && own && pool_matches_unencrypted(p, k)
        })
    };
    let find_man = |k| {
        let is_m =
            |p: &&WarmPoolConfigResponse| p.managed_by == Manual && pool_matches_unencrypted(p, k);
        pools.iter().find(is_m)
    };
    existing_barriers.retain(|(t, v, m), _| {
        rmap.get(t)
            .is_none_or(|r| !is_owned_man(st, (r.release_id, *v, *m)))
    });
    if ctx.args.dry_run {
        for (tpl, v, m) in existing_barriers.keys() {
            if let Some(p) = rmap.get(tpl).and_then(|r| find_man((r.release_id, *v, *m))) {
                return unsup!("manual pool {} blocks disk_io seed for {tpl}@{v}x{m}", p.id);
            }
        }
        return Ok(planned.into_iter().map(|(k, _, _)| k).collect());
    }
    let mut seeded_keys = Vec::new();
    for (key, enable_put, restore) in planned {
        ctx.check_interrupted()?;
        ctx.stash_policy(st, key.clone(), restore)?;
        let up: WireWarmPoolPolicy = ctx.put(POL_P, &enable_put).await?;
        let revs = &mut st.rebuild.policy_written_revisions;
        revs.insert(key.clone(), up.updated_at.clone());
        let ts = up.updated_at.parse().unwrap_or_else(|_| Timestamp::now());
        let sd = pending_seeded.get(&key).copied();
        set_bar(st, (key.clone(), Some(ts.to_string()), sd), true);
        ctx.save_state(st)?;
        seeded_keys.push(key);
    }
    for ((tpl, vcpu, mem), min_ts) in existing_barriers {
        let k = policy_shape_key(&tpl, vcpu, mem);
        let sd = pending_seeded.get(&k).copied();
        if set_bar(st, (k, min_ts, sd), false) {
            ctx.save_state(st)?;
        }
    }
    let pre_len = st.rebuild.seed_barriers.len();
    let mut bars = std::mem::take(&mut st.rebuild.seed_barriers);
    bars.retain(|b| {
        let Some((r, (v, m))) = bar_rel(&b.shape, rmap) else {
            return true;
        };
        let is_e = |p: &WireWarmPoolPolicy| {
            p.spec.enabled && p.runtime == "fc" && p.shape_key() == b.shape
        };
        !is_owned_man(st, (r.release_id, v, m)) && (b.seeded.is_some() || pols.iter().any(is_e))
    });
    st.rebuild.seed_barriers = bars;
    if st.rebuild.seed_barriers.len() != pre_len {
        ctx.save_state(st)?;
    }
    for b in &st.rebuild.seed_barriers {
        if let Some(p) =
            bar_rel(&b.shape, rmap).and_then(|(r, (v, m))| find_man((r.release_id, v, m)))
        {
            return unsup!("manual pool {} blocks disk_io seed for {}", p.id, b.shape);
        }
    }
    if !st.rebuild.seed_barriers.is_empty() {
        let is_tw = |b: &SeedBarrier| {
            bar_rel(&b.shape, rmap).is_some_and(|(r, _)| has_sibling_fc_digest(rels, r))
        };
        let (bars, tw) = (
            &st.rebuild.seed_barriers,
            st.rebuild.seed_barriers.iter().any(is_tw),
        );
        let sfx = if tw { TWIN_SFX } else { "" };
        let tmo = || format!("timed out waiting for autoscaler disk_io seed{sfx}");
        let mut sibs = SibTracker::new(pools);
        if !seeded_keys.is_empty() || bars.iter().any(|b| b.seeded.is_some()) {
            ctx.sleep(SEED_BARRIER_WAIT.min(rem_dl(dl, tmo)?)).await?;
        }
        loop {
            ctx.check_interrupted()?;
            let lp: Vec<WarmPoolConfigResponse> = ctx.get_dl("/warm-pools", (dl, &tmo)).await?;
            let _ = rem_dl(dl, tmo)?;
            let ready = |b: &SeedBarrier| barrier_ready(b, &lp, rmap);
            if st.rebuild.seed_barriers.iter().all(ready) {
                let mut sds = pending_seeded;
                for b in &st.rebuild.seed_barriers {
                    b.seeded.map(|sd| sds.insert(b.shape.clone(), sd));
                }
                st.rebuild.seeded_disk_io_shapes.extend(sds);
                st.rebuild.seed_barriers.clear();
                ctx.save_state(st)?;
                break;
            }
            for b in st.rebuild.seed_barriers.iter().filter(|b| !ready(b)) {
                if let Some((r, sh)) = bar_rel(&b.shape, rmap) {
                    let min_ts = b.min_updated_at.as_deref().and_then(|s| s.parse().ok());
                    let fr = b.seeded.is_some() || seeded_keys.contains(&b.shape);
                    sibs.check(&lp, r, (sh, min_ts, fr))?;
                }
            }
            let w = POOL_POLL.min(SEED_BARRIER_WAIT).min(rem_dl(dl, tmo)?);
            ctx.sleep(w).await?;
        }
    }
    Ok(seeded_keys)
}
fn bar_rel<'a>(s: &str, rmap: &'a RebuiltMap) -> Option<(&'a RebuiltTemplateRelease, (u32, u32))> {
    let (t, v, m) = parse_shape(s)?;
    Some((rmap.get(t)?, (v, m)))
}
type BarSpec = (String, Option<String>, Option<SeededDiskIo>);
fn set_bar(st: &mut UpgradeState, b: BarSpec, r: bool) -> bool {
    let has = st.rebuild.seed_barriers.iter().any(|x| x.shape == b.0);
    chk!(r || !has, false);
    st.rebuild.seed_barriers.retain(|x| x.shape != b.0);
    let j = json!({ "shape": b.0, "min_updated_at": b.1, "seeded": b.2 });
    let sb = serde_json::from_value(j).expect("sb");
    st.rebuild.seed_barriers.push(sb);
    true
}
fn barrier_ready(b: &SeedBarrier, live: PoolRows<'_>, rmap: &RebuiltMap) -> bool {
    let Some((rebuilt, (v, m))) = bar_rel(&b.shape, rmap) else {
        return true;
    };
    let min_ts = b.min_updated_at.as_deref().and_then(|s| s.parse().ok());
    let ok = |p: &WarmPoolConfigResponse| {
        let u_ts = p.updated_at.parse::<Timestamp>();
        let ts_ok = min_ts.is_none_or(|ts| u_ts.is_ok_and(|t| t >= ts));
        let is_auto = p.enabled && p.managed_by == Autoscaler;
        is_auto && pool_matches_unencrypted(p, (rebuilt.release_id, v, m)) && ts_ok
    };
    live.iter().any(ok)
}
fn plan_seeds(st: &UpgradeState, env: &SeedEnv<'_>, rmap: &RebuiltMap) -> Res<PlanOut> {
    let ((rels, pools, pols), (init_pols, custom_io), ((max_iops, max_bw), floors, _)) = *env;
    chk!(!custom_io.is_empty(), Ok(Default::default()));
    let (def_iops, def_bw) = default_disk_io();
    let manuals_map = manuals_by_shape(pools, st, rmap);
    let mut grouped: BTreeMap<Shape, Vec<&CustomManualDiskIoEntry>> = BTreeMap::new();
    for row in custom_io {
        let k = (row.template_name.clone(), row.vcpu, row.memory_mib);
        grouped.entry(k).or_default().push(row);
    }
    let (mut planned, mut ex_bars, mut pend_seed) = (Vec::new(), BTreeMap::new(), BTreeMap::new());
    for ((tpl, vcpu, mem), rows) in grouped {
        let Some(rb) = rmap.get(&tpl) else { continue };
        let tpl_name = TemplateName::parse(&tpl).map_err(|e| CliError::Argument(e.to_string()))?;
        for r in &rows {
            let (o, b) = (r.ops, r.bw);
            let ok = o > 0 && b > 0 && o <= max_iops && b <= max_bw;
            chk!(ok, bad_arg!("disk_io {tpl}@{vcpu}x{mem} ({o}/{b})"));
        }
        let prior_hash = prior_latest_for(st, &tpl).map(|s| s.content_hash);
        let m_opt = manuals_map.get(&(tpl.clone(), vcpu, mem));
        let picked = m_opt.and_then(|m| Some((pick_manual(m, prior_hash)?, m.len() > 1)));
        let Some((src, multi)) = picked else { continue };
        let mut matched = BTreeSet::new();
        for r in &rows {
            matched.extend(r.match_limits(src, multi)?);
        }
        let pid = src.id;
        let Some(&(ops, bw)) = matched.iter().next() else {
            return bad_arg!("disk_io selector missed pool {pid} ({tpl}@{vcpu}x{mem})");
        };
        let one = matched.len() == 1;
        chk!(one, bad_arg!("conflicting disk_io {tpl}@{vcpu}x{mem}"));
        let key = policy_shape_key(&tpl, vcpu, mem);
        let dj_s =
            json!({ "release_id": rb.release_id, "max_iops": ops, "max_bw_mib_per_sec": bw });
        let dec = |e: serde_json::Error| CliError::Decode(e.to_string());
        let desired: SeededDiskIo = serde_json::from_value(dj_s).map_err(dec)?;
        let is_man_repl = |p: &PoolRef<'_>| {
            p.managed_by == Manual && pool_matches_unencrypted(p, (rb.release_id, vcpu, mem))
        };
        if let Some(repl) = pools.iter().find(is_man_repl) {
            let sd_ok = st.rebuild.seeded_disk_io_shapes.get(&key) == Some(&desired);
            chk!(sd_ok, unsup!("pool {} lacks disk_io ({ops}/{bw})", repl.id));
            continue;
        }
        pend_seed.insert(key.clone(), desired);
        let existing = pols.iter().find(|p| p.matches_fc(&tpl, vcpu, mem));
        check_pol_rev(st, &key, existing.map(|p| p.updated_at.as_str()))?;
        let same_io = |ex: &&WireWarmPoolPolicy| {
            let cur_o = ex.spec.disk_io_max_operations_per_sec.unwrap_or(def_iops);
            let cur_b = ex.spec.disk_io_max_bandwidth_mib_per_sec.unwrap_or(def_bw);
            ex.spec.enabled && (cur_o, cur_b) == (ops, bw)
        };
        if let Some(ex) = existing.filter(same_io) {
            ex_bars.insert((tpl, vcpu, mem), Some(disk_io_ts(ex, init_pols)));
            continue;
        }
        let ex_en = existing.filter(|p| p.spec.enabled);
        let ex_min = ex_en.map_or(0, |p| p.spec.min_ready_slots);
        let seed_min = src.target_ready_slots.max(ex_min);
        let seed_max = seed_min.max(ex_en.map_or(0, |p| p.spec.max_ready_slots));
        let refill = src.refill_per_tick.max(1);
        let req_ret = retention_floor(rels, &tpl, (prior_hash, Some(rb.content_hash)));
        let pol_ret = ex_en.map_or(0, |p| p.spec.retain_releases.saturating_add(1).max(2));
        let fl = floors.get(&key).copied().unwrap_or(0);
        let ret = req_ret.max(pol_ret).max(fl);
        let dj = json!({ "template_name": tpl_name, "vcpu": vcpu, "memory_mib": mem, "min_ready_slots": 0, "max_ready_slots": 0, "refill_per_tick": 1, "max_warming_slots": 1, "retain_releases": 1, "enabled": false });
        let dis: SavedWarmPoolPolicy = serde_json::from_value(dj).map_err(dec)?;
        let sj = json!({ "template_name": dis.template_name, "vcpu": vcpu, "memory_mib": mem, "disk_mib": src.disk_mib, "min_ready_slots": seed_min, "max_ready_slots": seed_max, "refill_per_tick": refill, "max_warming_slots": src.max_warming_slots.max(refill), "retain_releases": ret, "disk_io_max_operations_per_sec": ops, "disk_io_max_bandwidth_mib_per_sec": bw, "enabled": true });
        let seed: SavedWarmPoolPolicy = serde_json::from_value(sj).map_err(dec)?;
        let r_opt = st.rebuild.temp_policy_restores.get(&key);
        let rest = r_opt
            .or_else(|| existing.map(|p| &p.spec))
            .cloned()
            .unwrap_or(dis);
        planned.push((key, seed.to_restore_request(), rest));
    }
    Ok((planned, ex_bars, pend_seed))
}
fn manuals_by_shape<'a>(p: PoolRows<'a>, st: &UpgradeState, r: &RebuiltMap) -> ManualsMap<'a> {
    let mut map: ManualsMap<'a> = BTreeMap::new();
    for x in p {
        let ok = x.managed_by == Manual && x.enabled && !x.encryptable;
        if ok && !is_pinned_auto(st, x) && r.contains_key(&x.template_name) {
            let k = (x.template_name.clone(), x.vcpu, x.memory_mib);
            map.entry(k).or_default().push(x);
        }
    }
    for ((tpl, v, m), vec) in &mut map {
        if let Some(rel) = r.get(tpl) {
            let sd = st
                .rebuild
                .seeded_disk_io_shapes
                .get(&policy_shape_key(tpl, *v, *m));
            let s_ok = sd.is_some_and(|d| d.release_id == rel.release_id);
            let is_p = |x: &&WarmPoolConfigResponse| {
                x.template_release_id == rel.release_id
                    && (st.rebuild.patched_pool_ids.contains(&x.id) || s_ok)
            };
            if vec.iter().any(|x| !is_p(x)) {
                vec.retain(|x| !is_p(x));
            }
        }
    }
    map
}
fn pick_manual<'a>(cands: &[PoolRef<'a>], prior: Option<ContentHash>) -> Option<PoolRef<'a>> {
    let key = |p: &PoolRef<'a>| {
        let m = prior.is_some() && p.content_hash.parse().ok() == prior;
        let ts = p.created_at.parse::<Timestamp>().unwrap_or(Timestamp::MIN);
        (m, ts, p.id)
    };
    cands.iter().copied().max_by_key(key)
}
type StageIn<'a> = (LiveRPP<'a>, &'a RebuiltMap);
type StageOut = (Vec<Value>, Vec<WaitTarget>);
pub(super) async fn stage_pools(c: Ctx<'_>, s: &mut UpgradeState, a: StageIn<'_>) -> Res<StageOut> {
    let (ctx, ((rels, pools, pols), rmap)) = (c, a);
    check_no_encryptable_manual(pools, ctx.target_templates)?;
    if !ctx.args.dry_run {
        for p in pools.iter().filter(|p| p.managed_by == Autoscaler) {
            let k = pool_rel_key(p.template_release_id, p.vcpu, p.memory_mib);
            s.rebuild.pinned_autoscale_manual_pool_ids.remove(&p.id);
            s.rebuild.pinned_autoscale_shapes.remove(&k);
        }
    }
    let manuals_map = manuals_by_shape(pools, s, rmap);
    let mut stages = Vec::new();
    for ((tpl, vcpu, mem), candidates) in &manuals_map {
        let prior = prior_latest_for(s, tpl).map(|x| x.content_hash);
        if let (Some(rebuilt), Some(src)) = (rmap.get(tpl), pick_manual(candidates, prior)) {
            let is_c = |p: &&WireWarmPoolPolicy| p.spec.enabled && p.matches_fc(tpl, *vcpu, *mem);
            let pol_m = pols.iter().find(is_c).map_or(0, |p| p.spec.min_ready_slots);
            let target = src.target_ready_slots.max(pol_m);
            let sl = (target, src.refill_per_tick, src.max_warming_slots);
            let up = pool_upsert_json(rebuilt, ((*vcpu, *mem, src.disk_mib), sl, &src.namespace));
            let sh = (tpl.as_str(), *vcpu, *mem, target);
            let ex = StageExec::Upsert(up, src.disk_mib, None);
            stages.push((PoolStageAction::CloneManual, sh, ex));
        }
    }
    for pol in pols.iter().filter(|p| p.spec.enabled && p.runtime == "fc") {
        let (sp, n) = (&pol.spec, pol.spec.template_name.as_str());
        let sh_k = (n.to_string(), sp.vcpu, sp.memory_mib);
        if !manuals_map.contains_key(&sh_k)
            && let Some(r) = rmap.get(n)
            && let Some((act, t, ex)) = stage_auto(ctx, s, (sp, r), (rels, pools))?
        {
            stages.push((act, (n, sp.vcpu, sp.memory_mib, t), ex));
        }
    }
    let (mut actions, mut wait_targets) = (Vec::new(), Vec::new());
    for (action, (tpl, vcpu, mem, target), exec) in stages {
        let (label, mut pool_id) = (format!("{tpl}@{vcpu}x{mem}"), None);
        if !ctx.args.dry_run {
            ctx.check_interrupted()?;
            match &exec {
                StageExec::Upsert(req, disk_mib, pre_pin) => {
                    let rb = &mut s.rebuild;
                    if let Some((rid, ex_id)) = pre_pin {
                        rb.pinned_autoscale_shapes
                            .insert(pool_rel_key(*rid, vcpu, mem));
                        rb.pinned_autoscale_manual_pool_ids.extend(ex_id);
                        ctx.save_state(s)?;
                    }
                    let c: WarmPoolConfigResponse = ctx.put("/warm-pools", req).await?;
                    pool_id = Some(c.id);
                    s.rebuild.patched_pool_ids.insert(c.id);
                    let pin = action != PoolStageAction::CloneManual;
                    let pids = &mut s.rebuild.pinned_autoscale_manual_pool_ids;
                    pin.then(|| pids.insert(c.id));
                    ctx.save_state(s)?;
                    let wt = || WaitTarget::Pool(label, target, c.id, *disk_mib);
                    (target > 0).then(|| wait_targets.push(wt()));
                }
                StageExec::Retire(id) => {
                    ctx.admin_retire_pool(*id).await?;
                    pool_id = Some(*id);
                    s.rebuild.pinned_autoscale_manual_pool_ids.insert(*id);
                    ctx.save_state(s)?;
                }
                StageExec::WaitAutoscale(r) if target > 0 => {
                    wait_targets.push(WaitTarget::Autoscale(label, target, r.clone(), vcpu, mem));
                }
                StageExec::WaitAutoscale(_) | StageExec::Noop => {}
            }
        }
        let item = json!({ "action": action, "template_name": tpl, "vcpu": vcpu, "memory_mib": mem, "target_ready_slots": target, "pool_id": pool_id });
        actions.push(prune_null(item));
    }
    Ok((actions, wait_targets))
}
type AutoPol<'a> = (&'a SavedWarmPoolPolicy, &'a RebuiltTemplateRelease);
type AutoOut = Res<Option<(PoolStageAction, u32, StageExec)>>;
fn stage_auto(ctx: Ctx<'_>, st: &UpgradeState, sr: AutoPol<'_>, lp: LiveRP<'_>) -> AutoOut {
    use PoolStageAction::*;
    let ((s, r), (rels, pools)) = (sr, lp);
    let k = (r.release_id, s.vcpu, s.memory_mib);
    let ex = pools.iter().find(|p| pool_matches_unencrypted(p, k));
    let mk = |act, tgt| {
        let sl = (tgt, s.refill_per_tick, s.max_warming_slots);
        let ns = ex.map_or("", |p| p.namespace.as_str());
        let up = pool_upsert_json(r, ((s.vcpu, s.memory_mib, s.disk_mib), sl, ns));
        let ex_u = StageExec::Upsert(up, s.disk_mib, Some((r.release_id, ex.map(|p| p.id))));
        Some((act, tgt, ex_u))
    };
    match ctx.args.mode {
        RebuildTemplatesModeArg::GuestKernel => {
            let ex_t = ex.map_or(0, |p| p.target_ready_slots);
            let tgt = ex_t.max(s.min_ready_slots);
            Ok((tgt > 0).then(|| mk(PinAutoscaleManual, tgt)).flatten())
        }
        RebuildTemplatesModeArg::LatestRefresh => {
            let is_f =
                |p: &PoolRef<'_>| p.managed_by == Manual && (is_pinned_auto(st, p) || !p.enabled);
            if let Some(row) = ex.filter(is_f) {
                let uf = || mk(UnfenceAutoscaleManual, s.min_ready_slots);
                chk!(s.min_ready_slots == 0, Ok(uf()));
                let r_op = StageExec::Retire(row.id);
                let op = if row.enabled { r_op } else { StageExec::Noop };
                return Ok(Some((KeepZeroMinFencedDisabled, 0, op)));
            }
            chk!(s.min_ready_slots > 0, Ok(None));
            let is_auto = |p: &WarmPoolConfigResponse| p.enabled && p.managed_by == Autoscaler;
            let bad_tw = !ex.is_some_and(is_auto) && has_sibling_fc_digest(rels, r);
            if bad_tw && ctx.default_env != Some(ctx.args.environment) {
                let (n, v, m) = (&r.template_name, s.vcpu, s.memory_mib);
                return unsup!("latest-refresh twin {n} ({v}x{m})");
            }
            let w = StageExec::WaitAutoscale(r.clone());
            Ok(Some((AwaitAutoscaler, s.min_ready_slots, w)))
        }
    }
}
type WaitIn<'a> = (LiveRP<'a>, &'a [WaitTarget], (Duration, Instant));
pub(super) async fn wait_pools(c: Ctx<'_>, (l, tgts, wd): WaitIn<'_>) -> Res<()> {
    chk!(!tgts.is_empty(), Ok(()));
    let (mut sibs, (_, dl), dur) = (SibTracker::new(l.1), wd, fmt_dur(wd.0));
    let (mut last_p, mut last_t) = (Vec::<String>::new(), false);
    let fmt_w = |tw: bool, ps: &[String]| {
        let (sfx, j) = (if tw { TWIN_SFX } else { "" }, ps.join(", "));
        let list = if j.is_empty() { "warm pools" } else { &j };
        format!("timed out after {dur} waiting for replacement warm pools{sfx}: {list}")
    };
    loop {
        c.check_interrupted()?;
        let get_msg = || fmt_w(last_t, &last_p);
        let pools: Vec<WarmPoolConfigResponse> = c.get_dl("/warm-pools", (dl, &get_msg)).await?;
        let ok_p = |p: &WarmPoolConfigResponse, k| p.enabled && pool_matches_unencrypted(p, k);
        let has_p = |i, v, m| pools.iter().any(|p| ok_p(p, (i, v, m)));
        let ct = |t: &WaitTarget| check_target(t, c.args.mode, &pools);
        last_p = tgts.iter().filter_map(ct).collect();
        let is_tw = |t: &WaitTarget| matches!(t, WaitTarget::Autoscale(_, _, r, v, m) if !has_p(r.release_id, *v, *m) && has_sibling_fc_digest(l.0, r));
        last_t = tgts.iter().any(is_tw);
        let rem = rem_dl(dl, || fmt_w(last_t, &last_p))?;
        chk!(!last_p.is_empty(), Ok(()));
        if c.args.mode == RebuildTemplatesModeArg::LatestRefresh {
            for t in tgts {
                if let WaitTarget::Autoscale(_, _, r, v, m) = t
                    && !has_p(r.release_id, *v, *m)
                {
                    sibs.check(&pools, r, ((*v, *m), None, false))?;
                }
            }
        }
        c.sleep(POOL_POLL.min(rem)).await?;
    }
}
fn check_target(t: &WaitTarget, m: RebuildTemplatesModeArg, p: PoolRows<'_>) -> Option<String> {
    let slots = |f: &dyn Fn(&WarmPoolConfigResponse) -> bool| {
        let hit = p.iter().find(|x| x.enabled && f(x));
        hit.map_or(0, |x| x.ready_slots)
    };
    let is_lr = m == RebuildTemplatesModeArg::LatestRefresh;
    let (label, min, ready, detail) = match t {
        WaitTarget::Pool(l, min, id, ed) => {
            let r = slots(&|x| x.id == *id && (ed.is_none() || x.disk_mib == *ed));
            (l, *min, r, id.to_string())
        }
        WaitTarget::Autoscale(l, min, rel, v, mb) if is_lr => {
            let r = slots(&|x| pool_matches_unencrypted(x, (rel.release_id, *v, *mb)));
            (l, *min, r, format!("autoscaler {}", rel.release_id))
        }
        WaitTarget::Autoscale(..) => return None,
    };
    (ready < min).then(|| format!("{label} ({detail}: {ready}/{min})"))
}
