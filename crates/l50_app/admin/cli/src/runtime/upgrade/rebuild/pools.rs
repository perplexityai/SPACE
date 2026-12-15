//! Custom manual `disk_io` seeding, warm-pool staging, and readiness polling.
use super::*;
use crate::admin_client::WarmPoolConfigOwner::*;
use jiff::Timestamp;
type RebuiltMap = BTreeMap<String, RebuiltTemplateRelease>;
type Shape = (String, u32, u32);
type ManualsMap<'a> = BTreeMap<Shape, Vec<&'a PoolCfg>>;
type SibCheck = ((u32, u32), Option<Timestamp>, bool);
type LiveRPP<'a> = (RelRows<'a>, PoolRows<'a>, PolRows<'a>);
type LiveRP<'a> = (RelRows<'a>, PoolRows<'a>);
type BarMap = BTreeMap<Shape, Option<String>>;
type PlanItem = (String, SavedWarmPoolPolicy, SavedWarmPoolPolicy);
type PlanOut = (Vec<PlanItem>, BarMap, BTreeMap<String, SeededDiskIo>);
const TWIN_SFX: &str = " (digest twin sibling exists)";
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(in crate::runtime::upgrade) struct SeedBarrier {
    pub(super) shape: String,
    pub(super) min_updated_at: Option<String>,
    pub(super) seeded: Option<SeededDiskIo>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::runtime::upgrade) struct SeededDiskIo {
    pub(super) release_id: Uuid,
    pub(super) max_iops: u64,
    pub(super) max_bw_mib_per_sec: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) pool_id: Option<Uuid>,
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
    pub(super) disk_io_max_operations_per_sec: u64,
    pub(super) disk_io_max_bandwidth_mib_per_sec: u64,
}
impl CustomManualDiskIoEntry {
    fn match_limits(&self, src: &PoolCfg, multi: bool) -> Res<Option<(u64, u64)>> {
        let o = self.disk_io_max_operations_per_sec;
        let io = (o, self.disk_io_max_bandwidth_mib_per_sec);
        let (pid, rid, ch) = (self.pool_id, self.template_release_id, self.content_hash);
        if pid.is_none() && rid.is_none() && ch.is_none() {
            let (t, v, mb) = (&self.template_name, self.vcpu, self.memory_mib);
            chk!(!multi, bad_arg!("disk_io {t}@{v}x{mb} omits selector"));
            return Ok(Some(io));
        }
        let sh = ContentHash::from_str(&src.content_hash).ok();
        let m1 = pid.is_none_or(|i| i == src.id) && ch.is_none_or(|h| sh == Some(h));
        Ok((m1 && rid.is_none_or(|i| i == src.template_release_id)).then_some(io))
    }
}
type PolIo<'a> = (PolRows<'a>, &'a [CustomManualDiskIoEntry]);
type SeedCaps<'a> = ((u64, u64), &'a BTreeMap<String, u32>, Instant);
pub(super) type SeedEnv<'a> = (LiveRPP<'a>, PolIo<'a>, SeedCaps<'a>);
type UpShape<'a> = ((u32, u32, Option<u32>), (u32, u32, u32), &'a str);
fn pool_upsert_json(r: &RebuiltTemplateRelease, (sh, sl, ns): UpShape<'_>) -> Value {
    let ns_v = (!ns.is_empty()).then_some(ns);
    let j = json!({ "template_name": r.template_name, "template_release_id": r.release_id, "vcpu": sh.0, "memory_mib": sh.1, "reset_disk_to_template_default": sh.2.is_none(), "target_ready_slots": sl.0, "refill_per_tick": sl.1, "max_warming_slots": sl.2, "namespace": ns_v, "enabled": true, "encryptable": false, "disk_mib": sh.2 });
    prune_null(j)
}
pub(super) fn check_no_encryptable_manual(pools: PoolRows<'_>, tpls: &BTreeSet<String>) -> Res<()> {
    let bad = |p: &&PoolCfg| {
        p.enabled && p.managed_by == Manual && p.encryptable && tpls.contains(&p.template_name)
    };
    let msg = |p: &PoolCfg| unsup!("encryptable manual warm pool {} cannot be staged", p.id);
    pools.iter().find(bad).map_or(Ok(()), msg)
}
pub(super) fn pend_req(v: &Value) -> (&Value, bool) {
    let fb = |r| (r, v["pin_autoscale"] != false);
    v.get("request").map_or((v, true), fb)
}
fn up_shape(r: &Value) -> (&str, u32, u32, Option<u32>) {
    let (tn, u) = (r["template_name"].as_str().unwrap_or(""), |k| {
        u32_f(r, k).unwrap_or(0)
    });
    (tn, u("vcpu"), u("memory_mib"), u32_f(r, "disk_mib"))
}
pub(super) fn check_pending_upserts(s: &UpgradeState, rmap: &RebuiltMap, dry: bool) -> Res<()> {
    for (k, raw) in &s.rebuild.pending_pool_upserts {
        let (tn, v, m, _) = up_shape(pend_req(raw).0);
        let ok = rmap.get(tn).is_some_and(|r| {
            (dry && r.release_id.is_nil()) || *k == format!("{}:{v}:{m}", r.release_id)
        });
        chk!(ok, unsup!("pending pool upsert {k} mismatches {tn}"));
    }
    Ok(())
}
fn is_pinned_auto(st: &UpgradeState, p: &PoolCfg) -> bool {
    let (ps, rb) = ((p.template_release_id, p.vcpu, p.memory_mib), &st.rebuild);
    let pk = format!("{}:{}:{}", ps.0, ps.1, ps.2);
    let pu = rb.pending_pool_upserts.get(&pk);
    let pd = rb.patched_pool_ids.contains(&p.id) && pu.is_some_and(|j| pend_req(j).1);
    let f = |x: &FencedPoolShape| {
        x.pool_id == Some(p.id) && (x.template_release_id, x.vcpu, x.memory_mib) == ps
    };
    let f_ok =
        !p.enabled && p.target_ready_slots == 0 && (st.fenced_pool_shapes.iter().any(f) || pd);
    rb.pinned_autoscale_manual_pool_ids.contains(&p.id) || f_ok
}
fn reconcile_pins(ctx: Ctx<'_>, st: &mut UpgradeState, pools: PoolRows<'_>) -> Res<()> {
    chk!(!ctx.args.dry_run, Ok(()));
    let rk = |p: &PoolCfg| format!("{}:{}:{}", p.template_release_id, p.vcpu, p.memory_mib);
    let mut dirty = false;
    for p in pools.iter().filter(|p| p.managed_by == Autoscaler) {
        dirty |= st.rebuild.pinned_autoscale_manual_pool_ids.remove(&p.id);
        dirty |= st.rebuild.pinned_autoscale_shapes.remove(&rk(p));
    }
    for k in st.rebuild.pinned_autoscale_shapes.clone() {
        let is_m = |p: &&PoolCfg| p.managed_by == Manual && !p.encryptable && rk(p) == k;
        if let Some(p) = pools.iter().find(is_m).filter(|p| !is_pinned_auto(st, p)) {
            return unsup!("ambiguous manual pool {} for {k}", p.id);
        }
        dirty |= st.rebuild.pinned_autoscale_shapes.remove(&k);
    }
    dirty.then(|| ctx.save_state(st)).transpose().map(|_| ())
}
pub(super) enum WaitTarget {
    Pool(String, u32, Uuid, Option<u32>),
    Autoscale(String, u32, RebuiltTemplateRelease, u32, u32, Option<u32>),
}
enum StageExec {
    Upsert(Value, Uuid, Option<u32>, bool),
    Retire(Uuid),
    WaitAutoscale(RebuiltTemplateRelease, Option<u32>),
}
pub(super) fn load_custom_disk_io_file(p: &Path) -> Res<Vec<CustomManualDiskIoEntry>> {
    let d = p.display();
    let s = std::fs::read_to_string(p).map_err(|e| CliError::Argument(format!("read {d}: {e}")))?;
    serde_json::from_str(&s).map_err(|e| CliError::Argument(format!("invalid {d}: {e}")))
}
struct SibTracker(BTreeMap<(Uuid, u32, u32), (Option<String>, u8)>);
impl SibTracker {
    fn new(base: PoolRows<'_>) -> Self {
        let ok = |p: &&PoolCfg| p.managed_by == Autoscaler && !p.encryptable;
        let k = |p: &PoolCfg| (p.id, p.vcpu, p.memory_mib);
        let kv = |p: &PoolCfg| (k(p), (Some(p.updated_at.clone()), 0));
        Self(base.iter().filter(ok).map(kv).collect())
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
fn disk_io_ts(pol: &WireWarmPoolPolicy, init: PolRows<'_>) -> String {
    let io = |s: &SavedWarmPoolPolicy| (s.enabled, s.disk_io);
    let s = &pol.spec;
    let is_m = |p: &&WireWarmPoolPolicy| {
        p.matches_fc(s.template_name.as_str(), s.vcpu, s.memory_mib) && io(&p.spec) == io(s)
    };
    init.iter().find(is_m).unwrap_or(pol).updated_at.clone()
}
type SeedIn<'a> = (&'a SeedEnv<'a>, &'a RebuiltMap);
type SeedOut = Res<Vec<String>>;
pub(super) async fn apply_seeds(c: Ctx<'_>, st: &mut UpgradeState, a: SeedIn<'_>) -> SeedOut {
    let (ctx, (env, rmap)) = (c, a);
    let ((rels, pools, pols), (init_pols, _), (_, _, dl)) = *env;
    reconcile_pins(ctx, st, pools)?;
    if !ctx.args.dry_run {
        let pks: Vec<_> = st.rebuild.pending_policy_specs.keys().cloned().collect();
        for k in pks {
            let is_k = |p: &&WireWarmPoolPolicy| p.runtime == "fc" && p.shape_key() == k;
            sync_pol_rev(ctx, st, (&k, pols.iter().find(is_k))).await?;
        }
    }
    for b in &st.rebuild.seed_barriers {
        if let (Some(sd), Some((r, _))) = (b.seeded, bar_rel(&b.shape, rmap)) {
            let (sh, id) = (&b.shape, sd.release_id);
            chk! { id == r.release_id, unsup!("pending disk_io seed for {sh} targets {id}") }
        }
    }
    let (planned, mut existing_barriers, ps) = plan_seeds(ctx, st, env, rmap)?;
    if ctx.args.mode == RebuildTemplatesModeArg::GuestKernel {
        let manuals = manuals_by_shape(pools, st, rmap);
        for pol in pols.iter().filter(|p| p.spec.enabled && p.runtime == "fc") {
            let s = &pol.spec;
            let sh = (s.template_name.to_string(), s.vcpu, s.memory_mib);
            let ok_s = s.disk_io.is_some() && !manuals.contains_key(&sh);
            if ok_s && let Some(r) = rmap.get(&sh.0) {
                let k = (r.release_id, sh.1, sh.2);
                let hit = pools.iter().find(|p| pool_matches_unencrypted(p, k));
                if hit.map_or(0, |p| p.target_ready_slots) > 0 || s.min_ready_slots > 0 {
                    existing_barriers.insert(sh, Some(disk_io_ts(pol, init_pols)));
                }
            }
        }
    }
    let is_m = |p: &&PoolCfg, k| p.managed_by == Manual && pool_matches_unencrypted(p, k);
    let find_man = |k| pools.iter().find(|p| is_m(p, k));
    let is_owned_man = |st: &UpgradeState, k| {
        let own =
            |p: &PoolCfg| st.rebuild.patched_pool_ids.contains(&p.id) || is_pinned_auto(st, p);
        pools.iter().any(|p| is_m(&p, k) && own(p))
    };
    let keep_b = |&(ref t, v, m): &Shape, _: &mut Option<String>| {
        rmap.get(t)
            .is_none_or(|x| !is_owned_man(st, (x.release_id, v, m)))
    };
    existing_barriers.retain(keep_b);
    if ctx.args.dry_run {
        for (tpl, v, m) in existing_barriers.keys() {
            if let Some(p) = rmap.get(tpl).and_then(|r| find_man((r.release_id, *v, *m))) {
                return unsup!("manual pool {} blocks disk_io seed for {tpl}@{v}x{m}", p.id);
            }
        }
        return Ok(planned.into_iter().map(|(k, _, _)| k).collect());
    }
    let sd_tmo = || "timed out seeding warm-pool disk_io policy".to_string();
    let mut seeded_keys = Vec::new();
    for (key, seed_sp, restore) in planned {
        let wp: PolWrite<'_> = (key.clone(), (restore, seed_sp), Some((dl, &sd_tmo)));
        let up = ctx.write_pol(st, wp).await?;
        let ts = up.updated_at.parse().unwrap_or_else(|_| Timestamp::now());
        let sd = ps.get(&key).copied();
        set_bar(st, (key.clone(), Some(ts.to_string()), sd), true);
        _ = (ctx.save_state(st)?, seeded_keys.push(key));
    }
    for ((tpl, vcpu, mem), min_ts) in existing_barriers {
        let k = format!("{tpl}:{vcpu}:{mem}");
        let add = set_bar(st, (k.clone(), min_ts, ps.get(&k).copied()), false);
        add.then(|| ctx.save_state(st)).transpose()?;
    }
    let pre_len = st.rebuild.seed_barriers.len();
    let mut bars = std::mem::take(&mut st.rebuild.seed_barriers);
    bars.retain(|b| {
        let is_e = |p: &WPol| p.spec.enabled && p.runtime == "fc" && p.shape_key() == b.shape;
        let ok =
            |(r, (v, m)): (&RebuiltTemplateRelease, _)| !is_owned_man(st, (r.release_id, v, m));
        bar_rel(&b.shape, rmap)
            .is_none_or(|x| ok(x) && (b.seeded.is_some() || pols.iter().any(is_e)))
    });
    st.rebuild.seed_barriers = bars;
    (st.rebuild.seed_barriers.len() != pre_len)
        .then(|| ctx.save_state(st))
        .transpose()?;
    for b in &st.rebuild.seed_barriers {
        let br = bar_rel(&b.shape, rmap);
        if let Some(p) = br.and_then(|(r, (v, m))| find_man((r.release_id, v, m))) {
            return unsup!("manual pool {} blocks disk_io seed for {}", p.id, b.shape);
        }
    }
    if !st.rebuild.seed_barriers.is_empty() {
        let is_tw = |b: &SeedBarrier| {
            bar_rel(&b.shape, rmap).is_some_and(|(r, _)| has_sibling_fc_digest(rels, r))
        };
        let bars = &st.rebuild.seed_barriers;
        let sfx = if bars.iter().any(is_tw) { TWIN_SFX } else { "" };
        let tmo = || format!("timed out waiting for autoscaler disk_io seed{sfx}");
        let mut sibs = SibTracker::new(pools);
        if !seeded_keys.is_empty() || bars.iter().any(|b| b.seeded.is_some()) {
            ctx.sleep(SEED_BARRIER_WAIT.min(rem_dl(dl, tmo)?)).await?;
        }
        loop {
            let lp: Vec<PoolCfg> = ctx.get_opt("/warm-pools", Some((dl, &tmo))).await?;
            let ready = |b: &SeedBarrier| barrier_ready(b, &lp, rmap);
            if st.rebuild.seed_barriers.iter().all(ready) {
                let mut sds = ps;
                let f = |b: &SeedBarrier| Some((b.shape.clone(), b.seeded?));
                sds.extend(st.rebuild.seed_barriers.iter().filter_map(f));
                for (sh, sd) in &mut sds {
                    if let Some((_, (v, m))) = bar_rel(sh, rmap) {
                        sd.pool_id = lp
                            .iter()
                            .find(|p| pool_matches_unencrypted(p, (sd.release_id, v, m)))
                            .map(|p| p.id);
                    }
                }
                st.rebuild.seeded_disk_io_shapes.extend(sds);
                _ = (st.rebuild.seed_barriers.clear(), ctx.save_state(st)?);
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
    let (t, rest) = s.split_once(':')?;
    let (v, m) = rest.split_once(':')?;
    Some((rmap.get(t)?, (v.parse().ok()?, m.parse().ok()?)))
}
type BarSpec = (String, Option<String>, Option<SeededDiskIo>);
fn set_bar(st: &mut UpgradeState, b: BarSpec, r: bool) -> bool {
    let sb = &mut st.rebuild.seed_barriers;
    chk!(r || !sb.iter().any(|x| x.shape == b.0), false);
    sb.retain(|x| x.shape != b.0);
    let j = json!({ "shape": b.0, "min_updated_at": b.1, "seeded": b.2 });
    (sb.push(serde_json::from_value(j).expect("sb")), true).1
}
fn barrier_ready(b: &SeedBarrier, live: PoolRows<'_>, rmap: &RebuiltMap) -> bool {
    bar_rel(&b.shape, rmap).is_none_or(|(rebuilt, (v, m))| {
        let min_ts = b.min_updated_at.as_deref().and_then(|s| s.parse().ok());
        live.iter().any(|p| {
            let u_ts = p.updated_at.parse::<Timestamp>();
            let ts_ok = min_ts.is_none_or(|ts| u_ts.is_ok_and(|t| t >= ts));
            let auto = p.enabled && p.managed_by == Autoscaler;
            auto && pool_matches_unencrypted(p, (rebuilt.release_id, v, m)) && ts_ok
        })
    })
}
fn plan_seeds(c: Ctx<'_>, st: &UpgradeState, env: &SeedEnv<'_>, rmap: &RebuiltMap) -> Res<PlanOut> {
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
            let o = r.disk_io_max_operations_per_sec;
            let b = r.disk_io_max_bandwidth_mib_per_sec;
            let ok = o > 0 && b > 0 && o <= max_iops && b <= max_bw;
            chk!(ok, bad_arg!("disk_io {tpl}@{vcpu}x{mem} ({o}/{b})"));
        }
        let m_opt = manuals_map.get(&(tpl.clone(), vcpu, mem));
        let prior = prior_latest_for(st, &tpl);
        let picked = m_opt.and_then(|m| Some((pick_manual(m, prior)?, m.len() > 1)));
        let Some((src, multi)) = picked else { continue };
        let raw_m: Res<Vec<_>> = rows.iter().map(|r| r.match_limits(src, multi)).collect();
        let matched: BTreeSet<_> = raw_m?.into_iter().flatten().collect();
        let pid = src.id;
        let Some(&(ops, bw)) = matched.iter().next() else {
            return bad_arg!("disk_io missed {pid} ({tpl}@{vcpu}x{mem})");
        };
        let one = matched.len() == 1;
        chk!(one, bad_arg!("conflicting disk_io {tpl}@{vcpu}x{mem}"));
        let (key, rid) = (format!("{tpl}:{vcpu}:{mem}"), rb.release_id);
        let desired = SeededDiskIo {
            release_id: rid,
            max_iops: ops,
            max_bw_mib_per_sec: bw,
            pool_id: None,
        };
        let rk = (rb.release_id, vcpu, mem);
        let is_man_repl = |p: &&PoolCfg| p.managed_by == Manual && pool_matches_unencrypted(p, rk);
        if let Some(repl) = pools.iter().find(is_man_repl) {
            let sd_ok = st
                .rebuild
                .seeded_disk_io_shapes
                .get(&key)
                .is_some_and(|sd| {
                    (sd.release_id, sd.max_iops, sd.max_bw_mib_per_sec) == (rid, ops, bw)
                        && sd.pool_id == Some(repl.id)
                });
            chk!(sd_ok, unsup!("pool {} lacks disk_io ({ops}/{bw})", repl.id));
            continue;
        }
        pend_seed.insert(key.clone(), desired);
        let existing = pols.iter().find(|p| p.matches_fc(&tpl, vcpu, mem));
        check_pol_rev(c, st, &key, existing)?;
        let same_io = |ex: &&WireWarmPoolPolicy| {
            let cur = ex.spec.disk_io.map_or((def_iops, def_bw), |d| {
                (d.max_operations_per_sec, d.max_bandwidth_mib_per_sec)
            });
            ex.spec.enabled && cur == (ops, bw)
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
        let hp = (prior.map(|s| s.content_hash), Some(rb.content_hash));
        let req_ret = retention_floor(rels, &tpl, hp);
        let pol_ret = ex_en.map_or(0, |p| p.spec.retain_releases.saturating_add(1).max(2));
        let fl = floors.get(&key).copied().unwrap_or(0);
        let ret = req_ret.max(pol_ret).max(fl);
        let dec = |e: serde_json::Error| CliError::Decode(e.to_string());
        let dj = json!({ "template_name": tpl_name, "vcpu": vcpu, "memory_mib": mem, "min_ready_slots": 0, "max_ready_slots": 0, "refill_per_tick": 1, "max_warming_slots": 1, "retain_releases": 1, "enabled": false });
        let dis: SavedWarmPoolPolicy = serde_json::from_value(dj).map_err(dec)?;
        let dio = json!({ "max_operations_per_sec": ops, "max_bandwidth_mib_per_sec": bw });
        let sj = json!({ "template_name": dis.template_name, "vcpu": vcpu, "memory_mib": mem, "disk_mib": src.disk_mib, "min_ready_slots": seed_min, "max_ready_slots": seed_max, "refill_per_tick": refill, "max_warming_slots": src.max_warming_slots.max(refill), "retain_releases": ret, "disk_io": dio, "enabled": true });
        let seed: SavedWarmPoolPolicy = serde_json::from_value(sj).map_err(dec)?;
        let r_opt = st.rebuild.temp_policy_restores.get(&key);
        let rest = r_opt.or(existing.map(|p| &p.spec)).cloned().unwrap_or(dis);
        planned.push((key, seed, rest));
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
            let sds = &st.rebuild.seeded_disk_io_shapes;
            let sk = format!("{tpl}:{v}:{m}");
            let is_p = |x: &&PoolCfg| {
                let s_ok = sds
                    .get(&sk)
                    .is_some_and(|d| d.release_id == rel.release_id && d.pool_id == Some(x.id));
                let own = st.rebuild.patched_pool_ids.contains(&x.id) || s_ok;
                x.template_release_id == rel.release_id && own
            };
            let has_np = vec.iter().any(|x| !is_p(x));
            has_np.then(|| vec.retain(|x| !is_p(x)));
        }
    }
    map
}
type OptPrior<'a> = Option<&'a SavedLatestRelease>;
fn pick_manual<'a>(cands: &[&'a PoolCfg], prior: OptPrior<'_>) -> Option<&'a PoolCfg> {
    let key = |p: &&'a PoolCfg| {
        let id_m = prior.is_some_and(|s| p.template_release_id == s.release_id);
        let h_m = prior.is_some_and(|s| p.content_hash.parse().ok() == Some(s.content_hash));
        let ts = p.created_at.parse().unwrap_or(Timestamp::MIN);
        (id_m, h_m, ts, p.id)
    };
    cands.iter().copied().max_by_key(key)
}
type UpSpec<'a> = ((&'a str, u32, u32, bool), (Uuid, Option<u32>));
type UpIn<'a> = (&'a Value, LiveRPP<'a>, UpSpec<'a>, GetDl<'a>);
type PutIn<'a> = (&'a Value, &'a mut Option<String>, GetDl<'a>);
async fn put_cfg(c: Ctx<'_>, s: &mut UpgradeState, (b, pk, dt): PutIn<'_>) -> Res<PoolCfg> {
    match c.put_dl("/warm-pools", b, Some(dt)).await {
        Ok(x) => Ok(x),
        Err(e) => {
            let clr = matches!(&e, CliError::Api { status: ..500, .. }) && !is_transient_error(&e);
            if clr && let Some(k) = pk.take() {
                s.rebuild.pinned_autoscale_shapes.remove(&k);
                c.save_state(s)?;
            }
            Err(e)
        }
    }
}
fn u32_f(j: &Value, f: &str) -> Option<u32> {
    u32::try_from(j.get(f)?.as_u64()?).ok()
}
fn pend_tgt(st: &UpgradeState, (rid, v, m): (Uuid, u32, u32)) -> Option<u32> {
    let k = format!("{rid}:{v}:{m}");
    let raw = st.rebuild.pending_pool_upserts.get(&k)?;
    Some(u32_f(pend_req(raw).0, "target_ready_slots").unwrap_or(0))
}
fn has_digest_twin(rels: RelRows<'_>, rid: Uuid) -> bool {
    let tw = |r: &RelRow| {
        let k = (r.template_name.as_str(), r.content_hash);
        rels.iter().any(|o| {
            o.id != rid && o.is_firecracker() && (o.template_name.as_str(), o.content_hash) == k
        })
    };
    rels.iter().find(|r| r.id == rid).is_some_and(tw)
}
async fn wait_drained(c: Ctx<'_>, k: (Uuid, u32, u32), dt: GetDl<'_>) -> Res<()> {
    let busy =
        |p: &PoolCfg| pool_matches_unencrypted(p, k) && (p.ready_slots + p.warming_slots > 0);
    while c
        .get_opt::<Vec<_>>("/warm-pools", Some(dt))
        .await?
        .iter()
        .any(busy)
    {
        c.sleep(POOL_POLL.min(rem_dl(dt.0, dt.1)?)).await?;
    }
    Ok(())
}
pub(super) async fn settle_pending_upserts(c: Ctx<'_>, s: &mut UpgradeState) -> Res<()> {
    chk!(!s.rebuild.pending_pool_upserts.is_empty(), Ok(()));
    let tmo = || "timed out settling pending pool upserts".to_string();
    let (dt, mut err): (GetDl<'_>, Option<CliError>) =
        ((Instant::now() + c.args.pool_timeout, &tmo), None);
    for (uk, raw) in s.rebuild.pending_pool_upserts.clone() {
        let ((req, pin), (tn, v, m, dm)) = (pend_req(&raw), up_shape(pend_req(&raw).0));
        let rid = req["template_release_id"]
            .as_str()
            .and_then(|x| x.parse().ok());
        let dis = raw.get("disabled").and_then(Value::as_bool) == Some(true);
        let r_ns = req.get("namespace").and_then(Value::as_str);
        let tgt = u32_f(req, "target_ready_slots").unwrap_or(0);
        let step = async {
            let rid =
                rid.ok_or_else(|| CliError::Unsupported(format!("pending {uk} lacks release_id")))?;
            let live = c.get_opt::<Vec<PoolCfg>>("/warm-pools", Some(dt)).await?;
            let ex = live
                .iter()
                .find(|p| pool_matches_unencrypted(p, (rid, v, m)));
            if !dis && ex.is_none_or(|p| p.enabled) {
                s.rebuild.pending_pool_upserts.remove(&uk);
                return c.save_state(s);
            }
            if let Some(p) = ex
                && p.enabled
                && p.disk_mib == dm
                && p.target_ready_slots == tgt
                && r_ns.is_none_or(|n| p.namespace == n)
            {
                let rb = &mut s.rebuild;
                _ = (
                    rb.pending_pool_upserts.remove(&uk),
                    rb.patched_pool_ids.insert(p.id),
                );
                pin.then(|| rb.pinned_autoscale_manual_pool_ids.insert(p.id));
                return c.save_state(s);
            }
            let rels = c
                .get_opt::<Vec<RelRow>>("/template-releases", Some(dt))
                .await?;
            chk!(
                !has_digest_twin(&rels, rid),
                unsup!("cannot settle {tn}@{v}x{m}{TWIN_SFX}")
            );
            wait_drained(c, (rid, v, m), dt).await?;
            let out = put_cfg(c, s, (req, &mut None, dt)).await?;
            let rb = &mut s.rebuild;
            _ = (
                rb.pending_pool_upserts.remove(&uk),
                rb.patched_pool_ids.insert(out.id),
            );
            pin.then(|| rb.pinned_autoscale_manual_pool_ids.insert(out.id));
            c.save_state(s)
        };
        if let Err(e) = step.await {
            let cm = matches!(
                e,
                CliError::StateFile(StateFileError::ClusterMismatch { .. })
            );
            chk!(!cm, Err(e));
            err.get_or_insert(e);
        }
    }
    err.map_or(Ok(()), Err)
}
async fn exec_upsert(c: Ctx<'_>, s: &mut UpgradeState, a: UpIn<'_>) -> Res<Uuid> {
    let ((req, (rels, pools, pols), ((tpl, v, m, pin), (rid, dm)), dt), mut pk) = (a, None);
    let uk = format!("{rid}:{v}:{m}");
    let m_sh = |p: &&PoolCfg| pool_matches_unencrypted(p, (rid, v, m));
    let ex = pools.iter().find(m_sh);
    if pin {
        let rb = &mut s.rebuild;
        match ex {
            Some(p) => _ = rb.pinned_autoscale_manual_pool_ids.insert(p.id),
            None => {
                _ = rb
                    .pinned_autoscale_shapes
                    .insert(pk.insert(uk.clone()).clone())
            }
        }
        c.save_state(s)?;
    }
    let rec = |s: &mut UpgradeState, pk: &mut Option<String>, id| -> Res<()> {
        let rb = &mut s.rebuild;
        pk.take().map(|k| rb.pinned_autoscale_shapes.remove(&k));
        rb.patched_pool_ids.insert(id);
        pin.then(|| rb.pinned_autoscale_manual_pool_ids.insert(id));
        c.save_state(s)
    };
    let r_ns = req.get("namespace").and_then(Value::as_str);
    let bad_sh = |p: &PoolCfg| p.disk_mib != dm || r_ns.is_some_and(|n| p.namespace != n);
    let has_sl = |p: &PoolCfg| p.ready_slots > 0 || p.warming_slots > 0;
    let pb = |p: &WPol| p.spec.enabled && p.matches_fc(tpl, v, m) && p.spec.disk_mib != dm;
    let ex_dr = |p: &PoolCfg| (p.enabled && bad_sh(p)) || (!p.enabled && has_sl(p));
    if ex.map_or_else(|| pols.iter().any(pb), ex_dr) {
        if ex.is_none_or(|p| p.enabled) {
            chk!(
                !has_digest_twin(rels, rid),
                unsup!("cannot drain {tpl}@{v}x{m}{TWIN_SFX}")
            );
            let pu = &mut s.rebuild.pending_pool_upserts;
            pu.entry(uk.clone())
                .or_insert(json!({ "request": req, "pin_autoscale": pin, "disabled": false }));
            c.save_state(s)?;
            let mut dr = req.clone();
            if let Some(m) = dr.as_object_mut() {
                m.insert("enabled".into(), false.into());
                m.insert("target_ready_slots".into(), 0.into());
            }
            let u = put_cfg(c, s, (&dr, &mut pk, dt)).await?;
            if let Some(obj) = s
                .rebuild
                .pending_pool_upserts
                .get_mut(&uk)
                .and_then(Value::as_object_mut)
            {
                obj.insert("disabled".into(), true.into());
            }
            rec(s, &mut pk, u.id)?;
        }
        wait_drained(c, (rid, v, m), dt).await?;
    }
    let out = put_cfg(c, s, (req, &mut pk, dt)).await?;
    s.rebuild.pending_pool_upserts.remove(&uk);
    rec(s, &mut pk, out.id)?;
    Ok(out.id)
}
type StageIn<'a> = (LiveRPP<'a>, &'a RebuiltMap, Instant);
type StageOut = (Vec<Value>, Vec<WaitTarget>);
pub(super) async fn stage_pools(c: Ctx<'_>, s: &mut UpgradeState, a: StageIn<'_>) -> Res<StageOut> {
    let (ctx, ((rels, pools, pols), rmap, dl)) = (c, a);
    check_no_encryptable_manual(pools, ctx.scope.1)?;
    reconcile_pins(ctx, s, pools)?;
    let manuals_map = manuals_by_shape(pools, s, rmap);
    let mut stages = Vec::new();
    for ((tpl, vcpu, mem), candidates) in &manuals_map {
        let prior = prior_latest_for(s, tpl);
        if let (Some(rebuilt), Some(src)) = (rmap.get(tpl), pick_manual(candidates, prior)) {
            let is_c = |p: &&WireWarmPoolPolicy| p.spec.enabled && p.matches_fc(tpl, *vcpu, *mem);
            let pol_m = pols.iter().find(is_c).map_or(0, |p| p.spec.min_ready_slots);
            let pt = pend_tgt(s, (rebuilt.release_id, *vcpu, *mem)).unwrap_or(0);
            let target = src.target_ready_slots.max(pol_m).max(pt);
            let k = (rebuilt.release_id, *vcpu, *mem);
            let rdy = |p: &PoolCfg| {
                p.enabled
                    && pool_matches_unencrypted(p, k)
                    && p.disk_mib == src.disk_mib
                    && p.ready_slots >= target
            };
            let ok_rf = target == 0
                || (src.refill_per_tick > 0 && src.max_warming_slots > 0)
                || pools.iter().any(rdy);
            chk! { ok_rf, unsup!("manual pool {} zero refill for target {target}", src.id) }
            let sl = (target, src.refill_per_tick, src.max_warming_slots);
            let up = pool_upsert_json(rebuilt, ((*vcpu, *mem, src.disk_mib), sl, &src.namespace));
            let ex = StageExec::Upsert(up, rebuilt.release_id, src.disk_mib, false);
            stages.push(("clone_manual", (tpl.as_str(), *vcpu, *mem, target), ex));
        }
    }
    for pol in pols.iter().filter(|p| p.spec.enabled && p.runtime == "fc") {
        let (sp, n) = (&pol.spec, pol.spec.template_name.as_str());
        let pu = &s.rebuild.pending_pool_upserts;
        let mp = |r: &RebuiltTemplateRelease| {
            let uk = format!("{}:{}:{}", r.release_id, sp.vcpu, sp.memory_mib);
            pu.get(&uk).is_some_and(|j| !pend_req(j).1)
        };
        if !manuals_map.contains_key(&(n.into(), sp.vcpu, sp.memory_mib))
            && let Some(r) = rmap.get(n).filter(|r| !mp(r))
            && let Some((act, t, ex)) = stage_auto(ctx, s, (sp, r), (rels, pools))?
        {
            stages.push((act, (n, sp.vcpu, sp.memory_mib, t), ex));
        }
    }
    check_pending_upserts(s, rmap, ctx.args.dry_run)?;
    for raw in s.rebuild.pending_pool_upserts.values() {
        let ((req, pin), (tn, v, m, dm)) = (pend_req(raw), up_shape(pend_req(raw).0));
        let r = &rmap[tn];
        if let Some(ex_s) = stages.iter().find(|x| (x.1.0, x.1.1, x.1.2) == (tn, v, m)) {
            let want = (r.release_id, dm, pin);
            let u_ok = matches!(&ex_s.2, StageExec::Upsert(_, id, d, p) if (*id, *d, *p) == want);
            let ok = (ctx.args.dry_run && r.release_id.is_nil()) || u_ok;
            chk!(ok, unsup!("pending pool upsert conflicts with {tn}"));
        } else {
            let t = u32_f(req, "target_ready_slots").unwrap_or(0);
            let ex = StageExec::Upsert(req.clone(), r.release_id, dm, pin);
            let sh = (r.template_name.as_str(), v, m, t);
            stages.push(("resume_pool_upsert", sh, ex));
        }
    }
    stages.sort_by_key(|s| (s.1.0, s.1.1, s.1.2));
    let st_tmo = || "timed out staging replacement warm pools".to_string();
    let (mut actions, mut wait_targets) = (Vec::new(), Vec::new());
    for (action, (tpl, vcpu, mem, target), exec) in stages {
        let (label, mut pool_id) = (format!("{tpl}@{vcpu}x{mem}"), None);
        if !ctx.args.dry_run {
            ctx.check_interrupted()?;
            match &exec {
                StageExec::Upsert(req, rid, disk_mib, pin) => {
                    let sp = ((tpl, vcpu, mem, *pin), (*rid, *disk_mib));
                    let id =
                        exec_upsert(ctx, s, (req, (rels, pools, pols), sp, (dl, &st_tmo))).await?;
                    if let Some(sd) = s
                        .rebuild
                        .seeded_disk_io_shapes
                        .get_mut(&format!("{tpl}:{vcpu}:{mem}"))
                        && sd.release_id == *rid
                    {
                        sd.pool_id = Some(id);
                        ctx.save_state(s)?;
                    }
                    pool_id = Some(id);
                    let wt = || WaitTarget::Pool(label, target, id, *disk_mib);
                    (target > 0).then(|| wait_targets.push(wt()));
                }
                StageExec::Retire(id) => {
                    ctx.retire_dl(*id, Some((dl, &st_tmo))).await?;
                    pool_id = Some(*id);
                    s.rebuild.pinned_autoscale_manual_pool_ids.insert(*id);
                    ctx.save_state(s)?;
                }
                StageExec::WaitAutoscale(r, dm) if target > 0 => {
                    let wt = WaitTarget::Autoscale(label, target, r.clone(), vcpu, mem, *dm);
                    wait_targets.push(wt);
                }
                StageExec::WaitAutoscale(..) => {}
            }
        }
        let item = json!({ "action": action, "template_name": tpl, "vcpu": vcpu, "memory_mib": mem, "target_ready_slots": target, "pool_id": pool_id });
        actions.push(prune_null(item));
    }
    Ok((actions, wait_targets))
}
type AutoPol<'a> = (&'a SavedWarmPoolPolicy, &'a RebuiltTemplateRelease);
type AutoOut = Res<Option<(&'static str, u32, StageExec)>>;
fn stage_auto(ctx: Ctx<'_>, st: &UpgradeState, (s, r): AutoPol<'_>, lp: LiveRP<'_>) -> AutoOut {
    let k = (r.release_id, s.vcpu, s.memory_mib);
    let ex = lp.1.iter().find(|p| pool_matches_unencrypted(p, k));
    let mk = |act: &'static str, tgt| {
        let sl = (tgt, s.refill_per_tick, s.max_warming_slots);
        let ns = ex.map_or("", |p| p.namespace.as_str());
        let up = pool_upsert_json(r, ((s.vcpu, s.memory_mib, s.disk_mib), sl, ns));
        let ex = StageExec::Upsert(up, r.release_id, s.disk_mib, true);
        Some((act, tgt, ex))
    };
    let pt = pend_tgt(st, k).unwrap_or(0);
    match ctx.args.mode {
        RebuildTemplatesModeArg::GuestKernel => {
            let ex_t = ex.map_or(0, |p| p.target_ready_slots);
            let tgt = s.min_ready_slots.max(ex_t).max(pt);
            Ok((tgt > 0).then(|| mk("pin_autoscale_manual", tgt)).flatten())
        }
        RebuildTemplatesModeArg::LatestRefresh => {
            if let Some(row) = ex.filter(|p| p.managed_by == Manual) {
                let ok_p = is_pinned_auto(st, row);
                chk!(ok_p, unsup!("disabled manual pool {}", row.id));
                let uf_t = s.min_ready_slots.max(pt);
                let uf = || mk("unfence_autoscale_manual", uf_t);
                chk!(uf_t == 0, Ok(uf()));
                let op = row.enabled.then_some(StageExec::Retire(row.id));
                let op = op.unwrap_or_else(|| StageExec::WaitAutoscale(r.clone(), s.disk_mib));
                return Ok(Some(("keep_zero_min_fenced_disabled", 0, op)));
            }
            chk!(s.min_ready_slots > 0, Ok(None));
            let is_auto = |p: &PoolCfg| p.enabled && p.managed_by == Autoscaler;
            let bad_tw = !ex.is_some_and(is_auto) && has_sibling_fc_digest(lp.0, r);
            if bad_tw && ctx.scope.0 != Some(ctx.args.environment) {
                let (n, v, m) = (&r.template_name, s.vcpu, s.memory_mib);
                return unsup!("latest-refresh twin {n} ({v}x{m})");
            }
            let w = StageExec::WaitAutoscale(r.clone(), s.disk_mib);
            Ok(Some(("await_autoscaler", s.min_ready_slots, w)))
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
        let get_msg = || fmt_w(last_t, &last_p);
        let pools: Vec<PoolCfg> = c.get_opt("/warm-pools", Some((dl, &get_msg))).await?;
        let ok_p = |p: &PoolCfg, k| p.enabled && pool_matches_unencrypted(p, k);
        let has_p = |i, v, m| pools.iter().any(|p| ok_p(p, (i, v, m)));
        let ct = |t: &WaitTarget| check_target(t, c.args.mode, &pools);
        last_p = tgts.iter().filter_map(ct).collect();
        let is_tw = |t: &WaitTarget| matches!(t, WaitTarget::Autoscale(_, _, r, v, m, _) if !has_p(r.release_id, *v, *m) && has_sibling_fc_digest(l.0, r));
        last_t = tgts.iter().any(is_tw);
        chk!(!last_p.is_empty(), Ok(()));
        let rem = rem_dl(dl, || fmt_w(last_t, &last_p))?;
        if c.args.mode == RebuildTemplatesModeArg::LatestRefresh {
            for t in tgts {
                if let WaitTarget::Autoscale(_, _, r, v, m, _) = t {
                    (!has_p(r.release_id, *v, *m))
                        .then(|| sibs.check(&pools, r, ((*v, *m), None, false)))
                        .transpose()?;
                }
            }
        }
        c.sleep(POOL_POLL.min(rem)).await?;
    }
}
fn check_target(t: &WaitTarget, m: RebuildTemplatesModeArg, p: PoolRows<'_>) -> Option<String> {
    let slots = |f: &dyn Fn(&&PoolCfg) -> bool| p.iter().find(f).map_or(0, |x| x.ready_slots);
    let is_lr = m == RebuildTemplatesModeArg::LatestRefresh;
    let (label, min, ready, detail) = match t {
        WaitTarget::Pool(l, min, id, ed) => {
            let r = slots(&|x| x.enabled && x.id == *id && x.disk_mib == *ed);
            (l, *min, r, id.to_string())
        }
        WaitTarget::Autoscale(l, min, rel, v, mb, ed) if is_lr => {
            let k = (rel.release_id, *v, *mb);
            let en = |x: &PoolCfg| x.enabled && x.managed_by == Autoscaler;
            let r = slots(&|x| en(x) && pool_matches_unencrypted(x, k) && x.disk_mib == *ed);
            (l, *min, r, format!("autoscaler {}", rel.release_id))
        }
        WaitTarget::Autoscale(..) => return None,
    };
    (ready < min).then(|| format!("{label} ({detail}: {ready}/{min})"))
}
