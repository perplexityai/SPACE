//! Custom manual `disk_io` seeding, replacement warm-pool staging, and
//! readiness polling.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    str::FromStr,
    time::Duration,
};

use jiff::Timestamp;
use pplx_space_content_digest::ContentHash;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;
use uuid::Uuid;

use super::{
    InitialSnapshot, POOL_POLL, PoolActionSummary, RebuildCtx, RebuildTemplatesModeArg,
    RebuiltTemplateRelease, SEED_BARRIER_WAIT, SavedWarmPoolPolicy,
    build::has_sibling_fc_digest,
    guards::{
        PolicyDiskIoSource, WarmPoolOwner, WireTemplateRelease, WireWarmPoolConfig,
        WireWarmPoolPolicy, default_disk_io, policy_shape_key, policy_upsert_json,
    },
};
use crate::{admin_client::CliError, runtime::upgrade::state::UpgradeState};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(in crate::runtime::upgrade) enum PoolStageAction {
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
    pub(super) disk_io_max_operations_per_sec: u64,
    pub(super) disk_io_max_bandwidth_mib_per_sec: u64,
}

impl CustomManualDiskIoEntry {
    fn limits(&self) -> (u64, u64) {
        (
            self.disk_io_max_operations_per_sec,
            self.disk_io_max_bandwidth_mib_per_sec,
        )
    }

    fn match_limits(
        &self,
        src: &WireWarmPoolConfig,
        m: bool,
    ) -> Result<Option<(u64, u64)>, CliError> {
        let (pid, rid, ch) = (self.pool_id, self.template_release_id, self.content_hash);
        if pid.is_none() && rid.is_none() && ch.is_none() {
            let (t, v, mb) = (&self.template_name, self.vcpu, self.memory_mib);
            return (!m)
                .then_some(Some(self.limits()))
                .ok_or_else(|| CliError::Argument(format!("disk_io {t}@{v}x{mb} omits selector")));
        }
        let sh = ContentHash::from_str(&src.content_hash).ok();
        let ok =
            pid.is_none_or(|i| i == src.id) && rid.is_none_or(|i| i == src.template_release_id);
        Ok((ok && ch.is_none_or(|h| sh == Some(h))).then_some(self.limits()))
    }
}

fn pool_upsert_json(
    r: &RebuiltTemplateRelease,
    sh: (u32, u32, Option<u32>),
    sl: (u32, u32, u32),
) -> serde_json::Value {
    let rf = sl.1.max(1);
    let mut val = serde_json::json!({
        "template_name": r.template_name, "vcpu": sh.0, "memory_mib": sh.1,
        "reset_disk_to_template_default": sh.2.is_none(), "target_ready_slots": sl.0,
        "refill_per_tick": rf, "max_warming_slots": sl.2.max(rf), "enabled": true,
        "encryptable": false, "template_release_id": r.release_id,
    });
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
    Upsert(serde_json::Value),
    Disable(Uuid),
    WaitAutoscale(RebuiltTemplateRelease),
    Noop,
}

pub(super) fn load_custom_disk_io_file(p: &Path) -> Result<Vec<CustomManualDiskIoEntry>, CliError> {
    let d = p.display();
    let raw =
        std::fs::read_to_string(p).map_err(|e| CliError::Argument(format!("read {d}: {e}")))?;
    serde_json::from_str(&raw).map_err(|e| CliError::Argument(format!("invalid {d}: {e}")))
}

struct SibTracker(BTreeMap<(Uuid, u32, u32), (String, u8)>);

impl SibTracker {
    fn new(base: &[WireWarmPoolConfig]) -> Self {
        let mut m = BTreeMap::new();
        for p in base {
            if p.managed_by == WarmPoolOwner::Autoscaler && !p.encryptable {
                m.insert((p.id, p.vcpu, p.memory_mib), (p.updated_at.clone(), 0));
            }
        }
        Self(m)
    }

    fn check(
        &mut self,
        pools: &[WireWarmPoolConfig],
        r: &RebuiltTemplateRelease,
        sh: (u32, u32),
        min_ts: Option<Timestamp>,
        fresh: bool,
    ) -> Result<(), CliError> {
        for p in pools {
            let is_auto_sib =
                p.enabled && p.managed_by == WarmPoolOwner::Autoscaler && !p.encryptable;
            let same_tpl = p.template_name == r.template_name && (p.vcpu, p.memory_mib) == sh;
            let sib_hash = p.template_release_id != r.release_id
                && p.content_hash.parse().ok() == Some(r.content_hash);
            if !(is_auto_sib && same_tpl && sib_hash) {
                continue;
            }
            let key = (p.id, sh.0, sh.1);
            let count = if let Some((l, n)) = self.0.get_mut(&key) {
                if *l != p.updated_at {
                    l.clone_from(&p.updated_at);
                    *n = n.saturating_add(1);
                }
                *n
            } else {
                let n = u8::from(fresh) + 1;
                self.0.insert(key, (p.updated_at.clone(), n));
                n
            };
            let ok = min_ts.is_none_or(|t| p.updated_at.parse::<Timestamp>().is_ok_and(|u| u >= t));
            if ok && count >= 2 {
                let (tpl, h) = (&r.template_name, r.content_hash);
                let (sib, id) = (p.template_release_id, r.release_id);
                let msg = format!("{tpl}@{h} digest twin resolved to {sib}; cannot target {id}");
                return Err(CliError::Unsupported(msg));
            }
        }
        Ok(())
    }
}

const fn twin_sfx(t: bool) -> &'static str {
    if t {
        " (digest twin sibling exists)"
    } else {
        ""
    }
}

fn parse_shape(raw: &str) -> Option<(&str, u32, u32)> {
    let (tpl, rest) = raw.split_once(':')?;
    let (v, m) = rest.split_once(':')?;
    Some((tpl, v.parse().ok()?, m.parse().ok()?))
}

pub(super) async fn apply_custom_disk_io_seeds(
    ctx: &RebuildCtx<'_>,
    state: &mut UpgradeState,
    snap: &InitialSnapshot,
    live: (&[WireTemplateRelease], &[WireWarmPoolConfig]),
    floors: &BTreeMap<String, u32>,
    pool_deadline: Instant,
    rebuilt_map: &BTreeMap<String, RebuiltTemplateRelease>,
) -> Result<Vec<String>, CliError> {
    let (planned, mut existing_barriers, pending_seeded) =
        plan_custom_disk_io_seeds(state, snap, floors, rebuilt_map)?;
    if ctx.mode == RebuildTemplatesModeArg::GuestKernel {
        let manuals = manual_pools_by_shape(&snap.pools, state, rebuilt_map);
        for pol in &snap.policies {
            let s = &pol.spec;
            let sh = (s.template_name.clone(), s.vcpu, s.memory_mib);
            let want = s.enabled && pol.runtime == "fc" && policy_has_custom_disk_io(s);
            if want && rebuilt_map.contains_key(&sh.0) && !manuals.contains_key(&sh) {
                existing_barriers.insert(sh, Some(pol.updated_at.clone()));
            }
        }
    }
    let patched = &state.rebuild.patched_pool_ids;
    existing_barriers.retain(|(tpl, v, m), _| {
        let Some(r) = rebuilt_map.get(tpl) else {
            return true;
        };
        !snap.pools.iter().any(|p| {
            let man = p.managed_by == WarmPoolOwner::Manual && patched.contains(&p.id);
            man && p.matches_unencrypted(r.release_id, *v, *m)
        })
    });
    if ctx.dry_run {
        return Ok(planned.into_iter().map(|(k, _, _)| k).collect());
    }

    let mut seeded_keys = Vec::new();
    for (key, enable_put, restore) in planned {
        ctx.check_interrupted()?;
        ctx.stash_policy(state, key.clone(), restore)?;
        let up: WireWarmPoolPolicy = ctx.admin_put("/warm-pool-policies", &enable_put).await?;
        let ts = up.updated_at.parse().unwrap_or_else(|_| Timestamp::now());
        upsert_barrier(state, key.clone(), Some(ts.to_string()), true);
        ctx.save_state(state)?;
        seeded_keys.push(key);
    }
    for ((tpl, vcpu, mem), min_ts) in existing_barriers {
        if upsert_barrier(state, policy_shape_key(&tpl, vcpu, mem), min_ts, false) {
            ctx.save_state(state)?;
        }
    }

    if !state.rebuild.seed_barriers.is_empty() {
        ctx.check_interrupted()?;
        let mut sibs = SibTracker::new(live.1);
        if !seeded_keys.is_empty() {
            ctx.sleep(SEED_BARRIER_WAIT).await?;
        }
        loop {
            ctx.check_interrupted()?;
            let live_pools: Vec<WireWarmPoolConfig> = ctx.admin_get("/warm-pools").await?;
            let ready = |b: &SeedBarrier| barrier_ready(b, &live_pools, rebuilt_map);
            if state.rebuild.seed_barriers.iter().all(ready) {
                state.rebuild.seeded_disk_io_shapes.extend(pending_seeded);
                state.rebuild.seed_barriers.clear();
                ctx.save_state(state)?;
                break;
            }
            for b in &state.rebuild.seed_barriers {
                if !ready(b)
                    && let Some((tpl, v, m)) = parse_shape(&b.shape)
                    && let Some(r) = rebuilt_map.get(tpl)
                {
                    let min_ts = b.min_updated_at.as_deref().and_then(|s| s.parse().ok());
                    sibs.check(
                        &live_pools,
                        r,
                        (v, m),
                        min_ts,
                        seeded_keys.contains(&b.shape),
                    )?;
                }
            }
            if Instant::now() >= pool_deadline {
                let is_twin = |b: &SeedBarrier| {
                    let r = parse_shape(&b.shape).and_then(|(t, _, _)| rebuilt_map.get(t));
                    !ready(b) && r.is_some_and(|r| has_sibling_fc_digest(live.0, r))
                };
                let sfx = twin_sfx(state.rebuild.seed_barriers.iter().any(is_twin));
                return Err(CliError::Unsupported(format!(
                    "timed out waiting for autoscaler disk_io seed{sfx}"
                )));
            }
            ctx.sleep(POOL_POLL.min(SEED_BARRIER_WAIT)).await?;
        }
    }
    Ok(seeded_keys)
}

fn upsert_barrier(
    st: &mut UpgradeState,
    shape: String,
    min_updated_at: Option<String>,
    rep: bool,
) -> bool {
    if !rep && st.rebuild.seed_barriers.iter().any(|b| b.shape == shape) {
        return false;
    }
    st.rebuild.seed_barriers.retain(|b| b.shape != shape);
    st.rebuild.seed_barriers.push(SeedBarrier {
        shape,
        min_updated_at,
    });
    true
}

fn policy_has_custom_disk_io(s: &SavedWarmPoolPolicy) -> bool {
    let (def_iops, def_bw) = default_disk_io();
    let custom_ops = s
        .disk_io_max_operations_per_sec
        .is_some_and(|v| v != def_iops);
    let custom_bw = s
        .disk_io_max_bandwidth_mib_per_sec
        .is_some_and(|v| v != def_bw);
    s.disk_io_source == Some(PolicyDiskIoSource::WarmPool) || custom_ops || custom_bw
}

fn barrier_ready(
    b: &SeedBarrier,
    live_pools: &[WireWarmPoolConfig],
    rebuilt_map: &BTreeMap<String, RebuiltTemplateRelease>,
) -> bool {
    let r = parse_shape(&b.shape).and_then(|(t, v, m)| Some((rebuilt_map.get(t)?, v, m)));
    let Some((rebuilt, v, m)) = r else {
        return true;
    };
    let min_ts = b.min_updated_at.as_deref().and_then(|s| s.parse().ok());
    live_pools.iter().any(|p| {
        p.enabled
            && p.managed_by == WarmPoolOwner::Autoscaler
            && p.matches_unencrypted(rebuilt.release_id, v, m)
            && min_ts.is_none_or(|ts| p.updated_at.parse::<Timestamp>().is_ok_and(|t| t >= ts))
    })
}

type PlanSeedsOut = (
    Vec<(String, serde_json::Value, SavedWarmPoolPolicy)>,
    BTreeMap<(String, u32, u32), Option<String>>,
    BTreeMap<String, SeededDiskIo>,
);

fn plan_custom_disk_io_seeds(
    state: &UpgradeState,
    snap: &InitialSnapshot,
    floors: &BTreeMap<String, u32>,
    rebuilt_map: &BTreeMap<String, RebuiltTemplateRelease>,
) -> Result<PlanSeedsOut, CliError> {
    if snap.custom_io.is_empty() {
        return Ok((Vec::new(), BTreeMap::new(), BTreeMap::new()));
    }
    let ((max_iops, max_bw), (def_iops, def_bw)) = (snap.disk_io_caps, default_disk_io());
    let manuals_map = manual_pools_by_shape(&snap.pools, state, rebuilt_map);
    let mut grouped: BTreeMap<(String, u32, u32), Vec<&CustomManualDiskIoEntry>> = BTreeMap::new();
    for row in &snap.custom_io {
        let sh = (row.template_name.clone(), row.vcpu, row.memory_mib);
        grouped.entry(sh).or_default().push(row);
    }

    let (mut planned, mut existing_barriers, mut pending_seeded) =
        (Vec::new(), BTreeMap::new(), BTreeMap::new());
    for ((tpl, vcpu, mem), rows) in grouped {
        let Some(rebuilt) = rebuilt_map.get(&tpl) else {
            continue;
        };
        for r in &rows {
            let (ops, bw) = r.limits();
            if ops == 0 || bw == 0 || ops > max_iops || bw > max_bw {
                let msg = format!(
                    "custom manual disk_io for {tpl}@{vcpu}x{mem} ({ops}/{bw}) out of range"
                );
                return Err(CliError::Argument(msg));
            }
        }
        let prior_hash = state
            .rebuild
            .prior_latest_releases
            .get(&tpl)
            .map(|s| s.content_hash);
        let cand_opt = manuals_map.get(&(tpl.clone(), vcpu, mem));
        let picked =
            cand_opt.and_then(|m| Some((pick_preferred_manual_pool(m, prior_hash)?, m.len() > 1)));
        let Some((src, multi)) = picked else { continue };
        let mut matched = BTreeSet::new();
        for r in &rows {
            matched.extend(r.match_limits(src, multi)?);
        }
        let Some(&(ops, bw)) = matched.iter().next() else {
            continue;
        };
        if matched.len() > 1 {
            let msg = format!("conflicting custom manual disk_io limits for {tpl}@{vcpu}x{mem}");
            return Err(CliError::Argument(msg));
        }

        let key = policy_shape_key(&tpl, vcpu, mem);
        let desired = SeededDiskIo {
            release_id: rebuilt.release_id,
            max_iops: ops,
            max_bw_mib_per_sec: bw,
        };
        let is_man_repl = |p: &&WireWarmPoolConfig| {
            p.matches_unencrypted(rebuilt.release_id, vcpu, mem)
                && p.managed_by == WarmPoolOwner::Manual
        };
        if let Some(repl) = snap.pools.iter().find(is_man_repl) {
            if state.rebuild.seeded_disk_io_shapes.get(&key) == Some(&desired) {
                continue;
            }
            let rid = repl.id;
            let msg = format!(
                "replacement pool {rid} for {key} is already manual without seeded disk_io ({ops}/{bw})"
            );
            return Err(CliError::Unsupported(msg));
        }
        pending_seeded.insert(key.clone(), desired);
        let existing = snap.policies.iter().find(|p| p.matches_fc(&tpl, vcpu, mem));
        if let Some(ex) = existing.filter(|ex| {
            let cur_ops = ex.spec.disk_io_max_operations_per_sec.unwrap_or(def_iops);
            let cur_bw = ex.spec.disk_io_max_bandwidth_mib_per_sec.unwrap_or(def_bw);
            ex.spec.enabled && (cur_ops, cur_bw) == (ops, bw)
        }) {
            existing_barriers.insert((tpl, vcpu, mem), Some(ex.updated_at.clone()));
            continue;
        }
        let mut base = SavedWarmPoolPolicy::default();
        (base.template_name, base.vcpu, base.memory_mib) = (tpl, vcpu, mem);
        (
            base.refill_per_tick,
            base.max_warming_slots,
            base.retain_releases,
        ) = (1, 1, 1);
        let tmp = state.rebuild.temp_policy_restores.get(&key);
        let restore = tmp
            .or_else(|| existing.map(|p| &p.spec))
            .cloned()
            .unwrap_or_else(|| base.clone());
        let ex_en = existing.filter(|p| p.spec.enabled);
        let seed_min = src
            .target_ready_slots
            .max(ex_en.map_or(0, |p| p.spec.min_ready_slots));
        let seed_max = seed_min.max(ex_en.map_or(0, |p| p.spec.max_ready_slots));
        let refill = src.refill_per_tick.max(1);
        let def_ret = u32::from(prior_hash.is_some()) + 1;
        let min_ret = ex_en.map_or(def_ret, |p| p.spec.retain_releases.saturating_add(1).max(2));
        let retain = min_ret.max(floors.get(&key).copied().unwrap_or(0));
        let mut seed = base;
        (seed.disk_mib, seed.enabled, seed.retain_releases) = (src.disk_mib, true, retain);
        (seed.min_ready_slots, seed.max_ready_slots) = (seed_min, seed_max);
        (seed.refill_per_tick, seed.max_warming_slots) =
            (refill, src.max_warming_slots.max(refill));
        planned.push((key, policy_upsert_json(&seed, Some((ops, bw))), restore));
    }
    Ok((planned, existing_barriers, pending_seeded))
}

fn excluded_pool_ids(st: &UpgradeState) -> BTreeSet<Uuid> {
    let rb = &st.rebuild;
    rb.pinned_autoscale_manual_pool_ids
        .iter()
        .chain(&rb.fenced_autoscale_pool_ids)
        .copied()
        .collect()
}

fn manual_pools_by_shape<'a>(
    pools: &'a [WireWarmPoolConfig],
    state: &UpgradeState,
    rebuilt: &BTreeMap<String, RebuiltTemplateRelease>,
) -> BTreeMap<(String, u32, u32), Vec<&'a WireWarmPoolConfig>> {
    let excluded = excluded_pool_ids(state);
    let mut map: BTreeMap<(String, u32, u32), Vec<&'a WireWarmPoolConfig>> = BTreeMap::new();
    for p in pools {
        if p.managed_by == WarmPoolOwner::Manual
            && p.enabled
            && !p.encryptable
            && !excluded.contains(&p.id)
            && rebuilt.contains_key(&p.template_name)
        {
            map.entry((p.template_name.clone(), p.vcpu, p.memory_mib))
                .or_default()
                .push(p);
        }
    }
    for ((tpl, _, _), vec) in &mut map {
        if let Some(r) = rebuilt.get(tpl) {
            let is_p = |p: &&WireWarmPoolConfig| {
                p.template_release_id == r.release_id
                    && state.rebuild.patched_pool_ids.contains(&p.id)
            };
            if vec.iter().any(|p| !is_p(p)) {
                vec.retain(|p| !is_p(p));
            }
        }
    }
    map
}

fn pick_preferred_manual_pool<'a>(
    candidates: &[&'a WireWarmPoolConfig],
    prior_hash: Option<ContentHash>,
) -> Option<&'a WireWarmPoolConfig> {
    candidates.iter().copied().max_by_key(|p| {
        let m = prior_hash.is_some() && p.content_hash.parse().ok() == prior_hash;
        let ts = p.created_at.parse::<Timestamp>().unwrap_or(Timestamp::MIN);
        (m, ts, p.id)
    })
}

pub(super) async fn stage_replacement_pools(
    ctx: &RebuildCtx<'_>,
    state: &mut UpgradeState,
    live: (&[WireWarmPoolConfig], &[WireWarmPoolPolicy]),
    rebuilt_map: &BTreeMap<String, RebuiltTemplateRelease>,
) -> Result<(Vec<PoolActionSummary>, Vec<WaitTarget>), CliError> {
    let (pools, policies) = live;
    if !ctx.dry_run {
        for p in pools {
            if p.managed_by == WarmPoolOwner::Autoscaler {
                state.rebuild.pinned_autoscale_manual_pool_ids.remove(&p.id);
                state.rebuild.fenced_autoscale_pool_ids.remove(&p.id);
            }
        }
    }
    let excluded = excluded_pool_ids(state);
    let manuals_map = manual_pools_by_shape(pools, state, rebuilt_map);
    let mut stages = Vec::new();

    for ((tpl, vcpu, mem), candidates) in &manuals_map {
        let prior = state
            .rebuild
            .prior_latest_releases
            .get(tpl)
            .map(|s| s.content_hash);
        let Some(rebuilt) = rebuilt_map.get(tpl) else {
            continue;
        };
        let Some(src) = pick_preferred_manual_pool(candidates, prior) else {
            continue;
        };
        let co_pol = policies
            .iter()
            .find(|p| p.spec.enabled && p.matches_fc(tpl, *vcpu, *mem));
        let min_s = co_pol.map_or(0, |p| p.spec.min_ready_slots);
        let target = src.target_ready_slots.max(min_s);
        let slots = (target, src.refill_per_tick, src.max_warming_slots);
        let up = pool_upsert_json(rebuilt, (*vcpu, *mem, src.disk_mib), slots);
        let sh = (tpl.as_str(), *vcpu, *mem, target);
        stages.push((PoolStageAction::CloneManual, sh, StageExec::Upsert(up)));
    }

    for pol in policies {
        let s = &pol.spec;
        let sh = (s.template_name.clone(), s.vcpu, s.memory_mib);
        if s.enabled
            && pol.runtime == "fc"
            && !manuals_map.contains_key(&sh)
            && let Some(rebuilt) = rebuilt_map.get(&s.template_name)
            && let Some((act, target, exec)) =
                stage_autoscale_policy(s, rebuilt, ctx.mode, pools, &excluded)
        {
            let k = (s.template_name.as_str(), s.vcpu, s.memory_mib, target);
            stages.push((act, k, exec));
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
                    let c: WireWarmPoolConfig = ctx.admin_put("/warm-pools", req).await?;
                    pool_id = Some(c.id);
                    state.rebuild.patched_pool_ids.insert(c.id);
                    if action != PoolStageAction::CloneManual {
                        mark_auto(&mut state.rebuild, c.id);
                    }
                    ctx.save_state(state)?;
                    if target > 0 {
                        wait_targets.push(WaitTarget::Pool(label, target, c.id));
                    }
                }
                StageExec::Disable(id) => {
                    let path = format!("/warm-pools/{id}");
                    ctx.admin_delete(&path).await?;
                    pool_id = Some(*id);
                    mark_auto(&mut state.rebuild, *id);
                    ctx.save_state(state)?;
                }
                StageExec::WaitAutoscale(r) if target > 0 => {
                    wait_targets.push(WaitTarget::Autoscale(label, target, r.clone(), vcpu, mem));
                }
                StageExec::WaitAutoscale(_) | StageExec::Noop => {}
            }
        }
        actions.push(PoolActionSummary {
            action,
            template_name: tpl.into(),
            vcpu,
            memory_mib: mem,
            target_ready_slots: target,
            pool_id,
        });
    }
    Ok((actions, wait_targets))
}

fn stage_autoscale_policy(
    s: &SavedWarmPoolPolicy,
    rebuilt: &RebuiltTemplateRelease,
    mode: RebuildTemplatesModeArg,
    pools: &[WireWarmPoolConfig],
    excluded: &BTreeSet<Uuid>,
) -> Option<(PoolStageAction, u32, StageExec)> {
    use PoolStageAction::{
        AwaitAutoscaler, KeepZeroMinFencedDisabled, PinAutoscaleManual, UnfenceAutoscaleManual,
    };
    let ex = pools
        .iter()
        .find(|p| p.matches_unencrypted(rebuilt.release_id, s.vcpu, s.memory_mib));
    let mk = |act, tgt| {
        let slots = (tgt, s.refill_per_tick, s.max_warming_slots);
        let up = pool_upsert_json(rebuilt, (s.vcpu, s.memory_mib, s.disk_mib), slots);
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
                p.managed_by == WarmPoolOwner::Manual && (excluded.contains(&p.id) || !p.enabled)
            }) {
                return if s.min_ready_slots > 0 {
                    mk(UnfenceAutoscaleManual, s.min_ready_slots)
                } else {
                    let op = row.enabled.then_some(StageExec::Disable(row.id));
                    Some((KeepZeroMinFencedDisabled, 0, op.unwrap_or(StageExec::Noop)))
                };
            }
            let wait = StageExec::WaitAutoscale(rebuilt.clone());
            (s.min_ready_slots > 0).then_some((AwaitAutoscaler, s.min_ready_slots, wait))
        }
    }
}

pub(super) async fn wait_for_replacement_pools(
    ctx: &RebuildCtx<'_>,
    live: (&[WireTemplateRelease], &[WireWarmPoolConfig]),
    targets: &[WaitTarget],
    timeout: Duration,
    deadline: Instant,
) -> Result<(), CliError> {
    if targets.is_empty() {
        return Ok(());
    }
    let mut sibs = SibTracker::new(live.1);
    loop {
        ctx.check_interrupted()?;
        let pools: Vec<WireWarmPoolConfig> = ctx.admin_get("/warm-pools").await?;
        let pending: Vec<_> = targets
            .iter()
            .filter_map(|t| check_target(t, ctx.mode, &pools))
            .collect();
        if pending.is_empty() {
            return Ok(());
        }
        let has_pool = |id, v, m| {
            pools
                .iter()
                .any(|p| p.enabled && p.matches_unencrypted(id, v, m))
        };
        if ctx.mode == RebuildTemplatesModeArg::LatestRefresh {
            for t in targets {
                if let WaitTarget::Autoscale(_, _, r, v, m) = t
                    && !has_pool(r.release_id, *v, *m)
                {
                    sibs.check(&pools, r, (*v, *m), None, false)?;
                }
            }
        }
        if Instant::now() >= deadline {
            let twin = targets.iter().any(|t| {
                matches!(t, WaitTarget::Autoscale(_, _, r, v, m)
                    if !has_pool(r.release_id, *v, *m) && has_sibling_fc_digest(live.0, r))
            });
            let dur = pplx_space_durations::format_simple_duration(timeout);
            let (sfx, list) = (twin_sfx(twin), pending.join(", "));
            let msg =
                format!("timed out after {dur} waiting for replacement warm pools{sfx}: {list}");
            return Err(CliError::Unsupported(msg));
        }
        ctx.sleep(POOL_POLL).await?;
    }
}

fn check_target(
    t: &WaitTarget,
    mode: RebuildTemplatesModeArg,
    pools: &[WireWarmPoolConfig],
) -> Option<String> {
    let slots = |f: &dyn Fn(&WireWarmPoolConfig) -> bool| {
        pools
            .iter()
            .find(|p| p.enabled && f(p))
            .map_or(0, |p| p.ready_slots)
    };
    let (label, min, ready, detail) = match t {
        WaitTarget::Pool(l, min, id) => (l, *min, slots(&|p| p.id == *id), id.to_string()),
        WaitTarget::Autoscale(l, min, rel, v, m)
            if mode == RebuildTemplatesModeArg::LatestRefresh =>
        {
            let r = slots(&|p| p.matches_unencrypted(rel.release_id, *v, *m));
            (l, *min, r, format!("autoscaler {}", rel.release_id))
        }
        WaitTarget::Autoscale(..) => return None,
    };
    (ready < min).then(|| format!("{label} ({detail}: {ready}/{min})"))
}
