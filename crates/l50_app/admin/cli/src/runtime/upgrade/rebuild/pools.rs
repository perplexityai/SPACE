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
    guards::{
        PolicyDiskIoSource, WarmPoolOwner, WireWarmPoolConfig, WireWarmPoolPolicy,
        policy_shape_key, policy_upsert_json,
    },
};
use crate::{admin_client::CliError, runtime::upgrade::state::UpgradeState};

const DEFAULT_MAX_IOPS: u64 = 10_000;
const DEFAULT_MAX_BW_MIB_PER_SEC: u64 = 100;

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
        multi: bool,
    ) -> Result<Option<(u64, u64)>, CliError> {
        let unoped = self.pool_id.is_none()
            && self.template_release_id.is_none()
            && self.content_hash.is_none();
        if unoped {
            return (!multi)
                .then(|| self.limits())
                .ok_or_else(|| {
                    CliError::Argument(format!(
                        "custom manual disk_io row for {}@{}x{} omits source selector",
                        self.template_name, self.vcpu, self.memory_mib
                    ))
                })
                .map(Some);
        }
        let ok = self.pool_id.is_none_or(|id| id == src.id)
            && self
                .template_release_id
                .is_none_or(|id| id == src.template_release_id)
            && self
                .content_hash
                .is_none_or(|h| ContentHash::from_str(&src.content_hash).ok() == Some(h));
        Ok(ok.then_some(self.limits()))
    }
}

fn pool_upsert_json(
    rebuilt: &RebuiltTemplateRelease,
    shape: (u32, u32, Option<u32>),
    slots: (u32, u32, u32),
    namespace: Option<&str>,
) -> serde_json::Value {
    let r = slots.1.max(1);
    let mut val = serde_json::json!({ "template_name": rebuilt.template_name, "vcpu": shape.0, "memory_mib": shape.1, "reset_disk_to_template_default": shape.2.is_none(), "target_ready_slots": slots.0, "refill_per_tick": r, "max_warming_slots": slots.2.max(r), "enabled": true, "encryptable": false, "template_release_id": rebuilt.release_id });
    let obj = val.as_object_mut().expect("pool JSON object");
    if let Some(d) = shape.2 {
        obj.insert("disk_mib".into(), d.into());
    }
    if let Some(ns) = namespace {
        obj.insert("namespace".into(), ns.into());
    }
    val
}

#[derive(Clone, Debug)]
pub(super) enum WaitTarget {
    Pool(String, u32, Uuid),
    Autoscale(String, u32, Uuid, u32, u32),
}

enum StageExec {
    Upsert(serde_json::Value),
    WaitAutoscale(Uuid),
    Noop,
}

pub(super) fn load_custom_disk_io_file(
    path: &Path,
) -> Result<Vec<CustomManualDiskIoEntry>, CliError> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| CliError::Argument(format!("failed to read {}: {e}", path.display())))?;
    serde_json::from_str(&raw)
        .map_err(|e| CliError::Argument(format!("invalid {}: {e}", path.display())))
}

pub(super) async fn apply_custom_disk_io_seeds(
    ctx: &RebuildCtx<'_>,
    state: &mut UpgradeState,
    snap: &InitialSnapshot,
    mode: RebuildTemplatesModeArg,
    pool_timeout: Duration,
    rebuilt_map: &BTreeMap<String, RebuiltTemplateRelease>,
) -> Result<Vec<String>, CliError> {
    let (planned, mut existing_barriers, pending_seeded) =
        plan_custom_disk_io_seeds(state, snap, rebuilt_map)?;
    if ctx.dry_run {
        return Ok(planned.into_iter().map(|(k, _, _)| k).collect());
    }
    if mode == RebuildTemplatesModeArg::GuestKernel {
        let manuals = manual_pools_by_shape(&snap.pools, state, rebuilt_map);
        for pol in snap
            .policies
            .iter()
            .filter(|p| p.spec.enabled && p.runtime == "fc")
        {
            let s = &pol.spec;
            if policy_has_custom_disk_io(s)
                && rebuilt_map.contains_key(&s.template_name)
                && !manuals.contains_key(&(s.template_name.clone(), s.vcpu, s.memory_mib))
            {
                existing_barriers.insert((s.template_name.clone(), s.vcpu, s.memory_mib));
            }
        }
    }

    let mut seeded_keys = Vec::new();
    for (key, enable_put, restore) in planned {
        ctx.stash_policy_restore(state, key.clone(), restore)?;
        let updated: WireWarmPoolPolicy = ctx
            .client
            .admin_put("/warm-pool-policies", &enable_put)
            .await?;
        let ts = updated
            .updated_at
            .parse::<Timestamp>()
            .unwrap_or_else(|_| Timestamp::now())
            .to_string();
        upsert_barrier(state, key.clone(), Some(ts), true);
        ctx.save_state(state)?;
        seeded_keys.push(key);
    }
    for (tpl, vcpu, mem) in existing_barriers {
        let pinned = rebuilt_map.get(&tpl).is_some_and(|r| {
            snap.pools.iter().any(|p| {
                p.matches_unencrypted(r.release_id, vcpu, mem)
                    && p.managed_by == WarmPoolOwner::Manual
                    && state.rebuild.patched_pool_ids.contains(&p.id)
            })
        });
        if !pinned && upsert_barrier(state, policy_shape_key(&tpl, vcpu, mem), None, false) {
            ctx.save_state(state)?;
        }
    }

    if !state.rebuild.seed_barriers.is_empty() {
        if !seeded_keys.is_empty() {
            tokio::time::sleep(SEED_BARRIER_WAIT).await;
        }
        let deadline = Instant::now() + pool_timeout.max(SEED_BARRIER_WAIT.saturating_mul(2));
        loop {
            let live_pools: Vec<WireWarmPoolConfig> = ctx.client.admin_get("/warm-pools").await?;
            if barriers_satisfied(&state.rebuild.seed_barriers, &live_pools, rebuilt_map) {
                state.rebuild.seeded_disk_io_shapes.extend(pending_seeded);
                state.rebuild.seed_barriers.clear();
                ctx.save_state(state)?;
                break;
            }
            if Instant::now() >= deadline {
                return Err(CliError::Unsupported(
                    "timed out waiting for autoscaler to seed policy disk_io configs".into(),
                ));
            }
            tokio::time::sleep(POOL_POLL.min(SEED_BARRIER_WAIT)).await;
        }
    }
    Ok(seeded_keys)
}

fn upsert_barrier(
    state: &mut UpgradeState,
    shape: String,
    min_updated_at: Option<String>,
    replace: bool,
) -> bool {
    if !replace && state.rebuild.seed_barriers.iter().any(|b| b.shape == shape) {
        return false;
    }
    state.rebuild.seed_barriers.retain(|b| b.shape != shape);
    state.rebuild.seed_barriers.push(SeedBarrier {
        shape,
        min_updated_at,
    });
    true
}

fn policy_has_custom_disk_io(s: &SavedWarmPoolPolicy) -> bool {
    s.disk_io_source == Some(PolicyDiskIoSource::WarmPool)
        || s.disk_io_max_operations_per_sec
            .is_some_and(|v| v != DEFAULT_MAX_IOPS)
        || s.disk_io_max_bandwidth_mib_per_sec
            .is_some_and(|v| v != DEFAULT_MAX_BW_MIB_PER_SEC)
}

fn barriers_satisfied(
    barriers: &[SeedBarrier],
    live_pools: &[WireWarmPoolConfig],
    rebuilt_map: &BTreeMap<String, RebuiltTemplateRelease>,
) -> bool {
    barriers.iter().all(|b| {
        let Some(rebuilt) = b
            .shape
            .split_once(':')
            .and_then(|(t, _)| rebuilt_map.get(t))
        else {
            return true;
        };
        let min_ts = match b.min_updated_at.as_deref().map(str::parse::<Timestamp>) {
            Some(Ok(ts)) => Some(ts),
            Some(Err(_)) => return true,
            None => None,
        };
        live_pools.iter().any(|p| {
            p.matches_unencrypted(rebuilt.release_id, p.vcpu, p.memory_mib)
                && policy_shape_key(&p.template_name, p.vcpu, p.memory_mib) == b.shape
                && min_ts.is_none_or(|ts| p.updated_at.parse::<Timestamp>().is_ok_and(|t| t >= ts))
        })
    })
}

type PlannedSeed = (String, serde_json::Value, SavedWarmPoolPolicy);
type ShapeTriple = (String, u32, u32);
type PlanSeedsOut = (
    Vec<PlannedSeed>,
    BTreeSet<ShapeTriple>,
    BTreeMap<String, SeededDiskIo>,
);

fn plan_custom_disk_io_seeds(
    state: &UpgradeState,
    snap: &InitialSnapshot,
    rebuilt_map: &BTreeMap<String, RebuiltTemplateRelease>,
) -> Result<PlanSeedsOut, CliError> {
    if snap.custom_io.is_empty() {
        return Ok((Vec::new(), BTreeSet::new(), BTreeMap::new()));
    }
    let (max_iops, max_bw) = snap.disk_io_caps;
    let manuals_map = manual_pools_by_shape(&snap.pools, state, rebuilt_map);

    let mut grouped: BTreeMap<ShapeTriple, Vec<&CustomManualDiskIoEntry>> = BTreeMap::new();
    for row in &snap.custom_io {
        grouped
            .entry((row.template_name.clone(), row.vcpu, row.memory_mib))
            .or_default()
            .push(row);
    }

    let (mut planned, mut existing_barriers, mut pending_seeded) =
        (Vec::new(), BTreeSet::new(), BTreeMap::new());
    for ((tpl, vcpu, mem), rows) in grouped {
        let Some(rebuilt) = rebuilt_map.get(&tpl) else {
            continue;
        };
        for r in &rows {
            let (ops, bw) = r.limits();
            if ops == 0 || bw == 0 || ops > max_iops || bw > max_bw {
                return Err(CliError::Argument(format!(
                    "custom manual disk_io for {tpl}@{vcpu}x{mem} ({ops}/{bw}) out of range"
                )));
            }
        }
        let prior_hash = state
            .rebuild
            .prior_latest_releases
            .get(&tpl)
            .map(|s| s.content_hash);
        let Some((src, multi)) = manuals_map
            .get(&(tpl.clone(), vcpu, mem))
            .and_then(|m| pick_preferred_manual_pool(m, prior_hash).map(|s| (s, m.len() > 1)))
        else {
            continue;
        };
        let mut matched = BTreeSet::new();
        for r in &rows {
            if let Some(lim) = r.match_limits(src, multi)? {
                matched.insert(lim);
            }
        }
        let Some(&(ops, bw)) = matched.iter().next() else {
            continue;
        };
        if matched.len() > 1 {
            return Err(CliError::Argument(format!(
                "conflicting custom manual disk_io limits for {tpl}@{vcpu}x{mem}"
            )));
        }

        let key = policy_shape_key(&tpl, vcpu, mem);
        let desired = SeededDiskIo {
            release_id: rebuilt.release_id,
            max_iops: ops,
            max_bw_mib_per_sec: bw,
        };
        if let Some(repl) = snap.pools.iter().find(|p| {
            p.matches_unencrypted(rebuilt.release_id, vcpu, mem)
                && p.managed_by == WarmPoolOwner::Manual
        }) {
            if state.rebuild.seeded_disk_io_shapes.get(&key) == Some(&desired) {
                continue;
            }
            return Err(CliError::Unsupported(format!(
                "replacement pool {} for {key} is already manual without seeded disk_io ({ops}/{bw})",
                repl.id
            )));
        }
        pending_seeded.insert(key.clone(), desired);
        let existing = snap.policies.iter().find(|p| p.matches_fc(&tpl, vcpu, mem));
        if existing.is_some_and(|ex| {
            ex.spec.enabled
                && ex
                    .spec
                    .disk_io_max_operations_per_sec
                    .unwrap_or(DEFAULT_MAX_IOPS)
                    == ops
                && ex
                    .spec
                    .disk_io_max_bandwidth_mib_per_sec
                    .unwrap_or(DEFAULT_MAX_BW_MIB_PER_SEC)
                    == bw
        }) {
            existing_barriers.insert((tpl, vcpu, mem));
            continue;
        }
        let base = SavedWarmPoolPolicy {
            template_name: tpl,
            vcpu,
            memory_mib: mem,
            refill_per_tick: 1,
            max_warming_slots: 1,
            retain_releases: 1,
            ..SavedWarmPoolPolicy::default()
        };
        let restore = state
            .rebuild
            .pre_seed_warm_pool_policies
            .get(&key)
            .or_else(|| existing.map(|p| &p.spec))
            .cloned()
            .unwrap_or_else(|| base.clone());
        let enabled_ex = existing.filter(|p| p.spec.enabled);
        let seed_min = src
            .target_ready_slots
            .max(enabled_ex.map_or(0, |p| p.spec.min_ready_slots));
        let refill = src.refill_per_tick.max(1);
        let retain = enabled_ex.map_or(u32::from(prior_hash.is_some()) + 1, |p| {
            p.spec.retain_releases.saturating_add(1).max(2)
        });
        let seed = SavedWarmPoolPolicy {
            disk_mib: src.disk_mib,
            min_ready_slots: seed_min,
            max_ready_slots: seed_min,
            refill_per_tick: refill,
            max_warming_slots: src.max_warming_slots.max(refill),
            retain_releases: retain,
            enabled: true,
            ..base
        };
        planned.push((key, policy_upsert_json(&seed, Some((ops, bw))), restore));
    }
    Ok((planned, existing_barriers, pending_seeded))
}

fn excluded_pool_ids(state: &UpgradeState) -> BTreeSet<Uuid> {
    state
        .rebuild
        .pinned_autoscale_manual_pool_ids
        .iter()
        .chain(&state.rebuild.fenced_autoscale_pool_ids)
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
            let is_patched = |p: &&WireWarmPoolConfig| {
                p.template_release_id == r.release_id
                    && state.rebuild.patched_pool_ids.contains(&p.id)
            };
            if vec.iter().any(|p| !is_patched(p)) {
                vec.retain(|p| !is_patched(p));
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
        let m = prior_hash.is_some() && ContentHash::from_str(&p.content_hash).ok() == prior_hash;
        (
            m,
            p.created_at.parse::<Timestamp>().unwrap_or(Timestamp::MIN),
            p.id,
        )
    })
}

pub(super) async fn stage_replacement_pools(
    ctx: &RebuildCtx<'_>,
    state: &mut UpgradeState,
    mode: RebuildTemplatesModeArg,
    pools: &[WireWarmPoolConfig],
    policies: &[WireWarmPoolPolicy],
    rebuilt_map: &BTreeMap<String, RebuiltTemplateRelease>,
) -> Result<(Vec<PoolActionSummary>, Vec<WaitTarget>), CliError> {
    let excluded = excluded_pool_ids(state);
    let manuals_map = manual_pools_by_shape(pools, state, rebuilt_map);
    let mut stages = Vec::new();

    for ((tpl, vcpu, mem), candidates) in &manuals_map {
        let prior = state
            .rebuild
            .prior_latest_releases
            .get(tpl)
            .map(|s| s.content_hash);
        let (Some(rebuilt), Some(src)) = (
            rebuilt_map.get(tpl),
            pick_preferred_manual_pool(candidates, prior),
        ) else {
            continue;
        };
        let co_min = policies
            .iter()
            .find(|p| p.spec.enabled && p.matches_fc(tpl, *vcpu, *mem))
            .map_or(0, |p| p.spec.min_ready_slots);
        let target = src.target_ready_slots.max(co_min);
        let up = pool_upsert_json(
            rebuilt,
            (*vcpu, *mem, src.disk_mib),
            (target, src.refill_per_tick, src.max_warming_slots),
            Some(&src.namespace),
        );
        stages.push((
            PoolStageAction::CloneManual,
            (tpl.as_str(), *vcpu, *mem, target),
            StageExec::Upsert(up),
        ));
    }

    for s in policies
        .iter()
        .filter(|p| p.spec.enabled && p.runtime == "fc")
        .map(|p| &p.spec)
    {
        if !manuals_map.contains_key(&(s.template_name.clone(), s.vcpu, s.memory_mib))
            && let Some(rebuilt) = rebuilt_map.get(&s.template_name)
            && let Some((act, target, exec)) =
                stage_autoscale_policy(s, rebuilt, mode, pools, &excluded)
        {
            stages.push((
                act,
                (s.template_name.as_str(), s.vcpu, s.memory_mib, target),
                exec,
            ));
        }
    }

    let (mut actions, mut wait_targets) = (Vec::new(), Vec::new());
    for (action, (tpl, vcpu, mem, target), exec) in stages {
        let label = format!("{tpl}@{vcpu}x{mem}");
        let mut pool_id = None;
        if !ctx.dry_run {
            match &exec {
                StageExec::Upsert(req) => {
                    let c: WireWarmPoolConfig = ctx.client.admin_put("/warm-pools", req).await?;
                    pool_id = Some(c.id);
                    state.rebuild.patched_pool_ids.insert(c.id);
                    if action == PoolStageAction::PinAutoscaleManual {
                        state.rebuild.pinned_autoscale_manual_pool_ids.insert(c.id);
                    } else if action == PoolStageAction::UnfenceAutoscaleManual {
                        state.rebuild.fenced_autoscale_pool_ids.remove(&c.id);
                    }
                    ctx.save_state(state)?;
                    wait_targets
                        .extend((target > 0).then_some(WaitTarget::Pool(label, target, c.id)));
                }
                StageExec::WaitAutoscale(id) if target > 0 => {
                    wait_targets.push(WaitTarget::Autoscale(label, target, *id, vcpu, mem));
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
    let ex = pools
        .iter()
        .find(|p| p.matches_unencrypted(rebuilt.release_id, s.vcpu, s.memory_mib));
    let mk_upsert = |act, tgt, ns| {
        let up = pool_upsert_json(
            rebuilt,
            (s.vcpu, s.memory_mib, s.disk_mib),
            (tgt, s.refill_per_tick, s.max_warming_slots),
            ns,
        );
        Some((act, tgt, StageExec::Upsert(up)))
    };
    match mode {
        RebuildTemplatesModeArg::GuestKernel => mk_upsert(
            PoolStageAction::PinAutoscaleManual,
            ex.map_or(0, |p| p.target_ready_slots)
                .max(s.min_ready_slots),
            ex.map(|p| p.namespace.as_str()),
        ),
        RebuildTemplatesModeArg::LatestRefresh => {
            if let Some(row) = ex.filter(|p| {
                p.managed_by == WarmPoolOwner::Manual && (excluded.contains(&p.id) || !p.enabled)
            }) {
                return if s.min_ready_slots > 0 {
                    mk_upsert(
                        PoolStageAction::UnfenceAutoscaleManual,
                        s.min_ready_slots,
                        Some(&row.namespace),
                    )
                } else {
                    Some((
                        PoolStageAction::KeepZeroMinFencedDisabled,
                        0,
                        StageExec::Noop,
                    ))
                };
            }
            (s.min_ready_slots > 0).then_some((
                PoolStageAction::AwaitAutoscaler,
                s.min_ready_slots,
                StageExec::WaitAutoscale(rebuilt.release_id),
            ))
        }
    }
}

pub(super) async fn wait_for_replacement_pools(
    ctx: &RebuildCtx<'_>,
    mode: RebuildTemplatesModeArg,
    targets: &[WaitTarget],
    timeout: Duration,
) -> Result<(), CliError> {
    if targets.is_empty() {
        return Ok(());
    }
    let deadline = Instant::now() + timeout;
    loop {
        let pools: Vec<WireWarmPoolConfig> = ctx.client.admin_get("/warm-pools").await?;
        let pending: Vec<String> = targets
            .iter()
            .filter_map(|t| check_target(t, mode, &pools))
            .collect();
        if pending.is_empty() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            let dur = pplx_space_durations::format_simple_duration(timeout);
            return Err(CliError::Unsupported(format!(
                "timed out after {dur} waiting for replacement warm pools: {}",
                pending.join(", ")
            )));
        }
        tokio::time::sleep(POOL_POLL).await;
    }
}

fn check_target(
    t: &WaitTarget,
    mode: RebuildTemplatesModeArg,
    pools: &[WireWarmPoolConfig],
) -> Option<String> {
    let slots = |pred: &dyn Fn(&WireWarmPoolConfig) -> bool| {
        pools
            .iter()
            .find(|p| p.enabled && pred(p))
            .map_or(0, |p| p.ready_slots)
    };
    let (label, min, ready, detail) = match t {
        WaitTarget::Pool(l, min, id) => (l, *min, slots(&|p| p.id == *id), id.to_string()),
        WaitTarget::Autoscale(l, min, rel_id, vcpu, mem)
            if mode == RebuildTemplatesModeArg::LatestRefresh =>
        {
            let r = slots(&|p| p.matches_unencrypted(*rel_id, *vcpu, *mem));
            (l, *min, r, format!("autoscaler {rel_id}"))
        }
        WaitTarget::Autoscale(..) => return None,
    };
    (ready < min).then(|| format!("{label} ({detail}: {ready}/{min})"))
}
