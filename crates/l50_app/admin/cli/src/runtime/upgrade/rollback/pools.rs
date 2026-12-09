//! Warm-pool retirement, candidate fencing, retention refresh, and baseline restore planning.

use std::collections::{BTreeMap, BTreeSet};

use jiff::Timestamp;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_template_model::{TemplateName, TemplateTag};
use uuid::Uuid;

use super::{
    ROLLBACK_CHECK, WARM_POOL_CHECK,
    plan::{
        CandidatePoolScope, PolicyPlan, WireTemplateRelease, find_matching_live_pool,
        live_pool_shape, matches_saved_warm_pool, pool_shape, strip_sha256,
    },
    report::{
        DisabledWarmPoolEntry, RetentionTagTouchEntry, RollbackOutcome, RollbackReport,
        WarmPoolPolicyRollbackEntry, WarmPoolRollbackEntry,
    },
};
use crate::{
    admin_client::{
        ADMIN_API_PREFIX, AdminClient, CliError, WarmPoolConfigOwner, WarmPoolConfigResponse,
        warm_pools_url,
    },
    runtime::upgrade::{
        PolicyEnvironmentState, UpgradePolicy, UpgradeState, UpgradeStateStore,
        records::{SavedWarmPoolPolicy, WireWarmPoolPolicy},
        state::StateFileLock,
    },
};

pub(super) fn plan_warm_pools(
    state: &UpgradeState,
    scope: &CandidatePoolScope,
    effective_policies: &[SavedWarmPoolPolicy],
    live_pools: &[WarmPoolConfigResponse],
    warnings: &mut Vec<String>,
) -> (Vec<DisabledWarmPoolEntry>, Vec<WarmPoolRollbackEntry>) {
    if !scope.allow_candidate_fences && !scope.standalone_release_ids.is_empty() {
        warnings.push(
            "skipped manual 0-slot candidate fences because an outgoing templates campaign from target to a non-blocked environment exists"
                .into(),
        );
    }
    let mut restorable =
        state.restorable_warm_pools(&scope.release_ids, effective_policies, warnings);
    for (saved, _) in &mut restorable {
        if saved.id.is_nil()
            && let Some(live) = find_matching_live_pool(saved, live_pools)
        {
            saved.id = live.id;
        }
    }
    let keep_enabled: BTreeSet<Uuid> = restorable
        .iter()
        .filter(|(p, _)| p.enabled && !p.id.is_nil())
        .map(|(p, _)| p.id)
        .collect();
    let saved_ids: BTreeSet<Uuid> = restorable
        .iter()
        .filter(|(p, _)| !p.id.is_nil())
        .map(|(p, _)| p.id)
        .collect();
    let saved_rel_shapes: BTreeSet<_> = restorable.iter().map(|(p, _)| pool_shape(p)).collect();
    let by_id: BTreeMap<Uuid, &WarmPoolConfigResponse> =
        live_pools.iter().map(|p| (p.id, p)).collect();

    let parse_tpl = |live: &WarmPoolConfigResponse| live.template_name.parse::<TemplateName>().ok();
    let needs_retire = |p: &WarmPoolConfigResponse| p.enabled || p.target_ready_slots > 0;
    let mut seen = BTreeSet::new();
    let mut disabled: Vec<_> = state
        .recorded_candidate_pool_ids()
        .into_iter()
        .filter(|id| !keep_enabled.contains(id) && seen.insert(*id))
        .map(|id| {
            let live = by_id.get(&id).copied();
            let outcome = if live.is_some_and(needs_retire) {
                RollbackOutcome::Planned
            } else {
                RollbackOutcome::Unchanged
            };
            DisabledWarmPoolEntry {
                id,
                template_name: live.and_then(parse_tpl),
                outcome,
            }
        })
        .collect();

    for live in live_pools {
        if needs_retire(live)
            && scope.release_ids.contains(&live.template_release_id)
            && !saved_ids.contains(&live.id)
            && !saved_rel_shapes.contains(&live_pool_shape(live))
            && seen.insert(live.id)
        {
            disabled.push(DisabledWarmPoolEntry {
                id: live.id,
                template_name: parse_tpl(live),
                outcome: RollbackOutcome::Planned,
            });
        }
    }

    let cluster_ns = live_pools
        .iter()
        .map(|p| p.namespace.as_str())
        .find(|ns| !ns.is_empty());
    let restored = restorable
        .into_iter()
        .map(|(saved, require_manual)| {
            let live = find_matching_live_pool(&saved, live_pools);
            let observed_ns = live.map(|l| l.namespace.as_str()).or(cluster_ns);
            if let (Some(saved_ns), Some(live_ns)) = (saved.saved_namespace(), observed_ns)
                && saved_ns != live_ns
            {
                warnings.push(format!(
                    "saved warm pool {} ({}) recorded namespace {saved_ns:?}, which differs from cluster namespace {live_ns:?} and cannot be restored via warm-pool upsert",
                    saved.template_name, saved.template_release_id
                ));
                return WarmPoolRollbackEntry {
                    saved,
                    outcome: RollbackOutcome::Blocked,
                    require_manual,
                    upsert: None,
                };
            }
            let matches = live.is_some_and(|l| saved.matches_live(l, require_manual));
            let upsert = (!matches).then(|| saved.to_rollback_upsert_body());
            let outcome = if matches {
                RollbackOutcome::Unchanged
            } else {
                RollbackOutcome::Planned
            };
            WarmPoolRollbackEntry {
                saved,
                outcome,
                require_manual,
                upsert,
            }
        })
        .collect();

    (disabled, restored)
}

/// Refuse warm-pool upserts on original releases when `--target` remains
/// executable after rollback and a candidate twin shares the digest without a
/// verified release in the restored default environment (`upsert_pool_config`
/// copies an original's config onto its resolved twin, re-enabling the twin).
#[allow(clippy::too_many_arguments)]
pub(super) fn verify_no_twin_reenable_hazard(
    state: &UpgradeState,
    target_environment: Option<EnvironmentReference>,
    live_policy: Option<&UpgradePolicy>,
    policy_plan: Option<&PolicyPlan>,
    scope: &CandidatePoolScope,
    releases: &[WireTemplateRelease],
    live_pools: &[WarmPoolConfigResponse],
    warm_pools: &[WarmPoolRollbackEntry],
) -> Result<(), CliError> {
    let target_blocked = target_environment.is_none_or(|target| match policy_plan {
        Some(plan) => plan.restored_states.get(&target) == Some(&PolicyEnvironmentState::Blocked),
        None => live_policy.is_some_and(|p| {
            p.environments
                .iter()
                .any(|e| e.environment_ref == target && e.state == PolicyEnvironmentState::Blocked)
        }),
    });
    let restored_default = match policy_plan {
        Some(plan) => plan.restored_default,
        None => live_policy.and_then(|p| p.default_environment_ref),
    };
    let covered_shapes: BTreeSet<(Uuid, u32, u32)> = warm_pools
        .iter()
        .map(|e| {
            (
                e.saved.template_release_id,
                e.saved.vcpu,
                e.saved.memory_mib,
            )
        })
        .collect();
    let known_envs = state.known_release_environments();
    let by_id: BTreeMap<Uuid, &WireTemplateRelease> = releases.iter().map(|r| (r.id, r)).collect();
    for entry in warm_pools {
        if entry.upsert.is_none() {
            continue;
        }
        let Some(orig_rel) = by_id.get(&entry.saved.template_release_id) else {
            continue;
        };
        let digest = strip_sha256(&orig_rel.content_hash);
        let orig_ts = orig_rel.created_at.parse::<Timestamp>().ok();
        let has_earlier = orig_ts.is_some_and(|ots| {
            releases.iter().any(|e| {
                e.id != orig_rel.id
                    && e.template_name == orig_rel.template_name
                    && e.content_hash == orig_rel.content_hash
                    && e.created_at
                        .parse::<Timestamp>()
                        .ok()
                        .is_some_and(|ets| (ets, e.id) < (ots, orig_rel.id))
            })
        });
        if orig_rel.tags.iter().all(|t| t.starts_with("sha256:")) && has_earlier {
            continue;
        }
        let has_default_release = restored_default.is_some_and(|def| {
            releases.iter().any(|r| {
                !scope.release_ids.contains(&r.id)
                    && r.template_name == orig_rel.template_name
                    && strip_sha256(&r.content_hash) == digest
                    && known_envs.get(&r.id) == Some(&def)
            })
        });
        if has_default_release {
            continue;
        }
        let same_digest = |r: &&WireTemplateRelease| {
            r.id != orig_rel.id
                && r.template_name == orig_rel.template_name
                && strip_sha256(&r.content_hash) == digest
        };
        if !target_blocked
            && entry.saved.enabled
            && let Some(target) = target_environment
            && let Some(twin) = releases
                .iter()
                .find(|r| same_digest(r) && scope.release_ids.contains(&r.id))
        {
            return Err(CliError::Unsupported(format!(
                "cannot restore enabled warm pool on release {} ({}) while target environment {target} remains executable and candidate twin release {} shares its digest (upserting the original pool would re-enable the retired twin); block {target} first or pass --default to restore policy with {target} blocked",
                orig_rel.id, orig_rel.template_name, twin.id
            )));
        }
        let shape = (entry.saved.vcpu, entry.saved.memory_mib);
        if let Some(twin) = releases.iter().find(|r| {
            same_digest(r)
                && !scope.release_ids.contains(&r.id)
                && !covered_shapes.contains(&(r.id, shape.0, shape.1))
                && live_pools.iter().any(|p| {
                    (p.template_release_id, p.vcpu, p.memory_mib) == (r.id, shape.0, shape.1)
                })
        }) {
            return Err(CliError::Unsupported(format!(
                "cannot restore warm pool on release {} ({}) because upserting it would mirror onto unsaved non-target twin release {}",
                orig_rel.id, orig_rel.template_name, twin.id
            )));
        }
    }
    Ok(())
}

fn is_fc(r: &WireTemplateRelease) -> bool {
    r.runtime.is_empty() || r.runtime == "fc"
}

pub(super) fn active_autoscale_digests(
    state: &UpgradeState,
    releases: &[WireTemplateRelease],
    live_pools: &[WarmPoolConfigResponse],
) -> BTreeSet<(TemplateName, String)> {
    let by_id: BTreeMap<Uuid, &WireTemplateRelease> = releases.iter().map(|r| (r.id, r)).collect();
    let mut active = BTreeSet::new();
    let mut mark = |rel_id: Uuid| {
        if let Some(r) = by_id.get(&rel_id) {
            active.insert((
                r.template_name.clone(),
                strip_sha256(&r.content_hash).into(),
            ));
        }
    };
    for p in live_pools {
        if p.managed_by == WarmPoolConfigOwner::Autoscaler && p.enabled {
            mark(p.template_release_id);
        }
    }
    for p in &state.saved_autoscaler_warm_pools {
        if p.enabled {
            mark(p.template_release_id);
        }
    }
    active
}

type ReleaseRank = (bool, bool, Option<Timestamp>, Uuid);
type TouchCandidate = (
    (TemplateName, String),
    ReleaseRank,
    Uuid,
    TemplateTag,
    Option<usize>,
);

impl RollbackReport {
    /// Plan incumbent tag refreshes in ascending rank order so sequential `PUT`s
    /// keep higher-ranked incumbents newer than lower-ranked ones, and block
    /// retention shrinks when an untagged incumbent would still be evicted by a
    /// surviving standalone candidate digest.
    pub(super) fn prepare_incumbent_retention_plan(
        &mut self,
        (non_twin_release_ids, all_candidate_release_ids): (&BTreeSet<Uuid>, &BTreeSet<Uuid>),
        releases: &[WireTemplateRelease],
        effective_policies: &[SavedWarmPoolPolicy],
        live_policies: &[WireWarmPoolPolicy],
        active_autoscale: &BTreeSet<(TemplateName, String)>,
        force_re_touch: bool,
    ) -> BTreeSet<(TemplateName, String)> {
        self.retention_tag_touches.clear();
        if non_twin_release_ids.is_empty() {
            return BTreeSet::new();
        }
        let saved_by_key: BTreeMap<(&TemplateName, u32, u32), &SavedWarmPoolPolicy> =
            effective_policies
                .iter()
                .map(|p| ((&p.template_name, p.vcpu, p.memory_mib), p))
                .collect();
        let mut max_retain_by_tpl: BTreeMap<TemplateName, u32> = BTreeMap::new();
        for p in effective_policies.iter().filter(|p| p.enabled) {
            max_retain_by_tpl
                .entry(p.template_name.clone())
                .and_modify(|cur| *cur = (*cur).max(p.retain_releases))
                .or_insert(p.retain_releases);
        }
        for lp in live_policies
            .iter()
            .filter(|lp| lp.runtime == "fc" && lp.enabled)
        {
            let key = (&lp.template_name, lp.vcpu, lp.memory_mib);
            if !saved_by_key.get(&key).is_some_and(|s| !s.enabled) {
                let target_retain = saved_by_key
                    .get(&key)
                    .map_or(lp.retain_releases, |s| s.retain_releases);
                max_retain_by_tpl
                    .entry(lp.template_name.clone())
                    .and_modify(|cur| *cur = (*cur).max(target_retain))
                    .or_insert(target_retain);
            }
        }
        let cand_tpls: BTreeSet<&TemplateName> = releases
            .iter()
            .filter(|r| is_fc(r) && non_twin_release_ids.contains(&r.id))
            .map(|r| &r.template_name)
            .collect();
        max_retain_by_tpl.retain(|tpl, _| cand_tpls.contains(tpl));
        if max_retain_by_tpl.is_empty() {
            return BTreeSet::new();
        }
        let refresh_incumbents = self.has_active_work();

        let by_id: BTreeMap<Uuid, &WireTemplateRelease> =
            releases.iter().map(|r| (r.id, r)).collect();
        let planned_temp: BTreeSet<(Uuid, String)> = self
            .temporary_template_tags
            .iter()
            .filter(|t| t.outcome == RollbackOutcome::Planned)
            .map(|t| (t.saved.release_id, t.saved.tag.as_str().to_owned()))
            .collect();
        let retargeted: BTreeSet<(TemplateName, String)> = self
            .template_tags
            .iter()
            .filter(|t| !t.outcome.is_incomplete())
            .map(|t| (t.saved.template_name.clone(), t.saved.tag.as_str().into()))
            .collect();

        let mut kept_by_digest: BTreeMap<(TemplateName, String), (Uuid, TemplateTag)> =
            BTreeMap::new();
        let mut bumped_in_step3: BTreeSet<(TemplateName, String)> = BTreeSet::new();
        let mut insert_kept = |key: (TemplateName, String), id: Uuid, tag: TemplateTag| {
            let prefer_latest = tag == TemplateTag::latest();
            match kept_by_digest.get_mut(&key) {
                Some(cur) if prefer_latest && cur.1 != TemplateTag::latest() => *cur = (id, tag),
                Some(_) => {}
                None => {
                    kept_by_digest.insert(key, (id, tag));
                }
            }
        };

        for t in &self.template_tags {
            if !t.outcome.is_incomplete()
                && !all_candidate_release_ids.contains(&t.saved.release_id)
                && max_retain_by_tpl.contains_key(&t.saved.template_name)
                && let Some(r) = by_id.get(&t.saved.release_id)
            {
                let key = (
                    r.template_name.clone(),
                    strip_sha256(&r.content_hash).into(),
                );
                if matches!(
                    t.outcome,
                    RollbackOutcome::Planned | RollbackOutcome::Applied
                ) {
                    bumped_in_step3.insert(key.clone());
                }
                insert_kept(key, t.saved.release_id, t.saved.tag.clone());
            }
        }
        for r in releases.iter().filter(|r| {
            is_fc(r)
                && !all_candidate_release_ids.contains(&r.id)
                && max_retain_by_tpl.contains_key(&r.template_name)
        }) {
            let key = (
                r.template_name.clone(),
                strip_sha256(&r.content_hash).into(),
            );
            for raw in &r.tags {
                if !raw.starts_with("sha256:")
                    && !planned_temp.contains(&(r.id, raw.clone()))
                    && !retargeted.contains(&(r.template_name.clone(), raw.clone()))
                    && let Ok(tag) = raw.parse::<TemplateTag>()
                {
                    insert_kept(key.clone(), r.id, tag);
                }
            }
        }

        let mut guard_by_digest: BTreeMap<(TemplateName, String), (usize, Uuid, TemplateTag)> =
            BTreeMap::new();
        for (idx, entry) in self.temporary_template_tags.iter().enumerate() {
            if entry.outcome == RollbackOutcome::Planned
                && !all_candidate_release_ids.contains(&entry.saved.release_id)
                && max_retain_by_tpl.contains_key(&entry.saved.template_name)
                && let Some(r) = by_id.get(&entry.saved.release_id)
            {
                let key = (
                    r.template_name.clone(),
                    strip_sha256(&r.content_hash).into(),
                );
                if !kept_by_digest.contains_key(&key) {
                    guard_by_digest.entry(key).or_insert((
                        idx,
                        entry.saved.release_id,
                        entry.saved.tag.clone(),
                    ));
                }
            }
        }

        let mut rank_by_digest: BTreeMap<(TemplateName, String), ReleaseRank> = BTreeMap::new();
        for r in releases.iter().filter(|r| {
            is_fc(r)
                && !all_candidate_release_ids.contains(&r.id)
                && max_retain_by_tpl.contains_key(&r.template_name)
        }) {
            let key = (
                r.template_name.clone(),
                strip_sha256(&r.content_hash).into(),
            );
            let has_pool = active_autoscale.contains(&key);
            let holds_latest = kept_by_digest
                .get(&key)
                .is_some_and(|(_, tag)| *tag == TemplateTag::latest());
            let ts = r.created_at.parse::<Timestamp>().ok();
            let rank = (has_pool, holds_latest, ts, r.id);
            rank_by_digest
                .entry(key)
                .and_modify(|cur| {
                    if rank > *cur {
                        *cur = rank;
                    }
                })
                .or_insert(rank);
        }

        let mut protected_digests: BTreeSet<(TemplateName, String)> = BTreeSet::new();
        for (tpl, &max_retain) in &max_retain_by_tpl {
            let mut candidates_for_touch: Vec<TouchCandidate> = Vec::new();
            for (key, (id, tag)) in &kept_by_digest {
                if &key.0 == tpl
                    && let Some(&rank) = rank_by_digest.get(key)
                {
                    candidates_for_touch.push((key.clone(), rank, *id, tag.clone(), None));
                }
            }
            for (key, (idx, id, tag)) in &guard_by_digest {
                if &key.0 == tpl
                    && let Some(&rank) = rank_by_digest.get(key)
                {
                    candidates_for_touch.push((key.clone(), rank, *id, tag.clone(), Some(*idx)));
                }
            }
            candidates_for_touch.sort_by_key(|a| std::cmp::Reverse(a.1));
            candidates_for_touch.truncate(max_retain as usize);
            // Touch lowest-ranked first and highest-ranked last so `modified_at`
            // strictly preserves pre-refresh retention order.
            candidates_for_touch.reverse();
            let multi = candidates_for_touch.len() > 1;
            for (key, _, release_id, tag, guard_idx) in candidates_for_touch {
                protected_digests.insert(key.clone());
                if let Some(idx) = guard_idx
                    && let Some(slot) = self.temporary_template_tags.get_mut(idx)
                {
                    slot.outcome = RollbackOutcome::Unchanged;
                    let msg = format!(
                        "retained guard tag {}:{} on release {} to keep it ahead of candidate release(s) in warm-pool retention; delete candidate releases before removing the tag",
                        slot.saved.template_name, slot.saved.tag, slot.saved.release_id
                    );
                    self.push_warning(msg);
                }
                if refresh_incumbents
                    && (multi || force_re_touch || !bumped_in_step3.contains(&key))
                {
                    self.retention_tag_touches.push(RetentionTagTouchEntry {
                        template_name: tpl.clone(),
                        tag,
                        release_id,
                        outcome: RollbackOutcome::Planned,
                        digest_key: key,
                    });
                }
            }
        }

        self.block_unprotected_retention_policies(
            non_twin_release_ids,
            all_candidate_release_ids,
            releases,
            &protected_digests,
        );
        protected_digests
    }

    pub(super) fn block_unprotected_retention_policies(
        &mut self,
        non_twin_release_ids: &BTreeSet<Uuid>,
        all_candidate_release_ids: &BTreeSet<Uuid>,
        releases: &[WireTemplateRelease],
        protected_digests: &BTreeSet<(TemplateName, String)>,
    ) {
        let mut cand_ranks_by_tpl: BTreeMap<
            &TemplateName,
            BTreeMap<&str, (Option<Timestamp>, Uuid)>,
        > = BTreeMap::new();
        let removed_tags: BTreeSet<(Uuid, &str)> = self
            .temporary_template_tags
            .iter()
            .filter(|e| e.outcome == RollbackOutcome::Planned)
            .map(|e| (e.saved.release_id, e.saved.tag.as_str()))
            .collect();
        for r in releases
            .iter()
            .filter(|r| is_fc(r) && non_twin_release_ids.contains(&r.id))
        {
            // Retained tags can advance `GREATEST(created_at, MAX(tag.updated_at))` on the
            // server; without per-tag `updated_at` in the list payload, treat tagged candidates
            // conservatively as unknown (`None`) so retention shrinks block rather than evict.
            let has_retained_tag = r
                .tags
                .iter()
                .any(|t| !removed_tags.contains(&(r.id, t.as_str())));
            let ts = (!has_retained_tag)
                .then(|| r.created_at.parse::<Timestamp>().ok())
                .flatten();
            let rank = (ts, r.id);
            cand_ranks_by_tpl
                .entry(&r.template_name)
                .or_default()
                .entry(strip_sha256(&r.content_hash))
                .and_modify(|cur| {
                    if cur.0.is_some() && (rank.0.is_none() || rank > *cur) {
                        *cur = rank;
                    }
                })
                .or_insert(rank);
        }

        for entry in &mut self.warm_pool_policies {
            if !entry.saved.enabled {
                continue;
            }
            let Some(cand_map) = cand_ranks_by_tpl.get(&entry.saved.template_name) else {
                continue;
            };
            let protected_count = protected_digests
                .iter()
                .filter(|(tpl, _)| tpl == &entry.saved.template_name)
                .count() as u32;
            if protected_count >= entry.saved.retain_releases {
                continue;
            }
            let mut untagged_map: BTreeMap<&str, (Option<Timestamp>, Uuid)> = BTreeMap::new();
            for r in releases.iter().filter(|r| {
                is_fc(r)
                    && r.template_name == entry.saved.template_name
                    && !all_candidate_release_ids.contains(&r.id)
            }) {
                let d = strip_sha256(&r.content_hash);
                let key = (r.template_name.clone(), d.to_owned());
                if protected_digests.contains(&key) {
                    continue;
                }
                let rank = (r.created_at.parse::<Timestamp>().ok(), r.id);
                untagged_map
                    .entry(d)
                    .and_modify(|cur| {
                        if rank > *cur {
                            *cur = rank;
                        }
                    })
                    .or_insert(rank);
            }
            let mut untagged_ranks: Vec<_> = untagged_map.into_values().collect();
            untagged_ranks.sort_by_key(|a| std::cmp::Reverse(*a));
            let remaining_slots = entry.saved.retain_releases - protected_count;
            let needed = untagged_ranks.len().min(remaining_slots as usize);
            let Some(&kth) = needed.checked_sub(1).and_then(|i| untagged_ranks.get(i)) else {
                continue;
            };
            let cands_ahead = cand_map
                .values()
                .filter(|&&(cts, cid)| match (cts, kth.0) {
                    (Some(c), Some(i)) => (c, cid) > (i, kth.1),
                    _ => true,
                })
                .count() as u32;
            let allowed_cands_ahead = remaining_slots - (needed as u32) + 1;
            if cands_ahead >= allowed_cands_ahead {
                entry.upsert = None;
                entry.outcome = RollbackOutcome::Blocked;
                let msg = format!(
                    "warm-pool policy {} ({}vcpu/{}MiB) retention restore (retain_releases={}) is blocked because candidate release(s) outrank untagged incumbent release {}; tag the incumbent or delete candidate releases first",
                    entry.saved.template_name,
                    entry.saved.vcpu,
                    entry.saved.memory_mib,
                    entry.saved.retain_releases,
                    kth.1
                );
                if !self.warnings.contains(&msg) {
                    self.warnings.push(msg);
                }
            }
        }
    }

    pub(super) fn preserve_guards_after_touch_conflict(
        &mut self,
        all_candidate_release_ids: &BTreeSet<Uuid>,
        releases: &[WireTemplateRelease],
        failed_digests: &BTreeSet<(TemplateName, String)>,
    ) -> Vec<((TemplateName, String), Uuid, TemplateTag)> {
        if failed_digests.is_empty() {
            return Vec::new();
        }
        let by_id: BTreeMap<Uuid, &WireTemplateRelease> =
            releases.iter().map(|r| (r.id, r)).collect();
        let mut fallback = Vec::new();
        for entry in &mut self.temporary_template_tags {
            if entry.outcome == RollbackOutcome::Planned
                && !all_candidate_release_ids.contains(&entry.saved.release_id)
                && let Some(r) = by_id.get(&entry.saved.release_id)
            {
                let key = (
                    r.template_name.clone(),
                    strip_sha256(&r.content_hash).into(),
                );
                if failed_digests.contains(&key) {
                    entry.outcome = RollbackOutcome::Unchanged;
                    fallback.push((key, entry.saved.release_id, entry.saved.tag.clone()));
                    let msg = format!(
                        "retained guard tag {}:{} on release {} after concurrent tag move prevented refreshing its replacement tag",
                        entry.saved.template_name, entry.saved.tag, entry.saved.release_id
                    );
                    if !self.warnings.contains(&msg) {
                        self.warnings.push(msg);
                    }
                }
            }
        }
        fallback
    }
}

pub(super) fn record_inferred_candidates(
    store: &UpgradeStateStore,
    lock: Option<&StateFileLock>,
    state: &mut UpgradeState,
    disabled_pools: &[DisabledWarmPoolEntry],
) -> Result<(), CliError> {
    let planned = disabled_pools
        .iter()
        .filter(|e| e.outcome == RollbackOutcome::Planned)
        .map(|e| e.id);
    if state.record_inferred_candidates(planned) {
        store.save(state, lock)?;
    }
    Ok(())
}

pub(super) fn clear_retired_inferred_candidates(
    store: &UpgradeStateStore,
    lock: Option<&StateFileLock>,
    state: &mut UpgradeState,
    disabled_pools: &[DisabledWarmPoolEntry],
) -> Result<(), CliError> {
    if state.rollback_inferred_pool_ids.is_empty() {
        return Ok(());
    }
    let settled: BTreeSet<Uuid> = disabled_pools
        .iter()
        .filter(|e| {
            matches!(
                e.outcome,
                RollbackOutcome::Applied | RollbackOutcome::Unchanged
            )
        })
        .map(|e| e.id)
        .collect();
    let before = state.rollback_inferred_pool_ids.len();
    state
        .rollback_inferred_pool_ids
        .retain(|id| !settled.contains(id));
    if state.rollback_inferred_pool_ids.len() != before {
        store.save(state, lock)?;
    }
    Ok(())
}

impl AdminClient {
    pub(super) async fn apply_warm_pool_policies(
        &self,
        entries: &mut [WarmPoolPolicyRollbackEntry],
        early_only: bool,
    ) -> Result<bool, CliError> {
        let policies_url = format!("{}{ADMIN_API_PREFIX}/warm-pool-policies", self.base_url);
        let mut applied = false;
        for entry in entries {
            if (!early_only || !entry.defer_until_fenced)
                && let Some(body) = entry.upsert.take()
            {
                let req = self.http.put(&policies_url).json(&body);
                self.send_write(req, None, ROLLBACK_CHECK).await?;
                entry.outcome = RollbackOutcome::Applied;
                applied = true;
            }
        }
        Ok(applied)
    }

    pub(super) async fn sync_saved_warm_pools(
        &self,
        entries: &mut [WarmPoolRollbackEntry],
        warnings: &mut Vec<String>,
        refresh: bool,
    ) -> Result<BTreeSet<TemplateName>, CliError> {
        if refresh && !entries.is_empty() {
            let refreshed: Vec<WarmPoolConfigResponse> =
                self.get_admin_json("/warm-pools", "warm pools").await?;
            for entry in entries.iter_mut() {
                if !entry.outcome.is_incomplete()
                    && entry.upsert.is_none()
                    && !matches_saved_warm_pool(&entry.saved, entry.require_manual, &refreshed)
                {
                    entry.upsert = Some(entry.saved.to_rollback_upsert_body());
                }
            }
        }
        let pools_url = warm_pools_url(&self.base_url);
        let mut upserted = BTreeSet::new();
        for entry in entries {
            if let Some(body) = entry.upsert.take() {
                let resp = self
                    .send_write(self.http.put(&pools_url).json(&body), None, WARM_POOL_CHECK)
                    .await?;
                let ns_mismatch = if let Some(saved_ns) = entry.saved.saved_namespace() {
                    serde_json::from_str::<WarmPoolConfigResponse>(&resp)
                        .ok()
                        .filter(|live| live.namespace != saved_ns)
                        .map(|live| (saved_ns.to_owned(), live.namespace))
                } else {
                    None
                };
                if let Some((saved_ns, live_ns)) = ns_mismatch {
                    entry.outcome = RollbackOutcome::Blocked;
                    let msg = format!(
                        "saved warm pool {} ({}) recorded namespace {saved_ns:?}, which differs from cluster namespace {live_ns:?} and cannot be restored via warm-pool upsert",
                        entry.saved.template_name, entry.saved.template_release_id
                    );
                    if !warnings.contains(&msg) {
                        warnings.push(msg);
                    }
                } else {
                    entry.outcome = RollbackOutcome::Applied;
                    upserted.insert(entry.saved.template_name.clone());
                }
            }
        }
        Ok(upserted)
    }
}
