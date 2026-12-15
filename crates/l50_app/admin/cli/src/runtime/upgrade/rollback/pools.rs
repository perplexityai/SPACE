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
        DisabledWarmPoolEntry, RetentionTagTouchEntry,
        RollbackOutcome::{Applied, Blocked, Conflict, Planned, Unchanged},
        RollbackReport, WarmPoolPolicyRollbackEntry, WarmPoolRollbackEntry,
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

fn push_warn(w: &mut Vec<String>, msg: String) {
    if !w.contains(&msg) {
        w.push(msg);
    }
}

fn ns_mismatch_msg(tpl: &TemplateName, rel_id: Uuid, saved_ns: &str, live_ns: &str) -> String {
    format!(
        "saved warm pool {tpl} ({rel_id}) recorded namespace {saved_ns:?}, which differs from cluster namespace {live_ns:?} and cannot be restored via warm-pool upsert"
    )
}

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
    for (s, _) in restorable.iter_mut().filter(|(s, _)| s.id.is_nil()) {
        if let Some(live) = find_matching_live_pool(s, live_pools) {
            s.id = live.id;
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
    let conflicted: BTreeSet<Uuid> = state.rollback_conflicted_pool_ids.iter().copied().collect();
    let mut seen = BTreeSet::new();
    let mut disabled: Vec<_> = state
        .recorded_candidate_pool_ids()
        .into_iter()
        .filter(|id| !keep_enabled.contains(id) && seen.insert(*id))
        .map(|id| {
            let live = by_id.get(&id).copied();
            let outcome = if live.is_some_and(needs_retire) {
                if conflicted.contains(&id) {
                    push_warn(
                        warnings,
                        format!(
                            "warm-pool config {id} changed concurrently in an earlier rollback; retire it manually or reset rollback state before retrying"
                        ),
                    );
                    Conflict
                } else {
                    Planned
                }
            } else {
                Unchanged
            };
            DisabledWarmPoolEntry {
                id,
                template_name: live.and_then(parse_tpl),
                outcome,
            }
        })
        .collect();
    disabled.extend(
        live_pools
            .iter()
            .filter(|l| {
                needs_retire(l)
                    && scope.release_ids.contains(&l.template_release_id)
                    && !saved_ids.contains(&l.id)
                    && !saved_rel_shapes.contains(&live_pool_shape(l))
                    && seen.insert(l.id)
            })
            .map(|l| DisabledWarmPoolEntry {
                id: l.id,
                template_name: parse_tpl(l),
                outcome: Planned,
            }),
    );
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
                warnings.push(ns_mismatch_msg(
                    &saved.template_name,
                    saved.template_release_id,
                    saved_ns,
                    live_ns,
                ));
                return WarmPoolRollbackEntry {
                    saved,
                    outcome: Blocked,
                    require_manual,
                    upsert: None,
                };
            }
            let matches = live.is_some_and(|l| saved.matches_live(l, require_manual));
            let upsert = (!matches).then(|| saved.to_rollback_upsert_body());
            let outcome = if matches { Unchanged } else { Planned };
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

/// Policy context used to decide whether an original warm-pool upsert could mirror onto a twin.
pub(super) struct TwinReenablePolicy<'a> {
    pub(super) target_environment: Option<EnvironmentReference>,
    pub(super) live_policy: Option<&'a UpgradePolicy>,
    pub(super) policy_plan: Option<&'a PolicyPlan>,
}

/// Refuse original warm-pool upserts that would mirror onto an executable candidate or unsaved twin.
pub(super) fn verify_no_twin_reenable_hazard(
    state: &UpgradeState,
    policy: TwinReenablePolicy<'_>,
    scope: &CandidatePoolScope,
    releases: &[WireTemplateRelease],
    warm_pools: &[WarmPoolRollbackEntry],
) -> Result<(), CliError> {
    let TwinReenablePolicy {
        target_environment,
        live_policy,
        policy_plan,
    } = policy;
    let target_blocked = target_environment.is_none_or(|t| match policy_plan {
        Some(p) => p.restored_states.get(&t) == Some(&PolicyEnvironmentState::Blocked),
        None => live_policy.is_some_and(|p| {
            p.environments
                .iter()
                .any(|e| e.environment_ref == t && e.state == PolicyEnvironmentState::Blocked)
        }),
    });
    let restored_default = policy_plan.map_or_else(
        || live_policy.and_then(|p| p.default_environment_ref),
        |p| p.restored_default,
    );
    let covered_shapes: BTreeSet<_> = warm_pools
        .iter()
        .filter(|e| !e.outcome.is_incomplete())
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
        let same_digest = |r: &&WireTemplateRelease| {
            r.id != orig_rel.id
                && r.template_name == orig_rel.template_name
                && strip_sha256(&r.content_hash) == digest
        };
        // Server `upsert_pool_config` mirrors only from a build's original release (`!release_is_twin`).
        // `twin_original` disqualifies any release that has an earlier row under the exact same hash
        // spelling and requires the chosen original to live in a different environment. Exempt
        // `orig_rel` only when it is untagged, has a known environment, has an earlier same-hash
        // release, and every other same-digest release is in a known distinct environment.
        let is_twin_local = orig_rel.tags.is_empty()
            && known_envs.get(&orig_rel.id).is_some_and(|orig_env| {
                orig_rel
                    .created_at
                    .parse::<Timestamp>()
                    .ok()
                    .is_some_and(|ts| {
                        let mut saw_earlier_same_hash = false;
                        for r in releases.iter().filter(|r| same_digest(r)) {
                            if known_envs.get(&r.id).is_none_or(|env| env == orig_env) {
                                return false;
                            }
                            if r.content_hash == orig_rel.content_hash {
                                let Ok(other_ts) = r.created_at.parse::<Timestamp>() else {
                                    return false;
                                };
                                if (other_ts, r.id) < (ts, orig_rel.id) {
                                    saw_earlier_same_hash = true;
                                }
                            }
                        }
                        saw_earlier_same_hash
                    })
            });
        if is_twin_local {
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
        if !has_default_release
            && !target_blocked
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
        let orig_in_default =
            restored_default.is_some_and(|def| known_envs.get(&orig_rel.id) == Some(&def));
        let shape = (entry.saved.vcpu, entry.saved.memory_mib);
        if let Some(twin) = releases.iter().find(|r| {
            same_digest(r)
                && !scope.release_ids.contains(&r.id)
                && !covered_shapes.contains(&(r.id, shape.0, shape.1))
                && (!orig_in_default
                    || known_envs
                        .get(&r.id)
                        .is_none_or(|env| Some(*env) == restored_default))
        }) {
            return Err(CliError::Unsupported(format!(
                "cannot restore warm pool on release {} ({}) because upserting it would mirror onto unsaved non-target twin release {}",
                orig_rel.id, orig_rel.template_name, twin.id
            )));
        }
    }
    Ok(())
}

fn digest_key(r: &WireTemplateRelease) -> (TemplateName, String) {
    (
        r.template_name.clone(),
        strip_sha256(&r.content_hash).into(),
    )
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
            active.insert(digest_key(r));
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
    /// Plan incumbent tag refreshes in ascending rank order and block unsafe retention shrinks.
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
        let mut bump = |tpl: &TemplateName, r: u32| {
            max_retain_by_tpl
                .entry(tpl.clone())
                .and_modify(|c| *c = (*c).max(r))
                .or_insert(r);
        };
        for p in effective_policies.iter().filter(|p| p.enabled) {
            bump(&p.template_name, p.retain_releases);
        }
        for lp in live_policies
            .iter()
            .filter(|lp| lp.runtime == "fc" && lp.enabled)
        {
            let saved = saved_by_key.get(&(&lp.template_name, lp.vcpu, lp.memory_mib));
            if !saved.is_some_and(|s| !s.enabled) {
                bump(
                    &lp.template_name,
                    saved.map_or(lp.retain_releases, |s| s.retain_releases),
                );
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
            .filter(|t| t.outcome == Planned)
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
                let key = digest_key(r);
                if matches!(t.outcome, Planned | Applied) {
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
            let key = digest_key(r);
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
            if entry.outcome == Planned
                && !all_candidate_release_ids.contains(&entry.saved.release_id)
                && max_retain_by_tpl.contains_key(&entry.saved.template_name)
                && let Some(r) = by_id.get(&entry.saved.release_id)
            {
                let key = digest_key(r);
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
            let key = digest_key(r);
            let has_pool = active_autoscale.contains(&key);
            let holds_latest = kept_by_digest
                .get(&key)
                .is_some_and(|(_, tag)| *tag == TemplateTag::latest());
            let ts = r.created_at.parse::<Timestamp>().ok();
            let rank = (has_pool, holds_latest, ts, r.id);
            rank_by_digest
                .entry(key)
                .and_modify(|c| *c = (*c).max(rank))
                .or_insert(rank);
        }
        let mut protected_digests: BTreeSet<(TemplateName, String)> = BTreeSet::new();
        for (tpl, &max_retain) in &max_retain_by_tpl {
            let mut candidates_for_touch: Vec<TouchCandidate> = kept_by_digest
                .iter()
                .map(|(k, (id, t))| (k, *id, t, None))
                .chain(
                    guard_by_digest
                        .iter()
                        .map(|(k, (i, id, t))| (k, *id, t, Some(*i))),
                )
                .filter_map(|(k, id, t, gi)| {
                    (&k.0 == tpl)
                        .then(|| {
                            rank_by_digest
                                .get(k)
                                .map(|&r| (k.clone(), r, id, t.clone(), gi))
                        })
                        .flatten()
                })
                .collect();
            candidates_for_touch.sort_by_key(|a| std::cmp::Reverse(a.1));
            candidates_for_touch.truncate(max_retain as usize);
            // Touch lowest-ranked first so `modified_at` preserves retention order.
            candidates_for_touch.reverse();
            let multi = candidates_for_touch.len() > 1;
            for (key, _, release_id, tag, guard_idx) in candidates_for_touch {
                protected_digests.insert(key.clone());
                if let Some(idx) = guard_idx
                    && let Some(slot) = self.temporary_template_tags.get_mut(idx)
                {
                    slot.outcome = Unchanged;
                    let msg = format!(
                        "retained guard tag {}:{} on release {} to keep it ahead of candidate release(s) in warm-pool retention; delete candidate releases before removing the tag",
                        slot.saved.template_name, slot.saved.tag, slot.saved.release_id
                    );
                    push_warn(&mut self.warnings, msg);
                }
                if refresh_incumbents
                    && (multi || force_re_touch || !bumped_in_step3.contains(&key))
                {
                    self.retention_tag_touches.push(RetentionTagTouchEntry {
                        template_name: tpl.clone(),
                        tag,
                        release_id,
                        outcome: Planned,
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
            .filter(|e| matches!(e.outcome, Planned | Applied | Unchanged))
            .map(|e| (e.saved.release_id, e.saved.tag.as_str()))
            .chain(
                self.template_tags
                    .iter()
                    .filter(|e| matches!(e.outcome, Planned | Applied | Unchanged))
                    .filter_map(|e| {
                        e.previous_release_id
                            .filter(|&prev| prev != e.saved.release_id)
                            .map(|prev| (prev, e.saved.tag.as_str()))
                    }),
            )
            .collect();
        for r in releases
            .iter()
            .filter(|r| is_fc(r) && non_twin_release_ids.contains(&r.id))
        {
            // Treat tagged candidates conservatively (`None`) since retained tags can advance `updated_at`.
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
            if !entry.saved.enabled || entry.upsert.is_none() {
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
                let key = digest_key(r);
                if protected_digests.contains(&key) {
                    continue;
                }
                let rank = (r.created_at.parse::<Timestamp>().ok(), r.id);
                // `RETAINED_POLICY_RELEASES` ranks each digest by its earliest
                // original release, so keep the minimum `(created_at, id)` (with
                // unparseable timestamps kept conservatively as `None`).
                untagged_map
                    .entry(d)
                    .and_modify(|c| {
                        if rank.0.is_none() || (c.0.is_some() && rank < *c) {
                            *c = rank;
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
                entry.outcome = Blocked;
                let msg = format!(
                    "warm-pool policy {} ({}vcpu/{}MiB) retention restore (retain_releases={}) is blocked because candidate release(s) outrank untagged incumbent release {}; tag the incumbent or delete candidate releases first",
                    entry.saved.template_name,
                    entry.saved.vcpu,
                    entry.saved.memory_mib,
                    entry.saved.retain_releases,
                    kth.1
                );
                push_warn(&mut self.warnings, msg);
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
            if entry.outcome == Planned
                && !all_candidate_release_ids.contains(&entry.saved.release_id)
                && let Some(r) = by_id.get(&entry.saved.release_id)
            {
                let key = digest_key(r);
                if failed_digests.contains(&key) {
                    entry.outcome = Unchanged;
                    fallback.push((key, entry.saved.release_id, entry.saved.tag.clone()));
                    let msg = format!(
                        "retained guard tag {}:{} on release {} after concurrent tag move prevented refreshing its replacement tag",
                        entry.saved.template_name, entry.saved.tag, entry.saved.release_id
                    );
                    push_warn(&mut self.warnings, msg);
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
    target_environment: Option<EnvironmentReference>,
    disabled_pools: &[DisabledWarmPoolEntry],
) -> Result<(), CliError> {
    let planned = disabled_pools
        .iter()
        .filter(|e| e.outcome == Planned)
        .map(|e| e.id);
    if state.record_inferred_candidates(planned) {
        if state.target_environment.is_none() {
            state.target_environment = target_environment;
        }
        store.save(state, lock)?;
    }
    Ok(())
}

pub(super) fn clear_inferred_candidate(
    store: &UpgradeStateStore,
    lock: Option<&StateFileLock>,
    state: &mut UpgradeState,
    pool_id: Uuid,
) -> Result<(), CliError> {
    let before = state.rollback_inferred_pool_ids.len() + state.rollback_conflicted_pool_ids.len();
    state.rollback_inferred_pool_ids.retain(|id| *id != pool_id);
    state
        .rollback_conflicted_pool_ids
        .retain(|id| *id != pool_id);
    if state.rollback_inferred_pool_ids.len() + state.rollback_conflicted_pool_ids.len() != before {
        store.save(state, lock)?;
    }
    Ok(())
}

pub(super) fn record_conflicted_candidate(
    store: &UpgradeStateStore,
    lock: Option<&StateFileLock>,
    state: &mut UpgradeState,
    pool_id: Uuid,
) -> Result<(), CliError> {
    let before_inf = state.rollback_inferred_pool_ids.len();
    state.rollback_inferred_pool_ids.retain(|id| *id != pool_id);
    let mut changed = state.rollback_inferred_pool_ids.len() != before_inf;
    if !state.rollback_conflicted_pool_ids.contains(&pool_id) {
        state.rollback_conflicted_pool_ids.push(pool_id);
        changed = true;
    }
    if changed {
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
    let settled: BTreeSet<Uuid> = disabled_pools
        .iter()
        .filter(|e| matches!(e.outcome, Applied | Unchanged))
        .map(|e| e.id)
        .collect();
    let before = state.rollback_inferred_pool_ids.len() + state.rollback_conflicted_pool_ids.len();
    state
        .rollback_inferred_pool_ids
        .retain(|id| !settled.contains(id));
    state
        .rollback_conflicted_pool_ids
        .retain(|id| !settled.contains(id));
    if state.rollback_inferred_pool_ids.len() + state.rollback_conflicted_pool_ids.len() != before {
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
                entry.outcome = Applied;
                applied = true;
            }
        }
        Ok(applied)
    }
    pub(super) async fn refresh_saved_warm_pools(
        &self,
        entries: &mut [WarmPoolRollbackEntry],
        refresh_tpls: &BTreeSet<TemplateName>,
        warnings: &mut Vec<String>,
    ) -> Result<(), CliError> {
        let refreshed: Vec<WarmPoolConfigResponse> =
            self.get_admin_json("/warm-pools", "warm pools").await?;
        let cluster_ns = refreshed
            .iter()
            .map(|p| p.namespace.as_str())
            .find(|ns| !ns.is_empty());
        for e in entries
            .iter_mut()
            .filter(|e| refresh_tpls.contains(&e.saved.template_name))
        {
            if !e.outcome.is_incomplete() && e.upsert.is_none() {
                let observed_ns = find_matching_live_pool(&e.saved, &refreshed)
                    .map(|l| l.namespace.as_str())
                    .or(cluster_ns);
                if let (Some(saved_ns), Some(live_ns)) = (e.saved.saved_namespace(), observed_ns)
                    && saved_ns != live_ns
                {
                    e.outcome = Blocked;
                    push_warn(
                        warnings,
                        ns_mismatch_msg(
                            &e.saved.template_name,
                            e.saved.template_release_id,
                            saved_ns,
                            live_ns,
                        ),
                    );
                } else if !matches_saved_warm_pool(&e.saved, e.require_manual, &refreshed) {
                    e.upsert = Some(e.saved.to_rollback_upsert_body());
                }
            }
        }
        Ok(())
    }
    pub(super) async fn sync_saved_warm_pools(
        &self,
        entries: &mut [WarmPoolRollbackEntry],
        warnings: &mut Vec<String>,
    ) -> Result<BTreeSet<TemplateName>, CliError> {
        let pools_url = warm_pools_url(&self.base_url);
        let mut upserted = BTreeSet::new();
        for entry in entries {
            if let Some(body) = entry.upsert.take() {
                let resp = self
                    .send_write(self.http.put(&pools_url).json(&body), None, WARM_POOL_CHECK)
                    .await?;
                let ns_mismatch = if let Some(saved_ns) = entry.saved.saved_namespace() {
                    let stored: WarmPoolConfigResponse =
                        serde_json::from_str(&resp).map_err(|err| {
                            CliError::Decode(format!(
                                "could not parse PUT /admin/api/v1/warm-pools response while verifying saved namespace {saved_ns}: {err}"
                            ))
                        })?;
                    (stored.namespace != saved_ns).then(|| (saved_ns.to_owned(), stored.namespace))
                } else {
                    None
                };
                if let Some((saved_ns, live_ns)) = ns_mismatch {
                    entry.outcome = Blocked;
                    push_warn(
                        warnings,
                        ns_mismatch_msg(
                            &entry.saved.template_name,
                            entry.saved.template_release_id,
                            &saved_ns,
                            &live_ns,
                        ),
                    );
                } else {
                    entry.outcome = Applied;
                    upserted.insert(entry.saved.template_name.clone());
                }
            }
        }
        Ok(upserted)
    }
}
