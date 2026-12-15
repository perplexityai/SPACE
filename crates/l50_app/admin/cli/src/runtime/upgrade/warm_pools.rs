//! `space-admin-cli runtime upgrade retire-warm-pools`: non-cascading retirement
//! of pre-upgrade warm-pool configs via `POST /admin/api/v1/warm-pools/{id}:retire`,
//! preserving active target twins, persisting pre-retirement sizing in the local
//! `0600` rollback state file, and polling unclaimed retired slots to `0`.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use comfy_table::{Table, presets::UTF8_FULL_CONDENSED};
use pplx_space_execution_spec::EnvironmentReference;
use serde::Serialize;
use uuid::Uuid;

use super::{
    UpgradeState, render_output, short_ref,
    support::{
        OpenedUpgradeTarget, PRE_WRITE_TIMEOUT, PoolShapeKey, SavedWarmPoolConfig, UpgradeDeadline,
        WireTemplateRelease, build_key, campaign_sources_match, extend_unique,
        mark_warm_pools_retired, missing_baseline_reason, pool_shape_key, population_counts,
        record_saved_warm_pools, release_tags_sig, same_release_population, saved_pool_shape_key,
        target_twins_confirmed, to_saved_config, warm_pools_sig,
    },
};
use crate::{
    admin_client::{
        ADMIN_API_PREFIX, AdminClient, CliError, WarmPoolConfigOwner, WarmPoolConfigResponse,
        warm_pool_retire_url,
    },
    cli::RuntimeUpgradeRetireWarmPoolsArgs,
};

mod drain;
#[cfg(test)]
mod drain_tests;

use self::drain::{
    DrainGateSpec, count_open_retired_slots, evaluate_drain_gate, wait_for_drain_gate_with,
};

const WARM_POOL_CHECK: &str = "warm-pool list";

pub(super) type PreservedTwinMap = BTreeMap<Uuid, Vec<(Option<Uuid>, PoolShapeKey)>>;

fn pool_label(row: &WarmPoolConfigResponse) -> String {
    format!(
        "{}@{} ({}x{} MiB)",
        row.template_name,
        short_ref(&row.content_hash),
        row.vcpu,
        row.memory_mib
    )
}

fn to_retired_entry(
    row: &WarmPoolConfigResponse,
    replacement_twin_pool_id: Option<Uuid>,
) -> RetiredPoolEntry {
    RetiredPoolEntry {
        id: row.id,
        template_release_id: row.template_release_id,
        template_name: row.template_name.clone(),
        content_hash: row.content_hash.clone(),
        vcpu: row.vcpu,
        memory_mib: row.memory_mib,
        disk_mib: row.disk_mib,
        prior_target_ready_slots: row.target_ready_slots,
        replacement_twin_pool_id,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PoolOrigin {
    TargetTwin,
    PostCutoverBuild,
    PreUpgradeSource,
    Unverified(&'static str),
}

#[derive(Clone, Debug, Serialize)]
struct RetiredPoolEntry {
    id: Uuid,
    template_release_id: Uuid,
    template_name: String,
    content_hash: String,
    vcpu: u32,
    memory_mib: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    disk_mib: Option<u32>,
    prior_target_ready_slots: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    replacement_twin_pool_id: Option<Uuid>,
}

#[derive(Debug, Serialize)]
pub(super) struct RetireWarmPoolsReport {
    completed: bool,
    dry_run: bool,
    drain_verified: bool,
    to_environment_ref: EnvironmentReference,
    source_environments: Vec<EnvironmentReference>,
    retired_pool_ids: Vec<Uuid>,
    preserved_twin_pool_ids: Vec<Uuid>,
    retired_pools: Vec<RetiredPoolEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    open_retired_slots: Option<u32>,
    warnings: Vec<String>,
    gate_failures: Vec<String>,
}

#[cfg(test)]
impl RetireWarmPoolsReport {
    pub(super) fn empty_for_test(to: EnvironmentReference) -> Self {
        Self {
            completed: false,
            dry_run: false,
            drain_verified: false,
            to_environment_ref: to,
            source_environments: Vec::new(),
            retired_pool_ids: Vec::new(),
            preserved_twin_pool_ids: Vec::new(),
            retired_pools: Vec::new(),
            open_retired_slots: None,
            warnings: Vec::new(),
            gate_failures: Vec::new(),
        }
    }
}

fn resolve_source_environments(
    explicit_from: &[EnvironmentReference],
    to: EnvironmentReference,
    state: &UpgradeState,
) -> Vec<EnvironmentReference> {
    let mut out = Vec::new();
    if !explicit_from.is_empty() {
        extend_unique(&mut out, explicit_from.iter().copied());
        return out;
    }
    extend_unique(
        &mut out,
        state
            .campaign
            .source_environments
            .iter()
            .copied()
            .filter(|&env| env != to),
    );
    if out.is_empty()
        && let Some(base_default) = state
            .baseline_policy
            .as_ref()
            .and_then(|b| b.default_environment_ref)
        && base_default != to
    {
        extend_unique(&mut out, [base_default]);
    }
    out
}

const UNCONFIRMED_TWIN_ENV: &str = "target twin environment cannot be confirmed because non-target template releases changed since baseline";

pub(super) fn classify_pool_origins(
    pools: &[WarmPoolConfigResponse],
    releases: &[WireTemplateRelease],
    state: &UpgradeState,
    sources: &[EnvironmentReference],
    (source_in_use, other_in_use, non_target_releases): (u64, u64, u64),
    (release_stable, population_stable): (bool, bool),
) -> BTreeMap<Uuid, PoolOrigin> {
    let base = state.campaign.baseline.as_ref();
    let campaign_sources_ok = campaign_sources_match(state, sources);
    let target_confirmed = target_twins_confirmed(
        (releases, pools),
        state,
        sources,
        (non_target_releases, release_stable),
    );
    let base_rels = base.map_or(&[][..], |b| &b.release_ids);
    let base_build_keys = base.map_or(&[][..], |b| &b.build_keys);
    let exclusively_on_sources = base.is_some_and(|b| b.exclusively_on_sources);
    let (twin_rels, twin_pools) = (
        &state.campaign.twin_release_ids,
        &state.created_warm_pool_ids,
    );
    let release_by_id: BTreeMap<Uuid, &WireTemplateRelease> =
        releases.iter().map(|r| (r.id, r)).collect();

    let mut twin_build_keys = BTreeSet::new();
    if target_confirmed {
        for r in releases
            .iter()
            .filter(|r| !base_rels.contains(&r.id) && twin_rels.contains(&r.id))
        {
            twin_build_keys.extend(build_key(r.template_name.as_str(), &r.content_hash));
        }
        for p in pools.iter().filter(|p| {
            !base_rels.contains(&p.template_release_id)
                && (twin_rels.contains(&p.template_release_id) || twin_pools.contains(&p.id))
        }) {
            twin_build_keys.extend(build_key(&p.template_name, &p.content_hash));
        }
    }

    let (mut out, mut post_baseline_ids, mut ambiguous_ids) =
        (BTreeMap::new(), Vec::new(), Vec::new());
    for pool in pools {
        let rid = pool.template_release_id;
        let zero_source_active = pool.enabled && population_stable && source_in_use == 0;
        if other_in_use > 0 {
            out.insert(
                pool.id,
                PoolOrigin::Unverified(
                    "cluster has in-use template releases outside --from and --to",
                ),
            );
            continue;
        }
        let is_untagged_base_build = !base_rels.contains(&rid)
            && release_by_id.get(&rid).is_some_and(|r| r.tags.is_empty())
            && build_key(&pool.template_name, &pool.content_hash)
                .as_ref()
                .is_some_and(|k| base_build_keys.contains(k));
        if !base_rels.contains(&rid)
            && (twin_pools.contains(&pool.id)
                || twin_rels.contains(&rid)
                || (campaign_sources_ok && is_untagged_base_build))
            && (target_confirmed || zero_source_active)
        {
            out.insert(pool.id, PoolOrigin::TargetTwin);
            continue;
        }
        if zero_source_active {
            out.insert(pool.id, PoolOrigin::PostCutoverBuild);
            continue;
        }
        if base.is_none() || !campaign_sources_ok {
            out.insert(
                pool.id,
                PoolOrigin::Unverified(missing_baseline_reason(campaign_sources_ok)),
            );
            continue;
        }

        let bkey = build_key(&pool.template_name, &pool.content_hash);
        if !base_rels.contains(&rid) {
            let is_untagged = release_by_id.get(&rid).is_some_and(|r| r.tags.is_empty());
            if is_untagged && bkey.as_ref().is_some_and(|k| base_build_keys.contains(k)) {
                let origin = if target_confirmed {
                    PoolOrigin::TargetTwin
                } else {
                    PoolOrigin::Unverified(UNCONFIRMED_TWIN_ENV)
                };
                out.insert(pool.id, origin);
            } else if pool.enabled {
                post_baseline_ids.push(pool.id);
            } else if target_confirmed {
                out.insert(pool.id, PoolOrigin::PostCutoverBuild);
            } else {
                out.insert(
                    pool.id,
                    PoolOrigin::Unverified(
                        "disabled post-baseline warm-pool environment cannot be verified",
                    ),
                );
            }
        } else if exclusively_on_sources
            || bkey.as_ref().is_some_and(|k| twin_build_keys.contains(k))
        {
            out.insert(pool.id, PoolOrigin::PreUpgradeSource);
        } else if pool.enabled {
            ambiguous_ids.push(pool.id);
        } else {
            out.insert(
                pool.id,
                PoolOrigin::Unverified(
                    "disabled pre-campaign warm-pool environment cannot be verified",
                ),
            );
        }
    }

    if !post_baseline_ids.is_empty() || !ambiguous_ids.is_empty() {
        // Every enabled warm pool marks its release `in_use` under its bound
        // environment in `/runtime-environments/population`, so when all
        // `source_in_use` releases are already accounted for by enabled
        // `PreUpgradeSource` pools (with `other_in_use == 0`), no remaining
        // enabled pool can be bound to `--from`.
        let known_source_releases: BTreeSet<Uuid> = pools
            .iter()
            .filter(|p| p.enabled && out.get(&p.id) == Some(&PoolOrigin::PreUpgradeSource))
            .map(|p| p.template_release_id)
            .collect();
        let all_source_accounted =
            population_stable && known_source_releases.len() as u64 == source_in_use;
        let post_origin = if all_source_accounted {
            PoolOrigin::PostCutoverBuild
        } else {
            PoolOrigin::Unverified(
                "post-baseline warm-pool environment cannot be verified while --from has unaccounted in-use releases; re-run `space-admin-cli runtime upgrade campaign`",
            )
        };
        for id in post_baseline_ids {
            out.insert(id, post_origin);
        }
        let ambig_origin = if all_source_accounted {
            PoolOrigin::PostCutoverBuild
        } else {
            PoolOrigin::Unverified(
                "pre-campaign pool has no campaign twin and non-source releases existed before the campaign",
            )
        };
        for id in ambiguous_ids {
            out.insert(id, ambig_origin);
        }
    }
    out
}

struct RetirementPlan<'a> {
    preserved_twin_ids: Vec<Uuid>,
    to_retire: Vec<(&'a WarmPoolConfigResponse, Option<Uuid>)>,
    gate_failures: Vec<String>,
}

fn plan_retirement<'a>(
    pools: &'a [WarmPoolConfigResponse],
    origins: &BTreeMap<Uuid, PoolOrigin>,
    saved_warm_pools: &[SavedWarmPoolConfig],
    allow_twinless_disable: bool,
) -> RetirementPlan<'a> {
    let mut target_twins_by_shape: BTreeMap<_, Vec<&WarmPoolConfigResponse>> = BTreeMap::new();
    let mut preserved_twin_ids = Vec::new();
    extend_unique(
        &mut preserved_twin_ids,
        saved_warm_pools
            .iter()
            .filter(|s| s.retired)
            .filter_map(|s| s.replacement_twin_pool_id),
    );
    for row in pools {
        if row.managed_by == WarmPoolConfigOwner::Manual
            && origins.get(&row.id) == Some(&PoolOrigin::TargetTwin)
        {
            target_twins_by_shape
                .entry(pool_shape_key(row))
                .or_default()
                .push(row);
        }
    }

    let (mut to_retire, mut gate_failures) = (Vec::new(), Vec::new());
    for row in pools
        .iter()
        .filter(|r| r.enabled && r.managed_by == WarmPoolConfigOwner::Manual)
    {
        let label = pool_label(row);
        match origins
            .get(&row.id)
            .copied()
            .unwrap_or(PoolOrigin::Unverified(
                "warm-pool origin could not be classified",
            )) {
            PoolOrigin::TargetTwin | PoolOrigin::PostCutoverBuild => {}
            PoolOrigin::PreUpgradeSource
                if saved_warm_pools.iter().any(|s| s.id == row.id && s.retired) =>
            {
                gate_failures.push(format!(
                    "source manual warm pool {} for {label} was re-enabled after retirement; retain the rollback state file and reconcile or retire this pool separately with `space-admin-cli warm-pool retire {}`",
                    row.id, row.id
                ));
            }
            PoolOrigin::PreUpgradeSource => {
                let candidates = target_twins_by_shape.get(&pool_shape_key(row));
                let enabled_twin = candidates.and_then(|twins| {
                    twins
                        .iter()
                        .copied()
                        .find(|t| {
                            t.enabled
                                && t.target_ready_slots > 0
                                && t.ready_slots >= t.target_ready_slots
                        })
                        .or_else(|| {
                            twins
                                .iter()
                                .copied()
                                .find(|t| t.enabled && t.target_ready_slots > 0)
                        })
                        .or_else(|| twins.iter().copied().find(|t| t.enabled))
                });
                match enabled_twin {
                    Some(twin)
                        if twin.target_ready_slots > 0
                            && twin.ready_slots >= twin.target_ready_slots =>
                    {
                        extend_unique(&mut preserved_twin_ids, [twin.id]);
                        to_retire.push((row, Some(twin.id)));
                    }
                    Some(_) | None if allow_twinless_disable => to_retire.push((row, None)),
                    Some(twin) if twin.target_ready_slots == 0 => gate_failures.push(format!(
                        "target twin warm pool {} for {label} has target_ready_slots=0 (ready={}/0; pass --allow-twinless-disable to retire without replacement capacity)",
                        twin.id, twin.ready_slots
                    )),
                    Some(twin) => gate_failures.push(format!(
                        "target twin warm pool {} for {label} is not ready: ready={}/{} (pass --allow-twinless-disable to retire without a ready replacement twin)",
                        twin.id, twin.ready_slots, twin.target_ready_slots
                    )),
                    None => {
                        let detail = if candidates.is_some_and(|t| !t.is_empty()) {
                            "target twin exists but is disabled"
                        } else {
                            "no active target twin exists"
                        };
                        gate_failures.push(format!(
                            "source manual warm pool {} for {label}: {detail} (pass --allow-twinless-disable to retire without a replacement twin)",
                            row.id
                        ));
                    }
                }
            }
            PoolOrigin::Unverified(reason) => gate_failures.push(format!(
                "manual warm pool {} for {label} cannot be safely classified ({reason})",
                row.id
            )),
        }
    }
    RetirementPlan {
        preserved_twin_ids,
        to_retire,
        gate_failures,
    }
}

impl AdminClient {
    /// Retire warm-pool configs on the requested `--from` environments without
    /// cascading to active target twins.
    pub(super) async fn upgrade_retire_warm_pools_command(
        &self,
        args: RuntimeUpgradeRetireWarmPoolsArgs,
    ) -> Result<String, CliError> {
        let dl = UpgradeDeadline::new(args.timeout.as_duration())?;
        let (opened, source_environments, releases, pools, pop_counts, stability) = dl
            .run("checking warm-pool retirement", async {
                let (opened, policy) = self
                    .open_upgrade_target(
                        args.to,
                        &args.from,
                        args.state_file.as_deref(),
                        args.dry_run,
                        "retiring source warm pools",
                    )
                    .await?;
                let srcs = resolve_source_environments(&args.from, args.to, &opened.state);
                let pop = self.fetch_upgrade_population().await?;
                let releases = self.fetch_wire_template_releases().await?;
                let pools = self.fetch_warm_pool_configs().await?;
                let pop_counts = population_counts(&pop, &srcs, args.to);
                // `/runtime-environments/population` reports aggregate counts rather than
                // per-release IDs, so verify that policy generation matches the validated
                // target policy and that per-environment release counts, release tag bindings,
                // and warm-pool enablement/`updated_at` all stay identical across two full reads
                // before relying on `in_use` conservation, planning readiness from the second read.
                let gen_ok = pop.generation == policy.generation;
                let recheck = !args.skip_drain_gate || pools.iter().any(|p| p.enabled);
                let (releases, pools, stability) = if recheck {
                    let pop_after = self.fetch_upgrade_population().await?;
                    let releases_after = self.fetch_wire_template_releases().await?;
                    let pools_after = self.fetch_warm_pool_configs().await?;
                    let rel_stable = gen_ok
                        && same_release_population(&pop, &pop_after)
                        && release_tags_sig(&releases) == release_tags_sig(&releases_after);
                    let full_stable =
                        rel_stable && warm_pools_sig(&pools) == warm_pools_sig(&pools_after);
                    (releases_after, pools_after, (rel_stable, full_stable))
                } else {
                    (releases, pools, (false, gen_ok))
                };
                Ok((opened, srcs, releases, pools, pop_counts, stability))
            })
            .await?;

        let OpenedUpgradeTarget {
            cluster,
            store,
            mut state,
            warnings,
            lock,
        } = opened;
        let origins = classify_pool_origins(
            &pools,
            &releases,
            &state,
            &source_environments,
            pop_counts,
            stability,
        );
        let RetirementPlan {
            preserved_twin_ids,
            to_retire,
            mut gate_failures,
        } = plan_retirement(
            &pools,
            &origins,
            &state.saved_warm_pools,
            args.allow_twinless_disable,
        );
        if !stability.1 {
            gate_failures.push(
                "warm-pool and release inventory changed during pre-retirement check; re-run once cluster state stabilizes".into(),
            );
        }
        for s in &state.saved_warm_pools {
            if !s.retired
                && (s.pending_retirement || s.retirement_attempted)
                && let Some(p) = pools
                    .iter()
                    .find(|p| p.id == s.id && !p.enabled && p.target_ready_slots == 0)
                && let Some(PoolOrigin::Unverified(reason)) = origins.get(&p.id).copied()
            {
                gate_failures.push(format!(
                    "source manual warm pool {} for {} has an unconfirmed retirement attempt whose origin cannot be verified ({reason})",
                    p.id,
                    pool_label(p)
                ));
            }
        }

        let prior_retired_ids: Vec<Uuid> = state
            .saved_warm_pools
            .iter()
            .filter(|s| s.retired)
            .map(|s| s.id)
            .collect();
        let initial_gate = DrainGateSpec::new(
            (&pools, &releases, &origins),
            &state,
            &source_environments,
            (PreservedTwinMap::new(), prior_retired_ids),
            (pop_counts.1, pop_counts.2),
            stability.0,
        );
        let mut report = RetireWarmPoolsReport {
            completed: false,
            dry_run: args.dry_run,
            drain_verified: false,
            to_environment_ref: args.to,
            source_environments: source_environments.clone(),
            retired_pool_ids: Vec::new(),
            preserved_twin_pool_ids: preserved_twin_ids.clone(),
            retired_pools: Vec::new(),
            open_retired_slots: Some(count_open_retired_slots(&pools, &initial_gate)),
            warnings,
            gate_failures,
        };
        if !report.gate_failures.is_empty() {
            let summary = format!(
                "warm-pool retirement refused ({} gate failure(s))",
                report.gate_failures.len()
            );
            return Err(CliError::Upgrade {
                output: render_output(&report, args.json, render_retire_report)?,
                summary,
            });
        }

        if args.dry_run {
            report.retired_pools = to_retire
                .iter()
                .map(|(r, t)| to_retired_entry(r, *t))
                .collect();
            report.retired_pool_ids = report.retired_pools.iter().map(|e| e.id).collect();
            report.completed = true;
            return render_output(&report, args.json, render_retire_report);
        }

        dl.run(
            "confirming cluster identity",
            self.confirm_same_cluster(&cluster, store.path()),
        )
        .await?;
        if !to_retire.is_empty() {
            self.confirm_target_default(args.to, dl).await?;
        }
        let base_pools = state.campaign.baseline.as_ref().map(|b| &b.pool_ids);
        let already_retired: Vec<Uuid> = state
            .saved_warm_pools
            .iter()
            .filter(|s| {
                !s.retired
                    && (s.pending_retirement || s.retirement_attempted)
                    && pools.iter().find(|p| p.id == s.id).map_or(
                        s.replacement_twin_pool_id.is_some()
                            || base_pools.is_some_and(|b| b.contains(&s.id)),
                        |p| {
                            !p.enabled
                                && p.target_ready_slots == 0
                                && origins.get(&p.id) == Some(&PoolOrigin::PreUpgradeSource)
                        },
                    )
            })
            .map(|s| s.id)
            .collect();
        if !already_retired.is_empty() {
            state = store.update_for_target(args.to, lock.as_ref(), |st| {
                mark_warm_pools_retired(&mut st.saved_warm_pools, &already_retired)
            })?;
        }

        for (row, twin_id) in &to_retire {
            let prior = state
                .saved_warm_pools
                .iter()
                .find(|s| s.id == row.id)
                .cloned();
            let saved = to_saved_config(row, *twin_id)?;
            let srcs = source_environments.clone();
            if let Err(err) = store.update_for_target(args.to, lock.as_ref(), |st| {
                let s_changed = st.campaign.baseline.is_none() && st.campaign.record_sources(srcs);
                let r_changed = record_saved_warm_pools(&mut st.saved_warm_pools, [saved]);
                s_changed || r_changed
            }) {
                if report.retired_pool_ids.is_empty() {
                    return Err(err.into());
                }
                let summary = format!(
                    "failed to journal rollback state before retiring warm pool {}: {err}",
                    row.id
                );
                report.open_retired_slots = None;
                report.gate_failures.push(summary.clone());
                return Err(CliError::Upgrade {
                    output: render_output(&report, args.json, render_retire_report)?,
                    summary,
                });
            }
            let mut post_attempted = false;
            let step = async {
                self.confirm_target_default(args.to, dl).await?;
                if tokio::time::Instant::now() >= dl.at {
                    return Err(CliError::Transport(format!(
                        "timed out after {}s before retiring warm pool {}",
                        dl.secs(),
                        row.id
                    )));
                }
                post_attempted = true;
                self.post_retire_warm_pool(row.id, dl).await
            };
            if let Err(err) = step.await {
                let cleanup_err = if !post_attempted || is_definitive_pre_retire_refusal(&err) {
                    store
                        .update_for_target(args.to, lock.as_ref(), |st| match &prior {
                            None => {
                                let before = st.saved_warm_pools.len();
                                st.saved_warm_pools.retain(|s| {
                                    !(s.id == row.id && !s.retired && s.pending_retirement)
                                });
                                st.saved_warm_pools.len() != before
                            }
                            Some(prev) => {
                                if let Some(s) = st
                                    .saved_warm_pools
                                    .iter_mut()
                                    .find(|s| s.id == row.id && !s.retired)
                                {
                                    let changed = *s != *prev;
                                    *s = prev.clone();
                                    changed
                                } else {
                                    false
                                }
                            }
                        })
                        .err()
                } else {
                    None
                };
                if report.retired_pool_ids.is_empty() {
                    return Err(match (err, cleanup_err) {
                        (CliError::Unsupported(msg), Some(cerr)) => CliError::Unsupported(format!(
                            "{msg}; also failed to clear pending rollback state: {cerr}"
                        )),
                        (err, Some(cerr)) => CliError::Transport(format!(
                            "{err}; also failed to clear pending rollback state: {cerr}"
                        )),
                        (err, None) => err,
                    });
                }
                let mut summary = format!("failed to retire warm pool {}: {err}", row.id);
                if let Some(cerr) = cleanup_err {
                    summary.push_str(&format!(
                        "; also failed to clear pending rollback state: {cerr}"
                    ));
                }
                report.open_retired_slots = None;
                report.gate_failures.push(summary.clone());
                return Err(CliError::Upgrade {
                    output: render_output(&report, args.json, render_retire_report)?,
                    summary,
                });
            }
            report.retired_pools.push(to_retired_entry(row, *twin_id));
            report.retired_pool_ids.push(row.id);
            state = match store.update_for_target(args.to, lock.as_ref(), |st| {
                mark_warm_pools_retired(&mut st.saved_warm_pools, &[row.id])
            }) {
                Ok(updated) => updated,
                Err(err) => {
                    let summary = format!(
                        "retired warm pool {} but failed to persist confirmation: {err}",
                        row.id
                    );
                    report.open_retired_slots = None;
                    report.gate_failures.push(summary.clone());
                    return Err(CliError::Upgrade {
                        output: render_output(&report, args.json, render_retire_report)?,
                        summary,
                    });
                }
            };
        }

        if !args.skip_drain_gate {
            let twin_rel = |tid: Uuid| {
                pools
                    .iter()
                    .find(|p| p.id == tid && origins.get(&p.id) == Some(&PoolOrigin::TargetTwin))
                    .map(|p| p.template_release_id)
            };
            let mut preserved_twins = PreservedTwinMap::new();
            for (src, tid) in &to_retire {
                if let Some(id) = *tid {
                    extend_unique(
                        preserved_twins.entry(id).or_default(),
                        [(twin_rel(id), pool_shape_key(src))],
                    );
                }
            }
            for saved in state
                .saved_warm_pools
                .iter()
                .filter(|s| s.retired || s.pending_retirement || s.retirement_attempted)
            {
                if let Some(tid) = saved.replacement_twin_pool_id {
                    extend_unique(
                        preserved_twins.entry(tid).or_default(),
                        [(twin_rel(tid), saved_pool_shape_key(saved))],
                    );
                }
            }
            let mut retired_manual_ids = report.retired_pool_ids.clone();
            extend_unique(
                &mut retired_manual_ids,
                state
                    .saved_warm_pools
                    .iter()
                    .filter(|s| s.retired)
                    .map(|s| s.id),
            );
            let gate = DrainGateSpec::new(
                (&pools, &releases, &origins),
                &state,
                &source_environments,
                (preserved_twins, retired_manual_ids),
                (pop_counts.1, pop_counts.2),
                stability.0,
            );
            self.wait_for_drain_gate(
                &mut report,
                &gate,
                args.poll_interval.as_duration(),
                dl,
                args.json,
            )
            .await?;
            if let Err(err) = self.confirm_target_default(args.to, dl).await {
                report.drain_verified = false;
                let summary = format!(
                    "target runtime environment {} is no longer the cluster default after drain: {err}",
                    args.to
                );
                report.gate_failures.push(summary.clone());
                return Err(CliError::Upgrade {
                    output: render_output(&report, args.json, render_retire_report)?,
                    summary,
                });
            }
            let refreshed = match dl
                .run(
                    "re-verifying warm-pool drain after policy check",
                    self.fetch_warm_pool_configs(),
                )
                .await
            {
                Ok(rows) => rows,
                Err(err) => {
                    report.drain_verified = false;
                    report.open_retired_slots = None;
                    let summary =
                        format!("failed to re-verify warm-pool drain after policy check: {err}");
                    report.gate_failures.push(summary.clone());
                    return Err(CliError::Upgrade {
                        output: render_output(&report, args.json, render_retire_report)?,
                        summary,
                    });
                }
            };
            let open_slots = count_open_retired_slots(&refreshed, &gate);
            report.open_retired_slots = Some(open_slots);
            let drain_issues = evaluate_drain_gate(&refreshed, &gate, open_slots);
            if !drain_issues.is_empty() {
                report.drain_verified = false;
                let summary = format!(
                    "warm-pool drain gate failed after final policy check ({} issue(s))",
                    drain_issues.len()
                );
                report.gate_failures = drain_issues;
                return Err(CliError::Upgrade {
                    output: render_output(&report, args.json, render_retire_report)?,
                    summary,
                });
            }
        } else {
            report.open_retired_slots = None;
        }

        drop(lock);
        report.completed = true;
        render_output(&report, args.json, render_retire_report)
    }

    async fn wait_for_drain_gate(
        &self,
        report: &mut RetireWarmPoolsReport,
        gate: &DrainGateSpec,
        poll_interval: Duration,
        dl: UpgradeDeadline,
        json: bool,
    ) -> Result<(), CliError> {
        wait_for_drain_gate_with(report, gate, poll_interval, dl, json, || {
            self.fetch_warm_pool_configs()
        })
        .await
    }

    async fn post_retire_warm_pool(
        &self,
        pool_id: Uuid,
        dl: UpgradeDeadline,
    ) -> Result<(), CliError> {
        let req = self
            .http
            .post(warm_pool_retire_url(&self.base_url, pool_id));
        match self.send_write_until(req, None, WARM_POOL_CHECK, dl).await {
            Ok(_) => Ok(()),
            Err(CliError::Api { status: 405, .. }) => Err(CliError::Unsupported(format!(
                "POST {ADMIN_API_PREFIX}/warm-pools/{pool_id}:retire returned HTTP 405; upgrade space-api to a release supporting non-cascading warm-pool retirement before retiring source pools"
            ))),
            Err(other) => Err(other),
        }
    }
}

/// Returns `true` when `POST /warm-pools/{id}:retire` definitely did not mutate
/// the pool (pre-dispatch timeout or definitive HTTP refusal) so journal cleanup
/// is safe; ambiguous outcomes (`408`, `429`, `5xx`, in-flight timeout) return `false`.
fn is_definitive_pre_retire_refusal(err: &CliError) -> bool {
    match err {
        CliError::Unsupported(_)
        | CliError::Api {
            status: 400 | 401 | 403 | 404 | 405 | 409 | 412 | 422,
            ..
        } => true,
        CliError::Transport(msg) => msg == PRE_WRITE_TIMEOUT,
        _ => false,
    }
}

fn render_retire_report(report: &RetireWarmPoolsReport) -> String {
    let status = if !report.completed {
        "FAILED"
    } else if report.dry_run {
        "DRY RUN"
    } else {
        "COMPLETED"
    };
    let drain_line = match (report.drain_verified, report.dry_run) {
        (true, _) => "verified",
        (false, true) => "skipped (dry-run)",
        (false, false) => "not verified",
    };
    let slots = report.open_retired_slots.map_or_else(
        || {
            if report.completed {
                "not checked (--skip-drain-gate)".into()
            } else {
                "not checked (error before drain poll)".into()
            }
        },
        |n| n.to_string(),
    );
    let mut out = format!(
        "Runtime upgrade warm-pool retirement: {status}\nTo: {}\nRetired configs: {}\nPreserved target twin configs: {}\nOpen retired warm slots: {slots}\nDrain gate: {drain_line}\n",
        report.to_environment_ref,
        report.retired_pool_ids.len(),
        report.preserved_twin_pool_ids.len(),
    );

    if !report.retired_pools.is_empty() {
        let mut table = Table::new();
        table.load_style(UTF8_FULL_CONDENSED);
        table.set_header([
            "RETIRED POOL",
            "TEMPLATE",
            "SHAPE",
            "PRIOR TARGET",
            "REPLACEMENT TWIN",
        ]);
        for entry in &report.retired_pools {
            let shape = match entry.disk_mib {
                Some(disk) => format!("{}x{} MiB ({disk} MiB disk)", entry.vcpu, entry.memory_mib),
                None => format!("{}x{} MiB", entry.vcpu, entry.memory_mib),
            };
            let twin = entry.replacement_twin_pool_id.map_or_else(
                || "none (--allow-twinless-disable)".into(),
                |id| id.to_string(),
            );
            let tmpl = format!("{}@{}", entry.template_name, short_ref(&entry.content_hash));
            table.add_row([
                entry.id.to_string(),
                tmpl,
                shape,
                entry.prior_target_ready_slots.to_string(),
                twin,
            ]);
        }
        out.push_str(&table.to_string());
    }

    for warning in &report.warnings {
        out.push_str(&format!("\nNote: {warning}"));
    }
    if !report.gate_failures.is_empty() {
        out.push_str("\nGate failures:");
        for failure in &report.gate_failures {
            out.push_str(&format!("\n- {failure}"));
        }
    }
    out
}
