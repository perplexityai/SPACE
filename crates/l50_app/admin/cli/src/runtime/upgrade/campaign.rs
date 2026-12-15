//! `space-admin-cli runtime upgrade campaign`: template twin campaign driver
//! (`canary` -> `rolling` -> `completed`, failure budget, silent-hold detection,
//! and local `0600` rollback state persistence).

use std::{path::Path, time::Duration};

use pplx_space_execution_spec::EnvironmentReference;
use tokio::time::Instant;
use uuid::Uuid;

use self::{
    plan::{scan_campaigns_for_target, validate_adopted_campaigns},
    report::{
        CampaignRunReport, CampaignSummaryEntry, WireCampaign, WireCampaignPage,
        collect_campaign_warnings, held_reason, passed_canary_gate, past_canary_reason,
        render_campaign_report, timeout_reason,
    },
};
use super::{
    UpgradeStateStore, decode, render_output,
    rollback::report::CampaignPhase,
    short_ref,
    state::{ClusterIdentity, StateFileError, StateFileLock},
    support::{
        OpenedUpgradeTarget, PRE_WRITE_TIMEOUT, UpgradeDeadline, collect_baseline,
        discover_sources, discover_twins, extend_unique, non_target_release_count,
        release_tags_sig, same_release_population, target_twins_confirmed,
    },
};
use crate::{
    admin_client::{AdminClient, CliError},
    cli::{RuntimeCampaignKindArg, RuntimeUpgradeCampaignArgs},
    runtime::{
        campaign::{CAMPAIGN_CHECK, ItemCounts, StartBody, StartResponse, campaigns_url},
        with_query,
    },
};
mod plan;
pub(super) mod report;
const STALE_BASE: &str = ": saved rollback baseline no longer matches current release inventory";
const MIN_ZERO_SCAN_WINDOW: Duration = Duration::from_secs(30);
fn campaign_inventory_sig(cs: &[WireCampaign]) -> Vec<(Uuid, CampaignPhase, u64, ItemCounts)> {
    cs.iter()
        .map(|c| (c.id, c.phase, c.generation, c.items))
        .collect()
}
pub(super) fn terminal_successor_block(
    src: EnvironmentReference,
    to: EnvironmentReference,
    prior: &WireCampaign,
    pause_at_canary: bool,
) -> Option<String> {
    let c = prior.items;
    let clean = prior.phase == CampaignPhase::Completed && c.failed == 0 && c.skipped == 0;
    if !clean {
        return Some(format!(
            "refusing to start successor template campaign for source {src}: prior campaign {} targeting {to} finished with phase={}, done={}, failed={}/{}, skipped={}; inspect with `runtime campaign show {}` and use `runtime campaign start` to authorize a new attempt",
            prior.id, prior.phase, c.done, c.failed, prior.failure_budget, c.skipped, prior.id
        ));
    }
    (pause_at_canary && passed_canary_gate(prior)).then(|| past_canary_reason(prior))
}
impl AdminClient {
    /// Drive template twin campaigns from `canary` through `rolling` to `completed`.
    pub(super) async fn upgrade_campaign_command(
        &self,
        args: RuntimeUpgradeCampaignArgs,
    ) -> Result<String, CliError> {
        if args.canary_size == 0 && args.pause_at_canary {
            return Err(CliError::Argument(
                "--pause-at-canary requires --canary-size 1".into(),
            ));
        }
        let rlen = args.reason.chars().count();
        if rlen == 0 || rlen > 980 || args.reason.contains('\0') {
            return Err(CliError::Argument(
                "--reason must be 1..=980 characters with no NUL".into(),
            ));
        }
        let dl = UpgradeDeadline::new(args.timeout.as_duration())?;
        let (opened, policy, (pre_releases, pre_pools), (population, pop_stable), camps) = dl
            .run("preparing template campaigns", async {
                let sf = args.state_file.as_deref();
                let op = "starting template campaigns";
                let (opened, policy) = self
                    .open_upgrade_target(args.to, &args.from, sf, args.dry_run, op)
                    .await?;
                let pre_post = opened.state.campaign_ids.is_empty()
                    && opened.state.campaign.twin_release_ids.is_empty();
                let need_base =
                    !args.dry_run && (opened.state.campaign.baseline.is_none() || pre_post);
                let pop_before = if need_base {
                    Some(self.fetch_upgrade_population().await?)
                } else {
                    None
                };
                let before = self.fetch_template_campaigns(false).await?;
                // Read releases/pools before population so baseline releases appear in `population`.
                let pre = (
                    self.fetch_wire_template_releases().await?,
                    self.fetch_warm_pool_configs().await?,
                );
                let population = self.fetch_upgrade_population().await?;
                let (mut ids_ok, mut after) = (false, before.clone());
                if need_base {
                    let r1 = self.fetch_wire_template_releases().await?;
                    let s0 = release_tags_sig(&pre.0);
                    ids_ok = s0.keys().eq(release_tags_sig(&r1).keys());
                    after = self.fetch_template_campaigns(false).await?;
                }
                let p_ok = pop_before.as_ref().is_some_and(|p0| {
                    p0.generation == policy.generation && same_release_population(p0, &population)
                });
                let pop_stable = ids_ok && p_ok;
                let pop = (population, pop_stable);
                Ok((opened, policy, pre, pop, (before, after)))
            })
            .await?;
        let (camps_before, camps_after) = camps;
        let OpenedUpgradeTarget {
            cluster,
            store,
            state: initial_state,
            mut warnings,
            lock,
        } = opened;
        let prior_default = initial_state
            .baseline_policy
            .as_ref()
            .and_then(|b| b.default_environment_ref);
        let mut adopt_ids = Vec::new();
        extend_unique(&mut adopt_ids, args.adopt_campaign.iter().copied());
        let to = args.to;
        if !args.dry_run && !adopt_ids.is_empty() {
            let confirm = self.confirm_same_cluster(&cluster, store.path());
            dl.run("confirming cluster identity", confirm).await?;
        }
        let adopted_srcs = validate_adopted_campaigns(
            &adopt_ids,
            &args.from,
            &camps_after,
            &initial_state,
            &cluster,
            to,
        )?;
        let (mut sources, mut skipped_empty_sources) = if !adopt_ids.is_empty() {
            (adopted_srcs, Vec::new())
        } else {
            discover_sources(&args.from, args.to, &policy, &population, prior_default)
        };
        if adopt_ids.is_empty() && args.from.is_empty() {
            for c in &camps_after {
                if c.from_environment_ref != args.to
                    && !c.phase.is_finished()
                    && c.to_environment_ref == args.to
                {
                    extend_unique(&mut sources, [c.from_environment_ref]);
                    skipped_empty_sources.retain(|e| e != &c.from_environment_ref);
                }
            }
        }
        let mut encrypted_releases = Vec::new();
        let enc_ids = pre_pools
            .iter()
            .filter(|p| p.encryptable)
            .map(|p| p.template_release_id);
        extend_unique(&mut encrypted_releases, enc_ids);
        let encryptable_pool_releases = encrypted_releases.len();
        collect_campaign_warnings(&population, encryptable_pool_releases, to, &mut warnings);
        let saved_srcs = &initial_state.campaign.source_environments;
        let (attached_by_source, terminal_by_source) =
            scan_campaigns_for_target(&camps_after, &sources, to, true)?;
        let (mut fresh_start_block, mut keep): (Option<String>, bool) = (None, true);
        let prior_target_work = [&camps_before, &camps_after]
            .into_iter()
            .flatten()
            .any(|c| c.to_environment_ref == to);
        let no_twins = initial_state.campaign_ids.is_empty()
            && initial_state.campaign.twin_release_ids.is_empty();
        let can_capture =
            initial_state.campaign.baseline.is_none() || (!prior_target_work && no_twins);
        if !sources.is_empty() {
            if can_capture && prior_target_work {
                warnings.push("template campaign activity targeting the destination predates or overlapped this run without a prior rollback baseline; pre-campaign release snapshot skipped so existing twins aren't misclassified".into());
                fresh_start_block = Some(format!(
                    "without a saved rollback baseline (prior campaign activity already targeted {to})"
                ));
            } else if !can_capture {
                let (nt, is) = (non_target_release_count(&population, to), &initial_state);
                let pp = (&pre_releases[..], &pre_pools[..]);
                if !target_twins_confirmed(pp, is, saved_srcs, (nt, true)) {
                    fresh_start_block = Some(STALE_BASE.into());
                }
            }
        }
        if !args.dry_run && (!sources.is_empty() || !adopt_ids.is_empty()) {
            let confirm = self.confirm_same_cluster(&cluster, store.path());
            dl.run("confirming cluster identity", confirm).await?;
            let concurrent = camps_before.iter().any(|c| !c.phase.is_finished())
                || camps_after.iter().any(|c| !c.phase.is_finished())
                || campaign_inventory_sig(&camps_before) != campaign_inventory_sig(&camps_after);
            let baseline = if !sources.is_empty() && can_capture && !prior_target_work {
                if concurrent {
                    return Err(CliError::Argument(format!(
                        "unrelated template campaign activity overlapped pre-campaign baseline capture for {to}; wait for unfinished campaigns to settle or abort them, then re-run"
                    )));
                } else if !pop_stable {
                    return Err(CliError::Argument(
                        "release inventory changed while capturing pre-campaign baseline; re-run once cluster state stabilizes".into(),
                    ));
                } else {
                    let mut all_srcs = saved_srcs.clone();
                    extend_unique(&mut all_srcs, sources.iter().copied());
                    Some(collect_baseline(
                        &population,
                        to,
                        &all_srcs,
                        &pre_releases,
                        &pre_pools,
                        pop_stable,
                    ))
                }
            } else {
                None
            };
            keep = baseline.is_some() || initial_state.campaign.baseline.is_none();
            let ok_b = fresh_start_block.is_none();
            let mut srcs = sources.clone();
            srcs.retain(|s| {
                keep && (attached_by_source.contains_key(s)
                    || (ok_b && !terminal_by_source.contains_key(s)))
            });
            store.update_for_target(args.to, lock.as_ref(), |st| {
                let s_ch = !srcs.is_empty() && st.campaign.record_sources(srcs);
                let b_ch = baseline.is_some_and(|b| st.campaign.record_baseline(b));
                let a_ch = extend_unique(&mut st.campaign_ids, adopt_ids.iter().copied());
                s_ch || b_ch || a_ch
            })?;
        }
        let recovery_only = !adopt_ids.is_empty();
        let has_saved_campaigns = !initial_state.campaign_ids.is_empty() || recovery_only;
        let mut campaign_ids: Vec<Uuid> = adopt_ids;
        let mut started_or_attached = false;
        let (mut entries, mut paused_at_canary, mut ambiguous_source) = (Vec::new(), false, None);
        let (mut failure, mut fatal_err) = (None, None);
        let (mut ran_any_source, mut blocked_starts) = (false, Vec::new());
        let fmt_block = |src: EnvironmentReference, why: &str| {
            let s = if why.starts_with(':') { "" } else { " " };
            format!("refusing to start new template campaign for source {src}{s}{why}")
        };
        for &src in &sources {
            let initial_obs = attached_by_source.get(&src).cloned();
            if args.dry_run {
                match initial_obs {
                    Some(campaign) => {
                        if initial_state.campaign.baseline.is_some() && !saved_srcs.contains(&src) {
                            blocked_starts.push(format!(
                                "refusing to adopt unfinished template campaign {} for source {src}: source was not part of the saved rollback baseline",
                                campaign.id
                            ));
                            continue;
                        }
                        extend_unique(&mut campaign_ids, [campaign.id]);
                        let past_can = args.pause_at_canary && passed_canary_gate(&campaign);
                        let reason = held_reason(&campaign)
                            .or_else(|| past_can.then(|| past_canary_reason(&campaign)));
                        entries.push(CampaignSummaryEntry::observed(true, campaign));
                        if let Some(reason) = reason {
                            failure = Some(reason);
                            break;
                        }
                    }
                    None => match terminal_by_source.get(&src) {
                        Some(prior) => {
                            extend_unique(&mut campaign_ids, [prior.id]);
                            let reason = (!recovery_only)
                                .then(|| {
                                    terminal_successor_block(src, to, prior, args.pause_at_canary)
                                })
                                .flatten();
                            entries.push(CampaignSummaryEntry::observed(true, prior.clone()));
                            if let Some(reason) = reason {
                                failure = Some(reason);
                                break;
                            }
                        }
                        None => {
                            if !can_capture && !saved_srcs.contains(&src) {
                                blocked_starts.push(fmt_block(
                                    src,
                                    ": source was not part of the saved rollback baseline",
                                ));
                            } else if let Some(why) = &fresh_start_block {
                                blocked_starts.push(fmt_block(src, why));
                            } else {
                                entries.push(CampaignSummaryEntry::Planned {
                                    from_environment_ref: src,
                                });
                            }
                        }
                    },
                }
                continue;
            }
            let fresh_start = initial_obs.is_none();
            if let (true, Some(prior)) = (fresh_start, terminal_by_source.get(&src)) {
                extend_unique(&mut campaign_ids, [prior.id]);
                if !recovery_only
                    && let Some(r) = terminal_successor_block(src, to, prior, args.pause_at_canary)
                {
                    blocked_starts.push(r);
                }
                entries.push(CampaignSummaryEntry::observed(true, prior.clone()));
                continue;
            }
            if recovery_only {
                continue;
            }
            if let (true, Some(why)) = (fresh_start, &fresh_start_block) {
                blocked_starts.push(fmt_block(src, why));
                continue;
            }
            let rc = std::mem::replace(&mut ran_any_source, true);
            let step = (src, &sources[..], initial_obs, rc);
            match self
                .drive_source_campaign(step, &args, (&cluster, &store), lock.as_ref(), dl)
                .await
            {
                Ok((id, attached_existing, campaign, canary_stop)) => {
                    started_or_attached = true;
                    extend_unique(&mut campaign_ids, [id]);
                    entries.push(CampaignSummaryEntry::observed(attached_existing, campaign));
                    if canary_stop {
                        paused_at_canary = true;
                        break;
                    }
                }
                Err(PollStop::SettledBeforeStart(prior)) => {
                    extend_unique(&mut campaign_ids, [prior.id]);
                    if let Some(r) = terminal_successor_block(src, to, &prior, args.pause_at_canary)
                    {
                        blocked_starts.push(r);
                    }
                    entries.push(CampaignSummaryEntry::observed(true, *prior));
                }
                Err(PollStop::RefusedStart(reason)) => {
                    if reason.contains("no longer matches") {
                        fresh_start_block = Some(STALE_BASE.into());
                    }
                    blocked_starts.push(reason);
                }
                Err(PollStop::AmbiguousStartTimeout(reason)) => {
                    if fresh_start {
                        ambiguous_source = Some(src);
                    }
                    failure = Some(reason);
                    break;
                }
                Err(PollStop::Stopped(id, attached, latest, reason)) => {
                    started_or_attached |= id.is_some();
                    extend_unique(&mut campaign_ids, id);
                    if let Some(c) = latest {
                        entries.push(CampaignSummaryEntry::observed(attached, *c));
                    }
                    failure = Some(reason);
                    break;
                }
                Err(PollStop::Cli(id, sent, err)) => {
                    if fresh_start
                        && id.is_none()
                        && sent
                        && matches!(&err, CliError::Transport(_) | CliError::Decode(_))
                    {
                        ambiguous_source = Some(src);
                    }
                    started_or_attached |= id.is_some();
                    extend_unique(&mut campaign_ids, id);
                    fatal_err = Some(err);
                    break;
                }
            }
        }
        if failure.is_none() && !blocked_starts.is_empty() {
            failure = Some(blocked_starts.join("; "));
        }
        let cluster_mismatch = matches!(
            fatal_err,
            Some(CliError::StateFile(StateFileError::ClusterMismatch { .. }))
        );
        if !args.dry_run && !cluster_mismatch {
            let run_sync = started_or_attached
                || has_saved_campaigns
                || (!entries.is_empty() && initial_state.campaign.baseline.is_some());
            let mut rec_msgs = Vec::new();
            if let Some(amb_src) = ambiguous_source {
                let rec_dl = dl.capped(Duration::from_secs(5));
                let lookup = rec_dl
                    .run("reconciling campaign start", async {
                        let found = self.fetch_template_campaigns(false).await?;
                        self.confirm_same_cluster(&cluster, store.path()).await?;
                        Ok(found)
                    })
                    .await;
                match lookup {
                    Ok(found) => {
                        let mut recovered = Vec::new();
                        for c in found {
                            let from = c.from_environment_ref;
                            let in_b =
                                sources.contains(&from) && (keep || saved_srcs.contains(&from));
                            if c.to_environment_ref == to
                                && in_b
                                && from == amb_src
                                && !camps_after.iter().any(|p| p.id == c.id)
                            {
                                extend_unique(&mut recovered, [c.id]);
                            }
                        }
                        // Report observed IDs without saving them to `UpgradeState.campaign_ids`
                        // until an operator confirms authorship and re-runs to attach.
                        extend_unique(&mut campaign_ids, recovered.iter().copied());
                        if recovered.is_empty() {
                            rec_msgs.push(
                                "campaign start outcome remains unknown (no matching campaign found); run `runtime campaign list` before retrying".into(),
                            );
                        } else {
                            let strs: Vec<_> = recovered.iter().map(Uuid::to_string).collect();
                            let list = strs.join(", ");
                            rec_msgs.push(format!(
                                "observed matching campaign {list} after ambiguous start (request authorship unconfirmed, excluded from rollback journal); run `runtime campaign list` before retrying (or pass `--adopt-campaign <id>` if it already finished)"
                            ));
                        }
                    }
                    Err(e) => rec_msgs.push(format!(
                        "failed to reconcile campaign ID after ambiguous start ({e}); run `runtime campaign list` before retrying"
                    )),
                }
            }
            if run_sync {
                let recovering = failure.is_some() || fatal_err.is_some();
                let sync_dl = if recovering {
                    dl.capped(Duration::from_secs(5))
                } else {
                    dl
                };
                match self
                    .sync_campaign_twins(
                        (&cluster, &store),
                        lock.as_ref(),
                        (args.to, true),
                        sync_dl,
                    )
                    .await
                {
                    Ok(()) => {}
                    Err(err) if recovering => {
                        rec_msgs.push(format!(
                            "failed to sync campaign twins after campaign failure: {err}"
                        ));
                    }
                    Err(CliError::Argument(msg)) => failure = Some(msg),
                    Err(CliError::StateFile(err)) => return Err(CliError::StateFile(err)),
                    Err(err) => {
                        failure = Some(format!("failed to synchronize campaign twins: {err}"));
                    }
                }
            }
            for msg in rec_msgs {
                match (fatal_err.take(), failure.as_mut()) {
                    (Some(orig), _) => failure = Some(format!("{orig}; {msg}")),
                    (None, Some(prev)) => prev.push_str(&format!("; {msg}")),
                    (None, None) => failure = Some(msg.clone()),
                }
                warnings.push(msg);
            }
        }
        drop(lock);
        if let Some(err) = fatal_err {
            return Err(err);
        }
        let report = CampaignRunReport {
            completed: !args.dry_run && failure.is_none() && !paused_at_canary,
            dry_run: args.dry_run,
            paused_at_canary,
            to_environment_ref: args.to,
            sources,
            skipped_empty_sources,
            campaign_ids,
            campaigns: entries,
            unbound_template_releases: population.unbound.template_releases,
            invalid_template_releases: population.invalid.template_releases,
            encryptable_pool_releases,
            warnings,
            failure: failure.clone(),
        };
        let output = render_output(&report, args.json, render_campaign_report)?;
        if let Some(summary) = failure {
            return Err(CliError::Upgrade { output, summary });
        }
        Ok(output)
    }
    async fn drive_source_campaign(
        &self,
        (src, sources, initial_obs, recheck): (
            EnvironmentReference,
            &[EnvironmentReference],
            Option<WireCampaign>,
            bool,
        ),
        args: &RuntimeUpgradeCampaignArgs,
        tgt: (&ClusterIdentity, &UpgradeStateStore),
        lock: Option<&StateFileLock>,
        dl: UpgradeDeadline,
    ) -> Result<(Uuid, bool, WireCampaign, bool), PollStop> {
        if dl.expired() {
            let m = format!(
                "timed out after {}s before completing template campaign for source {src}",
                dl.secs()
            );
            return Err(PollStop::timed_out(None, false, m));
        }
        let (cluster, store) = tgt;
        let state_path = store.path();
        let (id, attached, obs) = match initial_obs {
            Some(existing) => {
                let cur = store
                    .load_with_lock(lock)
                    .map_err(|e| PollStop::Cli(None, false, e.into()))?;
                if cur.as_ref().is_some_and(|s| {
                    s.campaign.baseline.is_some() && !s.campaign.source_environments.contains(&src)
                }) {
                    let m = format!(
                        "refusing to adopt unfinished template campaign {} for source {src}: source was not part of the saved rollback baseline",
                        existing.id
                    );
                    return Err(PollStop::RefusedStart(m));
                }
                (existing.id, true, Some(existing))
            }
            None => {
                let (id, obs) = self
                    .start_campaign_step((src, sources, recheck), args, tgt, lock, dl)
                    .await?;
                (id, obs.is_some(), obs)
            }
        };
        store
            .update_for_target(args.to, lock, |st| {
                extend_unique(&mut st.campaign_ids, [id])
            })
            .map_err(|e| PollStop::Cli(Some(id), false, e.into()))?;
        let (camp, canary_stop) = self
            .poll_template_campaign(id, attached, obs, args, (cluster, state_path), dl)
            .await?;
        Ok((id, attached, camp, canary_stop))
    }
    async fn fetch_template_campaigns(
        &self,
        unfinished: bool,
    ) -> Result<Vec<WireCampaign>, CliError> {
        let url_for = |after: Option<Uuid>| {
            let uf = unfinished.then(|| "true".into());
            let q = [
                ("unfinished", uf),
                ("after", after.map(|id| id.to_string())),
            ];
            with_query(campaigns_url(&self.base_url, ""), &q)
        };
        let pages = self
            .fetch_pages::<WireCampaignPage>(url_for, None, true, "template campaigns")
            .await?;
        let tmpl = RuntimeCampaignKindArg::Templates.as_str();
        Ok(pages
            .into_iter()
            .flat_map(|(_, p)| p.campaigns)
            .filter(|c| c.kind == tmpl)
            .collect())
    }
    async fn start_campaign_step(
        &self,
        (from, sources, recheck): (EnvironmentReference, &[EnvironmentReference], bool),
        args: &RuntimeUpgradeCampaignArgs,
        tgt: (&ClusterIdentity, &UpgradeStateStore),
        lock: Option<&StateFileLock>,
        dl: UpgradeDeadline,
    ) -> Result<(Uuid, Option<WireCampaign>), PollStop> {
        let (cluster, store) = tgt;
        let pre_err = |err: CliError| match err {
            CliError::Transport(_) if dl.expired() => {
                let m = format!(
                    "timed out after {}s before starting template campaign for source {from}",
                    dl.secs()
                );
                PollStop::timed_out(None, false, m)
            }
            CliError::Argument(m) if m.contains("kept changing") => {
                PollStop::timed_out(None, false, m)
            }
            other => PollStop::Cli(None, false, other),
        };
        let chk = self.confirm_same_cluster(cluster, store.path());
        dl.run("confirming cluster identity", chk)
            .await
            .map_err(pre_err)?;
        let cur = store
            .load_with_lock(lock)
            .map_err(|e| PollStop::Cli(None, false, e.into()))?;
        let pfx = format!("refusing to start new template campaign for source {from}");
        if cur
            .as_ref()
            .is_none_or(|s| !s.campaign.source_environments.contains(&from))
        {
            let w = "source was not part of the saved rollback baseline";
            return Err(PollStop::RefusedStart(format!("{pfx}: {w}")));
        }
        if recheck
            && let Err(e) = self
                .sync_campaign_twins(tgt, lock, (args.to, false), dl)
                .await
        {
            return Err(match e {
                CliError::Argument(m) if m.contains("not be confirmed") => {
                    PollStop::RefusedStart(format!("{pfx}{STALE_BASE}"))
                }
                CliError::Argument(m) if m.contains("concurrent template campaign") => {
                    PollStop::RefusedStart(format!("{pfx}: {m}"))
                }
                other => pre_err(other),
            });
        }
        self.confirm_target_default(args.to, dl)
            .await
            .map_err(pre_err)?;
        let live = dl
            .run(
                "checking source campaign history",
                self.fetch_template_campaigns(false),
            )
            .await
            .map_err(pre_err)?;
        let (mut live_att, mut live_term) =
            scan_campaigns_for_target(&live, sources, args.to, true).map_err(pre_err)?;
        if let Some(existing) = live_att.remove(&from) {
            return Ok((existing.id, Some(existing)));
        }
        if let Some(prior) = live_term.remove(&from) {
            return Err(PollStop::SettledBeforeStart(Box::new(prior)));
        }
        let body = StartBody {
            kind: RuntimeCampaignKindArg::Templates.as_str(),
            from_environment_ref: from.to_string(),
            to_environment_ref: args.to.to_string(),
            canary_size: Some(args.canary_size),
            max_in_flight_per_cluster: args.wave_size,
            max_in_flight_per_node: None,
            failure_budget: args.failure_budget,
            include_running: false,
            reason: format!("{} ({})", args.reason, short_ref(&from.to_string())),
        };
        let url = campaigns_url(&self.base_url, "");
        let req = self.http.post(&url).json(&body);
        match self.send_write_until(req, None, CAMPAIGN_CHECK, dl).await {
            Ok(raw) => decode::<StartResponse>(&raw, "campaign start")
                .map(|r| (r.id, None))
                .map_err(|e| PollStop::Cli(None, true, e)),
            Err(CliError::Api { status: 409, body }) => dl
                .run("attaching campaign", self.fetch_template_campaigns(true))
                .await
                .map_err(|err| {
                    let timed_out = dl.expired() && matches!(err, CliError::Transport(_));
                    let pfx = if timed_out { format!("timed out after {}s", dl.secs()) } else { "failed".into() };
                    let msg = format!("{pfx} looking up existing template campaign for source {from} after HTTP 409 conflict ({body}): {err}");
                    PollStop::timed_out(None, true, msg)
                })?
                .into_iter()
                .find(|c| {
                    !c.phase.is_finished()
                        && c.from_environment_ref == from
                        && c.to_environment_ref == args.to
                })
                .map(|existing| (existing.id, Some(existing)))
                .ok_or(PollStop::Cli(None, false, CliError::Api { status: 409, body })),
            Err(CliError::Transport(d)) if d == PRE_WRITE_TIMEOUT => {
                Err(pre_err(CliError::Transport(d)))
            }
            Err(CliError::Transport(d)) if dl.expired() => {
                Err(PollStop::AmbiguousStartTimeout(format!(
                    "timed out after {}s while starting template campaign for source {from}: {d}",
                    dl.secs()
                )))
            }
            Err(other) => Err(PollStop::Cli(None, true, other)),
        }
    }
    async fn fetch_campaign(&self, id: Uuid) -> Result<WireCampaign, CliError> {
        let url = campaigns_url(&self.base_url, &format!("/{id}"));
        decode(&self.send(self.http.get(url)).await?, "campaign")
    }
    async fn poll_template_campaign(
        &self,
        id: Uuid,
        attached: bool,
        mut last_observed: Option<WireCampaign>,
        args: &RuntimeUpgradeCampaignArgs,
        target_ctx: (&ClusterIdentity, &Path),
        dl: UpgradeDeadline,
    ) -> Result<(WireCampaign, bool), PollStop> {
        let poll_interval = args.poll_interval.as_duration();
        let (mut zero_scan_polls, mut zero_scan_started) = (0usize, None);
        let mut seen_past_canary =
            args.pause_at_canary && last_observed.as_ref().is_some_and(passed_canary_gate);
        let mut rechecked: Option<WireCampaign> = None;
        loop {
            let camp = if let Some(c) = rechecked.take() {
                c
            } else {
                match tokio::time::timeout_at(dl.at, self.fetch_campaign(id)).await {
                    Ok(Ok(camp)) => camp,
                    Ok(Err(err)) => return Err(PollStop::Cli(Some(id), false, err)),
                    Err(_) => {
                        let s = dl.secs();
                        return Err(match last_observed {
                            Some(p) => PollStop::failed(attached, p.clone(), timeout_reason(&p, s)),
                            None => PollStop::timed_out(
                                Some(id),
                                attached,
                                format!("timed out after {s}s waiting for template campaign {id}"),
                            ),
                        });
                    }
                }
            };
            seen_past_canary |= args.pause_at_canary && passed_canary_gate(&camp);
            last_observed = Some(camp.clone());
            if let Some(msg) = held_reason(&camp) {
                return Err(PollStop::failed(attached, camp, msg));
            }
            if seen_past_canary {
                let msg = past_canary_reason(&camp);
                return Err(PollStop::failed(attached, camp, msg));
            }
            match camp.phase {
                CampaignPhase::Completed if camp.items.done == 0 && camp.items.failed > 0 => {
                    let c = camp.items;
                    let msg = format!(
                        "campaign {id} completed with no successful items (done={}, failed={}, skipped={}); inspect cluster-controller logs before retrying",
                        c.done, c.failed, c.skipped
                    );
                    return Err(PollStop::failed(attached, camp, msg));
                }
                CampaignPhase::Completed => return Ok((camp, false)),
                CampaignPhase::Aborted => {
                    let c = camp.items;
                    let msg = format!(
                        "campaign {id} stopped in phase=aborted (done={}, failed={}, skipped={})",
                        c.done, c.failed, c.skipped
                    );
                    return Err(PollStop::failed(attached, camp, msg));
                }
                CampaignPhase::Paused => {
                    let (c, fb, g) = (camp.items, camp.failure_budget, camp.generation);
                    let msg = format!(
                        "campaign {id} stopped in phase=paused at generation {g} (failed={}/{fb}, pending={}, in_flight={}, done={}, skipped={}); inspect cluster-controller logs before resuming with `space-admin-cli runtime campaign resume {id} --reason TEXT --if-generation {g}`",
                        c.failed, c.pending, c.in_flight, c.done, c.skipped
                    );
                    return Err(PollStop::failed(attached, camp, msg));
                }
                CampaignPhase::Canary | CampaignPhase::Rolling => {
                    if camp.items.total() == 0 {
                        zero_scan_polls += 1;
                        let since = *zero_scan_started.get_or_insert_with(Instant::now);
                        if zero_scan_polls >= args.max_zero_scan_polls.get()
                            && since.elapsed() >= MIN_ZERO_SCAN_WINDOW
                        {
                            let msg = format!(
                                "campaign {id} stayed in phase={} with 0 discovered items across {zero_scan_polls} polls ({}s); check target_not_default, target_not_compiled, edge_not_certified, or cluster-controller runtime_upgrade reconciler status",
                                camp.phase,
                                since.elapsed().as_secs()
                            );
                            return Err(PollStop::failed(attached, camp, msg));
                        }
                    } else {
                        zero_scan_polls = 0;
                        zero_scan_started = None;
                    }
                    if camp.phase == CampaignPhase::Canary
                        && camp.items.done >= 1
                        && camp.items.in_flight == 0
                    {
                        if args.pause_at_canary {
                            return Ok((camp, true));
                        }
                        if attached
                            && (camp.max_in_flight_per_cluster > args.wave_size
                                || camp.failure_budget > args.failure_budget)
                        {
                            let msg = format!(
                                "refusing to resume attached canary campaign {id}: stored limits (wave_size={}, failure_budget={}) exceed requested flags (--wave-size {}, --failure-budget {})",
                                camp.max_in_flight_per_cluster,
                                camp.failure_budget,
                                args.wave_size,
                                args.failure_budget
                            );
                            return Err(PollStop::failed(attached, camp, msg));
                        }
                        let reason =
                            format!("{} (canary verified; resume rolling waves)", args.reason);
                        rechecked = self
                            .resume_in_poll(attached, &camp, &reason, target_ctx, dl)
                            .await?;
                    } else if let Err(err) = self
                        .confirm_target_default(camp.to_environment_ref, dl)
                        .await
                    {
                        return Err(match err {
                            CliError::Argument(msg) => PollStop::failed(attached, camp, msg),
                            other => poll_write_stop(other, attached, &camp, dl),
                        });
                    }
                }
            }
            if rechecked.is_some() {
                continue;
            }
            if !dl.sleep(poll_interval).await {
                let msg = timeout_reason(&camp, dl.secs());
                return Err(PollStop::failed(attached, camp, msg));
            }
        }
    }
    async fn resume_in_poll(
        &self,
        attached: bool,
        camp: &WireCampaign,
        reason: &str,
        target_ctx: (&ClusterIdentity, &Path),
        dl: UpgradeDeadline,
    ) -> Result<Option<WireCampaign>, PollStop> {
        if dl.expired() {
            let msg = timeout_reason(camp, dl.secs());
            return Err(PollStop::failed(attached, camp.clone(), msg));
        }
        let stop = |err| poll_write_stop(err, attached, camp, dl);
        let confirm = self.confirm_same_cluster(target_ctx.0, target_ctx.1);
        dl.run("confirming cluster identity", confirm)
            .await
            .map_err(stop)?;
        self.confirm_target_default(camp.to_environment_ref, dl)
            .await
            .map_err(stop)?;
        let url = campaigns_url(&self.base_url, &format!("/{}:resume", camp.id));
        let body = serde_json::json!({ "reason": reason, "retry_failed": false });
        let req = self.http.post(url).json(&body);
        match self
            .send_write_until(req, Some(camp.generation), CAMPAIGN_CHECK, dl)
            .await
        {
            Ok(_) => Ok(None),
            Err(CliError::Api { status, body }) if matches!(status, 409 | 412) => {
                let recheck = self.fetch_campaign(camp.id);
                let latest = dl
                    .run("rechecking campaign phase", recheck)
                    .await
                    .map_err(stop)?;
                let advanced = matches!(
                    latest.phase,
                    CampaignPhase::Rolling | CampaignPhase::Completed
                );
                let api_err = CliError::Api { status, body };
                advanced
                    .then_some(Some(latest))
                    .ok_or(PollStop::Cli(Some(camp.id), false, api_err))
            }
            Err(err) => Err(poll_write_stop(err, attached, camp, dl)),
        }
    }
    async fn list_sync_camps(&self, dl: UpgradeDeadline) -> Result<Vec<WireCampaign>, CliError> {
        dl.run(
            "listing template campaigns",
            self.fetch_template_campaigns(false),
        )
        .await
    }
    /// Save inferred target twins only when campaign activity is checked and
    /// shows no overlap, so a failed or recovering run leaves saved IDs as-is.
    async fn sync_campaign_twins(
        &self,
        (cluster, store): (&ClusterIdentity, &UpgradeStateStore),
        lock: Option<&StateFileLock>,
        (target, save_twins): (EnvironmentReference, bool),
        dl: UpgradeDeadline,
    ) -> Result<(), CliError> {
        if store
            .load_with_lock(lock)?
            .is_none_or(|s| s.campaign.baseline.is_none())
        {
            return Ok(());
        }
        loop {
            let camps0 = self.list_sync_camps(dl).await?;
            let (pop0, rel0, pools, releases, pop1) = self
                .fetch_twin_sync_snapshot(cluster, store.path(), dl)
                .await?;
            let camps1 = self.list_sync_camps(dl).await?;
            let camps_stable = campaign_inventory_sig(&camps0) == campaign_inventory_sig(&camps1);
            if same_release_population(&pop0, &pop1)
                && release_tags_sig(&rel0) == release_tags_sig(&releases)
                && camps_stable
            {
                let Some(cur) = store.load_with_lock(lock)? else {
                    return Ok(());
                };
                let nt = non_target_release_count(&pop1, target);
                let srcs = &cur.campaign.source_environments;
                if !target_twins_confirmed((&releases, &pools), &cur, srcs, (nt, true)) {
                    let m = "failed to synchronize campaign twins: pre-campaign baseline could not be confirmed against current release inventory";
                    return Err(CliError::Argument(m.into()));
                }
                let concurrent = camps1.iter().find(|c| {
                    let out_src = !srcs.contains(&c.from_environment_ref)
                        && (!c.phase.is_finished() || c.items.total() > 0);
                    let aborted_in_flight =
                        c.phase == CampaignPhase::Aborted && c.items.in_flight > 0;
                    let other_campaign = save_twins
                        && !cur.campaign_ids.contains(&c.id)
                        && (!c.phase.is_finished() || c.items.total() > 0);
                    c.to_environment_ref == target
                        && (out_src || aborted_in_flight || other_campaign)
                });
                if let Some(c) = concurrent {
                    return Err(CliError::Argument(format!(
                        "failed to synchronize campaign twins: concurrent template campaign {} (from {}, phase={}) overlapped target {target}",
                        c.id, c.from_environment_ref, c.phase
                    )));
                }
                if !save_twins {
                    return Ok(());
                }
                let (twins, t_pools) = discover_twins(&releases, &pools, &cur, true);
                let s = dl.secs();
                if dl.expired() {
                    let m =
                        format!("timed out after {s}s before saving synchronized campaign twins");
                    return Err(CliError::Argument(m));
                }
                store.update_for_target(target, lock, |state| {
                    let r_ch = extend_unique(&mut state.campaign.twin_release_ids, twins);
                    let p_ch = extend_unique(&mut state.created_warm_pool_ids, t_pools);
                    r_ch || p_ch
                })?;
                if dl.expired() {
                    let p = store.path().display();
                    let m = format!(
                        "timed out after {s}s after durably saving synchronized campaign twins to {p}"
                    );
                    return Err(CliError::Argument(m));
                }
                return Ok(());
            }
            if !dl.sleep(Duration::from_millis(250)).await || dl.expired() {
                let s = dl.secs();
                let m = format!(
                    "failed to synchronize campaign twins within {s}s: release or campaign snapshot kept changing across reads"
                );
                return Err(CliError::Argument(m));
            }
        }
    }
}
fn poll_write_stop(err: CliError, att: bool, c: &WireCampaign, dl: UpgradeDeadline) -> PollStop {
    match err {
        CliError::Transport(d) if dl.expired() => {
            let base = timeout_reason(c, dl.secs());
            let msg = if d == PRE_WRITE_TIMEOUT {
                base
            } else {
                format!("{base}: {d}")
            };
            PollStop::failed(att, c.clone(), msg)
        }
        other => PollStop::Cli(Some(c.id), false, other),
    }
}
enum PollStop {
    SettledBeforeStart(Box<WireCampaign>),
    RefusedStart(String),
    AmbiguousStartTimeout(String),
    Stopped(Option<Uuid>, bool, Option<Box<WireCampaign>>, String),
    Cli(Option<Uuid>, bool, CliError),
}
impl PollStop {
    fn failed(attached: bool, camp: WireCampaign, reason: String) -> Self {
        Self::Stopped(Some(camp.id), attached, Some(Box::new(camp)), reason)
    }
    fn timed_out(id: Option<Uuid>, attached: bool, reason: String) -> Self {
        Self::Stopped(id, attached, None, reason)
    }
}
