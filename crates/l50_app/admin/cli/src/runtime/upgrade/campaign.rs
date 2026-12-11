//! `space-admin-cli runtime upgrade campaign`: template twin campaign driver
//! (`canary` -> `rolling` -> `completed`, failure budget, silent-hold detection,
//! and local `0600` rollback state persistence).

use std::{collections::BTreeMap, path::Path, time::Duration};

use comfy_table::{Table, presets::UTF8_FULL_CONDENSED};
use pplx_space_execution_catalog::catalog::initial_environment_reference;
use pplx_space_execution_spec::EnvironmentReference;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;
use uuid::Uuid;

use super::{
    Paged, UpgradePopulation, UpgradeStateStore, decode, render_output,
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
        campaign::{CAMPAIGN_CHECK, Held, ItemCounts, StartBody, StartResponse, campaigns_url},
        with_query,
    },
};

const MIN_ZERO_SCAN_WINDOW: Duration = Duration::from_secs(30);

fn de_present_opt<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<Option<Uuid>>, D::Error> {
    Option::<Uuid>::deserialize(d).map(Some)
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct WireCampaign {
    #[serde(rename(serialize = "campaign_id", deserialize = "id"))]
    id: Uuid,
    #[serde(skip_serializing)]
    kind: String,
    from_environment_ref: EnvironmentReference,
    #[serde(skip_serializing)]
    to_environment_ref: EnvironmentReference,
    phase: CampaignPhase,
    generation: u64,
    failure_budget: u64,
    items: ItemCounts,
    #[serde(default, skip_serializing, deserialize_with = "de_present_opt")]
    updated_by_user_id: Option<Option<Uuid>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    held: Option<Held>,
}

#[derive(Debug, Deserialize)]
struct WireCampaignPage {
    campaigns: Vec<WireCampaign>,
    next_after: Option<Uuid>,
}

impl Paged for WireCampaignPage {
    fn next_after(&self) -> Option<Uuid> {
        self.next_after
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum CampaignSummaryEntry {
    Planned {
        from_environment_ref: EnvironmentReference,
    },
    Observed {
        attached_existing: bool,
        #[serde(flatten)]
        campaign: WireCampaign,
    },
}

#[derive(Debug, Serialize)]
struct CampaignRunReport {
    completed: bool,
    dry_run: bool,
    paused_at_canary: bool,
    to_environment_ref: EnvironmentReference,
    sources: Vec<EnvironmentReference>,
    skipped_empty_sources: Vec<EnvironmentReference>,
    campaign_ids: Vec<Uuid>,
    campaigns: Vec<CampaignSummaryEntry>,
    unbound_template_releases: u64,
    invalid_template_releases: u64,
    encryptable_pool_releases: usize,
    warnings: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    failure: Option<String>,
}

fn collect_campaign_warnings(
    pop: &UpgradePopulation,
    encryptable_releases: usize,
    target: EnvironmentReference,
    warnings: &mut Vec<String>,
) {
    if pop.invalid.template_releases > 0 {
        warnings.push(format!(
            "{} template release(s) have invalid execution metadata and must be rebuilt natively onto {target}",
            pop.invalid.template_releases
        ));
    }
    if pop.unbound.template_releases > 0 {
        warnings.push(format!(
            "{} legacy unbound template release(s) reported (scanned via initial environment {}); non-stock kernel builds fail twin preparation unless SPACE_RUNTIME_UPGRADE_CUSTOM_KERNEL_TWINS_ENABLED=true",
            pop.unbound.template_releases,
            initial_environment_reference()
        ));
    }
    if encryptable_releases > 0 {
        warnings.push(format!(
            "{encryptable_releases} template release(s) have encryptable warm pools; owner-encrypted releases fail twin preparation (1 --failure-budget unit each) unless natively rebuilt"
        ));
    }
}

fn timeout_reason(camp: &WireCampaign, secs: u64) -> String {
    let c = camp.items;
    format!(
        "timed out after {secs}s waiting for template campaign {} (phase={}, pending={}, in_flight={}, done={}, failed={}, skipped={})",
        camp.id, camp.phase, c.pending, c.in_flight, c.done, c.failed, c.skipped
    )
}

const fn passed_canary_gate(camp: &WireCampaign) -> bool {
    matches!(camp.phase, CampaignPhase::Rolling)
        || (matches!(camp.phase, CampaignPhase::Paused | CampaignPhase::Completed)
            && camp.items.done > 0)
}

fn past_canary_reason(camp: &WireCampaign) -> String {
    let c = camp.items;
    format!(
        "campaign {} already passed the canary gate (phase={}, done={}, in_flight={}, failed={}/{}); omit --pause-at-canary to resume or watch rolling progress",
        camp.id, camp.phase, c.done, c.in_flight, c.failed, camp.failure_budget
    )
}

fn campaign_inventory_sig(cs: &[WireCampaign]) -> Vec<(Uuid, CampaignPhase, u64, ItemCounts)> {
    cs.iter()
        .map(|c| (c.id, c.phase, c.generation, c.items))
        .collect()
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
                let (opened, policy) = self
                    .open_upgrade_target(
                        args.to,
                        &args.from,
                        args.state_file.as_deref(),
                        args.dry_run,
                        "starting template campaigns",
                    )
                    .await?;
                let need_base = !args.dry_run && opened.state.campaign.baseline.is_none();
                let pop_before = if need_base {
                    Some(self.fetch_upgrade_population().await?)
                } else {
                    None
                };
                let before = self.fetch_template_campaigns(false).await?;
                // Read releases/pools before population so baseline releases appear in `population`.
                let pre_releases = self.fetch_wire_template_releases().await?;
                let pre_pools = self.fetch_warm_pool_configs().await?;
                let population = self.fetch_upgrade_population().await?;
                let pop_stable = pop_before.as_ref().is_some_and(|p0| {
                    p0.generation == policy.generation && same_release_population(p0, &population)
                });
                let after = if need_base {
                    self.fetch_template_campaigns(false).await?
                } else {
                    before.clone()
                };
                Ok((
                    opened,
                    policy,
                    (pre_releases, pre_pools),
                    (population, pop_stable),
                    (before, after),
                ))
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
        let (mut sources, mut skipped_empty_sources) =
            discover_sources(&args.from, args.to, &policy, &population, prior_default);
        if args.from.is_empty() {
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
        let to = args.to;
        collect_campaign_warnings(&population, encryptable_pool_releases, to, &mut warnings);

        let mut attached_by_source: BTreeMap<EnvironmentReference, WireCampaign> = BTreeMap::new();
        let mut reconciled_ids = Vec::new();
        let saved_srcs = &initial_state.campaign.source_environments;
        for camp in &camps_after {
            if camp.phase == CampaignPhase::Aborted
                && camp.to_environment_ref == to
                && camp.items.in_flight > 0
            {
                return Err(CliError::Argument(format!(
                    "aborted template campaign {} targeting {to} still has {} item(s) in flight; wait for active leases to finish before re-running",
                    camp.id, camp.items.in_flight
                )));
            }
            let (id, from, c_to, ph) = (
                camp.id,
                camp.from_environment_ref,
                camp.to_environment_ref,
                camp.phase,
            );
            let (in_scope, saved) = (sources.contains(&from), saved_srcs.contains(&from));
            if !in_scope && !ph.is_finished() && c_to == to {
                return Err(CliError::Argument(format!(
                    "source {from} still has unfinished template campaign {id} targeting {to} (phase={ph}); include --from {from} or omit --from"
                )));
            }
            if ph.is_finished() || !in_scope {
                if (in_scope || saved) && ph.is_finished() && c_to == to && camp.items.total() > 0 {
                    extend_unique(&mut reconciled_ids, [id]);
                }
                continue;
            }
            if c_to != to {
                return Err(CliError::Argument(format!(
                    "source {from} already has unfinished template campaign {id} targeting {c_to} (phase={ph}); wait for it or abort it before targeting {to}"
                )));
            }
            attached_by_source
                .entry(from)
                .or_insert_with(|| camp.clone());
        }

        if !args.dry_run && (!sources.is_empty() || !reconciled_ids.is_empty()) {
            let confirm = self.confirm_same_cluster(&cluster, store.path());
            dl.run("confirming cluster identity", confirm).await?;
            let baseline = if !sources.is_empty() && initial_state.campaign.baseline.is_none() {
                let prior_target_work = camps_before
                    .iter()
                    .chain(&camps_after)
                    .any(|c| c.to_environment_ref == to);
                let concurrent = camps_before.iter().any(|c| !c.phase.is_finished())
                    || camps_after.iter().any(|c| !c.phase.is_finished())
                    || campaign_inventory_sig(&camps_before)
                        != campaign_inventory_sig(&camps_after);
                if prior_target_work {
                    warnings.push("template campaign activity targeting the destination predates or overlapped this run without a prior rollback baseline; pre-campaign release snapshot skipped so existing twins aren't misclassified".into());
                    None
                } else if concurrent {
                    return Err(CliError::Argument(format!(
                        "unrelated template campaign activity overlapped pre-campaign baseline capture for {to}; wait for unfinished campaigns to settle or abort them, then re-run"
                    )));
                } else if !pop_stable {
                    return Err(CliError::Argument(
                        "release inventory changed while capturing pre-campaign baseline; re-run once cluster state stabilizes".into(),
                    ));
                } else {
                    Some(collect_baseline(
                        &population,
                        to,
                        &sources,
                        &pre_releases,
                        &pre_pools,
                        pop_stable,
                    ))
                }
            } else {
                None
            };
            let (srcs, rec_ids) = (sources.clone(), reconciled_ids.clone());
            store.update_for_target(args.to, lock.as_ref(), |st| {
                let s_ch = !srcs.is_empty() && st.campaign.record_sources(srcs);
                let c_ch = extend_unique(&mut st.campaign_ids, rec_ids);
                let b_ch = baseline.is_some_and(|b| st.campaign.record_baseline(b));
                s_ch || c_ch || b_ch
            })?;
        }

        let has_saved_campaigns = !initial_state.campaign_ids.is_empty();
        let mut campaign_ids = if args.dry_run {
            Vec::new()
        } else {
            reconciled_ids
        };
        let mut entries = Vec::new();
        let (mut paused_at_canary, mut ambiguous_start) = (false, false);
        let (mut failure, mut fatal_err) = (None, None);

        for &src in &sources {
            let initial_obs = attached_by_source.get(&src).cloned();
            if args.dry_run {
                match initial_obs {
                    Some(campaign) => {
                        extend_unique(&mut campaign_ids, [campaign.id]);
                        let reason = campaign
                            .held
                            .as_ref()
                            .map(|h| {
                                format!(
                                    "campaign {} is held ({}: {})",
                                    campaign.id, h.reason, h.detail
                                )
                            })
                            .or_else(|| {
                                (args.pause_at_canary && passed_canary_gate(&campaign))
                                    .then(|| past_canary_reason(&campaign))
                            });
                        entries.push(CampaignSummaryEntry::Observed {
                            attached_existing: true,
                            campaign,
                        });
                        if let Some(reason) = reason {
                            failure = Some(reason);
                            break;
                        }
                    }
                    None => entries.push(CampaignSummaryEntry::Planned {
                        from_environment_ref: src,
                    }),
                }
                continue;
            }
            let fresh_start = initial_obs.is_none();
            let tgt = (&cluster, &store);
            match self
                .drive_source_campaign(src, initial_obs, &args, tgt, lock.as_ref(), dl)
                .await
            {
                Ok((id, attached_existing, campaign, canary_stop)) => {
                    extend_unique(&mut campaign_ids, [id]);
                    entries.push(CampaignSummaryEntry::Observed {
                        attached_existing,
                        campaign,
                    });
                    if canary_stop {
                        paused_at_canary = true;
                        break;
                    }
                }
                Err(PollStop::AmbiguousStartTimeout(reason)) => {
                    ambiguous_start |= fresh_start;
                    failure = Some(reason);
                    break;
                }
                Err(PollStop::Stopped(id, attached, latest, reason)) => {
                    extend_unique(&mut campaign_ids, id);
                    if let Some(campaign) = latest {
                        entries.push(CampaignSummaryEntry::Observed {
                            attached_existing: attached,
                            campaign: *campaign,
                        });
                    }
                    failure = Some(reason);
                    break;
                }
                Err(PollStop::Cli(id, sent, err)) => {
                    ambiguous_start |= fresh_start
                        && id.is_none()
                        && sent
                        && matches!(&err, CliError::Transport(_) | CliError::Decode(_));
                    extend_unique(&mut campaign_ids, id);
                    fatal_err = Some(err);
                    break;
                }
            }
        }

        let cluster_mismatch = matches!(
            fatal_err,
            Some(CliError::StateFile(StateFileError::ClusterMismatch { .. }))
        );
        if !args.dry_run
            && !cluster_mismatch
            && (!campaign_ids.is_empty() || has_saved_campaigns || ambiguous_start)
        {
            let recovering = failure.is_some() || fatal_err.is_some();
            let cap = dl.capped(Duration::from_secs(5));
            let sync_dl = if recovering { cap } else { dl };
            let mut rec_msgs = Vec::new();
            match self
                .sync_campaign_twins(&cluster, &store, lock.as_ref(), args.to, sync_dl)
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
                Err(err) => failure = Some(format!("failed to synchronize campaign twins: {err}")),
            }
            if ambiguous_start {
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
                        let ids: Vec<_> = found
                            .into_iter()
                            .filter(|c| {
                                c.to_environment_ref == args.to
                                    && sources.contains(&c.from_environment_ref)
                            })
                            .map(|c| c.id)
                            .collect();
                        extend_unique(&mut campaign_ids, ids.iter().copied());
                        let upd = store.update_for_target(args.to, lock.as_ref(), |st| {
                            extend_unique(&mut st.campaign_ids, ids)
                        });
                        if let Err(e) = upd {
                            rec_msgs.push(format!(
                                "failed to persist reconciled campaign IDs ({e}); run `runtime campaign list` before retrying"
                            ));
                        }
                    }
                    Err(e) => rec_msgs.push(format!(
                        "failed to reconcile campaign ID after ambiguous start ({e}); run `runtime campaign list` before retrying"
                    )),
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
        src: EnvironmentReference,
        initial_obs: Option<WireCampaign>,
        args: &RuntimeUpgradeCampaignArgs,
        (cluster, store): (&ClusterIdentity, &UpgradeStateStore),
        lock: Option<&StateFileLock>,
        dl: UpgradeDeadline,
    ) -> Result<(Uuid, bool, WireCampaign, bool), PollStop> {
        if dl.expired() {
            let msg = format!(
                "timed out after {}s before completing template campaign for source {src}",
                dl.secs()
            );
            return Err(PollStop::timed_out(None, false, msg));
        }
        let state_path = store.path();
        let (id, attached) = match &initial_obs {
            Some(existing) => (existing.id, true),
            None => match self
                .start_or_attach_template_campaign(src, args, cluster, state_path, dl)
                .await
            {
                Ok(pair) => pair,
                Err((sent, CliError::Transport(d))) if dl.expired() => {
                    let s = dl.secs();
                    let pre = format!(
                        "timed out after {s}s before starting template campaign for source {src}"
                    );
                    let post = format!(
                        "timed out after {s}s while starting template campaign for source {src}: {d}"
                    );
                    return Err(if sent {
                        PollStop::AmbiguousStartTimeout(post)
                    } else {
                        PollStop::timed_out(None, false, pre)
                    });
                }
                Err((sent, err)) => return Err(PollStop::Cli(None, sent, err)),
            },
        };
        store
            .update_for_target(args.to, lock, |st| {
                extend_unique(&mut st.campaign_ids, [id])
            })
            .map_err(|e| PollStop::Cli(Some(id), false, e.into()))?;
        let (camp, canary_stop) = self
            .poll_template_campaign(id, attached, initial_obs, args, (cluster, state_path), dl)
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

    async fn start_or_attach_template_campaign(
        &self,
        from: EnvironmentReference,
        args: &RuntimeUpgradeCampaignArgs,
        cluster: &ClusterIdentity,
        state_path: &Path,
        dl: UpgradeDeadline,
    ) -> Result<(Uuid, bool), (bool, CliError)> {
        let confirm = self.confirm_same_cluster(cluster, state_path);
        dl.run("confirming cluster identity", confirm)
            .await
            .map_err(|e| (false, e))?;
        self.confirm_target_default(args.to, dl)
            .await
            .map_err(|e| (false, e))?;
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
                .map(|r| (r.id, false))
                .map_err(|e| (true, e)),
            Err(CliError::Api { status: 409, body }) => dl
                .run("attaching campaign", self.fetch_template_campaigns(true))
                .await
                .map_err(|e| (false, e))?
                .into_iter()
                .find(|c| {
                    !c.phase.is_finished()
                        && c.from_environment_ref == from
                        && c.to_environment_ref == args.to
                })
                .map(|existing| (existing.id, true))
                .ok_or((false, CliError::Api { status: 409, body })),
            Err(CliError::Transport(d)) if d == PRE_WRITE_TIMEOUT => {
                Err((false, CliError::Transport(d)))
            }
            Err(other) => Err((true, other)),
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
        let (mut zero_scan_polls, mut zero_scan_started, mut retried_failed) =
            (0usize, None, false);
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

            if let Some(held) = &camp.held {
                let msg = format!("campaign {id} is held ({}: {})", held.reason, held.detail);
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
                    if args.retry_failed
                        && !retried_failed
                        && (!args.pause_at_canary || camp.items.in_flight == 0)
                        && camp.updated_by_user_id == Some(None)
                        && camp.items.failed > 0
                        && camp.items.failed >= camp.failure_budget
                    {
                        retried_failed = true;
                        let reason =
                            format!("{} (retry failed template campaign items)", args.reason);
                        let flags = (true, args.pause_at_canary);
                        rechecked = self
                            .resume_in_poll(attached, &camp, flags, &reason, target_ctx, dl)
                            .await?;
                    } else {
                        let (c, fb) = (camp.items, camp.failure_budget);
                        let msg = format!(
                            "campaign {id} stopped in phase=paused (failed={}/{fb}, pending={}, in_flight={}, done={}, skipped={}); inspect cluster-controller logs before resuming",
                            c.failed, c.pending, c.in_flight, c.done, c.skipped
                        );
                        return Err(PollStop::failed(attached, camp, msg));
                    }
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
                        let reason =
                            format!("{} (canary verified; resume rolling waves)", args.reason);
                        let flags = (false, false);
                        rechecked = self
                            .resume_in_poll(attached, &camp, flags, &reason, target_ctx, dl)
                            .await?;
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
        (retry_failed, pause_at_canary): (bool, bool),
        reason: &str,
        target_ctx: (&ClusterIdentity, &Path),
        dl: UpgradeDeadline,
    ) -> Result<Option<WireCampaign>, PollStop> {
        if dl.expired() {
            let msg = timeout_reason(camp, dl.secs());
            return Err(PollStop::failed(attached, camp.clone(), msg));
        }
        let confirm = self.confirm_same_cluster(target_ctx.0, target_ctx.1);
        dl.run("confirming cluster identity", confirm)
            .await
            .map_err(|err| poll_write_stop(err, attached, camp, dl))?;
        self.confirm_target_default(camp.to_environment_ref, dl)
            .await
            .map_err(|err| poll_write_stop(err, attached, camp, dl))?;
        let url = campaigns_url(&self.base_url, &format!("/{}:resume", camp.id));
        let req = self
            .http
            .post(url)
            .json(&serde_json::json!({ "reason": reason, "retry_failed": retry_failed }));
        match self
            .send_write_until(req, Some(camp.generation), CAMPAIGN_CHECK, dl)
            .await
        {
            Ok(_) => Ok(None),
            Err(CliError::Api { status, body }) if matches!(status, 409 | 412) => {
                let latest = dl
                    .run("rechecking campaign phase", self.fetch_campaign(camp.id))
                    .await
                    .map_err(|err| poll_write_stop(err, attached, camp, dl))?;
                if pause_at_canary && passed_canary_gate(&latest) {
                    let msg = past_canary_reason(&latest);
                    return Err(PollStop::failed(attached, latest, msg));
                }
                let advanced = matches!(
                    latest.phase,
                    CampaignPhase::Rolling | CampaignPhase::Completed
                ) || (retry_failed && latest.phase == CampaignPhase::Canary);
                let api_err = CliError::Api { status, body };
                advanced
                    .then_some(Some(latest))
                    .ok_or(PollStop::Cli(Some(camp.id), false, api_err))
            }
            Err(err) => Err(poll_write_stop(err, attached, camp, dl)),
        }
    }

    async fn sync_campaign_twins(
        &self,
        cluster: &ClusterIdentity,
        store: &UpgradeStateStore,
        lock: Option<&StateFileLock>,
        target: EnvironmentReference,
        dl: UpgradeDeadline,
    ) -> Result<(), CliError> {
        if store
            .load_with_lock(lock)?
            .is_none_or(|s| s.campaign.baseline.is_none())
        {
            return Ok(());
        }
        loop {
            let (pop0, rel0, pools, releases, pop1) = self
                .fetch_twin_sync_snapshot(cluster, store.path(), dl)
                .await?;
            let rel_stable = same_release_population(&pop0, &pop1)
                && release_tags_sig(&rel0) == release_tags_sig(&releases);
            if rel_stable {
                let Some(cur) = store.load_with_lock(lock)? else {
                    return Ok(());
                };
                let non_target = non_target_release_count(&pop1, target);
                let srcs = &cur.campaign.source_environments;
                if !target_twins_confirmed((&releases, &pools), &cur, srcs, (non_target, true)) {
                    return Err(CliError::Argument(
                        "failed to synchronize campaign twins: pre-campaign baseline could not be confirmed against current release inventory".into(),
                    ));
                }
                let (twins, t_pools) = discover_twins(&releases, &pools, &cur, true);
                if dl.expired() {
                    return Err(CliError::Argument(format!(
                        "timed out after {}s before saving synchronized campaign twins",
                        dl.secs()
                    )));
                }
                store.update_for_target(target, lock, |state| {
                    let r_ch = extend_unique(&mut state.campaign.twin_release_ids, twins);
                    let p_ch = extend_unique(&mut state.created_warm_pool_ids, t_pools);
                    r_ch || p_ch
                })?;
                if dl.expired() {
                    return Err(CliError::Argument(format!(
                        "timed out after {}s after durably saving synchronized campaign twins to {}",
                        dl.secs(),
                        store.path().display()
                    )));
                }
                return Ok(());
            }
            if !dl.sleep(Duration::from_millis(250)).await || dl.expired() {
                return Err(CliError::Argument(format!(
                    "failed to synchronize campaign twins within {}s: release snapshot kept changing across reads",
                    dl.secs()
                )));
            }
        }
    }
}

fn poll_write_stop(
    err: CliError,
    attached: bool,
    camp: &WireCampaign,
    dl: UpgradeDeadline,
) -> PollStop {
    match err {
        CliError::Transport(detail) if dl.expired() => {
            let base = timeout_reason(camp, dl.secs());
            let msg = if detail == PRE_WRITE_TIMEOUT {
                base
            } else {
                format!("{base}: {detail}")
            };
            PollStop::failed(attached, camp.clone(), msg)
        }
        other => PollStop::Cli(Some(camp.id), false, other),
    }
}

enum PollStop {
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

fn render_campaign_report(report: &CampaignRunReport) -> String {
    let status = if report.failure.is_some() {
        "FAILED"
    } else if report.dry_run {
        "DRY RUN"
    } else if report.paused_at_canary {
        "PAUSED AT CANARY"
    } else {
        "COMPLETED"
    };
    let sources_line = if report.sources.is_empty() {
        "none (0 populated non-blocked source environments)".into()
    } else {
        report
            .sources
            .iter()
            .map(|e| short_ref(&e.to_string()))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let mut out = format!(
        "Runtime upgrade template campaigns: {status}\nTo: {}\nSources: {sources_line}\n",
        report.to_environment_ref
    );

    if !report.campaigns.is_empty() {
        let mut table = Table::new();
        table.load_style(UTF8_FULL_CONDENSED);
        table.set_header("SOURCE,CAMPAIGN,PHASE,PENDING,IN FLIGHT,DONE,FAILED,SKIPPED".split(','));
        for entry in &report.campaigns {
            match entry {
                CampaignSummaryEntry::Planned {
                    from_environment_ref,
                } => {
                    let src = short_ref(&from_environment_ref.to_string());
                    let head = [src.as_str(), "(dry-run)", "planned"];
                    table.add_row(head.into_iter().chain(["-"; 5]));
                }
                CampaignSummaryEntry::Observed { campaign: c, .. } => {
                    let i = c.items;
                    let src = short_ref(&c.from_environment_ref.to_string());
                    let failed = format!("{}/{}", i.failed, c.failure_budget);
                    let [p, inf, d, sk] =
                        [i.pending, i.in_flight, i.done, i.skipped].map(|n| n.to_string());
                    let head = [src, c.id.to_string(), c.phase.to_string()];
                    table.add_row(head.into_iter().chain([p, inf, d, failed, sk]));
                }
            }
        }
        out.push_str(&table.to_string());
    }

    for warning in &report.warnings {
        out.push_str(&format!("\nNote: {warning}"));
    }
    if let Some(failure) = &report.failure {
        out.push_str(&format!("\nFailure: {failure}"));
    }
    out
}
