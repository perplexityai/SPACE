use std::collections::BTreeMap;

use pplx_space_execution_spec::EnvironmentReference;
use uuid::Uuid;

use super::{
    super::{
        UpgradeState, rollback::report::CampaignPhase, state::ClusterIdentity,
        support::extend_unique,
    },
    report::{WireCampaign, held_reason, passed_canary_gate, past_canary_reason},
};
use crate::admin_client::CliError;

pub(in super::super) type SourceCampaignMap = BTreeMap<EnvironmentReference, WireCampaign>;

pub(in super::super) fn paused_reason(camp: &WireCampaign) -> String {
    let (id, counts, budget, generation) =
        (camp.id, camp.items, camp.failure_budget, camp.generation);
    format!(
        "campaign {id} stopped in phase=paused at generation {generation} (failed={}/{budget}, pending={}, in_flight={}, done={}, skipped={}); inspect cluster-controller logs before resuming with `space-admin-cli runtime campaign resume {id} --reason TEXT --if-generation {generation}`",
        counts.failed, counts.pending, counts.in_flight, counts.done, counts.skipped
    )
}

pub(in super::super) fn stored_limits_reason(
    camp: &WireCampaign,
    wave_size: u64,
    failure_budget: u64,
) -> String {
    format!(
        "refusing to resume attached canary campaign {}: stored limits (wave_size={}, failure_budget={}) exceed requested flags (--wave-size {wave_size}, --failure-budget {failure_budget})",
        camp.id, camp.max_in_flight_per_cluster, camp.failure_budget
    )
}

pub(in super::super) fn attached_preview_refusal(
    camp: &WireCampaign,
    (pause_at_canary, wave_size, failure_budget): (bool, u64, u64),
) -> Option<String> {
    if let Some(reason) = held_reason(camp) {
        return Some(reason);
    }
    if pause_at_canary && passed_canary_gate(camp) {
        return Some(past_canary_reason(camp));
    }
    if camp.phase == CampaignPhase::Paused {
        return Some(paused_reason(camp));
    }
    if !pause_at_canary
        && camp.phase == CampaignPhase::Canary
        && camp.items.done >= 1
        && camp.items.in_flight == 0
        && (camp.max_in_flight_per_cluster > wave_size || camp.failure_budget > failure_budget)
    {
        return Some(stored_limits_reason(camp, wave_size, failure_budget));
    }
    None
}

pub(in super::super) fn terminal_successor_block(
    src: EnvironmentReference,
    to: EnvironmentReference,
    prior: &WireCampaign,
    pause_at_canary: bool,
) -> Option<String> {
    let counts = prior.items;
    let clean =
        prior.phase == CampaignPhase::Completed && counts.failed == 0 && counts.skipped == 0;
    if !clean {
        return Some(format!(
            "refusing to start successor template campaign for source {src}: prior campaign {} targeting {to} finished with phase={}, done={}, failed={}/{}, skipped={}; inspect with `runtime campaign show {}` and use `runtime campaign start` to authorize a new attempt",
            prior.id,
            prior.phase,
            counts.done,
            counts.failed,
            prior.failure_budget,
            counts.skipped,
            prior.id
        ));
    }
    (pause_at_canary && passed_canary_gate(prior)).then(|| past_canary_reason(prior))
}

pub(in super::super) fn scan_campaigns_for_target(
    camps: &[WireCampaign],
    sources: &[EnvironmentReference],
    to: EnvironmentReference,
    check_out_of_scope: bool,
) -> Result<(SourceCampaignMap, SourceCampaignMap), CliError> {
    let (mut attached, mut terminal) = (BTreeMap::new(), BTreeMap::new());
    for camp in camps {
        if camp.phase == CampaignPhase::Aborted
            && camp.to_environment_ref == to
            && camp.items.in_flight > 0
        {
            return Err(CliError::Argument(format!(
                "aborted template campaign {} targeting {to} still has {} item(s) in flight; wait for active leases to finish before re-running",
                camp.id, camp.items.in_flight
            )));
        }
        let (id, phase) = (camp.id, camp.phase);
        let (from, camp_to) = (camp.from_environment_ref, camp.to_environment_ref);
        let in_scope = sources.contains(&from);
        if check_out_of_scope && !in_scope && !phase.is_finished() && camp_to == to {
            return Err(CliError::Argument(format!(
                "source {from} still has unfinished template campaign {id} targeting {to} (phase={phase}); include --from {from} or omit --from"
            )));
        }
        if phase.is_finished() || !in_scope {
            if in_scope && phase.is_finished() && camp_to == to {
                terminal.insert(from, camp.clone());
            }
            continue;
        }
        if camp_to != to {
            return Err(CliError::Argument(format!(
                "source {from} already has unfinished template campaign {id} targeting {camp_to} (phase={phase}); wait for it or abort it before targeting {to}"
            )));
        }
        attached.entry(from).or_insert_with(|| camp.clone());
    }
    Ok((attached, terminal))
}

pub(in super::super) fn validate_adopted_campaigns(
    adopt_ids: &[Uuid],
    from_args: &[EnvironmentReference],
    camps: &[WireCampaign],
    state: &UpgradeState,
    cluster: &ClusterIdentity,
    to: EnvironmentReference,
) -> Result<(Vec<EnvironmentReference>, Vec<WireCampaign>), CliError> {
    if adopt_ids.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    if state.campaign.baseline.is_none() {
        return Err(CliError::Argument(format!(
            "--adopt-campaign requires a saved rollback baseline for target {to}"
        )));
    }
    let (mut adopted_srcs, mut adopted_camps) = (Vec::new(), Vec::new());
    for &id in adopt_ids {
        let bad = |why: String| CliError::Argument(format!("cannot adopt campaign {id}: {why}"));
        let camp = camps.iter().find(|c| c.id == id).ok_or_else(|| {
            bad(format!(
                "template campaign not found on cluster {} ({})",
                cluster.name, cluster.id
            ))
        })?;
        if camp.to_environment_ref != to {
            return Err(bad(format!(
                "targets {}, expected {to}",
                camp.to_environment_ref
            )));
        }
        if !state
            .campaign
            .source_environments
            .contains(&camp.from_environment_ref)
        {
            return Err(bad(format!(
                "source {} is not in the saved rollback baseline",
                camp.from_environment_ref
            )));
        }
        if !camp.phase.is_finished() {
            return Err(bad(format!(
                "campaign is still in phase={} (re-run without --adopt-campaign to attach unfinished work)",
                camp.phase
            )));
        }
        if let Some(unfinished) = camps.iter().find(|other| {
            !other.phase.is_finished()
                && other.from_environment_ref == camp.from_environment_ref
                && other.to_environment_ref == to
        }) {
            return Err(bad(format!(
                "source {} also has unfinished campaign {} (phase={})",
                camp.from_environment_ref, unfinished.id, unfinished.phase
            )));
        }
        extend_unique(&mut adopted_srcs, [camp.from_environment_ref]);
        adopted_camps.push(camp.clone());
    }
    if !from_args.is_empty() && from_args.iter().any(|src| !adopted_srcs.contains(src)) {
        return Err(CliError::Argument(
            "--adopt-campaign is recovery-only and cannot include un-adopted --from sources".into(),
        ));
    }
    Ok((adopted_srcs, adopted_camps))
}
