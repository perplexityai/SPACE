//! Drain-gate specification, slot counting, and bounded polling for
//! `space-admin-cli runtime upgrade retire-warm-pools`.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use pplx_space_execution_spec::EnvironmentReference;
use uuid::Uuid;

use super::{
    PoolOrigin, PreservedTwinMap, RetireWarmPoolsReport, UNCONFIRMED_TWIN_ENV, pool_label,
    render_retire_report,
};
use crate::{
    admin_client::{CliError, WarmPoolConfigOwner, WarmPoolConfigResponse},
    runtime::upgrade::{
        UpgradeState, render_output,
        support::{
            UpgradeDeadline, WireTemplateRelease, build_key, campaign_sources_match,
            missing_baseline_reason, pool_shape_key, target_twins_confirmed,
        },
    },
};

pub(super) struct DrainGateSpec {
    preserved_twins: PreservedTwinMap,
    retired_manual_ids: Vec<Uuid>,
    initial_pool_origins: BTreeMap<(Uuid, Uuid), PoolOrigin>,
    source_release_ids: BTreeSet<Uuid>,
    non_source_release_ids: BTreeSet<Uuid>,
    unverified_reason: &'static str,
}

impl DrainGateSpec {
    pub(super) fn new(
        (pools, releases, origins): (
            &[WarmPoolConfigResponse],
            &[WireTemplateRelease],
            &BTreeMap<Uuid, PoolOrigin>,
        ),
        state: &UpgradeState,
        source_environments: &[EnvironmentReference],
        (preserved_twins, retired_manual_ids): (PreservedTwinMap, Vec<Uuid>),
        (other_in_use, non_target_releases): (u64, u64),
        population_stable: bool,
    ) -> Self {
        let base = state.campaign.baseline.as_ref();
        let campaign_sources_ok = campaign_sources_match(state, source_environments);
        let target_confirmed = target_twins_confirmed(
            (releases, pools),
            state,
            source_environments,
            (non_target_releases, population_stable),
        );
        let initial_pool_origins = pools
            .iter()
            .filter_map(|p| {
                origins
                    .get(&p.id)
                    .copied()
                    .map(|o| ((p.id, p.template_release_id), o))
            })
            .collect();

        let mut source_release_ids = BTreeSet::new();
        if let Some(b) = base
            && b.exclusively_on_sources
            && campaign_sources_ok
        {
            source_release_ids.extend(b.release_ids.iter().copied());
        }
        for row in pools {
            if origins.get(&row.id) == Some(&PoolOrigin::PreUpgradeSource) {
                source_release_ids.insert(row.template_release_id);
            }
        }

        let mut non_source_release_ids = BTreeSet::new();
        if other_in_use == 0 && target_confirmed {
            non_source_release_ids.extend(state.campaign.twin_release_ids.iter().copied());
            if let Some(b) = base {
                for rel in releases {
                    if !b.release_ids.contains(&rel.id)
                        && rel.tags.is_empty()
                        && build_key(rel.template_name.as_str(), &rel.content_hash)
                            .is_some_and(|k| b.build_keys.contains(&k))
                    {
                        non_source_release_ids.insert(rel.id);
                    }
                }
            }
        }
        for row in pools {
            if row.enabled
                && matches!(
                    origins.get(&row.id),
                    Some(PoolOrigin::TargetTwin | PoolOrigin::PostCutoverBuild)
                )
            {
                non_source_release_ids.insert(row.template_release_id);
            }
        }

        let unverified_reason = if other_in_use > 0 {
            "cluster has in-use template releases outside --from and --to"
        } else if base.is_none() || !campaign_sources_ok {
            missing_baseline_reason(campaign_sources_ok)
        } else if !target_confirmed {
            UNCONFIRMED_TWIN_ENV
        } else {
            "warm-pool release binding could not be verified"
        };

        Self {
            preserved_twins,
            retired_manual_ids,
            initial_pool_origins,
            source_release_ids,
            non_source_release_ids,
            unverified_reason,
        }
    }

    fn origin_of(&self, row: &WarmPoolConfigResponse) -> PoolOrigin {
        if let Some(&orig) = self
            .initial_pool_origins
            .get(&(row.id, row.template_release_id))
        {
            orig
        } else if self.source_release_ids.contains(&row.template_release_id) {
            PoolOrigin::PreUpgradeSource
        } else if self
            .non_source_release_ids
            .contains(&row.template_release_id)
        {
            PoolOrigin::TargetTwin
        } else {
            PoolOrigin::Unverified(self.unverified_reason)
        }
    }
}

pub(super) fn count_open_retired_slots(
    pools: &[WarmPoolConfigResponse],
    gate: &DrainGateSpec,
) -> u32 {
    pools
        .iter()
        .filter(|row| {
            !row.enabled
                && (gate.retired_manual_ids.contains(&row.id)
                    || !matches!(
                        gate.origin_of(row),
                        PoolOrigin::TargetTwin | PoolOrigin::PostCutoverBuild
                    ))
        })
        .map(|row| row.warming_slots.saturating_add(row.ready_slots))
        .fold(0u32, u32::saturating_add)
}

pub(super) async fn wait_for_drain_gate_with<F, Fut>(
    report: &mut RetireWarmPoolsReport,
    gate: &DrainGateSpec,
    poll_interval: Duration,
    dl: UpgradeDeadline,
    json: bool,
    mut fetch: F,
) -> Result<(), CliError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Vec<WarmPoolConfigResponse>, CliError>>,
{
    report.open_retired_slots = None;
    let mut last_issues: Vec<String> = Vec::new();
    loop {
        let refreshed = match tokio::time::timeout_at(dl.at, fetch()).await {
            Ok(Ok(rows)) => rows,
            Ok(Err(err)) => {
                if report.retired_pool_ids.is_empty() {
                    return Err(err);
                }
                let summary = format!("failed to poll warm-pool drain gate: {err}");
                report.open_retired_slots = None;
                report.gate_failures.push(summary.clone());
                return Err(CliError::Upgrade {
                    output: render_output(report, json, render_retire_report)?,
                    summary,
                });
            }
            Err(_) => {
                let summary = format!("warm-pool drain gate timed out after {}s", dl.secs());
                last_issues.insert(0, summary.clone());
                report.gate_failures = last_issues;
                return Err(CliError::Upgrade {
                    output: render_output(report, json, render_retire_report)?,
                    summary,
                });
            }
        };
        let open_slots = count_open_retired_slots(&refreshed, gate);
        report.open_retired_slots = Some(open_slots);
        let drain_issues = evaluate_drain_gate(&refreshed, gate, open_slots);
        if drain_issues.is_empty() {
            report.drain_verified = true;
            return Ok(());
        }
        if !dl.sleep(poll_interval).await {
            let summary = format!(
                "warm-pool drain gate did not converge within {}s ({} issue(s))",
                dl.secs(),
                drain_issues.len()
            );
            report.gate_failures = drain_issues;
            return Err(CliError::Upgrade {
                output: render_output(report, json, render_retire_report)?,
                summary,
            });
        }
        last_issues = drain_issues;
    }
}

pub(super) fn evaluate_drain_gate(
    pools: &[WarmPoolConfigResponse],
    gate: &DrainGateSpec,
    open_retired_slots: u32,
) -> Vec<String> {
    let mut issues = Vec::new();
    for row in pools {
        let label = pool_label(row);
        if row.enabled && gate.retired_manual_ids.contains(&row.id) {
            issues.push(format!(
                "retired source manual warm pool {} for {label} is still enabled (ready={}/{}, warming={})",
                row.id, row.ready_slots, row.target_ready_slots, row.warming_slots
            ));
            continue;
        }
        if !row.enabled {
            continue;
        }
        match (row.managed_by, gate.origin_of(row)) {
            (WarmPoolConfigOwner::Autoscaler, PoolOrigin::PreUpgradeSource) => issues.push(format!(
                "autoscaler warm pool {} for {label} is still enabled on pre-upgrade release {}",
                row.id, row.template_release_id
            )),
            (WarmPoolConfigOwner::Autoscaler, PoolOrigin::Unverified(reason)) => issues.push(
                format!(
                    "autoscaler warm pool {} for {label} cannot be verified as drained ({reason})",
                    row.id
                ),
            ),
            (WarmPoolConfigOwner::Manual, PoolOrigin::PreUpgradeSource) => issues.push(format!(
                "source manual warm pool {} for {label} is still enabled on pre-upgrade release {}",
                row.id, row.template_release_id
            )),
            (WarmPoolConfigOwner::Manual, PoolOrigin::Unverified(reason)) => issues.push(format!(
                "manual warm pool {} for {label} cannot be safely classified ({reason})",
                row.id
            )),
            (_, PoolOrigin::TargetTwin | PoolOrigin::PostCutoverBuild) => {}
        }
    }
    if open_retired_slots > 0 {
        issues.push(format!(
            "{open_retired_slots} unclaimed warm slot(s) still draining on disabled warm-pool configs"
        ));
    }
    let by_id: BTreeMap<Uuid, &WarmPoolConfigResponse> = pools.iter().map(|r| (r.id, r)).collect();
    for (&twin_id, expected_reqs) in &gate.preserved_twins {
        match by_id.get(&twin_id) {
            None => issues.push(format!(
                "preserved target twin warm pool {twin_id} disappeared"
            )),
            Some(twin)
                if expected_reqs
                    .iter()
                    .any(|(rel, _)| *rel != Some(twin.template_release_id)) =>
            {
                issues.push(format!(
                    "preserved target twin warm pool {twin_id} release binding cannot be verified as target"
                ));
            }
            Some(twin)
                if expected_reqs
                    .iter()
                    .any(|(_, shape)| pool_shape_key(twin) != *shape) =>
            {
                issues.push(format!(
                    "preserved target twin warm pool {twin_id} shape changed during drain"
                ));
            }
            Some(twin)
                if !twin.enabled
                    || twin.target_ready_slots == 0
                    || twin.ready_slots < twin.target_ready_slots =>
            {
                issues.push(format!(
                    "preserved target twin warm pool {twin_id} lost readiness (enabled={}, ready={}/{})",
                    twin.enabled, twin.ready_slots, twin.target_ready_slots
                ));
            }
            Some(_) => {}
        }
    }
    issues
}
