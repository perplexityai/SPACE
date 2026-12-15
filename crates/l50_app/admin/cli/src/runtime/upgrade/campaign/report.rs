use comfy_table::{Table, presets::UTF8_FULL_CONDENSED};
use pplx_space_execution_catalog::catalog::initial_environment_reference;
use pplx_space_execution_spec::EnvironmentReference;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::super::{Paged, UpgradePopulation, rollback::report::CampaignPhase, short_ref};
use crate::runtime::campaign::{Held, ItemCounts};

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(in crate::runtime::upgrade) struct WireCampaign {
    #[serde(rename(serialize = "campaign_id", deserialize = "id"))]
    pub(in crate::runtime::upgrade) id: Uuid,
    #[serde(skip_serializing)]
    pub(in crate::runtime::upgrade) kind: String,
    pub(in crate::runtime::upgrade) from_environment_ref: EnvironmentReference,
    #[serde(skip_serializing)]
    pub(in crate::runtime::upgrade) to_environment_ref: EnvironmentReference,
    pub(in crate::runtime::upgrade) phase: CampaignPhase,
    pub(in crate::runtime::upgrade) generation: u64,
    #[serde(skip_serializing)]
    pub(in crate::runtime::upgrade) max_in_flight_per_cluster: u64,
    pub(in crate::runtime::upgrade) failure_budget: u64,
    pub(in crate::runtime::upgrade) items: ItemCounts,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(in crate::runtime::upgrade) held: Option<Held>,
}

#[derive(Debug, Deserialize)]
pub(in crate::runtime::upgrade) struct WireCampaignPage {
    pub(in crate::runtime::upgrade) campaigns: Vec<WireCampaign>,
    pub(in crate::runtime::upgrade) next_after: Option<Uuid>,
}

impl Paged for WireCampaignPage {
    fn next_after(&self) -> Option<Uuid> {
        self.next_after
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub(in crate::runtime::upgrade) enum CampaignSummaryEntry {
    Planned {
        from_environment_ref: EnvironmentReference,
    },
    Observed {
        attached_existing: bool,
        #[serde(flatten)]
        campaign: WireCampaign,
    },
}

impl CampaignSummaryEntry {
    pub(in crate::runtime::upgrade) fn observed(
        attached_existing: bool,
        campaign: WireCampaign,
    ) -> Self {
        Self::Observed {
            attached_existing,
            campaign,
        }
    }
}

#[derive(Debug, Serialize)]
pub(in crate::runtime::upgrade) struct CampaignRunReport {
    pub(in crate::runtime::upgrade) completed: bool,
    pub(in crate::runtime::upgrade) dry_run: bool,
    pub(in crate::runtime::upgrade) paused_at_canary: bool,
    pub(in crate::runtime::upgrade) to_environment_ref: EnvironmentReference,
    pub(in crate::runtime::upgrade) sources: Vec<EnvironmentReference>,
    pub(in crate::runtime::upgrade) skipped_empty_sources: Vec<EnvironmentReference>,
    pub(in crate::runtime::upgrade) campaign_ids: Vec<Uuid>,
    pub(in crate::runtime::upgrade) campaigns: Vec<CampaignSummaryEntry>,
    pub(in crate::runtime::upgrade) unbound_template_releases: u64,
    pub(in crate::runtime::upgrade) invalid_template_releases: u64,
    pub(in crate::runtime::upgrade) encryptable_pool_releases: usize,
    pub(in crate::runtime::upgrade) warnings: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(in crate::runtime::upgrade) failure: Option<String>,
}

pub(in crate::runtime::upgrade) fn collect_campaign_warnings(
    population: &UpgradePopulation,
    encryptable_releases: usize,
    target: EnvironmentReference,
    warnings: &mut Vec<String>,
) {
    if population.invalid.template_releases > 0 {
        warnings.push(format!(
            "{} template release(s) have invalid execution metadata and must be rebuilt natively onto {target}",
            population.invalid.template_releases
        ));
    }
    if population.unbound.template_releases > 0 {
        warnings.push(format!(
            "{} legacy unbound template release(s) reported (scanned via initial environment {}); non-stock kernel builds fail twin preparation unless SPACE_RUNTIME_UPGRADE_CUSTOM_KERNEL_TWINS_ENABLED=true",
            population.unbound.template_releases,
            initial_environment_reference()
        ));
    }
    if encryptable_releases > 0 {
        warnings.push(format!(
            "{encryptable_releases} template release(s) have encryptable warm pools; owner-encrypted releases fail twin preparation (1 --failure-budget unit each) unless natively rebuilt"
        ));
    }
}

pub(in crate::runtime::upgrade) fn timeout_reason(campaign: &WireCampaign, secs: u64) -> String {
    let items = campaign.items;
    format!(
        "timed out after {secs}s waiting for template campaign {} (phase={}, pending={}, in_flight={}, done={}, failed={}, skipped={})",
        campaign.id,
        campaign.phase,
        items.pending,
        items.in_flight,
        items.done,
        items.failed,
        items.skipped
    )
}

pub(in crate::runtime::upgrade) fn held_reason(campaign: &WireCampaign) -> Option<String> {
    campaign.held.as_ref().map(|held| {
        format!(
            "campaign {} is held ({}: {})",
            campaign.id, held.reason, held.detail
        )
    })
}

pub(in crate::runtime::upgrade) const fn passed_canary_gate(campaign: &WireCampaign) -> bool {
    matches!(campaign.phase, CampaignPhase::Rolling)
        || (matches!(
            campaign.phase,
            CampaignPhase::Paused | CampaignPhase::Completed
        ) && campaign.items.done > 0)
}

pub(in crate::runtime::upgrade) fn past_canary_reason(campaign: &WireCampaign) -> String {
    let items = campaign.items;
    format!(
        "campaign {} already passed the canary gate (phase={}, done={}, in_flight={}, failed={}/{}); omit --pause-at-canary to resume or watch rolling progress",
        campaign.id,
        campaign.phase,
        items.done,
        items.in_flight,
        items.failed,
        campaign.failure_budget
    )
}

pub(in crate::runtime::upgrade) fn render_campaign_report(report: &CampaignRunReport) -> String {
    let status = match (
        report.failure.is_some(),
        report.dry_run,
        report.paused_at_canary,
    ) {
        (true, _, _) => "FAILED",
        (_, true, _) => "DRY RUN",
        (_, _, true) => "PAUSED AT CANARY",
        _ => "COMPLETED",
    };
    let sources: Vec<_> = report
        .sources
        .iter()
        .map(|env| short_ref(&env.to_string()))
        .collect();
    let empty_sources = "none (0 populated non-blocked source environments)";
    let sources_line = if sources.is_empty() {
        empty_sources.into()
    } else {
        sources.join(", ")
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
                    let source = short_ref(&from_environment_ref.to_string());
                    let head = [source.as_str(), "(dry-run)", "planned"];
                    table.add_row(head.into_iter().chain(["-"; 5]));
                }
                CampaignSummaryEntry::Observed { campaign, .. } => {
                    let items = campaign.items;
                    let source = short_ref(&campaign.from_environment_ref.to_string());
                    let failed = format!("{}/{}", items.failed, campaign.failure_budget);
                    let [pending, in_flight, done, skipped] =
                        [items.pending, items.in_flight, items.done, items.skipped]
                            .map(|count| count.to_string());
                    let head = [source, campaign.id.to_string(), campaign.phase.to_string()];
                    table.add_row(
                        head.into_iter()
                            .chain([pending, in_flight, done, failed, skipped]),
                    );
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
