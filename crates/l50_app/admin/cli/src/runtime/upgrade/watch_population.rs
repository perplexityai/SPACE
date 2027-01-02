//! `space-admin-cli runtime upgrade watch-population`: aggregate population
//! convergence polling over `GET /admin/api/v1/runtime-environments/population`.
use super::{
    AdminClient, CliError, ClusterIdentity, Counts, UpgradePopulation, append_titled_list,
    finish_upgrade_gate, lagging::dedup_environments, new_condensed_table, parse_duration,
    parse_positive_duration, poll_until_deadline,
};
use clap::ValueEnum;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_sandbox_model::SandboxLifecycle;
use serde::Serialize;
use std::{collections::BTreeMap, time::Duration};
use uuid::Uuid;
#[derive(clap::Args)]
pub(crate) struct RuntimeUpgradeWatchPopulationArgs {
    /// Environment to watch (`sha256:...` or `blake3:...`, repeatable).
    #[arg(long = "environment", value_name = "ENVIRONMENT", required = true)]
    pub(crate) environments: Vec<EnvironmentReference>,
    /// Population threshold that satisfies convergence.
    #[arg(long, value_enum, default_value_t = WatchPopulationTarget::NoActive)]
    pub(crate) until: WatchPopulationTarget,
    /// Also require `unbound`, `unrecorded` and `invalid` buckets to satisfy `--until`.
    #[arg(long)]
    pub(crate) include_unattributed: bool,
    /// Delay between `/runtime-environments/population` polls.
    #[arg(long, value_name = "DURATION", default_value = "5s", value_parser = parse_positive_duration)]
    pub(crate) poll_interval: Duration,
    /// Maximum time to poll before failing (`0s` runs one check).
    #[arg(long, value_name = "DURATION", default_value = "10m", value_parser = parse_duration)]
    pub(crate) timeout: Duration,
    /// Exit 0 even when the population hasn't converged before `--timeout`.
    #[arg(long)]
    pub(crate) report_only: bool,
    /// Run a single read-only snapshot without sleeping or failing on unconverged counts.
    #[arg(long)]
    pub(crate) dry_run: bool,
    /// Emit structured JSON instead of a formatted report.
    #[arg(long)]
    pub(crate) json: bool,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum WatchPopulationTarget {
    #[value(name = "no-active")]
    NoActive,
    #[value(name = "zero-runnable")]
    ZeroRunnable,
}
impl WatchPopulationTarget {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::NoActive => "no-active",
            Self::ZeroRunnable => "zero-runnable",
        }
    }
}
#[derive(Clone, Debug, Serialize)]
struct WatchedBucketSummary {
    bucket: String,
    converged: bool,
    sandboxes: u64,
    active_sandboxes: u64,
    dormant_sandboxes: u64,
    runnable_sandboxes: u64,
    sandboxes_not_runnable: u64,
    active_by_lifecycle: BTreeMap<String, u64>,
    dormant_by_lifecycle: BTreeMap<String, u64>,
    template_releases: u64,
    template_releases_in_use: u64,
}
#[derive(Debug, Serialize)]
struct WatchPopulationReport {
    converged: bool,
    dry_run: bool,
    until: WatchPopulationTarget,
    include_unattributed: bool,
    cluster_id: Uuid,
    cluster_name: String,
    policy_generation: u64,
    polls: usize,
    environments: Vec<WatchedBucketSummary>,
    unattributed: Vec<WatchedBucketSummary>,
    gate_failures: Vec<String>,
}
/// Lifecycles with no live Firecracker VM (`created`/`suspended`/`stopped`/`deleted`).
/// Non-runnable `failed` rows are split out in [`summarize_watched_bucket`]; unknown lifecycles fail closed as active.
pub(super) fn is_dormant_non_vm_lifecycle(raw: &str) -> bool {
    raw.eq_ignore_ascii_case("deleted")
        || matches!(
            raw.parse::<SandboxLifecycle>(),
            Ok(SandboxLifecycle::Created | SandboxLifecycle::Suspended | SandboxLifecycle::Stopped)
        )
}
fn summarize_watched_bucket(
    bucket: impl Into<String>,
    counts: &Counts,
    until: WatchPopulationTarget,
    enforced: bool,
) -> WatchedBucketSummary {
    let (mut active_sandboxes, mut dormant_sandboxes) = (0u64, 0u64);
    let (mut active_by_lifecycle, mut dormant_by_lifecycle) = (BTreeMap::new(), BTreeMap::new());
    let deleting: u64 = counts
        .sandboxes_by_lifecycle
        .iter()
        .filter(|(lc, _)| lc.eq_ignore_ascii_case(SandboxLifecycle::Deleting.as_str()))
        .map(|(_, &c)| c)
        .sum();
    let mut dead_failed = counts.sandboxes_not_runnable.saturating_sub(deleting);
    for (lifecycle, &count) in &counts.sandboxes_by_lifecycle {
        if count == 0 {
            continue;
        }
        let dormant = if lifecycle.eq_ignore_ascii_case(SandboxLifecycle::Failed.as_str()) {
            let d = dead_failed.min(count);
            dead_failed -= d;
            d
        } else if is_dormant_non_vm_lifecycle(lifecycle) {
            count
        } else {
            0
        };
        if dormant > 0 {
            dormant_sandboxes += dormant;
            dormant_by_lifecycle.insert(lifecycle.clone(), dormant);
        }
        if count > dormant {
            active_sandboxes += count - dormant;
            active_by_lifecycle.insert(lifecycle.clone(), count - dormant);
        }
    }
    let unaccounted = counts
        .sandboxes
        .saturating_sub(active_sandboxes + dormant_sandboxes);
    if unaccounted > 0 {
        active_sandboxes += unaccounted;
        *active_by_lifecycle
            .entry("unclassified".into())
            .or_default() += unaccounted;
    }
    let runnable_sandboxes = counts.runnable_sandboxes();
    let meets_target = match until {
        WatchPopulationTarget::NoActive => active_sandboxes == 0,
        WatchPopulationTarget::ZeroRunnable => {
            runnable_sandboxes == 0 && counts.template_releases_in_use == 0
        }
    };
    WatchedBucketSummary {
        bucket: bucket.into(),
        converged: !enforced || meets_target,
        sandboxes: counts.sandboxes,
        active_sandboxes,
        dormant_sandboxes,
        runnable_sandboxes,
        sandboxes_not_runnable: counts.sandboxes_not_runnable,
        active_by_lifecycle,
        dormant_by_lifecycle,
        template_releases: counts.template_releases,
        template_releases_in_use: counts.template_releases_in_use,
    }
}
fn evaluate_population_watch(
    environments: &[EnvironmentReference],
    until: WatchPopulationTarget,
    include_unattributed: bool,
    cluster: &ClusterIdentity,
    dry_run: bool,
    polls: usize,
    population: &UpgradePopulation,
) -> WatchPopulationReport {
    let mut gate_failures = Vec::new();
    let mut check_bucket = |label: String, counts: &Counts, enforced: bool| {
        let s = summarize_watched_bucket(label, counts, until, enforced);
        if !s.converged {
            let msg = match until {
                WatchPopulationTarget::NoActive => {
                    let bd = s
                        .active_by_lifecycle
                        .iter()
                        .map(|(lc, n)| format!("{lc}={n}"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!(
                        "{} still has {} active/in-flight sandbox(es) ({bd})",
                        s.bucket, s.active_sandboxes
                    )
                }
                WatchPopulationTarget::ZeroRunnable => format!(
                    "{} still has {} runnable sandbox(es) and {} in-use template release(s)",
                    s.bucket, s.runnable_sandboxes, s.template_releases_in_use
                ),
            };
            gate_failures.push(msg);
        }
        s
    };
    let mut missing_failures = Vec::new();
    let environments = environments
        .iter()
        .map(|&env| match population.entry(env) {
            Some(entry) => check_bucket(env.to_string(), &entry.counts, true),
            None if polls > 1 => check_bucket(env.to_string(), &Counts::default(), true),
            None => {
                missing_failures.push(format!(
                    "{env} is absent from /runtime-environments/population (unknown reference or not in cluster policy)"
                ));
                let mut s =
                    summarize_watched_bucket(env.to_string(), &Counts::default(), until, true);
                s.converged = false;
                s
            }
        })
        .collect();
    let unattributed = [
        ("unbound", &population.unbound),
        ("unrecorded", &population.unrecorded),
        ("invalid", &population.invalid),
    ]
    .into_iter()
    .map(|(l, c)| check_bucket(l.to_string(), c, include_unattributed))
    .collect();
    gate_failures.splice(0..0, missing_failures);
    WatchPopulationReport {
        converged: gate_failures.is_empty(),
        dry_run,
        until,
        include_unattributed,
        cluster_id: cluster.id,
        cluster_name: cluster.name.clone(),
        policy_generation: population.generation,
        polls,
        environments,
        unattributed,
        gate_failures,
    }
}
impl AdminClient {
    pub(super) async fn upgrade_watch_population_command(
        &self,
        args: RuntimeUpgradeWatchPopulationArgs,
    ) -> Result<String, CliError> {
        let environments = dedup_environments(&args.environments);
        let deadline = (!args.dry_run && !args.timeout.is_zero())
            .then(|| tokio::time::Instant::now() + args.timeout);
        let Some(cluster) = poll_until_deadline(deadline, self.fetch_cluster_identity()).await?
        else {
            return Err(CliError::Transport(format!(
                "watch-population timed out after {:?} before initial cluster lookup completed",
                args.timeout
            )));
        };
        let final_budget = args.timeout.min(Duration::from_secs(5));
        let (mut polls, mut last_report, mut final_pass) = (0usize, None, false);
        let report = loop {
            let scan_deadline = final_pass
                .then(|| tokio::time::Instant::now() + final_budget)
                .or(deadline);
            let Some(population) = poll_until_deadline(scan_deadline, async {
                let p = self.fetch_upgrade_population().await?;
                self.verify_cluster_unchanged(&cluster, "watch-population")
                    .await?;
                Ok(p)
            })
            .await?
            else {
                if let Some(report) = last_report {
                    break report;
                }
                return Err(CliError::Transport(format!(
                    "watch-population timed out after {:?} before initial population snapshot completed",
                    args.timeout
                )));
            };
            if polls == 0 {
                let missing: Vec<String> = environments
                    .iter()
                    .filter(|&&env| population.entry(env).is_none())
                    .map(ToString::to_string)
                    .collect();
                if !missing.is_empty() {
                    return Err(CliError::Argument(format!(
                        "watched environment(s) absent from /runtime-environments/population: {} (unknown reference or not in cluster policy)",
                        missing.join(", ")
                    )));
                }
            }
            polls += 1;
            let report = evaluate_population_watch(
                &environments,
                args.until,
                args.include_unattributed,
                &cluster,
                args.dry_run,
                polls,
                &population,
            );
            let Some(d) = deadline else { break report };
            if report.converged || final_pass {
                break report;
            }
            last_report = Some(report);
            final_pass = super::lagging::sleep_until_next_poll(d, args.poll_interval).await;
        };
        let (count, polls_done) = (report.gate_failures.len(), report.polls);
        finish_upgrade_gate(
            &report,
            report.converged,
            args.dry_run || args.report_only,
            args.json,
            render_watch_population_report,
            || {
                format!(
                    "watch-population timed out after {polls_done} poll(s): {count} unconverged bucket{}",
                    if count == 1 { "" } else { "s" }
                )
            },
        )
    }
}
fn render_watch_population_report(report: &WatchPopulationReport) -> String {
    let verdict = match (report.dry_run, report.converged) {
        (true, true) => "CONVERGED (dry run)",
        (true, false) => "PENDING (dry run)",
        (false, true) => "CONVERGED",
        (false, false) => "TIMED OUT",
    };
    let unattr = if report.include_unattributed {
        "yes"
    } else {
        "no"
    };
    let mut out = format!(
        "Runtime upgrade watch-population: {verdict}\nCluster: {} ({})\nPolicy generation: {}\nTarget: {} (unattributed enforced: {unattr}, {} poll(s))\n",
        report.cluster_name,
        report.cluster_id,
        report.policy_generation,
        report.until.as_str(),
        report.polls,
    );
    let mut table = new_condensed_table(&[
        "BUCKET",
        "STATUS",
        "ACTIVE SBX",
        "DORMANT SBX",
        "NOT RUNNABLE",
        "IN-USE RELEASES",
    ]);
    for b in report.environments.iter().chain(&report.unattributed) {
        let active_cell = if b.active_by_lifecycle.is_empty() {
            "0".into()
        } else {
            let lc = b
                .active_by_lifecycle
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join(" ");
            format!("{} ({lc})", b.active_sandboxes)
        };
        table.add_row(vec![
            b.bucket.clone(),
            if b.converged { "ok" } else { "pending" }.into(),
            active_cell,
            b.dormant_sandboxes.to_string(),
            b.sandboxes_not_runnable.to_string(),
            b.template_releases_in_use.to_string(),
        ]);
    }
    out.push_str(&table.to_string());
    append_titled_list(
        &mut out,
        "Remaining population blockers",
        &report.gate_failures,
    );
    out
}
